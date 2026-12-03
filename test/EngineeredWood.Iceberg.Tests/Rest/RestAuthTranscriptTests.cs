// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// <para><see cref="RestCatalog"/>'s auth against what Iceberg Java 1.12's <c>RESTCatalog</c> sent with the same
/// properties (<c>TestData/rest-client/auth.txt</c>, <c>refresh.txt</c> and <c>misc.txt</c>, recorded by
/// <c>Probe.java</c>). The server replays Java's responses; each request must be one Java sent, with the same body
/// (token requests are compared as form text) and the same <c>Authorization</c> header.</para>
/// <para>Refreshes run on a <see cref="TestAuthClock"/>: time stands still, so each refresh is exactly the one Java
/// made before its token expired, and the wait it was scheduled with is checked against Java's rule (expiry minus
/// min(10%, 5 min)) rather than against Java's wall-clock timestamps.</para>
/// </summary>
public class RestAuthTranscriptTests
{
    private static readonly IReadOnlyList<RestSection> Auth = RestTranscript.Load("auth.txt");
    private static readonly IReadOnlyList<RestSection> Refresh = RestTranscript.Load("refresh.txt");
    private static readonly IReadOnlyList<RestSection> Misc = RestTranscript.Load("misc.txt");

    public static TheoryData<string> ListedSections => new()
    {
        "AUTH: credential=secret-only, scope, audience, resource, absolute oauth2-server-uri",
        "AUTH: relative oauth2-server-uri=custom/token",
        "AUTH: token=static-tok (no credential)",
        "AUTH: credential + config overrides.token=override-tok",
        "AUTH: rest.auth.type=basic",
        "AUTH: no auth properties (none)",
    };

    /// <summary>The properties <c>Probe.java</c> gave each section (its <c>uri</c> is the replay's).</summary>
    private static Dictionary<string, string> PropertiesOf(string section) => section switch
    {
        "AUTH: credential=secret-only, scope, audience, resource, absolute oauth2-server-uri" => new()
        {
            ["credential"] = "test-secret", ["scope"] = "catalog sql", ["audience"] = "aud1", ["resource"] = "res1",
            ["oauth2-server-uri"] = "http://catalog.test/custom/token",
        },
        "AUTH: relative oauth2-server-uri=custom/token" => new() { ["credential"] = "client1:test-secret", ["oauth2-server-uri"] = "custom/token" },
        "AUTH: token=static-tok (no credential)" => new() { ["token"] = "static-tok" },
        "AUTH: credential + config overrides.token=override-tok" => new() { ["credential"] = "client1:test-secret" },
        "AUTH: rest.auth.type=basic" => new()
        {
            ["rest.auth.type"] = "basic", ["rest.auth.basic.username"] = "user1", ["rest.auth.basic.password"] = "test-secret",
        },
        "AUTH: no auth properties (none)" => new(),
        _ => throw new ArgumentException(section),
    };

    [Theory]
    [MemberData(nameof(ListedSections))]
    public async Task Connecting_AuthenticatesAsJavaDid(string name)
    {
        var section = RestTranscript.Section(Auth, name);
        var server = new ReplayHandler(section.Exchanges);
        using var catalog = await ConnectAsync(server, PropertiesOf(name));
        Assert.Empty(await catalog.ListNamespacesAsync());
        Assert.Equal(["listNamespaces: OK"], section.Results);
        AllServed(server);
    }

    [Fact]
    public async Task ConfigOverridesToken_DoesNotReplaceTheFetchedToken()
    {
        // The catalog keeps the token its credential fetched, as Java's does: override-tok is never sent.
        var section = RestTranscript.Section(Auth, "AUTH: credential + config overrides.token=override-tok");
        var server = new ReplayHandler(section.Exchanges);
        using var catalog = await ConnectAsync(server, PropertiesOf(section.Name));
        await catalog.ListNamespacesAsync();
        Assert.All(server.Sent.Skip(1), r => Assert.Equal("Bearer tok-1", r.Headers["Authorization"]));
    }

    [Fact]
    public async Task A401_IsNotAnsweredByReauthenticating()
    {
        var section = RestTranscript.Section(Auth, "AUTH: 401 handling, user-agent, contextual sessions");
        // Java's contextual sessions (a SessionCatalog per user) have no EW counterpart: only the catalog's requests
        // are replayed.
        var server = new ReplayHandler(section.Exchanges.Take(4));
        using var catalog = await ConnectAsync(server, new() { ["credential"] = "client1:test-secret" });

        var e = await Assert.ThrowsAsync<RestNotAuthorizedException>(() => catalog.ListNamespacesAsync());
        Assert.Equal("401 on GET namespaces once: org.apache.iceberg.exceptions.NotAuthorizedException: " + e.Message,
            section.Results[0]);
        // The same token again, and no new token request.
        Assert.Empty(await catalog.ListNamespacesAsync());
        AllServed(server);
        Assert.Single(server.Sent, r => r.PathAndQuery == "/v1/oauth/tokens");
    }

    [Fact]
    public async Task TokenEndpointAndConfigErrors_AreJavasErrors()
    {
        var section = RestTranscript.Section(Auth, "AUTH: token endpoint errors + config 404");
        var server = new ReplayHandler(section.Exchanges);

        var badClient = await Assert.ThrowsAsync<RestNotAuthorizedException>(
            () => ConnectAsync(server, new() { ["credential"] = "client1:wrong-secret" }));
        Assert.Equal("init with bad credential: org.apache.iceberg.exceptions.NotAuthorizedException: " + badClient.Message, section.Results[0]);
        Assert.Equal("invalid_client", badClient.ErrorType);

        var badScope = await Assert.ThrowsAsync<RestBadRequestException>(
            () => ConnectAsync(server, new() { ["credential"] = "client1:wrong-secret" }));
        Assert.Equal("init with bad scope: org.apache.iceberg.exceptions.BadRequestException: " + badScope.Message, section.Results[1]);

        var noWarehouse = await Assert.ThrowsAsync<RestCatalogException>(() => ConnectAsync(server, new() { ["token"] = "x" }));
        Assert.Equal("config 404: org.apache.iceberg.exceptions.NoSuchWarehouseException: " + noWarehouse.Message, section.Results[2]);
        AllServed(server);
    }

    [Fact]
    public async Task AnExpiringToken_IsExchangedBeforeItExpires_AndAgainForTheNewOne()
    {
        var section = RestTranscript.Section(Refresh, "REFRESH: expires_in=3, token-exchange enabled (default)");
        var clock = new TestAuthClock();
        var server = new ReplayHandler(section.Exchanges);
        using var catalog = await ConnectAsync(server, new() { ["credential"] = "client1:test-secret" }, clock);

        // expires_in=3: refreshed 3 s - min(10%, 5 min) = 2.7 s after the token was asked for.
        await clock.ScheduledAsync();
        Assert.Equal(TimeSpan.FromMilliseconds(2700), clock.RefreshWaits.Single());
        await catalog.ListNamespacesAsync();

        await clock.FireAndWaitAsync();   // tok-1 -> tok-2, bearing tok-1
        await clock.ScheduledAsync();
        await clock.FireAndWaitAsync();   // tok-2 -> tok-3, bearing tok-2
        await clock.ScheduledAsync();
        Assert.Equal(3, clock.RefreshWaits.Count);
        Assert.All(clock.RefreshWaits, w => Assert.Equal(TimeSpan.FromMilliseconds(2700), w));

        await catalog.ListNamespacesAsync(); // bearing tok-3
        AllServed(server);
    }

    [Fact]
    public async Task WithExchangeDisabled_ARefreshAsksForANewClientCredentialsToken()
    {
        var section = RestTranscript.Section(Refresh, "REFRESH: expires_in=3, token-exchange-enabled=false");
        var clock = new TestAuthClock();
        var server = new ReplayHandler(section.Exchanges);
        using var catalog = await ConnectAsync(server,
            new() { ["credential"] = "client1:test-secret", ["token-exchange-enabled"] = "false" }, clock);

        await clock.ScheduledAsync();
        await clock.FireAndWaitAsync();
        await catalog.ListNamespacesAsync(); // bearing tok-2
        AllServed(server);
    }

    [Fact]
    public async Task AFailingRefresh_IsRetried_AndThenUsesTheNewToken()
    {
        var section = RestTranscript.Section(Refresh, "REFRESH: token endpoint fails (500) twice during refresh");
        var clock = new TestAuthClock();
        var server = new ReplayHandler(section.Exchanges);
        using var catalog = await ConnectAsync(server, new() { ["credential"] = "client1:test-secret" }, clock);

        await clock.ScheduledAsync();
        await clock.FireAndWaitAsync();
        // Java's Tasks backoff: 100 ms, then 200 ms, each plus up to 10%.
        Assert.Collection(clock.RetryWaits,
            w => Assert.InRange(w.TotalMilliseconds, 100, 110),
            w => Assert.InRange(w.TotalMilliseconds, 200, 220));
        await catalog.ListNamespacesAsync(); // bearing tok-2
        AllServed(server);
    }

    [Fact]
    public async Task AStaticJwt_IsExchangedBeforeItsExp()
    {
        var section = RestTranscript.Section(Refresh, "REFRESH: static token is a JWT with exp=+3s (no credential)");
        var jwt = section.Exchanges[0].Headers["Authorization"].Substring("Bearer ".Length);
        long exp = OAuth2Manager.JwtExpiresAtMillis(jwt)!.Value;
        var clock = new TestAuthClock(exp - 3000);
        var server = new ReplayHandler(section.Exchanges);
        using var catalog = await ConnectAsync(server, new() { ["token"] = jwt }, clock);

        await clock.ScheduledAsync();
        Assert.Equal(TimeSpan.FromMilliseconds(2700), clock.RefreshWaits.Single());
        await clock.FireAndWaitAsync();
        await catalog.ListNamespacesAsync(); // bearing tok-1
        AllServed(server);
    }

    [Fact]
    public async Task AStaticOpaqueToken_IsExchangedBeforeTokenExpiresInMs()
    {
        var section = RestTranscript.Section(Refresh, "REFRESH: static opaque token + token-expires-in-ms=2000");
        var clock = new TestAuthClock();
        var server = new ReplayHandler(section.Exchanges);
        using var catalog = await ConnectAsync(server, new() { ["token"] = "opaque-static", ["token-expires-in-ms"] = "2000" }, clock);

        await clock.ScheduledAsync();
        Assert.Equal(TimeSpan.FromMilliseconds(1800), clock.RefreshWaits.Single());
        await clock.FireAndWaitAsync();
        await catalog.ListNamespacesAsync(); // bearing tok-1
        AllServed(server);
    }

    [Fact]
    public async Task ALoadResponsesConfigToken_AuthenticatesThatTablesCommits()
    {
        var section = RestTranscript.Section(Misc, "MISC: LoadTableResponse.config token + storage-credentials + ETag/304");
        // The probe cleared its log after connecting; the token request and configuration are Java's as recorded in
        // the other transcripts for the same credential.
        var connect = RestTranscript.Section(Refresh, "REFRESH: expires_in=3, token-exchange-enabled=false").Exchanges.Take(2);
        var server = new ReplayHandler(connect.Concat(section.Exchanges));
        var callers = new StorageResolver();
        using var catalog = TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions
        {
            Uri = new Uri("http://catalog.test/"),
            HttpMessageHandler = server,
            Properties = new Dictionary<string, string> { ["credential"] = "client1:test-secret" },
            StorageResolver = callers,
            AuthClock = new TestAuthClock().Clock,
        }));

        var identifier = new TableIdentifier(new Namespace(["m"]), "t");
        var table = await catalog.LoadTableAsync(identifier); // bearing the catalog's tok-1
        var committed = await catalog.CommitTableAsync(table, new PropertiesUpdate(table.Metadata).Set("a", "b").Apply());
        Assert.Equal("Bearer table-scoped-token", server.Sent.Single(r => r.Method == "POST" && r.PathAndQuery.Contains("/tables/")).Headers["Authorization"]);
        Assert.Equal(["loadTable (ETag + table token): OK", "loadTable again (If-None-Match?): OK", "refresh: OK", "commit with table token: OK", "io props: OK"],
            section.Results);
        AllWritesServed(server);

        // The table's config and vended credentials are kept, for the caller (and #989) to build storage from.
        var config = catalog.Rest.GetTableConfig(table);
        Assert.Equal("table-scoped-token", config["token"]);
        Assert.Equal("AKIAFAKE", config["s3.access-key-id"]);
        var vended = Assert.Single(catalog.Rest.GetStorageCredentials(table));
        Assert.Equal("mem://wh/", vended.Prefix);
        Assert.Equal("AKIAVENDED", vended.Config["s3.access-key-id"]);
        Assert.Equal("st", vended.Config["s3.session-token"]);

        // Its own resolver, falling back to the caller's; the committed table keeps it, and what was loaded for it.
        Assert.NotNull(table.Resolver);
        Assert.NotSame(callers, table.Resolver);
        Assert.Same(callers, table.Resolver!.Fallback);
        Assert.Same(table.Resolver, committed.Resolver);
        Assert.Same(config, catalog.Rest.GetTableConfig(committed));
        Assert.Throws<ArgumentException>(() => catalog.Rest.GetTableConfig(new Table(identifier, table.Metadata)));
    }

    [Fact]
    public async Task AConfigUriOverride_MovesEveryLaterRequest_WithTheSameToken()
    {
        var server = new ReplayHandler(
            RestTranscript.Section(Misc, "MISC: config server (overrides uri + namespace-separator=.)").Exchanges
                .Concat(RestTranscript.Section(Misc, "MISC: second server (target of uri override)").Exchanges));
        using var catalog = await ConnectAsync(server, new() { ["token"] = "t" });
        await catalog.CreateNamespaceAsync(new Namespace(["a", "b"]));
        Assert.Equal([new Namespace(["a", "b"])], await catalog.ListNamespacesAsync(new Namespace(["a"])));
        AllServed(server);
        Assert.All(server.Sent.Skip(1), r => Assert.StartsWith("127.0.0.1", new Uri(r.Uri).Host));
    }

    private static async Task<ValidatingRestCatalog> ConnectAsync(
        ReplayHandler server, Dictionary<string, string> properties, TestAuthClock? clock = null) =>
        TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions
        {
            Uri = new Uri("http://catalog.test/"),
            HttpMessageHandler = server,
            Properties = properties,
            Delay = (_, _) => Task.CompletedTask,
            AuthClock = (clock ?? new TestAuthClock()).Clock,
        }));

    private static void AllServed(ReplayHandler server)
    {
        var missed = server.Unserved.ToList();
        Assert.True(missed.Count == 0, "EW did not send: " + string.Join("; ", missed.Select(e => $"{e.Method} {e.PathAndQuery} {e.Body}")));
        server.Clear();
    }

    /// <summary>Java's changes were all sent; its reloads need not have been.</summary>
    private static void AllWritesServed(ReplayHandler server)
    {
        var missed = server.Unserved.Where(e => e.Method != "GET").ToList();
        Assert.True(missed.Count == 0, "EW did not send: " + string.Join("; ", missed.Select(e => $"{e.Method} {e.PathAndQuery} {e.Body}")));
        server.Clear();
    }
}
