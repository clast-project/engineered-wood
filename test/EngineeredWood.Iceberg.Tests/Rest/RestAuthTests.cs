// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// <see cref="RestCatalog"/>'s auth against an in-process fake token endpoint and catalog, for what the Java
/// transcripts (<see cref="RestAuthTranscriptTests"/>) do not show: refreshes that fail for good, an expired token, the
/// table-session cache, and the refusals. The facts come from Iceberg Java 1.12's <c>OAuth2Util</c>,
/// <c>OAuth2Manager</c> and <c>AuthManagers</c> (javap).
/// </summary>
public class RestAuthTests
{
    private const string Credential = "client1:test-secret";

    [Fact]
    public async Task ARefreshThatFailsSixTimes_KeepsTheOldToken_AndStopsRefreshing()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer { ExpiresIn = 3600 };
        using var catalog = await ConnectAsync(server, new() { ["credential"] = Credential }, clock);
        await clock.ScheduledAsync();
        // expires_in=3600: refreshed 5 min (not 10%) before expiry.
        Assert.Equal(TimeSpan.FromSeconds(3300), clock.RefreshWaits.Single());

        server.TokenFailures = int.MaxValue;
        await clock.FireAndWaitAsync();
        Assert.Equal(6, server.TokenRequests.Count(r => r.Form["grant_type"] != "client_credentials"));
        Assert.Collection(clock.RetryWaits,
            w => Assert.InRange(w.TotalMilliseconds, 100, 110),
            w => Assert.InRange(w.TotalMilliseconds, 200, 220),
            w => Assert.InRange(w.TotalMilliseconds, 400, 440),
            w => Assert.InRange(w.TotalMilliseconds, 800, 880),
            w => Assert.InRange(w.TotalMilliseconds, 1600, 1760));
        Assert.False(clock.HasUnawaitedSchedule);

        await catalog.ListNamespacesAsync();
        Assert.Equal("Bearer tok-1", server.Requests.Last().Authorization);
    }

    [Fact]
    public async Task AnExpiredJwt_IsExchangedWithTheCredential_NotTheExpiredToken()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer { JwtLifetimeSeconds = 3, Now = () => clock.Now };
        using var catalog = await ConnectAsync(server, new() { ["credential"] = Credential }, clock);
        await clock.ScheduledAsync();
        var first = server.Issued.Single();

        clock.Now += 5000; // the refresh ran late: the first token has expired
        await clock.FireAndWaitAsync();
        var exchange = server.TokenRequests.Last();
        Assert.Equal("urn:ietf:params:oauth:grant-type:token-exchange", exchange.Form["grant_type"]);
        Assert.Equal(first, exchange.Form["subject_token"]);
        Assert.Equal("Basic " + Convert.ToBase64String(Encoding.UTF8.GetBytes(Credential)), exchange.Authorization);

        await catalog.ListNamespacesAsync();
        Assert.Equal("Bearer " + server.Issued[1], server.Requests.Last().Authorization);
    }

    [Fact]
    public async Task ARefreshWithoutExpiresIn_IsTheLast_EvenForAJwt()
    {
        // Java's AuthSession.refresh returns the next schedule from expires_in only, so a JWT whose response omits it
        // is refreshed once and then left to its exp, as in Java.
        var clock = new TestAuthClock();
        var server = new FakeServer { JwtLifetimeSeconds = 3600, Now = () => clock.Now };
        using var catalog = await ConnectAsync(server, new() { ["credential"] = Credential }, clock);
        await clock.ScheduledAsync(); // from the first JWT's exp
        Assert.Equal(TimeSpan.FromSeconds(3300), clock.RefreshWaits.Single());
        await clock.FireAndWaitAsync();
        Assert.Equal(2, server.Issued.Count);
        Assert.False(clock.HasUnawaitedSchedule);
        await catalog.ListNamespacesAsync();
        Assert.Equal("Bearer " + server.Issued[1], server.Requests.Last().Authorization);
    }

    [Fact]
    public async Task TheSystemClock_WaitsPastTaskDelaysLimit_InSteps()
    {
        // Task.Delay refuses a wait over int.MaxValue ms (about 24.8 days); a 90-day token's refresh must still wait.
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => RestAuthClock.System.RefreshDelay(TimeSpan.FromDays(90), cancelled.Token));

        var steps = new List<TimeSpan>();
        await RestAuthClock.DelayInSteps(TimeSpan.FromDays(90), (step, _) =>
        {
            steps.Add(step);
            return Task.CompletedTask;
        }, CancellationToken.None);
        Assert.Equal(4, steps.Count);
        Assert.All(steps, step => Assert.True(step <= RestAuthClock.MaxDelayStep));
        Assert.Equal(TimeSpan.FromDays(90), steps.Aggregate(TimeSpan.Zero, (sum, step) => sum + step));

        steps.Clear();
        await RestAuthClock.DelayInSteps(TimeSpan.FromMilliseconds(10), (step, _) =>
        {
            steps.Add(step);
            return Task.CompletedTask;
        }, CancellationToken.None);
        Assert.Equal([TimeSpan.FromMilliseconds(10)], steps);
    }

    [Fact]
    public async Task ALongLivedJwt_IsRefreshedBeforeItsExp()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server, new() { ["token"] = Jwt(clock.Now / 1000 + 90L * 24 * 3600) }, clock);
        await clock.ScheduledAsync();
        Assert.Equal(TimeSpan.FromDays(90) - TimeSpan.FromMinutes(5), clock.RefreshWaits.Single());
    }

    [Theory]
    [InlineData(long.MaxValue / 10)]
    [InlineData(long.MaxValue)]
    public async Task AJwtExpiringAtTheEndOfTime_IsScheduledForTheLongestWait(long exp)
    {
        // exp * 1000 would overflow: Java's TimeUnit.toMillis saturates, and so does EW, rather than wrapping into
        // a time that has passed (or a wait TimeSpan cannot hold).
        var clock = new TestAuthClock();
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server, new() { ["token"] = Jwt(exp) }, clock);
        await clock.ScheduledAsync();
        Assert.Equal(TimeSpan.MaxValue, clock.RefreshWaits.Single());
        Assert.Empty(server.TokenRequests);
    }

    [Theory]
    [InlineData(-5L)]
    // Its milliseconds, wrapped, would be 4000000000616 (in 2096): a refresh scheduled for an expired token.
    [InlineData(-18446740073709551L)]
    public async Task AJwtExpiredBeforeTheEpoch_IsExpired(long exp)
    {
        var clock = new TestAuthClock();
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server, new() { ["token"] = Jwt(exp) }, clock);
        await catalog.ListNamespacesAsync();
        // Expired, and with no credential to refresh it with: kept as it is, and never scheduled.
        Assert.False(clock.HasUnawaitedSchedule);
        Assert.Empty(server.TokenRequests);
    }

    [Fact]
    public async Task AnOpaqueTokenIsNeverTakenAsExpired_SoItsRefreshBearsIt()
    {
        // Java knows a token has expired only from a JWT's exp: token-expires-in-ms schedules the refresh, but the
        // exchange still bears the (late) token rather than the credential.
        var clock = new TestAuthClock();
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server, new() { ["token"] = "opaque", ["token-expires-in-ms"] = "1000" }, clock);
        await clock.ScheduledAsync();
        clock.Now += 2000;
        await clock.FireAndWaitAsync();
        Assert.Equal("Bearer opaque", server.TokenRequests.Single().Authorization);
        Assert.Equal("opaque", server.TokenRequests.Single().Form["subject_token"]);
    }

    [Fact]
    public async Task AnExpiredStaticJwtWithoutACredential_IsKept()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer();
        string jwt = Jwt(clock.Now / 1000 + 1);
        using var catalog = await ConnectAsync(server, new() { ["token"] = jwt }, clock);
        await clock.ScheduledAsync();
        clock.Now += 2000;
        await clock.FireAndWaitAsync();
        Assert.Empty(server.TokenRequests);
        Assert.False(clock.HasUnawaitedSchedule);
        await catalog.ListNamespacesAsync();
        Assert.Equal("Bearer " + jwt, server.Requests.Last().Authorization);
    }

    [Theory]
    [InlineData("token-refresh-enabled", "false")]
    [InlineData("token-refresh-enabled", "FALSE")]
    public async Task RefreshingCanBeTurnedOff(string key, string value)
    {
        var clock = new TestAuthClock();
        var server = new FakeServer { ExpiresIn = 3 };
        using var catalog = await ConnectAsync(server, new() { ["credential"] = Credential, [key] = value }, clock);
        await catalog.ListNamespacesAsync();
        Assert.False(clock.HasUnawaitedSchedule);
    }

    [Fact]
    public async Task AStaticTokenOfUnknownExpiry_IsNeverRefreshed()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server, new() { ["token"] = "opaque" }, clock);
        await catalog.ListNamespacesAsync();
        Assert.False(clock.HasUnawaitedSchedule);
        Assert.Empty(server.TokenRequests);
    }

    [Fact]
    public async Task AnAlreadyExpiredJwt_IsRefreshedFromTheCredential_BeforeTheCatalogUsesIt()
    {
        var clock = new TestAuthClock();
        string jwt = Jwt(clock.Now / 1000 - 10);
        // The credential comes from the server's configuration, so the init session has none to fetch with.
        var server = new FakeServer { ExpiresIn = 3600, Config = "{\"defaults\":{},\"overrides\":{\"credential\":\"" + Credential + "\"}}" };
        using var catalog = await ConnectAsync(server, new() { ["token"] = jwt }, clock);
        Assert.Equal("Bearer " + jwt, server.Requests[0].Authorization);
        var exchange = server.TokenRequests.Single();
        Assert.Equal(jwt, exchange.Form["subject_token"]);
        Assert.Equal("Basic " + Convert.ToBase64String(Encoding.UTF8.GetBytes(Credential)), exchange.Authorization);
        await catalog.ListNamespacesAsync();
        Assert.Equal("Bearer tok-1", server.Requests.Last().Authorization);
        // ... and then refreshed before tok-1's expires_in.
        await clock.ScheduledAsync();
        Assert.Equal(TimeSpan.FromSeconds(3300), clock.RefreshWaits.Single());
    }

    [Fact]
    public async Task ATokenAndACredential_FetchBearingTheToken_AndTheCatalogKeepsTheFetchedToken()
    {
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server, new() { ["token"] = "static", ["credential"] = Credential }, new TestAuthClock());
        await catalog.ListNamespacesAsync();
        Assert.Equal("Bearer static", server.TokenRequests.Single().Authorization);
        Assert.Equal("Bearer tok-1", server.Requests.Last().Authorization);
    }

    [Fact]
    public async Task DisposingTheCatalog_StopsItsRefreshes()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer { ExpiresIn = 3600 };
        var catalog = await ConnectAsync(server, new() { ["credential"] = Credential }, clock);
        await clock.ScheduledAsync();
        catalog.Dispose();
        for (int i = 0; i < 100 && clock.Cancelled == 0; i++)
            await Task.Delay(10);
        Assert.Equal(1, clock.Cancelled);
        Assert.Single(server.TokenRequests);
    }

    [Fact]
    public async Task TheAuthType_IsReadFromTheClientsPropertiesOnly()
    {
        // A token the server's configuration overrides in does not turn auth on: Java picks the manager first.
        var server = new FakeServer { Config = """{"defaults":{},"overrides":{"token":"server-tok"}}""" };
        using var catalog = await ConnectAsync(server, new(), new TestAuthClock());
        await catalog.ListNamespacesAsync();
        Assert.All(server.Requests, r => Assert.Null(r.Authorization));
    }

    [Fact]
    public async Task AServerOverriddenTokenWithoutAClientCredential_IsUsedByAnOAuth2Catalog()
    {
        // rest.auth.type=oauth2 with nothing to fetch: the catalog session takes the merged token.
        var server = new FakeServer { Config = """{"defaults":{},"overrides":{"token":"server-tok"}}""" };
        using var catalog = await ConnectAsync(server, new() { ["rest.auth.type"] = "OAuth2" }, new TestAuthClock());
        await catalog.ListNamespacesAsync();
        Assert.Null(server.Requests[0].Authorization);
        Assert.Equal("Bearer server-tok", server.Requests.Last().Authorization);
    }

    [Theory]
    [InlineData("sigv4", typeof(NotSupportedException))]
    [InlineData("google", typeof(NotSupportedException))]
    [InlineData("com.example.MyAuthManager", typeof(ArgumentException))]
    public async Task AnUnsupportedAuthType_IsRefused(string type, Type expected)
    {
        var server = new FakeServer();
        var e = await Assert.ThrowsAnyAsync<Exception>(() => ConnectAsync(server, new() { ["rest.auth.type"] = type }, new TestAuthClock()));
        Assert.IsType(expected, e);
        Assert.Empty(server.Requests);
    }

    [Theory]
    [InlineData("rest.auth.basic.password", "Invalid username: missing required property rest.auth.basic.username")]
    [InlineData("rest.auth.basic.username", "Invalid password: missing required property rest.auth.basic.password")]
    public async Task BasicAuth_NeedsAUsernameAndAPassword(string present, string message)
    {
        var e = await Assert.ThrowsAsync<ArgumentException>(() => ConnectAsync(new FakeServer(),
            new() { ["rest.auth.type"] = "basic", [present] = "x" }, new TestAuthClock()));
        Assert.Equal(message, e.Message);
    }

    [Theory]
    [InlineData("""{"error":"invalid_grant","error_description":"stale"}""", 400, typeof(RestBadRequestException), "Malformed request: invalid_grant: stale")]
    [InlineData("""{"error":"invalid_client"}""", 400, typeof(RestNotAuthorizedException), "Not authorized: invalid_client: null")]
    [InlineData("""{"error":"temporarily_unavailable","error_description":"later"}""", 503, typeof(RestCatalogException), "Unable to process (code: 503, type: temporarily_unavailable): later")]
    [InlineData("""{"error":{"message":"down","type":"X","code":500}}""", 500, typeof(RestCatalogException), """Unable to process (code: 500, type: null): {"error":{"message":"down","type":"X","code":500}}""")]
    public async Task TokenEndpointErrors_AreMappedByTheirOAuthErrorCode(string body, int status, Type expected, string message)
    {
        var server = new FakeServer { TokenFailures = int.MaxValue, TokenFailure = (status, body) };
        var e = await Assert.ThrowsAnyAsync<RestCatalogException>(() => ConnectAsync(server, new() { ["credential"] = Credential }, new TestAuthClock()));
        Assert.IsType(expected, e);
        Assert.Equal(message, e.Message);
    }

    [Theory]
    [InlineData("""{"access_token":"t","token_type":"mac"}""", "Unsupported token type: mac (must be \"bearer\" or \"N_A\")")]
    [InlineData("""{"token_type":"bearer"}""", "Cannot parse missing string: access_token")]
    [InlineData("""{"access_token":"t"}""", "Cannot parse missing string: token_type")]
    public async Task AnInvalidTokenResponse_IsRefused(string body, string message)
    {
        var server = new FakeServer { TokenBody = body };
        var e = await Assert.ThrowsAsync<ArgumentException>(() => ConnectAsync(server, new() { ["credential"] = Credential }, new TestAuthClock()));
        Assert.Equal(message, e.Message);
    }

    [Theory]
    [InlineData("id:secret", "id", "secret")]
    [InlineData("id:sec:ret", "id", "sec:ret")]
    [InlineData("secret", null, "secret")]
    [InlineData(":secret", "", "secret")]
    public void ACredential_SplitsAtItsFirstColon(string credential, string? id, string secret) =>
        Assert.Equal((id, secret), OAuth2Manager.ParseCredential(credential));

    [Fact]
    public void FormBodies_AreEncodedAsJavasUrlEncoderDoes() =>
        Assert.Equal("a+b*._-%7E%3A%2F%C3%A9", OAuth2Manager.FormEncode("a b*._-~:/é"));

    [Fact]
    public async Task TableSessions_AreSharedByToken_AndRefreshedFromTheTablesConfig()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer { TableConfig = new() { ["token"] = "table-tok", ["token-expires-in-ms"] = "60000" } };
        using var catalog = await ConnectAsync(server, new() { ["token"] = "cat-tok" }, clock);
        var identifier = new TableIdentifier(new Namespace(["e"]), "t");

        var first = await catalog.LoadTableAsync(identifier);
        var second = await catalog.LoadTableAsync(identifier);
        Assert.All(server.Requests, r => Assert.Equal("Bearer cat-tok", r.Authorization));
        // One session for the token, refreshed 54 s after the load (60 s minus 10%).
        await clock.ScheduledAsync();
        Assert.Equal(TimeSpan.FromSeconds(54), clock.RefreshWaits.Single());
        Assert.False(clock.HasUnawaitedSchedule);

        await catalog.CommitTableAsync(first, new PropertiesUpdate(first.Metadata).Set("a", "b").Apply());
        await catalog.CommitTableAsync(second, new PropertiesUpdate(second.Metadata).Set("c", "d").Apply());
        Assert.All(server.Requests.Where(r => r.Method == "POST"), r => Assert.Equal("Bearer table-tok", r.Authorization));

        // The table's refresh exchanges its own token, bearing it; the catalog's token is unchanged.
        await clock.FireAndWaitAsync();
        var exchange = server.TokenRequests.Single();
        Assert.Equal("table-tok", exchange.Form["subject_token"]);
        Assert.Equal("Bearer table-tok", exchange.Authorization);
        await catalog.CommitTableAsync(second, new PropertiesUpdate(second.Metadata).Set("e", "f").Apply());
        Assert.Equal("Bearer tok-1", server.Requests.Last().Authorization);
        await catalog.ListNamespacesAsync();
        Assert.Equal("Bearer cat-tok", server.Requests.Last().Authorization);
    }

    [Fact]
    public async Task ASessionLinksToTheManager_OnlyWhileItHasARefreshScheduled()
    {
        var clock = new TestAuthClock();
        using var http = new RestHttp(null, null);
        using var manager = new OAuth2Manager(http, clock.Clock);
        var config = AuthConfig.From(new Dictionary<string, string>(), clock.Clock);

        // A session that never refreshes (an init or parent session) never links.
        Assert.False(new OAuth2Session(manager, config, "t").HoldsRefreshSource);

        var refreshing = new OAuth2Session(manager, config, "t");
        refreshing.Schedule(clock.Now + 60_000);
        Assert.True(refreshing.HoldsRefreshSource);
        await clock.ScheduledAsync();

        // Disposing cancels the waiting refresh and releases the link; again is harmless, and nothing reschedules.
        refreshing.Dispose();
        Assert.False(refreshing.HoldsRefreshSource);
        for (int i = 0; i < 100 && clock.Cancelled == 0; i++)
            await Task.Delay(10);
        Assert.Equal(1, clock.Cancelled);
        refreshing.Dispose();
        refreshing.Schedule(clock.Now + 60_000);
        Assert.False(refreshing.HoldsRefreshSource);
        Assert.Equal("Bearer t", refreshing.Authorization);
    }

    [Fact]
    public async Task ATableSessionUnusedForTheTimeout_IsDropped()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer { TableConfig = new() { ["token"] = "table-tok", ["token-expires-in-ms"] = "60000" } };
        using var catalog = await ConnectAsync(server, new() { ["token"] = "cat-tok", ["auth.session-timeout-ms"] = "1000" }, clock);
        var identifier = new TableIdentifier(new Namespace(["e"]), "t");

        await catalog.LoadTableAsync(identifier);
        await clock.ScheduledAsync();
        clock.Now += 1000;
        await catalog.LoadTableAsync(identifier);
        // The first session was dropped (its refresh cancelled) and a new one made.
        await clock.ScheduledAsync();
        for (int i = 0; i < 100 && clock.Cancelled == 0; i++)
            await Task.Delay(10);
        Assert.Equal(1, clock.Cancelled);
    }

    [Fact]
    public async Task ATableTokenOfAnotherType_IsExchanged_WithTheCatalogsTokenAsActor()
    {
        var clock = new TestAuthClock();
        var server = new FakeServer
        {
            ExpiresIn = 3600,
            TableConfig = new() { ["urn:ietf:params:oauth:token-type:id_token"] = "id-tok" },
        };
        using var catalog = await ConnectAsync(server, new() { ["token"] = "cat-tok" }, clock);
        var table = await catalog.LoadTableAsync(new TableIdentifier(new Namespace(["e"]), "t"));
        var exchange = server.TokenRequests.Single();
        Assert.Equal("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange&scope=catalog&subject_token=id-tok" +
                     "&subject_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aid_token&actor_token=cat-tok" +
                     "&actor_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aaccess_token", exchange.Body);
        Assert.Equal("Bearer cat-tok", exchange.Authorization);
        await catalog.CommitTableAsync(table, new PropertiesUpdate(table.Metadata).Set("a", "b").Apply());
        Assert.Equal("Bearer tok-1", server.Requests.Last().Authorization);
    }

    [Fact]
    public async Task ATableTokenIsIgnored_WithoutOAuth2()
    {
        var server = new FakeServer { TableConfig = new() { ["token"] = "table-tok" } };
        using var catalog = await ConnectAsync(server, new(), new TestAuthClock());
        var table = await catalog.LoadTableAsync(new TableIdentifier(new Namespace(["e"]), "t"));
        await catalog.CommitTableAsync(table, new PropertiesUpdate(table.Metadata).Set("a", "b").Apply());
        Assert.All(server.Requests, r => Assert.Null(r.Authorization));
    }

    [Fact]
    public async Task EachLoadedTable_HasItsOwnResolver()
    {
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server, new(), new TestAuthClock());
        var identifier = new TableIdentifier(new Namespace(["e"]), "t");
        var first = await catalog.LoadTableAsync(identifier);
        var second = await catalog.LoadTableAsync(identifier);
        Assert.NotNull(first.Resolver);
        Assert.NotSame(first.Resolver, second.Resolver);
        Assert.Null(first.Resolver!.Fallback);
        Assert.Empty(catalog.Rest.GetTableConfig(first));
        Assert.Empty(catalog.Rest.GetStorageCredentials(first));
    }

    [Fact]
    public async Task AFailedAppendIsReconciled_WithTheTablesToken_AndKeepsItsResolver()
    {
        var server = new FakeServer { TableConfig = new() { ["token"] = "table-tok" }, CommitStatus = 503 };
        using var catalog = await ConnectAsync(server, new() { ["token"] = "cat-tok" }, new TestAuthClock());
        var table = await catalog.LoadTableAsync(new TableIdentifier(new Namespace(["e"]), "t"));

        var snapshot = new Snapshot(42, null, 1, table.Metadata.LastUpdatedMs + 1, "file:/t/metadata/snap-42.avro",
            new Dictionary<string, string> { ["operation"] = "append" }, SchemaId: 0);
        var appended = table.Metadata with
        {
            Snapshots = [snapshot],
            CurrentSnapshotId = 42,
            Refs = new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(42) },
            LastSequenceNumber = 1,
            SnapshotLog = [new SnapshotLogEntry(snapshot.TimestampMs, 42)],
        };
        // The server wrote the append, then failed: the reload that finds it bears the table's token too.
        var reconciled = await catalog.CommitTableAsync(table, appended);
        Assert.Equal(42, reconciled.Metadata.CurrentSnapshotId);
        var lastTwo = server.Requests.Skip(server.Requests.Count - 2).ToList();
        Assert.Equal(["POST", "GET"], lastTwo.Select(r => r.Method));
        Assert.All(lastTwo, r => Assert.Equal("Bearer table-tok", r.Authorization));
        Assert.Same(table.Resolver, reconciled.Resolver);
    }

    [Fact]
    public async Task AFailedCommitThatOnlyAddsASnapshot_WithNoRef_IsReconciled()
    {
        // Java's expectedSnapshotIdIfSnapshotAddOnly accepts an add-snapshot with no set-snapshot-ref for main.
        var server = new FakeServer { CommitStatus = 503 };
        using var catalog = await ConnectAsync(server, new(), new TestAuthClock());
        var table = await catalog.LoadTableAsync(new TableIdentifier(new Namespace(["e"]), "t"));
        var snapshot = new Snapshot(42, null, 1, table.Metadata.LastUpdatedMs + 1, "file:/t/metadata/snap-42.avro",
            new Dictionary<string, string> { ["operation"] = "append" }, SchemaId: 0);
        var added = table.Metadata with { Snapshots = [snapshot], LastSequenceNumber = 1 };
        var commit = TableCommit.Diff(table.Metadata, added);
        Assert.Equal(["add-snapshot"], commit.Updates.Select(u => u.GetType().Name == "AddSnapshot" ? "add-snapshot" : u.GetType().Name));

        var reconciled = await catalog.CommitTableAsync(table, added);
        Assert.Contains(reconciled.Metadata.Snapshots, s => s.SnapshotId == 42);
        Assert.Null(reconciled.Metadata.CurrentSnapshotId);
        Assert.Equal("GET", server.Requests.Last().Method);
    }

    [Fact]
    public async Task TheSessionsAuthorization_ReplacesAConfiguredHeader()
    {
        var server = new FakeServer();
        using var catalog = await ConnectAsync(server,
            new() { ["token"] = "tok", ["header.Authorization"] = "Bearer configured" }, new TestAuthClock());
        await catalog.ListNamespacesAsync();
        Assert.All(server.Requests, r => Assert.Equal("Bearer tok", r.Authorization));
        Assert.All(server.Headers, h => Assert.Single(h.GetValues("Authorization")));

        // Without a session token the configured header is sent, as Java sends header.* properties.
        using var plain = await ConnectAsync(server, new() { ["header.Authorization"] = "Bearer configured" }, new TestAuthClock());
        await plain.ListNamespacesAsync();
        Assert.Equal("Bearer configured", server.Requests.Last().Authorization);
    }

    private static string Jwt(long exp, string subject = "x")
    {
        static string B64(string s) => Convert.ToBase64String(Encoding.UTF8.GetBytes(s)).TrimEnd('=').Replace('+', '-').Replace('/', '_');
        return B64("""{"alg":"none"}""") + "." + B64("{\"exp\":" + exp + ",\"sub\":\"" + subject + "\"}") + ".sig";
    }

    private static async Task<ValidatingRestCatalog> ConnectAsync(
        FakeServer server, Dictionary<string, string> properties, TestAuthClock clock) =>
        TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions
        {
            Uri = new Uri("http://catalog.test/"),
            HttpMessageHandler = server,
            Properties = properties,
            Delay = (_, _) => Task.CompletedTask,
            AuthClock = clock.Clock,
        }));

    private sealed record Request(string Method, string Path, string? Authorization, string? Body)
    {
        public Dictionary<string, string> Form => (Body ?? "").Split('&')
            .Select(p => p.Split(['='], 2))
            .ToDictionary(p => WebUtility.UrlDecode(p[0]), p => WebUtility.UrlDecode(p[1]));
    }

    /// <summary>A token endpoint that issues <c>tok-1</c>, <c>tok-2</c>, ..., and a catalog with table <c>e.t</c> whose
    /// load response carries <see cref="TableConfig"/>.</summary>
    private sealed class FakeServer : HttpMessageHandler
    {
        private readonly object _lock = new();
        private readonly List<Request> _requests = [];
        private TableMetadata _table = TableMetadata.Create(new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)]), location: "file:/t");
        private int _tokens;
        private int _version;

        public string Config { get; init; } = """{"defaults":{},"overrides":{}}""";

        public int? ExpiresIn { get; init; }

        /// <summary>When set, the tokens issued are JWTs that expire this long after <see cref="Now"/>.</summary>
        public int? JwtLifetimeSeconds { get; init; }

        public Func<long> Now { get; init; } = () => 0;

        public List<string> Issued { get; } = [];

        public string? TokenBody { get; init; }

        public int TokenFailures { get; set; }

        public (int Status, string Body) TokenFailure { get; init; } = (500, """{"error":"server_error"}""");

        public Dictionary<string, string> TableConfig { get; init; } = [];

        /// <summary>The status a commit answers with, after applying it.</summary>
        public int CommitStatus { get; init; } = 200;

        /// <summary>Every request's headers.</summary>
        public List<System.Net.Http.Headers.HttpRequestHeaders> Headers { get; } = [];

        public IReadOnlyList<Request> Requests
        {
            get { lock (_lock) return _requests.ToList(); }
        }

        public IReadOnlyList<Request> TokenRequests => Requests.Where(r => r.Path == "/v1/oauth/tokens").ToList();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var path = request.RequestUri!.AbsolutePath;
            var body = request.Content is null ? null : await request.Content.ReadAsStringAsync();
            var authorization = request.Headers.Authorization?.ToString();
            lock (_lock)
            {
                _requests.Add(new Request(request.Method.Method, path, authorization, body));
                Headers.Add(request.Headers);
            }

            if (path == "/v1/oauth/tokens")
            {
                Assert.Equal("application/x-www-form-urlencoded", request.Content!.Headers.ContentType!.ToString());
                if (TokenFailures > 0)
                {
                    TokenFailures--;
                    return Respond(TokenFailure.Status, TokenFailure.Body);
                }
                if (TokenBody is not null)
                    return Respond(200, TokenBody);
                int n = Interlocked.Increment(ref _tokens);
                var issued = JwtLifetimeSeconds is { } lifetime ? Jwt(Now() / 1000 + lifetime, "tok-" + n) : "tok-" + n;
                lock (_lock)
                    Issued.Add(issued);
                var token = new JsonObject
                {
                    ["access_token"] = issued, ["token_type"] = "bearer",
                    ["issued_token_type"] = "urn:ietf:params:oauth:token-type:access_token",
                };
                if (ExpiresIn is { } seconds)
                    token["expires_in"] = seconds;
                return Respond(200, token.ToJsonString());
            }
            if (path == "/v1/config")
                return Respond(200, Config);
            if (path == "/v1/namespaces/e/tables/t")
            {
                if (request.Method == HttpMethod.Post)
                {
                    var commit = IcebergJsonSerializer.Deserialize<TableCommit>(body!);
                    lock (_lock)
                        _table = commit.Apply(_table);
                    if (CommitStatus != 200)
                        return Respond(CommitStatus, """{"error":{"message":"down","type":"X","code":503}}""");
                }
                var config = new JsonObject();
                foreach (var (key, value) in TableConfig)
                    config[key] = value;
                lock (_lock)
                    return Respond(200, new JsonObject
                    {
                        ["metadata-location"] = "m" + Interlocked.Increment(ref _version),
                        ["metadata"] = JsonNode.Parse(IcebergJsonSerializer.Serialize(_table)),
                        ["config"] = config,
                    }.ToJsonString());
            }
            return Respond(200, """{"namespaces":[],"next-page-token":null}""");
        }

        private static HttpResponseMessage Respond(int status, string body) =>
            new((HttpStatusCode)status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
    }
}
