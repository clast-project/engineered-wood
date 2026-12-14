// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary><see cref="RestCatalog"/>'s behaviour the transcripts do not show, each as Iceberg Java 1.12's client
/// behaves (from its bytecode) or as <see cref="ICatalog"/> says.</summary>
public class RestCatalogTests
{
    private static readonly TableIdentifier Id = new(new Namespace(["e"]), "t");

    [Fact]
    public async Task ADroppedConnection_IsRetried_ButARefusedOneIsNot()
    {
        var dropped = new Handler((r, n) => IsTable(r) && n == 1 ? throw new HttpRequestException("reset", new IOException("reset")) : null);
        using (var catalog = await Connect(dropped))
            await catalog.LoadTableAsync(Id);
        Assert.Equal(2, dropped.Requests.Count(r => r.Path.EndsWith("/tables/t", StringComparison.Ordinal)));

        // Java does not retry a refused connection, an unknown host or a TLS failure.
        var refused = new Handler((r, n) => IsTable(r) && n == 1
            ? throw new HttpRequestException("refused", new SocketException((int)SocketError.ConnectionRefused))
            : null);
        using (var catalog = await Connect(refused))
            await Assert.ThrowsAsync<HttpRequestException>(() => catalog.LoadTableAsync(Id));
        Assert.Single(refused.Requests, r => r.Path.EndsWith("/tables/t", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ListingTables_ThatTheServerDoesNotList_IsEmpty()
    {
        var handler = new Handler(config: """{"defaults":{},"overrides":{},"endpoints":["GET /v1/{prefix}/namespaces"]}""");
        using var catalog = await Connect(handler);

        Assert.Empty(await catalog.ListTablesAsync(Id.Namespace));
        Assert.DoesNotContain(handler.Requests, r => r.Path.EndsWith("/tables", StringComparison.Ordinal));
    }

    /// <summary>An operation whose endpoint the configuration does not list is refused without a request, with Java's
    /// message (TestData/rest-client's probe: a drop on such a server is "Server does not support endpoint: ...").
    /// Without the load endpoint, a table does not exist.</summary>
    [Fact]
    public async Task AnOperationTheServerDoesNotList_IsRefusedHere()
    {
        var handler = new Handler(config: """
            {"defaults":{},"overrides":{},"endpoints":["GET /v1/{prefix}/namespaces","POST /v1/{prefix}/namespaces",
             "GET /v1/{prefix}/namespaces/{namespace}","POST /v1/{prefix}/namespaces/{namespace}/tables"]}
            """);
        using var catalog = await Connect(handler);
        var created = await catalog.CreateTableAsync(Id, new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)]));
        int connected = handler.Requests.Count;

        var e = await Assert.ThrowsAsync<NotSupportedException>(() => catalog.DropTableAsync(Id));
        Assert.Equal("Server does not support endpoint: DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}", e.Message);
        await Assert.ThrowsAsync<NotSupportedException>(() => catalog.DropNamespaceAsync(Id.Namespace));
        await Assert.ThrowsAsync<NotSupportedException>(() => catalog.RenameTableAsync(Id, new TableIdentifier(Id.Namespace, "u")));
        await Assert.ThrowsAsync<NotSupportedException>(() => catalog.UpdateNamespacePropertiesAsync(Id.Namespace, ["k"]));
        await Assert.ThrowsAsync<NotSupportedException>(() => catalog.Rest.RegisterTableAsync(Id, "file:/t/metadata/v1.json"));
        await Assert.ThrowsAsync<NoSuchTableException>(() => catalog.LoadTableAsync(Id));
        Assert.False(await catalog.TableExistsAsync(Id));
        await Assert.ThrowsAsync<NotSupportedException>(() => catalog.CommitTableAsync(created, WithProperty(created.Metadata)));
        Assert.Equal(connected, handler.Requests.Count);

        // What it does list goes through.
        Assert.True(await catalog.NamespaceExistsAsync(Id.Namespace));
    }

    /// <summary>Java reconciles by reloading the table; a server that cannot load tables leaves the outcome unknown,
    /// with no reload sent.</summary>
    [Fact]
    public async Task AFailedAppend_OnAServerThatCannotLoadTables_StaysUnknown()
    {
        var handler = new Handler((r, _) => r.Method == HttpMethod.Post && IsTable(r) ? Respond(502, "{}") : null, config: """
            {"defaults":{},"overrides":{},"endpoints":["POST /v1/{prefix}/namespaces/{namespace}/tables",
             "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}
            """);
        using var catalog = await Connect(handler);
        var created = await catalog.CreateTableAsync(Id, new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)]));
        var loaded = created.Metadata;
        var snapshot = new Snapshot(42, null, 1, loaded.LastUpdatedMs + 1, "file:/t/metadata/snap-42.avro",
            new Dictionary<string, string> { ["operation"] = "append" }, SchemaId: 0);
        var appended = loaded with
        {
            Snapshots = [snapshot],
            CurrentSnapshotId = 42,
            Refs = new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(42) },
            LastSequenceNumber = 1,
            SnapshotLog = [new SnapshotLogEntry(snapshot.TimestampMs, 42)],
        };

        await Assert.ThrowsAsync<CommitStateUnknownException>(() => catalog.CommitTableAsync(created, appended));
        Assert.DoesNotContain(handler.Requests, r => r.Method == "GET" && r.Path.EndsWith("/tables/t", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TheConfigurationsUri_TakesOver()
    {
        var handler = new Handler(config: """{"defaults":{},"overrides":{"uri":"http://elsewhere.test/base"}}""");
        using var catalog = await Connect(handler);

        await catalog.LoadTableAsync(Id);
        Assert.Equal("http://elsewhere.test/base/v1/namespaces/e/tables/t?snapshots=all", handler.Requests[^1].Uri);
    }

    [Fact]
    public async Task AConfigurationsDefaultUri_DoesNotReplaceTheClients()
    {
        var handler = new Handler(config: """{"defaults":{"uri":"http://elsewhere.test/"},"overrides":{}}""");
        using var catalog = await Connect(handler);

        await catalog.LoadTableAsync(Id);
        Assert.Equal("http://catalog.test/v1/namespaces/e/tables/t?snapshots=all", handler.Requests[^1].Uri);
    }

    /// <summary>A commit whose connection fails once it could have reached the server may have been written: an append
    /// is reconciled, anything else is unknown. A connection that was never made fails as it is.</summary>
    [Fact]
    public async Task ACommitWhoseConnectionFails_IsReconciledOrUnknown()
    {
        var loaded = Loaded();
        var snapshot = new Snapshot(42, null, 1, loaded.LastUpdatedMs + 1, "file:/t/metadata/snap-42.avro",
            new Dictionary<string, string> { ["operation"] = "append" }, SchemaId: 0);
        var appended = loaded with
        {
            Snapshots = [snapshot],
            CurrentSnapshotId = 42,
            Refs = new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(42) },
            LastSequenceNumber = 1,
            SnapshotLog = [new SnapshotLogEntry(snapshot.TimestampMs, 42)],
        };
        HttpResponseMessage? Drop(HttpRequestMessage r, int _) =>
            r.Method == HttpMethod.Post ? throw new HttpRequestException("reset", new IOException("reset")) : null;

        // The server wrote the append before the connection dropped: reloading finds its snapshot.
        var written = new Handler(Drop, load: () => loaded);
        using (var catalog = await Connect(written))
        {
            var table = await catalog.LoadTableAsync(Id);
            written.Load = () => appended;
            Assert.Equal(42, (await catalog.CommitTableAsync(table, appended)).Metadata.CurrentSnapshotId);
        }

        var properties = WithProperty(loaded);
        using (var catalog = await Connect(new Handler(Drop, load: () => loaded)))
        {
            var e = await Assert.ThrowsAsync<CommitStateUnknownException>(async () => await catalog.CommitTableAsync(await catalog.LoadTableAsync(Id), properties));
            Assert.IsType<HttpRequestException>(e.InnerException);
        }

        var refused = new Handler((r, _) => r.Method == HttpMethod.Post
            ? throw new HttpRequestException("refused", new SocketException((int)SocketError.ConnectionRefused))
            : null, load: () => loaded);
        using (var catalog = await Connect(refused))
            await Assert.ThrowsAsync<HttpRequestException>(async () => await catalog.CommitTableAsync(await catalog.LoadTableAsync(Id), properties));
    }

    [Fact]
    public async Task AConfigurationRefused_IsAnError()
    {
        var handler = new Handler((r, _) => r.RequestUri!.AbsolutePath == "/v1/config"
            ? Respond(404, """{"error":{"message":"no warehouse w","type":"NoSuchWarehouseException","code":404}}""")
            : null);
        var e = await Assert.ThrowsAsync<RestCatalogException>(() => Connect(handler));
        Assert.Equal("no warehouse w", e.Message);
    }

    /// <summary>As <see cref="ICatalog.CommitTableAsync(Table, TableMetadata, CancellationToken)"/> says, and as the other catalogs refuse it: a base this
    /// catalog did not return, built by hand or loaded elsewhere, is refused before anything is sent.</summary>
    [Fact]
    public async Task ACommitOnABaseFromElsewhere_IsRefused()
    {
        var handler = new Handler();
        using var catalog = await Connect(handler);
        var table = await catalog.LoadTableAsync(Id);
        using var other = await Connect(new Handler(load: () => table.Metadata));
        var elsewhere = await other.LoadTableAsync(Id);

        foreach (var foreign in new[] { new Table(Id, table.Metadata, table.MetadataLocation), elsewhere })
            await Assert.ThrowsAsync<ArgumentException>(() => catalog.CommitTableAsync(foreign, WithProperty(table.Metadata)));
        Assert.DoesNotContain(handler.Requests, r => r.Method == "POST");
        // Its own table commits.
        await catalog.CommitTableAsync(table, WithProperty(table.Metadata));
    }

    /// <summary>Java reads <c>rest.client.max-retries</c> with <c>Integer.parseInt</c>, which refuses what is not
    /// an integer.</summary>
    [Fact]
    public async Task AMaxRetriesThatIsNotAnInteger_IsRefused()
    {
        foreach (var value in new[] { "two", "2.0", " 2", "" })
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(async () => TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions
            {
                Uri = new Uri("http://catalog.test/"),
                HttpMessageHandler = new Handler(),
                Properties = new Dictionary<string, string> { ["rest.client.max-retries"] = value },
            })));
            Assert.Equal($"For input string: \"{value}\"", e.Message);
        }
    }

    [Fact]
    public async Task ACommitThatChangesNothing_SendsNothing()
    {
        var handler = new Handler();
        using var catalog = await Connect(handler);
        var table = await catalog.LoadTableAsync(Id);

        Assert.Same(table, await catalog.CommitTableAsync(table, table.Metadata));
        Assert.DoesNotContain(handler.Requests, r => r.Method == "POST");
    }

    /// <summary>An operation's own requirements follow those <see cref="TableCommit.Diff"/> derives, without
    /// repeating one of them (#1161).</summary>
    [Fact]
    public async Task ACommitsOwnRequirements_AreSentAfterDiffs()
    {
        var handler = new Handler();
        using var catalog = await Connect(handler);
        var table = await catalog.LoadTableAsync(Id);

        await catalog.CommitTableAsync(table, WithProperty(table.Metadata),
            [new TableRequirement.AssertRefSnapshotId("main", null), new TableRequirement.AssertTableUuid(table.Metadata.TableUuid)]);

        var body = JsonNode.Parse(handler.Requests.Single(r => r.Method == "POST").Body!)!;
        var requirements = body["requirements"]!.AsArray();
        Assert.Equal(["assert-table-uuid", "assert-ref-snapshot-id"], requirements.Select(r => (string)r!["type"]!));
        Assert.Equal("main", (string)requirements[1]!["ref"]!);
        Assert.Null(requirements[1]!["snapshot-id"]);
    }

    /// <summary>A requirement that does not hold for the base was not decided from it: a misuse, refused before
    /// anything is sent.</summary>
    [Fact]
    public async Task ARequirementTheBaseDoesNotMeet_IsRefused()
    {
        var handler = new Handler();
        using var catalog = await Connect(handler);
        var table = await catalog.LoadTableAsync(Id);

        await Assert.ThrowsAsync<ArgumentException>(() => catalog.CommitTableAsync(table, WithProperty(table.Metadata),
            [new TableRequirement.AssertRefSnapshotId("main", 5)]));
        Assert.DoesNotContain(handler.Requests, r => r.Method == "POST");
    }

    [Fact]
    public async Task ACommitOfAnotherTablesMetadata_IsRefused()
    {
        var handler = new Handler();
        using var catalog = await Connect(handler);
        var table = await catalog.LoadTableAsync(Id);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            catalog.CommitTableAsync(table, table.Metadata with { TableUuid = Guid.NewGuid().ToString() }));
        Assert.DoesNotContain(handler.Requests, r => r.Method == "POST");
    }

    /// <summary>
    /// With idempotency keys a commit is retried after a <c>5xx</c> or a dropped connection, and the attempt that failed
    /// may have been written. Whatever refuses the retry (a 409, 400, 401, 403 or 404) then says nothing about the commit:
    /// the outcome is unknown, not a refusal that would let the caller delete the files the commit references (#1123).
    /// </summary>
    [Theory]
    [InlineData(400, "BadRequestException")]
    [InlineData(401, "NotAuthorizedException")]
    [InlineData(403, "ForbiddenException")]
    [InlineData(404, "NoSuchTableException")]
    [InlineData(409, "CommitFailedException")]
    public Task ARetryRefusedAfterAFailedAttempt_IsOfUnknownOutcome(int status, string type)
    {
        string refusal = "{\"error\":{\"message\":\"no\",\"type\":\"" + type + "\",\"code\":" + status + "}}";
        return CheckAsync(status, refusal);
    }

    /// <summary>A 400 of type <c>IllegalArgumentException</c> is an <see cref="ArgumentException"/>, as Java's is, and
    /// after a failed attempt says no more about the commit than any other refusal (#1123).</summary>
    [Fact]
    public Task ARetryRefusedAsAnIllegalArgument_IsOfUnknownOutcome() =>
        CheckAsync(400, """{"error":{"message":"no","type":"IllegalArgumentException","code":400}}""", typeof(ArgumentException));

    private static async Task CheckAsync(int status, string refusal, Type? alsoA = null)
    {
        int posts = 0;
        var handler = new Handler(
            (r, _) => r.Method == HttpMethod.Post && IsTable(r) ? (++posts == 1 ? Respond(503, "{}") : Respond(status, refusal)) : null,
            config: """{"defaults":{},"overrides":{},"idempotency-key-lifetime":"PT30M"}""");
        using var catalog = await Connect(handler);
        var table = await catalog.LoadTableAsync(Id);

        var e = await Assert.ThrowsAsync<CommitStateUnknownException>(
            () => catalog.CommitTableAsync(table, WithProperty(table.Metadata)));

        Assert.Contains($"its retry was answered {status}", e.Message);
        Assert.Equal(2, handler.Requests.Count(r => r.Method == "POST" && r.Path.EndsWith("/tables/t", StringComparison.Ordinal)));

        // Without a failed attempt before it, the same answer is a refusal.
        var once = new Handler((r, _) => r.Method == HttpMethod.Post && IsTable(r) ? Respond(status, refusal) : null,
            config: """{"defaults":{},"overrides":{},"idempotency-key-lifetime":"PT30M"}""");
        using var refused = await Connect(once);
        var again = await refused.LoadTableAsync(Id);
        var thrown = await Record.ExceptionAsync(() => refused.CommitTableAsync(again, WithProperty(again.Metadata)));
        Assert.IsAssignableFrom<ICleanableFailure>(thrown);
        if (alsoA is not null)
            Assert.IsAssignableFrom(alsoA, thrown);
    }

    /// <summary>Java reconciles only a commit that adds one snapshot and sets <c>main</c> to it; anything else after a
    /// <c>5xx</c> stays unknown, even when the server did write it.</summary>
    [Fact]
    public async Task AFailedCommit_ThatIsNotJustAnAppend_StaysUnknown()
    {
        var loaded = Loaded();
        var snapshot = new Snapshot(42, null, 1, loaded.LastUpdatedMs + 1, "file:/t/metadata/snap-42.avro",
            new Dictionary<string, string> { ["operation"] = "append" }, SchemaId: 0);
        var appended = loaded with
        {
            Snapshots = [snapshot],
            CurrentSnapshotId = 42,
            Refs = new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(42) },
            LastSequenceNumber = 1,
        };

        // An append with a property change; a snapshot added off main; and one added while main moves to another.
        var older = snapshot with { SnapshotId = 41, TimestampMs = loaded.LastUpdatedMs };
        var cases = new[]
        {
            (loaded, appended with { Properties = appended.Properties.Concat([new KeyValuePair<string, string>("k", "v")]).ToDictionary(p => p.Key, p => p.Value) }),
            (loaded, appended with { CurrentSnapshotId = null, Refs = new Dictionary<string, SnapshotRef> { ["b"] = SnapshotRef.Branch(42) } }),
            (loaded with { Snapshots = [older], LastSequenceNumber = 1 },
             appended with { Snapshots = [older, snapshot with { SequenceNumber = 2 }], CurrentSnapshotId = 41, LastSequenceNumber = 2,
                             Refs = new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(41) } }),
        };
        foreach (var (current, updated) in cases)
        {
            // The server writes it, then fails.
            var handler = new Handler((r, _) => r.Method == HttpMethod.Post ? Respond(502, "{}") : null, load: () => current);
            using var catalog = await Connect(handler);
            var table = await catalog.LoadTableAsync(Id);
            handler.Load = () => updated;
            await Assert.ThrowsAsync<CommitStateUnknownException>(() => catalog.CommitTableAsync(table, updated));
        }
    }

    [Fact]
    public async Task RenamingOntoATable_NamesTheTarget()
    {
        var handler = new Handler((r, _) => r.RequestUri!.AbsolutePath.EndsWith("/rename", StringComparison.Ordinal)
            ? Respond(409, """{"error":{"message":"exists","type":"AlreadyExistsException","code":409}}""")
            : null);
        using var catalog = await Connect(handler);
        var to = new TableIdentifier(Id.Namespace, "u");

        var e = await Assert.ThrowsAsync<TableAlreadyExistsException>(() => catalog.RenameTableAsync(Id, to));
        Assert.Equal(to, e.Identifier);
    }

    [Fact]
    public async Task Exists_AnswersOnlyForAMissingItem()
    {
        var handler = new Handler((_, _) => Respond(403, """{"error":{"message":"no","type":"ForbiddenException","code":403}}"""));
        handler.Allow("/v1/config");
        using var catalog = await Connect(handler);

        await Assert.ThrowsAsync<RestForbiddenException>(() => catalog.TableExistsAsync(Id));
        await Assert.ThrowsAsync<RestForbiddenException>(() => catalog.NamespaceExistsAsync(Id.Namespace));
    }

    [Fact]
    public async Task Bodies_KeepTextAsItIs_AsJavasDo()
    {
        var handler = new Handler();
        using var catalog = await Connect(handler);

        await catalog.CreateNamespaceAsync(new Namespace(["é+<x>"]));
        var body = handler.Requests.Single(r => r.Method == "POST").Body!;
        Assert.Contains("é+<x>", body);
        Assert.DoesNotContain("\\u", body);
    }

    private static TableMetadata WithProperty(TableMetadata metadata) =>
        metadata with { Properties = metadata.Properties.Concat([new KeyValuePair<string, string>("k", "v")]).ToDictionary(p => p.Key, p => p.Value) };

    private static bool IsTable(HttpRequestMessage request) => request.RequestUri!.AbsolutePath.EndsWith("/tables/t", StringComparison.Ordinal);

    private static Task<ValidatingRestCatalog> Connect(Handler handler) => ConnectAsync(handler);

    private static async Task<ValidatingRestCatalog> ConnectAsync(Handler handler) =>
        TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions { Uri = new Uri("http://catalog.test/"), HttpMessageHandler = handler, Delay = (_, _) => Task.CompletedTask }));

    private static TableMetadata Loaded() =>
        TableMetadata.Create(new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)]), location: "file:/t");

    private static HttpResponseMessage Respond(int status, string body) =>
        new((HttpStatusCode)status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

    private sealed record Request(string Method, string Uri, string Path, string? Body);

    /// <summary>A catalog with namespace <c>e</c> and table <c>e.t</c>. <c>fault</c> answers a request first (given it
    /// and its number among requests to the same path), or passes it on with <see langword="null"/>.</summary>
    private sealed class Handler(
        Func<HttpRequestMessage, int, HttpResponseMessage?>? fault = null,
        string config = """{"defaults":{},"overrides":{}}""",
        Func<TableMetadata>? load = null) : HttpMessageHandler
    {
        private readonly TableMetadata _table = Loaded();
        private readonly HashSet<string> _allowed = [];

        public List<Request> Requests { get; } = [];

        public Func<TableMetadata>? Load { get; set; } = load;

        public void Allow(string path) => _allowed.Add(path);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var path = request.RequestUri!.AbsolutePath;
            var body = request.Content is null ? null : await request.Content.ReadAsStringAsync();
            Requests.Add(new Request(request.Method.Method, request.RequestUri.AbsoluteUri, path, body));
            int n = Requests.Count(r => r.Path == path);
            if (!_allowed.Contains(path) && fault?.Invoke(request, n) is { } faulted)
                return faulted;
            if (path == "/v1/config")
                return Respond(200, config);
            if ((path.EndsWith("/tables/t", StringComparison.Ordinal) && request.Method != HttpMethod.Delete && request.Method != HttpMethod.Head) ||
                (request.Method == HttpMethod.Post && (path.EndsWith("/tables", StringComparison.Ordinal) || path.EndsWith("/register", StringComparison.Ordinal))))
            {
                var metadata = Load?.Invoke() ?? _table;
                return Respond(200, new JsonObject
                {
                    ["metadata-location"] = "m" + n,
                    ["metadata"] = JsonNode.Parse(IcebergJsonSerializer.Serialize(metadata)),
                }.ToJsonString());
            }
            return Respond(200, """{"namespace":["e"],"properties":{}}""");
        }
    }
}
