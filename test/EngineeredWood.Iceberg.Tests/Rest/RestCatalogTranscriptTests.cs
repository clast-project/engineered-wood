// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Net.Http;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// <para><see cref="RestCatalog"/> against what Iceberg Java 1.12's <c>RESTCatalog</c> sent for the same steps
/// (<c>TestData/rest-client/crud.txt</c>, recorded by <c>Probe.java</c>). The server replays Java's responses; each
/// request EW sends must be one Java sent, with the same method, path, query and body, and every change Java sent
/// (each POST and DELETE) EW must send too, carrying the configured headers and, as Java's did, an
/// <c>Idempotency-Key</c>.</para>
/// <para>Java's client also reloaded a table before each commit and drop; EW commits against the table it holds, so
/// those GETs go unserved. Both authenticate with the same credential: the token request and every request's
/// <c>Authorization</c> must match Java's. Java's stage-create, replace and multi-table transactions have no EW
/// counterpart.</para>
/// </summary>
public class RestCatalogTranscriptTests
{
    private static readonly Namespace Db = new(["db"]);
    private static readonly Namespace Odd = new(["db", "sp ace/x%+é"]);

    private static readonly Schema Schema = new(0,
    [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "data", IcebergType.String, false),
    ]);

    [Fact]
    public async Task EachStep_SendsWhatJavaSent()
    {
        var sections = RestTranscript.Load("crud.txt");
        RestSection Step(string name) => RestTranscript.Section(sections, "CRUD: " + name);
        var server = new ReplayHandler(Step("initialize (credential + warehouse + header.*)").Exchanges);

        using var catalog = TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions
        {
            Uri = new Uri("http://catalog.test/"),
            Warehouse = "wh 1/x",
            HttpMessageHandler = server,
            Properties = new Dictionary<string, string>
            {
                ["credential"] = "client1:test-secret",
                ["header.X-Custom"] = "foo",
                ["header.X-Iceberg-Access-Delegation"] = "vended-credentials",
                ["clientwins"] = "client",
                ["clientloses"] = "client",
            },
        }));
        // defaults < client < overrides
        Assert.Equal("server-default", catalog.Rest.Properties["d1"]);
        Assert.Equal("client", catalog.Rest.Properties["clientwins"]);
        Assert.Equal("server-override", catalog.Rest.Properties["clientloses"]);
        Assert.Equal("pfx", catalog.Rest.Properties["prefix"]);
        Done(server);

        await Replay(server, Step("createNamespace"), async () =>
        {
            await catalog.CreateNamespaceAsync(Db, new Dictionary<string, string> { ["owner"] = "me" });
            await catalog.CreateNamespaceAsync(Odd);
            await Assert.ThrowsAsync<NamespaceAlreadyExistsException>(() => catalog.CreateNamespaceAsync(Db));
            foreach (var name in new[] { "n0", "n1", "n2" })
                await catalog.CreateNamespaceAsync(new Namespace([name]));
        });

        await Replay(server, Step("listNamespaces (rest-page-size=2 from config defaults)"), async () =>
        {
            Assert.Equal(["db", "n0", "n1", "n2"], (await catalog.ListNamespacesAsync()).Select(n => n.ToString()));
            Assert.Equal([Odd], await catalog.ListNamespacesAsync(Db));
        });

        await Replay(server, Step("namespace exists/load/properties"), async () =>
        {
            Assert.True(await catalog.NamespaceExistsAsync(Odd));
            Assert.False(await catalog.NamespaceExistsAsync(new Namespace(["nope"])));
            Assert.Equal("me", (await catalog.GetNamespacePropertiesAsync(Db))["owner"]);
            await catalog.UpdateNamespacePropertiesAsync(Db, updates: new Dictionary<string, string> { ["k"] = "v" });
            await catalog.UpdateNamespacePropertiesAsync(Db, removals: ["k"]);
        });

        var t1 = new TableIdentifier(Odd, "t 1/%");
        Table? loaded = null;
        await Replay(server, Step("createTable"), async () =>
        {
            await catalog.CreateTableAsync(t1, Schema, properties: new Dictionary<string, string> { ["p1"] = "v1" });
            await catalog.CreateTableAsync(new TableIdentifier(Odd, "t2"), Schema, PartitionSpec.Unpartitioned);
            await catalog.CreateTableAsync(new TableIdentifier(Odd, "t3"), Schema, PartitionSpec.Unpartitioned);
            await Assert.ThrowsAsync<TableAlreadyExistsException>(() => catalog.CreateTableAsync(t1, Schema, PartitionSpec.Unpartitioned));
        });

        await Replay(server, Step("listTables"), async () =>
            Assert.Equal(["t 1/%", "t2", "t3"], (await catalog.ListTablesAsync(Odd)).Select(t => t.Name)));

        await Replay(server, Step("tableExists"), async () =>
        {
            Assert.True(await catalog.TableExistsAsync(t1));
            Assert.False(await catalog.TableExistsAsync(new TableIdentifier(Odd, "nope")));
        });

        await Replay(server, Step("loadTable"), async () =>
        {
            loaded = await catalog.LoadTableAsync(t1);
            await catalog.LoadTableAsync(t1);
            await Assert.ThrowsAsync<NoSuchTableException>(() => catalog.LoadTableAsync(new TableIdentifier(Odd, "nope")));
        });

        // Each commit: the table as Java loaded it, changed as Java's request changes it. EW's Diff must send that request.
        Table? table = null;
        foreach (var name in new[] { "commit updateProperties", "commit append", "commit schema change" })
        {
            var step = Step(name);
            // The table as EW loaded it, which is the version Java loaded before this commit.
            if (table is null)
            {
                table = loaded!;
                Assert.Equal(LoadedTable(t1, step.Exchanges.First(e => e.Method == "GET")).MetadataLocation, table.MetadataLocation);
            }
            var sent = step.Exchanges.Single(e => e.Method == "POST");
            var change = IcebergJsonSerializer.Deserialize<TableCommit>(sent.Body!);
            var updated = change.Apply(table.Metadata, null, () => table.Metadata.LastUpdatedMs);
            var current = table;
            await Replay(server, step, async () => table = await catalog.CommitTableAsync(current, updated));
            Assert.Equal(JsonNode.Parse(sent.ResponseBody)!["metadata-location"]!.GetValue<string>(), table.MetadataLocation);
        }

        await Replay(server, Step("rename"), () =>
            catalog.RenameTableAsync(new TableIdentifier(Odd, "t3"), new TableIdentifier(Db, "t3r")));

        await Replay(server, Step("drop"), async () =>
        {
            await catalog.DropTableAsync(new TableIdentifier(Odd, "t2"));
            await catalog.DropTableAsync(new TableIdentifier(Db, "t3r"), purge: true);
            // Java answers false; ICatalog throws.
            await Assert.ThrowsAsync<NoSuchTableException>(() => catalog.DropTableAsync(new TableIdentifier(Odd, "nope")));
        });

        var register = Step("register").Exchanges.Single();
        await Replay(server, Step("register"), async () =>
        {
            var registered = await catalog.Rest.RegisterTableAsync(new TableIdentifier(Odd, "reg"),
                JsonNode.Parse(register.Body!)!["metadata-location"]!.GetValue<string>());
            Assert.Equal(JsonNode.Parse(register.ResponseBody)!["metadata"]!["table-uuid"]!.GetValue<string>(),
                registered.Metadata.TableUuid);
        });

        await Replay(server, Step("dropNamespace"), async () =>
        {
            await catalog.DropNamespaceAsync(new Namespace(["n0"]));
            // Java answers false; ICatalog throws.
            await Assert.ThrowsAsync<NoSuchNamespaceException>(() => catalog.DropNamespaceAsync(new Namespace(["nope"])));
        });
    }

    /// <summary>Runs one step against its recorded exchanges, then checks EW sent every change Java did, with the
    /// headers Java's carried.</summary>
    private static async Task Replay(ReplayHandler server, RestSection step, Func<Task> run)
    {
        int before = server.Sent.Count;
        server.Serve(step.Exchanges);
        await run();
        foreach (var request in server.Sent.Skip(before))
        {
            Assert.Equal("foo", request.Headers["X-Custom"]);
            Assert.Equal("vended-credentials", request.Headers["X-Iceberg-Access-Delegation"]);
            Assert.Contains("application/json", request.Headers["Accept"]);
            Assert.StartsWith("EngineeredWood ", request.Headers["X-Client-Version"]);
            // The configuration offered idempotency keys, so each change carries one, as Java's did.
            Assert.Equal(request.Method is not "GET" and not "HEAD", request.Headers.ContainsKey("Idempotency-Key"));
            if (request.Body is not null)
                Assert.StartsWith("application/json", request.Headers["Content-Type"]);
        }
        Done(server);
    }

    /// <summary>Java's changes (POSTs and DELETEs) were all sent; its reloads (GETs) need not have been.</summary>
    private static void Done(ReplayHandler server)
    {
        var missed = server.Unserved.Where(e => e.Method != "GET").ToList();
        Assert.True(missed.Count == 0,
            "EW did not send: " + string.Join("; ", missed.Select(e => $"{e.Method} {e.PathAndQuery} {e.Body}")));
        server.Clear();
    }

    private static Table LoadedTable(TableIdentifier identifier, RestExchange load)
    {
        var response = JsonNode.Parse(load.ResponseBody)!;
        return new Table(identifier,
            IcebergJsonSerializer.Deserialize<TableMetadata>(response["metadata"]!.ToJsonString()),
            response["metadata-location"]!.GetValue<string>());
    }
}
