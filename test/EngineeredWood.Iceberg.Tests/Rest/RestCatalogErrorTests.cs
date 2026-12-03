// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Net.Http;
using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// <see cref="RestCatalog"/>'s errors and retries against Iceberg Java 1.12's (<c>TestData/rest-client/errors.txt</c>,
/// recorded by <c>Probe.java</c> with <c>rest.client.max-retries=2</c>): the exception each failure becomes, its
/// message where it is the REST client's own, how often a request is sent, and how long the client waits.
/// </summary>
public class RestCatalogErrorTests
{
    private static readonly IReadOnlyList<RestSection> Sections = RestTranscript.Load("errors.txt");

    /// <summary>Where EW differs on purpose: <see cref="ICatalog"/> throws for a missing table or namespace where
    /// Java's client answers <see langword="false"/>, and a create in a missing namespace says so.</summary>
    private static readonly Dictionary<string, string> Divergences = new()
    {
        ["dropTable 404"] = "EngineeredWood.Iceberg.NoSuchTableException",
        ["dropNamespace 404"] = "EngineeredWood.Iceberg.NoSuchNamespaceException",
        ["createTable 404"] = "EngineeredWood.Iceberg.NoSuchNamespaceException",
    };

    public static TheoryData<string> CommitSections()
    {
        var data = new TheoryData<string>();
        foreach (var section in Sections)
            if (section.Exchanges.Any(e => e.Method == "POST") && section.Results.Count == 1)
                data.Add(section.Name);
        return data;
    }

    [Theory]
    [MemberData(nameof(CommitSections))]
    public async Task ACommitFailure_EndsAsJavasDoes(string name)
    {
        var section = RestTranscript.Section(Sections, name);
        bool keyed = name.Contains("idempotency-key=true") || name.Contains("answers 500 once");
        var server = new ReplayHandler([Config(keyed)]);
        var waits = new List<TimeSpan>();
        using var catalog = await Connect(server, waits);
        server.Clear();

        // The table as Java loaded it, changed as Java's first commit request changes it.
        var load = section.Exchanges[0];
        Assert.Equal("GET", load.Method);
        var identifier = new TableIdentifier(new Namespace(["e"]), "t");
        // Loaded through the catalog (with snapshots=all, where Java's refresh sent no query), as a commit's base must be.
        server.Serve([load with { PathAndQuery = load.PathAndQuery + "?snapshots=all" }]);
        var table = await catalog.LoadTableAsync(identifier);
        var sent = section.Exchanges.First(e => e.Method == "POST");
        var updated = IcebergJsonSerializer.Deserialize<TableCommit>(sent.Body!).Apply(table.Metadata, null, () => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        server.Serve(section.Exchanges.Skip(1));

        Exception? thrown = null;
        try
        {
            await catalog.CommitTableAsync(table, updated);
        }
        catch (Exception e)
        {
            thrown = e;
        }

        Expect(section.Results.Single(), thrown);
        int javaPosts = section.Exchanges.Count(e => e.Method == "POST");
        int posts = server.Sent.Count(r => r.Method == "POST");
        // Java's commit also retried a 409 at its own level (commit.retry.num-retries=1); EW's CommitTableAsync does not.
        Assert.Equal(name.EndsWith("returns 409", StringComparison.Ordinal) ? 1 : javaPosts, posts);
        Assert.All(server.Sent.Where(r => r.Method == "POST"),
            r => Assert.Equal(keyed, r.Headers.ContainsKey("Idempotency-Key")));
        // An HTTP retry repeats the request, key and all.
        Assert.Single(server.Sent.Where(r => r.Method == "POST").Select(r => r.Headers.TryGetValue("Idempotency-Key", out var k) ? k : "").Distinct());
        if (name.Contains("Retry-After"))
            Assert.Equal([TimeSpan.FromSeconds(1)], waits);
    }

    [Fact]
    public async Task AFailedLoad_IsRetried_AsJavasIs()
    {
        foreach (var keyed in new[] { true, false })
        {
            var section = RestTranscript.Section(Sections, $"ERRORS(idempotency-key={keyed.ToString().ToLowerInvariant()}): GET load 500 once");
            var server = new ReplayHandler([Config(keyed)]);
            var waits = new List<TimeSpan>();
            using var catalog = await Connect(server, waits);
            server.Clear();
            server.Serve(section.Exchanges);
            int connected = server.Sent.Count;

            await catalog.LoadTableAsync(new TableIdentifier(new Namespace(["e"]), "t"));

            Assert.Equal(2, server.Sent.Count - connected);
            // Java's backoff: 1 s, plus up to 10%.
            Assert.InRange(Assert.Single(waits), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1.1));
        }
    }

    public static TheoryData<string> MappingResults()
    {
        var data = new TheoryData<string>();
        foreach (var result in RestTranscript.Section(Sections, "ERRORS: misc mapping on non-commit endpoints (transcript only for the last block)").Results)
            if (!result.StartsWith("multi commit", StringComparison.Ordinal))
                data.Add(result);
        return data;
    }

    /// <summary>Each failure Java's probe injected on a load, a create or a namespace call: an error response with
    /// type <c>SomeType</c> and message <c>inj</c> unless the case names others.</summary>
    [Theory]
    [MemberData(nameof(MappingResults))]
    public async Task AnErrorResponse_BecomesJavasException(string result)
    {
        var label = result.Substring(0, result.IndexOf(": ", StringComparison.Ordinal));
        var parts = label.Split(' ');
        var operation = parts[0];
        int code = int.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture);
        string type = "SomeType", message = "inj", body;
        int times = int.MaxValue;
        switch (label)
        {
            case "loadTable 404 type=NoSuchNamespaceException": type = "NoSuchNamespaceException"; message = "nsx"; break;
            case "loadTable 400 type=IllegalArgumentException": type = "IllegalArgumentException"; message = "iae"; break;
            case "loadTable 418": type = "T"; message = "m"; break;
            case "dropTable 404": type = "NoSuchTableException"; message = "x"; break;
            case "dropNamespace 400 NamespaceNotEmptyException": type = "NamespaceNotEmptyException"; message = "x"; break;
        }
        body = $"{{\"error\":{{\"message\":\"{message}\",\"type\":\"{type}\",\"code\":{code}}}}}";
        if (label == "loadTable 500 non-json body")
        {
            body = "not json at all";
            times = 1;
        }

        var ns = new Namespace(["e"]);
        var id = new TableIdentifier(ns, "t");
        var (method, path) = operation switch
        {
            "loadTable" => ("GET", "/v1/namespaces/e/tables/t"),
            "loadNamespace" => ("GET", "/v1/namespaces/e"),
            "createTable" => ("POST", "/v1/namespaces/e/tables"),
            "dropNamespace" => ("DELETE", "/v1/namespaces/e"),
            "dropTable" => ("DELETE", "/v1/namespaces/e/tables/t"),
            _ => throw new InvalidOperationException(operation),
        };
        var handler = new FaultHandler(method, path, code, body, times);
        using var catalog = TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions
        {
            Uri = new Uri("http://catalog.test/"),
            HttpMessageHandler = handler,
            Properties = new Dictionary<string, string> { ["rest.client.max-retries"] = "2", ["token"] = "static-token" },
            Delay = (_, _) => Task.CompletedTask,
        }));

        Exception? thrown = null;
        try
        {
            switch (operation)
            {
                case "loadTable": await catalog.LoadTableAsync(id); break;
                case "loadNamespace": await catalog.GetNamespacePropertiesAsync(ns); break;
                case "createTable": await catalog.CreateTableAsync(new TableIdentifier(ns, "zz"), new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)])); break;
                case "dropNamespace": await catalog.DropNamespaceAsync(ns); break;
                case "dropTable": await catalog.DropTableAsync(id); break;
            }
        }
        catch (Exception e)
        {
            thrown = e;
        }

        if (Divergences.TryGetValue(label, out var ours))
            Assert.Equal(ours, thrown?.GetType().FullName);
        else
            Expect(result, thrown);
    }

    /// <summary>The exception Java's result line names, and its message where the REST client wrote it.</summary>
    private static void Expect(string result, Exception? thrown)
    {
        var outcome = result.Substring(result.IndexOf(": ", StringComparison.Ordinal) + 2);
        if (outcome == "OK")
        {
            Assert.Null(thrown);
            return;
        }
        Assert.NotNull(thrown);
        var colon = outcome.IndexOf(": ", StringComparison.Ordinal);
        var javaClass = outcome.Substring(0, colon);
        var javaMessage = outcome.Substring(colon + 2);
        Assert.Equal(javaClass, JavaName(thrown!));
        switch (thrown)
        {
            case RestCatalogException or ArgumentException or NotSupportedException:
                Assert.Equal(javaMessage, thrown!.Message);
                break;
            case CommitStateUnknownException:
                // Java's message goes on to advise; its first line is the failure.
                Assert.Contains(javaMessage.Split('\n')[0], thrown!.Message);
                break;
        }
    }

    private static string JavaName(Exception e) => e switch
    {
        CommitFailedException => "org.apache.iceberg.exceptions.CommitFailedException",
        CommitStateUnknownException => "org.apache.iceberg.exceptions.CommitStateUnknownException",
        RestBadRequestException => "org.apache.iceberg.exceptions.BadRequestException",
        RestNotAuthorizedException => "org.apache.iceberg.exceptions.NotAuthorizedException",
        RestForbiddenException => "org.apache.iceberg.exceptions.ForbiddenException",
        RestServiceFailureException => "org.apache.iceberg.exceptions.ServiceFailureException",
        RestServiceUnavailableException => "org.apache.iceberg.exceptions.ServiceUnavailableException",
        RestCatalogException => "org.apache.iceberg.exceptions.RESTException",
        NoSuchTableException => "org.apache.iceberg.exceptions.NoSuchTableException",
        NoSuchNamespaceException => "org.apache.iceberg.exceptions.NoSuchNamespaceException",
        TableAlreadyExistsException or NamespaceAlreadyExistsException => "org.apache.iceberg.exceptions.AlreadyExistsException",
        NamespaceNotEmptyException => "org.apache.iceberg.exceptions.NamespaceNotEmptyException",
        NotSupportedException => "java.lang.UnsupportedOperationException",
        ArgumentException => "java.lang.IllegalArgumentException",
        _ => e.GetType().FullName!,
    };

    /// <summary>The configuration request, which the transcripts do not record; Java's carried its token, as every
    /// request did.</summary>
    private static RestExchange Config(bool keyed) => new("GET", "/v1/config",
        new Dictionary<string, string> { ["Authorization"] = "Bearer static-token" }, null, 200,
        keyed ? "{\"defaults\":{},\"overrides\":{},\"idempotency-key-lifetime\":\"PT30M\"}" : "{\"defaults\":{},\"overrides\":{}}",
        new Dictionary<string, string>());

    private static async Task<ValidatingRestCatalog> Connect(HttpMessageHandler handler, List<TimeSpan> waits) =>
        TestCatalogs.Rest(await RestCatalog.ConnectAsync(new RestCatalogOptions
        {
            Uri = new Uri("http://catalog.test/"),
            HttpMessageHandler = handler,
            Properties = new Dictionary<string, string> { ["rest.client.max-retries"] = "2", ["token"] = "static-token" },
            Delay = (wait, _) =>
            {
                waits.Add(wait);
                return Task.CompletedTask;
            },
        }));

    /// <summary>Fails one request as the probe's server did (up to <paramref name="times"/> times), and answers the
    /// others as a catalog with namespace <c>e</c> and table <c>e.t</c> would.</summary>
    private sealed class FaultHandler(string method, string path, int status, string body, int times) : HttpMessageHandler
    {
        private int _left = times;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var target = request.RequestUri!.AbsolutePath;
            if (request.Method.Method == method && target == path && _left-- > 0)
                return Task.FromResult(Respond((HttpStatusCode)status, body));
            if (target == "/v1/config")
                return Task.FromResult(Respond(HttpStatusCode.OK, "{\"defaults\":{},\"overrides\":{}}"));
            if (request.Method == HttpMethod.Get && target == "/v1/namespaces/e")
                return Task.FromResult(Respond(HttpStatusCode.OK, "{\"namespace\":[\"e\"],\"properties\":{}}"));
            if (request.Method == HttpMethod.Delete)
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NoContent));
            var load = Sections.SelectMany(s => s.Exchanges).First(e => e.Method == "GET" && e.PathAndQuery.StartsWith("/v1/namespaces/e/tables/t", StringComparison.Ordinal));
            return Task.FromResult(Respond(HttpStatusCode.OK, load.ResponseBody));
        }

        private static HttpResponseMessage Respond(HttpStatusCode status, string text) =>
            new(status) { Content = new StringContent(text, Encoding.UTF8, "application/json") };
    }
}
