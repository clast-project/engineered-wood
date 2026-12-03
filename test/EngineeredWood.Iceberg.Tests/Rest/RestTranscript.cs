// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Net.Http;
using System.Net;
using System.Text;
using System.Text.Json.Nodes;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>One request Iceberg Java's <c>RESTCatalog</c> made and the response the probe's server gave it.</summary>
internal sealed record RestExchange(
    string Method, string PathAndQuery, IReadOnlyDictionary<string, string> Headers, string? Body,
    int Status, string ResponseBody, IReadOnlyDictionary<string, string> ResponseHeaders);

/// <summary>A section of a transcript: the requests one step of the probe made, and the results it printed.</summary>
internal sealed record RestSection(string Name, IReadOnlyList<RestExchange> Exchanges, IReadOnlyList<string> Results);

/// <summary>
/// The transcripts <c>TestData/rest-client/Probe.java</c> recorded: a JDK <c>HttpServer</c> backed by Iceberg Java
/// 1.12's own <c>CatalogHandlers</c>, with faults injected, logging every request a real <c>RESTCatalog</c> made.
/// </summary>
internal static class RestTranscript
{
    public static IReadOnlyList<RestSection> Load(string name)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "rest-client", name);
        var sections = new List<RestSection>();
        var results = new List<string>();
        string? sectionName = null;
        List<RestExchange>? exchanges = null;
        string? method = null, target = null, body = null;
        Dictionary<string, string>? headers = null, responseHeaders = null;
        int status = 0;
        string? responseBody = null;

        void EndExchange()
        {
            if (method is not null)
                exchanges!.Add(new RestExchange(method, target!, headers!, body, status, responseBody ?? "", responseHeaders!));
            method = null;
        }

        void EndSection()
        {
            EndExchange();
            if (sectionName is not null)
                sections.Add(new RestSection(sectionName, exchanges!, results.ToList()));
            sectionName = null;
        }

        var pendingResults = new List<string>();
        foreach (var raw in File.ReadLines(path, Encoding.UTF8))
        {
            var line = raw.TrimEnd();
            if (line.StartsWith("================ ", StringComparison.Ordinal))
            {
                EndSection();
                // A section's results print before its header (the probe runs the step, then dumps its requests).
                results = pendingResults;
                pendingResults = [];
                var title = line.Substring("================ ".Length);
                int count = title.LastIndexOf(" (", StringComparison.Ordinal);
                sectionName = count > 0 ? title.Substring(0, count) : title;
                exchanges = [];
            }
            else if (line.TrimStart().StartsWith("RESULT ", StringComparison.Ordinal))
            {
                EndSection();
                pendingResults.Add(line.TrimStart().Substring("RESULT ".Length));
            }
            else if (sectionName is null)
            {
                continue;
            }
            else if (line.StartsWith("[", StringComparison.Ordinal) && line.Contains(">>> "))
            {
                EndExchange();
                var request = line.Substring(line.IndexOf(">>> ", StringComparison.Ordinal) + 4).Split([' '], 2);
                method = request[0];
                target = request[1];
                headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                responseHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                body = null;
                responseBody = null;
            }
            else if (method is not null && line.StartsWith("      ", StringComparison.Ordinal))
            {
                var text = line.TrimStart();
                if (text.StartsWith("BODY: ", StringComparison.Ordinal))
                    body = text.Substring("BODY: ".Length);
                else if (text.StartsWith("<<< header ", StringComparison.Ordinal))
                {
                    var header = text.Substring("<<< header ".Length).Split([": "], 2, StringSplitOptions.None);
                    responseHeaders![header[0]] = header[1];
                }
                else if (text.StartsWith("<<< ", StringComparison.Ordinal))
                {
                    var response = text.Substring(4).Split([' '], 2);
                    status = int.Parse(response[0], System.Globalization.CultureInfo.InvariantCulture);
                    responseBody = response.Length > 1 ? response[1] : "";
                }
                else if (text.IndexOf(": ", StringComparison.Ordinal) is var colon and > 0)
                    headers![text.Substring(0, colon)] = text.Substring(colon + 2);
            }
        }
        EndSection();
        return sections;
    }

    public static RestSection Section(IReadOnlyList<RestSection> sections, string name) =>
        sections.Single(s => s.Name == name);

    /// <summary>JSON with object keys in order, for comparing bodies however their writer ordered them.</summary>
    public static string Canonical(string? json) => json is null or "" ? "" : Sorted(JsonNode.Parse(json))?.ToJsonString() ?? "null";

    private static JsonNode? Sorted(JsonNode? node) => node switch
    {
        JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal)
            .Select(p => new KeyValuePair<string, JsonNode?>(p.Key, Sorted(p.Value?.DeepClone())))),
        JsonArray a => new JsonArray(a.Select(e => Sorted(e?.DeepClone())).ToArray()),
        _ => node?.DeepClone(),
    };
}

/// <summary>A request the client under test sent.</summary>
internal sealed record SentRequest(string Method, string PathAndQuery, IReadOnlyDictionary<string, string> Headers, string? Body, string Uri);

/// <summary>
/// Serves recorded responses: each request takes the first unserved exchange with its method, path and query. A
/// request with none fails the test; so does a body (JSON compared as values, a form compared as text) or an
/// <c>Authorization</c> header that differs from the one Java sent.
/// </summary>
internal sealed class ReplayHandler(IEnumerable<RestExchange> exchanges) : HttpMessageHandler
{
    private readonly List<RestExchange> _pending = exchanges.ToList();

    public List<SentRequest> Sent { get; } = [];

    public IReadOnlyList<RestExchange> Unserved => _pending;

    /// <summary>Adds exchanges to serve, for the next step.</summary>
    public void Serve(IEnumerable<RestExchange> exchanges) => _pending.AddRange(exchanges);

    /// <summary>Drops the exchanges left unserved.</summary>
    public void Clear() => _pending.Clear();

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var target = request.RequestUri!.PathAndQuery;
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var header in request.Headers)
            headers[header.Key] = string.Join(", ", header.Value);
        string? body = null;
        if (request.Content is not null)
        {
            foreach (var header in request.Content.Headers)
                headers[header.Key] = string.Join(", ", header.Value);
            body = await request.Content.ReadAsStringAsync().ConfigureAwait(false);
        }
        Sent.Add(new SentRequest(request.Method.Method, target, headers, body, request.RequestUri.AbsoluteUri));

        var exchange = _pending.FirstOrDefault(e => e.Method == request.Method.Method && e.PathAndQuery == target)
            ?? throw new InvalidOperationException($"Java made no such request: {request.Method} {target}");
        _pending.Remove(exchange);
        bool json = exchange.Body is { } javaBody && javaBody.TrimStart().StartsWith("{", StringComparison.Ordinal);
        if (exchange.Body is not null &&
            (json ? RestTranscript.Canonical(exchange.Body) != RestTranscript.Canonical(body) : exchange.Body != body))
            throw new InvalidOperationException(
                $"{request.Method} {target} sent{Environment.NewLine}  {body}{Environment.NewLine}where Java sent{Environment.NewLine}  {exchange.Body}");
        exchange.Headers.TryGetValue("Authorization", out var javaAuthorization);
        headers.TryGetValue("Authorization", out var authorization);
        if (javaAuthorization != authorization)
            throw new InvalidOperationException(
                $"{request.Method} {target} sent Authorization {authorization ?? "(none)"} where Java sent {javaAuthorization ?? "(none)"}");
        if (exchange.Body is not null && !json && exchange.Headers.TryGetValue("Content-type", out var javaType) &&
            (!headers.TryGetValue("Content-Type", out var type) || type != javaType))
            throw new InvalidOperationException($"{request.Method} {target} sent Content-Type {type} where Java sent {javaType}");

        var response = new HttpResponseMessage((HttpStatusCode)exchange.Status)
        {
            Content = new StringContent(exchange.ResponseBody, Encoding.UTF8, "application/json"),
        };
        foreach (var (name, value) in exchange.ResponseHeaders)
            response.Headers.TryAddWithoutValidation(name, value);
        return response;
    }
}
