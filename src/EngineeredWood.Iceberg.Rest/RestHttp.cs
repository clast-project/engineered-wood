// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace EngineeredWood.Iceberg.Rest;

/// <summary>A response the server gave, after any retries.</summary>
internal sealed record RestResponse(int Status, string Body, HttpResponseHeaders Headers, bool RetriedAfterServerError)
{
    public bool IsSuccess => Status is >= 200 and < 300 or 304;

    public JsonNode Json() => JsonNode.Parse(Body) ?? throw new JsonException("The server's response body is empty.");

    /// <summary>The error the body describes (<c>{"error": {message, type, code}}</c>), or the body itself when it is
    /// not one, as Iceberg Java's error handlers read it.</summary>
    public (string? Type, string Message) Error()
    {
        try
        {
            if (JsonNode.Parse(Body)?["error"] is JsonObject error)
                return (error["type"]?.GetValue<string>(), error["message"]?.GetValue<string>() ?? "");
        }
        catch (JsonException)
        {
        }
        catch (InvalidOperationException)
        {
        }
        return (null, Body);
    }
}

/// <summary>
/// Sends the catalog's requests as Iceberg Java's <c>HTTPClient</c> does: JSON bodies, the configured headers, and
/// its retries. A request is retried (up to <c>rest.client.max-retries</c>, 5 by default) on a <c>429</c>, or a
/// <c>503</c> with <c>Retry-After</c>, whatever its method; and on a <c>500</c>, <c>502</c>, <c>503</c>, <c>504</c> or
/// <c>408</c>, or a dropped connection, only when it is safe to repeat: a GET, HEAD, PUT or DELETE, or a request that
/// carries an <c>Idempotency-Key</c>. It waits as <c>Retry-After</c> says, else 1 s doubling up to 64 s, plus up to 10%.
/// </summary>
internal sealed class RestHttp : IDisposable
{
    private readonly HttpClient _client;
    private readonly bool _ownsClient;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay;
    private readonly Random _jitter = new();

    /// <summary>Bodies as Java's client writes them: characters JSON does not require escaped stay as they are
    /// (UTF-8), not escape sequences.</summary>
    private static readonly JsonSerializerOptions JsonOptions =
        new() { Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public RestHttp(HttpMessageHandler? handler, Func<TimeSpan, CancellationToken, Task>? delay)
    {
        _client = handler is null ? new HttpClient() : new HttpClient(handler, disposeHandler: false);
        _client.Timeout = Timeout.InfiniteTimeSpan;
        _ownsClient = true;
        _delay = delay ?? ((wait, ct) => Task.Delay(wait, ct));
    }

    /// <summary>The server's base URI, ending with <c>/</c>.</summary>
    public Uri BaseUri { get; set; } = new("http://localhost/");

    /// <summary>Headers on every request: <c>header.*</c> properties and the client's version.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; set; } = new Dictionary<string, string>();

    public int MaxRetries { get; set; } = 5;

    /// <summary>Sends a request to <paramref name="path"/> (relative to <see cref="BaseUri"/>) with a JSON body.</summary>
    public Task<RestResponse> SendAsync(
        HttpMethod method, string path, IEnumerable<KeyValuePair<string, string>>? query, JsonNode? body,
        string? authorization, string? idempotencyKey, CancellationToken ct) =>
        SendAsync(method, new Uri(BaseUri, path + QueryString(query)), body?.ToJsonString(JsonOptions), "application/json",
            authorization, idempotencyKey, ct);

    /// <summary>Sends a request with <paramref name="content"/> as its body, of <paramref name="contentType"/>, and
    /// <paramref name="authorization"/> as its <c>Authorization</c> header when given.</summary>
    public async Task<RestResponse> SendAsync(
        HttpMethod method, Uri uri, string? content, string contentType, string? authorization, string? idempotencyKey,
        CancellationToken ct)
    {
        bool repeatable = method == HttpMethod.Get || method == HttpMethod.Head || method == HttpMethod.Put ||
                          method == HttpMethod.Delete || idempotencyKey is not null;
        bool retriedAfterServerError = false;

        for (int attempt = 1; ; attempt++)
        {
            using var request = new HttpRequestMessage(method, uri);
            request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
            foreach (var (name, value) in Headers)
            {
                // The session's Authorization replaces a configured one (Java merges the session's headers last).
                if (authorization is null || !name.Equals("Authorization", StringComparison.OrdinalIgnoreCase))
                    request.Headers.TryAddWithoutValidation(name, value);
            }
            if (authorization is not null)
                request.Headers.TryAddWithoutValidation("Authorization", authorization);
            if (idempotencyKey is not null)
                request.Headers.TryAddWithoutValidation("Idempotency-Key", idempotencyKey);
            if (content is not null)
            {
                // As Java sends it: the media type alone, no charset parameter.
                request.Content = new StringContent(content, Encoding.UTF8);
                request.Content.Headers.ContentType = new MediaTypeHeaderValue(contentType);
            }

            HttpResponseMessage response;
            try
            {
                response = await _client.SendAsync(request, ct).ConfigureAwait(false);
            }
            catch (HttpRequestException e) when (repeatable && attempt <= MaxRetries && MayHaveBeenSent(e))
            {
                retriedAfterServerError = true;
                await _delay(Backoff(attempt), ct).ConfigureAwait(false);
                continue;
            }

            using (response)
            {
                int status = (int)response.StatusCode;
#if NET5_0_OR_GREATER
                string text = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
#else
                string text = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
#endif
                var retryAfter = RetryAfter(response);
                bool retry = attempt <= MaxRetries &&
                             (status == 429 || (status == 503 && retryAfter is not null) ||
                              (repeatable && status is 500 or 502 or 503 or 504 or 408));
                if (!retry)
                    return new RestResponse(status, text, response.Headers, retriedAfterServerError);

                retriedAfterServerError |= status is >= 500 or 408;
                await _delay(retryAfter ?? Backoff(attempt), ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Java's <c>ExponentialHttpRequestRetryStrategy</c>: 1 s × 2^(n−1), at most 64 s, plus up to 10%.</summary>
    private TimeSpan Backoff(int attempt)
    {
        int delayMs = 1000 * (int)Math.Min(Math.Pow(2, attempt - 1), 64);
        int jitter;
        lock (_jitter)
            jitter = _jitter.Next(1 + (int)(delayMs * 0.1));
        return TimeSpan.FromMilliseconds(delayMs + jitter);
    }

    private static TimeSpan? RetryAfter(HttpResponseMessage response)
    {
        var header = response.Headers.RetryAfter;
        if (header?.Delta is { } delta)
            return delta;
        if (header?.Date is { } date)
        {
            var wait = date - DateTimeOffset.UtcNow;
            return wait > TimeSpan.Zero ? wait : TimeSpan.Zero;
        }
        return null;
    }

    /// <summary>Whether the request may have reached the server: not for an unknown host, a refused connection, an
    /// unreachable network or a TLS failure, which Java does not retry either; yes for a connection dropped
    /// mid-request, which it does.</summary>
    internal static bool MayHaveBeenSent(HttpRequestException e)
    {
        for (Exception? inner = e.InnerException; inner is not null; inner = inner.InnerException)
        {
            if (inner is AuthenticationException)
                return false;
            if (inner is SocketException socket && socket.SocketErrorCode is SocketError.HostNotFound or
                    SocketError.ConnectionRefused or SocketError.NetworkUnreachable or SocketError.HostUnreachable or
                    SocketError.NoData or SocketError.TryAgain)
                return false;
        }
        return true;
    }

    private static string QueryString(IEnumerable<KeyValuePair<string, string>>? query)
    {
        if (query is null)
            return "";
        var text = new StringBuilder();
        foreach (var (name, value) in query)
            text.Append(text.Length == 0 ? '?' : '&').Append(RestPaths.Escape(name)).Append('=').Append(RestPaths.Escape(value));
        return text.ToString();
    }

    public void Dispose()
    {
        if (_ownsClient)
            _client.Dispose();
    }
}

/// <summary>A version 7 UUID (RFC 9562): the Unix time in milliseconds, then random bits, as Java's client makes its
/// <c>Idempotency-Key</c>s.</summary>
internal static class UuidV7
{
    private static readonly System.Security.Cryptography.RandomNumberGenerator Random =
        System.Security.Cryptography.RandomNumberGenerator.Create();

    public static string New()
    {
        var bytes = new byte[16];
        lock (Random)
            Random.GetBytes(bytes);
        long ms = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        for (int i = 0; i < 6; i++)
            bytes[i] = (byte)(ms >> (8 * (5 - i)));
        bytes[6] = (byte)(0x70 | (bytes[6] & 0x0F));
        bytes[8] = (byte)(0x80 | (bytes[8] & 0x3F));
        var hex = string.Concat(bytes.Select(b => b.ToString("x2", System.Globalization.CultureInfo.InvariantCulture)));
        return $"{hex.Substring(0, 8)}-{hex.Substring(8, 4)}-{hex.Substring(12, 4)}-{hex.Substring(16, 4)}-{hex.Substring(20)}";
    }
}
