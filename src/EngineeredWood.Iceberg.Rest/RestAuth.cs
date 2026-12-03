// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace EngineeredWood.Iceberg.Rest;

/// <summary>What a request is authenticated with: the <c>Authorization</c> header it carries, if any.</summary>
internal abstract class RestAuthSession : IDisposable
{
    /// <summary>The <c>Authorization</c> header's value, read as each request is sent.</summary>
    public abstract string? Authorization { get; }

    public virtual void Dispose()
    {
    }
}

/// <summary>A session whose header never changes: none, a static one, or HTTP basic.</summary>
internal sealed class FixedAuthSession(string? authorization) : RestAuthSession
{
    public static readonly FixedAuthSession None = new(null);

    public override string? Authorization => authorization;
}

/// <summary>Clocks the auth sessions read, so that tests can drive refreshes.</summary>
internal sealed class RestAuthClock
{
    public static readonly RestAuthClock System = new(
        () => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        (wait, ct) => DelayInSteps(wait, (step, c) => Task.Delay(step, c), ct),
        (wait, ct) => Task.Delay(wait, ct));

    /// <summary>The longest wait <see cref="Task.Delay(TimeSpan, CancellationToken)"/> takes on every target
    /// (<see cref="int.MaxValue"/> ms, about 24.8 days).</summary>
    internal static readonly TimeSpan MaxDelayStep = TimeSpan.FromMilliseconds(int.MaxValue);

    /// <summary>
    /// Waits <paramref name="wait"/> in steps of at most <see cref="MaxDelayStep"/>, so a token that lives longer than
    /// <see cref="Task.Delay(TimeSpan, CancellationToken)"/> can wait (a 90-day JWT) is still refreshed, as Java's
    /// scheduler, which takes any <c>long</c> delay, refreshes it. The steps add up to the whole wait.
    /// </summary>
    internal static async Task DelayInSteps(
        TimeSpan wait, Func<TimeSpan, CancellationToken, Task> delay, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        while (wait > TimeSpan.Zero)
        {
            var step = wait < MaxDelayStep ? wait : MaxDelayStep;
            await delay(step, ct).ConfigureAwait(false);
            wait -= step;
        }
    }

    public RestAuthClock(
        Func<long> nowMillis, Func<TimeSpan, CancellationToken, Task> refreshDelay, Func<TimeSpan, CancellationToken, Task> retryDelay)
    {
        NowMillis = nowMillis;
        RefreshDelay = refreshDelay;
        RetryDelay = retryDelay;
    }

    public Func<long> NowMillis { get; }

    /// <summary>The wait until a scheduled refresh.</summary>
    public Func<TimeSpan, CancellationToken, Task> RefreshDelay { get; }

    /// <summary>The wait between attempts of a refresh that failed.</summary>
    public Func<TimeSpan, CancellationToken, Task> RetryDelay { get; }

    /// <summary>Called when a scheduled refresh has finished, whether it succeeded or not; for tests.</summary>
    public Action? Refreshed { get; init; }
}

/// <summary>
/// <para>Iceberg Java 1.12's <c>AuthManagers</c>: which auth a catalog uses. <c>rest.auth.type</c> names it
/// (<c>none</c>, <c>basic</c> or <c>oauth2</c>); without it, a catalog whose properties set <c>credential</c> or
/// <c>token</c> uses <c>oauth2</c>, and any other uses none. The type is read from the client's properties, before the
/// server's configuration is fetched.</para>
/// <para>Each manager gives an init session (for <c>GET v1/config</c>, from the client's properties), a catalog session
/// (from the merged properties, for every other request) and, for <c>oauth2</c>, table sessions (from a table's load
/// response <c>config</c>, for that table's commits).</para>
/// </summary>
internal abstract class RestAuthManager : IDisposable
{
    public const string AuthType = "rest.auth.type";

    public static RestAuthManager Create(IReadOnlyDictionary<string, string> clientProperties, RestHttp http, RestAuthClock clock)
    {
        string type;
        if (clientProperties.TryGetValue(AuthType, out var named))
            type = named;
        else if (clientProperties.ContainsKey(OAuth2Manager.Credential) || clientProperties.ContainsKey(OAuth2Manager.Token))
            type = "oauth2";
        else
            type = "none";

        return type.ToLowerInvariant() switch
        {
            "none" => new NoneManager(),
            "basic" => new BasicManager(),
            "oauth2" => new OAuth2Manager(http, clock),
            "sigv4" or "google" => throw new NotSupportedException(
                $"{AuthType}={type} is not supported: EngineeredWood's REST client supports none, basic and oauth2."),
            _ => throw new ArgumentException(
                $"Cannot initialize AuthManager implementation {type}: EngineeredWood's REST client supports {AuthType} none, basic and oauth2."),
        };
    }

    public abstract Task<RestAuthSession> InitSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct);

    public abstract Task<RestAuthSession> CatalogSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct);

    /// <summary>The session a table's commits use: <paramref name="parent"/> unless the table's load response
    /// <c>config</c> carries a token.</summary>
    public virtual Task<RestAuthSession> TableSessionAsync(
        IReadOnlyDictionary<string, string> tableConfig, RestAuthSession parent, CancellationToken ct) => Task.FromResult(parent);

    public virtual void Dispose()
    {
    }

    private sealed class NoneManager : RestAuthManager
    {
        public override Task<RestAuthSession> InitSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct) =>
            Task.FromResult<RestAuthSession>(FixedAuthSession.None);

        public override Task<RestAuthSession> CatalogSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct) =>
            Task.FromResult<RestAuthSession>(FixedAuthSession.None);
    }

    /// <summary>Java's <c>BasicAuthManager</c>: <c>Authorization: Basic</c> of
    /// <c>rest.auth.basic.username</c>:<c>rest.auth.basic.password</c>.</summary>
    private sealed class BasicManager : RestAuthManager
    {
        private const string Username = "rest.auth.basic.username";
        private const string Password = "rest.auth.basic.password";

        public override Task<RestAuthSession> InitSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct) =>
            CatalogSessionAsync(properties, ct);

        public override Task<RestAuthSession> CatalogSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct)
        {
            if (!properties.TryGetValue(Username, out var username))
                throw new ArgumentException($"Invalid username: missing required property {Username}");
            if (!properties.TryGetValue(Password, out var password))
                throw new ArgumentException($"Invalid password: missing required property {Password}");
            return Task.FromResult<RestAuthSession>(new FixedAuthSession(OAuth2Manager.Basic(username + ":" + password)));
        }
    }
}

/// <summary>
/// <para>Iceberg Java 1.12's <c>OAuth2Manager</c> and <c>OAuth2Util</c>.</para>
/// <para>A <c>credential</c> (<c>client_id:client_secret</c>, or a secret alone) is exchanged for a token by a
/// <c>client_credentials</c> form POST to <c>oauth2-server-uri</c> (default <c>v1/oauth/tokens</c>, relative to the
/// catalog's URI) with <c>scope</c> (default <c>catalog</c>) and any <c>audience</c> and <c>resource</c>; a
/// <c>token</c> is used as it is. Before <c>GET v1/config</c> the client's properties are used; the catalog then keeps
/// the token it fetched, or, if it fetched none, authenticates from the merged properties.</para>
/// <para>A token whose expiry is known (<c>expires_in</c>, a JWT's <c>exp</c>, or <c>token-expires-in-ms</c> for a
/// static token) is refreshed at expiry minus min(10%, 5 min): an RFC 8693 token exchange of the current token, or,
/// with <c>token-exchange-enabled=false</c>, a new <c>client_credentials</c> request. A refresh that fails is tried
/// six times in all (100 ms apart, doubling); if every attempt fails, the session keeps its token and stops
/// refreshing. <c>token-refresh-enabled=false</c> turns refreshing off. A <c>401</c> is never answered by
/// re-authenticating.</para>
/// </summary>
internal sealed class OAuth2Manager : RestAuthManager
{
    public const string Token = "token";
    public const string Credential = "credential";
    public const string Scope = "scope";
    public const string Audience = "audience";
    public const string Resource = "resource";
    public const string ServerUri = "oauth2-server-uri";
    public const string TokenExpiresInMs = "token-expires-in-ms";
    public const string RefreshEnabled = "token-refresh-enabled";
    public const string ExchangeEnabled = "token-exchange-enabled";
    public const string SessionTimeoutMs = "auth.session-timeout-ms";
    public const string CatalogScope = "catalog";
    public const string DefaultServerUri = "v1/oauth/tokens";

    public const string AccessTokenType = "urn:ietf:params:oauth:token-type:access_token";
    public const string IdTokenType = "urn:ietf:params:oauth:token-type:id_token";
    public const string JwtTokenType = "urn:ietf:params:oauth:token-type:jwt";
    public const string Saml2TokenType = "urn:ietf:params:oauth:token-type:saml2";
    public const string Saml1TokenType = "urn:ietf:params:oauth:token-type:saml1";
    public const string RefreshTokenType = "urn:ietf:params:oauth:token-type:refresh_token";
    private const string TokenExchangeGrant = "urn:ietf:params:oauth:grant-type:token-exchange";

    /// <summary>The token types a table's <c>config</c> may carry a token as, in the order Java tries them.</summary>
    private static readonly string[] TableTokenTypes = [IdTokenType, AccessTokenType, JwtTokenType, Saml2TokenType, Saml1TokenType];

    private static readonly HashSet<string> TokenTypes =
        [AccessTokenType, IdTokenType, JwtTokenType, Saml2TokenType, Saml1TokenType, RefreshTokenType];

    private readonly RestHttp _http;
    private readonly RestAuthClock _clock;
    private readonly CancellationTokenSource _closed = new();
    private readonly object _cacheLock = new();
    private readonly Dictionary<string, (OAuth2Session Session, long LastAccess)> _tableSessions = new(StringComparer.Ordinal);
    private long _sessionTimeoutMs = 3_600_000;

    /// <summary>The token the init session fetched, and when it was asked for, for the catalog session to keep.</summary>
    private (TokenResponse Response, long Start)? _initResponse;

    public OAuth2Manager(RestHttp http, RestAuthClock clock)
    {
        _http = http;
        _clock = clock;
    }

    public RestAuthClock Clock => _clock;

    public CancellationToken Closed => _closed.Token;

    public override async Task<RestAuthSession> InitSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct)
    {
        var config = AuthConfig.From(properties, _clock) with { KeepRefreshed = false };
        var session = new OAuth2Session(this, config, config.Token);
        if (config.Credential is { Length: > 0 } credential)
        {
            long start = _clock.NowMillis();
            var response = await FetchTokenAsync(session.Authorization, credential, config, ct).ConfigureAwait(false);
            _initResponse = (response, start);
            return FromTokenResponse(response, start, session);
        }
        return config.Token is { } token ? await FromAccessTokenAsync(token, null, session, ct).ConfigureAwait(false) : session;
    }

    public override async Task<RestAuthSession> CatalogSessionAsync(IReadOnlyDictionary<string, string> properties, CancellationToken ct)
    {
        if (properties.TryGetValue(SessionTimeoutMs, out var timeout))
            _sessionTimeoutMs = JavaInts.ParseLong(timeout);
        var config = AuthConfig.From(properties, _clock);
        var parent = new OAuth2Session(this, config, config.Token);
        if (_initResponse is var (response, start))
            return FromTokenResponse(response, start, parent);
        if (config.Token is { } token)
            return await FromAccessTokenAsync(token, config.ExpiresAtMillis, parent, ct).ConfigureAwait(false);
        if (config.Credential is { Length: > 0 } credential)
        {
            long now = _clock.NowMillis();
            var fetched = await FetchTokenAsync(parent.Authorization, credential, config, ct).ConfigureAwait(false);
            return FromTokenResponse(fetched, now, parent);
        }
        return parent;
    }

    /// <summary>Java's <c>tableSession</c>: a <c>token</c> in the table's <c>config</c> is used as it is; a token under
    /// a token-type key is exchanged, with the catalog's token as the actor. Sessions are shared by token and dropped
    /// <c>auth.session-timeout-ms</c> (1 h) after their last use.</summary>
    public override async Task<RestAuthSession> TableSessionAsync(
        IReadOnlyDictionary<string, string> tableConfig, RestAuthSession parent, CancellationToken ct)
    {
        if (parent is not OAuth2Session oauthParent)
            return parent;
        if (tableConfig.TryGetValue(Token, out var token))
            return CachedOrNull(token) ?? Cache(token,
                await FromAccessTokenAsync(token, AuthConfig.ExpiresAt(tableConfig, _clock), oauthParent, ct).ConfigureAwait(false));
        foreach (var type in TableTokenTypes)
        {
            if (!tableConfig.TryGetValue(type, out var subject))
                continue;
            if (CachedOrNull(subject) is { } cached)
                return cached;
            long start = _clock.NowMillis();
            var response = await ExchangeAsync(
                oauthParent.Authorization, subject, type, oauthParent.Token, oauthParent.TokenType, oauthParent.Config, ct).ConfigureAwait(false);
            return Cache(subject, FromTokenResponse(response, start, oauthParent));
        }
        return parent;
    }

    private OAuth2Session? CachedOrNull(string key)
    {
        lock (_cacheLock)
        {
            Sweep();
            if (!_tableSessions.TryGetValue(key, out var entry))
                return null;
            _tableSessions[key] = (entry.Session, _clock.NowMillis());
            return entry.Session;
        }
    }

    /// <summary>Caches <paramref name="session"/> under <paramref name="key"/>, or, when another request cached one
    /// meanwhile, drops it for that one.</summary>
    private OAuth2Session Cache(string key, OAuth2Session session)
    {
        lock (_cacheLock)
        {
            if (_tableSessions.TryGetValue(key, out var raced))
            {
                session.Dispose();
                return raced.Session;
            }
            _tableSessions[key] = (session, _clock.NowMillis());
        }
        return session;
    }

    /// <summary>Drops (and stops refreshing) the table sessions unused for the session timeout.</summary>
    private void Sweep()
    {
        long now = _clock.NowMillis();
        foreach (var key in _tableSessions.Where(e => now - e.Value.LastAccess >= _sessionTimeoutMs).Select(e => e.Key).ToList())
        {
            _tableSessions[key].Session.Dispose();
            _tableSessions.Remove(key);
        }
    }

    // ----- Sessions (Java's AuthSession.fromAccessToken / fromTokenResponse) -----

    private async Task<OAuth2Session> FromAccessTokenAsync(string token, long? expiresAtMillis, OAuth2Session parent, CancellationToken ct)
    {
        var session = new OAuth2Session(this, parent.Config with { ExpiresAtMillis = JwtExpiresAtMillis(token) }, token);
        long now = _clock.NowMillis();
        long? expiresAt = session.Config.ExpiresAtMillis;
        if (expiresAt is { } jwtExpiry && jwtExpiry <= now)
        {
            // Already expired: refreshed now, before the session is used, as Java does.
            var expiresIn = await session.RefreshAsync(ct).ConfigureAwait(false);
            expiresAt = expiresIn is { } seconds ? session.Config.ExpiresAtMillis ?? now + seconds * 1000L : null;
        }
        else if (expiresAt is null)
        {
            expiresAt = expiresAtMillis;
        }
        if (session.Config.KeepRefreshed && expiresAt is { } at)
            session.Schedule(at);
        return session;
    }

    private OAuth2Session FromTokenResponse(TokenResponse response, long startMillis, OAuth2Session parent)
    {
        var session = new OAuth2Session(
            this, parent.Config with { ExpiresAtMillis = JwtExpiresAtMillis(response.AccessToken) }, response.AccessToken,
            response.IssuedTokenType ?? AccessTokenType);
        long? expiresAt = session.Config.ExpiresAtMillis ??
                          (response.ExpiresInSeconds is { } seconds ? startMillis + seconds * 1000L : null);
        if (session.Config.KeepRefreshed && expiresAt is { } at)
            session.Schedule(at);
        return session;
    }

    // ----- Token requests -----

    /// <summary>A <c>client_credentials</c> request.</summary>
    internal Task<TokenResponse> FetchTokenAsync(string? authorization, string credential, AuthConfig config, CancellationToken ct)
    {
        var (id, secret) = ParseCredential(credential);
        var form = new List<KeyValuePair<string, string>> { new("grant_type", "client_credentials") };
        if (id is not null)
            form.Add(new("client_id", id));
        form.Add(new("client_secret", secret));
        form.Add(new("scope", config.Scope));
        form.AddRange(config.OptionalParams);
        return PostAsync(config, authorization, form, ct);
    }

    /// <summary>An RFC 8693 token exchange of <paramref name="subject"/>.</summary>
    internal Task<TokenResponse> ExchangeAsync(
        string? authorization, string subject, string subjectType, string? actor, string? actorType, AuthConfig config,
        CancellationToken ct)
    {
        if (!TokenTypes.Contains(subjectType))
            throw new ArgumentException($"Invalid token type: {subjectType}");
        if (actor is not null && actorType is not null && !TokenTypes.Contains(actorType))
            throw new ArgumentException($"Invalid token type: {actorType}");
        var form = new List<KeyValuePair<string, string>>
        {
            new("grant_type", TokenExchangeGrant),
            new("scope", config.Scope),
            new("subject_token", subject),
            new("subject_token_type", subjectType),
        };
        if (actor is not null)
        {
            form.Add(new("actor_token", actor));
            form.Add(new("actor_token_type", actorType ?? AccessTokenType));
        }
        form.AddRange(config.OptionalParams);
        return PostAsync(config, authorization, form, ct);
    }

    private async Task<TokenResponse> PostAsync(
        AuthConfig config, string? authorization, IEnumerable<KeyValuePair<string, string>> form, CancellationToken ct)
    {
        var body = string.Join("&", form.Select(p => FormEncode(p.Key) + "=" + FormEncode(p.Value)));
        var uri = Uri.TryCreate(config.ServerUri, UriKind.Absolute, out var absolute) && absolute.Scheme is "http" or "https"
            ? absolute
            : new Uri(_http.BaseUri, config.ServerUri);
        var response = await _http.SendAsync(
            HttpMethod.Post, uri, body, "application/x-www-form-urlencoded", authorization, null, ct).ConfigureAwait(false);
        if (!response.IsSuccess)
            throw Error(response);
        return TokenResponse.Parse(response.Body);
    }

    /// <summary>Java's <c>OAuthErrorHandler</c>: an RFC 6749 error (<c>{"error", "error_description"}</c>) is mapped by
    /// its code, not its status.</summary>
    private static Exception Error(RestResponse response)
    {
        string? type = null;
        string message = response.Body;
        try
        {
            if (JsonNode.Parse(response.Body) is JsonObject error && error["error"] is JsonValue code)
            {
                type = code.GetValue<string>();
                message = error["error_description"]?.GetValue<string>() ?? "null";
            }
        }
        catch (Exception e) when (e is JsonException or InvalidOperationException or FormatException)
        {
        }
        return type switch
        {
            "invalid_client" => new RestNotAuthorizedException(response.Status, type, $"{type}: {message}"),
            "invalid_request" or "invalid_grant" or "unauthorized_client" or "unsupported_grant_type" or "invalid_scope" =>
                new RestBadRequestException(response.Status, type, $"{type}: {message}"),
            _ => new RestCatalogException(
                $"Unable to process (code: {response.Status}, type: {type ?? "null"}): {message}", response.Status, type, message),
        };
    }

    /// <summary>Java's <c>parseCredential</c>: <c>id:secret</c> splits at the first colon; anything else is a secret
    /// alone.</summary>
    internal static (string? Id, string Secret) ParseCredential(string credential)
    {
        int colon = credential.IndexOf(':');
        return colon < 0 ? (null, credential) : (credential.Substring(0, colon), credential.Substring(colon + 1));
    }

    public static string Bearer(string token) => "Bearer " + token;

    public static string Basic(string credential) => "Basic " + Convert.ToBase64String(Encoding.UTF8.GetBytes(credential));

    /// <summary>A JWT's <c>exp</c>, in milliseconds, or <see langword="null"/> for a token that is not a JWT or has
    /// none.</summary>
    internal static long? JwtExpiresAtMillis(string? token)
    {
        if (token is null)
            return null;
        var parts = token.Split('.');
        if (parts.Length != 3)
            return null;
        try
        {
            var payload = parts[1].Replace('-', '+').Replace('_', '/');
            payload = payload.PadRight(payload.Length + (4 - payload.Length % 4) % 4, '=');
            var claims = JsonNode.Parse(Convert.FromBase64String(payload));
            if (claims?["exp"] is not JsonValue exp || !exp.TryGetValue<long>(out var seconds))
                return null;
            // Saturated, as Java's TimeUnit.toMillis saturates, rather than wrapping into a time that has passed. An
            // exp before the epoch is taken as the epoch: expired either way, and subtracting now cannot overflow.
            return seconds <= 0 ? 0 : seconds >= long.MaxValue / 1000 ? long.MaxValue : seconds * 1000;
        }
        catch (Exception e) when (e is FormatException or JsonException or InvalidOperationException or ArgumentException)
        {
            return null;
        }
    }

    /// <summary>Java's <c>URLEncoder</c> (UTF-8), which form bodies are written with: <c>A-Z a-z 0-9 . - * _</c> as they
    /// are, a space as <c>+</c>, anything else percent-encoded.</summary>
    internal static string FormEncode(string value)
    {
        var text = new StringBuilder(value.Length);
        foreach (byte b in Encoding.UTF8.GetBytes(value))
        {
            char c = (char)b;
            if (c is >= 'A' and <= 'Z' or >= 'a' and <= 'z' or >= '0' and <= '9' or '.' or '-' or '*' or '_')
                text.Append(c);
            else if (c == ' ')
                text.Append('+');
            else
                text.Append('%').Append(b.ToString("X2", System.Globalization.CultureInfo.InvariantCulture));
        }
        return text.ToString();
    }

    public override void Dispose()
    {
        _closed.Cancel();
        lock (_cacheLock)
        {
            foreach (var entry in _tableSessions.Values)
                entry.Session.Dispose();
            _tableSessions.Clear();
        }
    }
}

/// <summary>Java's <c>AuthConfig</c>: the OAuth2 properties a session was made from.</summary>
internal sealed record AuthConfig(
    string? Token, string? Credential, string Scope, string ServerUri, bool KeepRefreshed, bool ExchangeEnabled,
    IReadOnlyList<KeyValuePair<string, string>> OptionalParams, long? ExpiresAtMillis)
{
    public static AuthConfig From(IReadOnlyDictionary<string, string> properties, RestAuthClock clock)
    {
        var optional = new List<KeyValuePair<string, string>>();
        foreach (var key in new[] { OAuth2Manager.Audience, OAuth2Manager.Resource })
            if (properties.TryGetValue(key, out var value) && value.Length > 0)
                optional.Add(new(key, value));
        return new AuthConfig(
            properties.TryGetValue(OAuth2Manager.Token, out var token) ? token : null,
            properties.TryGetValue(OAuth2Manager.Credential, out var credential) ? credential : null,
            properties.TryGetValue(OAuth2Manager.Scope, out var scope) ? scope : OAuth2Manager.CatalogScope,
            properties.TryGetValue(OAuth2Manager.ServerUri, out var uri) ? uri : OAuth2Manager.DefaultServerUri,
            JavaBool(properties, OAuth2Manager.RefreshEnabled, true),
            JavaBool(properties, OAuth2Manager.ExchangeEnabled, true),
            optional,
            ExpiresAt(properties, clock));
    }

    /// <summary>When a static token expires: its JWT <c>exp</c>, else now plus <c>token-expires-in-ms</c> when that is
    /// set, else unknown.</summary>
    public static long? ExpiresAt(IReadOnlyDictionary<string, string> properties, RestAuthClock clock)
    {
        long? expiresAt = properties.TryGetValue(OAuth2Manager.Token, out var token) ? OAuth2Manager.JwtExpiresAtMillis(token) : null;
        if (expiresAt is null && properties.TryGetValue(OAuth2Manager.TokenExpiresInMs, out var ms))
            expiresAt = clock.NowMillis() + JavaInts.ParseLong(ms);
        return expiresAt;
    }

    /// <summary>Java's <c>Boolean.parseBoolean</c>: <c>true</c> in any case is true, anything else false.</summary>
    private static bool JavaBool(IReadOnlyDictionary<string, string> properties, string key, bool fallback) =>
        properties.TryGetValue(key, out var value) ? string.Equals(value, "true", StringComparison.OrdinalIgnoreCase) : fallback;
}

/// <summary>Java's <c>Long.parseLong</c>, which refuses what is not an integer.</summary>
internal static class JavaInts
{
    public static long ParseLong(string value) =>
        long.TryParse(value, System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out var result)
            ? result
            : throw new ArgumentException($"For input string: \"{value}\"");
}

/// <summary>An OAuth2 token response (RFC 6749 §5.1), as Java's <c>OAuthTokenResponse</c> reads and validates it.</summary>
internal sealed record TokenResponse(string AccessToken, string TokenType, string? IssuedTokenType, int? ExpiresInSeconds)
{
    public static TokenResponse Parse(string body)
    {
        var node = JsonNode.Parse(body) as JsonObject
                   ?? throw new ArgumentException($"Cannot parse token response from non-object: {body}");
        string Required(string name) => node[name] is JsonValue value && value.TryGetValue<string>(out var text)
            ? text
            : throw new ArgumentException($"Cannot parse missing string: {name}");
        var token = Required("access_token");
        var type = Required("token_type");
        string? issued = node["issued_token_type"] is JsonValue i && i.TryGetValue<string>(out var t) ? t : null;
        int? expiresIn = node["expires_in"] is JsonValue e ? e.GetValue<int>() : null;
        if (!type.Equals("bearer", StringComparison.OrdinalIgnoreCase) && !type.Equals("N_A", StringComparison.OrdinalIgnoreCase))
            throw new ArgumentException($"Unsupported token type: {type} (must be \"bearer\" or \"N_A\")");
        return new TokenResponse(token, type, issued, expiresIn);
    }
}

/// <summary>Java's <c>OAuth2Util.AuthSession</c>: a token, the config it refreshes with, and its refresh schedule.</summary>
internal sealed class OAuth2Session : RestAuthSession
{
    private readonly OAuth2Manager _manager;
    private readonly object _lock = new();

    /// <summary>Stops this session's refreshes: linked to the manager's, so disposing the catalog stops them too.
    /// Made when a refresh is first scheduled, so a session that never refreshes (an init or parent session) never
    /// links to the manager, and disposed with the session, which removes the link.</summary>
    private CancellationTokenSource? _stop;
    private bool _disposed;
    private volatile State _state;

    private sealed record State(string? Token, string TokenType, AuthConfig Config);

    public OAuth2Session(OAuth2Manager manager, AuthConfig config, string? token, string tokenType = OAuth2Manager.AccessTokenType)
    {
        _manager = manager;
        _state = new State(token, tokenType, config);
    }

    /// <summary>Whether the session holds a cancellation source linked to the manager's; for tests.</summary>
    internal bool HoldsRefreshSource
    {
        get { lock (_lock) return _stop is not null; }
    }

    public string? Token => _state.Token;

    public string TokenType => _state.TokenType;

    public AuthConfig Config => _state.Config;

    public override string? Authorization => _state.Token is { } token ? OAuth2Manager.Bearer(token) : null;

    /// <summary>Refreshes at <paramref name="expiresAtMillis"/> minus min(10%, 5 min), at least 10 ms from now; then,
    /// when the new token's <c>expires_in</c> is known, again before that.</summary>
    public void Schedule(long expiresAtMillis)
    {
        var clock = _manager.Clock;
        long expiresIn = expiresAtMillis - clock.NowMillis();
        long window = Math.Min(expiresIn / 10, 300_000);
        long wait = Math.Max(expiresIn - window, 10);
        CancellationToken stop;
        lock (_lock)
        {
            if (_disposed)
                return;
            _stop ??= CancellationTokenSource.CreateLinkedTokenSource(_manager.Closed);
            stop = _stop.Token;
        }
        _ = Task.Run(async () =>
        {
            try
            {
                // A wait past TimeSpan's range (an exp near the end of time) is the longest TimeSpan, which is never reached.
                var delay = wait >= TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerMillisecond
                    ? TimeSpan.MaxValue
                    : TimeSpan.FromTicks(wait * TimeSpan.TicksPerMillisecond);
                await clock.RefreshDelay(delay, stop).ConfigureAwait(false);
                long start = clock.NowMillis();
                var expiresInSeconds = await RefreshAsync(stop).ConfigureAwait(false);
                if (expiresInSeconds is { } seconds && !stop.IsCancellationRequested)
                    Schedule(start + seconds * 1000L);
                clock.Refreshed?.Invoke();
            }
            catch (OperationCanceledException)
            {
            }
        }, CancellationToken.None);
    }

    /// <summary>
    /// Java's <c>refresh</c>: up to six attempts, 100 ms apart and doubling (plus up to 10%). Returns the new token's
    /// <c>expires_in</c>, or <see langword="null"/> when there is nothing to refresh, refreshing is off, the response has
    /// no <c>expires_in</c> (even when the new token is a JWT with an <c>exp</c>: Java reschedules only from
    /// <c>expires_in</c>), or every attempt failed (the session then keeps its token).
    /// </summary>
    public async Task<int?> RefreshAsync(CancellationToken ct)
    {
        var state = _state;
        if (state.Token is null || !state.Config.KeepRefreshed)
            return null;

        TokenResponse? response = null;
        for (int attempt = 1; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                response = await RefreshCurrentAsync(state, ct).ConfigureAwait(false);
                break;
            }
            catch (Exception e) when (e is not OperationCanceledException && attempt <= 5)
            {
                int delayMs = (int)Math.Min(100 * Math.Pow(2, attempt - 1), 60_000);
                int jitter;
                lock (Jitter)
                    jitter = Jitter.Next(Math.Max(1, (int)(delayMs * 0.1)));
                await _manager.Clock.RetryDelay(TimeSpan.FromMilliseconds(delayMs + jitter), ct).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                // Every attempt failed: keep the token, and stop refreshing it.
                return null;
            }
        }
        if (response is null)
            return null;

        lock (_lock)
            _state = new State(
                response.AccessToken, response.IssuedTokenType ?? OAuth2Manager.AccessTokenType,
                _state.Config with { ExpiresAtMillis = OAuth2Manager.JwtExpiresAtMillis(response.AccessToken) });
        return response.ExpiresInSeconds;
    }

    private static readonly Random Jitter = new();

    /// <summary>Java's <c>refreshCurrentToken</c>: an expired token is replaced from the credential; a live one is
    /// exchanged for a new one (bearing itself), or with exchange off, replaced from the credential.</summary>
    private Task<TokenResponse?> RefreshCurrentAsync(State state, CancellationToken ct)
    {
        if (state.Config.ExpiresAtMillis is { } expiresAt && expiresAt <= _manager.Clock.NowMillis())
            return RefreshExpiredAsync(state, ct);
        return RefreshTokenAsync(state, OAuth2Manager.Bearer(state.Token!), ct);
    }

    /// <summary>Java's <c>refreshExpiredToken</c>: needs the credential; the exchange then authenticates with it
    /// (HTTP basic) rather than with the expired token.</summary>
    private Task<TokenResponse?> RefreshExpiredAsync(State state, CancellationToken ct)
    {
        if (state.Config.Credential is not { } credential)
            return Task.FromResult<TokenResponse?>(null);
        return RefreshTokenAsync(state, OAuth2Manager.Basic(credential), ct);
    }

    private async Task<TokenResponse?> RefreshTokenAsync(State state, string authorization, CancellationToken ct)
    {
        if (state.Config.ExchangeEnabled)
            return await _manager.ExchangeAsync(authorization, state.Token!, state.TokenType, null, null, state.Config, ct).ConfigureAwait(false);
        if (state.Config.Credential is not { } credential)
            return null;
        return await _manager.FetchTokenAsync(null, credential, state.Config, ct).ConfigureAwait(false);
    }

    /// <summary>Stops refreshing; the session keeps its token, as a closed Java session does.</summary>
    public override void Dispose()
    {
        CancellationTokenSource? stop;
        lock (_lock)
        {
            if (_disposed)
                return;
            _disposed = true;
            stop = _stop;
            _stop = null;
        }
        if (stop is null)
            return;
        // Cancelled before disposed: a refresh still waiting sees the cancellation, and a cancelled token stays safe to
        // read after its source is disposed.
        stop.Cancel();
        stop.Dispose();
    }
}
