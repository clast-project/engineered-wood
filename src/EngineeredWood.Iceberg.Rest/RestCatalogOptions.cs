// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Rest;

/// <summary>How <see cref="RestCatalog.ConnectAsync"/> reaches an Iceberg REST catalog.</summary>
public sealed class RestCatalogOptions
{
    /// <summary>The catalog's base URI, such as <c>http://localhost:8181/</c>. The configuration the server returns can
    /// replace it (its <c>uri</c> override).</summary>
    public required Uri Uri { get; init; }

    /// <summary>The warehouse to ask the server's configuration for (<c>GET v1/config?warehouse=...</c>), or
    /// <see langword="null"/>.</summary>
    public string? Warehouse { get; init; }

    /// <summary>
    /// <para>Client properties, as Iceberg Java's <c>RESTCatalog</c> takes them. The server's configuration
    /// <c>defaults</c> come first, these override them, and its <c>overrides</c> override these.</para>
    /// <para>Read: <c>prefix</c>, <c>namespace-separator</c>, <c>uri</c>, <c>header.&lt;Name&gt;</c> (a header sent
    /// with every request), <c>rest-page-size</c> (the page size asked for when listing) and
    /// <c>rest.client.max-retries</c>.</para>
    /// <para>Auth: <c>rest.auth.type</c> is <c>none</c>, <c>basic</c> (<c>rest.auth.basic.username</c>,
    /// <c>rest.auth.basic.password</c>) or <c>oauth2</c>; without it, <c>oauth2</c> when <c>credential</c> or
    /// <c>token</c> is set, else none. OAuth2 reads <c>token</c> (a bearer token), <c>credential</c>
    /// (<c>client_id:client_secret</c>, or a secret alone, exchanged for a token by <c>client_credentials</c>),
    /// <c>oauth2-server-uri</c> (default <c>v1/oauth/tokens</c>, relative to the URI), <c>scope</c> (default
    /// <c>catalog</c>), <c>audience</c>, <c>resource</c>, <c>token-expires-in-ms</c> (when a static token that is not a
    /// JWT expires), <c>token-refresh-enabled</c>, <c>token-exchange-enabled</c> and <c>auth.session-timeout-ms</c>, as
    /// Iceberg Java 1.12 does. The auth type is read from these properties alone, not the server's configuration.</para>
    /// </summary>
    public IReadOnlyDictionary<string, string>? Properties { get; init; }

    /// <summary>The file systems the catalog's tables are reached through: the fallback of each loaded table's own
    /// <see cref="Table.Resolver"/>, or <see langword="null"/> for none.</summary>
    public EngineeredWood.IO.StorageResolver? StorageResolver { get; init; }

    /// <summary>The handler requests go through, or <see langword="null"/> for a default one. The catalog does not
    /// dispose it.</summary>
    public HttpMessageHandler? HttpMessageHandler { get; init; }

    /// <summary>How the client waits between retries; tests replace it so that they do not wait.</summary>
    internal Func<TimeSpan, CancellationToken, Task>? Delay { get; init; }

    /// <summary>The clock token refreshes are scheduled by; tests replace it.</summary>
    internal RestAuthClock? AuthClock { get; init; }
}
