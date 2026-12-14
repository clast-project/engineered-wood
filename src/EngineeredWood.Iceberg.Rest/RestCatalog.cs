// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Rest;

/// <summary>
/// <para>An <see cref="ICatalog"/> over the Iceberg REST protocol, speaking it as Iceberg Java 1.12's
/// <c>RESTCatalog</c> does: its configuration handshake, request paths, headers, error mapping and retries.</para>
/// <para>A commit sends <see cref="TableCommit.Diff"/> of the base and new metadata, the updates and requirements
/// Java's client sends for the same change, and the server applies them to the table as it then stands. So a commit
/// based on an older version still succeeds when its requirements hold (a property change on a table another writer
/// appended to), and the committed metadata is then the server's, not exactly the metadata passed in. A
/// <c>409</c> is a <see cref="CommitFailedException"/>; a <c>5xx</c> leaves the outcome unknown
/// (<see cref="CommitStateUnknownException"/>), except that a commit that only adds one snapshot (moving <c>main</c>
/// to it, or no ref at all) is reloaded and counts as done if the snapshot is there, as Java's 1.12 client does.</para>
/// <para>The server writes the table's metadata files; data and manifest files are written by the caller, under the
/// table's location, as with any catalog. Each <see cref="Table"/> this catalog returns has a
/// <see cref="Table.Resolver"/> of its own, whose fallback is <see cref="RestCatalogOptions.StorageResolver"/>; the
/// table's load response <c>config</c> and <c>storage-credentials</c> are kept (<see cref="GetTableConfig"/>,
/// <see cref="GetStorageCredentials"/>), but no storage client is built from them.</para>
/// <para>Requests are authenticated as Java's client does (see <see cref="RestCatalogOptions.Properties"/>): no auth,
/// HTTP basic, or OAuth2 with a static token or a client credential, refreshed before it expires. A table whose load
/// response <c>config</c> carries a token commits with that token.</para>
/// </summary>
public sealed class RestCatalog : ICatalog, IDisposable
{
    private static readonly string ClientVersion =
        "EngineeredWood " + (typeof(RestCatalog).Assembly.GetName().Version?.ToString() ?? "0.0.0");

    /// <summary>Java's <c>Endpoint</c> defaults, assumed when the server's configuration lists none.</summary>
    private static readonly HashSet<string> DefaultEndpoints =
    [
        "GET /v1/{prefix}/namespaces",
        "POST /v1/{prefix}/namespaces",
        "GET /v1/{prefix}/namespaces/{namespace}",
        "DELETE /v1/{prefix}/namespaces/{namespace}",
        "POST /v1/{prefix}/namespaces/{namespace}/properties",
        "GET /v1/{prefix}/namespaces/{namespace}/tables",
        "POST /v1/{prefix}/namespaces/{namespace}/tables",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "POST /v1/{prefix}/tables/rename",
        "POST /v1/{prefix}/namespaces/{namespace}/register",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics",
        "POST /v1/{prefix}/transactions/commit",
    ];

    private const string ListNamespacesEndpoint = "GET /v1/{prefix}/namespaces";
    private const string CreateNamespaceEndpoint = "POST /v1/{prefix}/namespaces";
    private const string LoadNamespaceEndpoint = "GET /v1/{prefix}/namespaces/{namespace}";
    private const string NamespaceExistsEndpoint = "HEAD /v1/{prefix}/namespaces/{namespace}";
    private const string DropNamespaceEndpoint = "DELETE /v1/{prefix}/namespaces/{namespace}";
    private const string UpdateNamespaceEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/properties";
    private const string ListTablesEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables";
    private const string CreateTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables";
    private const string LoadTableEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string TableExistsEndpoint = "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string UpdateTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string DropTableEndpoint = "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string RenameTableEndpoint = "POST /v1/{prefix}/tables/rename";
    private const string RegisterTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/register";

    private readonly RestHttp _http;
    private readonly RestPaths _paths;
    private readonly HashSet<string> _endpoints;
    private readonly bool _idempotencyKeys;
    private readonly string? _pageSize;
    private readonly RestAuthManager _auth;
    private readonly RestAuthSession _session;
    private readonly StorageResolver? _resolver;

    /// <summary>The tables this catalog returned, with what it keeps for each, so a commit can refuse a base it did
    /// not issue, as <see cref="ICatalog.CommitTableAsync(Table, TableMetadata, CancellationToken)"/> says. Weak: a table no longer referenced is no longer
    /// tracked.</summary>
    private readonly System.Runtime.CompilerServices.ConditionalWeakTable<Table, TableState> _issued = new();

    /// <summary>What the catalog keeps for a table it returned: the session its commits use, and its load response's
    /// <c>config</c> and <c>storage-credentials</c>.</summary>
    private sealed record TableState(
        RestAuthSession Session, IReadOnlyDictionary<string, string> Config, IReadOnlyList<RestStorageCredential> StorageCredentials);

    private RestCatalog(RestHttp http, IReadOnlyDictionary<string, string> properties, HashSet<string> endpoints,
        bool idempotencyKeys, RestAuthManager auth, RestAuthSession session, StorageResolver? resolver)
    {
        _http = http;
        _auth = auth;
        _session = session;
        _resolver = resolver;
        Properties = properties;
        _endpoints = endpoints;
        _idempotencyKeys = idempotencyKeys;
        _paths = new RestPaths(
            properties.TryGetValue("prefix", out var prefix) ? prefix : null,
            properties.TryGetValue("namespace-separator", out var separator) && separator.Length > 0 ? separator : "%1F");
        _pageSize = properties.TryGetValue("rest-page-size", out var size) ? size : null;
    }

    /// <summary>The catalog's properties: the server's configuration merged with the client's (see
    /// <see cref="RestCatalogOptions.Properties"/>).</summary>
    public IReadOnlyDictionary<string, string> Properties { get; }

    /// <summary>
    /// Connects to the catalog: authenticates from the client's properties (fetching a token if they hold a
    /// <c>credential</c>), sends <c>GET v1/config</c>, merges its <c>defaults</c>, the client's properties and its
    /// <c>overrides</c>, in that order of precedence, and authenticates the catalog's requests from the merge.
    /// </summary>
    /// <exception cref="RestCatalogException">The server refused the configuration request, or the token endpoint
    /// refused the credential (<see cref="RestNotAuthorizedException"/> for <c>invalid_client</c>).</exception>
    public static async Task<RestCatalog> ConnectAsync(RestCatalogOptions options, CancellationToken ct = default)
    {
        if (options is null) throw new ArgumentNullException(nameof(options));

        var client = options.Properties ?? new Dictionary<string, string>();
        var http = new RestHttp(options.HttpMessageHandler, options.Delay) { BaseUri = BaseUri(options.Uri) };
        RestAuthManager? auth = null;
        try
        {
            Configure(http, client);
            auth = RestAuthManager.Create(client, http, options.AuthClock ?? RestAuthClock.System);
            var init = await auth.InitSessionAsync(client, ct).ConfigureAwait(false);
            var query = options.Warehouse is null ? null : new[] { Pair("warehouse", options.Warehouse) };
            var response = await http.SendAsync(HttpMethod.Get, RestPaths.Config, query, null, init.Authorization, null, ct)
                .ConfigureAwait(false);
            if (!response.IsSuccess)
            {
                var (type, message) = response.Error();
                throw response.Status == 404
                    ? new RestCatalogException(message, 404, type, message)
                    : Default(response.Status, type, message);
            }

            var config = response.Json();
            var merged = new Dictionary<string, string>(StringComparer.Ordinal);
            Merge(merged, config["defaults"]);
            // The caller's URI is a client property: a default does not replace it, an override does.
            merged["uri"] = options.Uri.AbsoluteUri;
            foreach (var (key, value) in client)
                merged[key] = value;
            Merge(merged, config["overrides"]);

            http.BaseUri = BaseUri(new Uri(merged["uri"]));
            Configure(http, merged);

            var endpoints = config["endpoints"] is JsonArray { Count: > 0 } listed
                ? new HashSet<string>(listed.Select(e => e!.GetValue<string>()), StringComparer.Ordinal)
                : DefaultEndpoints;
            var session = await auth.CatalogSessionAsync(merged, ct).ConfigureAwait(false);
            return new RestCatalog(http, merged, endpoints, config["idempotency-key-lifetime"] is not null, auth, session,
                options.StorageResolver);
        }
        catch
        {
            auth?.Dispose();
            http.Dispose();
            throw;
        }
    }

    private static void Configure(RestHttp http, IReadOnlyDictionary<string, string> properties)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["X-Client-Version"] = ClientVersion,
            ["User-Agent"] = ClientVersion.Replace(' ', '/'),
        };
        foreach (var (key, value) in properties)
            if (key.StartsWith("header.", StringComparison.Ordinal))
                headers[key.Substring("header.".Length)] = value;
        http.Headers = headers;
        if (properties.TryGetValue("rest.client.max-retries", out var retries))
        {
            // Java's PropertyUtil.propertyAsInt: Integer.parseInt, which refuses what is not an integer.
            if (!int.TryParse(retries, System.Globalization.NumberStyles.AllowLeadingSign,
                    System.Globalization.CultureInfo.InvariantCulture, out var max))
                throw new ArgumentException($"For input string: \"{retries}\"");
            http.MaxRetries = max > 0 ? max : throw new ArgumentException($"Cannot set retries to {max}, the value must be positive");
        }
    }

    private static Uri BaseUri(Uri uri) => uri.AbsoluteUri.EndsWith("/", StringComparison.Ordinal) ? uri : new Uri(uri.AbsoluteUri + "/");

    private static void Merge(Dictionary<string, string> into, JsonNode? properties)
    {
        if (properties is not JsonObject values)
            return;
        foreach (var (key, value) in values)
            if (value is not null)
                into[key] = value.GetValue<string>();
    }

    private static KeyValuePair<string, string> Pair(string key, string value) => new(key, value);

    // ----- Namespaces -----

    /// <inheritdoc/>
    public async Task<IReadOnlyList<Namespace>> ListNamespacesAsync(Namespace? parent = null, CancellationToken ct = default)
    {
        Require(ListNamespacesEndpoint);
        var result = new List<Namespace>();
        await foreach (var page in PagesAsync(_paths.Namespaces(),
                           parent is null || parent.IsEmpty ? [] : [Pair("parent", string.Join(_paths.DecodedSeparator, parent.Levels))],
                           response => NamespaceHandler(response, parent ?? Namespace.Empty), ct).ConfigureAwait(false))
            foreach (var ns in page["namespaces"]?.AsArray() ?? [])
                result.Add(ToNamespace(ns!));
        return result;
    }

    /// <inheritdoc/>
    public async Task CreateNamespaceAsync(Namespace ns, IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default)
    {
        if (ns is null) throw new ArgumentNullException(nameof(ns));
        Require(CreateNamespaceEndpoint);
        var body = new JsonObject { ["namespace"] = Levels(ns), ["properties"] = Strings(properties) };
        var response = await SendAsync(HttpMethod.Post, _paths.Namespaces(), null, body, ct).ConfigureAwait(false);
        if (!response.IsSuccess)
            throw NamespaceHandler(response, ns);
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyDictionary<string, string>> GetNamespacePropertiesAsync(Namespace ns, CancellationToken ct = default)
    {
        Require(LoadNamespaceEndpoint);
        var response = await SendAsync(HttpMethod.Get, _paths.Namespace(ns), null, null, ct).ConfigureAwait(false);
        if (!response.IsSuccess)
            throw NamespaceHandler(response, ns);
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        Merge(properties, response.Json()["properties"]);
        return properties;
    }

    /// <inheritdoc/>
    public async Task UpdateNamespacePropertiesAsync(
        Namespace ns, IReadOnlyList<string>? removals = null, IReadOnlyDictionary<string, string>? updates = null,
        CancellationToken ct = default)
    {
        Require(UpdateNamespaceEndpoint);
        var body = new JsonObject
        {
            ["removals"] = new JsonArray((removals ?? []).Select(r => (JsonNode?)JsonValue.Create(r)).ToArray()),
            ["updates"] = Strings(updates),
        };
        var response = await SendAsync(HttpMethod.Post, _paths.NamespaceProperties(ns), null, body, ct).ConfigureAwait(false);
        if (!response.IsSuccess)
            throw NamespaceHandler(response, ns);
    }

    /// <inheritdoc/>
    public async Task DropNamespaceAsync(Namespace ns, CancellationToken ct = default)
    {
        Require(DropNamespaceEndpoint);
        var response = await SendAsync(HttpMethod.Delete, _paths.Namespace(ns), null, null, ct).ConfigureAwait(false);
        if (response.IsSuccess)
            return;
        throw response.Status == 409 ? new NamespaceNotEmptyException(ns) : NamespaceHandler(response, ns);
    }

    /// <inheritdoc/>
    public async Task<bool> NamespaceExistsAsync(Namespace ns, CancellationToken ct = default)
    {
        // Without HEAD, Java's client loads the namespace.
        var method = _endpoints.Contains(NamespaceExistsEndpoint) ? HttpMethod.Head : HttpMethod.Get;
        if (method == HttpMethod.Get)
            Require(LoadNamespaceEndpoint);
        var response = await SendAsync(method, _paths.Namespace(ns), null, null, ct).ConfigureAwait(false);
        if (response.IsSuccess)
            return true;
        var error = NamespaceHandler(response, ns);
        return error is NoSuchNamespaceException ? false : throw error;
    }

    // ----- Tables -----

    /// <inheritdoc/>
    /// <remarks>A server whose configuration does not list the endpoint has no tables to list, as Java's client
    /// takes it.</remarks>
    public async Task<IReadOnlyList<TableIdentifier>> ListTablesAsync(Namespace ns, CancellationToken ct = default)
    {
        var result = new List<TableIdentifier>();
        if (!_endpoints.Contains(ListTablesEndpoint))
            return result;
        await foreach (var page in PagesAsync(_paths.Tables(ns), [], response => TableHandler(response, ns, null), ct)
                           .ConfigureAwait(false))
            foreach (var identifier in page["identifiers"]?.AsArray() ?? [])
                result.Add(ToIdentifier(identifier!));
        return result;
    }

    /// <inheritdoc/>
    /// <remarks>The server builds the table's first metadata, and Iceberg Java's server gives the schema, spec and
    /// sort order fresh ids as it does; the returned <see cref="Table"/> has them.</remarks>
    public async Task<Table> CreateTableAsync(
        TableIdentifier identifier, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null,
        string? location = null, IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default)
    {
        if (identifier is null) throw new ArgumentNullException(nameof(identifier));
        if (schema is null) throw new ArgumentNullException(nameof(schema));
        Require(CreateTableEndpoint);
        var body = new JsonObject
        {
            ["name"] = identifier.Name,
            ["location"] = location,
            ["schema"] = Node(schema),
            ["partition-spec"] = spec is null ? null : Node(spec),
            ["write-order"] = sortOrder is null ? null : Node(sortOrder),
            ["properties"] = Strings(properties),
            ["stage-create"] = false,
        };
        var response = await SendAsync(HttpMethod.Post, _paths.Tables(identifier.Namespace), null, body, ct).ConfigureAwait(false);
        if (!response.IsSuccess)
        {
            var (type, message) = response.Error();
            throw response.Status switch
            {
                404 => new NoSuchNamespaceException(identifier.Namespace),
                409 => new TableAlreadyExistsException(identifier),
                _ => Default(response.Status, type, message),
            };
        }
        return await IssueAsync(identifier, response.Json(), null, ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async Task<Table> LoadTableAsync(TableIdentifier identifier, CancellationToken ct = default)
    {
        // Java's client takes a server that cannot load tables as having none.
        if (!_endpoints.Contains(LoadTableEndpoint))
            throw new NoSuchTableException(identifier);
        var response = await SendAsync(HttpMethod.Get, _paths.Table(identifier), [Pair("snapshots", "all")], null, ct)
            .ConfigureAwait(false);
        if (!response.IsSuccess)
            throw TableHandler(response, identifier.Namespace, identifier);
        return await IssueAsync(identifier, response.Json(), null, ct).ConfigureAwait(false);
    }

    /// <summary>Registers an existing table's metadata file as <paramref name="identifier"/>
    /// (<c>POST .../register</c>).</summary>
    /// <exception cref="TableAlreadyExistsException">A table with the identifier already exists.</exception>
    /// <exception cref="NoSuchNamespaceException">The namespace does not exist.</exception>
    public async Task<Table> RegisterTableAsync(TableIdentifier identifier, string metadataLocation, CancellationToken ct = default)
    {
        Require(RegisterTableEndpoint);
        var body = new JsonObject { ["name"] = identifier.Name, ["metadata-location"] = metadataLocation };
        var response = await SendAsync(HttpMethod.Post, _paths.Register(identifier.Namespace), null, body, ct).ConfigureAwait(false);
        if (!response.IsSuccess)
            throw TableHandler(response, identifier.Namespace, identifier);
        return await IssueAsync(identifier, response.Json(), null, ct).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    /// <remarks>Iceberg Java's client answers <see langword="false"/> for a table that does not exist; this one throws,
    /// as <see cref="ICatalog"/> says.</remarks>
    public async Task DropTableAsync(TableIdentifier identifier, bool purge = false, CancellationToken ct = default)
    {
        Require(DropTableEndpoint);
        var query = purge ? new[] { Pair("purgeRequested", "true") } : null;
        var response = await SendAsync(HttpMethod.Delete, _paths.Table(identifier), query, null, ct).ConfigureAwait(false);
        if (!response.IsSuccess)
            throw TableHandler(response, identifier.Namespace, identifier);
    }

    /// <inheritdoc/>
    public async Task RenameTableAsync(TableIdentifier from, TableIdentifier to, CancellationToken ct = default)
    {
        Require(RenameTableEndpoint);
        var body = new JsonObject { ["source"] = IdentifierNode(from), ["destination"] = IdentifierNode(to) };
        var response = await SendAsync(HttpMethod.Post, _paths.Rename(), null, body, ct).ConfigureAwait(false);
        if (response.IsSuccess)
            return;
        // A missing source is a missing table, so the namespace a rename finds missing is the destination's.
        var error = TableHandler(response, to.Namespace, from);
        throw error is TableAlreadyExistsException ? new TableAlreadyExistsException(to) : error;
    }

    /// <inheritdoc/>
    public async Task<bool> TableExistsAsync(TableIdentifier identifier, CancellationToken ct = default)
    {
        // Without HEAD, Java's client loads the table, and a server that cannot has none.
        if (!_endpoints.Contains(TableExistsEndpoint) && !_endpoints.Contains(LoadTableEndpoint))
            return false;
        RestResponse response = _endpoints.Contains(TableExistsEndpoint)
            ? await SendAsync(HttpMethod.Head, _paths.Table(identifier), null, null, ct).ConfigureAwait(false)
            : await SendAsync(HttpMethod.Get, _paths.Table(identifier), [Pair("snapshots", "all")], null, ct).ConfigureAwait(false);
        if (response.IsSuccess)
            return true;
        var error = TableHandler(response, identifier.Namespace, identifier);
        return error is NoSuchTableException ? false : throw error;
    }

    /// <inheritdoc/>
    /// <exception cref="CommitStateUnknownException">The server failed (a <c>5xx</c>), the connection dropped once the
    /// request could have been sent, or a retry after either was refused: the commit may or may not have been written.
    /// </exception>
    public Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
        CommitTableCoreAsync(baseTable, newMetadata, [], ct);

    /// <inheritdoc/>
    /// <remarks>The commit carries the requirements <see cref="TableCommit.Diff"/> derives from the change, as Iceberg
    /// Java's client sends them, then each of <paramref name="requirements"/> that is not among them.</remarks>
    /// <exception cref="CommitStateUnknownException">The server failed (a <c>5xx</c>), the connection dropped once the
    /// request could have been sent, or a retry after either was refused: the commit may or may not have been written.
    /// </exception>
    public Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements,
        CancellationToken ct = default)
    {
        if (baseTable is null) throw new ArgumentNullException(nameof(baseTable));
        if (requirements is null) throw new ArgumentNullException(nameof(requirements));
        // Each requirement is about the state the change was decided from: one that fails for the base is a misuse, as
        // in the catalogs that replace the whole metadata, not a lost race.
        foreach (var requirement in requirements)
        {
            if (requirement is null)
                throw new ArgumentException("A requirement is null.", nameof(requirements));
            try
            {
                requirement.Validate(baseTable.Metadata);
            }
            catch (CommitFailedException e)
            {
                throw new ArgumentException(
                    $"A requirement does not hold for the base table, so it was not decided from it: {e.Message}",
                    nameof(requirements), e);
            }
        }
        return CommitTableCoreAsync(baseTable, newMetadata, requirements, ct);
    }

    private async Task<Table> CommitTableCoreAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> extraRequirements, CancellationToken ct)
    {
        if (baseTable is null) throw new ArgumentNullException(nameof(baseTable));
        if (newMetadata is null) throw new ArgumentNullException(nameof(newMetadata));
        var identifier = baseTable.Identifier;
        // A base built by hand, or loaded from another catalog, is a misuse, as in the other catalogs.
        if (!_issued.TryGetValue(baseTable, out var state))
            throw new ArgumentException(
                "The base table was not loaded from this catalog; load the table from this catalog before committing to it.",
                nameof(baseTable));
        if (newMetadata.TableUuid != baseTable.Metadata.TableUuid)
            throw new ArgumentException(
                $"The new metadata belongs to table {newMetadata.TableUuid}, not {baseTable.Metadata.TableUuid}.",
                nameof(newMetadata));

        var commit = TableCommit.Diff(baseTable.Metadata, newMetadata);
        if (commit.Updates.Count == 0)
            return baseTable;
        if (extraRequirements.Count > 0)
        {
            // An expiration asserts every ref, so the list can be long: a set keeps the merge linear, the list its order.
            var requirements = commit.Requirements.ToList();
            var seen = new HashSet<TableRequirement>(requirements);
            foreach (var requirement in extraRequirements)
                if (seen.Add(requirement))
                    requirements.Add(requirement);
            commit = commit with { Requirements = requirements };
        }
        Require(UpdateTableEndpoint);

        var body = JsonNode.Parse(IcebergJsonSerializer.Serialize(commit))!;
        RestResponse response;
        try
        {
            // The table's own session: a token its load response's config carried, else the catalog's.
            response = await SendAsync(HttpMethod.Post, _paths.Table(identifier), null, body, state.Session, ct).ConfigureAwait(false);
        }
        catch (HttpRequestException e) when (RestHttp.MayHaveBeenSent(e))
        {
            // The connection failed once the request could have reached the server, which may have written it. (Java's
            // client reports this as a plain RESTException; one a caller retried could write the change twice.)
            var unknown = new CommitStateUnknownException(identifier, $"the connection failed ({e.Message})", e);
            return await ReconcileAsync(baseTable, state, commit.Updates, ct).ConfigureAwait(false) ?? throw unknown;
        }
        if (response.IsSuccess)
            return await IssueAsync(identifier, response.Json(), (baseTable, state), ct).ConfigureAwait(false);

        var (type, message) = response.Error();
        bool server = response.Status is 500 or 502 or 503 or 504;
        if (server || (response.RetriedAfterServerError && response.Status is 400 or 401 or 403 or 404 or 409))
        {
            // After a 5xx or a dropped connection, the attempt that failed may have been written, so a refusal of its
            // retry (a 400, 401, 403, 404 or 409) says nothing about the commit. Thrown as the refusal it is, it would
            // let the caller delete the files that commit references (#1123). Any other answer already ends as a
            // RestException, which is not a known failure, as Java's does.
            var unknown = new CommitStateUnknownException(identifier,
                !server
                    ? $"an attempt failed and its retry was answered {response.Status} ({message})"
                    : $"Service failed: {response.Status}: {message}");
            return await ReconcileAsync(baseTable, state, commit.Updates, ct).ConfigureAwait(false) ?? throw unknown;
        }
        switch (response.Status)
        {
            case 404:
                throw new NoSuchTableException(identifier);
            case 409:
                throw new CommitFailedException(identifier, message);
            default:
                throw Default(response.Status, type, message);
        }
    }

    /// <summary>
    /// Iceberg Java 1.12's <c>reconcileOnSimpleUpdate</c>: when the commit only added a snapshot, and moved
    /// <c>main</c> to it or no ref at all (<c>expectedSnapshotIdIfSnapshotAddOnly</c> accepts both), reload the table,
    /// and if the snapshot is there the commit was written.
    /// </summary>
    private async Task<Table?> ReconcileAsync(
        Table baseTable, TableState state, IReadOnlyList<TableUpdate> updates, CancellationToken ct)
    {
        var identifier = baseTable.Identifier;
        long? added = null, main = null;
        foreach (var update in updates)
        {
            switch (update)
            {
                case TableUpdate.AddSnapshot add when added is null:
                    added = add.Snapshot.SnapshotId;
                    break;
                case TableUpdate.SetSnapshotRef set when set.RefName == SnapshotRefs.MainBranch:
                    main = set.Ref.SnapshotId;
                    break;
                default:
                    return null;
            }
        }
        if (added is null || (main is not null && main != added) || !_endpoints.Contains(LoadTableEndpoint))
            return null;

        try
        {
            var response = await SendAsync(HttpMethod.Get, _paths.Table(identifier), null, null, state.Session, ct).ConfigureAwait(false);
            if (!response.IsSuccess)
                return null;
            var table = await IssueAsync(identifier, response.Json(), (baseTable, state), ct).ConfigureAwait(false);
            return table.Metadata.Snapshots.Any(s => s.SnapshotId == added) ? table : null;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // Still unknown, as Java takes a failed reload.
            return null;
        }
    }

    // ----- Requests -----

    /// <summary>Java's <c>Endpoint.check</c>: an operation the server's configuration does not list is refused here,
    /// not sent.</summary>
    private void Require(string endpoint)
    {
        if (!_endpoints.Contains(endpoint))
            throw new NotSupportedException($"Server does not support endpoint: {endpoint}");
    }

    private Task<RestResponse> SendAsync(
        HttpMethod method, string path, IEnumerable<KeyValuePair<string, string>>? query, JsonNode? body, CancellationToken ct) =>
        SendAsync(method, path, query, body, _session, ct);

    private Task<RestResponse> SendAsync(
        HttpMethod method, string path, IEnumerable<KeyValuePair<string, string>>? query, JsonNode? body,
        RestAuthSession session, CancellationToken ct)
    {
        // Java's client puts an Idempotency-Key on each mutation when the server's configuration offers them.
        string? key = _idempotencyKeys && method != HttpMethod.Get && method != HttpMethod.Head ? UuidV7.New() : null;
        return _http.SendAsync(method, path, query, body, session.Authorization, key, ct);
    }

    /// <summary>Each page of a listing, following <c>next-page-token</c> from an empty first token.</summary>
    private async IAsyncEnumerable<JsonNode> PagesAsync(
        string path, KeyValuePair<string, string>[] query, Func<RestResponse, Exception> error,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        string token = "";
        while (true)
        {
            var parameters = query.ToList();
            if (_pageSize is not null)
                parameters.Add(Pair("pageSize", _pageSize));
            parameters.Add(Pair("pageToken", token));
            var response = await SendAsync(HttpMethod.Get, path, parameters, null, ct).ConfigureAwait(false);
            if (!response.IsSuccess)
                throw error(response);
            var page = response.Json();
            yield return page;
            if (page["next-page-token"]?.GetValue<string>() is not { Length: > 0 } next)
                yield break;
            token = next;
        }
    }

    // ----- Errors (Iceberg Java's ErrorHandlers) -----

    private static Exception NamespaceHandler(RestResponse response, Namespace ns)
    {
        var (type, message) = response.Error();
        return response.Status switch
        {
            400 when type == "NamespaceNotEmptyException" => new NamespaceNotEmptyException(ns),
            400 => new RestBadRequestException(400, type, message),
            404 => new NoSuchNamespaceException(ns),
            409 => new NamespaceAlreadyExistsException(ns),
            _ => Default(response.Status, type, message),
        };
    }

    private static Exception TableHandler(RestResponse response, Namespace ns, TableIdentifier? identifier)
    {
        var (type, message) = response.Error();
        return response.Status switch
        {
            404 when type == "NoSuchNamespaceException" || identifier is null => new NoSuchNamespaceException(ns),
            404 => new NoSuchTableException(identifier!),
            409 when identifier is not null => new TableAlreadyExistsException(identifier),
            _ => Default(response.Status, type, message),
        };
    }

    private static Exception Default(int status, string? type, string message) => status switch
    {
        400 when type == "IllegalArgumentException" => new RestIllegalArgumentException(status, type, message),
        400 => new RestBadRequestException(status, type, message),
        401 => new RestNotAuthorizedException(status, type, message),
        403 => new RestForbiddenException(status, type, message),
        500 => new RestServiceFailureException(status, type, message),
        501 => new NotSupportedException(message),
        503 => new RestServiceUnavailableException(status, type, message),
        _ => new RestCatalogException($"Unable to process (code: {status}, type: {type ?? "null"}): {message}", status, type, message),
    };

    // ----- JSON -----

    /// <summary>
    /// The <see cref="Table"/> a load response describes, tracked as issued by this catalog. A table that is loaded
    /// (or created, or registered) gets a resolver of its own and a session from its response's <c>config</c>. One
    /// that a commit or its reconcile returns (<paramref name="from"/>) keeps its base's resolver, session, config and
    /// storage credentials, as Java's table operations keep theirs.
    /// </summary>
    private async Task<Table> IssueAsync(
        TableIdentifier identifier, JsonNode response, (Table Table, TableState State)? from, CancellationToken ct)
    {
        var metadata = IcebergJsonSerializer.Deserialize<TableMetadata>(
            response["metadata"]?.ToJsonString() ?? throw new System.Text.Json.JsonException("The response has no table metadata."));
        var location = response["metadata-location"]?.GetValue<string>();
        Table table;
        TableState state;
        if (from is var (baseTable, baseState))
        {
            table = new Table(identifier, metadata, location, baseTable.Resolver);
            state = baseState;
        }
        else
        {
            var config = new Dictionary<string, string>(StringComparer.Ordinal);
            Merge(config, response["config"]);
            var credentials = new List<RestStorageCredential>();
            foreach (var credential in response["storage-credentials"]?.AsArray() ?? [])
            {
                var values = new Dictionary<string, string>(StringComparer.Ordinal);
                Merge(values, credential!["config"]);
                credentials.Add(new RestStorageCredential(
                    credential["prefix"]?.GetValue<string>() ?? throw new System.Text.Json.JsonException("A storage credential has no prefix."),
                    values));
            }
            var session = await _auth.TableSessionAsync(config, _session, ct).ConfigureAwait(false);
            state = new TableState(session, config, credentials);
            table = new Table(identifier, metadata, location, _resolver is null ? new StorageResolver() : new StorageResolver(_resolver));
        }
        _issued.Add(table, state);
        return table;
    }

    /// <summary>
    /// The <c>config</c> of the load response <paramref name="table"/> came from: table-level properties, which can
    /// include storage credentials (<c>s3.*</c>, <c>adls.sas-token.*</c>, <c>gcs.oauth2.token</c>) and a token. Kept for
    /// building storage clients; EngineeredWood builds none from it.
    /// </summary>
    /// <exception cref="ArgumentException"><paramref name="table"/> did not come from this catalog.</exception>
    public IReadOnlyDictionary<string, string> GetTableConfig(Table table) => State(table).Config;

    /// <summary>The <c>storage-credentials</c> of the load response <paramref name="table"/> came from: credentials the
    /// catalog vended, each for the locations under its prefix. EngineeredWood builds no storage client from them;
    /// register one in <see cref="Table.Resolver"/> to use them.</summary>
    /// <exception cref="ArgumentException"><paramref name="table"/> did not come from this catalog.</exception>
    public IReadOnlyList<RestStorageCredential> GetStorageCredentials(Table table) => State(table).StorageCredentials;

    private TableState State(Table table)
    {
        if (table is null) throw new ArgumentNullException(nameof(table));
        return _issued.TryGetValue(table, out var state)
            ? state
            : throw new ArgumentException("The table was not loaded from this catalog.", nameof(table));
    }

    private static JsonNode? Node<T>(T value) => JsonNode.Parse(IcebergJsonSerializer.Serialize(value));

    private static JsonArray Levels(Namespace ns) => new(ns.Levels.Select(l => (JsonNode?)JsonValue.Create(l)).ToArray());

    private static JsonObject IdentifierNode(TableIdentifier identifier) =>
        new() { ["namespace"] = Levels(identifier.Namespace), ["name"] = identifier.Name };

    private static JsonObject Strings(IReadOnlyDictionary<string, string>? values)
    {
        var result = new JsonObject();
        foreach (var (key, value) in values ?? new Dictionary<string, string>())
            result[key] = value;
        return result;
    }

    private static Namespace ToNamespace(JsonNode levels) =>
        new(levels.AsArray().Select(l => l!.GetValue<string>()).ToList());

    private static TableIdentifier ToIdentifier(JsonNode identifier) =>
        new(ToNamespace(identifier["namespace"]!), identifier["name"]!.GetValue<string>());

    /// <inheritdoc/>
    /// <remarks>Stops refreshing the catalog's tokens.</remarks>
    public void Dispose()
    {
        _session.Dispose();
        _auth.Dispose();
        _http.Dispose();
    }
}
