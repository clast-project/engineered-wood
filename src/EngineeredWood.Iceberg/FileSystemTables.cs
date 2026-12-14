// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Tables named by their location rather than by a catalog, as Iceberg Java's <c>HadoopTables</c> keeps them: a
/// table at <c>s3://bucket/t</c> is <c>s3://bucket/t/metadata/v&lt;N&gt;.metadata.json</c> plus a
/// <c>version-hint.text</c>. This is the layout and commit point of <see cref="FileSystemCatalog"/>, without its
/// warehouse and namespaces, so a table can be kept anywhere: inside a Delta table's directory, for example.</para>
/// <para>A commit is an atomic create-if-absent of the next version file; of two writers based on the same version
/// exactly one wins, and the other gets <see cref="CommitFailedException"/>. Storage must offer that create (local
/// files, Azure, GCS, and S3 with conditional writes do), as for <see cref="FileSystemCatalog"/>.</para>
/// <para>A table's <see cref="Table.Identifier"/> is its location, in the empty namespace, as in <c>HadoopTables</c>.</para>
/// <para>Its metadata files stay under <c>&lt;location&gt;/metadata</c>: a create or commit whose metadata sets
/// <c>write.metadata.path</c> is refused with <see cref="ArgumentException"/>, as Java's <c>HadoopTableOperations</c>
/// refuses it.</para>
/// </summary>
/// <example>
/// <code>
/// var tables = new FileSystemTables(resolver);
/// await tables.CreateTableAsync("file:///data/events", schema);
/// var committed = await new AppendFiles(resolver).AppendFile(file).CommitAsync(tables, "file:///data/events");
/// </code>
/// </example>
public sealed class FileSystemTables
{
    /// <summary>Creates tables that reach their files, metadata included, through <paramref name="resolver"/>.</summary>
    public FileSystemTables(StorageResolver resolver)
        : this(resolver, allowsWriteMetadataPath: false)
    {
    }

    /// <summary>Creates tables as the public constructor does, but whose metadata may set <c>write.metadata.path</c>
    /// when <paramref name="allowsWriteMetadataPath"/>. For the Delta UniForm converter only: it writes the Hadoop
    /// layout for tables whose Iceberg properties Delta sets, and keeps their metadata files under
    /// <c>&lt;location&gt;/metadata</c> whatever the property says.</summary>
    internal FileSystemTables(StorageResolver resolver, bool allowsWriteMetadataPath)
    {
        Resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
        _allowsWriteMetadataPath = allowsWriteMetadataPath;
    }

    private readonly bool _allowsWriteMetadataPath;

    /// <summary>Reaches every table's files.</summary>
    public StorageResolver Resolver { get; }

    /// <summary>
    /// Creates a table at <paramref name="location"/> with a new UUID and a schema, partition spec and sort order whose
    /// ids are assigned afresh, as <see cref="FileSystemCatalog.CreateTableAsync"/> does.
    /// </summary>
    /// <exception cref="TableAlreadyExistsException">A table is already at <paramref name="location"/>.</exception>
    public Task<Table> CreateTableAsync(
        string location,
        Schema schema,
        PartitionSpec? spec = null,
        SortOrder? sortOrder = null,
        IReadOnlyDictionary<string, string>? properties = null,
        CancellationToken ct = default)
    {
        var parsed = ReadableLocation(location);
        return CreateTableAsync(TableMetadata.Create(schema, spec, sortOrder, parsed.ToString(), properties), ct);
    }

    /// <summary>
    /// <para>Creates a table as <paramref name="metadata"/>, at its <see cref="TableMetadata.Location"/>, unchanged:
    /// its UUID, ids and properties are kept. Build it with <see cref="TableCommit"/> (an
    /// <see cref="TableRequirement.AssertCreate"/> commit) to choose them.</para>
    /// <para>Its location must be absolute, and so must every file it names.</para>
    /// </summary>
    /// <exception cref="TableAlreadyExistsException">A table is already at the location.</exception>
    public async Task<Table> CreateTableAsync(TableMetadata metadata, CancellationToken ct = default)
    {
        if (metadata is null) throw new ArgumentNullException(nameof(metadata));
        var location = ReadableLocation(metadata.Location, nameof(metadata));
        if (metadata.MetadataLog.Count > 0)
            throw new ArgumentException(
                "A new table's metadata cannot have a metadata log: it has no earlier versions.", nameof(metadata));
        HadoopTableStore.ThrowIfLocationsNotAbsolute(metadata);
        return await Store(location).CreateAsync(metadata with { Location = location.ToString() }, ct).ConfigureAwait(false);
    }

    /// <summary>Loads the table at <paramref name="location"/>.</summary>
    /// <exception cref="NoSuchTableException">No table is at <paramref name="location"/>.</exception>
    public async Task<Table> LoadTableAsync(string location, CancellationToken ct = default) =>
        await Store(Parse(location)).LoadAsync(ct).ConfigureAwait(false);

    /// <summary>Whether a table is at <paramref name="location"/>: whether it holds a version file.</summary>
    public async Task<bool> TableExistsAsync(string location, CancellationToken ct = default) =>
        await Store(Parse(location)).ExistsAsync(ct).ConfigureAwait(false);

    /// <summary>
    /// Commits <paramref name="newMetadata"/> as the version after <paramref name="baseTable"/>'s, which must have been
    /// loaded (or created, or committed) here.
    /// </summary>
    /// <exception cref="CommitFailedException">Another writer committed first.</exception>
    /// <exception cref="CommitStateUnknownException">Writing the new version failed without saying whether it landed,
    /// and reading it back did not settle it (#1181): the table may hold the change.</exception>
    public async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
    {
        if (baseTable is null) throw new ArgumentNullException(nameof(baseTable));
        if (newMetadata is null) throw new ArgumentNullException(nameof(newMetadata));
        return await Store(Parse(baseTable.Metadata.Location, nameof(baseTable)))
            .CommitAsync(baseTable, newMetadata, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Loads the table at <paramref name="location"/>, applies <paramref name="update"/> to its metadata and commits the
    /// result, retrying after a concurrent commit exactly as
    /// <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/>
    /// does.
    /// </summary>
    public Task<Table> CommitWithRetryAsync(
        string location,
        Func<TableMetadata, CancellationToken, ValueTask<TableMetadata>> update,
        CommitRetryOptions? options = null,
        CancellationToken ct = default) =>
        CommitWithProgressAsync(location, update, options, ct, progress: null);

    /// <summary><see cref="CommitWithRetryAsync"/>, recording in <paramref name="progress"/> whether a failure came from
    /// inside a commit call.</summary>
    internal Task<Table> CommitWithProgressAsync(
        string location,
        Func<TableMetadata, CancellationToken, ValueTask<TableMetadata>> update,
        CommitRetryOptions? options,
        CancellationToken ct,
        CommitProgress? progress)
    {
        if (update is null) throw new ArgumentNullException(nameof(update));
        var store = Store(Parse(location));
        return CatalogCommitExtensions.CommitWithRetryCoreAsync(
            store.Identifier,
            token => store.LoadAsync(token).AsTask(),
            (table, metadata, token) => store.CommitAsync(table, metadata, token).AsTask(),
            update, options, ct, progress);
    }

    /// <summary>
    /// <see cref="CommitWithRetryAsync"/> for a change that carries requirements. A commit here replaces the whole
    /// metadata only while the table is at the version the attempt was based on, so each requirement need only hold for
    /// that version.
    /// </summary>
    internal Task<Table> CommitWithRequirementsRetryAsync(
        string location,
        Func<TableMetadata, CancellationToken, ValueTask<PendingCommit>> update,
        CommitRetryOptions? options,
        CancellationToken ct)
    {
        if (update is null) throw new ArgumentNullException(nameof(update));
        var store = Store(Parse(location));
        return CatalogCommitExtensions.CommitWithRetryCoreAsync(
            store.Identifier,
            token => store.LoadAsync(token).AsTask(),
            (table, pending, token) =>
            {
                TableRequirement.ThrowIfNotMetByBase(table.Metadata, pending.Requirements, nameof(update));
                return store.CommitAsync(table, pending.Metadata, token).AsTask();
            },
            update, options, ct);
    }

    private HadoopTableStore Store(StorageLocation location)
    {
        var resolved = Resolver.Resolve(location);
        return new HadoopTableStore(
            SubtreeFileSystem.Create(resolved.FileSystem, resolved.Path), "", location,
            new TableIdentifier(Namespace.Empty, location.ToString()), Resolver, _allowsWriteMetadataPath);
    }

    private static StorageLocation Parse(string location, string parameterName = "location")
    {
        if (location is null) throw new ArgumentNullException(parameterName);
        if (!StorageLocation.TryParse(location, out var parsed))
            throw new ArgumentException(
                $"'{location}' is not an absolute location (s3://..., file:/...): a table's location must be one, so " +
                "that every engine resolves it alike.", parameterName);
        return parsed!;
    }

    /// <summary>
    /// <see cref="Parse"/>, for a table about to be created. The location is written into the metadata as text and
    /// parsed by every later read, so it must read back as itself.
    /// </summary>
    private static StorageLocation ReadableLocation(string location, string parameterName = "location")
    {
        var parsed = Parse(location, parameterName);
        if (!StorageLocation.TryParse(parsed.ToString(), out var reparsed) || reparsed != parsed)
            throw new ArgumentException(
                $"'{location}' cannot be a table's location: it would not read back as a storage location.", parameterName);
        return parsed;
    }
}
