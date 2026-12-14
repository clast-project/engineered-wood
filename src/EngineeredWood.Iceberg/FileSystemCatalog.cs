// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>An <see cref="ICatalog"/> implementation that persists namespace and table metadata
/// as JSON files under a warehouse location, using the Hadoop-style layout
/// with version-hint files and numbered metadata versions.</para>
/// <para>Every location it writes into table metadata is absolute, under the warehouse (for example
/// <c>file:///C:/wh/db/t</c> or <c>s3://bucket/wh/db/t</c>), as other engines require. Files a table names
/// elsewhere are reached through the same <see cref="Resolver"/>.</para>
/// <para>A table's metadata files stay under <c>&lt;location&gt;/metadata</c>: a create or commit whose metadata sets
/// <c>write.metadata.path</c> is refused with <see cref="ArgumentException"/>, as Java's Hadoop catalog refuses it
/// ("Hadoop path-based tables cannot relocate metadata").</para>
/// </summary>
public sealed class FileSystemCatalog : ICatalog
{
    private readonly ITableFileSystem _fs;
    private readonly StorageLocation _warehouse;

    /// <summary>
    /// Initializes a catalog over the warehouse at <paramref name="warehouse"/>, which <paramref name="resolver"/>
    /// must reach (it may be registered there itself or lie under a registered prefix). The catalog's own files
    /// (metadata versions, version hints, namespace properties) are read and written through the file system the
    /// warehouse resolves to, as a Hadoop catalog uses one FileIO for its warehouse; a narrower registration, for one
    /// table's credentials say, serves the files that table names (manifests, data), which are reached through
    /// <see cref="Resolver"/>. Both must therefore reach the same storage.
    /// </summary>
    public FileSystemCatalog(StorageResolver resolver, StorageLocation warehouse)
    {
        Resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
        _warehouse = warehouse ?? throw new ArgumentNullException(nameof(warehouse));
        var resolved = resolver.Resolve(warehouse);
        _fs = SubtreeFileSystem.Create(resolved.FileSystem, resolved.Path);
    }

    /// <summary>Initializes a catalog over the local directory <paramref name="fs"/> is rooted at.</summary>
    public FileSystemCatalog(IO.Local.LocalTableFileSystem fs)
        : this(new StorageResolver().Register(fs), fs.Location)
    {
    }

    /// <summary>Reaches the files the catalog's tables name, for <see cref="Manifest.TableOperations"/> and
    /// <see cref="Expressions.TableScan"/>.</summary>
    public StorageResolver Resolver { get; }

    /// <summary>The warehouse location tables are created under.</summary>
    public StorageLocation Warehouse => _warehouse;

    /// <summary>The table <paramref name="identifier"/> names, in the Hadoop layout at its path under the warehouse.</summary>
    private HadoopTableStore Store(TableIdentifier identifier) =>
        new(_fs, TablePath(identifier), DefaultLocation(identifier), identifier, Resolver);

    /// <summary>The location a table lives at: its path under the warehouse.</summary>
    private StorageLocation DefaultLocation(TableIdentifier identifier) => _warehouse.Combine(TablePath(identifier));

    /// <summary>
    /// <see cref="DefaultLocation"/>, for a table about to be created there. The location is written into
    /// the metadata as text and parsed by every later read, so it must read back as itself: under a <c>file:</c>
    /// warehouse a <c>#</c> or <c>?</c> in a name would start a fragment or query.
    /// </summary>
    private StorageLocation ReadableLocation(TableIdentifier identifier)
    {
        var location = DefaultLocation(identifier);
        if (!StorageLocation.TryParse(location.ToString(), out var reparsed) || reparsed != location)
            throw new ArgumentException(
                $"{identifier} cannot be a table in this catalog: its location, '{location}', would not read back as " +
                "a storage location.", nameof(identifier));
        return location;
    }

    // --- Namespace operations ---

    private static string NamespacePath(Namespace ns)
    {
        foreach (var level in ns.Levels)
            ThrowIfNotOneSegment(level, "namespace level");
        return string.Join("/", ns.Levels);
    }

    /// <summary>
    /// Refuses a namespace level or table name that is not one plain path segment. Each one is a directory under the
    /// warehouse, so a <c>..</c>, a <c>.</c>, an empty name or a separator would put the files elsewhere: in a
    /// sibling of the warehouse, still inside the backend's root, where no root check catches it.
    /// </summary>
    private static void ThrowIfNotOneSegment(string name, string what)
    {
        if (name.Length == 0 || name is "." or ".." || name.IndexOfAny(['/', '\\']) >= 0 || name.Any(char.IsControl))
            throw new ArgumentException(
                $"The {what} '{name}' is not a valid name in a file-system catalog: it is a directory under the " +
                "warehouse, so it cannot be empty, '.' or '..', or hold a '/', a '\\' or a control character.");
    }

    private static string NamespacePropertiesPath(Namespace ns) =>
        $"{NamespacePath(ns)}/.namespace-properties.json";

    public async Task<IReadOnlyList<Namespace>> ListNamespacesAsync(
        Namespace? parent = null, CancellationToken ct = default)
    {
        var prefix = parent is null || parent.IsEmpty
            ? ""
            : NamespacePath(parent) + "/";

        var depth = parent is null || parent.IsEmpty ? 1 : parent.Length + 1;
        var result = new List<Namespace>();
        var seen = new HashSet<string>();

        await foreach (var file in _fs.ListAsync(prefix, ct).ConfigureAwait(false))
        {
            if (!file.Path.EndsWith("/.namespace-properties.json", StringComparison.Ordinal))
                continue;

            // Extract the namespace from the path by taking the expected depth of levels
            var parts = file.Path.Split('/');
            if (parts.Length < depth + 1) // need at least depth levels + the filename
                continue;

            var levels = parts.Take(depth).ToArray();
            var key = string.Join("/", levels);
            if (seen.Add(key))
                result.Add(new Namespace(levels));
        }

        return result;
    }

    public async Task CreateNamespaceAsync(
        Namespace ns,
        IReadOnlyDictionary<string, string>? properties = null,
        CancellationToken ct = default)
    {
        if (ns.IsEmpty)
            throw new ArgumentException("Cannot create empty namespace");

        var propsPath = NamespacePropertiesPath(ns);

        if (await _fs.ExistsAsync(propsPath, ct).ConfigureAwait(false))
            throw new NamespaceAlreadyExistsException(ns);

        var props = properties ?? new Dictionary<string, string>();
        var json = IcebergJsonSerializer.Serialize(props);
        await _fs.WriteAllBytesAsync(propsPath, Encoding.UTF8.GetBytes(json), ct)
            .ConfigureAwait(false);
    }

    public async Task<IReadOnlyDictionary<string, string>> GetNamespacePropertiesAsync(
        Namespace ns, CancellationToken ct = default)
    {
        var propsPath = NamespacePropertiesPath(ns);

        if (!await _fs.ExistsAsync(propsPath, ct).ConfigureAwait(false))
            throw new NoSuchNamespaceException(ns);

        var data = await _fs.ReadAllBytesAsync(propsPath, ct).ConfigureAwait(false);
        var json = Encoding.UTF8.GetString(data);
        return IcebergJsonSerializer.Deserialize<Dictionary<string, string>>(json);
    }

    public async Task UpdateNamespacePropertiesAsync(
        Namespace ns,
        IReadOnlyList<string>? removals = null,
        IReadOnlyDictionary<string, string>? updates = null,
        CancellationToken ct = default)
    {
        var propsPath = NamespacePropertiesPath(ns);

        if (!await _fs.ExistsAsync(propsPath, ct).ConfigureAwait(false))
            throw new NoSuchNamespaceException(ns);

        var data = await _fs.ReadAllBytesAsync(propsPath, ct).ConfigureAwait(false);
        var props = IcebergJsonSerializer.Deserialize<Dictionary<string, string>>(
            Encoding.UTF8.GetString(data));

        if (removals is not null)
            foreach (var key in removals)
                props.Remove(key);

        if (updates is not null)
            foreach (var (key, value) in updates)
                props[key] = value;

        var updatedJson = IcebergJsonSerializer.Serialize(props);
        await _fs.WriteAllBytesAsync(propsPath, Encoding.UTF8.GetBytes(updatedJson), ct)
            .ConfigureAwait(false);
    }

    public async Task DropNamespaceAsync(Namespace ns, CancellationToken ct = default)
    {
        var propsPath = NamespacePropertiesPath(ns);

        if (!await _fs.ExistsAsync(propsPath, ct).ConfigureAwait(false))
            throw new NoSuchNamespaceException(ns);

        var nsPrefix = NamespacePath(ns) + "/";

        // Check for tables and child namespaces by scanning files
        await foreach (var file in _fs.ListAsync(nsPrefix, ct).ConfigureAwait(false))
        {
            // Skip the namespace's own properties file
            if (file.Path == propsPath.Replace('\\', '/'))
                continue;

            // A table: any .../metadata/v<N>.metadata.json below the namespace.
            var parts = file.Path.Split('/');
            if (parts.Length >= 2 && parts[^2] == "metadata" && HadoopTableStore.ParseMetadataVersion(parts[^1]) is not null)
                throw new NamespaceNotEmptyException(ns);

            if (file.Path.EndsWith("/.namespace-properties.json", StringComparison.Ordinal))
                throw new NamespaceNotEmptyException(ns);
        }

        await _fs.DeleteAsync(propsPath, ct).ConfigureAwait(false);
    }

    public async Task<bool> NamespaceExistsAsync(Namespace ns, CancellationToken ct = default)
    {
        return await _fs.ExistsAsync(NamespacePropertiesPath(ns), ct).ConfigureAwait(false);
    }

    // --- Table operations ---
    //
    // Each table is a HadoopTableStore at <ns...>/<table> under the warehouse: see it for the layout and the commit
    // point.

    private static string TablePath(TableIdentifier id)
    {
        ThrowIfNotOneSegment(id.Name, "table name");
        return $"{NamespacePath(id.Namespace)}/{id.Name}";
    }

    public async Task<IReadOnlyList<TableIdentifier>> ListTablesAsync(
        Namespace ns, CancellationToken ct = default)
    {
        if (!await _fs.ExistsAsync(NamespacePropertiesPath(ns), ct).ConfigureAwait(false))
            throw new NoSuchNamespaceException(ns);

        var nsPrefix = NamespacePath(ns) + "/";
        var result = new List<TableIdentifier>();
        var seen = new HashSet<string>();

        await foreach (var file in _fs.ListAsync(nsPrefix, ct).ConfigureAwait(false))
        {
            // Exactly <table>/metadata/v<N>.metadata.json below the namespace: deeper paths belong to child
            // namespaces' tables.
            var parts = file.Path.Substring(nsPrefix.Length).Split('/');
            if (parts.Length != 3 || parts[1] != "metadata" || HadoopTableStore.ParseMetadataVersion(parts[2]) is null)
                continue;

            if (seen.Add(parts[0]))
                result.Add(new TableIdentifier(ns, parts[0]));
        }

        return result;
    }

    public async Task<Table> CreateTableAsync(
        TableIdentifier identifier,
        Schema schema,
        PartitionSpec? spec = null,
        SortOrder? sortOrder = null,
        string? location = null,
        IReadOnlyDictionary<string, string>? properties = null,
        CancellationToken ct = default)
    {
        if (!await _fs.ExistsAsync(NamespacePropertiesPath(identifier.Namespace), ct).ConfigureAwait(false))
            throw new NoSuchNamespaceException(identifier.Namespace);

        // Iceberg locations are absolute: a relative one names no base other engines would agree on. A table lives at
        // its path under the warehouse and nowhere else, as in Iceberg Java's HadoopCatalog (whose withLocation
        // refuses any other location): the catalog finds a table by that path.
        var defaultLocation = ReadableLocation(identifier);
        if (location is not null && StorageLocation.Parse(location) != defaultLocation)
            throw new ArgumentException(
                $"A file-system catalog keeps each table at its path under the warehouse, '{defaultLocation}'; it " +
                $"cannot create {identifier} at '{location}'.", nameof(location));
        // Written as a URI even when given as a bare path, so any engine can resolve it.
        var tableLocation = location is null ? defaultLocation.ToString() : StorageLocation.Parse(location).ToString();
        var metadata = TableMetadata.Create(schema, spec, sortOrder, tableLocation, properties);
        return await CreateAsync(identifier, metadata, ct).ConfigureAwait(false);
    }

    public async Task<Table> LoadTableAsync(
        TableIdentifier identifier, CancellationToken ct = default) =>
        await Store(identifier).LoadAsync(ct).ConfigureAwait(false);

    /// <summary>
    /// <para>Drops a table. Its version files and version hint are deleted, and so are the manifest lists, manifests
    /// and statistics files its metadata references; data and delete files are left in place. With
    /// <paramref name="purge"/>, this is <see cref="PurgeTableAsync"/>, which deletes those as well.</para>
    /// <para>Files are deleted by what the metadata references, not by listing the table's directory, as Iceberg
    /// Java's purge does (#983). A file the drop cannot read the references of (a missing or unreadable manifest
    /// list) is skipped, so a broken table can still be dropped. Files the metadata references outside the table's
    /// location are never deleted (see <see cref="PurgeTableAsync"/>).</para>
    /// </summary>
    public async Task DropTableAsync(
        TableIdentifier identifier, bool purge = false, CancellationToken ct = default)
    {
        if (purge)
        {
            await PurgeTableAsync(identifier, ct).ConfigureAwait(false);
            return;
        }

        if (!await TableExistsAsync(identifier, ct).ConfigureAwait(false))
            throw new NoSuchTableException(identifier);

        // A table this catalog cannot load (one written with a relative location, say) can still be dropped; only
        // its version files then go.
        List<string> owned = [];
        try
        {
            var table = await LoadTableAsync(identifier, ct).ConfigureAwait(false);
            var found = await TableFiles.MetadataFilesAsync(
                new LocationFileSystem(Resolver), table.Metadata, strict: false, ct).ConfigureAwait(false);
            // A reference that names no file is skipped: a drop does what it can.
            (owned, _, _) = Partition(table.Metadata, found.Files);
        }
        catch (Exception ex) when (ex is FormatException or System.Text.Json.JsonException or FileNotFoundException
            or UnsupportedTableFeatureException)
        {
        }

        await RemoveAllVersionsAsync(identifier, ct).ConfigureAwait(false);
        await TableFiles.DeleteAsync(new LocationFileSystem(Resolver), owned, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// <para>Drops a table and deletes every file its metadata references, as Iceberg Java's
    /// <c>CatalogUtil.dropTableData</c> does: each snapshot's manifest list, the manifests it lists and the data and
    /// delete files they list, and statistics and partition-statistics files; then its version files and hint.</para>
    /// <para>Only files under the table's location are deleted. A file the metadata references anywhere else (after
    /// a copy or a migration it may be another table's) is left in place and reported in
    /// <see cref="PurgeResult.FilesOutsideTable"/>. Files under the table's directory that no metadata references (a
    /// failed commit's, say) are not deleted.</para>
    /// <para>Every manifest list and manifest is read before anything is deleted. If one is missing or cannot be
    /// read, or the metadata references a file by something that is not a file's location, the purge throws and
    /// the table is left as it was: those files cannot be found or deleted, and would be left behind.
    /// <see cref="DropTableAsync"/> without purge still drops such a table.</para>
    /// <para>The manifests are then read a second time, a few at a time, to delete the files they list, so memory
    /// scales with the table's manifests rather than with its data files (#1027). A manifest that has disappeared
    /// by then (a concurrent snapshot expiry can delete one) is skipped.</para>
    /// </summary>
    public async Task<PurgeResult> PurgeTableAsync(TableIdentifier identifier, CancellationToken ct = default)
    {
        var table = await LoadTableAsync(identifier, ct).ConfigureAwait(false);
        var metadata = table.Metadata;
        var location = StorageLocation.Parse(metadata.Location);
        var fs = new LocationFileSystem(Resolver);

        // First pass: check that every manifest list and manifest can be read and that every reference names a
        // file, keeping only the manifests and the (normally few) files outside the table.
        var found = await TableFiles.MetadataFilesAsync(fs, metadata, strict: true, ct).ConfigureAwait(false);
        var (owned, outside, invalid) = Partition(metadata, found.Files);
        // Refused before anything is deleted, as an unreadable manifest is: deleting the rest would end the table
        // while leaving this file, whatever it is, in place.
        FormatException NotAFile(string reference) => new(
            $"{identifier}'s metadata references '{reference}', which is not the location of a file, so it cannot " +
            "be deleted; the table was not purged. DropTableAsync without purge drops it, leaving its data files.");
        if (invalid.Count > 0)
            throw NotAFile(invalid[0]);
        var outsideSeen = new HashSet<string>(outside, LocationComparer.Instance);
        await TableFiles.ForEachContentFileAsync(fs, metadata, found.Manifests, skipMissing: false, (file, _) =>
        {
            if (!LocationFileSystem.IsFileLocation(file))
                throw NotAFile(file);
            if (!StorageLocation.Parse(file).IsUnder(location))
            {
                lock (outsideSeen)
                {
                    if (outsideSeen.Add(file))
                        outside.Add(file);
                }
            }
            return default;
        }, ct).ConfigureAwait(false);

        // Versions committed while the files were being read are deleted too, but the files they added are not
        // known here and are left behind.
        await RemoveAllVersionsAsync(identifier, ct).ConfigureAwait(false);

        // Second pass: the data and delete files, manifest by manifest, then the files that reach them. A file the
        // first pass did not see (the manifest changed between the passes) is deleted only if it is under the table.
        long deleted = 0;
        await TableFiles.ForEachContentFileAsync(fs, metadata, found.Manifests, skipMissing: true, async (file, token) =>
        {
            if (LocationFileSystem.IsFileLocation(file) && StorageLocation.Parse(file).IsUnder(location))
            {
                await fs.DeleteAsync(file, token).ConfigureAwait(false);
                Interlocked.Increment(ref deleted);
            }
        }, ct).ConfigureAwait(false);
        await TableFiles.DeleteAsync(fs, owned, ct).ConfigureAwait(false);
        return new PurgeResult(deleted + owned.Count, outside);
    }

    /// <summary>
    /// Splits referenced files into those under the table's location, those elsewhere, and references that are
    /// not the location of a file (relative, or ending with a separator, which names a prefix: #984), which no
    /// file system can delete.
    /// </summary>
    private static (List<string> Owned, List<string> Outside, List<string> Invalid) Partition(
        TableMetadata metadata, IEnumerable<string> files)
    {
        var location = StorageLocation.Parse(metadata.Location);
        var owned = new List<string>();
        var outside = new List<string>();
        var invalid = new List<string>();
        foreach (var file in files)
        {
            if (!LocationFileSystem.IsFileLocation(file))
                invalid.Add(file);
            else
                (StorageLocation.Parse(file).IsUnder(location) ? owned : outside).Add(file);
        }
        return (owned, outside, invalid);
    }

    /// <summary>
    /// Deletes the table's versions until a listing finds none. A commit can publish a new version while the old
    /// ones are being deleted; this narrows the race but cannot close it: the Hadoop layout has no way to make the
    /// delete conditional, so a commit that publishes after the last listing re-creates the table at its version
    /// (see doc/known-issues.md, "Commits").
    /// </summary>
    private async ValueTask RemoveAllVersionsAsync(TableIdentifier identifier, CancellationToken ct)
    {
        for (var round = 1; ; round++)
        {
            var store = Store(identifier);
            await store.RemoveVersionsAsync(ct).ConfigureAwait(false);
            if ((await store.ListVersionsAsync(ct).ConfigureAwait(false)).Count == 0)
                return;
            if (round == MaxRemovalRounds)
                throw new CommitFailedException(identifier,
                    $"new versions kept being committed while the table was dropped ({round} rounds); it was not dropped.");
        }
    }

    /// <summary>
    /// Not supported, as in Iceberg Java's <c>HadoopCatalog</c> ("Cannot rename Hadoop tables"). In this layout a
    /// table is its directory under the warehouse, and its manifests and data are under that directory. A rename
    /// that moved no files would leave them in a directory that a later table of the old name also uses, where
    /// that table's drop deletes them (Iceberg Java's Hadoop catalog deletes the whole directory, even without
    /// purge); moving them would mean rewriting every manifest list and manifest (#983).
    /// </summary>
    /// <exception cref="NotSupportedException">Always.</exception>
    public Task RenameTableAsync(
        TableIdentifier from, TableIdentifier to, CancellationToken ct = default) =>
        throw new NotSupportedException(
            "A file-system catalog cannot rename tables: a table is its directory under the warehouse, and its " +
            "files would stay in the old one. Iceberg Java's HadoopCatalog refuses renames for the same reason.");

    public async Task<bool> TableExistsAsync(
        TableIdentifier identifier, CancellationToken ct = default) =>
        await Store(identifier).ExistsAsync(ct).ConfigureAwait(false);

    public async Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
        await Store(baseTable.Identifier).CommitAsync(baseTable, newMetadata, ct).ConfigureAwait(false);

    /// <inheritdoc/>
    /// <remarks>The commit replaces the whole metadata only while the table is at <paramref name="baseTable"/>'s
    /// version, so requirements that hold for <paramref name="baseTable"/> still hold when it is written.</remarks>
    public Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements,
        CancellationToken ct = default)
    {
        if (baseTable is null) throw new ArgumentNullException(nameof(baseTable));
        TableRequirement.ThrowIfNotMetByBase(baseTable.Metadata, requirements, nameof(requirements));
        return CommitTableAsync(baseTable, newMetadata, ct);
    }

    // --- Internal helpers ---

    /// <summary>How many times a drop deletes newly committed versions before giving up.</summary>
    private const int MaxRemovalRounds = 5;

    private ValueTask<Table> CreateAsync(TableIdentifier identifier, TableMetadata metadata, CancellationToken ct) =>
        Store(identifier).CreateAsync(metadata, ct);
}
