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

    /// <summary>
    /// Refuses metadata that names a file by a location that is not absolute, or that ends with a separator and so
    /// names a prefix (#984): a snapshot's manifest list, or a statistics or partition-statistics file. Files
    /// outside the table are allowed (after a copy or a migration); expiry leaves them in place
    /// (<see cref="ExpireResult.FilesOutsideTable"/>).
    /// </summary>
    private static void ThrowIfLocationsNotAbsolute(TableMetadata metadata)
    {
        if (FirstUnreadableFile(metadata) is { } bad)
            throw new ArgumentException(
                $"The new metadata names the file {bad}, which is not an absolute location of a file.", "newMetadata");
    }

    /// <summary>A rejected location as a message shows it: quoted, or <c>null</c> for one the metadata leaves null or
    /// omits. Never null itself, so a rejection is never taken for "nothing wrong".</summary>
    private static string Rejected(string? location) => location is null ? "null" : $"'{location}'";

    /// <summary>The first manifest list, statistics or partition-statistics file the metadata names by a location
    /// that is not absolute or ends with a separator (or by none: null), as <see cref="Rejected"/> shows it; or null
    /// when there is none.</summary>
    private static string? FirstUnreadableFile(TableMetadata metadata)
    {
        foreach (var location in metadata.Snapshots.Select(s => s.ManifestList)
                     .Concat((metadata.Statistics ?? []).Select(s => s.StatisticsPath))
                     .Concat((metadata.PartitionStatistics ?? []).Select(s => s.StatisticsPath)))
        {
            if (!LocationFileSystem.IsFileLocation(location))
                return Rejected(location);
        }
        return null;
    }

    /// <summary>
    /// The first <c>metadata-log</c> entry that is not one file in the table's metadata directory, as
    /// <see cref="Rejected"/> shows it; or null when there is none. The catalog writes the log itself, of its own
    /// version files, so each entry must be one: an entry that is null, relative, names another directory, or ends
    /// with a separator (it would name the directory <c>vN.metadata.json/</c>, not the file: #984) can only come
    /// from an edit by hand.
    /// </summary>
    private static string? FirstUnloggableEntry(TableMetadata metadata, StorageLocation tableLocation)
    {
        var metadataDir = tableLocation.Combine("metadata");
        foreach (var entry in metadata.MetadataLog)
        {
            if (!StorageLocation.TryParse(entry.MetadataFile, out var logged) || logged!.EndsWithSeparator ||
                !logged.IsUnder(metadataDir) ||
                logged.RelativeTo(metadataDir) is not { Length: > 0 } name || name.IndexOf('/') >= 0)
                return Rejected(entry.MetadataFile);
        }
        return null;
    }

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

    /// <summary>The absolute location of a warehouse-relative path.</summary>
    private string Absolute(string relativePath) => _warehouse.Combine(relativePath).ToString();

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
            if (parts.Length >= 2 && parts[^2] == "metadata" && ParseMetadataVersion(parts[^1]) is not null)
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
    // Layout (Hadoop-style, as Iceberg Java's HadoopTableOperations writes it):
    //   <ns...>/<table>/metadata/v<N>.metadata.json   one file per version, N = 1, 2, ...
    //   <ns...>/<table>/metadata/version-hint.text    the latest N, as a hint only
    //
    // A table exists while it has a version file. Committing version N+1 is an atomic create-if-absent of
    // v<N+1>.metadata.json, so of two writers based on version N exactly one wins and the other gets
    // CommitFailedException. The hint is written after the commit and may be stale or missing (a writer can
    // fail between the two writes, and two writers' hint updates can land out of order); readers start from
    // it and walk forward to the newest version file.

    private const string MetadataFilePrefix = "v";
    private const string MetadataFileSuffix = ".metadata.json";
    private const string VersionHintFileName = "version-hint.text";

    private static string TablePath(TableIdentifier id)
    {
        ThrowIfNotOneSegment(id.Name, "table name");
        return $"{NamespacePath(id.Namespace)}/{id.Name}";
    }

    private static string MetadataDir(TableIdentifier id) =>
        $"{TablePath(id)}/metadata";

    private static string VersionHintPath(TableIdentifier id) =>
        $"{MetadataDir(id)}/{VersionHintFileName}";

    private static string MetadataFilePath(TableIdentifier id, int version) =>
        $"{MetadataDir(id)}/{MetadataFilePrefix}{version}{MetadataFileSuffix}";

    /// <summary>The version of a <c>v&lt;N&gt;.metadata.json</c> file name, or null for any other name.</summary>
    private static int? ParseMetadataVersion(string fileName)
    {
        if (!fileName.StartsWith(MetadataFilePrefix, StringComparison.Ordinal) ||
            !fileName.EndsWith(MetadataFileSuffix, StringComparison.Ordinal))
            return null;

        var digits = fileName.Substring(
            MetadataFilePrefix.Length,
            fileName.Length - MetadataFilePrefix.Length - MetadataFileSuffix.Length);
        if (digits.Length == 0 || digits.Length > 9 || !digits.All(c => c is >= '0' and <= '9'))
            return null;

        var version = int.Parse(digits, System.Globalization.CultureInfo.InvariantCulture);
        return version >= 1 ? version : null;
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
            if (parts.Length != 3 || parts[1] != "metadata" || ParseMetadataVersion(parts[2]) is null)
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
        TableIdentifier identifier, CancellationToken ct = default)
    {
        var version = await FindCurrentVersionAsync(identifier, ct).ConfigureAwait(false)
            ?? throw new NoSuchTableException(identifier);
        var path = MetadataFilePath(identifier, version);
        var data = await _fs.ReadAllBytesAsync(path, ct).ConfigureAwait(false);
        var metadata = IcebergJsonSerializer.Deserialize<TableMetadata>(Encoding.UTF8.GetString(data));

        // A table EngineeredWood wrote before it wrote absolute locations (#963) has a relative one ("db/t"), which
        // no engine can resolve; refuse it here, by name, rather than return a table every operation then refuses.
        if (!StorageLocation.TryParse(metadata.Location, out var location))
            throw new FormatException(
                $"{identifier}'s metadata gives its location as '{metadata.Location}', which is not an absolute " +
                "location. Tables written by EngineeredWood before it wrote absolute locations (#963) have a relative " +
                "one, which no engine can resolve; they cannot be loaded.");

        // What create and commit hold this catalog's tables to, a load holds them to as well, so nothing loaded here
        // can be purged into a state a commit would refuse: the table lives at its path under the
        // warehouse (a purge deletes what it references there), and the files it names are absolute.
        if (location != DefaultLocation(identifier))
            throw new FormatException(
                $"{identifier}'s metadata gives its location as '{metadata.Location}', but this catalog keeps it at " +
                $"'{DefaultLocation(identifier)}'; a file-system catalog cannot load a table that lives elsewhere.");
        if (FirstUnreadableFile(metadata) is { } unreadable)
            throw new FormatException(
                $"{identifier}'s metadata names the file {unreadable}, which is not an absolute location of a file: " +
                "either it is missing, or relative (tables written by EngineeredWood before it wrote absolute " +
                "locations, #963, cannot be loaded), or it ends with a separator and names a prefix (#984).");
        // Checked here as well as at commit (#985): otherwise the table loads, and every commit made from it carries
        // the entry forward and is refused, as if the caller's metadata were at fault.
        if (FirstUnloggableEntry(metadata, location!) is { } unlogged)
            throw new FormatException(
                $"{identifier}'s metadata log names {unlogged}, which is not a file in its metadata directory, " +
                $"'{location!.Combine("metadata")}'.");
        return new Table(identifier, metadata, Absolute(path), Resolver);
    }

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
            await RemoveVersionsAsync(identifier, ct).ConfigureAwait(false);
            if ((await ListVersionsAsync(identifier, ct).ConfigureAwait(false)).Count == 0)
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
        TableIdentifier identifier, CancellationToken ct = default)
    {
        return (await ListVersionsAsync(identifier, ct).ConfigureAwait(false)).Count > 0;
    }

    public async Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
    {
        var identifier = baseTable.Identifier;
        var baseVersion = ParseBaseVersion(baseTable);

        if (newMetadata.TableUuid != baseTable.Metadata.TableUuid)
            throw new ArgumentException(
                $"The new metadata belongs to table {newMetadata.TableUuid}, not {baseTable.Metadata.TableUuid}.",
                nameof(newMetadata));

        var current = await FindCurrentVersionAsync(identifier, ct).ConfigureAwait(false)
            ?? throw new NoSuchTableException(identifier);
        if (current != baseVersion)
            throw new CommitFailedException(identifier,
                $"the commit is based on version {baseVersion}, but the table is at version {current}.");

        // Same version number, but is it the same table? A drop and re-create starts again at v1.
        if (await ReadTableUuidAsync(identifier, current, ct).ConfigureAwait(false) != baseTable.Metadata.TableUuid)
            throw new CommitFailedException(identifier,
                "the table was dropped and re-created after the commit's base was loaded.");

        // The catalog keeps a table at its path under the warehouse (see CreateTableAsync), and every location in
        // its metadata is absolute; a commit can change neither.
        var tableLocation = DefaultLocation(identifier);
        if (!StorageLocation.TryParse(newMetadata.Location, out var newLocation) || newLocation != tableLocation)
            throw new ArgumentException(
                $"The new metadata's location '{newMetadata.Location}' is not {identifier}'s location in this " +
                $"catalog, '{tableLocation}'; a file-system catalog keeps each table at its path under the warehouse.",
                nameof(newMetadata));
        ThrowIfLocationsNotAbsolute(newMetadata);

        if (FirstUnloggableEntry(newMetadata, tableLocation) is { } unlogged)
            throw new ArgumentException(
                $"The new metadata's log names {unlogged}, which is not a file in {identifier}'s metadata " +
                $"directory, '{tableLocation.Combine("metadata")}'.", nameof(newMetadata));

        // Written as a URI even when given as a bare path, as CreateTableAsync writes it.
        var committed = WithPreviousMetadataLogged(newMetadata with { Location = newLocation!.ToString() }, baseTable);
        var path = MetadataFilePath(identifier, baseVersion + 1);
        var json = IcebergJsonSerializer.Serialize(committed);

        // The commit point: whoever creates v<N+1> first has committed version N+1.
        if (!await _fs.TryWriteAllBytesAsync(path, Encoding.UTF8.GetBytes(json), ct).ConfigureAwait(false))
            throw new CommitFailedException(identifier,
                $"another writer committed version {baseVersion + 1} first.");

        await TryWriteVersionHintAsync(identifier, baseVersion + 1).ConfigureAwait(false);
        return new Table(identifier, committed, Absolute(path), Resolver);
    }

    // --- Internal helpers ---

    /// <summary>
    /// Ends the table's existence by deleting its hint and version files. The hint goes first, then the
    /// versions oldest first, so a removal that fails part way leaves the newest versions (which a reader
    /// would find) rather than resurrecting an older one.
    /// </summary>
    private async ValueTask RemoveVersionsAsync(TableIdentifier identifier, CancellationToken ct)
    {
        await _fs.DeleteAsync(VersionHintPath(identifier), ct).ConfigureAwait(false);
        foreach (var (_, path) in await ListVersionsAsync(identifier, ct).ConfigureAwait(false))
            await _fs.DeleteAsync(path, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The table UUID recorded in the table's <paramref name="version"/>, or null when that version is gone (a
    /// concurrent drop), which callers treat as a different table.
    /// </summary>
    private async ValueTask<string?> ReadTableUuidAsync(TableIdentifier identifier, int version, CancellationToken ct)
    {
        var path = MetadataFilePath(identifier, version);
        if (!await _fs.ExistsAsync(path, ct).ConfigureAwait(false))
            return null;
        byte[] data;
        try
        {
            data = await _fs.ReadAllBytesAsync(path, ct).ConfigureAwait(false);
        }
        catch (FileNotFoundException)
        {
            return null;
        }
        return IcebergJsonSerializer.Deserialize<TableMetadata>(Encoding.UTF8.GetString(data)).TableUuid;
    }

    /// <summary>How many times a drop deletes newly committed versions before giving up.</summary>
    private const int MaxRemovalRounds = 5;

    private async ValueTask<Table> CreateAsync(
        TableIdentifier identifier, TableMetadata metadata, CancellationToken ct)
    {
        if (await TableExistsAsync(identifier, ct).ConfigureAwait(false))
            throw new TableAlreadyExistsException(identifier);

        // Two concurrent creators both reach here; v1 is created by exactly one of them.
        var path = MetadataFilePath(identifier, 1);
        var json = IcebergJsonSerializer.Serialize(metadata);
        if (!await _fs.TryWriteAllBytesAsync(path, Encoding.UTF8.GetBytes(json), ct).ConfigureAwait(false))
            throw new TableAlreadyExistsException(identifier);

        await TryWriteVersionHintAsync(identifier, 1).ConfigureAwait(false);
        return new Table(identifier, metadata, Absolute(path), Resolver);
    }

    private int ParseBaseVersion(Table baseTable)
    {
        // Compared as locations, so a table loaded by a catalog that spells the warehouse differently (file:/wh and
        // file:///wh, s3a:// and s3://) commits here too.
        var expectedDir = _warehouse.Combine(MetadataDir(baseTable.Identifier));
        var location = baseTable.MetadataLocation;
        if (location is null || !StorageLocation.TryParse(location, out var parsed) ||
            !parsed!.IsUnder(expectedDir) ||
            parsed.RelativeTo(expectedDir) is not { Length: > 0 } fileName || fileName.IndexOf('/') >= 0 ||
            ParseMetadataVersion(fileName) is not { } version)
            throw new ArgumentException(
                $"The base table's metadata location '{location}' is not a version of {baseTable.Identifier} in " +
                "this catalog; load the table from this catalog before committing to it.",
                nameof(baseTable));
        return version;
    }

    /// <summary>
    /// Adds the base version's file to the metadata log, as Iceberg's metadata builder does, keeping at most
    /// <c>write.metadata.previous-versions-max</c> entries (default 100).
    /// </summary>
    private static TableMetadata WithPreviousMetadataLogged(TableMetadata metadata, Table baseTable)
    {
        var location = baseTable.MetadataLocation!;
        var log = metadata.MetadataLog.ToList();
        if (log.Count == 0 || log[^1].MetadataFile != location)
            log.Add(new MetadataLogEntry(baseTable.Metadata.LastUpdatedMs, location));

        var max = 100;
        if (metadata.Properties.TryGetValue("write.metadata.previous-versions-max", out var text) &&
            int.TryParse(text, System.Globalization.NumberStyles.Integer,
                System.Globalization.CultureInfo.InvariantCulture, out var parsed) && parsed >= 1)
            max = parsed;
        if (log.Count > max)
            log.RemoveRange(0, log.Count - max);

        return metadata with { MetadataLog = log };
    }

    /// <summary>The versions of the table's metadata files, oldest first.</summary>
    private async ValueTask<List<(int Version, string Path)>> ListVersionsAsync(
        TableIdentifier identifier, CancellationToken ct)
    {
        var dir = MetadataDir(identifier) + "/";
        var versions = new List<(int, string)>();
        await foreach (var file in _fs.ListAsync(dir, ct).ConfigureAwait(false))
        {
            var name = file.Path.Substring(dir.Length);
            if (name.IndexOf('/') < 0 && ParseMetadataVersion(name) is { } version)
                versions.Add((version, file.Path));
        }

        versions.Sort((a, b) => a.Item1.CompareTo(b.Item1));
        return versions;
    }

    /// <summary>
    /// The table's newest version: the hint's, when it names an existing version file, else the newest
    /// version file listed; then forward past any versions committed after the hint was written. Null when
    /// the table has no version file.
    /// </summary>
    private async ValueTask<int?> FindCurrentVersionAsync(TableIdentifier identifier, CancellationToken ct)
    {
        var version = await TryReadVersionHintAsync(identifier, ct).ConfigureAwait(false);
        if (version is not null &&
            !await _fs.ExistsAsync(MetadataFilePath(identifier, version.Value), ct).ConfigureAwait(false))
            version = null;

        if (version is null)
        {
            var versions = await ListVersionsAsync(identifier, ct).ConfigureAwait(false);
            if (versions.Count == 0)
                return null;
            version = versions[^1].Version;
        }

        while (await _fs.ExistsAsync(MetadataFilePath(identifier, version.Value + 1), ct).ConfigureAwait(false))
            version++;

        return version;
    }

    /// <summary>
    /// The version the hint names, or null when it is missing or unreadable: the file may be mid-overwrite
    /// by another writer (on Windows, a sharing violation) or deleted by a concurrent drop, and since it is
    /// only a hint the caller falls back to listing.
    /// </summary>
    private async ValueTask<int?> TryReadVersionHintAsync(TableIdentifier identifier, CancellationToken ct)
    {
        string text;
        try
        {
            var hint = VersionHintPath(identifier);
            if (!await _fs.ExistsAsync(hint, ct).ConfigureAwait(false))
                return null;
            text = Encoding.UTF8.GetString(await _fs.ReadAllBytesAsync(hint, ct).ConfigureAwait(false)).Trim();
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            return null;
        }

        return int.TryParse(text, System.Globalization.NumberStyles.None,
                   System.Globalization.CultureInfo.InvariantCulture, out var hinted) && hinted >= 1
            ? hinted
            : null;
    }

    /// <summary>
    /// Points the hint at <paramref name="version"/>. Best effort: the commit has already happened, and a
    /// reader finds the version without the hint, so a failure here is not the commit's failure.
    /// </summary>
    /// <remarks>
    /// Runs only after the version is published, so it takes no cancellation token and swallows every
    /// failure, cancellation included: a caller cancelled at this point must see the commit it made, not an
    /// exception that invites retrying (and so duplicating) it.
    /// </remarks>
    private async ValueTask TryWriteVersionHintAsync(TableIdentifier identifier, int version)
    {
        try
        {
            await _fs.WriteAllBytesAsync(
                    VersionHintPath(identifier),
                    Encoding.UTF8.GetBytes(version.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                    CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Ignored, as above.
        }
    }
}
