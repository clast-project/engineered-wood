// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.IO.Compression;
using System.Text;
using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// What orphan-file removal does with a file whose path matches a file the table references, but whose scheme or
/// authority does not, as Iceberg Java's <c>DeleteOrphanFiles.PrefixMismatchMode</c>.
/// </summary>
public enum PrefixMismatchMode
{
    /// <summary>Refuse to go on, naming the conflicting schemes and authorities. The default: the file may well be
    /// the one the table references, under a name given another way.</summary>
    Error,

    /// <summary>Keep the file.</summary>
    Ignore,

    /// <summary>Delete the file, as an orphan. Only when the conflicting schemes and authorities are certainly
    /// different stores: a deleted file cannot be recovered.</summary>
    Delete,
}

/// <summary>
/// <para>Finds and deletes the files under a table's location that the table does not reference, as Iceberg Java's
/// <c>DeleteOrphanFiles</c> action (1.12): data and delete files a failed or abandoned write left behind, manifests
/// and manifest lists of commits that never landed, and files an expiration could not delete.</para>
/// <para>A file is an orphan when it was last modified before the cutoff (<see cref="OlderThan"/>; three days ago by
/// default) and the table's current metadata does not reach it. Reachable are its metadata file, every metadata file its
/// metadata log names (and theirs, recursively), <c>metadata/version-hint.text</c>, its statistics and partition
/// statistics files, and every snapshot's manifest list, manifests, and the data and delete files those list as live.
/// As in Java, a file or directory whose name starts with <c>_</c> or <c>.</c> is skipped, unless it is a partition
/// directory of a field whose name starts that way.</para>
/// <para>Stricter than Java, to protect commits in flight and other tables:</para>
/// <list type="bullet">
/// <item>A cutoff less than a day ago is refused unless <see cref="AllowCutoffUnderOneDay"/> is called: a write that
/// has not committed yet has files no metadata references.</item>
/// <item>The location to list (<see cref="Location"/>) must be the table's location or under it, or under a directory
/// the table's <c>write.metadata.path</c> names or once named. Under such a directory outside the table, every
/// metadata file must be this table's (by its <c>table-uuid</c>): another table's files would look orphaned there.</item>
/// <item>The table is loaded again once the listing is done, and whatever either load reaches is kept, so a commit
/// that lands while the files are listed keeps its files.</item>
/// <item>A file whose modification time the store does not report is kept.</item>
/// <item>A delete that fails is reported in <see cref="OrphanFilesResult.FailedDeletes"/>, not swallowed.</item>
/// </list>
/// <para>A table whose <c>gc.enabled</c> is set but not <c>true</c> is refused, as Java refuses it: its files may be another
/// table's.</para>
/// </summary>
public sealed class DeleteOrphanFiles
{
    /// <summary>How long ago the default cutoff is: three days, as in Iceberg Java.</summary>
    public static readonly TimeSpan DefaultRetention = TimeSpan.FromDays(3);

    /// <summary>The most recent cutoff allowed without <see cref="AllowCutoffUnderOneDay"/>: one day ago.</summary>
    public static readonly TimeSpan MinimumRetention = TimeSpan.FromDays(1);

    private const string VersionHintFile = "version-hint.text";

    private readonly StorageResolver? _resolver;
    private long? _olderThan;
    private string? _location;
    private PrefixMismatchMode _prefixMismatch = PrefixMismatchMode.Error;
    private readonly Dictionary<string, string> _equalSchemes = new(StringComparer.OrdinalIgnoreCase)
    {
        ["s3a"] = "s3",
        ["s3n"] = "s3",
    };
    private readonly Dictionary<string, string> _equalAuthorities = new(StringComparer.OrdinalIgnoreCase);
    private bool _allowRecentCutoff;

    /// <summary>For tests: runs once the files are listed, before the table is loaded again.</summary>
    internal Func<CancellationToken, Task>? AfterListing { get; set; }

    /// <summary>Creates an orphan-file removal.</summary>
    /// <param name="resolver">Resolves the table's file locations, to list, read and delete them. Optional: the loaded
    /// table's (or the <see cref="FileSystemTables"/>'s) resolver is used otherwise.</param>
    public DeleteOrphanFiles(StorageResolver? resolver = null)
    {
        _resolver = resolver;
    }

    /// <summary>
    /// Removes only files last modified before <paramref name="timestampMs"/> (milliseconds since the Unix epoch), in
    /// place of three days ago. A cutoff less than a day ago is refused unless <see cref="AllowCutoffUnderOneDay"/> is
    /// called.
    /// </summary>
    public DeleteOrphanFiles OlderThan(long timestampMs)
    {
        _olderThan = timestampMs;
        return this;
    }

    /// <summary>
    /// Allows a cutoff less than a day ago. A write that has not yet committed has files no metadata references, and a
    /// recent cutoff deletes them, failing that write or (once it commits) breaking the table. Only for a table no one
    /// writes to.
    /// </summary>
    public DeleteOrphanFiles AllowCutoffUnderOneDay(bool allow = true)
    {
        _allowRecentCutoff = allow;
        return this;
    }

    /// <summary>
    /// <para>Lists only the files under <paramref name="location"/>; the table's location by default.</para>
    /// <para>The location must be the table's location or lie under it, or lie under a directory the table's
    /// <c>write.metadata.path</c> names: in its current metadata, or in any earlier metadata file its log reaches, for
    /// the files left where the property pointed before it changed. Java lists a directory outside the table only when it
    /// is passed here too, but accepts any location.</para>
    /// <para>Under such a directory outside the table, the removal first reads every metadata file
    /// (<c>*.metadata.json</c>) in that directory, whatever its age, and refuses to go on if one belongs to another table
    /// or cannot be read. Manifests, manifest lists and statistics files do not say which table wrote them, so another
    /// table's would all look orphaned. A table whose metadata files are written elsewhere, or are gone, cannot be seen
    /// this way: give each table its own <c>write.metadata.path</c>.</para>
    /// </summary>
    public DeleteOrphanFiles Location(string location)
    {
        if (!StorageLocation.TryParse(location, out _))
            throw new ArgumentException($"'{location}' is not an absolute location.", nameof(location));
        _location = location;
        return this;
    }

    /// <summary>What to do with a file whose path matches a referenced file's but whose scheme or authority does not
    /// (after <see cref="EqualSchemes"/> and <see cref="EqualAuthorities"/>); <see cref="PrefixMismatchMode.Error"/>
    /// by default.</summary>
    public DeleteOrphanFiles PrefixMismatch(PrefixMismatchMode mode)
    {
        if (mode is < PrefixMismatchMode.Error or > PrefixMismatchMode.Delete)
            throw new ArgumentOutOfRangeException(nameof(mode), mode, "Invalid prefix mismatch mode.");
        _prefixMismatch = mode;
        return this;
    }

    /// <summary>
    /// Schemes that name the same store: each key (or each of its comma-separated schemes) is read as its value. Added
    /// to the defaults, <c>s3a</c> and <c>s3n</c> as <c>s3</c>, as Java's <c>equalSchemes</c> adds to them.
    /// </summary>
    public DeleteOrphanFiles EqualSchemes(IReadOnlyDictionary<string, string> schemes)
    {
        AddFlattened(_equalSchemes, schemes ?? throw new ArgumentNullException(nameof(schemes)));
        return this;
    }

    /// <summary>
    /// Authorities that name the same store: each key (or each of its comma-separated authorities) is read as its
    /// value, as Java's <c>equalAuthorities</c>.
    /// </summary>
    public DeleteOrphanFiles EqualAuthorities(IReadOnlyDictionary<string, string> authorities)
    {
        AddFlattened(_equalAuthorities, authorities ?? throw new ArgumentNullException(nameof(authorities)));
        return this;
    }

    /// <summary>Finds the table's orphan files and deletes nothing.</summary>
    /// <exception cref="InvalidOperationException">The table's <c>gc.enabled</c> is set but not <c>true</c>; a prefix mismatch under
    /// <see cref="PrefixMismatchMode.Error"/>; a file the table references is not an absolute location; or the location
    /// is under a <c>write.metadata.path</c> directory outside the table that holds another table's metadata file, or
    /// one that cannot be read.</exception>
    /// <exception cref="ArgumentException">The cutoff is less than a day ago, or the location is under neither the
    /// table's nor a directory its <c>write.metadata.path</c> names or has named.</exception>
    public Task<OrphanFilesPlan> PlanAsync(ICatalog catalog, TableIdentifier identifier, CancellationToken ct = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        return PlanCoreAsync(_resolver, token => catalog.LoadTableAsync(identifier, token), ct);
    }

    /// <summary>Finds the orphan files of the table at <paramref name="location"/> and deletes nothing.</summary>
    public Task<OrphanFilesPlan> PlanAsync(FileSystemTables tables, string location, CancellationToken ct = default)
    {
        if (tables is null) throw new ArgumentNullException(nameof(tables));
        return PlanCoreAsync(_resolver ?? tables.Resolver, token => tables.LoadTableAsync(location, token), ct);
    }

    /// <summary>Finds the table's orphan files (see <see cref="PlanAsync(ICatalog, TableIdentifier, CancellationToken)"/>)
    /// and deletes them. A file that cannot be deleted is reported, not thrown.</summary>
    public async Task<OrphanFilesResult> ExecuteAsync(
        ICatalog catalog, TableIdentifier identifier, CancellationToken ct = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        return await DeleteAsync(
            _resolver, token => catalog.LoadTableAsync(identifier, token), ct).ConfigureAwait(false);
    }

    /// <summary>Finds the orphan files of the table at <paramref name="location"/> and deletes them.</summary>
    public async Task<OrphanFilesResult> ExecuteAsync(
        FileSystemTables tables, string location, CancellationToken ct = default)
    {
        if (tables is null) throw new ArgumentNullException(nameof(tables));
        return await DeleteAsync(
            _resolver ?? tables.Resolver, token => tables.LoadTableAsync(location, token), ct).ConfigureAwait(false);
    }

    private async Task<OrphanFilesResult> DeleteAsync(
        StorageResolver? resolver, Func<CancellationToken, Task<Table>> load, CancellationToken ct)
    {
        var plan = await PlanCoreAsync(resolver, load, ct).ConfigureAwait(false);
        var fs = new LocationFileSystem(resolver ?? plan.Table.Resolver!);
        var failed = await ExpireSnapshots.DeleteAllAsync(fs, plan.OrphanFiles, ct).ConfigureAwait(false);
        var failedPaths = new HashSet<string>(failed.Select(f => f.Path), StringComparer.Ordinal);
        return new OrphanFilesResult(plan.Table, plan.OrphanFiles.Where(f => !failedPaths.Contains(f)).ToList(), failed);
    }

    internal async Task<OrphanFilesPlan> PlanCoreAsync(
        StorageResolver? resolver, Func<CancellationToken, Task<Table>> load, CancellationToken ct)
    {
        long now = OperationClock.Now.ToUnixTimeMilliseconds();
        long cutoff = _olderThan ?? now - (long)DefaultRetention.TotalMilliseconds;
        if (!_allowRecentCutoff && cutoff > now - (long)MinimumRetention.TotalMilliseconds)
            throw new ArgumentException(
                $"Cannot delete orphan files modified less than {MinimumRetention.TotalDays:0} day ago (cutoff " +
                $"{DateTimeOffset.FromUnixTimeMilliseconds(cutoff):O}): a write that has not committed yet has files no " +
                "metadata references. Call AllowCutoffUnderOneDay() only for a table no one writes to.");

        var before = await load(ct).ConfigureAwait(false);
        ExpireSnapshots.ThrowIfGcDisabled(before.Metadata, "Cannot delete orphan files");
        resolver ??= before.Resolver
            ?? throw new InvalidOperationException(
                "Deleting orphan files lists and reads the table's files: give DeleteOrphanFiles a StorageResolver.");
        var fs = new LocationFileSystem(resolver);

        var tableLocation = StorageLocation.Parse(before.Metadata.Location);
        var root = _location is null ? tableLocation : StorageLocation.Parse(_location);
        var reachable = new ReachableIndex(root.PathIgnoresCase, this);
        var seenManifests = new HashSet<string>(LocationComparer.Instance);
        var seenMetadataFiles = new HashSet<string>(LocationComparer.Instance);

        // The metadata files first: the directories write.metadata.path has named, in this one or any its log reaches,
        // are the places outside the table that may be listed (#1173).
        var metadataDirectories = new List<StorageLocation>();
        await AddMetadataFilesAsync(fs, before, reachable, seenMetadataFiles, metadataDirectories, ct)
            .ConfigureAwait(false);
        var hiddenPartitionDirs = HiddenPartitionDirectories(before.Metadata);

        List<TableFileInfo>? listed = null;
        if (!root.IsUnder(tableLocation))
        {
            var owners = metadataDirectories.Where(d => !d.IsUnder(tableLocation) && root.IsUnder(d)).ToList();
            if (owners.Count == 0)
                throw new ArgumentException(
                    $"Cannot delete orphan files under '{root}': it is not under the table's location, " +
                    $"'{tableLocation}', nor under a directory its {MetadataFileLocations.WriteMetadataPathProperty} " +
                    "names or has named, and the files there may be another table's.");
            listed = await ListAsync(fs, root, ct).ConfigureAwait(false);
            foreach (var directory in owners)
            {
                var files = directory.Equals(root) ? listed : await ListAsync(fs, directory, ct).ConfigureAwait(false);
                await ThrowIfSharedAsync(
                    fs, before.Metadata.TableUuid, directory, root, files, seenMetadataFiles, hiddenPartitionDirs, ct)
                    .ConfigureAwait(false);
            }
        }

        // The candidates: old enough and not hidden. Listed before the table is loaded again, so whatever commits
        // while this lists is in the second load.
        var candidates = new List<StorageLocation>();
        if (listed is not null)
        {
            foreach (var file in listed)
                Consider(file);
        }
        else
        {
            await foreach (var file in fs.ListAsync(root.ToString(), ct).ConfigureAwait(false))
                Consider(file);
        }

        void Consider(TableFileInfo file)
        {
            if (file.LastModified == default || file.LastModified.ToUnixTimeMilliseconds() >= cutoff)
                return;
            if (!StorageLocation.TryParse(file.Path, out var location) || location!.EndsWithSeparator)
                return;
            if (!IsHidden(location.RelativeTo(root), hiddenPartitionDirs))
                candidates.Add(location);
        }

        if (AfterListing is { } afterListing)
            await afterListing(ct).ConfigureAwait(false);
        var after = await load(ct).ConfigureAwait(false);
        ExpireSnapshots.ThrowIfGcDisabled(after.Metadata, "Cannot delete orphan files");
        hiddenPartitionDirs.UnionWith(HiddenPartitionDirectories(after.Metadata));
        candidates.RemoveAll(c => IsHidden(c.RelativeTo(root), hiddenPartitionDirs));

        await AddMetadataFilesAsync(fs, after, reachable, seenMetadataFiles, directories: null, ct).ConfigureAwait(false);
        foreach (var table in new[] { before, after })
            await AddSnapshotFilesAsync(fs, table, reachable, seenManifests, ct).ConfigureAwait(false);

        var orphans = new List<string>();
        var conflicts = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var candidate in candidates)
        {
            switch (reachable.Match(candidate, out string? conflict))
            {
                case Reach.Referenced:
                    break;
                case Reach.Unreferenced:
                    orphans.Add(candidate.ToString());
                    break;
                case Reach.PrefixMismatch:
                    if (_prefixMismatch == PrefixMismatchMode.Delete)
                        orphans.Add(candidate.ToString());
                    else if (_prefixMismatch == PrefixMismatchMode.Error)
                        conflicts.Add(conflict!);
                    break;
            }
        }

        if (conflicts.Count > 0)
            throw new InvalidOperationException(
                "Unable to determine whether certain files are orphan. Metadata references files that match listed " +
                "files except for authority or scheme. Inspect the conflicting authorities and schemes, and say which " +
                "of them are equal with EqualSchemes() and EqualAuthorities(). Set PrefixMismatch to Ignore to keep the " +
                "remaining files with conflicting authorities or schemes, or to Delete only if you are ABSOLUTELY sure " +
                "they are different stores: a deleted file cannot be recovered. Conflicting authorities and schemes: " +
                string.Join(", ", conflicts) + ".");

        return new OrphanFilesPlan(after, orphans);
    }

    private static async Task<List<TableFileInfo>> ListAsync(
        ITableFileSystem fs, StorageLocation directory, CancellationToken ct)
    {
        var files = new List<TableFileInfo>();
        await foreach (var file in fs.ListAsync(directory.ToString(), ct).ConfigureAwait(false))
            files.Add(file);
        return files;
    }

    /// <summary>
    /// Refuses a <c>write.metadata.path</c> directory outside the table that another table's metadata files are in too.
    /// Only a metadata file says which table it belongs to (its <c>table-uuid</c>); manifests, manifest lists and
    /// statistics files do not, so another table's would all look orphaned here. Every metadata file under
    /// <paramref name="directory"/> is read, whatever its age, except this table's own (which its log reaches) and ones
    /// hidden as the listing of <paramref name="root"/> sees them (which this run never deletes).
    /// </summary>
    private static async Task ThrowIfSharedAsync(
        ITableFileSystem fs, string tableUuid, StorageLocation directory, StorageLocation root,
        IEnumerable<TableFileInfo> files,
        HashSet<string> ownMetadataFiles, HashSet<string> hiddenPartitionDirs, CancellationToken ct)
    {
        foreach (var file in files)
        {
            if (!StorageLocation.TryParse(file.Path, out var location) || location!.EndsWithSeparator)
                continue;
            string relative = location.RelativeTo(directory);
            // Hidden as the listing sees it: a file under the location is judged from there, as a candidate is,
            // so a hidden directory given as the location is still checked.
            string listed = location.IsUnder(root) ? location.RelativeTo(root) : relative;
            if (!IsMetadataFileName(relative.Substring(relative.LastIndexOf('/') + 1))
                || ownMetadataFiles.Contains(file.Path) || IsHidden(listed, hiddenPartitionDirs))
                continue;
            string? uuid;
            try
            {
                uuid = ReadTableUuid(await fs.ReadAllBytesAsync(file.Path, ct).ConfigureAwait(false));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new InvalidOperationException(
                    $"Cannot delete orphan files under '{directory}': metadata file '{file.Path}' cannot be read, so " +
                    "whether another table shares the directory is unknown.", ex);
            }
            if (!SameUuid(uuid, tableUuid))
                throw new InvalidOperationException(
                    $"Cannot delete orphan files under '{directory}': metadata file '{file.Path}' belongs to table " +
                    $"{uuid ?? "(no table-uuid)"}, not {tableUuid}, so the directory is shared and the other table's " +
                    $"files would look orphaned. Give each table its own {MetadataFileLocations.WriteMetadataPathProperty}.");
        }
    }

    /// <summary>A table metadata file's name: <c>*.metadata.json</c> (with <c>*.gz.metadata.json</c>, Java's gzip
    /// spelling) or <c>*.metadata.json.gz</c>, an older one.</summary>
    internal static bool IsMetadataFileName(string name) =>
        name.EndsWith(".metadata.json", StringComparison.OrdinalIgnoreCase)
        || name.EndsWith(".metadata.json.gz", StringComparison.OrdinalIgnoreCase);

    /// <summary>The <c>table-uuid</c> of a metadata file, gzip-compressed or not; null when it has none.</summary>
    internal static string? ReadTableUuid(byte[] bytes)
    {
        using var document = JsonDocument.Parse(Decompress(bytes));
        if (document.RootElement.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException("A table metadata file is a JSON object.");
        return document.RootElement.TryGetProperty("table-uuid", out var uuid) && uuid.ValueKind == JsonValueKind.String
            ? uuid.GetString()
            : null;
    }

    /// <summary>A metadata file's JSON bytes: gunzipped when the file is gzip-compressed. Java picks the codec from
    /// the name (<c>*.gz.metadata.json</c>, <c>*.metadata.json.gz</c>); the gzip magic says the same and spares
    /// trusting the name.</summary>
    internal static byte[] Decompress(byte[] bytes)
    {
        if (bytes.Length < 2 || bytes[0] != 0x1f || bytes[1] != 0x8b)
            return bytes;
        using var gzip = new GZipStream(new MemoryStream(bytes), CompressionMode.Decompress);
        using var plain = new MemoryStream();
        gzip.CopyTo(plain);
        return plain.ToArray();
    }

    private static bool SameUuid(string? a, string b) =>
        a is not null && (Guid.TryParse(a, out var x) && Guid.TryParse(b, out var y)
            ? x == y
            : string.Equals(a, b, StringComparison.OrdinalIgnoreCase));

    /// <summary>Adds the metadata files <paramref name="table"/>'s current metadata reaches. When
    /// <paramref name="directories"/> is given, adds to it every directory <c>write.metadata.path</c> names in them.</summary>
    private static async Task AddMetadataFilesAsync(
        ITableFileSystem fs, Table table, ReachableIndex reachable, HashSet<string> seenMetadataFiles,
        List<StorageLocation>? directories, CancellationToken ct)
    {
        var metadata = table.Metadata;
        var tableLocation = StorageLocation.Parse(metadata.Location);
        reachable.Add(tableLocation.Combine("metadata/" + VersionHintFile).ToString());
        AddDirectory(metadata);

        // Metadata files: this one, and every one its log names, following each earlier file's own log (Java's
        // ReachableFileUtil.metadataFileLocations, recursive).
        // A load that does not say where its metadata file is (a REST response may leave metadata-location out) fails
        // the removal: the current file would look orphaned, as the log names only the ones before it.
        var pending = new Queue<string>();
        string current = table.MetadataLocation
            ?? throw new InvalidOperationException(
                "Cannot delete orphan files: the catalog did not say where the table's current metadata file is, so it " +
                "could be taken for an orphan.");
        reachable.Add(current);
        seenMetadataFiles.Add(current);
        foreach (var entry in metadata.MetadataLog)
            pending.Enqueue(entry.MetadataFile);
        while (pending.Count > 0)
        {
            string file = pending.Dequeue();
            if (!seenMetadataFiles.Add(file))
                continue;
            reachable.Add(file);
            if (!await fs.ExistsAsync(file, ct).ConfigureAwait(false))
                continue;
            // A metadata file that exists but does not parse fails the removal: once write.metadata.previous-versions-max
            // has trimmed the logs, the files only its own log names are named nowhere else, and would look orphaned.
            // (Java logs the failure and goes on.)
            TableMetadata earlier;
            try
            {
                var bytes = await fs.ReadAllBytesAsync(file, ct).ConfigureAwait(false);
                earlier = IcebergJsonSerializer.Deserialize<TableMetadata>(Encoding.UTF8.GetString(Decompress(bytes)));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new InvalidOperationException(
                    $"Cannot delete orphan files: metadata file '{file}', which the table's metadata log names, cannot be " +
                    "read, so the earlier metadata files it names are unknown.", ex);
            }
            AddDirectory(earlier);
            foreach (var entry in earlier.MetadataLog)
                pending.Enqueue(entry.MetadataFile);
        }

        void AddDirectory(TableMetadata named)
        {
            if (directories is not null && MetadataFileLocations.TryConfiguredDirectory(named) is { } directory
                && !directories.Contains(directory))
                directories.Add(directory);
        }
    }

    /// <summary>Adds the statistics files and every snapshot's manifest list, manifests and live content files that
    /// <paramref name="table"/>'s current metadata reaches.</summary>
    private static async Task AddSnapshotFilesAsync(
        ITableFileSystem fs, Table table, ReachableIndex reachable, HashSet<string> seenManifests, CancellationToken ct)
    {
        var metadata = table.Metadata;
        foreach (var s in metadata.Statistics ?? [])
            reachable.Add(s.StatisticsPath);
        foreach (var s in metadata.PartitionStatistics ?? [])
            reachable.Add(s.StatisticsPath);

        // Every snapshot's manifest list, manifests, and the content files they list as live (Java's ALL_MANIFESTS
        // and its live entries). A file that cannot be read fails the removal: without it, what is reachable is
        // unknown.
        foreach (var snapshot in metadata.Snapshots)
        {
            reachable.Add(snapshot.ManifestList);
            var manifests = await ManifestIO.ReadSnapshotManifestListAsync(fs, metadata, snapshot, ct).ConfigureAwait(false);
            ManifestIO.ThrowIfEncryptedManifest(manifests, snapshot, "its orphan files cannot be found");
            foreach (var manifest in manifests)
            {
                if (!seenManifests.Add(manifest.ManifestPath))
                    continue;
                reachable.Add(manifest.ManifestPath);
                foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snapshot, manifest, ct)
                    .ConfigureAwait(false))
                {
                    if (entry.Status != ManifestEntryStatus.Deleted)
                        reachable.Add(entry.DataFile.FilePath);
                }
            }
        }
    }

    /// <summary>The partition directory prefixes (<c>name=</c>) of the fields whose names start with <c>_</c> or
    /// <c>.</c>, in any of the table's specs: those directories are not hidden (Java's
    /// <c>PartitionAwareHiddenPathFilter</c>).</summary>
    internal static HashSet<string> HiddenPartitionDirectories(TableMetadata metadata) =>
        new(metadata.PartitionSpecs.SelectMany(s => s.Fields).Select(f => f.Name)
            .Where(n => n.StartsWith("_", StringComparison.Ordinal) || n.StartsWith(".", StringComparison.Ordinal))
            .Select(n => n + "="), StringComparer.Ordinal);

    /// <summary>Whether a path under the listed location has a file or directory whose name starts with <c>_</c> or
    /// <c>.</c> and is not a partition directory of a field named so.</summary>
    internal static bool IsHidden(string relativePath, HashSet<string> partitionDirs)
    {
        foreach (string name in relativePath.Split('/'))
        {
            if (name.Length == 0 || (name[0] != '_' && name[0] != '.'))
                continue;
            if (!partitionDirs.Any(p => name.StartsWith(p, StringComparison.Ordinal)))
                return true;
        }
        return false;
    }

    private static void AddFlattened(Dictionary<string, string> target, IReadOnlyDictionary<string, string> source)
    {
        foreach (var pair in source)
        {
            foreach (string key in pair.Key.Split(','))
            {
                string trimmed = key.Trim();
                if (trimmed.Length > 0)
                    target[trimmed] = pair.Value.Trim();
            }
        }
    }

    private string CanonicalScheme(StorageLocation location) =>
        _equalSchemes.TryGetValue(location.Scheme, out string? scheme) ? scheme
        : _equalSchemes.TryGetValue(location.NormalizedScheme, out scheme) ? scheme
        : location.NormalizedScheme;

    private string CanonicalAuthority(StorageLocation location) =>
        _equalAuthorities.TryGetValue(location.NormalizedAuthority, out string? authority) ? authority
        : location.NormalizedAuthority;

    private enum Reach { Referenced, Unreferenced, PrefixMismatch }

    /// <summary>Whether <paramref name="text"/> starts with a URI scheme; a drive letter (<c>C:\</c>) is not one.</summary>
    internal static bool HasUriScheme(string text)
    {
        int colon = text.IndexOf(':');
        if (colon < 2 || !IsAsciiLetter(text[0]))
            return false;
        for (int i = 1; i < colon; i++)
        {
            char c = text[i];
            if (!IsAsciiLetter(c) && !(c >= '0' && c <= '9') && c != '+' && c != '-' && c != '.')
                return false;
        }
        return true;

        static bool IsAsciiLetter(char c) => (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    /// <summary>The files the table references, by path, with the schemes and authorities each path is referenced
    /// under (Java's comparison of listed and referenced files).</summary>
    private sealed class ReachableIndex(bool ignoreCase, DeleteOrphanFiles owner)
    {
        // A null scheme or authority is one the reference left out, which matches any listed one, as Java's
        // uriComponentMatch: /warehouse/t/data/f.parquet, or hdfs:/warehouse/... on the default name node.
        private readonly Dictionary<string, HashSet<(string? Scheme, string? Authority)>> _byPath =
            new(ignoreCase ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);

        public void Add(string file)
        {
            // A reference that is not an absolute location cannot be matched to a listed file, so every file could
            // be the one it means: refuse rather than delete it.
            if (!StorageLocation.TryParse(file, out var location))
                throw new InvalidOperationException(
                    $"Cannot delete orphan files: the table references '{file}', which is not an absolute location.");
            string path = location!.NormalizedPath;
            if (!_byPath.TryGetValue(path, out var prefixes))
                _byPath[path] = prefixes = [];
            prefixes.Add((
                HasUriScheme(file) ? owner.CanonicalScheme(location) : null,
                location.NormalizedAuthority.Length > 0 ? owner.CanonicalAuthority(location) : null));
        }

        public Reach Match(StorageLocation listed, out string? conflict)
        {
            conflict = null;
            if (!_byPath.TryGetValue(listed.NormalizedPath, out var prefixes))
                return Reach.Unreferenced;
            string scheme = owner.CanonicalScheme(listed);
            string authority = owner.CanonicalAuthority(listed);
            var authorityComparer = listed.IsFile ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;
            if (prefixes.Any(p => (p.Scheme is null || p.Scheme == scheme)
                    && (p.Authority is null || authorityComparer.Equals(p.Authority, authority))))
                return Reach.Referenced;
            var other = prefixes.First();
            conflict = other.Scheme is not null && other.Scheme != scheme
                ? $"(scheme {other.Scheme}, {scheme})"
                : $"(authority {other.Authority}, {authority})";
            return Reach.PrefixMismatch;
        }
    }
}

/// <summary>The orphan files <see cref="DeleteOrphanFiles"/> found, none of them deleted.</summary>
/// <param name="Table">The table as last loaded.</param>
/// <param name="OrphanFiles">The files under the listed location, older than the cutoff, that the table does not
/// reference.</param>
public sealed record OrphanFilesPlan(Table Table, IReadOnlyList<string> OrphanFiles);

/// <summary>What <see cref="DeleteOrphanFiles"/> deleted.</summary>
/// <param name="Table">The table as last loaded.</param>
/// <param name="DeletedFiles">The orphan files deleted.</param>
/// <param name="FailedDeletes">The orphan files that could not be deleted.</param>
public sealed record OrphanFilesResult(
    Table Table, IReadOnlyList<string> DeletedFiles, IReadOnlyList<FailedDelete> FailedDeletes);
