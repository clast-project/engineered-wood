// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>One table in the Hadoop layout, the layout of Iceberg Java's <c>HadoopCatalog</c> and <c>HadoopTables</c>:</para>
/// <code>
///   &lt;table&gt;/metadata/v&lt;N&gt;.metadata.json   one file per version, N = 1, 2, ...
///   &lt;table&gt;/metadata/version-hint.text      the latest N, as a hint only
/// </code>
/// <para>A table exists while it has a version file. Committing version N+1 is an atomic create-if-absent of
/// <c>v&lt;N+1&gt;.metadata.json</c>, so of two writers based on version N exactly one wins and the other gets
/// <see cref="CommitFailedException"/>. The hint is written after the commit and may be stale or missing (a writer can
/// fail between the two writes, and two writers' hint updates can land out of order); readers start from it and walk
/// forward to the newest version file.</para>
/// <para><see cref="FileSystemCatalog"/> keeps each of its tables in one, and <see cref="FileSystemTables"/> a table at
/// any location, so both commit through the same code.</para>
/// </summary>
internal sealed class HadoopTableStore
{
    private const string MetadataFilePrefix = "v";
    private const string MetadataFileSuffix = ".metadata.json";
    private const string VersionHintFileName = "version-hint.text";

    private readonly ITableFileSystem _fs;
    private readonly string _metadataDir;
    private readonly bool _allowsWriteMetadataPath;

    /// <param name="fs">The file system the table's directory is in.</param>
    /// <param name="tableDir">The table's directory in <paramref name="fs"/>, or empty when <paramref name="fs"/> is
    /// rooted at it.</param>
    /// <param name="location">The table's absolute location: where <paramref name="tableDir"/> is.</param>
    /// <param name="identifier">The table, as errors name it.</param>
    /// <param name="resolver">Reaches the files the table names, for the <see cref="Table"/>s returned.</param>
    /// <param name="allowsWriteMetadataPath">Whether metadata may set <c>write.metadata.path</c>, which Java's Hadoop
    /// catalog refuses (see <see cref="MetadataFileLocations.ThrowIfRelocated"/>). Only the Delta UniForm converter
    /// allows it: it writes the Hadoop layout for a table whose Iceberg properties Delta sets.</param>
    public HadoopTableStore(
        ITableFileSystem fs, string tableDir, StorageLocation location, TableIdentifier identifier, StorageResolver resolver,
        bool allowsWriteMetadataPath = false)
    {
        _allowsWriteMetadataPath = allowsWriteMetadataPath;
        _fs = fs;
        _metadataDir = tableDir.Length == 0 ? "metadata" : $"{tableDir}/metadata";
        Location = location;
        Identifier = identifier;
        Resolver = resolver;
    }

    /// <summary>The table's absolute location.</summary>
    public StorageLocation Location { get; }

    /// <summary>The table, as errors name it.</summary>
    public TableIdentifier Identifier { get; }

    public StorageResolver Resolver { get; }

    private string VersionHintPath => $"{_metadataDir}/{VersionHintFileName}";

    private string MetadataFilePath(int version) =>
        $"{_metadataDir}/{MetadataFilePrefix}{version}{MetadataFileSuffix}";

    /// <summary>The absolute location of a version's file.</summary>
    private string AbsoluteMetadataFile(int version) =>
        Location.Combine($"metadata/{MetadataFilePrefix}{version}{MetadataFileSuffix}").ToString();

    /// <summary>The version of a <c>v&lt;N&gt;.metadata.json</c> file name, or null for any other name.</summary>
    internal static int? ParseMetadataVersion(string fileName)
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

    /// <summary>Whether the table has a version file.</summary>
    public async ValueTask<bool> ExistsAsync(CancellationToken ct) =>
        (await ListVersionsAsync(ct).ConfigureAwait(false)).Count > 0;

    /// <summary>
    /// Creates the table as <paramref name="metadata"/>, its version 1.
    /// </summary>
    /// <exception cref="TableAlreadyExistsException">The table already has a version.</exception>
    /// <exception cref="ArgumentException"><paramref name="metadata"/> sets <c>write.metadata.path</c>.</exception>
    public async ValueTask<Table> CreateAsync(TableMetadata metadata, CancellationToken ct)
    {
        if (await ExistsAsync(ct).ConfigureAwait(false))
            throw new TableAlreadyExistsException(Identifier);
        if (!_allowsWriteMetadataPath)
            MetadataFileLocations.ThrowIfRelocated(metadata, Identifier.ToString(), nameof(metadata));

        // Two concurrent creators both reach here; v1 is created by exactly one of them.
        var json = IcebergJsonSerializer.Serialize(metadata);
        var data = Encoding.UTF8.GetBytes(json);
        // "Already exists" can be this create's own write, retried by the file system's client after its reply was lost
        // (#1181): v1 holding these bytes is this table.
        if (!await _fs.TryWriteAllBytesAsync(MetadataFilePath(1), data, ct).ConfigureAwait(false)
            && !await HoldsAsync(1, data, ct).ConfigureAwait(false))
            throw new TableAlreadyExistsException(Identifier);

        await TryWriteVersionHintAsync(1).ConfigureAwait(false);
        return new Table(Identifier, metadata, AbsoluteMetadataFile(1), Resolver);
    }

    /// <summary>Loads the table's newest version.</summary>
    /// <exception cref="NoSuchTableException">The table has no version.</exception>
    /// <exception cref="FormatException">The metadata is not one this layout can hold: see the messages.</exception>
    public async ValueTask<Table> LoadAsync(CancellationToken ct)
    {
        var version = await FindCurrentVersionAsync(ct).ConfigureAwait(false)
            ?? throw new NoSuchTableException(Identifier);
        var data = await _fs.ReadAllBytesAsync(MetadataFilePath(version), ct).ConfigureAwait(false);
        var metadata = IcebergJsonSerializer.Deserialize<TableMetadata>(Encoding.UTF8.GetString(data));

        // A table EngineeredWood wrote before it wrote absolute locations (#963) has a relative one ("db/t"), which
        // no engine can resolve; refuse it here, by name, rather than return a table every operation then refuses.
        if (!StorageLocation.TryParse(metadata.Location, out var location))
            throw new FormatException(
                $"{Identifier}'s metadata gives its location as '{metadata.Location}', which is not an absolute " +
                "location. Tables written by EngineeredWood before it wrote absolute locations (#963) have a relative " +
                "one, which no engine can resolve; they cannot be loaded.");

        // What create and commit hold a table to, a load holds it to as well, so nothing loaded here can be purged
        // into a state a commit would refuse: the table lives where its metadata is (a purge deletes what it
        // references there), and the files it names are absolute.
        if (location != Location)
            throw new FormatException(
                $"{Identifier}'s metadata gives its location as '{metadata.Location}', but it is stored at " +
                $"'{Location}'; a table in the Hadoop layout lives where its metadata is, and one that lives elsewhere " +
                "cannot be loaded.");
        if (FirstUnreadableFile(metadata) is { } unreadable)
            throw new FormatException(
                $"{Identifier}'s metadata names the file {unreadable}, which is not an absolute location of a file: " +
                "either it is missing, or relative (tables written by EngineeredWood before it wrote absolute " +
                "locations, #963, cannot be loaded), or it ends with a separator and names a prefix (#984).");
        // Checked here as well as at commit (#985): otherwise the table loads, and every commit made from it carries
        // the entry forward and is refused, as if the caller's metadata were at fault.
        if (FirstUnloggableEntry(metadata, location!) is { } unlogged)
            throw new FormatException(
                $"{Identifier}'s metadata log names {unlogged}, which is not a file in its metadata directory, " +
                $"'{location!.Combine("metadata")}'.");
        return new Table(Identifier, metadata, AbsoluteMetadataFile(version), Resolver);
    }

    /// <summary>
    /// Commits <paramref name="newMetadata"/> as the version after <paramref name="baseTable"/>'s.
    /// </summary>
    /// <exception cref="CommitFailedException">Another writer committed first, or the table was dropped and
    /// re-created after <paramref name="baseTable"/> was loaded.</exception>
    /// <exception cref="CommitStateUnknownException">Writing the version failed without saying whether it landed, and
    /// reading it back did not settle it (see <see cref="CreateVersionAsync"/>).</exception>
    /// <exception cref="ArgumentException"><paramref name="baseTable"/> was not loaded from this table, or
    /// <paramref name="newMetadata"/> is another table's, moves the table, sets <c>write.metadata.path</c> (as Java's
    /// <c>HadoopTableOperations</c> refuses it), or names a file by a location that is not absolute.</exception>
    public async ValueTask<Table> CommitAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct)
    {
        var baseVersion = ParseBaseVersion(baseTable);

        if (newMetadata.TableUuid != baseTable.Metadata.TableUuid)
            throw new ArgumentException(
                $"The new metadata belongs to table {newMetadata.TableUuid}, not {baseTable.Metadata.TableUuid}.",
                nameof(newMetadata));

        var current = await FindCurrentVersionAsync(ct).ConfigureAwait(false)
            ?? throw new NoSuchTableException(Identifier);
        if (current != baseVersion)
            throw new CommitFailedException(Identifier,
                $"the commit is based on version {baseVersion}, but the table is at version {current}.");

        // Same version number, but is it the same table? A drop and re-create starts again at v1.
        if (await ReadTableUuidAsync(current, ct).ConfigureAwait(false) != baseTable.Metadata.TableUuid)
            throw new CommitFailedException(Identifier,
                "the table was dropped and re-created after the commit's base was loaded.");

        // The table lives where its metadata is, and every location in its metadata is absolute; a commit can change
        // neither.
        if (!StorageLocation.TryParse(newMetadata.Location, out var newLocation) || newLocation != Location)
            throw new ArgumentException(
                $"The new metadata's location '{newMetadata.Location}' is not {Identifier}'s location, '{Location}'; " +
                "a table in the Hadoop layout lives where its metadata is, so a commit cannot move it.",
                nameof(newMetadata));
        if (!_allowsWriteMetadataPath)
            MetadataFileLocations.ThrowIfRelocated(newMetadata, Identifier.ToString(), nameof(newMetadata));
        ThrowIfLocationsNotAbsolute(newMetadata);

        if (FirstUnloggableEntry(newMetadata, Location) is { } unlogged)
            throw new ArgumentException(
                $"The new metadata's log names {unlogged}, which is not a file in {Identifier}'s metadata " +
                $"directory, '{Location.Combine("metadata")}'.", nameof(newMetadata));

        // Written as a URI even when given as a bare path, as a create writes it.
        var committed = WithPreviousMetadataLogged(newMetadata with { Location = newLocation!.ToString() }, baseTable);
        var json = IcebergJsonSerializer.Serialize(committed);

        // The commit point: whoever creates v<N+1> first has committed version N+1.
        await CreateVersionAsync(baseVersion + 1, Encoding.UTF8.GetBytes(json), ct).ConfigureAwait(false);

        await TryWriteVersionHintAsync(baseVersion + 1).ConfigureAwait(false);
        return new Table(Identifier, committed, AbsoluteMetadataFile(baseVersion + 1), Resolver);
    }

    /// <summary>
    /// <para>Creates <paramref name="version"/>'s file holding <paramref name="data"/>, if no file has it yet: the commit
    /// point. Returns when this commit's bytes are the version's.</para>
    /// <para><b>A reply that does not say what happened is settled by reading the version back (#1181).</b> The
    /// create-if-absent write can land and still report a failure. It can throw, as a dropped connection or a client
    /// timeout does once the request was sent. It can also report "already exists", as S3's and Azure's SDKs do when
    /// they retry a PUT whose first reply was lost and the retry finds the object there (measured for Delta, #1178).
    /// So after either, the version is read back and compared byte for byte with what was sent. The same bytes mean
    /// this commit landed: they hold its new metadata, down to the time it was made. Other bytes mean another writer
    /// holds the version, and since the write creates only if absent, this one can never land there. Nothing is
    /// written again: the file system's own client has already retried by then.</para>
    /// </summary>
    /// <exception cref="CommitFailedException">Another writer created the version: this commit was not written.</exception>
    /// <exception cref="CommitStateUnknownException">The write failed without saying whether it landed, and the
    /// version was then absent (a request already sent can still land) or could not be read; or it reported "already
    /// exists" and the version could not be read.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="ct"/> was cancelled. Thrown out of the write
    /// itself, the commit's outcome is unknown.</exception>
    private async ValueTask CreateVersionAsync(int version, byte[] data, CancellationToken ct)
    {
        string path = MetadataFilePath(version);
        bool written;
        try
        {
            written = await _fs.TryWriteAllBytesAsync(path, data, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // The caller asked to stop, so nothing more is sent, and there is no read-back to settle it with.
            throw;
        }
        catch (Exception writeFailure)
        {
            await SettleAsync(writeFailure, "the write failed").ConfigureAwait(false);
            return;
        }

        if (!written)
            await SettleAsync(null, "the write reported the version already exists").ConfigureAwait(false);

        // Returns when the version holds this commit's bytes; throws otherwise.
        async ValueTask SettleAsync(Exception? writeFailure, string what)
        {
            byte[] landed;
            try
            {
                landed = await _fs.ReadAllBytesAsync(path, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception readFailure)
            {
                // After "already exists", a version that is now gone was another writer's, removed since by a drop:
                // the object was there when this write was refused. After a throw, a missing version settles nothing:
                // the request may still land.
                if (writeFailure is null && await IsAbsentAsync().ConfigureAwait(false))
                    throw new CommitFailedException(Identifier, $"another writer committed version {version} first.");

                throw new CommitStateUnknownException(
                    Identifier, $"{what}, and reading version {version} back failed ({readFailure.Message})",
                    writeFailure ?? readFailure);
            }

            if (landed.AsSpan().SequenceEqual(data))
                return; // this commit's own bytes: it landed

            throw new CommitFailedException(Identifier, $"another writer committed version {version} first.");
        }

        async ValueTask<bool> IsAbsentAsync()
        {
            try
            {
                return !await _fs.ExistsAsync(path, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception)
            {
                return false; // unsettled
            }
        }
    }

    /// <summary>Whether <paramref name="version"/>'s file holds exactly <paramref name="data"/>; false when it cannot be
    /// read.</summary>
    private async ValueTask<bool> HoldsAsync(int version, byte[] data, CancellationToken ct)
    {
        try
        {
            return (await _fs.ReadAllBytesAsync(MetadataFilePath(version), ct).ConfigureAwait(false)).AsSpan().SequenceEqual(data);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>
    /// Ends the table's existence by deleting its hint and version files. The hint goes first, then the
    /// versions oldest first, so a removal that fails part way leaves the newest versions (which a reader
    /// would find) rather than resurrecting an older one.
    /// </summary>
    public async ValueTask RemoveVersionsAsync(CancellationToken ct)
    {
        await _fs.DeleteAsync(VersionHintPath, ct).ConfigureAwait(false);
        foreach (var (_, path) in await ListVersionsAsync(ct).ConfigureAwait(false))
            await _fs.DeleteAsync(path, ct).ConfigureAwait(false);
    }

    /// <summary>The versions of the table's metadata files, oldest first.</summary>
    public async ValueTask<List<(int Version, string Path)>> ListVersionsAsync(CancellationToken ct)
    {
        var dir = _metadataDir + "/";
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
    /// Refuses metadata that names a file by a location that is not absolute, or that ends with a separator and so
    /// names a prefix (#984): a snapshot's manifest list, or a statistics or partition-statistics file. Files
    /// outside the table are allowed (after a copy or a migration); expiry leaves them in place
    /// (<see cref="ExpireResult.FilesOutsideTable"/>).
    /// </summary>
    internal static void ThrowIfLocationsNotAbsolute(TableMetadata metadata)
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
    /// <see cref="Rejected"/> shows it; or null when there is none. The store writes the log itself, of its own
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

    /// <summary>
    /// The table UUID recorded in the table's <paramref name="version"/>, or null when that version is gone (a
    /// concurrent drop), which callers treat as a different table.
    /// </summary>
    private async ValueTask<string?> ReadTableUuidAsync(int version, CancellationToken ct)
    {
        var path = MetadataFilePath(version);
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

    private int ParseBaseVersion(Table baseTable)
    {
        // Compared as locations, so a table loaded through a spelling of the location that differs (file:/wh and
        // file:///wh, s3a:// and s3://) commits here too.
        var expectedDir = Location.Combine("metadata");
        var location = baseTable.MetadataLocation;
        if (location is null || !StorageLocation.TryParse(location, out var parsed) ||
            !parsed!.IsUnder(expectedDir) ||
            parsed.RelativeTo(expectedDir) is not { Length: > 0 } fileName || fileName.IndexOf('/') >= 0 ||
            ParseMetadataVersion(fileName) is not { } version)
            throw new ArgumentException(
                $"The base table's metadata location '{location}' is not a version of {baseTable.Identifier} here; " +
                "load the table from where it is committed to before committing to it.",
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

    /// <summary>
    /// The table's newest version: the hint's, when it names an existing version file, else the newest
    /// version file listed; then forward past any versions committed after the hint was written. Null when
    /// the table has no version file.
    /// </summary>
    private async ValueTask<int?> FindCurrentVersionAsync(CancellationToken ct)
    {
        var version = await TryReadVersionHintAsync(ct).ConfigureAwait(false);
        if (version is not null &&
            !await _fs.ExistsAsync(MetadataFilePath(version.Value), ct).ConfigureAwait(false))
            version = null;

        if (version is null)
        {
            var versions = await ListVersionsAsync(ct).ConfigureAwait(false);
            if (versions.Count == 0)
                return null;
            version = versions[^1].Version;
        }

        while (await _fs.ExistsAsync(MetadataFilePath(version.Value + 1), ct).ConfigureAwait(false))
            version++;

        return version;
    }

    /// <summary>
    /// The version the hint names, or null when it is missing or unreadable: the file may be mid-overwrite
    /// by another writer (on Windows, a sharing violation) or deleted by a concurrent drop, and since it is
    /// only a hint the caller falls back to listing.
    /// </summary>
    private async ValueTask<int?> TryReadVersionHintAsync(CancellationToken ct)
    {
        string text;
        try
        {
            if (!await _fs.ExistsAsync(VersionHintPath, ct).ConfigureAwait(false))
                return null;
            text = Encoding.UTF8.GetString(await _fs.ReadAllBytesAsync(VersionHintPath, ct).ConfigureAwait(false)).Trim();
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
    private async ValueTask TryWriteVersionHintAsync(int version)
    {
        try
        {
            await _fs.WriteAllBytesAsync(
                    VersionHintPath,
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
