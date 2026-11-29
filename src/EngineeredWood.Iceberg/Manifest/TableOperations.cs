// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Manifest;

/// <summary>
/// Provides high-level operations for mutating an Iceberg table, including appending, overwriting,
/// and listing data and delete files. Each mutation produces a new <see cref="TableMetadata"/> snapshot.
/// </summary>
public sealed class TableOperations
{
    private readonly ITableFileSystem _fs;

    /// <summary>
    /// Initializes a new instance that reads and writes manifests at the absolute locations table metadata names,
    /// through <paramref name="resolver"/>. New manifests and manifest lists are written under the table's own
    /// location (<c>&lt;location&gt;/metadata/</c>), so that location must resolve.
    /// </summary>
    public TableOperations(StorageResolver resolver)
    {
        _fs = new LocationFileSystem(resolver);
    }

    /// <summary>
    /// Append data files to the table, creating a new snapshot.
    /// </summary>
    public async ValueTask<TableMetadata> AppendFilesAsync(
        TableMetadata current, IReadOnlyList<DataFile> files,
        CancellationToken ct = default)
    {
        if (files.Count == 0)
            throw new ArgumentException("Must append at least one file");

        return await CommitNewFilesAsync(current, files, ManifestContent.Data, "append", ct)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Append delete files (position or equality) to the table, creating a new snapshot.
    /// </summary>
    public async ValueTask<TableMetadata> AppendDeleteFilesAsync(
        TableMetadata current, IReadOnlyList<DataFile> deleteFiles,
        CancellationToken ct = default)
    {
        if (deleteFiles.Count == 0)
            throw new ArgumentException("Must append at least one delete file");

        foreach (var df in deleteFiles)
        {
            if (df.Content == FileContent.Data)
                throw new ArgumentException($"Expected a delete file but got data content: {df.FilePath}");
        }

        return await CommitNewFilesAsync(current, deleteFiles, ManifestContent.Deletes, "delete", ct)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Overwrite files: atomically remove old data files and add new ones (copy-on-write).
    /// </summary>
    public async ValueTask<TableMetadata> OverwriteFilesAsync(
        TableMetadata current,
        IReadOnlyList<DataFile> filesToDelete,
        IReadOnlyList<DataFile> filesToAdd,
        CancellationToken ct = default)
    {
        if (filesToDelete.Count == 0 && filesToAdd.Count == 0)
            throw new ArgumentException("Must delete or add at least one file");
        current.ThrowIfNotWritable();
        if (filesToAdd.Count > 0)
            ThrowIfSpecNotWritable(current);
        ThrowIfEncryptedFiles(filesToAdd);
        ThrowIfNotAbsolute(filesToAdd);
        var firstRowId = FirstRowIdOfRowlessCommit(current, addsRows: filesToAdd.Count > 0);

        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var snapshotId = GenerateSnapshotId();
        var sequenceNumber = current.LastSequenceNumber + 1;
        var metadataDir = MetadataDirectory(current);

        var manifestListEntries = new List<ManifestListEntry>();
        var deletedPaths = new HashSet<string>(filesToDelete.Select(FileKey));
        var foundPaths = new HashSet<string>();
        var removed = new List<DataFile>();

        // Read the current manifests and mark the entries of the files being deleted. Nothing is written
        // until the deletes are known to be valid.
        var carried = new List<(ManifestListEntry Manifest, List<ManifestEntry>? Rewritten)>();
        if (current.CurrentSnapshotId is not null)
        {
            var currentSnapshot = current.Snapshots.First(
                s => s.SnapshotId == current.CurrentSnapshotId);

            foreach (var mle in await ManifestIO.ReadSnapshotManifestListForRewriteAsync(_fs, current, currentSnapshot, ct)
                         .ConfigureAwait(false))
            {
                var decoded = await ManifestIO.ReadSnapshotManifestDecodedAsync(_fs, current, currentSnapshot, mle, ct)
                    .ConfigureAwait(false);
                if (!decoded.Entries.Any(e => e.Status != ManifestEntryStatus.Deleted && deletedPaths.Contains(FileKey(e.DataFile))))
                {
                    carried.Add((mle, null));
                    continue;
                }

                // This manifest must be rewritten. Do so only if every field it holds survives: a field the
                // codec does not model would be silently dropped from another engine's metadata.
                if (decoded.UnmodelledFields.Count > 0)
                    throw new NotSupportedException(
                        $"Cannot rewrite manifest '{mle.ManifestPath}': it holds fields this library does not " +
                        $"model ({string.Join(", ", decoded.UnmodelledFields)}), and rewriting it would drop them.");

                // Entries move to a manifest of a new snapshot, so they can no longer inherit: every inherited
                // value is written out, ADDED entries become EXISTING, and entries this manifest already marked
                // DELETED (informational only, for their own snapshot) are not carried.
                var filtered = new List<ManifestEntry>(decoded.Entries.Count);
                foreach (var entry in ManifestCodec.Inherit(decoded, mle))
                {
                    if (entry.Status == ManifestEntryStatus.Deleted)
                        continue;
                    if (deletedPaths.Contains(FileKey(entry.DataFile)))
                    {
                        foundPaths.Add(FileKey(entry.DataFile));
                        removed.Add(entry.DataFile);
                        filtered.Add(entry with { Status = ManifestEntryStatus.Deleted, SnapshotId = snapshotId });
                    }
                    else
                    {
                        filtered.Add(entry with { Status = ManifestEntryStatus.Existing });
                    }
                }

                carried.Add((mle, filtered));
            }
        }

        // A file to delete that the table no longer holds means the overwrite was planned against a state
        // that has since changed (another writer removed or rewrote it). Committing anyway would record a
        // replacement for rows that are already gone, so refuse; retrying cannot help.
        var missing = deletedPaths.Where(p => !foundPaths.Contains(p)).Select(p => p.Replace(DvKeySeparator, " @ offset ")).ToList();
        if (missing.Count > 0)
            throw new CommitValidationException(
                $"Cannot delete files the table does not contain: {string.Join(", ", missing.Take(5))}" +
                (missing.Count > 5 ? $" and {missing.Count - 5} more" : "") + ".");

        if (firstRowId is not null)
            ThrowIfRowsLackRowIds(current, carried.Select(c => (c.Manifest, c.Rewritten is null
                ? LiveRows(c.Manifest)
                : c.Rewritten.Where(e => e.Status != ManifestEntryStatus.Deleted).Sum(e => e.DataFile.RecordCount))));

        // Carry the manifests forward, rewriting those that held a deleted file.
        foreach (var (mle, rewritten) in carried)
        {
            if (rewritten is null)
            {
                manifestListEntries.Add(mle);
                continue;
            }

            var rewrittenPath = $"{metadataDir}/{Guid.NewGuid():N}.avro";
            var options = ManifestWriteOptions.For(current, mle.PartitionSpecId, mle.Content) with { RewritesExistingManifest = true };
            var length = await ManifestIO.WriteManifestAsync(_fs, rewrittenPath, rewritten, options, ct)
                .ConfigureAwait(false);
            var live = rewritten.Where(e => e.Status != ManifestEntryStatus.Deleted).ToList();
            var gone = rewritten.Where(e => e.Status == ManifestEntryStatus.Deleted).ToList();
            manifestListEntries.Add(mle with
            {
                ManifestPath = rewrittenPath,
                ManifestLength = length,
                SequenceNumber = sequenceNumber,
                MinSequenceNumber = live.Count > 0 ? live.Min(e => e.SequenceNumber ?? sequenceNumber) : sequenceNumber,
                AddedSnapshotId = snapshotId,
                AddedDataFilesCount = 0,
                ExistingDataFilesCount = live.Count,
                DeletedDataFilesCount = gone.Count,
                AddedRowsCount = 0,
                ExistingRowsCount = live.Sum(e => e.DataFile.RecordCount),
                DeletedRowsCount = gone.Sum(e => e.DataFile.RecordCount),
                // Every entry now carries its first_row_id, so nothing inherits one, but the manifest keeps its
                // own: Iceberg Java reads a committed manifest whose first_row_id is null as one from before a v3
                // upgrade, and clears every file's row id, explicit ones included. The partition summaries
                // still bound what is left, so they are kept too.
            });
        }

        // Write new files manifest
        if (filesToAdd.Count > 0)
        {
            manifestListEntries.Add(await WriteNewManifestAsync(
                current, filesToAdd, ManifestContent.Data, snapshotId, sequenceNumber, metadataDir, ct).ConfigureAwait(false));
        }

        // Write manifest list
        var manifestListPath = $"{metadataDir}/snap-{snapshotId}.avro";
        await WriteManifestListAsync(current, manifestListPath, manifestListEntries, snapshotId, sequenceNumber, firstRowId, ct)
            .ConfigureAwait(false);

        // The summary counts what the table's manifests held for the removed files, data files and delete
        // files apart: a delete file's record count is the rows it deletes, not rows of the table, so it must
        // not reach deleted-records or total-records.
        var removedData = removed.Where(f => f.Content == FileContent.Data).ToList();
        var deletedRecords = removedData.Sum(f => f.RecordCount);
        var addedRecords = filesToAdd.Sum(f => f.RecordCount);
        var prevTotal = CurrentTotalRecords(current);

        var summary = new Dictionary<string, string>
        {
            ["operation"] = "overwrite",
            ["added-data-files"] = filesToAdd.Count.ToString(),
            ["deleted-data-files"] = removedData.Count.ToString(),
            ["added-records"] = addedRecords.ToString(),
            ["deleted-records"] = deletedRecords.ToString(),
        };
        if (prevTotal is { } previous)
            summary["total-records"] = (previous - deletedRecords + addedRecords).ToString();
        AddRemovedDeleteFileMetrics(summary, removed.Where(f => f.Content != FileContent.Data).ToList());

        var snapshot = new Snapshot(
            SnapshotId: snapshotId,
            ParentSnapshotId: current.CurrentSnapshotId,
            SequenceNumber: sequenceNumber,
            TimestampMs: now,
            ManifestList: manifestListPath,
            Summary: summary,
            SchemaId: current.CurrentSchemaId,
            // The commit adds no rows (others are refused above), so it consumes no row ids: next-row-id stays.
            FirstRowId: firstRowId,
            AddedRows: firstRowId is null ? null : 0);

        var snapshots = current.Snapshots.ToList();
        snapshots.Add(snapshot);
        var snapshotLog = current.SnapshotLog.ToList();
        snapshotLog.Add(new SnapshotLogEntry(now, snapshotId));

        // "There is always a main branch reference pointing to the current-snapshot-id": moving one without
        // the other leaves metadata other readers reject.
        return SnapshotRefs.SyncMainBranch(current with
        {
            LastSequenceNumber = sequenceNumber,
            LastUpdatedMs = now,
            CurrentSnapshotId = snapshotId,
            Snapshots = snapshots,
            SnapshotLog = snapshotLog,
        });
    }

    /// <summary>
    /// List active data files (content = Data) in the current snapshot.
    /// </summary>
    public async ValueTask<IReadOnlyList<DataFile>> ListDataFilesAsync(
        TableMetadata metadata, CancellationToken ct = default)
    {
        return await ListFilesByContentAsync(metadata, FileContent.Data, ct)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// List delete files (position deletes + equality deletes) in the current snapshot.
    /// </summary>
    public async ValueTask<IReadOnlyList<DataFile>> ListDeleteFilesAsync(
        TableMetadata metadata, CancellationToken ct = default)
    {
        var pos = await ListFilesByContentAsync(metadata, FileContent.PositionDeletes, ct)
            .ConfigureAwait(false);
        var eq = await ListFilesByContentAsync(metadata, FileContent.EqualityDeletes, ct)
            .ConfigureAwait(false);
        return [.. pos, .. eq];
    }

    /// <summary>
    /// List all active file entries from manifests, grouped as data files and their applicable delete files.
    /// </summary>
    public async ValueTask<(IReadOnlyList<DataFile> DataFiles, IReadOnlyList<DataFile> DeleteFiles)> ScanFilesAsync(
        TableMetadata metadata, CancellationToken ct = default)
    {
        var dataFiles = await ListDataFilesAsync(metadata, ct).ConfigureAwait(false);
        var deleteFiles = await ListDeleteFilesAsync(metadata, ct).ConfigureAwait(false);
        return (dataFiles, deleteFiles);
    }

    // --- Internal helpers ---

    private async ValueTask<TableMetadata> CommitNewFilesAsync(
        TableMetadata current,
        IReadOnlyList<DataFile> files,
        ManifestContent manifestContent,
        string operation,
        CancellationToken ct)
    {
        // Refuse before writing anything: these manifests would be plaintext files in an encrypted table, or
        // files under a partition spec this library cannot apply.
        current.ThrowIfNotWritable();
        ThrowIfSpecNotWritable(current);
        ThrowIfEncryptedFiles(files);
        ThrowIfNotAbsolute(files);
        var firstRowId = FirstRowIdOfRowlessCommit(current, addsRows: manifestContent == ManifestContent.Data);

        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var snapshotId = GenerateSnapshotId();
        var sequenceNumber = current.LastSequenceNumber + 1;
        var metadataDir = MetadataDirectory(current);

        // Read (and check) the manifests to carry forward before writing anything.
        var manifestListEntries = new List<ManifestListEntry>();
        if (current.CurrentSnapshotId is not null)
        {
            var currentSnapshot = current.Snapshots.First(
                s => s.SnapshotId == current.CurrentSnapshotId);

            manifestListEntries.AddRange(
                await ManifestIO.ReadSnapshotManifestListForRewriteAsync(_fs, current, currentSnapshot, ct).ConfigureAwait(false));
        }

        if (firstRowId is not null)
            ThrowIfRowsLackRowIds(current, manifestListEntries.Select(m => (m, LiveRows(m))));

        // Write the new files' manifest
        manifestListEntries.Add(await WriteNewManifestAsync(
            current, files, manifestContent, snapshotId, sequenceNumber, metadataDir, ct).ConfigureAwait(false));

        // Write manifest list
        var manifestListPath = $"{metadataDir}/snap-{snapshotId}.avro";
        await WriteManifestListAsync(current, manifestListPath, manifestListEntries, snapshotId, sequenceNumber, firstRowId, ct)
            .ConfigureAwait(false);

        // Build summary
        var totalRows = files.Sum(f => f.RecordCount);
        var summary = new Dictionary<string, string> { ["operation"] = operation };

        if (manifestContent == ManifestContent.Data)
        {
            summary["added-data-files"] = files.Count.ToString();
            summary["added-records"] = totalRows.ToString();
            if (CurrentTotalRecords(current) is { } total)
                summary["total-records"] = (total + totalRows).ToString();
        }
        else
        {
            // Delete files remove no data rows from the count (total-records is "before applying ...
            // deletes"), so it carries forward unchanged. Leaving it out would make the next commit restart
            // the count from nothing.
            if (CurrentTotalRecords(current) is { } total)
                summary["total-records"] = total.ToString();
            summary["added-delete-files"] = files.Count.ToString();
            summary["added-position-deletes"] = files
                .Where(f => f.Content == FileContent.PositionDeletes)
                .Sum(f => f.RecordCount).ToString();
            summary["added-equality-deletes"] = files
                .Where(f => f.Content == FileContent.EqualityDeletes)
                .Sum(f => f.RecordCount).ToString();
        }

        var snapshot = new Snapshot(
            SnapshotId: snapshotId,
            ParentSnapshotId: current.CurrentSnapshotId,
            SequenceNumber: sequenceNumber,
            TimestampMs: now,
            ManifestList: manifestListPath,
            Summary: summary,
            SchemaId: current.CurrentSchemaId,
            // The commit adds no rows (others are refused above), so it consumes no row ids: next-row-id stays.
            FirstRowId: firstRowId,
            AddedRows: firstRowId is null ? null : 0);

        var snapshots = current.Snapshots.ToList();
        snapshots.Add(snapshot);
        var snapshotLog = current.SnapshotLog.ToList();
        snapshotLog.Add(new SnapshotLogEntry(now, snapshotId));

        // "There is always a main branch reference pointing to the current-snapshot-id": moving one without
        // the other leaves metadata other readers reject.
        return SnapshotRefs.SyncMainBranch(current with
        {
            LastSequenceNumber = sequenceNumber,
            LastUpdatedMs = now,
            CurrentSnapshotId = snapshotId,
            Snapshots = snapshots,
            SnapshotLog = snapshotLog,
        });
    }

    private async ValueTask<IReadOnlyList<DataFile>> ListFilesByContentAsync(
        TableMetadata metadata, FileContent contentType, CancellationToken ct)
    {
        var snapshot = metadata.CurrentSnapshotOrNull();
        metadata.ThrowIfDataInaccessible(snapshot);
        if (snapshot is null)
            return [];

        var manifestList = await ReadManifestListAsync(metadata, snapshot, ct).ConfigureAwait(false);
        var result = new List<DataFile>();

        foreach (var mle in manifestList)
        {
            var entries = await ReadManifestAsync(metadata, snapshot, mle, ct).ConfigureAwait(false);
            foreach (var entry in entries)
            {
                if (entry.Status != ManifestEntryStatus.Deleted && entry.DataFile.Content == contentType)
                    result.Add(entry.DataFile);
            }
        }

        return result;
    }

    /// <summary>
    /// Where a commit writes its manifests and manifest list: <c>&lt;location&gt;/metadata</c>, as an absolute location
    /// in the table location's own spelling (a bare local path becomes a <c>file:</c> URI), so other engines can read it.
    /// </summary>
    private static string MetadataDirectory(TableMetadata metadata) =>
        StorageLocation.Parse(metadata.Location).Combine("metadata").ToString();

    private ValueTask<List<ManifestListEntry>> ReadManifestListAsync(
        TableMetadata metadata, Snapshot snapshot, CancellationToken ct) =>
        ManifestIO.ReadSnapshotManifestListAsync(_fs, metadata, snapshot, ct);

    private ValueTask<List<ManifestEntry>> ReadManifestAsync(
        TableMetadata metadata, Snapshot snapshot, ManifestListEntry manifest, CancellationToken ct) =>
        ManifestIO.ReadSnapshotManifestAsync(_fs, metadata, snapshot, manifest, ct);

    /// <summary>
    /// Writes a manifest of new files in the table's default spec, and returns its manifest-list entry. The
    /// entries are ADDED with their sequence numbers left to inheritance, as Iceberg writers do, so they take
    /// the sequence number of the snapshot that commits them.
    /// </summary>
    private async ValueTask<ManifestListEntry> WriteNewManifestAsync(
        TableMetadata current, IReadOnlyList<DataFile> files, ManifestContent content,
        long snapshotId, long sequenceNumber, string metadataDir, CancellationToken ct)
    {
        var entries = files.Select(f => new ManifestEntry
        {
            Status = ManifestEntryStatus.Added,
            SnapshotId = snapshotId,
            DataFile = f,
        }).ToList();

        var options = ManifestWriteOptions.For(current, current.DefaultSpecId, content);
        var manifestPath = $"{metadataDir}/{Guid.NewGuid():N}.avro";
        var manifestLength = await ManifestIO.WriteManifestAsync(_fs, manifestPath, entries, options, ct)
            .ConfigureAwait(false);

        return new ManifestListEntry
        {
            ManifestPath = manifestPath,
            ManifestLength = manifestLength,
            PartitionSpecId = current.DefaultSpecId,
            Content = content,
            SequenceNumber = sequenceNumber,
            MinSequenceNumber = sequenceNumber,
            AddedSnapshotId = snapshotId,
            AddedDataFilesCount = files.Count,
            ExistingDataFilesCount = 0,
            DeletedDataFilesCount = 0,
            AddedRowsCount = files.Sum(f => f.RecordCount),
            ExistingRowsCount = 0,
            DeletedRowsCount = 0,
            Partitions = PartitionSummaries.Build(options.ResolvePartitionType(entries), files, ManifestValues.EncodeBound),
        };
    }

    private async ValueTask WriteManifestListAsync(
        TableMetadata current, string path, IReadOnlyList<ManifestListEntry> entries,
        long snapshotId, long sequenceNumber, long? firstRowId, CancellationToken ct)
    {
        var options = new ManifestListWriteOptions
        {
            FormatVersion = current.FormatVersion,
            SnapshotId = snapshotId,
            ParentSnapshotId = current.CurrentSnapshotId,
            SequenceNumber = sequenceNumber,
            FirstRowId = firstRowId,
        };
        await ManifestIO.WriteManifestListAsync(_fs, path, entries, options, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The current snapshot's <c>total-records</c>: 0 for a table with no snapshot, and null when the
    /// snapshot's summary leaves it out (another writer may). A total built on an unknown one would be wrong,
    /// so a commit then leaves its own out too, as Java does.
    /// </summary>
    private static long? CurrentTotalRecords(TableMetadata metadata)
    {
        if (metadata.CurrentSnapshotId is null)
            return 0;

        var snapshot = metadata.Snapshots.First(
            s => s.SnapshotId == metadata.CurrentSnapshotId);

        return snapshot.Summary.TryGetValue("total-records", out var val)
            && long.TryParse(val, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var total)
            ? total
            : null;
    }

    private static long GenerateSnapshotId() => SnapshotIdFactory.Generate();

    /// <summary>
    /// <para>The snapshot <c>first-row-id</c> of a commit to <paramref name="table"/>, which must add no rows:
    /// <see langword="null"/> before v3, and the table's <c>next-row-id</c> in v3, where every snapshot carries
    /// <c>first-row-id</c> and <c>added-rows</c>.</para>
    ///
    /// <para>Adding data files to a v3 table is refused (#1034). Row lineage is mandatory there, and this
    /// library does not yet assign row ids to new rows or advance <c>next-row-id</c> (#955). Committing them
    /// anyway would leave rows with a null <c>_row_id</c>, and the next engine to commit would hand out ids
    /// those rows should have had.</para>
    /// </summary>
    /// <summary>
    /// <para>Refuses a v3 commit whose snapshot would hold a data manifest with live rows and no <c>first_row_id</c>:
    /// one written before the table was upgraded to v3. "Snapshots that are created after upgrading to v3 must ...
    /// assign row IDs to existing and added files in the snapshot", so the first commit after an upgrade assigns
    /// them, and this library does not assign row ids yet (#955).</para>
    ///
    /// <para>A manifest whose row counts are unknown (a v1 manifest may omit them) is taken to hold rows.</para>
    /// </summary>
    private static void ThrowIfRowsLackRowIds(
        TableMetadata table, IEnumerable<(ManifestListEntry Manifest, long? LiveRows)> manifests)
    {
        foreach (var (manifest, liveRows) in manifests)
        {
            if (manifest.Content == ManifestContent.Data && manifest.FirstRowId is null && liveRows is not 0)
                throw new UnsupportedTableFeatureException(
                    $"Cannot commit to table {table.TableUuid}: data manifest '{manifest.ManifestPath}' holds rows " +
                    "without row ids (written before the table was upgraded to v3), and a v3 commit must assign " +
                    "them, which this library does not do yet (#955).");
        }
    }

    /// <summary>The ADDED and EXISTING rows a manifest-list entry counts, or <see langword="null"/> when it leaves either
    /// count out.</summary>
    private static long? LiveRows(ManifestListEntry manifest) =>
        manifest.AddedRowsCount is { } added && manifest.ExistingRowsCount is { } existing ? added + existing : null;

    private static long? FirstRowIdOfRowlessCommit(TableMetadata table, bool addsRows)
    {
        if (table.FormatVersion < 3)
            return null;
        if (addsRows)
            throw new UnsupportedTableFeatureException(
                $"Cannot add data files to table {table.TableUuid}: it is a format-version 3 table, whose new rows " +
                "must be assigned row ids, and this library does not assign row lineage yet (#955).");
        return table.NextRowId ?? throw new InvalidDataException(
            $"Table {table.TableUuid} is a format-version 3 table without a next-row-id, which v3 requires.");
    }

    /// <summary>
    /// The spec's optional summary metrics for removed delete files, written only when non-zero, as Java
    /// writes them. A DV counts as a delete file and its rows as position deletes, but not as a
    /// position-delete file.
    /// </summary>
    private static void AddRemovedDeleteFileMetrics(Dictionary<string, string> summary, IReadOnlyList<DataFile> deletes)
    {
        static bool IsDv(DataFile f) => f.Content == FileContent.PositionDeletes && f.FileFormat == FileFormat.Puffin;
        var dvs = deletes.Where(IsDv).ToList();
        var positionFiles = deletes.Where(f => f.Content == FileContent.PositionDeletes && !IsDv(f)).ToList();
        var equalityFiles = deletes.Where(f => f.Content == FileContent.EqualityDeletes).ToList();

        void Put(string key, long value)
        {
            if (value > 0)
                summary[key] = value.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        Put("removed-delete-files", deletes.Count);
        Put("removed-dvs", dvs.Count);
        Put("removed-position-delete-files", positionFiles.Count);
        Put("removed-equality-delete-files", equalityFiles.Count);
        Put("removed-position-deletes", dvs.Concat(positionFiles).Sum(f => f.RecordCount));
        Put("removed-equality-deletes", equalityFiles.Sum(f => f.RecordCount));
    }

    private const string DvKeySeparator = "\u0000";

    /// <summary>
    /// How a commit names a file to remove. Several deletion vectors can share one Puffin file, each at its
    /// own offset, so a DV is its path and content offset; any other file is its path.
    /// </summary>
    private static string FileKey(DataFile file) =>
        file.ContentOffset is { } offset
            ? file.FilePath + DvKeySeparator + offset.ToString(System.Globalization.CultureInfo.InvariantCulture)
            : file.FilePath;

    /// <summary>
    /// A reader must accept a partition spec with a transform it does not know, but the spec forbids
    /// committing new files under one: their partition values cannot be derived or checked.
    /// </summary>
    private static void ThrowIfSpecNotWritable(TableMetadata table)
    {
        var spec = table.PartitionSpecs.FirstOrDefault(s => s.SpecId == table.DefaultSpecId);
        var unknown = spec?.Fields.FirstOrDefault(f => f.Transform is UnknownTransform || f.SourceIds is { Count: > 1 });
        if (unknown is not null)
            throw new UnsupportedTableFeatureException(
                $"Cannot add files to table {table.TableUuid}: its default partition spec {table.DefaultSpecId} has " +
                $"field '{unknown.Name}' with transform '{TransformName(unknown.Transform)}', which this " +
                "library does not know.");
    }

    /// <summary>
    /// A file with key metadata is encrypted. Listing it in a plaintext manifest would publish an encrypted
    /// file the table cannot describe, and the next scan would refuse the table, so refuse it now.
    /// </summary>
    private static void ThrowIfEncryptedFiles(IReadOnlyList<DataFile> files)
    {
        if (files.FirstOrDefault(f => f.KeyMetadata is not null) is { } encrypted)
            throw new UnsupportedTableFeatureException(
                $"Cannot add '{encrypted.FilePath}': it is encrypted (it has key metadata), and table encryption " +
                "is not supported.");
    }

    /// <summary>
    /// Refuses a file whose location, or the data file a delete file references, is not an absolute location: the
    /// spec (v1 to v3) makes every file location absolute, and a relative one in a manifest would be read against
    /// whatever base each engine chose, or not at all. A location with a trailing <c>/</c> is refused too: it names
    /// a directory or prefix, and would resolve to the key without the <c>/</c> (#984).
    /// </summary>
    private static void ThrowIfNotAbsolute(IReadOnlyList<DataFile> files)
    {
        foreach (var file in files)
        {
            if (!LocationFileSystem.IsFileLocation(file.FilePath))
                throw new ArgumentException(
                    $"Cannot add '{file.FilePath}': a file's location must be absolute (s3://..., file:/...) and " +
                    "cannot end with a separator.", nameof(files));
            if (file.ReferencedDataFile is { } referenced && !LocationFileSystem.IsFileLocation(referenced))
                throw new ArgumentException(
                    $"Cannot add '{file.FilePath}': the data file it references, '{referenced}', must be an absolute " +
                    "location that does not end with a separator.", nameof(files));
        }
    }

        private static string TransformName(Transform transform) =>
        transform is UnknownTransform u ? u.Name : transform.GetType().Name;
}
