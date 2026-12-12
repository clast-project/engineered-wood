// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Checks a change against the snapshots other writers committed after the one it was planned against, as
/// Iceberg Java 1.12's <c>MergingSnapshotProducer</c> does (read from its bytecode). Each check walks the target
/// branch from its head back to the starting snapshot (<c>validationHistory</c>), and reads only the manifests
/// those snapshots added. A failed check throws <see cref="CommitValidationException"/>, which a retry cannot fix,
/// as Java throws its <c>ValidationException</c>.</para>
/// <para>The history must reach the starting snapshot: an expired snapshot between it and the head, or a start that
/// is not an ancestor of the head, is refused. The starting snapshot itself may have been expired, so long as the
/// first snapshot after it is still there. With no starting snapshot, the whole history is checked.</para>
/// <para>These are the checks Java's overwrite, delete and row delta use.</para>
/// </summary>
internal sealed class ConflictValidator
{
    // The operations whose snapshots each check reads (MergingSnapshotProducer's static sets).
    private static readonly HashSet<string> AddedFilesOperations = new(StringComparer.Ordinal) { "append", "overwrite" };
    private static readonly HashSet<string> DeletedFilesOperations = new(StringComparer.Ordinal) { "overwrite", "replace", "delete" };
    private static readonly HashSet<string> AddedDeleteFilesOperations = new(StringComparer.Ordinal) { "overwrite", "delete" };
    private static readonly HashSet<string> DataFilesExistOperations = new(StringComparer.Ordinal) { "overwrite", "replace", "delete" };
    private static readonly HashSet<string> DataFilesExistSkipDeleteOperations = new(StringComparer.Ordinal) { "overwrite", "replace" };
    private static readonly HashSet<string> AddedDVsOperations = new(StringComparer.Ordinal) { "overwrite", "delete", "replace" };

    private readonly ITableFileSystem _fs;
    private readonly TableMetadata _current;
    private readonly Snapshot? _parent;
    private readonly long? _startingSnapshotId;

    /// <param name="fs">Reads manifest lists and manifests.</param>
    /// <param name="current">The table as the attempt found it.</param>
    /// <param name="parent">The head of the branch the change commits to, or null for a branch with no snapshot.</param>
    /// <param name="startingSnapshotId">The snapshot the change was planned against, or null for the whole history.</param>
    public ConflictValidator(ITableFileSystem fs, TableMetadata current, Snapshot? parent, long? startingSnapshotId)
    {
        _fs = fs;
        _current = current;
        _parent = parent;
        _startingSnapshotId = startingSnapshotId;
    }

    /// <summary>Whether the branch has a snapshot: with none, there is no history to check.</summary>
    public bool HasParent => _parent is not null;

    /// <summary>
    /// <c>BaseRowDelta.validate</c>'s precheck: the starting snapshot must be the branch head or one of its ancestors
    /// that the table still holds. An expired start is refused, where the overwrite checks accept one whose first
    /// child is kept. Java throws <c>IllegalArgumentException</c>; this throws <see cref="CommitValidationException"/>,
    /// which is final in the same way.
    /// </summary>
    public void ThrowIfStartNotAncestor()
    {
        if (_parent is null || _startingSnapshotId is not { } start)
            return;
        for (var snapshot = _parent; snapshot is not null;
             snapshot = snapshot.ParentSnapshotId is { } parentId
                 ? _current.Snapshots.FirstOrDefault(s => s.SnapshotId == parentId)
                 : null)
        {
            if (snapshot.SnapshotId == start)
                return;
        }
        throw new CommitValidationException(
            $"Snapshot {Format(start)} is not an ancestor of {Format(_parent.SnapshotId)}");
    }

    /// <summary>
    /// Java's <c>validateDataFilesExist</c>: refuses when a snapshot since the start removed one of
    /// <paramref name="locations"/>, as an <c>overwrite</c> or <c>replace</c>, or with
    /// <paramref name="includeDeletes"/> (<c>validateDeletedFiles</c>) as a <c>delete</c> too. A removed file that
    /// cannot hold a row matching <paramref name="filter"/> does not count.
    /// </summary>
    public async ValueTask ValidateDataFilesExistAsync(
        HashSet<string> locations, bool includeDeletes, Predicate filter, CancellationToken ct)
    {
        var operations = includeDeletes ? DataFilesExistOperations : DataFilesExistSkipDeleteOperations;
        var removed = await DataEntriesAsync(operations, ManifestEntryStatus.Deleted, filter, ct).ConfigureAwait(false);
        var missing = removed.Where(f => locations.Contains(f.FilePath)).ToList();
        if (missing.Count > 0)
            throw new CommitValidationException($"Cannot commit, missing data files: {Paths(missing)}");
    }

    /// <summary>
    /// Java's <c>validateAddedDVs</c>, without its conflict filter: refuses when a snapshot since the start added a
    /// deletion vector, still live in the manifest that added it, for one of <paramref name="dataFiles"/>, which the
    /// change adds deletion vectors for. Java prunes by the conflict filter, and so misses a deletion vector outside it
    /// (apache/iceberg#15966), leaving the data file with two: no scan can read that table.
    /// </summary>
    public async ValueTask ValidateAddedDVsAsync(HashSet<string> dataFiles, CancellationToken ct)
    {
        if (_parent is null || dataFiles.Count == 0)
            return;
        var history = await HistoryAsync(AddedDVsOperations, ManifestContent.Deletes, ct).ConfigureAwait(false);
        foreach (var (snapshot, manifest) in history.Manifests)
        {
            if (manifest.AddedDataFilesCount == 0)
                continue;
            foreach (var entry in await ReadAsync(snapshot, manifest, null, ct).ConfigureAwait(false))
            {
                var file = entry.DataFile;
                if (entry.Status != ManifestEntryStatus.Deleted && entry.SnapshotId is { } id && history.SnapshotIds.Contains(id)
                    && SnapshotProducer.IsDeletionVector(file) && dataFiles.Contains(file.ReferencedDataFile!))
                    throw new CommitValidationException(
                        $"Found concurrently added DV for {file.ReferencedDataFile}: {DvDescription(file)}");
            }
        }
    }

    /// <summary>A deletion vector as Java's <c>ContentFileUtil.dvDesc</c> describes it.</summary>
    internal static string DvDescription(DataFile dv) =>
        $"DV{{location={dv.FilePath}, offset={dv.ContentOffset}, length={dv.ContentSizeInBytes}, " +
        $"referencedDataFile={dv.ReferencedDataFile}}}";

    /// <summary>
    /// Java's <c>validateAddedDataFiles</c>: refuses when a snapshot since the start added a data file that may hold a
    /// row matching <paramref name="filter"/>.
    /// </summary>
    public async ValueTask ValidateAddedDataFilesAsync(Predicate filter, CancellationToken ct)
    {
        var conflicts = await DataEntriesAsync(AddedFilesOperations, ManifestEntryStatus.Added, filter, ct).ConfigureAwait(false);
        if (conflicts.Count > 0)
            throw new CommitValidationException(
                $"Found conflicting files that can contain records matching {filter}: {Paths(conflicts)}");
    }

    /// <summary>
    /// Java's <c>validateDeletedDataFiles</c>: refuses when a snapshot since the start removed a data file that may
    /// hold a row matching <paramref name="filter"/>.
    /// </summary>
    public async ValueTask ValidateDeletedDataFilesAsync(Predicate filter, CancellationToken ct)
    {
        var conflicts = await DataEntriesAsync(DeletedFilesOperations, ManifestEntryStatus.Deleted, filter, ct).ConfigureAwait(false);
        if (conflicts.Count > 0)
            throw new CommitValidationException(
                $"Found conflicting deleted files that can contain records matching {filter}: {Paths(conflicts)}");
    }

    /// <summary>
    /// Java's <c>validateNoNewDeleteFiles</c>: refuses when a snapshot since the start added a delete file that may
    /// apply to a row matching <paramref name="filter"/>. Tables before v2 have no delete files.
    /// </summary>
    public async ValueTask ValidateNoNewDeleteFilesAsync(Predicate filter, CancellationToken ct)
    {
        var added = await AddedDeleteFilesAsync(filter, ct).ConfigureAwait(false);
        var conflicts = added.SelectMany(s => s.Files).Select(f => f.File).ToList();
        if (conflicts.Count > 0)
            throw new CommitValidationException(
                $"Found new conflicting delete files that can apply to records matching {filter}: {Paths(conflicts)}");
    }

    /// <summary>
    /// Java's <c>validateNoNewDeletesForDataFiles</c>: refuses when a snapshot since the start added a delete file that
    /// applies to one of <paramref name="dataFiles"/>, which the change removes. A delete file applies as a scan
    /// would apply it to the file read at the starting snapshot: a position delete or deletion vector by sequence
    /// number, partition and referenced data file, and an equality delete by sequence number and partition. With a
    /// <paramref name="conflictFilter"/>, only delete files that may apply to a matching row count.
    /// </summary>
    /// <param name="dataFiles">The removed files, each with its spec id and partition.</param>
    /// <param name="ignoreEqualityDeletes">
    /// Whether new equality deletes are allowed, as Java allows them when the files that replace the removed ones keep
    /// the starting snapshot's data sequence number (<c>RewriteFiles.dataSequenceNumber</c>): the deletes still apply to
    /// them. Only a new position delete or deletion vector is then refused.
    /// </param>
    public async ValueTask ValidateNoNewDeletesForDataFilesAsync(
        Predicate? conflictFilter, IReadOnlyList<TrackedFile> dataFiles, CancellationToken ct,
        bool ignoreEqualityDeletes = false)
    {
        if (dataFiles.Count == 0)
            return;
        var added = await AddedDeleteFilesAsync(conflictFilter, ct).ConfigureAwait(false);
        if (added.Count == 0)
            return;

        // One index per snapshot, as Java builds them: each snapshot's deletes are consistent among themselves.
        long startingSequenceNumber = StartingSequenceNumber();
        PartitionSpec? Spec(int id) => _current.PartitionSpecs.FirstOrDefault(s => s.SpecId == id);
        var fields = TableScan.FieldLookup(_current.Schemas);
        foreach (var snapshot in added)
        {
            var index = new DeleteIndex(Spec, fields);
            foreach (var delete in snapshot.Files)
                index.Add(delete);
            foreach (var data in dataFiles)
            {
                // Read as of the starting snapshot: every delete committed since then has a larger sequence number.
                var applying = index.For(data with { DataSequenceNumber = startingSequenceNumber });
                if (ignoreEqualityDeletes)
                {
                    if (applying.Any(d => d.File.Content == FileContent.PositionDeletes))
                        throw new CommitValidationException(
                            $"Cannot commit, found new position delete for replaced data file: {data.File.FilePath}");
                }
                else if (applying.Count > 0)
                    throw new CommitValidationException(
                        $"Cannot commit, found new delete for replaced data file: {data.File.FilePath}");
            }
        }
    }

    /// <summary>The data sequence number of the starting snapshot, or 0 when there is none or it has expired.</summary>
    private long StartingSequenceNumber() =>
        _startingSnapshotId is { } id && _current.Snapshots.FirstOrDefault(s => s.SnapshotId == id) is { } start
            ? start.SequenceNumber
            : 0;

    /// <summary>The live delete files each snapshot since the start added, with a sequence number past the start's,
    /// that may apply to a row matching <paramref name="filter"/> (all, when null), by snapshot.</summary>
    private async ValueTask<List<(Snapshot Snapshot, List<TrackedFile> Files)>> AddedDeleteFilesAsync(
        Predicate? filter, CancellationToken ct)
    {
        var result = new List<(Snapshot, List<TrackedFile>)>();
        if (_current.FormatVersion < 2 || _parent is null)
            return result;

        var history = await HistoryAsync(AddedDeleteFilesOperations, ManifestContent.Deletes, ct).ConfigureAwait(false);
        long after = StartingSequenceNumber();
        var rowFilter = filter is null ? null : new RowFilter(_current, filter);
        foreach (var group in history.Manifests.GroupBy(m => m.Snapshot.SnapshotId))
        {
            var files = new List<TrackedFile>();
            foreach (var (snapshot, manifest) in group)
            {
                if (rowFilter?.MayMatch(manifest) == false)
                    continue;
                foreach (var entry in await ReadAsync(snapshot, manifest, rowFilter, ct).ConfigureAwait(false))
                {
                    if (entry.Status == ManifestEntryStatus.Deleted || entry.SequenceNumber is not { } seq || seq <= after)
                        continue;
                    var tracked = new TrackedFile(entry.DataFile, manifest.PartitionSpecId, seq);
                    if (rowFilter is null || rowFilter.MayMatch(tracked))
                        files.Add(tracked);
                }
            }
            if (files.Count > 0)
                result.Add((group.First().Snapshot, files));
        }
        return result;
    }

    /// <summary>The data files with <paramref name="status"/> that snapshots with one of <paramref name="operations"/>
    /// since the start wrote, and that may hold a row matching <paramref name="filter"/>.</summary>
    private async ValueTask<List<DataFile>> DataEntriesAsync(
        HashSet<string> operations, ManifestEntryStatus status, Predicate filter, CancellationToken ct)
    {
        var result = new List<DataFile>();
        if (_parent is null)
            return result;

        var history = await HistoryAsync(operations, ManifestContent.Data, ct).ConfigureAwait(false);
        var rowFilter = new RowFilter(_current, filter);
        foreach (var (snapshot, manifest) in history.Manifests)
        {
            if (!rowFilter.MayMatch(manifest))
                continue;
            foreach (var entry in await ReadAsync(snapshot, manifest, rowFilter, ct).ConfigureAwait(false))
            {
                // An entry this snapshot wrote, not one it carried from an earlier manifest.
                if (entry.Status != status || entry.SnapshotId is not { } id || !history.SnapshotIds.Contains(id))
                    continue;
                if (rowFilter.MayMatch(new TrackedFile(entry.DataFile, manifest.PartitionSpecId, entry.SequenceNumber ?? 0)))
                    result.Add(entry.DataFile);
            }
        }
        return result;
    }

    private async ValueTask<List<ManifestEntry>> ReadAsync(
        Snapshot snapshot, ManifestListEntry manifest, RowFilter? filter, CancellationToken ct) =>
        await ManifestIO.ReadSnapshotManifestAsync(_fs, _current, snapshot, manifest, filter?.Schema, ct).ConfigureAwait(false);

    /// <summary>
    /// Java's <c>validationHistory</c>: the snapshots between the branch head and the starting snapshot (the head
    /// included, the start not), the ids of those with one of <paramref name="operations"/>, and the manifests of
    /// <paramref name="content"/> each of those added.
    /// </summary>
    /// <exception cref="CommitValidationException">The walk does not reach the starting snapshot.</exception>
    private async ValueTask<(List<(Snapshot Snapshot, ManifestListEntry Manifest)> Manifests, HashSet<long> SnapshotIds)> HistoryAsync(
        HashSet<string> operations, ManifestContent content, CancellationToken ct)
    {
        var manifests = new List<(Snapshot, ManifestListEntry)>();
        var ids = new HashSet<long>();
        Snapshot? last = null;
        for (var snapshot = _parent;
             snapshot is not null && snapshot.SnapshotId != _startingSnapshotId;
             snapshot = snapshot.ParentSnapshotId is { } parentId
                 ? _current.Snapshots.FirstOrDefault(s => s.SnapshotId == parentId)
                 : null)
        {
            last = snapshot;
            if (!snapshot.Summary.TryGetValue("operation", out var operation) || !operations.Contains(operation))
                continue;
            ids.Add(snapshot.SnapshotId);
            var list = await ManifestIO.ReadSnapshotManifestListAsync(_fs, _current, snapshot, ct).ConfigureAwait(false);
            foreach (var manifest in list)
            {
                if (manifest.Content == content && manifest.AddedSnapshotId == snapshot.SnapshotId)
                    manifests.Add((snapshot, manifest));
            }
        }

        if (last is not null && last.ParentSnapshotId != _startingSnapshotId)
            throw new CommitValidationException(
                $"Cannot determine history between starting snapshot {Format(_startingSnapshotId)} and the last known " +
                $"ancestor {Format(last.SnapshotId)}: a snapshot in between has expired, or the starting snapshot is " +
                "not an ancestor of the branch.");
        return (manifests, ids);
    }

    private static string Format(long? id) => id?.ToString(CultureInfo.InvariantCulture) ?? "null";

    private static string Paths(IReadOnlyList<DataFile> files) =>
        "[" + string.Join(", ", files.Take(5).Select(f => f.FilePath)) + (files.Count > 5 ? $", and {files.Count - 5} more" : "") + "]";
}
