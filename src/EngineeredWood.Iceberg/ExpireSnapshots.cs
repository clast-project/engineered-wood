// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// Builds and executes a snapshot expiration policy, removing old snapshots and optionally
/// deleting their orphaned manifest files from storage.
/// </summary>
public sealed class ExpireSnapshots
{
    private long? _expireBefore;
    private int? _retainLast;
    private readonly HashSet<long> _idsToExpire = [];

    /// <summary>
    /// Marks snapshots older than the specified timestamp for expiration.
    /// </summary>
    public ExpireSnapshots ExpireOlderThan(long timestampMs)
    {
        _expireBefore = timestampMs;
        return this;
    }

    /// <summary>
    /// Marks a specific snapshot for expiration by its ID.
    /// </summary>
    public ExpireSnapshots ExpireSnapshotId(long snapshotId)
    {
        _idsToExpire.Add(snapshotId);
        return this;
    }

    /// <summary>
    /// Retains the most recent <paramref name="count"/> snapshots regardless of age.
    /// </summary>
    public ExpireSnapshots RetainLast(int count)
    {
        _retainLast = count;
        return this;
    }

    /// <summary>
    /// <para>Applies the expiration policy, returning updated metadata and the files no longer referenced.</para>
    /// <para>When a resolver is provided, those files are deleted from storage, but only those under the table's own
    /// location: a manifest the metadata names elsewhere (another table's, after a migration or a shallow copy)
    /// may still be another table's, so it is left in place and reported in
    /// <see cref="ExpireResult.FilesOutsideTable"/>, as Delta's VACUUM touches only files under its table.</para>
    /// </summary>
    public async ValueTask<ExpireResult> ApplyAsync(
        TableMetadata metadata, StorageResolver? resolver = null,
        CancellationToken ct = default)
    {
        ITableFileSystem? fs = resolver is null ? null : new LocationFileSystem(resolver);
        var (updated, files, outside) = await ExpireAsync(metadata, fs, contentFiles: false, ct).ConfigureAwait(false);
        if (fs is not null)
        {
            foreach (var file in files)
                await fs.DeleteAsync(file, ct).ConfigureAwait(false);
        }
        return new ExpireResult(updated, files) { FilesOutsideTable = outside };
    }

    /// <summary>
    /// <para>Plans the expiration and deletes nothing: the caller commits <see cref="ExpirePlan.Metadata"/>, and only
    /// once that commit has landed deletes <see cref="ExpirePlan.Files"/>. Deleting first, as
    /// <see cref="ApplyAsync"/> does, leaves a table whose commit then fails naming files that are gone.</para>
    /// <para>The files are those no kept snapshot reaches, under the table's location, as Iceberg Java's
    /// <c>cleanExpiredFiles(true)</c> reaches them: the expired snapshots' manifest lists and manifests, the data and
    /// delete files (Puffin deletion vectors among them) that only their manifests list, and their statistics files.
    /// The caller may delete fewer: delta-spark's UniForm converter deletes only those under <c>metadata/</c>.</para>
    /// </summary>
    public async ValueTask<ExpirePlan> PlanAsync(
        TableMetadata metadata, StorageResolver resolver, CancellationToken ct = default)
    {
        if (resolver is null) throw new ArgumentNullException(nameof(resolver));
        var (updated, files, outside) = await ExpireAsync(
            metadata, new LocationFileSystem(resolver), contentFiles: true, ct).ConfigureAwait(false);
        return new ExpirePlan(updated, files, outside);
    }

    private async ValueTask<(TableMetadata Metadata, List<string> Files, List<string> Outside)> ExpireAsync(
        TableMetadata metadata, ITableFileSystem? fs, bool contentFiles, CancellationToken ct)
    {
        // Expiry rewrites the table's metadata and deletes its files, so it is a write: refuse an encrypted
        // table up front, whatever would be expired and whether or not a file system is given.
        metadata.ThrowIfNotWritable();

        var allSnapshots = metadata.Snapshots.ToList();

        // Determine snapshots that must be retained
        var retained = new HashSet<long>();

        // Always keep the current snapshot
        if (metadata.CurrentSnapshotId is not null)
            retained.Add(metadata.CurrentSnapshotId.Value);

        // And each branch's and tag's, as Java's RemoveSnapshots keeps every ref it retains (this library ages no ref
        // out), refusing to expire one by id.
        var refs = metadata.Refs.ToDictionary(r => r.Key, r => r.Value);
        if (refs.Count == 0 && metadata.CurrentSnapshotId is { } current && current >= 0)
            refs[SnapshotRefs.MainBranch] = SnapshotRef.Branch(current);
        foreach (var group in refs.GroupBy(r => r.Value.SnapshotId))
        {
            if (_idsToExpire.Contains(group.Key))
                throw new ArgumentException(
                    $"Cannot expire {group.Key}. Still referenced by refs: [{string.Join(", ", group.Select(r => r.Key))}]");
            retained.Add(group.Key);
        }

        // Retain last N snapshots by timestamp
        if (_retainLast is not null)
        {
            // Sequence number breaks ties: snapshots committed within one clock tick
            // share a timestamp, and ordering by timestamp alone would retain the
            // oldest of such a group instead of the newest.
            foreach (var snap in allSnapshots
                .OrderByDescending(s => s.TimestampMs)
                .ThenByDescending(s => s.SequenceNumber)
                .Take(_retainLast.Value))
            {
                retained.Add(snap.SnapshotId);
            }
        }

        // Determine which snapshots to expire
        var expired = allSnapshots.Where(s =>
        {
            if (retained.Contains(s.SnapshotId))
                return false;

            if (_idsToExpire.Contains(s.SnapshotId))
                return true;

            if (_expireBefore is not null && s.TimestampMs < _expireBefore.Value)
                return true;

            return false;
        }).ToList();

        if (expired.Count == 0)
            return (metadata, [], []);

        var expiredIds = new HashSet<long>(expired.Select(s => s.SnapshotId));
        var keptSnapshots = allSnapshots.Where(s => !expiredIds.Contains(s.SnapshotId)).ToList();

        // Collect files referenced by kept snapshots. Files are compared as locations, not strings: two snapshots
        // can name one manifest in two spellings (file:/t/m.avro and file:///t/m.avro, s3a:// and s3://).
        var keptManifestLists = new HashSet<string>(keptSnapshots.Select(s => s.ManifestList), LocationComparer.Instance);

        // A kept snapshot keeps its parent-snapshot-id even when the parent expires, as Iceberg Java keeps it: a commit
        // validated from the expired snapshot still sees that the history since then is complete (#1065).
        var keptIds = new HashSet<long>(keptSnapshots.Select(s => s.SnapshotId));

        // The statistics files kept snapshots name. A content file that is also one of them stays too.
        var keptStatistics = new HashSet<string>(
            (metadata.Statistics ?? []).Where(f => keptIds.Contains(f.SnapshotId)).Select(f => f.StatisticsPath)
            .Concat((metadata.PartitionStatistics ?? []).Where(f => keptIds.Contains(f.SnapshotId)).Select(f => f.StatisticsPath)),
            LocationComparer.Instance);
        var keptManifestPaths = new HashSet<string>(LocationComparer.Instance);
        // The data and delete files a kept manifest lists as live. One it lists as deleted is no kept snapshot's to
        // read, as Java's ReachableFileCleanup reads only live entries (ManifestFiles.readPaths).
        var keptContent = new HashSet<string>(LocationComparer.Instance);

        if (fs is not null)
        {
            // A kept snapshot's manifest list must be readable: without it there is no knowing which
            // manifests it still needs, and deleting on that basis could remove them.
            foreach (var snap in keptSnapshots)
            {
                var entries = await ManifestIO.ReadSnapshotManifestListAsync(fs, metadata, snap, ct)
                    .ConfigureAwait(false);
                ManifestIO.ThrowIfEncryptedManifest(entries, snap, "its snapshots cannot be expired");
                foreach (var e in entries)
                {
                    if (keptManifestPaths.Add(e.ManifestPath) && contentFiles)
                    {
                        foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snap, e, ct)
                            .ConfigureAwait(false))
                        {
                            if (entry.Status != Manifest.ManifestEntryStatus.Deleted)
                                keptContent.Add(entry.DataFile.FilePath);
                        }
                    }
                }
            }
        }

        // Delete files only referenced by expired snapshots, each once however many expired snapshots name it.
        var deletedFiles = new List<string>();
        var candidates = new HashSet<string>(LocationComparer.Instance);

        foreach (var snap in expired)
        {
            if (!keptManifestLists.Contains(snap.ManifestList))
            {
                if (candidates.Add(snap.ManifestList))
                    deletedFiles.Add(snap.ManifestList);

                if (fs is not null && await fs.ExistsAsync(snap.ManifestList, ct).ConfigureAwait(false))
                {
                    metadata.ThrowIfDataInaccessible(snap);
                    var entries = await ManifestIO.ReadManifestListAsync(fs, snap.ManifestList, ct)
                        .ConfigureAwait(false);
                    ManifestIO.ThrowIfEncryptedManifest(entries, snap, "its snapshots cannot be expired");
                    foreach (var e in entries)
                    {
                        if (keptManifestPaths.Contains(e.ManifestPath) || !candidates.Add(e.ManifestPath))
                            continue;
                        deletedFiles.Add(e.ManifestPath);
                        if (!contentFiles)
                            continue;
                        foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snap, e, ct)
                            .ConfigureAwait(false))
                        {
                            string file = entry.DataFile.FilePath;
                            if (!keptContent.Contains(file) && !keptStatistics.Contains(file) && candidates.Add(file))
                                deletedFiles.Add(file);
                        }
                    }
                }
            }
        }

        if (contentFiles)
        {
            // The statistics files of the expired snapshots, unless a kept snapshot still reaches the same file, as a
            // statistics file or as a content file: one Puffin file may hold both a snapshot's statistics and
            // deletion vectors.
            foreach (string file in (metadata.Statistics ?? []).Where(f => expiredIds.Contains(f.SnapshotId)).Select(f => f.StatisticsPath)
                .Concat((metadata.PartitionStatistics ?? []).Where(f => expiredIds.Contains(f.SnapshotId)).Select(f => f.StatisticsPath)))
            {
                if (!keptStatistics.Contains(file) && !keptContent.Contains(file) && candidates.Add(file))
                    deletedFiles.Add(file);
            }
        }

        // Deletions, under the table's location only.
        var outside = new List<string>();
        if (fs is not null)
        {
            var tableLocation = StorageLocation.Parse(metadata.Location);
            outside.AddRange(deletedFiles.Where(file => !StorageLocation.Parse(file).IsUnder(tableLocation)));
            var outsideSet = new HashSet<string>(outside, StringComparer.Ordinal);
            deletedFiles.RemoveAll(outsideSet.Contains);
        }

        // As Java's TableMetadata.Builder trims the snapshot log when snapshots are removed: an entry for a removed
        // snapshot goes, and so does all history before it, which can no longer show what was current then.
        var keptSnapshotLog = metadata.SnapshotLog.ToList();
        if (keptSnapshots.Count != metadata.Snapshots.Count)
        {
            keptSnapshotLog.Clear();
            foreach (var entry in metadata.SnapshotLog)
            {
                if (keptIds.Contains(entry.SnapshotId))
                    keptSnapshotLog.Add(entry);
                else
                    keptSnapshotLog.Clear();
            }
        }

        // Statistics computed for an expired snapshot describe a snapshot that no longer exists, so their
        // entries go with it, as Java's RemoveSnapshots drops them. ApplyAsync leaves their files in place (the
        // Puffin- and statistics-aware cleanup is Phase 4, doc/iceberg-v3-plan.md, #957); PlanAsync lists them.
        var updatedMetadata = metadata with
        {
            Snapshots = keptSnapshots,
            SnapshotLog = keptSnapshotLog,
            Statistics = metadata.Statistics?.Where(s => keptIds.Contains(s.SnapshotId)).ToList(),
            PartitionStatistics = metadata.PartitionStatistics?.Where(s => keptIds.Contains(s.SnapshotId)).ToList(),
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };

        return (updatedMetadata, deletedFiles, outside);
    }
}

/// <summary>
/// A planned snapshot expiration (<see cref="ExpireSnapshots.PlanAsync"/>): the metadata to commit, and the files to
/// delete once it is committed.
/// </summary>
/// <param name="Metadata">The table's metadata without the expired snapshots; unchanged when none expire.</param>
/// <param name="Files">The files no kept snapshot reaches, under the table's location.</param>
/// <param name="FilesOutsideTable">The files no kept snapshot reaches outside the table's location, which may be
/// another table's, and so are not to be deleted.</param>
public sealed record ExpirePlan(
    TableMetadata Metadata, IReadOnlyList<string> Files, IReadOnlyList<string> FilesOutsideTable);

/// <summary>
/// The result of a snapshot expiration operation, containing the updated metadata and paths of deleted files
/// (without a resolver, the files that would be deleted).
/// </summary>
public sealed record ExpireResult(TableMetadata Metadata, IReadOnlyList<string> DeletedFiles)
{
    /// <summary>
    /// Files no longer referenced that lie outside the table's location, and so were left in place.
    /// </summary>
    public IReadOnlyList<string> FilesOutsideTable { get; init; } = [];
}

/// <summary>
/// Compares file references as storage locations, so one file named in two spellings is one file. A reference that
/// is not a location (a relative path in an old table) is compared as text.
/// </summary>
internal sealed class LocationComparer : IEqualityComparer<string>
{
    public static readonly LocationComparer Instance = new();

    public bool Equals(string? x, string? y)
    {
        if (x is null || y is null)
            return x is null && y is null;
        bool px = StorageLocation.TryParse(x, out var lx);
        bool py = StorageLocation.TryParse(y, out var ly);
        return px && py ? lx == ly : !px && !py && string.Equals(x, y, StringComparison.Ordinal);
    }

    public int GetHashCode(string obj) =>
        StorageLocation.TryParse(obj, out var location) ? location!.GetHashCode() : StringComparer.Ordinal.GetHashCode(obj);
}
