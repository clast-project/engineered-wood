// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// Which files an expiration deletes once its commit has landed, as Iceberg Java's <c>RemoveSnapshots.CleanupLevel</c>.
/// </summary>
public enum ExpireCleanupLevel
{
    /// <summary>Delete nothing: only the metadata changes.</summary>
    None,

    /// <summary>Delete the manifest lists, manifests and statistics files no kept snapshot reaches, but no data or
    /// delete files.</summary>
    MetadataOnly,

    /// <summary>Delete every file no kept snapshot reaches: also the data and delete files (Puffin deletion vectors
    /// among them) that only expired snapshots list. The default.</summary>
    All,
}

/// <summary>
/// <para>Expires snapshots as Iceberg Java's <c>RemoveSnapshots</c> (1.12) does, and deletes the files no kept snapshot
/// reaches.</para>
/// <para>What is kept:</para>
/// <list type="bullet">
/// <item><c>main</c>. Every other branch and tag whose snapshot is no older than the ref's <c>max-ref-age-ms</c>, or
/// else the table's <c>history.expire.max-ref-age-ms</c> (forever by default); other refs are removed, as are refs to a
/// snapshot that does not exist. Each kept ref's snapshot.</item>
/// <item>Along each kept branch's ancestry, snapshots while fewer than its minimum are kept or while they are no older
/// than its cutoff; the walk stops at the first that is neither. The minimum is the branch's
/// <c>min-snapshots-to-keep</c>, else <see cref="RetainLast"/>, else <c>history.expire.min-snapshots-to-keep</c> (1).
/// The cutoff is now minus the branch's <c>max-snapshot-age-ms</c>, else <see cref="ExpireOlderThan"/>, else now minus
/// <c>history.expire.max-snapshot-age-ms</c> (5 days). A ref's own settings win: the builder's only replace the table's
/// defaults.</item>
/// <item>A snapshot on no kept branch's ancestry and at no kept tag, if it is no older than the default cutoff.</item>
/// </list>
/// <para>Every other snapshot expires, and so does each one <see cref="ExpireSnapshotId"/> names, whatever the rules
/// above say, unless a kept ref points at it. With no calls at all the table's defaults still apply.</para>
/// <para>A table whose <c>gc.enabled</c> is set but not <c>true</c> is refused: its files may be another table's.</para>
/// <para>Deliberately stricter than Java: files outside the table's location, and outside the directory the table's
/// <c>write.metadata.path</c> names, are never deleted, file references are
/// compared as locations (not strings), a statistics file a kept snapshot still reaches as a deletion vector's Puffin
/// file is kept, and a kept snapshot's manifest list that cannot be read, or a kept manifest that cannot be read when
/// the cleanup needs its entries, fails the expiration before anything is committed. An expired snapshot's manifest
/// list or manifest that cannot be read is skipped, as in Java, and reported in <see cref="ExpirePlan.UnreadFiles"/>.</para>
/// </summary>
public sealed class ExpireSnapshots
{
    /// <summary>The table property giving the default age past which snapshots expire, in milliseconds.</summary>
    public const string MaxSnapshotAgeMsProperty = "history.expire.max-snapshot-age-ms";

    /// <summary>The table property giving the default number of snapshots each branch keeps.</summary>
    public const string MinSnapshotsToKeepProperty = "history.expire.min-snapshots-to-keep";

    /// <summary>The table property giving the default age past which a branch or tag (not <c>main</c>) is removed, in
    /// milliseconds.</summary>
    public const string MaxRefAgeMsProperty = "history.expire.max-ref-age-ms";

    /// <summary>The table property that, set to <c>false</c>, forbids expiring snapshots and removing orphan files.</summary>
    public const string GcEnabledProperty = "gc.enabled";

    /// <summary>Iceberg Java's default for <see cref="MaxSnapshotAgeMsProperty"/>: 5 days.</summary>
    public const long DefaultMaxSnapshotAgeMs = 432_000_000;

    /// <summary>Iceberg Java's default for <see cref="MinSnapshotsToKeepProperty"/>.</summary>
    public const int DefaultMinSnapshotsToKeep = 1;

    /// <summary>The number of deletes run at once after the commit.</summary>
    private const int DeleteParallelism = 16;

    private readonly StorageResolver? _resolver;
    private long? _expireOlderThan;
    private int? _retainLast;
    private readonly HashSet<long> _idsToExpire = [];
    private ExpireCleanupLevel _cleanupLevel = ExpireCleanupLevel.All;
    private bool _cleanExpiredMetadata;

    /// <summary>Creates an expiration.</summary>
    /// <param name="resolver">Resolves the table's file locations, to read its manifests and delete its files. Optional:
    /// <c>CommitAsync</c> falls back to the loaded table's (or the <see cref="FileSystemTables"/>'s) resolver.</param>
    public ExpireSnapshots(StorageResolver? resolver = null)
    {
        _resolver = resolver;
    }

    /// <summary>
    /// Expires the snapshots older than <paramref name="timestampMs"/>, in place of the table's
    /// <c>history.expire.max-snapshot-age-ms</c>, on each branch that sets no <c>max-snapshot-age-ms</c> of its own and
    /// among the snapshots no branch or tag reaches.
    /// </summary>
    public ExpireSnapshots ExpireOlderThan(long timestampMs)
    {
        _expireOlderThan = timestampMs;
        return this;
    }

    /// <summary>
    /// Expires a snapshot, whatever the age and count rules say. Refused (when the expiration runs) if a kept branch or
    /// tag points at it. An id the table does not hold is ignored.
    /// </summary>
    public ExpireSnapshots ExpireSnapshotId(long snapshotId)
    {
        _idsToExpire.Add(snapshotId);
        return this;
    }

    /// <summary>
    /// Keeps at least the newest <paramref name="count"/> snapshots of each branch's ancestry, in place of the table's
    /// <c>history.expire.min-snapshots-to-keep</c>, on each branch that sets no <c>min-snapshots-to-keep</c> of its own.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="count"/> is less than 1.</exception>
    public ExpireSnapshots RetainLast(int count)
    {
        if (count < 1)
            throw new ArgumentOutOfRangeException(
                nameof(count), count, $"Number of snapshots to retain must be at least 1, cannot be: {count}");
        _retainLast = count;
        return this;
    }

    /// <summary>Which files to delete once the expiration is committed; <see cref="ExpireCleanupLevel.All"/> by
    /// default.</summary>
    public ExpireSnapshots CleanupLevel(ExpireCleanupLevel level)
    {
        if (level is < ExpireCleanupLevel.None or > ExpireCleanupLevel.All)
            throw new ArgumentOutOfRangeException(nameof(level), level, "Invalid cleanup level.");
        _cleanupLevel = level;
        return this;
    }

    /// <summary>
    /// Also removes the partition specs and schemas no kept snapshot uses, keeping the default spec and the current
    /// schema, as Iceberg Java's <c>cleanExpiredMetadata(true)</c>. Off by default.
    /// </summary>
    public ExpireSnapshots CleanExpiredMetadata(bool clean = true)
    {
        _cleanExpiredMetadata = clean;
        return this;
    }

    /// <summary>
    /// <para>Plans the expiration and deletes nothing: the caller commits <see cref="ExpirePlan.Metadata"/>, and only
    /// once that commit has landed deletes <see cref="ExpirePlan.Files"/>. <c>CommitAsync</c> does both.</para>
    /// <para>The files are those no kept snapshot reaches, under the table's location or its <c>write.metadata.path</c>,
    /// at the cleanup level: the
    /// expired snapshots' manifest lists, manifests and statistics files, and (at <see cref="ExpireCleanupLevel.All"/>)
    /// the data and delete files only their manifests list as live, as Iceberg Java's <c>ReachableFileCleanup</c>
    /// finds them. A file outside both is listed in <see cref="ExpirePlan.FilesOutsideTable"/>
    /// instead: it may be another table's.</para>
    /// <para>Without a resolver no manifest is read: the plan lists only the expired manifest lists, and
    /// <see cref="CleanExpiredMetadata"/> keeps every partition spec.</para>
    /// </summary>
    /// <exception cref="InvalidOperationException">The table's <c>gc.enabled</c> is set but not <c>true</c>.</exception>
    /// <exception cref="ArgumentException">A snapshot given to <see cref="ExpireSnapshotId"/> is the snapshot of a kept
    /// branch or tag.</exception>
    public async ValueTask<ExpirePlan> PlanAsync(
        TableMetadata metadata, StorageResolver? resolver = null, CancellationToken ct = default)
    {
        if (metadata is null) throw new ArgumentNullException(nameof(metadata));
        resolver ??= _resolver;
        ITableFileSystem? fs = resolver is null ? null : new LocationFileSystem(resolver);
        return await PlanCoreAsync(metadata, fs, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// <para>Expires the table's snapshots and commits the change, then deletes the files no kept snapshot reaches (see
    /// <see cref="PlanAsync"/>). When another writer commits first, the expiration is planned again from the newer
    /// metadata and retried, up to the table's <c>commit.retry.*</c> limits, as Iceberg Java's is. Over a catalog
    /// that applies the commit as updates (REST), the commit also requires every ref the attempt was planned from to be
    /// at the same snapshot, which Java's does not: a rollback onto an expiring snapshot that lands after the plan fails
    /// the commit rather than losing the ref. Not covered there, as no REST requirement can check them: a ref created
    /// under a new name since the plan; a change to retention alone (a ref's age or count limits, or the table's
    /// <c>history.expire.*</c> properties); and a branch replaced by a tag at the same snapshot, or the reverse.</para>
    /// <para>Nothing is deleted before the commit lands. A file that cannot be deleted after it has landed is reported in
    /// <see cref="ExpireResult.FailedDeletes"/>, not thrown: the expiration has happened, and orphan-file removal can
    /// collect the file later. When nothing expires, nothing is committed.</para>
    /// </summary>
    /// <exception cref="InvalidOperationException">The table's <c>gc.enabled</c> is set but not <c>true</c>, or there is no resolver
    /// to read the table's files with.</exception>
    public Task<ExpireResult> CommitAsync(
        ICatalog catalog, TableIdentifier identifier, CommitRetryOptions? options = null, CancellationToken ct = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        return CommitCoreAsync(
            _resolver,
            token => catalog.LoadTableAsync(identifier, token),
            (update, token) => catalog.CommitWithRequirementsRetryAsync(identifier, update, options, token),
            ct);
    }

    /// <summary>
    /// Expires the snapshots of the table at <paramref name="location"/> and commits the change, as the catalog
    /// overload does.
    /// </summary>
    public Task<ExpireResult> CommitAsync(
        FileSystemTables tables, string location, CommitRetryOptions? options = null, CancellationToken ct = default)
    {
        if (tables is null) throw new ArgumentNullException(nameof(tables));
        return CommitCoreAsync(
            _resolver ?? tables.Resolver,
            token => tables.LoadTableAsync(location, token),
            (update, token) => tables.CommitWithRequirementsRetryAsync(location, update, options, token),
            ct);
    }

    internal async Task<ExpireResult> CommitCoreAsync(
        StorageResolver? resolver,
        Func<CancellationToken, Task<Table>> load,
        Func<Func<TableMetadata, CancellationToken, ValueTask<PendingCommit>>, CancellationToken, Task<Table>> commit,
        CancellationToken ct)
    {
        var table = await load(ct).ConfigureAwait(false);
        resolver ??= table.Resolver
            ?? throw new InvalidOperationException(
                "Expiring snapshots reads the table's manifests: give ExpireSnapshots a StorageResolver.");
        var fs = new LocationFileSystem(resolver);

        // Nothing to expire: nothing to commit, as Iceberg Java commits nothing when the metadata is unchanged. Decided
        // from the metadata alone, unless only the specs CleanExpiredMetadata drops could change, which takes the
        // kept snapshots' manifests to know.
        var retention = Retain(table.Metadata);
        if (!retention.Changes(table.Metadata))
        {
            if (!_cleanExpiredMetadata
                || !(await PlanCoreAsync(table.Metadata, fs, ct).ConfigureAwait(false)).Changed)
                return new ExpireResult(table, [], [], [], []);
        }

        // Each attempt plans from the metadata it commits on, so the files deleted are the landed attempt's. An attempt
        // that plans no change (another expiration got there first) commits nothing, as Java's commit of unchanged
        // metadata is none: committing it anyway would write a new metadata version that changes nothing.
        ExpirePlan? plan = null;
        Table committed;
        try
        {
            committed = await commit(
                async (current, token) =>
                {
                    plan = await PlanCoreAsync(current, fs, token).ConfigureAwait(false);
                    if (!plan.Changed)
                        throw new NothingToCommitException();
                    return new PendingCommit(plan.Metadata, RefsDecidedFrom(current));
                },
                ct).ConfigureAwait(false);
        }
        catch (NothingToCommitException)
        {
            return new ExpireResult(await load(ct).ConfigureAwait(false), [], [], [], []);
        }

        // A catalog that applies the removal as updates (REST) checks the table's UUID and its refs (RefsDecidedFrom),
        // not that nothing else changed, so the committed table can hold a snapshot another writer added that this plan
        // never saw (one no ref points at, or one on a ref created since). Whatever such a snapshot reaches stays,
        // and so does every statistics file the committed table names: a commit that changes only metadata can give a
        // kept snapshot the statistics file of an expired one, with no new snapshot to show for it.
        var committedStatistics = new HashSet<string>(
            (committed.Metadata.Statistics ?? []).Select(f => f.StatisticsPath)
                .Concat((committed.Metadata.PartitionStatistics ?? []).Select(f => f.StatisticsPath)),
            LocationComparer.Instance);
        IReadOnlyList<string> files = plan!.Files.Where(f => !committedStatistics.Contains(f)).ToList();
        var failed = new List<FailedDelete>();
        var planned = new HashSet<long>(plan.Metadata.Snapshots.Select(s => s.SnapshotId));
        var unseen = committed.Metadata.Snapshots.Where(s => !planned.Contains(s.SnapshotId)).ToList();
        if (unseen.Count > 0 && files.Count > 0)
        {
            try
            {
                var reached = await ReachedByAsync(fs, committed.Metadata, unseen, ct).ConfigureAwait(false);
                files = files.Where(f => !reached.Contains(f)).ToList();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // What the new snapshots reach is unknown, so nothing is deleted; orphan removal can collect it later.
                failed.AddRange(files.Select(f => new FailedDelete(f, ex)));
                files = [];
            }
        }

        failed.AddRange(await DeleteAllAsync(fs, files, ct).ConfigureAwait(false));
        var failedPaths = new HashSet<string>(failed.Select(f => f.Path), StringComparer.Ordinal);
        return new ExpireResult(
            committed, plan.ExpiredSnapshotIds, files.Where(f => !failedPaths.Contains(f)).ToList(), failed,
            plan.FilesOutsideTable)
        {
            UnreadFiles = plan.UnreadFiles,
        };
    }

    /// <summary>
    /// <para>The refs retention was decided from, as requirements: each ref of <paramref name="metadata"/> at its
    /// snapshot, and <c>main</c> as absent when the metadata lists no <c>main</c>. That includes a v1 table that lists no
    /// refs: retention implies <c>main</c> at its current snapshot, but a server checks a requirement against the refs the
    /// metadata lists, and Iceberg Java keeps an explicitly empty refs map empty.</para>
    /// <para>A catalog that applies the removal as updates (REST) otherwise checks only the table's UUID, as Iceberg
    /// Java's requirements for it are. A ref moved onto an expiring snapshot after the plan (a rollback) would then have
    /// its snapshot removed, and Java's metadata builder drops the ref left dangling, so <c>main</c> could be lost; a
    /// ref the plan dropped as aged out could have been moved to a newer snapshot. Asserting every ref makes such a
    /// commit fail and the expiration replan. Each requirement checks only the ref's snapshot id and presence. So three
    /// concurrent changes are not covered: a ref created under a new name after the plan; a change to a ref's
    /// retention settings that leaves it where it was; and a branch replaced by a tag at the same snapshot, or the
    /// reverse, which retention treats differently (a branch keeps ancestors, a tag only its snapshot).</para>
    /// </summary>
    internal static IReadOnlyList<TableRequirement> RefsDecidedFrom(TableMetadata metadata)
    {
        var requirements = new List<TableRequirement>();
        // As the server holds it: a v1 table that lists no refs has no main there, though retention implies one.
        if (!metadata.Refs.ContainsKey(SnapshotRefs.MainBranch))
            requirements.Add(new TableRequirement.AssertRefSnapshotId(SnapshotRefs.MainBranch, null));
        foreach (var r in metadata.Refs.OrderBy(r => r.Key, StringComparer.Ordinal))
            requirements.Add(new TableRequirement.AssertRefSnapshotId(r.Key, r.Value.SnapshotId));
        return requirements;
    }

    /// <summary>Ends a commit attempt that planned no change, before anything is committed.</summary>
    private sealed class NothingToCommitException : Exception;

    /// <summary>The manifest lists, manifests, live content files and statistics files <paramref name="snapshots"/>
    /// reach.</summary>
    private static async Task<HashSet<string>> ReachedByAsync(
        ITableFileSystem fs, TableMetadata metadata, List<Snapshot> snapshots, CancellationToken ct)
    {
        var reached = new HashSet<string>(LocationComparer.Instance);
        var ids = new HashSet<long>(snapshots.Select(s => s.SnapshotId));
        foreach (var f in (metadata.Statistics ?? []).Where(f => ids.Contains(f.SnapshotId)))
            reached.Add(f.StatisticsPath);
        foreach (var f in (metadata.PartitionStatistics ?? []).Where(f => ids.Contains(f.SnapshotId)))
            reached.Add(f.StatisticsPath);
        foreach (var snap in snapshots)
        {
            reached.Add(snap.ManifestList);
            foreach (var e in await ManifestIO.ReadSnapshotManifestListAsync(fs, metadata, snap, ct).ConfigureAwait(false))
            {
                if (!reached.Add(e.ManifestPath))
                    continue;
                foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snap, e, ct)
                    .ConfigureAwait(false))
                {
                    if (entry.Status != ManifestEntryStatus.Deleted)
                        reached.Add(entry.DataFile.FilePath);
                }
            }
        }
        return reached;
    }

    /// <summary>Deletes <paramref name="files"/>, a few at a time, returning those that could not be deleted.</summary>
    internal static async Task<List<FailedDelete>> DeleteAllAsync(
        ITableFileSystem fs, IReadOnlyList<string> files, CancellationToken ct)
    {
        // A fixed pool of workers taking the next file in turn, so the pending work stays bounded however many files
        // there are.
        var failed = new List<FailedDelete>();
        int next = -1;
        async Task WorkAsync()
        {
            int i;
            while ((i = Interlocked.Increment(ref next)) < files.Count)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    await fs.DeleteAsync(files[i], ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    lock (failed)
                        failed.Add(new FailedDelete(files[i], ex));
                }
            }
        }

        var workers = new Task[Math.Min(DeleteParallelism, files.Count)];
        for (int w = 0; w < workers.Length; w++)
            workers[w] = Task.Run(WorkAsync, ct);
        await Task.WhenAll(workers).ConfigureAwait(false);
        return failed;
    }

    /// <summary>Which snapshots and refs the retention rules keep: no file is read.</summary>
    private sealed record Retention(
        List<Snapshot> Expired, List<Snapshot> KeptSnapshots, HashSet<long> KeptIds,
        Dictionary<string, SnapshotRef> KeptRefs)
    {
        public bool Changes(TableMetadata metadata) => Expired.Count > 0 || KeptRefs.Count != metadata.Refs.Count;
    }

    private Retention Retain(TableMetadata metadata)
    {
        // Expiry rewrites the table's metadata and deletes its files, so it is a write: refuse an encrypted
        // table up front, whatever would be expired and whether or not a file system is given.
        metadata.ThrowIfNotWritable();
        ThrowIfGcDisabled(metadata, "Cannot expire snapshots");

        // Every history.expire.* property is read before ExpireOlderThan or RetainLast override it, as Java's
        // RemoveSnapshots constructor reads them, so an invalid value refuses the expiration either way.
        long now = OperationClock.Now.ToUnixTimeMilliseconds();
        long maxSnapshotAgeMs = LongProperty(metadata, MaxSnapshotAgeMsProperty, DefaultMaxSnapshotAgeMs);
        int minSnapshotsToKeep = IntProperty(metadata, MinSnapshotsToKeepProperty, DefaultMinSnapshotsToKeep);
        long defaultMaxRefAgeMs = LongProperty(metadata, MaxRefAgeMsProperty, long.MaxValue);
        long defaultExpireOlderThan = _expireOlderThan ?? now - maxSnapshotAgeMs;
        int defaultMinToKeep = _retainLast ?? minSnapshotsToKeep;

        var byId = new Dictionary<long, Snapshot>();
        foreach (var s in metadata.Snapshots)
            byId[s.SnapshotId] = s;

        // The refs that stay (Java's computeRetainedRefs). A v1 table may list no refs: its current snapshot is main's.
        var refs = metadata.Refs.ToDictionary(r => r.Key, r => r.Value, StringComparer.Ordinal);
        if (!refs.ContainsKey(SnapshotRefs.MainBranch) && metadata.CurrentSnapshotId is { } current && current >= 0)
            refs[SnapshotRefs.MainBranch] = SnapshotRef.Branch(current);
        var retainedRefs = new Dictionary<string, SnapshotRef>(StringComparer.Ordinal);
        foreach (var r in refs)
        {
            if (r.Key == SnapshotRefs.MainBranch)
            {
                retainedRefs.Add(r.Key, r.Value);
                continue;
            }
            if (!byId.TryGetValue(r.Value.SnapshotId, out var snapshot))
                continue; // a ref to a snapshot that does not exist goes
            if (now - snapshot.TimestampMs <= (r.Value.MaxRefAgeMs ?? defaultMaxRefAgeMs))
                retainedRefs.Add(r.Key, r.Value);
        }

        // Refuse to expire a kept ref's snapshot by id. An aged-out ref does not protect its snapshot.
        var refsBySnapshot = retainedRefs.GroupBy(r => r.Value.SnapshotId)
            .ToDictionary(g => g.Key, g => g.Select(r => r.Key).ToList());
        foreach (long id in _idsToExpire)
        {
            if (refsBySnapshot.TryGetValue(id, out var names))
                throw new ArgumentException($"Cannot expire {id}. Still referenced by refs: [{string.Join(", ", names)}]");
        }

        var retained = new HashSet<long>(refsBySnapshot.Keys);

        // Each kept branch's ancestry, by its own rules or the defaults (Java's computeBranchSnapshotsToRetain); the
        // snapshots any kept branch or tag reaches (unreferencedSnapshotsToRetain's referenced set).
        var referenced = new HashSet<long>();
        foreach (var r in retainedRefs.Values)
        {
            if (r.Type != SnapshotRefType.Branch)
            {
                referenced.Add(r.SnapshotId);
                continue;
            }
            long cutoff = r.MaxSnapshotAgeMs is { } maxAge ? now - maxAge : defaultExpireOlderThan;
            int minToKeep = r.MinSnapshotsToKeep ?? defaultMinToKeep;
            int kept = 0;
            bool walking = true;
            foreach (var ancestor in Ancestors(r.SnapshotId, byId))
            {
                referenced.Add(ancestor.SnapshotId);
                if (walking && (kept < minToKeep || ancestor.TimestampMs >= cutoff))
                {
                    retained.Add(ancestor.SnapshotId);
                    kept++;
                }
                else
                {
                    walking = false;
                }
            }
        }

        // Snapshots on no kept branch and at no kept tag, by the default cutoff alone.
        foreach (var s in metadata.Snapshots)
        {
            if (!referenced.Contains(s.SnapshotId) && s.TimestampMs >= defaultExpireOlderThan)
                retained.Add(s.SnapshotId);
        }

        var expired = metadata.Snapshots
            .Where(s => !retained.Contains(s.SnapshotId) || _idsToExpire.Contains(s.SnapshotId)).ToList();
        var expiredIds = new HashSet<long>(expired.Select(s => s.SnapshotId));
        var keptSnapshots = metadata.Snapshots.Where(s => !expiredIds.Contains(s.SnapshotId)).ToList();
        var keptIds = new HashSet<long>(keptSnapshots.Select(s => s.SnapshotId));

        // The refs to write: the kept ones still at a kept snapshot (a main this method supplied is not written).
        var keptRefs = metadata.Refs
            .Where(r => retainedRefs.ContainsKey(r.Key) && keptIds.Contains(r.Value.SnapshotId))
            .ToDictionary(r => r.Key, r => r.Value, StringComparer.Ordinal);
        return new Retention(expired, keptSnapshots, keptIds, keptRefs);
    }

    private async ValueTask<ExpirePlan> PlanCoreAsync(TableMetadata metadata, ITableFileSystem? fs, CancellationToken ct)
    {
        var (expired, keptSnapshots, keptIds, keptRefs) = Retain(metadata);

        // Files no kept snapshot reaches, and (cleanExpiredMetadata) the specs kept snapshots' manifests use.
        var (files, usedSpecs, unread) = await UnreachableFilesAsync(metadata, fs, expired, keptSnapshots, keptIds, ct)
            .ConfigureAwait(false);

        // Deletions, under the table's location or the directory write.metadata.path names (where the table's own
        // manifests and manifest lists go, #1172) only: a file elsewhere may be another table's.
        var outside = new List<string>();
        if (files.Count > 0 && StorageLocation.TryParse(metadata.Location, out var tableLocation))
        {
            var metadataPath = MetadataFileLocations.TryConfiguredDirectory(metadata);
            outside.AddRange(files.Where(file =>
                StorageLocation.TryParse(file, out var location) && !location!.IsUnder(tableLocation!)
                && (metadataPath is null || !location.IsUnder(metadataPath))));
            var outsideSet = new HashSet<string>(outside, StringComparer.Ordinal);
            files.RemoveAll(outsideSet.Contains);
        }

        var specs = metadata.PartitionSpecs;
        var schemas = metadata.Schemas;
        if (_cleanExpiredMetadata)
        {
            if (usedSpecs is not null)
            {
                usedSpecs.Add(metadata.DefaultSpecId);
                specs = specs.Where(s => usedSpecs.Contains(s.SpecId)).ToList();
            }
            var usedSchemas = new HashSet<int?>(keptSnapshots.Select(s => s.SchemaId)) { metadata.CurrentSchemaId };
            schemas = schemas.Where(s => usedSchemas.Contains(s.SchemaId)).ToList();
        }

        bool changed = expired.Count > 0 || keptRefs.Count != metadata.Refs.Count
            || specs.Count != metadata.PartitionSpecs.Count || schemas.Count != metadata.Schemas.Count;
        if (!changed)
            return new ExpirePlan(metadata, [], []);

        // As Java's TableMetadata.Builder trims the snapshot log when snapshots are removed: an entry for a removed
        // snapshot goes, and so does all history before it, which can no longer show what was current then.
        var keptSnapshotLog = metadata.SnapshotLog.ToList();
        if (expired.Count > 0)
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

        // A kept snapshot keeps its parent-snapshot-id even when the parent expires, as Iceberg Java keeps it: a commit
        // validated from the expired snapshot still sees that the history since then is complete (#1065). Statistics
        // computed for an expired snapshot go with it, as Java's RemoveSnapshots drops them.
        var updated = metadata with
        {
            Snapshots = keptSnapshots,
            SnapshotLog = keptSnapshotLog,
            Refs = keptRefs,
            PartitionSpecs = specs,
            Schemas = schemas,
            Statistics = metadata.Statistics?.Where(s => keptIds.Contains(s.SnapshotId)).ToList(),
            PartitionStatistics = metadata.PartitionStatistics?.Where(s => keptIds.Contains(s.SnapshotId)).ToList(),
            LastUpdatedMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };

        return new ExpirePlan(updated, files, outside)
        {
            ExpiredSnapshotIds = expired.Select(s => s.SnapshotId).ToList(),
            Changed = true,
            UnreadFiles = unread,
        };
    }

    /// <summary>
    /// The files only expired snapshots reach, at the cleanup level, each once; and, when expired metadata is to be
    /// cleaned and a file system is given, the partition specs the kept snapshots' manifests use.
    /// </summary>
    private async ValueTask<(List<string> Files, HashSet<int>? UsedSpecs, List<FailedRead> Unread)> UnreachableFilesAsync(
        TableMetadata metadata, ITableFileSystem? fs, List<Snapshot> expired, List<Snapshot> keptSnapshots,
        HashSet<long> keptIds, CancellationToken ct)
    {
        bool cleanFiles = _cleanupLevel != ExpireCleanupLevel.None && expired.Count > 0;
        bool contentFiles = _cleanupLevel == ExpireCleanupLevel.All;
        // The kept snapshots' live content files: at All to keep them, and at MetadataOnly too when an expired
        // statistics file is to go, which may be a Puffin file a kept deletion vector still lives in.
        bool readKeptContent = cleanFiles && (contentFiles
            || (metadata.Statistics ?? []).Any(f => !keptIds.Contains(f.SnapshotId))
            || (metadata.PartitionStatistics ?? []).Any(f => !keptIds.Contains(f.SnapshotId)));
        var files = new List<string>();
        var unread = new List<FailedRead>();
        HashSet<int>? usedSpecs = _cleanExpiredMetadata && metadata.PartitionSpecs.Count > 1 && fs is not null ? [] : null;
        if (!cleanFiles && usedSpecs is null)
            return (files, usedSpecs, unread);

        // Files are compared as locations, not strings: two snapshots can name one manifest in two spellings
        // (file:/t/m.avro and file:///t/m.avro, s3a:// and s3://).
        var keptManifestLists = new HashSet<string>(keptSnapshots.Select(s => s.ManifestList), LocationComparer.Instance);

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
            // A kept snapshot's manifest list must be readable: without it there is no knowing which manifests it
            // still needs, and deleting on that basis could remove them. (Java then deletes manifests but no data
            // files; EW refuses before committing anything.)
            foreach (var snap in keptSnapshots)
            {
                var entries = await ManifestIO.ReadSnapshotManifestListAsync(fs, metadata, snap, ct)
                    .ConfigureAwait(false);
                ManifestIO.ThrowIfEncryptedManifest(entries, snap, "its snapshots cannot be expired");
                foreach (var e in entries)
                {
                    usedSpecs?.Add(e.PartitionSpecId);
                    if (keptManifestPaths.Add(e.ManifestPath) && readKeptContent)
                    {
                        foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snap, e, ct)
                            .ConfigureAwait(false))
                        {
                            if (entry.Status != ManifestEntryStatus.Deleted)
                                keptContent.Add(entry.DataFile.FilePath);
                        }
                    }
                }
            }
        }

        if (!cleanFiles)
            return (files, usedSpecs, unread);

        // Files only expired snapshots reference, each once however many expired snapshots name it.
        var candidates = new HashSet<string>(LocationComparer.Instance);
        foreach (var snap in expired)
        {
            if (keptManifestLists.Contains(snap.ManifestList))
                continue;
            if (candidates.Add(snap.ManifestList))
                files.Add(snap.ManifestList);

            // A manifest list already gone (an earlier cleanup) names nothing left to delete.
            if (fs is null || !await fs.ExistsAsync(snap.ManifestList, ct).ConfigureAwait(false))
                continue;
            metadata.ThrowIfDataInaccessible(snap);
            // An expired manifest list or manifest that cannot be read is skipped, as Java's cleanup suppresses the
            // failure: the file itself still goes, and what it names is left for orphan removal. Only what a kept
            // snapshot reaches decides what is safe to delete, so the expiration need not fail for it. A deliberate
            // refusal (an encrypted manifest or data file) is not a failed read, and still refuses.
            List<ManifestListEntry> entries;
            try
            {
                entries = await ManifestIO.ReadManifestListAsync(fs, snap.ManifestList, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not UnsupportedTableFeatureException)
            {
                unread.Add(new FailedRead(snap.ManifestList, ex));
                continue;
            }
            ManifestIO.ThrowIfEncryptedManifest(entries, snap, "its snapshots cannot be expired");
            foreach (var e in entries)
            {
                if (keptManifestPaths.Contains(e.ManifestPath) || !candidates.Add(e.ManifestPath))
                    continue;
                files.Add(e.ManifestPath);
                if (!contentFiles || !await fs.ExistsAsync(e.ManifestPath, ct).ConfigureAwait(false))
                    continue;
                List<ManifestEntry> manifestEntries;
                try
                {
                    manifestEntries = await ManifestIO.ReadSnapshotManifestAsync(fs, metadata, snap, e, ct)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not UnsupportedTableFeatureException)
                {
                    unread.Add(new FailedRead(e.ManifestPath, ex));
                    continue;
                }
                foreach (var entry in manifestEntries)
                {
                    // Live entries only, as Java's readPaths: a file this manifest lists as deleted was live in an
                    // earlier manifest, and that one decides it.
                    if (entry.Status == ManifestEntryStatus.Deleted)
                        continue;
                    string file = entry.DataFile.FilePath;
                    if (!keptContent.Contains(file) && !keptStatistics.Contains(file) && candidates.Add(file))
                        files.Add(file);
                }
            }
        }

        // The statistics files of the expired snapshots (at every level that deletes, as Java's), unless a kept
        // snapshot still reaches the same file, as a statistics file or as a content file: one Puffin file may hold
        // both a snapshot's statistics and deletion vectors. Without a file system what kept snapshots reach is
        // unknown, so none is listed.
        if (fs is not null)
        {
            foreach (string file in (metadata.Statistics ?? []).Where(f => expiredIds(f.SnapshotId)).Select(f => f.StatisticsPath)
                .Concat((metadata.PartitionStatistics ?? []).Where(f => expiredIds(f.SnapshotId)).Select(f => f.StatisticsPath)))
            {
                if (!keptStatistics.Contains(file) && !keptContent.Contains(file) && candidates.Add(file))
                    files.Add(file);
            }
        }

        return (files, usedSpecs, unread);

        bool expiredIds(long id) => !keptIds.Contains(id);
    }

    /// <summary>Refuses a table whose <c>gc.enabled</c> is set to anything but <c>true</c> (in any case, untrimmed), as
    /// Iceberg Java's expiry and orphan removal do: its <c>PropertyUtil.propertyAsBoolean</c> is
    /// <c>Boolean.parseBoolean</c>, so a value such as <c>no</c> or <c>" true "</c> disables GC.</summary>
    internal static void ThrowIfGcDisabled(TableMetadata metadata, string what)
    {
        if (metadata.Properties.TryGetValue(GcEnabledProperty, out string? gc)
            && !string.Equals(gc, "true", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException($"{what}: GC is disabled (deleting files may corrupt other tables)");
    }

    private static IEnumerable<Snapshot> Ancestors(long head, Dictionary<long, Snapshot> byId)
    {
        long? id = head;
        var seen = new HashSet<long>();
        while (id is { } current && byId.TryGetValue(current, out var snapshot) && seen.Add(current))
        {
            yield return snapshot;
            id = snapshot.ParentSnapshotId;
        }
    }

    // A value that is not a number of the property's type refuses the expiration, as Java's PropertyUtil.propertyAsLong
    // and propertyAsInt throw: falling back to a default (or wrapping an out-of-range int) would expire by a rule the
    // table does not state.
    private static long LongProperty(TableMetadata metadata, string name, long defaultValue) =>
        !metadata.Properties.TryGetValue(name, out string? value) ? defaultValue
        : long.TryParse(value.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long parsed) ? parsed
        : throw InvalidProperty(name, value, "long");

    private static int IntProperty(TableMetadata metadata, string name, int defaultValue) =>
        !metadata.Properties.TryGetValue(name, out string? value) ? defaultValue
        : int.TryParse(value.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsed) ? parsed
        : throw InvalidProperty(name, value, "int");

    private static InvalidOperationException InvalidProperty(string name, string value, string type) =>
        new($"Cannot expire snapshots: table property '{name}' is '{value}', which is not a valid {type}.");
}

/// <summary>
/// A planned snapshot expiration (<see cref="ExpireSnapshots.PlanAsync"/>): the metadata to commit, and the files to
/// delete once it is committed.
/// </summary>
/// <param name="Metadata">The table's metadata without the expired snapshots; unchanged when nothing expires.</param>
/// <param name="Files">The files no kept snapshot reaches, under the table's location.</param>
/// <param name="FilesOutsideTable">The files no kept snapshot reaches outside the table's location and its
/// <c>write.metadata.path</c>, which may be
/// another table's, and so are not to be deleted.</param>
public sealed record ExpirePlan(
    TableMetadata Metadata, IReadOnlyList<string> Files, IReadOnlyList<string> FilesOutsideTable)
{
    /// <summary>The snapshots that expire, in the order the table listed them.</summary>
    public IReadOnlyList<long> ExpiredSnapshotIds { get; init; } = [];

    /// <summary>Whether <see cref="Metadata"/> differs from the table's: a snapshot, ref, spec or schema goes.</summary>
    public bool Changed { get; init; }

    /// <summary>The expired snapshots' manifest lists and manifests that could not be read. Each is still deleted, but
    /// the files it names are not; orphan-file removal can collect them later.</summary>
    public IReadOnlyList<FailedRead> UnreadFiles { get; init; } = [];
}

/// <summary>
/// A committed snapshot expiration (<c>ExpireSnapshots.CommitAsync</c>).
/// </summary>
/// <param name="Table">The table as committed; as loaded when nothing expired.</param>
/// <param name="ExpiredSnapshotIds">The snapshots that expired.</param>
/// <param name="DeletedFiles">The files deleted after the commit.</param>
/// <param name="FailedDeletes">The files no kept snapshot reaches that could not be deleted. The expiration is committed
/// regardless; orphan-file removal can collect them later.</param>
/// <param name="FilesOutsideTable">The files no kept snapshot reaches outside the table's location and its
/// <c>write.metadata.path</c>, left in place
/// because they may be another table's.</param>
public sealed record ExpireResult(
    Table Table,
    IReadOnlyList<long> ExpiredSnapshotIds,
    IReadOnlyList<string> DeletedFiles,
    IReadOnlyList<FailedDelete> FailedDeletes,
    IReadOnlyList<string> FilesOutsideTable)
{
    /// <summary>The expired snapshots' manifest lists and manifests that could not be read (see
    /// <see cref="ExpirePlan.UnreadFiles"/>).</summary>
    public IReadOnlyList<FailedRead> UnreadFiles { get; init; } = [];
}

/// <summary>A file a maintenance operation could not read, and why.</summary>
/// <param name="Path">The file.</param>
/// <param name="Error">What the read threw.</param>
public sealed record FailedRead(string Path, Exception Error);

/// <summary>A file a maintenance operation could not delete, and why.</summary>
/// <param name="Path">The file.</param>
/// <param name="Error">What the delete threw.</param>
public sealed record FailedDelete(string Path, Exception Error);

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
