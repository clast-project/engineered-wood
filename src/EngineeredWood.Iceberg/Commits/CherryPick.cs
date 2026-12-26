// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Applies one snapshot's changes to <c>main</c>, as Iceberg Java 1.12's <c>CherryPickOperation</c>
/// (<c>ManageSnapshots.cherrypick</c>) does: typically to publish a snapshot staged by write-audit-publish, or one
/// left off <c>main</c> by a rollback. What happens depends on the snapshot picked:</para>
/// <list type="bullet">
///   <item><b>Fast-forward.</b> When its parent is <c>main</c>'s head (or both are empty), <c>main</c> simply moves to
///   it. No snapshot is added, and nothing is written.</item>
///   <item><b>An <c>append</c>.</b> Otherwise its added data files are committed again, as a new <c>append</c> snapshot
///   on <c>main</c>'s head, through Java's merging producer: so only that snapshot's changes come across, never what
///   its own parent held. The files take new row ids and the new snapshot's sequence number.</item>
///   <item><b>A dynamic partition overwrite</b> (an <c>overwrite</c> whose summary has <c>replace-partitions=true</c>,
///   as Spark's <c>INSERT OVERWRITE</c> writes it). Its added data files are committed again and the data files it
///   removed are removed, as a new <c>overwrite</c> snapshot. Its parent must be an ancestor of <c>main</c> (or it must
///   have none), every file it removed must still be in the table, and no snapshot since its parent may have added a
///   data file to a partition it replaced.</item>
///   <item><b>Anything else</b> can only be fast-forwarded, and is otherwise refused.</item>
/// </list>
/// <para>A snapshot that is already an ancestor of <c>main</c>, or was already picked to make one (an ancestor's
/// <c>source-snapshot-id</c> names it), is refused, and so is a write-audit-publish snapshot whose <c>wap.id</c> an
/// ancestor of <c>main</c> has already staged or published. Every refusal is a
/// <see cref="CommitValidationException"/> with Java's message, which a retry cannot fix.</para>
/// <para>A new snapshot's summary is computed as every commit's is, totals continuing from <c>main</c>'s head, plus
/// <c>source-snapshot-id</c> (the snapshot picked) and, when that one has a <c>wap.id</c>,
/// <c>published-wap-id</c>. Nothing is copied from the picked snapshot's summary. Its operation is the picked
/// snapshot's. Each attempt decides afresh: a retry after a concurrent commit may fast-forward where the first attempt
/// could not, or the reverse.</para>
/// </summary>
/// <example>
/// <code>
/// var table = await new CherryPick(resolver, stagedSnapshotId).CommitAsync(catalog, identifier);
/// </code>
/// </example>
public sealed class CherryPick : SnapshotProducer
{
    // Java's SnapshotSummary keys.
    internal const string SourceSnapshotIdKey = "source-snapshot-id";
    internal const string PublishedWapIdKey = "published-wap-id";
    internal const string StagedWapIdKey = "wap.id";
    internal const string ReplacePartitionsKey = "replace-partitions";
    // What this library's cherry-pick recorded before 0.5.0, when it published the picked snapshot's whole table.
    internal const string LegacyCherryPickSnapshotIdKey = "cherry-pick-snapshot-id";

    private readonly long _sourceId;
    private readonly List<DataFile> _added = [];
    private readonly List<DataFile> _removed = [];
    private readonly Dictionary<string, string> _summary = new(StringComparer.Ordinal);
    // The schema the picked files were typed by: null until they are read.
    private int? _filesSchemaId;
    private string _operation = "append";

    /// <summary>Creates a cherry-pick of snapshot <paramref name="snapshotId"/> onto <c>main</c>, reading and writing
    /// manifests through <paramref name="resolver"/>.</summary>
    public CherryPick(StorageResolver resolver, long snapshotId) : base(resolver)
    {
        _sourceId = snapshotId;
    }

    /// <summary>The snapshot whose changes this cherry-pick applies.</summary>
    public long SourceSnapshotId => _sourceId;

    private protected override string Operation => _operation;
    private protected override bool IsMerging => true;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _added;

    /// <summary>The files are committed as they are: readers judge their UUID bounds by the source snapshot too.</summary>
    private protected override bool DropsUnknownUuidBounds => false;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => [];
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;
    private protected override IReadOnlyDictionary<string, string>? ChangeSummaryProperties => _summary;

    /// <summary>
    /// Commits the new snapshot, when one is needed, under <paramref name="snapshotId"/> instead of a random id. An
    /// attempt is refused with <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// A fast-forward adds no snapshot and ignores it.
    /// </summary>
    public CherryPick UseSnapshotId(long snapshotId)
    {
        SetSnapshotId(snapshotId);
        return this;
    }

    // What the cherry-pick holds comes from the table, attempt by attempt.
    private protected override void ValidateInputs()
    {
    }

    private protected override async ValueTask<TableMetadata?> PrepareAttemptAsync(TableMetadata current, CancellationToken ct)
    {
        var snapshots = current.Snapshots.ToDictionary(s => s.SnapshotId);
        if (!snapshots.TryGetValue(_sourceId, out var source))
            throw new CommitValidationException($"Cannot cherry-pick unknown snapshot ID: {Format(_sourceId)}");
        var main = current.CurrentSnapshotOrNull();
        var ancestors = Ancestors(snapshots, main);
        var ancestorIds = new HashSet<long>(ancestors.Select(s => s.SnapshotId));
        bool fastForward = main is not null
            ? source.ParentSnapshotId == main.SnapshotId
            : source.ParentSnapshotId is null;

        source.Summary.TryGetValue("operation", out var operation);
        bool append = string.Equals(operation, "append", StringComparison.Ordinal);
        bool dynamicOverwrite = string.Equals(operation, "overwrite", StringComparison.Ordinal)
            && source.Summary.TryGetValue(ReplacePartitionsKey, out var replace)
            && string.Equals(replace, "true", StringComparison.OrdinalIgnoreCase);
        if (!append && !dynamicOverwrite)
        {
            if (!fastForward)
                throw new CommitValidationException(
                    $"Cannot cherry-pick snapshot {Format(_sourceId)}: not append, dynamic overwrite, or fast-forward");
            return FastForward(current, source);
        }

        // An overwrite can be checked against what has changed since its parent only from an ancestor of main.
        if (dynamicOverwrite && source.ParentSnapshotId is { } overwriteParent && !ancestorIds.Contains(overwriteParent))
            throw new CommitValidationException(
                $"Cannot cherry-pick overwrite not based on an ancestor of the current state: {Format(_sourceId)}");
        string? wapId = ThrowIfWapPublished(source, ancestors);
        if (fastForward)
            return FastForward(current, source);

        // Java's validate: a new snapshot must not publish what main already holds. Behind expired history, the source
        // could be an ancestor this check cannot see: a snapshot no newer than the oldest one main still reaches is
        // refused rather than picked again on top of itself.
        if (ancestorIds.Contains(_sourceId))
            throw new CommitValidationException($"Cannot cherrypick snapshot {Format(_sourceId)}: already an ancestor");
        if (ancestors.Count > 0 && ancestors[^1] is { ParentSnapshotId: { } expired } oldest && !IsNewerThan(source, oldest))
            throw new CommitValidationException(
                $"Cannot cherry-pick snapshot {Format(_sourceId)}: main's history before snapshot " +
                $"{Format(oldest.SnapshotId)} has been expired (its parent {Format(expired)} is gone), so whether it is " +
                "already an ancestor cannot be checked");
        string sourceIdText = Format(_sourceId);
        foreach (var ancestor in ancestors)
        {
            // Before 0.5.0 this library recorded a pick under its own key.
            if ((ancestor.Summary.TryGetValue(SourceSnapshotIdKey, out var picked)
                 && string.Equals(picked, sourceIdText, StringComparison.Ordinal))
                || (ancestor.Summary.TryGetValue(LegacyCherryPickSnapshotIdKey, out var legacy)
                    && string.Equals(legacy, sourceIdText, StringComparison.Ordinal)))
                throw new CommitValidationException(
                    $"Cannot cherrypick snapshot {sourceIdText}: already picked to create ancestor {Format(ancestor.SnapshotId)}");
        }

        // The picked snapshot never changes, but its partition values and bounds are typed by the table's current
        // schema: they are read by the first attempt that needs them, and again after a concurrent schema change (an
        // int partition column promoted to long, say), so the files fit the table they are committed to.
        if (_filesSchemaId != current.CurrentSchemaId)
        {
            await LoadChangesAsync(current, source, dynamicOverwrite, ct).ConfigureAwait(false);
            _filesSchemaId = current.CurrentSchemaId;
        }
        if (dynamicOverwrite && main is not null)
            await ThrowIfReplacedPartitionsChangedAsync(current, ancestors, source.ParentSnapshotId, ct).ConfigureAwait(false);

        _operation = operation!;
        _summary.Clear();
        if (wapId is not null)
            _summary[PublishedWapIdKey] = wapId;
        _summary[SourceSnapshotIdKey] = sourceIdText;
        return null;
    }

    /// <summary>Moves <c>main</c> to <paramref name="source"/>, keeping its retention, as Java's commit sets a branch to
    /// a snapshot the table already holds.</summary>
    private static TableMetadata FastForward(TableMetadata current, Snapshot source) =>
        TimeTravel.SetMain(current, source.SnapshotId, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

    /// <summary>
    /// Java's <c>WapUtil.validateWapPublish</c>: refuses a snapshot staged under a <c>wap.id</c> that an ancestor of
    /// <c>main</c> has staged or published already, and returns its id (null for none).
    /// </summary>
    private static string? ThrowIfWapPublished(Snapshot source, List<Snapshot> ancestors)
    {
        source.Summary.TryGetValue(StagedWapIdKey, out var wapId);
        if (string.IsNullOrEmpty(wapId))
            return wapId;
        foreach (var ancestor in ancestors)
        {
            var summary = ancestor.Summary;
            if ((summary.TryGetValue(StagedWapIdKey, out var staged) && string.Equals(staged, wapId, StringComparison.Ordinal))
                || (summary.TryGetValue(PublishedWapIdKey, out var published) && string.Equals(published, wapId, StringComparison.Ordinal)))
                throw new CommitValidationException(
                    $"Duplicate request to cherry pick wap id that was published already: {wapId}");
        }
        return wapId;
    }

    /// <summary>
    /// Reads what <paramref name="source"/> changed, as Java's <c>SnapshotChanges</c> does: the ADDED data files of the
    /// data manifests it created, and for a dynamic overwrite the DELETED ones too. Delete files are not picked. The
    /// files replace those read before only once every manifest has been read, so a read that fails partway leaves
    /// nothing for a retry to add a second time. Reads bypass the producer's manifest cache, whose entries keep the
    /// types of the schema they were read under.
    /// </summary>
    private async ValueTask LoadChangesAsync(TableMetadata current, Snapshot source, bool withRemovals, CancellationToken ct)
    {
        var added = new List<DataFile>();
        var removed = new List<DataFile>();
        var columnTypes = ManifestValues.BoundColumnTypes(current.Schemas.First(s => s.SchemaId == current.CurrentSchemaId));
        var manifests = await ManifestIO.ReadSnapshotManifestListAsync(FileSystem, current, source, ct).ConfigureAwait(false);
        foreach (var manifest in manifests)
        {
            if (manifest.Content != ManifestContent.Data || manifest.AddedSnapshotId != source.SnapshotId)
                continue;

            // The picked files are written into a manifest of the new snapshot, so a field the codec does not model
            // would be silently dropped from them, as in any rewrite.
            var decoded = await ManifestIO.ReadSnapshotManifestDecodedAsync(FileSystem, current, source, manifest, ct)
                .ConfigureAwait(false);
            if (decoded.UnmodelledFields.Count > 0)
                throw new NotSupportedException(
                    $"Cannot cherry-pick snapshot {Format(source.SnapshotId)}: its manifest '{manifest.ManifestPath}' " +
                    $"holds fields this library does not model ({string.Join(", ", decoded.UnmodelledFields)}), and " +
                    "copying its files would drop them.");
            foreach (var entry in ManifestCodec.Inherit(decoded, manifest))
            {
                var file = ManifestValues.WithDecodedBounds(entry.DataFile, columnTypes);
                if (file.SpecId is null)
                    file = file with { SpecId = manifest.PartitionSpecId };
                if (entry.Status == ManifestEntryStatus.Added)
                    added.Add(file);
                else if (entry.Status == ManifestEntryStatus.Deleted && withRemovals)
                    removed.Add(file);
            }
        }
        _added.Clear();
        _added.AddRange(added);
        _removed.Clear();
        _removed.AddRange(removed);
    }

    /// <summary>
    /// Java's <c>validateReplacedPartitions</c>: refuses when a snapshot between <paramref name="parentId"/> (not
    /// included; the whole history when null) and main, given by its <paramref name="ancestors"/>, added a data file
    /// to a partition the picked overwrite replaces, which publishing it would silently drop.
    /// </summary>
    private async ValueTask ThrowIfReplacedPartitionsChangedAsync(
        TableMetadata current, List<Snapshot> ancestors, long? parentId, CancellationToken ct)
    {
        var replaced = new HashSet<(int, PartitionData)>(
            _added.Select(f => (f.SpecId!.Value, f.Partition ?? PartitionData.Empty)));
        if (replaced.Count == 0)
            return;

        // An overwrite with a parent was refused unless main reaches it. One without a parent is checked against the
        // whole history, which expired snapshots leave incomplete.
        if (parentId is null && ancestors[^1].ParentSnapshotId is { } expired)
            throw new CommitValidationException(
                $"Cannot cherry-pick replace partitions from snapshot {Format(_sourceId)}: it has no parent, and main's " +
                $"history before snapshot {Format(ancestors[^1].SnapshotId)} has been expired (its parent " +
                $"{Format(expired)} is gone), so what main added to the partitions it replaces cannot be checked");
        foreach (var snapshot in ancestors)
        {
            if (snapshot.SnapshotId == parentId)
                break;
            var manifests = await ManifestIO.ReadSnapshotManifestListAsync(FileSystem, current, snapshot, ct).ConfigureAwait(false);
            foreach (var manifest in manifests)
            {
                if (manifest.Content != ManifestContent.Data || manifest.AddedSnapshotId != snapshot.SnapshotId)
                    continue;
                foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(FileSystem, current, snapshot, manifest, ct).ConfigureAwait(false))
                {
                    var partition = entry.DataFile.Partition ?? PartitionData.Empty;
                    if (entry.Status == ManifestEntryStatus.Added
                        && replaced.Contains((entry.DataFile.SpecId ?? manifest.PartitionSpecId, partition)))
                        throw new CommitValidationException(
                            $"Cannot cherry-pick replace partitions with changed partition: {partition}");
                }
            }
        }
    }

    /// <summary><paramref name="head"/> and its ancestors the table still holds, newest first.</summary>
    private static List<Snapshot> Ancestors(Dictionary<long, Snapshot> snapshots, Snapshot? head)
    {
        var ancestors = new List<Snapshot>();
        for (var snapshot = head;
             snapshot is not null;
             snapshot = snapshot.ParentSnapshotId is { } id && snapshots.TryGetValue(id, out var parent) ? parent : null)
            ancestors.Add(snapshot);
        return ancestors;
    }

    /// <summary>
    /// Whether <paramref name="snapshot"/> was made after <paramref name="other"/>, so cannot be its ancestor: by
    /// sequence number, or in a v1 table, which has none, by timestamp.
    /// </summary>
    private static bool IsNewerThan(Snapshot snapshot, Snapshot other) =>
        snapshot.SequenceNumber > 0 || other.SequenceNumber > 0
            ? snapshot.SequenceNumber > other.SequenceNumber
            : snapshot.TimestampMs > other.TimestampMs;

    private static string Format(long id) => id.ToString(CultureInfo.InvariantCulture);
}
