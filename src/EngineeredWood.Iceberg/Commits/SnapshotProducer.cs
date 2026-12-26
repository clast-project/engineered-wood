// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>The shared part of a change that commits a new snapshot: <see cref="AppendFiles"/>, <see cref="DeleteFiles"/>,
/// <see cref="OverwriteFiles"/>, <see cref="RewriteFiles"/>, <see cref="RewriteManifests"/>, <see cref="RowDelta"/> and <see cref="CherryPick"/>. It follows Iceberg Java's <c>SnapshotProducer</c>.</para>
///
/// <para><see cref="ApplyAsync"/> computes the new table metadata from the current one, and can run more than
/// once: <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/> calls it again after losing a race. Some
/// work is done once and reused by every attempt:</para>
/// <list type="bullet">
///   <item>the snapshot id;</item>
///   <item>the manifests of new files, whose ADDED entries inherit their sequence number and row ids;</item>
///   <item>each rewritten manifest, for as long as the manifest it replaces is still in the table;</item>
///   <item>each merged manifest, for as long as an attempt merges the same manifests (see <see cref="IsMerging"/>).</item>
/// </list>
/// <para>Each attempt recomputes the sequence number and the row lineage, and writes a new manifest list. A manifest is
/// written only once a manifest list names it, so a new manifest that a merge folds into another is never written.</para>
///
/// <para><b>Row lineage (format version 3).</b> The snapshot's <c>first-row-id</c> is the table's <c>next-row-id</c>.
/// Every data manifest with no <c>first_row_id</c> gets one when the manifest list is written, in list order,
/// taking as many ids as it has ADDED and EXISTING rows. That covers new manifests, rewritten ones, and ones
/// written before the table was upgraded to v3. The snapshot's <c>added-rows</c> is the ids taken, and the
/// table's <c>next-row-id</c> moves past them, whichever branch is committed to. A new data file takes its row ids from
/// its manifest, unless the change keeps the ids its files carry (<c>KeepRowIds</c>): the table's <c>next-row-id</c>
/// then also moves past the last id of every file added with one. A rewritten manifest's entries
/// keep the row ids they had, written out explicitly, so a row's <c>_row_id</c> does not change. Iceberg Java
/// does the same, so a rewrite uses up ids for its EXISTING rows. Tables before v3 get no lineage.</para>
///
/// <para><b>Partition specs.</b> Each new file goes in a manifest of the spec it was written for: its
/// <see cref="DataFile.SpecId"/>, or, when that is unknown, the spec the change is bound to (the default spec of the
/// table given to <c>BasedOn</c>, or else of the table the first attempt finds). So one commit can add files under
/// several specs, one manifest per spec and content, as Iceberg Java's producers group them. A position delete or
/// deletion vector belongs under the spec of the data file it applies to, which a file read from the table carries.
/// A file's partition tuple must fit its spec. That is checked when the file is added to a change already bound to a
/// table, and again before any attempt writes a file.</para>
///
/// <para><b>Dropped and re-added columns.</b> A data file holds its columns by field id. An attempt is refused with
/// <see cref="CommitValidationException"/> when a column (or nested field) that a file <c>IcebergDataFileWriter</c>
/// wrote was given values for has been dropped, and another of the same name added, since: the values would read as
/// null. Iceberg Java commits it. <see cref="RewriteFiles"/>, which only moves rows the table has, is not checked, nor is
/// a <see cref="DataFile"/> from anywhere else, which does not say what it holds. <c>CommitAsync</c> to a catalog also
/// requires that the schema checked is still current when the commit is written; a caller's own loop over
/// <see cref="ApplyAsync"/> on a REST catalog does not.</para>
///
/// <para>An instance is not thread-safe, and applies one change: build a new one for the next.</para>
/// </summary>
public abstract partial class SnapshotProducer
{
    // The summary keys this class computes; Set may not override them (Iceberg Java refuses a duplicate too). The
    // iceberg-version is IcebergEnvironment's, and names the code that chose the files' bounds.
    private static readonly HashSet<string> ComputedSummaryKeys = new(StringComparer.Ordinal)
    {
        IcebergEnvironment.IcebergVersionKey,
        "operation", "manifests-created", "manifests-kept", "manifests-replaced",
        "added-data-files", "deleted-data-files", "added-equality-delete-files", "removed-equality-delete-files",
        "added-position-delete-files", "removed-position-delete-files", "added-delete-files",
        "removed-delete-files", "added-dvs", "removed-dvs", "added-records", "deleted-records",
        "added-files-size", "removed-files-size", "added-position-deletes", "removed-position-deletes",
        "added-equality-deletes", "removed-equality-deletes", "changed-partition-count",
        "total-records", "total-files-size", "total-data-files", "total-delete-files",
        "total-position-deletes", "total-equality-deletes", "entries-processed",
    };

    private readonly Dictionary<string, string> _properties = new(StringComparer.Ordinal);
    private readonly Dictionary<(ManifestContent Content, int SpecId), NewManifest> _newManifests = [];
    // Keyed by the source manifest's path and first_row_id: a concurrent commit to a table upgraded to v3 can give a
    // carried manifest row ids without changing its path, and a rewrite planned before that holds no ids to keep. A
    // rewrite is also keyed by the entries it drops, which can differ between attempts (a concurrent commit can add a
    // file the row filter matches, or leave a deletion vector dangling).
    private readonly Dictionary<(string Path, long? FirstRowId), ManifestRead> _reads = [];
    private readonly Dictionary<(string Path, long? FirstRowId, string Dropped), Rewrite> _rewrites = [];
    private readonly Dictionary<DataFile, long> _dataSequenceNumbers = new(ReferenceEquality.Instance);
    // Manifests this change has encoded but not yet written, by path. One is written only once an attempt's manifest
    // list names it: a merging commit can fold a manifest it encoded into a merged one, which then holds its entries.
    private readonly Dictionary<string, byte[]> _staged = new(StringComparer.Ordinal);
    // The entries of every manifest this change encoded, by path, so that a merge copies them without reading them back.
    private readonly Dictionary<string, IReadOnlyList<ManifestEntry>> _ownEntries = new(StringComparer.Ordinal);
    private bool _keepRowIds;
    private long? _snapshotId;
    private long? _sequenceNumber;
    private int? _specId;
    private string? _tableUuid;
    private TableMetadata? _base;
    private int _attempt;
    private int _manifestsWritten;
    private bool _applied;
    private (long SnapshotId, Func<long?, string> Message)? _requiredHead;

    private protected SnapshotProducer(StorageResolver resolver)
    {
        if (resolver is null) throw new ArgumentNullException(nameof(resolver));
        FileSystem = new LocationFileSystem(resolver);
    }

    private protected ITableFileSystem FileSystem { get; }

    /// <summary>The branch the snapshot is committed to; <c>main</c> unless set.</summary>
    public string TargetBranch { get; private set; } = SnapshotRefs.MainBranch;

    /// <summary>
    /// The id of the snapshot this change commits: the one given to <c>UseSnapshotId</c>, or else one chosen at random.
    /// It is chosen once, and kept by every attempt.
    /// </summary>
    public long SnapshotId => _snapshotId ??= SnapshotIdFactory.Generate();

    /// <summary>
    /// The sequence number given to <c>UseSequenceNumber</c>, or null when each attempt takes the table's
    /// <c>last-sequence-number</c> + 1.
    /// </summary>
    public long? SequenceNumber => _sequenceNumber;

    /// <summary>The snapshot's <c>operation</c>, which depends on what the change adds and removes.</summary>
    private protected abstract string Operation { get; }

    /// <summary>
    /// <para>Whether the change is one of Iceberg Java's merging operations (<c>MergingSnapshotProducer</c>) rather
    /// than its fast append. A merging commit:</para>
    /// <list type="bullet">
    ///   <item>drops base manifests left with no ADDED or EXISTING files, where a fast append carries every one;</item>
    ///   <item>lists data manifests before delete manifests, new ones first, and, unless
    ///   <c>commit.manifest-merge.enabled</c> is false, groups each kind by spec, highest spec id first, as Java's
    ///   <c>ManifestMergeManager</c> does. A fast append lists its new manifests by ascending spec id, then the base
    ///   manifests as they were.</item>
    /// </list>
    /// <para>The order matters in a v3 table: manifests without a <c>first_row_id</c> take row ids in list order.</para>
    /// <para>A merging commit also merges small manifests into larger ones, as Java's <c>ManifestMergeManager</c> does
    /// (see <see cref="MergeAsync"/>).</para>
    /// </summary>
    private protected abstract bool IsMerging { get; }

    /// <summary>
    /// Replaces base manifests with manifests the change writes itself, holding the same live files
    /// (<see cref="RewriteManifests"/>), or returns null to carry the base manifests as every other change does. Called
    /// by every attempt, after the change's drops are planned; the base manifests it replaces must lose no file.
    /// </summary>
    private protected virtual ValueTask<ManifestReplacement?> ReplaceManifestsAsync(
        TableMetadata current, Snapshot? parent, IReadOnlyList<ManifestListEntry> baseManifests, string metadataDir,
        CancellationToken ct) => new((ManifestReplacement?)null);

    /// <summary>Checks what the change was given, before any attempt writes a file.</summary>
    private protected abstract void ValidateInputs();

    /// <summary>
    /// Called by every attempt once <paramref name="current"/> is known to be the change's table and writable, before
    /// the change's files are read or anything is written. A change that works out its files from the table
    /// (<see cref="CherryPick"/>) does so here, and checks the table. It returns the metadata to commit in place of a
    /// new snapshot when the change needs none (a fast-forward), or null to go on and commit one.
    /// </summary>
    private protected virtual ValueTask<TableMetadata?> PrepareAttemptAsync(TableMetadata current, CancellationToken ct) =>
        new((TableMetadata?)null);

    /// <summary>
    /// Summary properties the change itself computes, written over the host's and those given to <c>Set</c>
    /// (<see cref="CherryPick"/>'s <c>source-snapshot-id</c>, say). Read once an attempt has been prepared.
    /// </summary>
    private protected virtual IReadOnlyDictionary<string, string>? ChangeSummaryProperties => null;

    /// <summary>
    /// Whether a change that adds and removes nothing commits, as an empty snapshot, rather than being refused as a
    /// mistake. Java commits one; Spark's row-level DELETE and UPDATE do when they match no row, and so does
    /// <c>IcebergTable</c>'s.
    /// </summary>
    internal bool CommitsEmptyChange { get; set; }

    /// <summary>
    /// A schema change committed with the snapshot, or null: every attempt applies it to the table it finds, before
    /// anything else, so the snapshot records the new schema and one commit holds both. It throws
    /// <see cref="CommitValidationException"/> when it no longer applies.
    /// </summary>
    internal Func<TableMetadata, TableMetadata>? SchemaChange { get; set; }

    /// <summary>The data files this change adds, each under its own spec (see <see cref="DataFile.SpecId"/>).</summary>
    private protected abstract IReadOnlyList<DataFile> AddedDataFiles { get; }

    /// <summary>
    /// Whether an attempt checks that the table still has the columns the added data files were given values for
    /// (<see cref="DataFile.Supplied"/>). A change that only moves rows the table already has loses nothing it still
    /// had, so it need not.
    /// </summary>
    private protected virtual bool ChecksSuppliedColumns => true;

    /// <summary>
    /// Whether the added files lose UUID bounds not known to be in unsigned order (#1261), which readers would take to
    /// be, from the version this library writes in the snapshot.
    /// </summary>
    private protected virtual bool DropsUnknownUuidBounds => true;

    /// <summary>What the added data files were given values for, each distinct set once; empty when nothing is to be checked.</summary>
    private IEnumerable<SuppliedColumns> CheckedColumns => ChecksSuppliedColumns
        ? AddedDataFiles.Select(f => f.Supplied).OfType<SuppliedColumns>().Distinct()
        : [];

    /// <summary>The delete files this change adds, each under its own spec (see <see cref="DataFile.SpecId"/>).</summary>
    private protected abstract IReadOnlyList<DataFile> AddedDeleteFiles { get; }

    /// <summary>The files this change removes, data and delete files alike, which the table must hold.</summary>
    private protected abstract IReadOnlyList<DataFile> RemovedFiles { get; }

    /// <summary>The locations of data files this change removes, which the table must hold (<c>DeleteFiles</c>).</summary>
    private protected virtual IReadOnlyList<string> RemovedDataPaths => [];

    /// <summary>
    /// The rows this change deletes by filter, or null: a data file goes when every one of its rows matches, and one
    /// that matches only in part is refused. Delete files whose rows all match go too. It is evaluated again by every
    /// attempt, so a matching file another writer added in the meantime goes too.
    /// </summary>
    private protected virtual Predicate? DeleteFilter => null;

    /// <summary>The conflict checks the change asked for, or null for none.</summary>
    private protected virtual CommitValidation? Validation => null;

    /// <summary>
    /// Refuses to change what the change holds once it has been applied: an attempt's manifests are reused by the
    /// next, so a file added afterwards would be counted in the summary but missing from the snapshot.
    /// </summary>
    private protected void ThrowIfApplied()
    {
        if (_applied)
            throw new InvalidOperationException(
                "This change has already been applied, and a retry reuses what it wrote; build a new one to change it.");
    }

    /// <summary>
    /// Refuses every attempt unless <see cref="TargetBranch"/>'s head is still <paramref name="snapshotId"/>, with
    /// <see cref="CommitValidationException"/> and the message <paramref name="message"/> makes of the head found (null
    /// for none): Iceberg Java's <c>validateWith</c> with a validator of the branch's ancestry that accepts only an
    /// unchanged head. A concurrent commit to the branch therefore fails the change, retry or not. A branch other than
    /// <c>main</c> that no longer exists has no head (null), and fails it too: Java's check sees the current snapshot
    /// there instead, and would recreate the branch.
    /// </summary>
    private protected void SetRequiredBranchHead(long snapshotId, Func<long?, string> message)
    {
        ThrowIfApplied();
        _requiredHead = (snapshotId, message ?? throw new ArgumentNullException(nameof(message)));
    }

    private protected void SetTargetBranch(string branch)
    {
        ThrowIfApplied();
        if (string.IsNullOrEmpty(branch))
            throw new ArgumentException("A branch name must not be empty.", nameof(branch));
        TargetBranch = branch;
    }

    /// <summary>
    /// Binds the change to <paramref name="table"/>, as loaded before its files were written. New files with no
    /// <see cref="DataFile.SpecId"/> take its default partition spec, even if the default changes before the commit,
    /// and the change is refused if the table is dropped and re-created meanwhile. Without it, both come from the table
    /// as the first attempt finds it. Each new file's partition is checked against its spec in this table: files
    /// added so far are checked now, and later ones as they are added.
    /// </summary>
    private protected void SetBase(TableMetadata table)
    {
        ThrowIfApplied();
        if (table is null) throw new ArgumentNullException(nameof(table));
        ThrowIfNotFit(table, AddedDataFiles.Concat(AddedDeleteFiles), table.DefaultSpecId, atCommit: false);
        _specId = table.DefaultSpecId;
        _tableUuid = table.TableUuid;
        _base = table;
    }

    /// <summary>
    /// Commits the snapshot under <paramref name="snapshotId"/> instead of a random id. For a writer that derives its
    /// snapshot ids from something else (a converter mapping another format's versions, say); an attempt is refused
    /// with <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// </summary>
    private protected void SetSnapshotId(long snapshotId)
    {
        ThrowIfApplied();
        if (snapshotId <= 0)
            throw new ArgumentOutOfRangeException(nameof(snapshotId), snapshotId,
                "A snapshot id must be positive (Iceberg Java refuses one that is not).");
        _snapshotId = snapshotId;
    }

    /// <summary>
    /// <para>Commits the snapshot at sequence number <paramref name="sequenceNumber"/> instead of the table's
    /// <c>last-sequence-number</c> + 1, for a writer that keeps the sequence numbers in step with something else (a
    /// converter mapping another format's versions, say). Every attempt keeps it.</para>
    /// <para>An attempt is refused with <see cref="CommitValidationException"/>, which is not retried, when the table is
    /// format version 1 (which has no sequence numbers), or when <paramref name="sequenceNumber"/> is not above the
    /// table's <c>last-sequence-number</c>: every snapshot's must be. The one exception is 0, on a table with no
    /// snapshot and a last sequence number of 0, whose first snapshot it may number if that adds no delete files. A
    /// snapshot numbered <see cref="long.MaxValue"/> leaves no number for the next one, which is then refused.</para>
    /// </summary>
    private protected void SetSequenceNumber(long sequenceNumber)
    {
        ThrowIfApplied();
        if (sequenceNumber < 0)
            throw new ArgumentOutOfRangeException(nameof(sequenceNumber), sequenceNumber, "A sequence number cannot be negative.");
        _sequenceNumber = sequenceNumber;
    }

    /// <summary>
    /// <para>Keeps the <see cref="DataFile.FirstRowId"/> each new data file carries, in a format-version 3 table, instead
    /// of giving its rows new ids from its manifest: for a writer whose rows already have ids the table must keep (a
    /// converter carrying another format's row ids, or a file listed again under its own location). A file without one
    /// takes ids from its manifest as usual. The table's <c>next-row-id</c> moves past the last id of every file kept,
    /// so later ids do not collide with them, and the snapshot's <c>added-rows</c> covers them.</para>
    /// <para>The caller answers for the ids: no two live files may share one.</para>
    /// </summary>
    private protected void SetKeepRowIds()
    {
        ThrowIfApplied();
        _keepRowIds = true;
    }

    /// <summary>
    /// Gives a new file the data sequence number <paramref name="dataSequenceNumber"/> rather than the snapshot's, as
    /// Iceberg Java's <c>RewriteFiles.dataSequenceNumber</c> and <c>addFile(DeleteFile, long)</c> do. Delete files apply
    /// to a data file as to one committed at that sequence number; a delete file applies to the data files at or below
    /// it (an equality delete: strictly below). An attempt is refused with <see cref="CommitValidationException"/> if the
    /// table is format version 1, or the snapshot's sequence number is below it.
    /// </summary>
    private protected void SetDataSequenceNumber(DataFile file, long dataSequenceNumber)
    {
        ThrowIfApplied();
        ThrowIfInvalidDataSequenceNumber(file, dataSequenceNumber);
        _dataSequenceNumbers[file] = dataSequenceNumber;
    }

    /// <summary>
    /// Refuses <paramref name="dataSequenceNumber"/> for <paramref name="file"/>: below 0, or 0 for a delete file (0 is
    /// only a file's from before sequence numbers, and conflict checks over the history read only what is above it, as
    /// Iceberg Java's do). The overloads that take one check it before they add the file, so that a refused call adds
    /// nothing.
    /// </summary>
    private protected static void ThrowIfInvalidDataSequenceNumber(DataFile file, long dataSequenceNumber)
    {
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (dataSequenceNumber < 0)
            throw new ArgumentOutOfRangeException(
                nameof(dataSequenceNumber), dataSequenceNumber, "A data sequence number cannot be negative.");
        if (dataSequenceNumber == 0 && file.Content != FileContent.Data)
            throw new ArgumentOutOfRangeException(
                nameof(dataSequenceNumber), dataSequenceNumber,
                $"'{file.FilePath}' is a {file.Content} file, which cannot be numbered 0: that is the sequence number of " +
                "files from before sequence numbers, which conflict checks do not read.");
    }

    /// <summary>The data sequence number given to <paramref name="file"/>, or null when it takes the snapshot's.</summary>
    private long? DataSequenceNumberOf(DataFile file) =>
        _dataSequenceNumbers.TryGetValue(file, out long value) ? value : null;

    /// <summary>Whether a commit computes the summary property <paramref name="key"/>, which neither a change nor the
    /// host may set.</summary>
    internal static bool IsComputedSummaryKey(string key) => ComputedSummaryKeys.Contains(key);

    private protected void SetProperty(string key, string value)
    {
        ThrowIfApplied();
        if (key is null) throw new ArgumentNullException(nameof(key));
        if (value is null) throw new ArgumentNullException(nameof(value));
        if (ComputedSummaryKeys.Contains(key))
            throw new ArgumentException($"Summary property '{key}' is computed by the commit and cannot be set.", nameof(key));
        _properties[key] = value;
    }

    /// <summary>
    /// Computes the table's new metadata: <paramref name="current"/> with this change committed as a new snapshot
    /// on <see cref="TargetBranch"/>. Writes the snapshot's manifests and manifest list, but does not commit them:
    /// pass this method to <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/>, or use
    /// <c>CommitAsync</c>.
    /// </summary>
    /// <exception cref="CommitValidationException">The change no longer applies to <paramref name="current"/>: a
    /// file to remove is not in the table. Retrying cannot help.</exception>
    public async ValueTask<TableMetadata> ApplyAsync(TableMetadata current, CancellationToken ct = default)
    {
        if (current is null) throw new ArgumentNullException(nameof(current));

        // Refuse before writing anything.
        if (!CommitsEmptyChange)
            ValidateInputs();
        _applied = true;
        // A change is for one table: a name that now holds another (dropped and re-created) does not get its files.
        _tableUuid ??= current.TableUuid;
        if (current.TableUuid != _tableUuid)
            throw new CommitValidationException(
                $"The change was made for table {_tableUuid}, but the table is now {current.TableUuid}: it was dropped " +
                "and re-created, and the change was not applied to the new table.");
        current.ThrowIfNotWritable();
        if (SchemaChange is { } schemaChange)
            current = schemaChange(current);
        foreach (var supplied in CheckedColumns)
            supplied.ThrowIfReplaced(current);
        _lastAttemptAddedNoSnapshot = false;
        if (await PrepareAttemptAsync(current, ct).ConfigureAwait(false) is { } withoutSnapshot)
        {
            // The change resolved to a ref move (a cherry-pick's fast-forward): no snapshot, and nothing written. What
            // an earlier attempt wrote is unused whatever happens to this one.
            _lastAttemptAddedNoSnapshot = true;
            _lastManifestList = null;
            return withoutSnapshot;
        }
        // New files belong to the spec they were written for: their own spec id, or else the spec the change is bound
        // to (the base table's default, or the default when the change was first applied). A retry keeps it even if
        // the default has changed since. Every spec must still be in the table, and fit its files.
        int pinnedSpecId = _specId ??= current.DefaultSpecId;
        ThrowIfNotFit(current, AddedDataFiles.Concat(AddedDeleteFiles), pinnedSpecId, atCommit: true);
        long? nextRowId = null;
        if (current.FormatVersion >= 3)
        {
            nextRowId = current.NextRowId ?? throw new InvalidDataException(
                $"Table {current.TableUuid} is a format-version 3 table without a next-row-id, which v3 requires.");
        }

        var parent = BranchHead(current);
        if (_requiredHead is { } required)
        {
            // A branch other than main that no longer exists has no head, though BranchHead falls back to the current
            // snapshot (as Java's latestSnapshot does) to create one. Java's ancestry check sees that fallback, and so
            // would recreate a branch dropped since the scan; this refuses it.
            long? head = TargetBranch != SnapshotRefs.MainBranch && !current.Refs.ContainsKey(TargetBranch)
                ? null
                : parent?.SnapshotId;
            if (head != required.SnapshotId)
                throw new CommitValidationException(required.Message(head));
        }
        long sequenceNumber = SequenceNumberFor(current);
        ThrowIfDataSequenceNumbersInvalid(current, sequenceNumber);
        long snapshotId = SnapshotId;
        if (_snapshotId is { } chosen && current.Snapshots.Any(s => s.SnapshotId == chosen))
            throw new CommitValidationException(
                $"Cannot commit snapshot {chosen} to table {current.TableUuid}: the table already holds a snapshot with that id.");
        string metadataDir = MetadataDirectory(current);

        var baseManifests = parent is null
            ? []
            : await ManifestIO.ReadSnapshotManifestListForRewriteAsync(FileSystem, current, parent, ct).ConfigureAwait(false);

        // What leaves the table, decided as Iceberg Java's ManifestFilterManager decides it: the files the change names,
        // the files the row filter matches in full, then delete files left with nothing to apply to.
        var drops = await PlanDropsAsync(current, parent, pinnedSpecId, baseManifests, ct).ConfigureAwait(false);
        var replacement = await ReplaceManifestsAsync(current, parent, baseManifests, metadataDir, ct).ConfigureAwait(false);

        // Carry the base manifests forward, rewriting those that lose a file. A merging commit drops a base manifest
        // left with no live files, as Java does; a manifest it rewrites is kept even when every entry is now DELETED.
        var removed = new List<DataFile>();
        var kept = new List<(ManifestListEntry Manifest, Rewrite? Rewrite)>(baseManifests.Count);
        for (int i = 0; i < baseManifests.Count; i++)
        {
            var manifest = baseManifests[i];
            if (drops.ByManifest.TryGetValue(i, out var dropped))
            {
                var rewrite = PlanRewrite(drops.Reads[i], dropped);
                removed.AddRange(rewrite.Removed);
                kept.Add((manifest, rewrite));
            }
            else if (replacement is not null && replacement.ReplacedPaths.Contains(manifest.ManifestPath))
            {
                continue;
            }
            else if (!IsMerging || HasLiveFiles(manifest))
            {
                kept.Add((manifest, null));
            }
        }

        // Only now that the change is known to apply is anything written.
        var carried = new List<Planned>(kept.Count);
        int replaced = 0;
        foreach (var (manifest, rewrite) in kept)
        {
            if (rewrite is null)
            {
                carried.Add(new Planned(await WithCountsAsync(current, parent!, manifest, ct).ConfigureAwait(false), Written: false, null));
                continue;
            }
            replaced++;
            carried.Add(new Planned(
                StageRewrite(current, manifest, rewrite, metadataDir),
                Written: true, rewrite.MinLiveSequenceNumber));
        }

        // One manifest per spec and content for the new files, listed as Iceberg Java lists them (see IsMerging).
        var newData = NewManifests(current, pinnedSpecId, ManifestContent.Data, AddedDataFiles, metadataDir);
        var newDeletes = NewManifests(current, pinnedSpecId, ManifestContent.Deletes, AddedDeleteFiles, metadataDir);
        var replacing = replacement?.Created.Select(c => new Planned(c.Entry, Written: true, c.MinSequenceNumber)).ToList() ?? [];
        replaced += replacement?.ReplacedPaths.Count ?? 0;
        var planned = new List<Planned>(newData.Count + newDeletes.Count + replacing.Count + carried.Count);
        if (!IsMerging)
        {
            // Java's BaseRewriteManifests lists the manifests it wrote before the ones it kept.
            planned.AddRange(newData);
            planned.AddRange(newDeletes);
            planned.AddRange(replacing);
            planned.AddRange(carried);
        }
        else
        {
            // Java merges the new manifests followed by the base ones, data and delete manifests apart.
            var data = newData.Concat(carried.Where(p => p.Entry.Content == ManifestContent.Data)).ToList();
            var deletes = newDeletes.Concat(carried.Where(p => p.Entry.Content == ManifestContent.Deletes)).ToList();
            if (ManifestMergeEnabled(current))
            {
                var settings = MergeSettings.For(current);
                foreach (var ofContent in new[] { data, deletes })
                {
                    var merged = await MergeAsync(current, parent, ofContent, settings, metadataDir, ct).ConfigureAwait(false);
                    planned.AddRange(merged.Manifests);
                    replaced += merged.Replaced;
                }
            }
            else
            {
                planned.AddRange(data);
                planned.AddRange(deletes);
            }
        }
        // As Java counts them: a manifest this change wrote (new, rewritten, or merged) is created, any other kept.
        int created = planned.Count(p => p.Written);

        // Per attempt: the sequence number of what this snapshot writes, and row ids for every data manifest without.
        var manifests = new List<ManifestListEntry>(planned.Count);
        long? firstRowId = nextRowId;
        if (_keepRowIds && nextRowId is { } start)
        {
            // The manifests' ranges start past the ids the kept files hold, so that a file added without ids does not
            // inherit one of theirs. The snapshot's range starts at the table's next-row-id all the same (as Iceberg
            // Java requires), and covers the kept ids it skips.
            foreach (var file in AddedDataFiles)
            {
                if (file.FirstRowId is { } keptId)
                    start = Math.Max(start, checked(keptId + file.RecordCount));
            }
            nextRowId = start;
        }
        foreach (var p in planned)
        {
            var entry = p.Entry;
            if (p.Written)
            {
                entry = entry with
                {
                    SequenceNumber = sequenceNumber,
                    MinSequenceNumber = p.MinLiveSequenceNumber ?? sequenceNumber,
                    AddedSnapshotId = snapshotId,
                    // A manifest this change wrote takes a new range, a rewritten one included (as in Java).
                    FirstRowId = null,
                };
            }
            if (nextRowId is { } next && entry.Content == ManifestContent.Data && entry.FirstRowId is null)
            {
                entry = entry with { FirstRowId = next };
                nextRowId = next + entry.AddedRowsCount!.Value + entry.ExistingRowsCount!.Value;
            }
            manifests.Add(entry);
        }

        // Checked before anything is written, so a refused change leaves no manifest behind.
        var summary = Summary(pinnedSpecId, parent, removed, created, kept: planned.Count - created, replaced,
            replacement?.EntriesProcessed);
        ThrowIfReplaceAddsRecords(summary);

        // Write the manifests the list names that are still only encoded.
        foreach (var p in planned)
        {
            if (_staged.TryGetValue(p.Entry.ManifestPath, out var data))
            {
                await WriteManifestAsync(p.Entry.ManifestPath, data, ct).ConfigureAwait(false);
                _staged.Remove(p.Entry.ManifestPath);
            }
        }

        int attempt = _attempt++;
        string manifestListPath = $"{metadataDir}/snap-{snapshotId}-{attempt}-{Guid.NewGuid():N}.avro";
        RecordAttempt(manifestListPath, manifests.Select(m => m.ManifestPath));
        await ManifestIO.WriteManifestListAsync(FileSystem, manifestListPath, manifests, new ManifestListWriteOptions
        {
            FormatVersion = current.FormatVersion,
            SnapshotId = snapshotId,
            ParentSnapshotId = parent?.SnapshotId,
            SequenceNumber = sequenceNumber,
            FirstRowId = firstRowId,
        }, ct).ConfigureAwait(false);

        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var snapshot = new Snapshot(
            SnapshotId: snapshotId,
            ParentSnapshotId: parent?.SnapshotId,
            SequenceNumber: sequenceNumber,
            TimestampMs: now,
            ManifestList: manifestListPath,
            Summary: summary,
            SchemaId: current.CurrentSchemaId,
            FirstRowId: firstRowId,
            AddedRows: firstRowId is { } first ? nextRowId - first : null);

        var updated = current with
        {
            LastSequenceNumber = current.FormatVersion > 1 ? sequenceNumber : current.LastSequenceNumber,
            LastUpdatedMs = now,
            Snapshots = [.. current.Snapshots, snapshot],
            NextRowId = current.FormatVersion >= 3 ? nextRowId : current.NextRowId,
        };
        if (TargetBranch == SnapshotRefs.MainBranch)
        {
            // "There is always a main branch reference pointing to the current-snapshot-id": moving one without the
            // other leaves metadata other readers reject. The snapshot log records main's history only.
            return SnapshotRefs.SyncMainBranch(updated with
            {
                CurrentSnapshotId = snapshotId,
                SnapshotLog = [.. current.SnapshotLog, new SnapshotLogEntry(now, snapshotId)],
            });
        }

        var refs = current.Refs.ToDictionary(r => r.Key, r => r.Value, StringComparer.Ordinal);
        refs[TargetBranch] = refs.TryGetValue(TargetBranch, out var existing)
            ? existing with { SnapshotId = snapshotId }
            : SnapshotRef.Branch(snapshotId);
        return updated with { Refs = refs };
    }

    /// <summary>
    /// The sequence number an attempt on <paramref name="current"/> commits at: the one the change was given, if it may
    /// be (see <see cref="SetSequenceNumber"/>), else the table's last + 1 (or 0 in format version 1).
    /// </summary>
    private void ThrowIfDataSequenceNumbersInvalid(TableMetadata current, long sequenceNumber)
    {
        if (_dataSequenceNumbers.Count == 0)
            return;
        if (current.FormatVersion < 2)
            throw new CommitValidationException(
                $"Cannot give files their own data sequence numbers: table {current.TableUuid} is format version 1, " +
                "which has no sequence numbers.");
        foreach (var file in AddedDataFiles.Concat(AddedDeleteFiles))
        {
            if (DataSequenceNumberOf(file) is { } seq && seq > sequenceNumber)
                throw new CommitValidationException(
                    $"Cannot add '{file.FilePath}' at data sequence number {seq}: the snapshot is numbered {sequenceNumber}, " +
                    "and no file can be newer than the snapshot that adds it.");
        }
    }

    private long SequenceNumberFor(TableMetadata current)
    {
        if (_sequenceNumber is not { } chosen)
            return current.FormatVersion > 1 ? current.NextSequenceNumber() : 0;
        if (current.FormatVersion < 2)
            throw new CommitValidationException(
                $"Cannot commit at sequence number {chosen}: table {current.TableUuid} is format version 1, which has no " +
                "sequence numbers.");
        bool first = chosen == 0 && current.LastSequenceNumber == 0 && current.Snapshots.Count == 0;
        // Sequence number 0 is otherwise only a v1 file's, and never a delete file's: conflict checks over the whole
        // history read only what is above 0, as Iceberg Java's do, so a delete numbered 0 would escape them.
        if (chosen == 0 && AddedDeleteFiles.Count > 0)
            throw new CommitValidationException(
                $"Cannot commit delete files at sequence number 0 to table {current.TableUuid}: 0 is the sequence " +
                "number of files from before sequence numbers, which conflict checks do not read; number the snapshot 1 or above.");
        if (chosen <= current.LastSequenceNumber && !first)
            throw new CommitValidationException(
                $"Cannot commit at sequence number {chosen}: table {current.TableUuid}'s last sequence number is " +
                $"{current.LastSequenceNumber}, and a new snapshot's must be above it.");
        return chosen;
    }

    /// <summary>
    /// Commits this change to <paramref name="identifier"/> in <paramref name="catalog"/>, retrying after a
    /// concurrent commit as <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/> does. Once the commit ends, the
    /// manifests and manifest lists its attempts wrote that the table does not use are deleted (#1176): see
    /// <see cref="CommitAndCleanUpAsync"/>.
    /// </summary>
    /// <returns>The committed table.</returns>
    public Task<Table> CommitAsync(
        ICatalog catalog, TableIdentifier identifier, CommitRetryOptions? options = null, CancellationToken ct = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        return CommitAndCleanUpAsync(() => CatalogCommitExtensions.CommitWithRetryCoreAsync(
            identifier, token => catalog.LoadTableAsync(identifier, token),
            (table, pending, token) => pending.Requirements.Count == 0
                ? catalog.CommitTableAsync(table, pending.Metadata, token)
                : catalog.CommitTableAsync(table, pending.Metadata, pending.Requirements, token),
            // An attempt that finds its schema change already made sends none, and must still name the schema it needs. So
            // must one whose columns were checked against the schema: a REST server applies a commit to the table as it
            // then stands, and nothing else in it refuses a schema changed since the load.
            async (metadata, token) => new PendingCommit(
                await ApplyAsync(metadata, token).ConfigureAwait(false),
                SchemaChange is null && !CheckedColumns.Any() ? [] : [new TableRequirement.AssertCurrentSchemaId(metadata.CurrentSchemaId)]),
            options, ct, Progress));
    }

    /// <summary>Where <see cref="CommitAsync(ICatalog, TableIdentifier, CommitRetryOptions?, CancellationToken)"/> has
    /// got to: whether a failure it threw can have left the change written.</summary>
    internal CommitProgress Progress { get; } = new();

    /// <summary>
    /// Commits this change to the table at <paramref name="location"/> in <paramref name="tables"/>, retrying after a
    /// concurrent commit as <see cref="FileSystemTables.CommitWithRetryAsync"/> does, and then deletes what its attempts
    /// wrote that the table does not use, as the catalog overload does.
    /// </summary>
    /// <returns>The committed table.</returns>
    public Task<Table> CommitAsync(
        FileSystemTables tables, string location, CommitRetryOptions? options = null, CancellationToken ct = default)
    {
        if (tables is null) throw new ArgumentNullException(nameof(tables));
        return CommitAndCleanUpAsync(() => tables.CommitWithProgressAsync(location, ApplyAsync, options, ct, Progress));
    }

    /// <summary>
    /// The snapshot the change builds on: the head of <see cref="TargetBranch"/>, or, for a branch that does not exist
    /// yet, the current snapshot, which the new branch then starts from (as Iceberg Java's
    /// <c>SnapshotUtil.latestSnapshot</c> does).
    /// </summary>
    private Snapshot? BranchHead(TableMetadata current)
    {
        if (TargetBranch != SnapshotRefs.MainBranch && current.Refs.TryGetValue(TargetBranch, out var branch))
        {
            if (branch.Type != SnapshotRefType.Branch)
                throw new ArgumentException($"Cannot commit to '{TargetBranch}': it is a tag, not a branch.");
            return current.Snapshots.FirstOrDefault(s => s.SnapshotId == branch.SnapshotId)
                ?? throw new InvalidDataException(
                    $"Table {current.TableUuid}'s branch '{TargetBranch}' names snapshot {branch.SnapshotId}, which its metadata does not hold.");
        }
        return current.CurrentSnapshotOrNull();
    }

    /// <summary>
    /// The manifests of the new files of one content type: one per spec, by ascending spec id, as Iceberg Java's
    /// producers write them from their files grouped by spec. A file with no spec id is under
    /// <paramref name="pinnedSpecId"/>.
    /// </summary>
    private List<Planned> NewManifests(
        TableMetadata current, int pinnedSpecId, ManifestContent content, IReadOnlyList<DataFile> files,
        string metadataDir)
    {
        var result = new List<Planned>();
        foreach (var group in files.GroupBy(f => f.SpecId ?? pinnedSpecId).OrderBy(g => g.Key))
        {
            var entry = StageNewManifest(current, group.Key, content, group.ToList(), metadataDir);
            // A file given its own data sequence number lowers the manifest's least (all are at most the snapshot's).
            long? least = group.Select(DataSequenceNumberOf).Where(s => s is not null).Min();
            result.Add(new Planned(entry, Written: true, least));
        }
        return result;
    }

    /// <summary>
    /// Encodes the manifest of the new files of one content type and spec, once: later attempts reuse it, since its
    /// ADDED entries inherit their sequence number and row ids from the manifest list. It is encoded again only if
    /// the table's format version changed under it. It is written once a manifest list names it.
    /// </summary>
    private ManifestListEntry StageNewManifest(
        TableMetadata current, int specId, ManifestContent content, IReadOnlyList<DataFile> files, string metadataDir)
    {
        if (_newManifests.TryGetValue((content, specId), out var cached) && cached.FormatVersion == current.FormatVersion)
            return cached.Entry;

        bool keepRowIds = _keepRowIds && content == ManifestContent.Data && current.FormatVersion >= 3;
        if (DropsUnknownUuidBounds)
            files = files.Select(f => UuidBoundWriters.WithoutUnknownBounds(f, current)).ToList();
        var entries = files.Select(f => new ManifestEntry
        {
            Status = ManifestEntryStatus.Added,
            SnapshotId = SnapshotId,
            // Null inherits the snapshot's when the manifest list is written.
            SequenceNumber = DataSequenceNumberOf(f),
            // A new file takes its row ids from this manifest unless the change keeps its own. One it carries from
            // elsewhere (a record read from another table, say) would collide with the ids this table has handed out.
            DataFile = f.FirstRowId is null || keepRowIds ? f : f with { FirstRowId = null },
        }).ToList();
        var options = ManifestWriteOptions.For(current, specId, content);
        string path = NewManifestPath(metadataDir);
        long length = Stage(path, entries, options);

        var entry = new ManifestListEntry
        {
            ManifestPath = path,
            ManifestLength = length,
            PartitionSpecId = specId,
            Content = content,
            AddedSnapshotId = SnapshotId,
            AddedDataFilesCount = files.Count,
            ExistingDataFilesCount = 0,
            DeletedDataFilesCount = 0,
            AddedRowsCount = files.Sum(f => f.RecordCount),
            ExistingRowsCount = 0,
            DeletedRowsCount = 0,
            Partitions = PartitionSummaries.Build(options.ResolvePartitionType(entries), files, ManifestValues.EncodeBound),
        };
        _newManifests[(content, specId)] = new NewManifest(entry, current.FormatVersion);
        return entry;
    }

    /// <summary>
    /// <para>Decides which files of the base manifests leave the table, without writing anything, and runs the change's
    /// conflict checks (see <see cref="Validation"/>) once it knows which files it removes. As in Iceberg Java's
    /// <c>MergingSnapshotProducer.apply</c> and <c>ManifestFilterManager</c>:</para>
    /// <list type="number">
    ///   <item>A data file goes when the change names it, or when the row filter matches every one of its rows. A data
    ///   file the filter matches only in part is refused: it would have to be rewritten.</item>
    ///   <item>The conflict checks run, before either refusal, as Java validates before it filters.</item>
    ///   <item>A delete file goes when the change names it, when the filter matches all of its rows, when it is a
    ///   deletion vector of a data file this commit removes, or (in a merging commit) when its data sequence number is
    ///   below every remaining data manifest's, so that it applies to nothing.</item>
    ///   <item>A deletion vector the change adds is refused if the table would be left with another live one for the
    ///   same data file: one the change neither removes nor drops. The spec allows one per data file, and a scan refuses
    ///   a table with two. This checks the table rather than the history, so it needs no starting snapshot and no
    ///   conflict filter; it reads every delete manifest with live files. (Java checks only the history since the
    ///   start, pruned by the conflict filter: see <see cref="RowDeltaValidation"/>.)</item>
    ///   <item>A named file the table does not hold is refused: the change was planned against a state another
    ///   writer has since changed, and retrying cannot help.</item>
    /// </list>
    /// </summary>
    private async ValueTask<Drops> PlanDropsAsync(
        TableMetadata current, Snapshot? parent, int pinnedSpecId, List<ManifestListEntry> manifests, CancellationToken ct)
    {
        var drops = new Drops();
        var namedData = new HashSet<string>(
            RemovedFiles.Where(f => f.Content == FileContent.Data).Select(FileKey).Concat(RemovedDataPaths), StringComparer.Ordinal);
        var namedDeletes = new HashSet<string>(
            RemovedFiles.Where(f => f.Content != FileContent.Data).Select(FileKey), StringComparer.Ordinal);
        var filter = DeleteFilter is { } f ? new RowFilter(current, f) : null;
        var found = new Dictionary<string, TrackedFile>(StringComparer.Ordinal);
        var partial = new List<string>();
        var removedDataPaths = new HashSet<string>(StringComparer.Ordinal);

        // Data manifests.
        for (int i = 0; i < manifests.Count; i++)
        {
            var manifest = manifests[i];
            if (manifest.Content != ManifestContent.Data)
                continue;
            bool byFilter = filter is not null && HasLiveFiles(manifest) && filter.MayMatch(manifest);
            if (namedData.Count == 0 && !byFilter)
                continue;

            var read = await ReadForRewriteAsync(current, parent!, manifest, ct).ConfigureAwait(false);
            drops.Reads[i] = read;
            for (int j = 0; j < read.Entries.Count; j++)
            {
                var entry = read.Entries[j];
                if (entry.Status == ManifestEntryStatus.Deleted)
                    continue;
                var key = FileKey(entry.DataFile);
                bool drop = false;
                if (namedData.Contains(key))
                {
                    found[key] = Tracked(entry, manifest, filter, current);
                    drop = true;
                }
                else if (byFilter)
                {
                    var tracked = Tracked(entry, manifest, filter, current);
                    if (filter!.MayMatch(tracked))
                    {
                        if (filter.AllRowsMatch(tracked))
                            drop = true;
                        else
                            partial.Add(entry.DataFile.FilePath);
                    }
                }
                if (drop)
                {
                    drops.Drop(i, j);
                    removedDataPaths.Add(entry.DataFile.FilePath);
                }
            }
        }

        // The conflict checks, before refusing a partly matched or missing file, in Java's order.
        if (Validation is { } validation)
        {
            var named = RemovedFiles.Where(r => r.Content == FileContent.Data)
                .Select(r => found.TryGetValue(FileKey(r), out var t) ? t : new TrackedFile(
                    ManifestValues.WithDecodedBounds(r, BoundColumnTypes(current)), r.SpecId ?? pinnedSpecId, 0))
                .Concat(RemovedDataPaths.Where(found.ContainsKey).Select(p => found[p]))
                .ToList();
            var added = AddedDataFiles.Select(a => new TrackedFile(a, a.SpecId ?? pinnedSpecId, 0)).ToList();
            var validator = new ConflictValidator(FileSystem, current, parent, validation.StartingSnapshotId);
            await validation.ValidateAsync(validator, filter, named, added, ct).ConfigureAwait(false);
        }

        if (partial.Count > 0)
            throw new CommitValidationException(
                $"Cannot delete file where some, but not all, rows match filter {filter!.Filter}: {partial[0]}" +
                (partial.Count > 1 ? $" (and {partial.Count - 1} more)" : ""));

        // A delete file older than every data file the commit keeps applies to nothing (Java drops them in v2 and up).
        long? minDataSequenceNumber = null;
        if (IsMerging && current.FormatVersion >= 2)
        {
            long min = current.LastSequenceNumber;
            for (int i = 0; i < manifests.Count; i++)
            {
                var manifest = manifests[i];
                if (manifest.Content != ManifestContent.Data)
                    continue;
                // A rewritten manifest counts its live entries' least; one with none has no sequence number to count.
                long? seq = drops.ByManifest.TryGetValue(i, out var dropped)
                    ? MinLiveSequenceNumber(drops.Reads[i], dropped)
                    : manifest.MinSequenceNumber;
                if (seq is { } value && value < min)
                    min = value;
            }
            // And the files it adds at a data sequence number of their own.
            foreach (var file in AddedDataFiles)
            {
                if (DataSequenceNumberOf(file) is { } own && own < min)
                    min = own;
            }
            minDataSequenceNumber = min;
        }

        // Delete manifests.
        var dvTargets = new HashSet<string>(
            AddedDeleteFiles.Where(IsDeletionVector).Select(d => d.ReferencedDataFile!), StringComparer.Ordinal);
        for (int i = 0; i < manifests.Count; i++)
        {
            var manifest = manifests[i];
            if (manifest.Content != ManifestContent.Deletes || !HasLiveFiles(manifest))
                continue;
            bool byFilter = filter is not null && filter.MayMatch(manifest);
            bool aged = minDataSequenceNumber is { } m && manifest.MinSequenceNumber < m;
            bool dangling = IsMerging && removedDataPaths.Count > 0;
            if (namedDeletes.Count == 0 && !byFilter && !aged && !dangling && dvTargets.Count == 0)
                continue;

            var read = await ReadForRewriteAsync(current, parent!, manifest, ct).ConfigureAwait(false);
            drops.Reads[i] = read;
            for (int j = 0; j < read.Entries.Count; j++)
            {
                var entry = read.Entries[j];
                if (entry.Status == ManifestEntryStatus.Deleted)
                    continue;
                var file = entry.DataFile;
                var key = FileKey(file);
                long seq = entry.SequenceNumber ?? 0;
                bool drop;
                if (namedDeletes.Contains(key))
                {
                    found[key] = new TrackedFile(file, manifest.PartitionSpecId, seq);
                    drop = true;
                }
                else
                {
                    drop = (aged && seq > 0 && seq < minDataSequenceNumber!.Value)
                        || (dangling && file.FileFormat == FileFormat.Puffin && file.ReferencedDataFile is { } target
                            && removedDataPaths.Contains(target))
                        || (byFilter && Tracked(entry, manifest, filter, current) is var t
                            && filter!.MayMatch(t) && filter.AllRowsMatch(t));
                }
                if (drop)
                    drops.Drop(i, j);
                else if (IsDeletionVector(file) && dvTargets.Contains(file.ReferencedDataFile!))
                    throw new CommitValidationException(
                        $"Cannot add a deletion vector for {file.ReferencedDataFile}: the table already holds one, " +
                        $"{ConflictValidator.DvDescription(file)}, which the change does not remove. A data file has " +
                        "at most one: merge the new deletes into it and remove it in the same change.");
            }
        }

        // A file to remove that the table no longer holds means the change was planned against a state that has
        // since changed (another writer removed or rewrote it). Committing anyway would record a replacement for
        // rows that are already gone; retrying cannot help.
        var missing = namedData.Concat(namedDeletes).Where(k => !found.ContainsKey(k)).Distinct()
            .Select(DescribeKey).ToList();
        if (missing.Count > 0)
            throw new CommitValidationException(
                $"Cannot remove files the table does not contain: {string.Join(", ", missing.Take(5))}" +
                (missing.Count > 5 ? $" and {missing.Count - 5} more" : "") + ".");
        return drops;
    }

    /// <summary>An entry as a filter reads it: with its bounds decoded, and its spec and data sequence number.</summary>
    private static TrackedFile Tracked(ManifestEntry entry, ManifestListEntry manifest, RowFilter? filter, TableMetadata current) =>
        new(filter is null ? ManifestValues.WithDecodedBounds(entry.DataFile, BoundColumnTypes(current)) : filter.Decode(entry.DataFile),
            manifest.PartitionSpecId, entry.SequenceNumber ?? 0);

    private static IReadOnlyDictionary<int, PrimitiveType> BoundColumnTypes(TableMetadata table) =>
        ManifestValues.BoundColumnTypes(table.Schemas.First(s => s.SchemaId == table.CurrentSchemaId));

    /// <summary>The least data sequence number of the entries a rewrite keeps live, or null when it keeps none.</summary>
    private static long? MinLiveSequenceNumber(ManifestRead read, HashSet<int> dropped)
    {
        long? min = null;
        for (int j = 0; j < read.Entries.Count; j++)
        {
            if (read.Entries[j].Status == ManifestEntryStatus.Deleted || dropped.Contains(j))
                continue;
            if (read.Entries[j].SequenceNumber is { } seq && (min is null || seq < min))
                min = seq;
        }
        return min;
    }

    /// <summary>The location of a new manifest this change writes, unique across its attempts.</summary>
    private protected string NewManifestPath(string metadataDir) =>
        $"{metadataDir}/{Guid.NewGuid():N}-m{_manifestsWritten++}.avro";

    /// <summary>
    /// A base manifest's entries, with every inherited value filled in, for a rewrite. Manifests are immutable, so the
    /// read is cached by path and <c>first_row_id</c> for later attempts.
    /// </summary>
    private protected async ValueTask<ManifestRead> ReadForRewriteAsync(
        TableMetadata current, Snapshot parent, ManifestListEntry manifest, CancellationToken ct)
    {
        if (_reads.TryGetValue((manifest.ManifestPath, manifest.FirstRowId), out var cached))
            return cached;
        var decoded = await ManifestIO.ReadSnapshotManifestDecodedAsync(FileSystem, current, parent, manifest, ct)
            .ConfigureAwait(false);
        var read = new ManifestRead(manifest, ManifestCodec.Inherit(decoded, manifest), decoded.UnmodelledFields);
        _reads[(manifest.ManifestPath, manifest.FirstRowId)] = read;
        return read;
    }

    /// <summary>
    /// What a rewrite of a manifest without the <paramref name="dropped"/> entries holds. Nothing is written yet.
    /// </summary>
    private Rewrite PlanRewrite(ManifestRead read, HashSet<int> dropped)
    {
        // The rewrite of the same manifest without the same entries is planned (and written) once, and reused by later
        // attempts.
        string signature = string.Join(",", dropped.OrderBy(j => j).Select(j => j.ToString(CultureInfo.InvariantCulture)));
        var key = (read.Manifest.ManifestPath, read.Manifest.FirstRowId, signature);
        if (_rewrites.TryGetValue(key, out var cached))
            return cached;

        // Rewrite only if every field the manifest holds survives: a field the codec does not model would be
        // silently dropped from another engine's metadata.
        if (read.UnmodelledFields.Count > 0)
            throw new NotSupportedException(
                $"Cannot rewrite manifest '{read.Manifest.ManifestPath}': it holds fields this library does not " +
                $"model ({string.Join(", ", read.UnmodelledFields)}), and rewriting it would drop them.");

        // Entries move to a manifest of a new snapshot, so they can no longer inherit: every inherited value is
        // written out (row ids included, so a row's _row_id does not change), ADDED entries become EXISTING, and
        // entries the manifest already marked DELETED (informational only, for their own snapshot) are not carried.
        var entries = new List<ManifestEntry>(read.Entries.Count);
        var removed = new List<DataFile>();
        for (int j = 0; j < read.Entries.Count; j++)
        {
            var entry = read.Entries[j];
            if (entry.Status == ManifestEntryStatus.Deleted)
                continue;
            if (dropped.Contains(j))
            {
                removed.Add(entry.DataFile);
                entries.Add(entry with { Status = ManifestEntryStatus.Deleted, SnapshotId = SnapshotId });
            }
            else
            {
                entries.Add(entry with { Status = ManifestEntryStatus.Existing });
            }
        }

        var rewrite = new Rewrite(entries, MinLiveSequenceNumber(read, dropped), removed);
        _rewrites[key] = rewrite;
        return rewrite;
    }

    /// <summary>Encodes a planned rewrite, once, and returns its manifest-list entry. It is written once a manifest list
    /// names it.</summary>
    private ManifestListEntry StageRewrite(
        TableMetadata current, ManifestListEntry manifest, Rewrite rewrite, string metadataDir)
    {
        // A table upgraded between attempts needs the rewrite in its new manifest format, as for new files.
        if (rewrite.Written is { } written && rewrite.WrittenFormatVersion == current.FormatVersion)
            return written;

        string path = NewManifestPath(metadataDir);
        var options = ManifestWriteOptions.For(current, manifest.PartitionSpecId, manifest.Content) with { RewritesExistingManifest = true };
        long length = Stage(path, rewrite.Entries, options);
        var live = rewrite.Entries.Where(e => e.Status != ManifestEntryStatus.Deleted).ToList();
        var gone = rewrite.Entries.Where(e => e.Status == ManifestEntryStatus.Deleted).ToList();
        rewrite.Written = manifest with
        {
            ManifestPath = path,
            ManifestLength = length,
            AddedDataFilesCount = 0,
            ExistingDataFilesCount = live.Count,
            DeletedDataFilesCount = gone.Count,
            AddedRowsCount = 0,
            ExistingRowsCount = live.Sum(e => e.DataFile.RecordCount),
            DeletedRowsCount = gone.Sum(e => e.DataFile.RecordCount),
            // Every entry that had a row id now carries it. One that had none (a manifest written before an upgrade to
            // v3) still inherits one, as in Iceberg Java, from the new first_row_id: the manifest's own is cleared with
            // every attempt, below, and a new one given when the list is written, as Java gives one to every manifest
            // it rewrites.
            // The partition summaries still bound what is left, so they are kept.
        };
        rewrite.WrittenFormatVersion = current.FormatVersion;
        return rewrite.Written;
    }

    /// <summary>
    /// A carried manifest with all six file and row counts. A v1 manifest list may leave them out, but a v2 or v3 list
    /// requires them, and a v3 commit sizes a manifest's row-id range by them: the manifest's own entries are counted
    /// then, as Iceberg Java's <c>SnapshotProducer.addMetadata</c> counts them.
    /// </summary>
    private async ValueTask<ManifestListEntry> WithCountsAsync(
        TableMetadata current, Snapshot parent, ManifestListEntry manifest, CancellationToken ct)
    {
        if (manifest is { AddedDataFilesCount: not null, ExistingDataFilesCount: not null, DeletedDataFilesCount: not null,
                AddedRowsCount: not null, ExistingRowsCount: not null, DeletedRowsCount: not null })
            return manifest;

        var entries = (await ManifestIO.ReadSnapshotManifestDecodedAsync(FileSystem, current, parent, manifest, ct)
            .ConfigureAwait(false)).Entries;
        List<ManifestEntry> With(ManifestEntryStatus status) => entries.Where(e => e.Status == status).ToList();
        var (added, existing, deleted) = (With(ManifestEntryStatus.Added), With(ManifestEntryStatus.Existing), With(ManifestEntryStatus.Deleted));
        return manifest with
        {
            AddedDataFilesCount = added.Count,
            ExistingDataFilesCount = existing.Count,
            DeletedDataFilesCount = deleted.Count,
            AddedRowsCount = added.Sum(e => e.DataFile.RecordCount),
            ExistingRowsCount = existing.Sum(e => e.DataFile.RecordCount),
            DeletedRowsCount = deleted.Sum(e => e.DataFile.RecordCount),
        };
    }

    /// <summary>Whether a manifest may hold ADDED or EXISTING files: an unknown (v1) count may.</summary>
    private static bool HasLiveFiles(ManifestListEntry manifest) =>
        manifest.AddedDataFilesCount is not 0 || manifest.ExistingDataFilesCount is not 0;

    /// <summary>
    /// Iceberg Java's check in <c>SnapshotProducer.apply</c>: a <c>replace</c> snapshot may not add more records than it
    /// removes, since it only rewrites rows the table already holds.
    /// </summary>
    internal static InvalidOperationException ReplaceAddsRecords(long added, long replaced) =>
        new($"Invalid REPLACE operation: {added} added records > {replaced} replaced records");

    private static void ThrowIfReplaceAddsRecords(Dictionary<string, string> summary)
    {
        if (!string.Equals(summary["operation"], "replace", StringComparison.Ordinal))
            return;
        long Count(string key) =>
            summary.TryGetValue(key, out var text) ? long.Parse(text, NumberStyles.Integer, CultureInfo.InvariantCulture) : 0;
        long added = Count("added-records"), deleted = Count("deleted-records");
        if (added > deleted)
            throw ReplaceAddsRecords(added, deleted);
    }

    /// <summary>The snapshot summary, as Iceberg Java's <c>SnapshotSummary</c> builds it.</summary>
    private Dictionary<string, string> Summary(
        int pinnedSpecId, Snapshot? parent, IReadOnlyList<DataFile> removed, int created, int kept, int replaced,
        long? entriesProcessed)
    {
        var m = new SummaryMetrics();
        // A partition is a spec and a tuple, as Java's SnapshotSummary keys it.
        var partitions = new HashSet<(int, PartitionData)>();
        foreach (var file in AddedDataFiles.Concat(AddedDeleteFiles))
        {
            m.Add(file, added: true);
            partitions.Add((file.SpecId ?? pinnedSpecId, file.Partition ?? PartitionData.Empty));
        }
        foreach (var file in removed)
        {
            m.Add(file, added: false);
            // A removed file was read from its manifest, whose spec it carries.
            partitions.Add((file.SpecId!.Value, file.Partition ?? PartitionData.Empty));
        }

        var summary = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["operation"] = Operation,
            ["manifests-created"] = Format(created),
            ["manifests-kept"] = Format(kept),
            ["manifests-replaced"] = Format(replaced),
        };
        if (entriesProcessed is { } processed)
            summary["entries-processed"] = Format(processed);
        m.AddTo(summary);
        summary["changed-partition-count"] = Format(partitions.Count);

        // Totals carry forward from the parent's summary; one it leaves out stays out, as a total built on an
        // unknown one would be wrong. A table with no snapshot starts from zero.
        var previous = parent?.Summary;
        void Total(string key, long added, long removedCount)
        {
            string? text = null;
            if (previous is null)
                text = "0";
            else
                previous.TryGetValue(key, out text);
            if (text is not null && long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var total)
                && total + added - removedCount is var value and >= 0)
                summary[key] = Format(value);
        }
        Total("total-records", m.AddedRecords, m.DeletedRecords);
        Total("total-files-size", m.AddedSize, m.RemovedSize);
        Total("total-data-files", m.AddedDataFiles, m.DeletedDataFiles);
        Total("total-delete-files", m.AddedDeleteFiles, m.RemovedDeleteFiles);
        Total("total-position-deletes", m.AddedPositionDeletes, m.RemovedPositionDeletes);
        Total("total-equality-deletes", m.AddedEqualityDeletes, m.RemovedEqualityDeletes);

        // Who wrote the snapshot, as Java adds its EnvironmentContext. A property the change set wins over the host's.
        foreach (var property in IcebergEnvironment.Properties)
            summary[property.Key] = property.Value;
        foreach (var property in _properties)
            summary[property.Key] = property.Value;
        if (ChangeSummaryProperties is { } own)
        {
            foreach (var property in own)
                summary[property.Key] = property.Value;
        }
        return summary;
    }

    private static string Format(long value) => value.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// Where a commit writes its manifests and manifest list (see <see cref="MetadataFileLocations"/>):
    /// <c>write.metadata.path</c> when the table sets it, else <c>&lt;location&gt;/metadata</c>, as an absolute
    /// location so other engines can read it. Each attempt reads it from the metadata it is based on, as Java reads
    /// it from the refreshed table; a manifest keeps the path its first attempt gave it.
    /// </summary>
    private string MetadataDirectory(TableMetadata metadata) =>
        IgnoresWriteMetadataPath
            ? MetadataFileLocations.DefaultDirectory(metadata).ToString()
            : MetadataFileLocations.Directory(metadata);

    /// <summary>
    /// When set, manifests and manifest lists go under <c>&lt;location&gt;/metadata</c> even when the table sets
    /// <c>write.metadata.path</c>. For the Delta UniForm converter, which writes Iceberg metadata in the Hadoop layout
    /// and has always kept it there.
    /// </summary>
    internal bool IgnoresWriteMetadataPath { get; set; }

    private const string DvKeySeparator = "\u0000";

    /// <summary>Whether <paramref name="file"/> is a deletion vector (Java's <c>ContentFileUtil.isDV</c>: a Puffin
    /// position delete), which applies to the one data file it references.</summary>
    internal static bool IsDeletionVector(DataFile file) =>
        file.Content == FileContent.PositionDeletes && file.FileFormat == FileFormat.Puffin && file.ReferencedDataFile is not null;

    /// <summary>
    /// How a change names a file to remove. Several deletion vectors can share one Puffin file, each at its own
    /// offset, so a DV is its path, content offset and content size, as Iceberg Java's <c>DeleteFileSet</c> tells
    /// delete files apart; any other file is its path.
    /// </summary>
    private protected static string FileKey(DataFile file) =>
        file.ContentOffset is { } offset
            ? file.FilePath + DvKeySeparator + offset.ToString(CultureInfo.InvariantCulture)
                + DvKeySeparator + file.ContentSizeInBytes?.ToString(CultureInfo.InvariantCulture)
            : file.FilePath;

    /// <summary>A <see cref="FileKey"/> as a message names it.</summary>
    private static string DescribeKey(string key)
    {
        var parts = key.Split(DvKeySeparator[0]);
        return parts.Length < 3
            ? key
            : $"{parts[0]} @ offset {parts[1]}" + (parts[2].Length > 0 ? $" (size {parts[2]})" : "");
    }

    /// <summary>Java's <c>commit.manifest-merge.enabled</c>, read as Java's <c>Boolean.parseBoolean</c> reads it.</summary>
    private static bool ManifestMergeEnabled(TableMetadata table) =>
        !table.Properties.TryGetValue("commit.manifest-merge.enabled", out var value)
        || string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// <para>Refuses new files whose spec (their own, or else <paramref name="pinnedSpecId"/>) <paramref name="table"/>
    /// does not have, cannot write, or that their partition tuple does not fit. Iceberg Java's producers look up a new
    /// file's spec when it is added, and its file builders are bound to a spec.</para>
    /// <para>A spec the table does not have is an <see cref="ArgumentException"/> when a file is added, and a
    /// <see cref="CommitValidationException"/> at a commit (<paramref name="atCommit"/>): the table lost it since.</para>
    /// </summary>
    private static void ThrowIfNotFit(TableMetadata table, IEnumerable<DataFile> files, int pinnedSpecId, bool atCommit)
    {
        foreach (var group in files.GroupBy(f => f.SpecId ?? pinnedSpecId))
        {
            int specId = group.Key;
            var spec = table.PartitionSpecs.FirstOrDefault(s => s.SpecId == specId);
            if (spec is null)
            {
                string message = $"Cannot add '{group.First().FilePath}' to table {table.TableUuid}: it was written for " +
                    $"partition spec {specId}, which the table {(atCommit ? "no longer has" : "does not have")}.";
                throw atCommit ? new CommitValidationException(message) : new ArgumentException(message);
            }

            // A reader must accept a partition spec with a transform it does not know, but the spec forbids committing
            // new files under one: their partition values cannot be derived or checked.
            var unknown = spec.Fields.FirstOrDefault(f => f.Transform is UnknownTransform || f.SourceIds is { Count: > 1 });
            if (unknown is not null)
                throw new UnsupportedTableFeatureException(
                    $"Cannot add files to table {table.TableUuid}: partition spec {specId} has " +
                    $"field '{unknown.Name}' with transform '{(unknown.Transform is UnknownTransform u ? u.Name : unknown.Transform.GetType().Name)}', " +
                    "which this library does not know.");

            var partitionType = PartitionTypes.Resolve(spec, table);
            foreach (var file in group)
                PartitionTypes.ThrowIfNotFit(file.SpecId is null ? file with { SpecId = specId } : file, partitionType);
        }
    }

    /// <summary>
    /// Refuses a file to add that is encrypted, or whose location (or the data file a delete file references) is not
    /// an absolute file location; and, once the change is bound to a table (<c>BasedOn</c>), one whose partition does
    /// not fit its spec there.
    /// </summary>
    private protected void ValidateNewFile(DataFile file, string parameterName)
    {
        if (file is null) throw new ArgumentNullException(parameterName);

        // A file with key metadata is encrypted. Listing it in a plaintext manifest would publish an encrypted file
        // the table cannot describe, and the next scan would refuse the table.
        if (file.KeyMetadata is not null)
            throw new UnsupportedTableFeatureException(
                $"Cannot add '{file.FilePath}': it is encrypted (it has key metadata), and table encryption " +
                "is not supported.");

        // The spec (v1 to v3) makes every file location absolute: a relative one would be read against whatever
        // base each engine chose, or not at all. A trailing '/' names a directory or prefix (#984).
        if (!LocationFileSystem.IsFileLocation(file.FilePath))
            throw new ArgumentException(
                $"Cannot add '{file.FilePath}': a file's location must be absolute (s3://..., file:/...) and " +
                "cannot end with a separator.", parameterName);
        if (file.ReferencedDataFile is { } referenced && !LocationFileSystem.IsFileLocation(referenced))
            throw new ArgumentException(
                $"Cannot add '{file.FilePath}': the data file it references, '{referenced}', must be an absolute " +
                "location that does not end with a separator.", parameterName);
        // Row ids are never negative; a kept one would otherwise be published as it is.
        if (file.FirstRowId is < 0)
            throw new ArgumentException(
                $"Cannot add '{file.FilePath}': its first row id, {file.FirstRowId}, is negative.", parameterName);

        if (_base is { } table)
            ThrowIfNotFit(table, [file], _specId!.Value, atCommit: false);
    }

    private sealed record NewManifest(ManifestListEntry Entry, int FormatVersion);

    /// <summary>Compares files by reference: a data sequence number is given to the file added, not to an equal one.</summary>
    private protected sealed class ReferenceEquality : IEqualityComparer<DataFile>
    {
        public static readonly ReferenceEquality Instance = new();

        public bool Equals(DataFile? x, DataFile? y) => ReferenceEquals(x, y);

        public int GetHashCode(DataFile obj) => System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(obj);
    }

    private sealed class Rewrite(IReadOnlyList<ManifestEntry> entries, long? minLiveSequenceNumber, IReadOnlyList<DataFile> removed)
    {
        public IReadOnlyList<ManifestEntry> Entries { get; } = entries;
        public long? MinLiveSequenceNumber { get; } = minLiveSequenceNumber;
        public IReadOnlyList<DataFile> Removed { get; } = removed;

        /// <summary>The rewritten manifest's list entry, once written.</summary>
        public ManifestListEntry? Written { get; set; }

        /// <summary>The format version <see cref="Written"/> was written in.</summary>
        public int WrittenFormatVersion { get; set; }
    }

    /// <summary>A base manifest's entries, after inheritance (DELETED ones included).</summary>
    private protected sealed record ManifestRead(ManifestListEntry Manifest, List<ManifestEntry> Entries, IReadOnlyList<string> UnmodelledFields);

    /// <summary>Which entries of which base manifests (by index in the list) an attempt drops, and the reads behind them.</summary>
    private sealed class Drops
    {
        public Dictionary<int, ManifestRead> Reads { get; } = [];
        public Dictionary<int, HashSet<int>> ByManifest { get; } = [];

        public void Drop(int manifest, int entry)
        {
            if (!ByManifest.TryGetValue(manifest, out var entries))
                ByManifest[manifest] = entries = [];
            entries.Add(entry);
        }
    }

    /// <summary>A manifest of the new snapshot. <c>Written</c>: this change wrote it, so it takes this snapshot's
    /// sequence number and id.</summary>
    private readonly record struct Planned(ManifestListEntry Entry, bool Written, long? MinLiveSequenceNumber);

    /// <summary>A manifest written by <see cref="ReplaceManifestsAsync"/>, with the least data sequence number of its
    /// live entries (null when it has none).</summary>
    private protected readonly record struct WrittenManifest(ManifestListEntry Entry, long? MinSequenceNumber);

    /// <summary>
    /// What <see cref="ReplaceManifestsAsync"/> did: the manifests it wrote, the base manifests they replace (by
    /// location), and how many entries it read (the summary's <c>entries-processed</c>).
    /// </summary>
    private protected sealed record ManifestReplacement(
        IReadOnlyList<WrittenManifest> Created, HashSet<string> ReplacedPaths, long EntriesProcessed);

    /// <summary>Iceberg Java's <c>SnapshotSummary.UpdateMetrics</c>: each written only when it is not zero.</summary>
    private sealed class SummaryMetrics
    {
        public long AddedDataFiles, DeletedDataFiles, AddedEqualityDeleteFiles, RemovedEqualityDeleteFiles;
        public long AddedPositionDeleteFiles, RemovedPositionDeleteFiles, AddedDeleteFiles, RemovedDeleteFiles;
        public long AddedDvs, RemovedDvs, AddedRecords, DeletedRecords, AddedSize, RemovedSize;
        public long AddedPositionDeletes, RemovedPositionDeletes, AddedEqualityDeletes, RemovedEqualityDeletes;

        public void Add(DataFile file, bool added)
        {
            // A DV is counted by its blob, not by the Puffin file it shares with others (Java's ScanTaskUtil.contentSizeInBytes).
            long size = file.FileFormat == FileFormat.Puffin && file.ContentSizeInBytes is { } blob ? blob : file.FileSizeInBytes;
            if (added) AddedSize += size;
            else RemovedSize += size;

            switch (file.Content)
            {
                case FileContent.Data:
                    if (added) { AddedDataFiles++; AddedRecords += file.RecordCount; }
                    else { DeletedDataFiles++; DeletedRecords += file.RecordCount; }
                    break;
                case FileContent.PositionDeletes:
                    // A DV counts as a delete file and its rows as position deletes, but not as a position-delete file.
                    bool dv = file.FileFormat == FileFormat.Puffin;
                    if (added)
                    {
                        AddedDeleteFiles++;
                        if (dv) AddedDvs++; else AddedPositionDeleteFiles++;
                        AddedPositionDeletes += file.RecordCount;
                    }
                    else
                    {
                        RemovedDeleteFiles++;
                        if (dv) RemovedDvs++; else RemovedPositionDeleteFiles++;
                        RemovedPositionDeletes += file.RecordCount;
                    }
                    break;
                case FileContent.EqualityDeletes:
                    if (added) { AddedDeleteFiles++; AddedEqualityDeleteFiles++; AddedEqualityDeletes += file.RecordCount; }
                    else { RemovedDeleteFiles++; RemovedEqualityDeleteFiles++; RemovedEqualityDeletes += file.RecordCount; }
                    break;
            }
        }

        public void AddTo(Dictionary<string, string> summary)
        {
            void Put(string key, long value)
            {
                if (value > 0)
                    summary[key] = Format(value);
            }
            Put("added-data-files", AddedDataFiles);
            Put("deleted-data-files", DeletedDataFiles);
            Put("added-equality-delete-files", AddedEqualityDeleteFiles);
            Put("removed-equality-delete-files", RemovedEqualityDeleteFiles);
            Put("added-position-delete-files", AddedPositionDeleteFiles);
            Put("removed-position-delete-files", RemovedPositionDeleteFiles);
            Put("added-delete-files", AddedDeleteFiles);
            Put("removed-delete-files", RemovedDeleteFiles);
            Put("added-dvs", AddedDvs);
            Put("removed-dvs", RemovedDvs);
            Put("added-records", AddedRecords);
            Put("deleted-records", DeletedRecords);
            Put("added-files-size", AddedSize);
            Put("removed-files-size", RemovedSize);
            Put("added-position-deletes", AddedPositionDeletes);
            Put("removed-position-deletes", RemovedPositionDeletes);
            Put("added-equality-deletes", AddedEqualityDeletes);
            Put("removed-equality-deletes", RemovedEqualityDeletes);
        }
    }
}
