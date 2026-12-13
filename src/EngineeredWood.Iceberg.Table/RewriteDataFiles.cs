// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// <para>Compacts a table's data files: rewrites small files, oversized files and files carrying many deletes into
/// files near the target size, as Iceberg Java 1.12's <c>RewriteDataFiles</c> action does with its bin-pack strategy.
/// Readers see the same rows before and after; each commit is a <c>replace</c> snapshot.</para>
/// <para><b>Planning</b> (<see cref="PlanAsync"/>) follows Java's <c>BinPackRewriteFilePlanner</c>, with its options
/// and defaults. The branch's head is scanned with <see cref="Filter"/>. A file is a candidate when its size is below
/// the minimum (75% of the target) or above the maximum (180%), when at least <see cref="DeleteFileThreshold"/> delete
/// files apply to it, or when its deletion vectors and file-scoped position deletes remove at least
/// <see cref="DeleteRatioThreshold"/> (30%) of its rows. Candidates are grouped by partition (files of older specs
/// together) and packed, in scan order, into groups of at most <see cref="MaxFileGroupSizeBytes"/> (100 GiB). A group
/// is rewritten when it has at least <see cref="MinInputFiles"/> (5) files, more than the target size in two or more
/// files, more than the maximum size, or a file with too many deletes. <see cref="RewriteAll"/> rewrites every
/// file.</para>
/// <para><b>Rewriting</b> reads each group's rows with every delete applied (deletion vectors, position deletes and
/// equality deletes) and writes them under <see cref="OutputSpecId"/>, closing a file at the target size plus half the
/// way to the maximum. In a format-version 3 table the rows keep their <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c>, written into the new files as Java's Spark rewrite writes them. With
/// <see cref="Sort()"/> (Java's sort strategy) each group's rows are sorted, by the table's sort order or one given,
/// and cut into the files the group expects, in ascending ranges of the order. With <see cref="ZOrder(string[])"/>
/// (Java's z-order strategy) they are sorted by the z-value of the columns given, which interleaves their bits so that
/// rows near in every column land near one another.</para>
/// <para><b>Committing</b> replaces each group's files and their deletion vectors with the files written. Position-delete
/// and equality-delete files stay in the table, as in Java, unless <see cref="RemoveDanglingDeletes"/> asks for those
/// left applying to nothing to be removed after the rewrite. The new files keep the planned snapshot's data sequence
/// number (<see cref="UseStartingSequenceNumber"/>), so equality deletes committed meanwhile still apply to them; a
/// position delete or deletion vector committed meanwhile for a file being replaced fails the commit, which validates
/// from the planned snapshot. Without partial progress all groups go in one commit; with it
/// (<see cref="PartialProgress"/>), they are committed in batches as they are written, and a failed group or batch is
/// reported instead of thrown. A commit refused cleanly deletes the files it would have added; one whose outcome is
/// unknown leaves them.</para>
/// <para>Where it differs from Java: groups come in a fixed order (partitions as the scan meets them, where Java's are
/// in hash order); one group is rewritten at a time unless <see cref="MaxConcurrentFileGroupRewrites"/> says otherwise
/// (Java: 5); failed commits are counted against the batches actually committed; and a group's files are read whole,
/// with every delete file that applies to them.</para>
/// </summary>
/// <example>
/// <code>
/// var result = await new RewriteDataFiles(resolver).Filter(Expressions.Equal("day", 3)).ExecuteAsync(catalog, id);
/// </code>
/// </example>
public sealed class RewriteDataFiles
{
    private readonly StorageResolver _resolver;
    private Predicate _filter = Ex.True;
    private string? _branch;
    private long? _target, _min, _max, _maxGroupSize, _maxGroupCount;
    private int? _minInputFiles, _outputSpecId, _deleteFileThreshold, _maxFilesToRewrite;
    private double? _deleteRatioThreshold;
    private bool _rewriteAll;
    private RewriteJobOrder _jobOrder;
    private bool _useStartingSequenceNumber = true;
    private bool _partialProgress;
    private int _maxCommits = DefaultMaxCommits;
    private int? _maxFailedCommits;
    private int _maxConcurrent = 1;
    private readonly Dictionary<string, string> _properties = new(StringComparer.Ordinal);
    private bool _sort;
    private SortOrder? _sortOrder;
    private double? _compressionFactor;
    private string[]? _zOrderColumns;
    private bool _zOrderCaseSensitive;
    private int? _varLengthContribution, _maxOutputSize;
    private long _sortBufferBytes = DefaultSortBufferBytes;
    private string? _spillDirectory;
    private bool _removeDanglingDeletes;

    /// <summary>The default <see cref="SortBufferBytes"/>: 256 MiB.</summary>
    public const long DefaultSortBufferBytes = 256L * 1024 * 1024;

    /// <summary>Java's default <c>partial-progress.max-commits</c>.</summary>
    public const int DefaultMaxCommits = 10;

    /// <summary>For tests: runs after a group is written, before it is committed.</summary>
    internal Func<RewriteFileGroup, CancellationToken, Task>? AfterGroupWritten { get; set; }

    /// <summary>Creates a compaction that reads and writes the table's files through <paramref name="resolver"/>.</summary>
    public RewriteDataFiles(StorageResolver resolver)
    {
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
    }

    /// <summary>Considers only files that may hold rows matching <paramref name="filter"/>; called again, the filters
    /// are ANDed, as in Java. A file is rewritten whole, rows the filter does not match included.</summary>
    public RewriteDataFiles Filter(Predicate filter)
    {
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        _filter = _filter is TruePredicate ? filter : Ex.And(_filter, filter);
        return this;
    }

    /// <summary>Compacts <paramref name="branch"/> instead of <c>main</c>; it must exist.</summary>
    public RewriteDataFiles ToBranch(string branch)
    {
        _branch = branch ?? throw new ArgumentNullException(nameof(branch), "Invalid branch name: null");
        return this;
    }

    /// <summary><c>target-file-size-bytes</c>: the size to aim for; the table's <c>write.target-file-size-bytes</c>
    /// (512 MiB) by default.</summary>
    public RewriteDataFiles TargetFileSizeBytes(long bytes) { _target = bytes; return this; }

    /// <summary><c>min-file-size-bytes</c>: smaller files are rewritten; 75% of the target by default.</summary>
    public RewriteDataFiles MinFileSizeBytes(long bytes) { _min = bytes; return this; }

    /// <summary><c>max-file-size-bytes</c>: larger files are rewritten; 180% of the target by default.</summary>
    public RewriteDataFiles MaxFileSizeBytes(long bytes) { _max = bytes; return this; }

    /// <summary><c>min-input-files</c>: a group of this many files (and at least two) is rewritten; 5 by default.</summary>
    public RewriteDataFiles MinInputFiles(int count) { _minInputFiles = count; return this; }

    /// <summary><c>rewrite-all</c>: rewrites every file the filter selects, whatever its size or deletes.</summary>
    public RewriteDataFiles RewriteAll(bool rewriteAll = true) { _rewriteAll = rewriteAll; return this; }

    /// <summary><c>max-file-group-size-bytes</c>: the most input one group holds; 100 GiB by default.</summary>
    public RewriteDataFiles MaxFileGroupSizeBytes(long bytes) { _maxGroupSize = bytes; return this; }

    /// <summary><c>max-file-group-input-files</c>: the most files one group holds; unlimited by default.</summary>
    public RewriteDataFiles MaxFileGroupInputFiles(long count) { _maxGroupCount = count; return this; }

    /// <summary><c>delete-file-threshold</c>: a file with at least this many delete files is rewritten; unlimited
    /// by default. Every kind of delete file counts.</summary>
    public RewriteDataFiles DeleteFileThreshold(int count) { _deleteFileThreshold = count; return this; }

    /// <summary><c>delete-ratio-threshold</c>: a file whose deletion vector or file-scoped position deletes remove at
    /// least this share of its rows is rewritten; 0.3 by default.</summary>
    public RewriteDataFiles DeleteRatioThreshold(double ratio) { _deleteRatioThreshold = ratio; return this; }

    /// <summary><c>max-files-to-rewrite</c>: rewrites at most this many files, cutting the group that crosses it
    /// short and dropping the groups after it.</summary>
    public RewriteDataFiles MaxFilesToRewrite(int count) { _maxFilesToRewrite = count; return this; }

    /// <summary><c>output-spec-id</c>: the partition spec to write under; the table's default by default.</summary>
    public RewriteDataFiles OutputSpecId(int specId) { _outputSpecId = specId; return this; }

    /// <summary><c>rewrite-job-order</c>: the order groups are rewritten and committed in.</summary>
    public RewriteDataFiles JobOrder(RewriteJobOrder order) { _jobOrder = order; return this; }

    /// <summary><c>use-starting-sequence-number</c> (on by default): the new files keep the planned snapshot's data
    /// sequence number, so equality deletes committed meanwhile apply to them and do not fail the commit. Off, they
    /// take the commit's, and any delete file committed meanwhile for a replaced file fails it. Ignored in format
    /// version 1.</summary>
    public RewriteDataFiles UseStartingSequenceNumber(bool use) { _useStartingSequenceNumber = use; return this; }

    /// <summary>
    /// <c>partial-progress.enabled</c>: commits groups in up to <paramref name="maxCommits"/> batches as they are
    /// written, so that one group or batch failing does not lose the others. The run throws only when more than
    /// <paramref name="maxFailedCommits"/> batches fail (by default, <paramref name="maxCommits"/>).
    /// </summary>
    public RewriteDataFiles PartialProgress(bool enabled = true, int maxCommits = DefaultMaxCommits, int? maxFailedCommits = null)
    {
        _partialProgress = enabled;
        _maxCommits = maxCommits;
        _maxFailedCommits = maxFailedCommits;
        return this;
    }

    /// <summary><c>max-concurrent-file-group-rewrites</c>: how many groups are written at once; 1 by default (Java:
    /// 5), since each holds its open files' row groups in memory.</summary>
    public RewriteDataFiles MaxConcurrentFileGroupRewrites(int count) { _maxConcurrent = count; return this; }

    /// <summary>
    /// Rewrites with Java's sort strategy, by the table's default sort order. Files are chosen and grouped as for
    /// bin-pack; each group's rows are sorted, and written as <see cref="RewriteFileGroup.ExpectedOutputFiles"/> files
    /// of ascending key ranges, each recording the sort order's id.
    /// </summary>
    /// <remarks>Java checks for a sort order when <c>sort()</c> is called; here the table is not known until
    /// <see cref="PlanAsync"/> or <see cref="ExecuteAsync"/>, which refuse an unsorted table with Java's message.</remarks>
    /// <exception cref="ArgumentException">A sort was already asked for.</exception>
    public RewriteDataFiles Sort()
    {
        EnsureRewriteModeNotSet();
        _sort = true;
        return this;
    }

    /// <summary>
    /// Rewrites with Java's sort strategy, by <paramref name="order"/>, whose fields name columns of the table's current
    /// schema. The new files record the id of the table's sort order with the same fields, or 0 when it has none.
    /// </summary>
    /// <exception cref="ArgumentException">A sort was already asked for, or <paramref name="order"/> is null or has no
    /// fields.</exception>
    public RewriteDataFiles Sort(SortOrder order)
    {
        EnsureRewriteModeNotSet();
        if (order is null || order.Fields.Count == 0)
            throw new ArgumentException("Cannot sort data without a valid sort order, the provided sort order is null or empty");
        _sort = true;
        _sortOrder = order;
        return this;
    }

    /// <summary>
    /// <para>Rewrites with Java's z-order strategy, by <paramref name="columns"/>, named as in the table's current schema
    /// (case ignored). Files are chosen and grouped as for bin-pack; each group's rows are sorted by their z-value and
    /// written as <see cref="RewriteFileGroup.ExpectedOutputFiles"/> files of ascending z-value ranges.</para>
    /// <para>The z-value interleaves the bits of each column's value, encoded to sort as the value does: 8 bytes for a
    /// number, date, timestamp or boolean, and <see cref="VarLengthContribution"/> bytes (8 by default) of a string,
    /// uuid (its text), binary or fixed value. Columns the table is identity-partitioned by are skipped, as their values
    /// are constant within a partition. The new files record sort order 0, as Java's do.</para>
    /// </summary>
    /// <remarks>Java checks the columns when <c>zOrder</c> is called; here the table is not known until
    /// <see cref="PlanAsync"/> or <see cref="ExecuteAsync"/>, which refuse an unknown column with Java's message. A
    /// column of another type (decimal, time, a struct, list or map) or a nested column is refused there too; Java fails
    /// each group as it rewrites it.</remarks>
    /// <exception cref="ArgumentException">A sort or z-order was already asked for, or no columns are given.</exception>
    public RewriteDataFiles ZOrder(params string[] columns) => ZOrder(caseSensitive: false, columns);

    /// <summary>Rewrites with Java's z-order strategy, matching <paramref name="columns"/>' names case-sensitively or not
    /// as Spark's <c>spark.sql.caseSensitive</c> does; see <see cref="ZOrder(string[])"/>.</summary>
    /// <exception cref="ArgumentException">A sort or z-order was already asked for, or no columns are given.</exception>
    public RewriteDataFiles ZOrder(bool caseSensitive, params string[] columns)
    {
        EnsureRewriteModeNotSet();
        if (columns is null || columns.Length == 0)
            throw new ArgumentException("Cannot ZOrder when no columns are specified");
        if (columns.Any(c => c is null))
            throw new ArgumentNullException(nameof(columns), "A z-order column name is null.");
        _zOrderColumns = [.. columns];
        _zOrderCaseSensitive = caseSensitive;
        return this;
    }

    /// <summary><c>var-length-contribution</c>, for a z-order: the bytes of a string, uuid, binary or fixed value the
    /// z-value takes; 8 by default.</summary>
    public RewriteDataFiles VarLengthContribution(int bytes) { _varLengthContribution = bytes; return this; }

    /// <summary><c>max-output-size</c>, for a z-order: the most bytes of a z-value, cutting off the columns' last bits;
    /// unlimited by default.</summary>
    public RewriteDataFiles MaxOutputSize(int bytes) { _maxOutputSize = bytes; return this; }

    /// <summary><c>compression-factor</c>, for a sort: how much larger (or smaller) the output is expected to be than the
    /// input, which scales the files each group expects to write; 1.0 by default.</summary>
    public RewriteDataFiles CompressionFactor(double factor) { _compressionFactor = factor; return this; }

    /// <summary>
    /// For a sort or z-order: about how many bytes of a group's rows are held in memory (in their Arrow form, with their
    /// z-values) before they are sorted and spilled to a temporary file; 256 MiB by default. A group that fits is sorted
    /// without spilling. Each group being rewritten at once has a buffer of its own.
    /// </summary>
    public RewriteDataFiles SortBufferBytes(long bytes)
    {
        if (bytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(bytes), bytes, "The sort buffer must be positive.");
        _sortBufferBytes = bytes;
        return this;
    }

    /// <summary>For a sort or z-order: the local directory spilled rows go to, in a directory of their own that is deleted once the
    /// group is written; the system's temporary directory by default.</summary>
    public RewriteDataFiles SpillDirectory(string directory)
    {
        _spillDirectory = directory ?? throw new ArgumentNullException(nameof(directory));
        return this;
    }

    private void EnsureRewriteModeNotSet()
    {
        if (_sort || _zOrderColumns is not null)
            throw new ArgumentException($"Cannot set rewrite mode, it has already been set to {Rewriter}");
    }

    /// <summary>The rewriter's description, as Java's messages name it.</summary>
    private string Rewriter => _sort ? RewriteOptions.Sort : _zOrderColumns is not null ? RewriteOptions.ZOrder : RewriteOptions.BinPack;

    /// <summary>Java's sort field for the z-value column, <c>ICEZVALUE</c> (field id 0) ascending, nulls last.</summary>
    internal static readonly SortField ZValueSortField =
        new(0, Transform.Identity, SortDirection.Asc, NullOrder.NullsLast);

    /// <summary>The z-order columns asked for, checked against the table's current schema and spec.</summary>
    private IReadOnlyList<NestedField>? ResolveZOrder(Table table)
    {
        if (_zOrderColumns is null)
            return null;
        var metadata = table.Metadata;
        var schema = metadata.Schemas.First(s => s.SchemaId == metadata.CurrentSchemaId);
        var spec = metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId);
        return Writing.ZOrder.ResolveColumns(schema, spec, _zOrderColumns, _zOrderCaseSensitive);
    }

    /// <summary>
    /// The sort order asked for, checked against the table: the table's default order for <see cref="Sort()"/>. Its
    /// fields must name primitive columns of the current schema that take their transforms.
    /// </summary>
    private IReadOnlyList<SortField>? ResolveSortOrder(Table table)
    {
        if (!_sort)
            return null;
        var metadata = table.Metadata;
        IReadOnlyList<SortField> fields;
        if (_sortOrder is not null)
        {
            fields = _sortOrder.Fields;
        }
        else
        {
            fields = metadata.SortOrders.FirstOrDefault(o => o.OrderId == metadata.DefaultSortOrderId)?.Fields ?? [];
            if (fields.Count == 0)
                throw new ArgumentException(
                    $"Cannot sort data without a valid sort order, table '{table.Identifier}' is unsorted and no sort order is provided");
        }

        var schema = metadata.Schemas.First(s => s.SchemaId == metadata.CurrentSchemaId);
        _ = new Writing.SortKeys(schema, fields);
        return fields;
    }

    /// <summary>
    /// After the rewrite, removes the delete files left applying to no live data file, with
    /// <see cref="EngineeredWood.Iceberg.RemoveDanglingDeletes"/> on the same branch, as Java's
    /// <c>remove-dangling-deletes</c> option (off by default) does. It runs even when nothing is rewritten, but not
    /// on a table with no snapshot or after a rewrite that threw. Its commit is a <c>replace</c> snapshot of its own,
    /// without the <see cref="SnapshotProperty"/> values, as in Java.
    /// <para>Unlike Java, a failure of this step, once the rewrite has committed a snapshot, is reported in
    /// <see cref="RewriteDataFilesResult.DanglingDeletesError"/> rather than thrown, so the rewrite's result is not
    /// lost. When the rewrite committed nothing, the failure is thrown, as in Java; so is a cancellation, always.</para>
    /// </summary>
    public RewriteDataFiles RemoveDanglingDeletes(bool enabled = true) { _removeDanglingDeletes = enabled; return this; }

    /// <summary>Sets a property in each commit's snapshot summary.</summary>
    public RewriteDataFiles SnapshotProperty(string key, string value)
    {
        _properties[key ?? throw new ArgumentNullException(nameof(key))] = value ?? throw new ArgumentNullException(nameof(value));
        return this;
    }

    /// <summary>Finds the groups to rewrite, writing and committing nothing.</summary>
    /// <exception cref="ArgumentException">An option is out of range, checked as Java checks it, with its message;
    /// or the branch does not exist.</exception>
    public async Task<RewriteDataFilesPlan> PlanAsync(
        ICatalog catalog, TableIdentifier identifier, CancellationToken cancellationToken = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        var table = await catalog.LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        return await PlanTableAsync(table, cancellationToken).ConfigureAwait(false);
    }

    private async Task<RewriteDataFilesPlan> PlanTableAsync(Table table, CancellationToken cancellationToken)
    {
        var metadata = table.Metadata;
        // Java refuses an unsorted table as sort() is called, before any option is checked or the table's snapshot
        // looked at.
        ResolveSortOrder(table);
        ResolveZOrder(table);
        var options = RewriteOptions.Resolve(
            metadata, _target, _min, _max, _minInputFiles, _rewriteAll, _maxGroupSize, _maxGroupCount, _outputSpecId,
            _deleteFileThreshold, _deleteRatioThreshold, _maxFilesToRewrite, _jobOrder, Rewriter, _compressionFactor,
            _varLengthContribution, _maxOutputSize);
        if (_maxConcurrent < 1)
            throw new ArgumentException(
                $"Cannot set max-concurrent-file-group-rewrites to {_maxConcurrent}, the value must be positive.");
        if (_partialProgress && _maxCommits <= 0)
            throw new ArgumentException(
                $"Cannot set partial-progress.max-commits to {_maxCommits}, the value must be positive when partial-progress.enabled is true");

        // As Java: a table with no current snapshot has nothing to rewrite, and a branch must exist.
        if (metadata.CurrentSnapshotId is null or -1)
            return new RewriteDataFilesPlan(table, null, []);
        string branch = _branch ?? SnapshotRefs.MainBranch;
        if (!metadata.Refs.TryGetValue(branch, out var head))
            throw new ArgumentException($"Cannot rewrite data files for branch {branch}: branch does not exist");
        // Refused here, before any file is written. Java plans and writes, and its commit then refuses the tag
        // without deleting what it wrote.
        if (head.Type != SnapshotRefType.Branch)
            throw new ArgumentException($"Cannot commit to '{branch}': it is a tag, not a branch.");

        var scan = new TableScan(metadata, _resolver).UseRef(branch).Filter(_filter);
        var plan = await scan.PlanFilesAsync(cancellationToken).ConfigureAwait(false);
        // Each file with every delete file its snapshot applies to it, and no residual (Java's ignoreResiduals).
        var tasks = (await RowLevelOperation.WithEveryDeleteAsync(metadata, _resolver, plan, cancellationToken)
            .ConfigureAwait(false)).Select(t => t.Task).ToList();
        var currentSpec = metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId);
        var groups = RewriteDataFilesPlanner.Plan(tasks, currentSpec, options);
        return new RewriteDataFilesPlan(table, head.SnapshotId, groups);
    }

    /// <summary>Plans, rewrites and commits.</summary>
    /// <param name="catalog">The catalog holding the table.</param>
    /// <param name="identifier">The table.</param>
    /// <param name="retry">Retry limits for each commit; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentException">An option is out of range, or the branch does not exist.</exception>
    /// <exception cref="CommitValidationException">Without partial progress: a position delete or deletion vector
    /// committed since planning applies to a replaced file. The files written are deleted.</exception>
    /// <exception cref="InvalidOperationException">With partial progress: more batches failed than allowed.</exception>
    public async Task<RewriteDataFilesResult> ExecuteAsync(
        ICatalog catalog, TableIdentifier identifier, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        var table = await catalog.LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var plan = await PlanTableAsync(table, cancellationToken).ConfigureAwait(false);
        RewriteDataFilesResult result;
        if (plan.Groups.Count == 0)
        {
            result = new RewriteDataFilesResult(table, [], [], []);
        }
        else
        {
            var run = new Run(this, catalog, identifier, plan, retry);
            result = _partialProgress
                ? await run.WithPartialProgressAsync(cancellationToken).ConfigureAwait(false)
                : await run.AllAtOnceAsync(cancellationToken).ConfigureAwait(false);
        }

        // As Java: not on a table with no snapshot, which returns before planning.
        if (!_removeDanglingDeletes || plan.StartingSnapshotId is null)
            return result;
        return await RemoveDanglingDeletesAsync(catalog, identifier, retry, result, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Java's <c>executeRemoveDanglingDeletes</c>. A failure after the rewrite committed a snapshot is reported
    /// in the result instead of thrown, so the rewrite's result is not lost. When the rewrite committed nothing (an empty
    /// plan, or partial progress with no batch committed), there is nothing to lose: the failure is thrown, as in Java.
    /// A cancellation is always thrown.</summary>
    private async Task<RewriteDataFilesResult> RemoveDanglingDeletesAsync(
        ICatalog catalog, TableIdentifier identifier, CommitRetryOptions? retry, RewriteDataFilesResult result,
        CancellationToken cancellationToken)
    {
        try
        {
            var dangling = await new global::EngineeredWood.Iceberg.RemoveDanglingDeletes(_resolver).ToBranch(_branch ?? SnapshotRefs.MainBranch)
                .ExecuteAsync(catalog, identifier, retry, cancellationToken).ConfigureAwait(false);
            if (dangling.SnapshotId is not { } snapshotId)
                return result;
            return result with
            {
                Table = dangling.Table,
                SnapshotIds = [.. result.SnapshotIds, snapshotId],
                DanglingDeletesSnapshotId = snapshotId,
                RemovedDanglingDeleteFiles = dangling.RemovedDeleteFiles,
            };
        }
        catch (Exception e) when (e is not OperationCanceledException && result.SnapshotIds.Count > 0)
        {
            return result with { DanglingDeletesError = e };
        }
    }

    /// <summary>
    /// Java's <c>RewriteDataFilesCommitManager.commitFileGroups</c>: a <c>replace</c> of the groups' files and their
    /// deletion vectors with the files written, validated from <paramref name="start"/>, the new files keeping its
    /// data sequence number when <paramref name="useStartingSequenceNumber"/> (format version 2 and later).
    /// </summary>
    internal static RewriteFiles NewCommit(
        StorageResolver resolver, TableMetadata planned, long start, bool useStartingSequenceNumber, string? branch,
        IReadOnlyDictionary<string, string> properties,
        IEnumerable<(RewriteFileGroup Group, IReadOnlyList<DataFile> Files)> groups)
    {
        var rewrite = new RewriteFiles(resolver).BasedOn(planned).ValidateFromSnapshot(start);
        if (useStartingSequenceNumber && planned.FormatVersion >= 2)
            rewrite.DataSequenceNumber(planned.Snapshots.First(s => s.SnapshotId == start).SequenceNumber);
        foreach (var (group, files) in groups)
        {
            foreach (var task in group.Tasks)
                rewrite.DeleteFile(task.File);
            foreach (var file in files)
                rewrite.AddFile(file);
            foreach (var dv in group.DeletionVectors)
                rewrite.DeleteFile(dv.File);
        }
        foreach (var pair in properties)
            rewrite.Set(pair.Key, pair.Value);
        if (branch is not null)
            rewrite.ToBranch(branch);
        return rewrite;
    }

    /// <summary>One execution: the plan, the files written, the commits made.</summary>
    private sealed class Run
    {
        private readonly RewriteDataFiles _owner;
        private readonly ICatalog _catalog;
        private readonly TableIdentifier _identifier;
        private readonly RewriteDataFilesPlan _plan;
        private readonly CommitRetryOptions? _retry;
        private readonly TableMetadata _metadata;
        private readonly ITableFileSystem _fs;
        private readonly IcebergTableReader _reader;
        private readonly Schema _readSchema;
        private readonly bool _lineage;
        private readonly IReadOnlyList<SortField>? _sort;
        private readonly IReadOnlyList<NestedField>? _zOrder;
        private readonly int _sortOrderId;

        public Run(RewriteDataFiles owner, ICatalog catalog, TableIdentifier identifier, RewriteDataFilesPlan plan,
            CommitRetryOptions? retry)
        {
            _owner = owner;
            _catalog = catalog;
            _identifier = identifier;
            _plan = plan;
            _retry = retry;
            _metadata = plan.Table.Metadata;
            _fs = new LocationFileSystem(owner._resolver);
            _reader = new IcebergTableReader(_metadata, owner._resolver);
            _lineage = _metadata.FormatVersion >= 3;
            var schema = _metadata.Schemas.First(s => s.SchemaId == _metadata.CurrentSchemaId);
            _readSchema = _lineage
                ? new Schema(schema.SchemaId, [.. schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber])
                : schema;
            _sort = owner.ResolveSortOrder(plan.Table);
            _zOrder = owner.ResolveZOrder(plan.Table);
            // Java's output-sort-order-id: the table's order with the fields asked for, else unsorted (0). A z-order
            // asks for its z-value column (field id 0), which no table order names in practice.
            if (_sort is not null)
                _sortOrderId = SortOrderUtil.FindTableSortOrder(_metadata.SortOrders, _sort).OrderId;
            else if (_zOrder is not null)
                _sortOrderId = SortOrderUtil.FindTableSortOrder(_metadata.SortOrders, [ZValueSortField]).OrderId;
        }

        /// <summary>Java's <c>doExecute</c>: groups are written until one fails, then committed together.</summary>
        public async Task<RewriteDataFilesResult> AllAtOnceAsync(CancellationToken ct)
        {
            var written = new List<(RewriteFileGroup Group, IReadOnlyList<DataFile> Files)>();
            var gate = new object();
            try
            {
                await ForEachGroupAsync(stopOnFailure: true, async (group, token) =>
                {
                    var files = await WriteGroupAsync(group, token).ConfigureAwait(false);
                    lock (gate)
                        written.Add((group, files));
                }, ct).ConfigureAwait(false);
            }
            catch
            {
                // As Java: the groups written are deleted, and the failure is thrown.
                await DeleteAsync(written.SelectMany(w => w.Files)).ConfigureAwait(false);
                throw;
            }

            // Committed in plan order, whatever order they finished in.
            var order = _plan.Groups.Select((g, i) => (g, i)).ToDictionary(p => p.g, p => p.i);
            written.Sort((a, b) => order[a.Group].CompareTo(order[b.Group]));
            var (table, snapshotId) = await CommitOrCleanAsync(written, ct).ConfigureAwait(false);
            return new RewriteDataFilesResult(table, [snapshotId], written.Select(w => Result(w.Group, w.Files)).ToList(), []);
        }

        /// <summary>
        /// Java's <c>doExecuteWithPartialProgress</c>: written groups are committed in batches of
        /// <c>ceil(groups / max-commits)</c>, as they finish, one commit at a time. A group that fails to be written,
        /// or whose batch fails to commit, is reported. Too many failed batches throw.
        /// </summary>
        public async Task<RewriteDataFilesResult> WithPartialProgressAsync(CancellationToken ct)
        {
            int groupsPerCommit = (_plan.Groups.Count + _owner._maxCommits - 1) / _owner._maxCommits;
            int maxFailedCommits = _owner._maxFailedCommits ?? _owner._maxCommits;
            var pending = new List<(RewriteFileGroup Group, IReadOnlyList<DataFile> Files)>();
            var results = new List<FileGroupRewriteResult>();
            var failures = new List<FileGroupFailureResult>();
            var snapshots = new List<long>();
            var commitErrors = new List<Exception>();
            var gate = new object();
            var committer = new SemaphoreSlim(1, 1);
            Table? last = null;

            async Task CommitAsync(List<(RewriteFileGroup Group, IReadOnlyList<DataFile> Files)> batch, CancellationToken token)
            {
                try
                {
                    await committer.WaitAsync(token).ConfigureAwait(false);
                }
                catch
                {
                    // Canceled before its commit began: nothing can reference these files.
                    await DeleteAsync(batch.SelectMany(w => w.Files)).ConfigureAwait(false);
                    throw;
                }
                try
                {
                    var (table, snapshotId) = await CommitOrCleanAsync(batch, token).ConfigureAwait(false);
                    lock (gate)
                    {
                        last = table;
                        snapshots.Add(snapshotId);
                        results.AddRange(batch.Select(w => Result(w.Group, w.Files)));
                    }
                }
                catch (Exception e) when (e is not OperationCanceledException)
                {
                    // As Java: a failed commit is logged and the run goes on.
                    lock (gate)
                    {
                        commitErrors.Add(e);
                        failures.AddRange(batch.Select(w => new FileGroupFailureResult(w.Group.Info, w.Group.Tasks.Count, e)));
                    }
                }
                finally
                {
                    committer.Release();
                }
            }

            async Task DeletePendingAsync()
            {
                List<(RewriteFileGroup Group, IReadOnlyList<DataFile> Files)> left;
                lock (gate)
                {
                    left = [.. pending];
                    pending.Clear();
                }
                await DeleteAsync(left.SelectMany(w => w.Files)).ConfigureAwait(false);
            }

            try
            {
                await ForEachGroupAsync(stopOnFailure: false, async (group, token) =>
                {
                    IReadOnlyList<DataFile> files;
                    try
                    {
                        files = await WriteGroupAsync(group, token).ConfigureAwait(false);
                    }
                    catch (Exception e) when (e is not OperationCanceledException)
                    {
                        lock (gate)
                            failures.Add(new FileGroupFailureResult(group.Info, group.Tasks.Count, e));
                        return;
                    }

                    List<(RewriteFileGroup, IReadOnlyList<DataFile>)>? batch = null;
                    lock (gate)
                    {
                        pending.Add((group, files));
                        if (pending.Count >= groupsPerCommit)
                        {
                            batch = [.. pending];
                            pending.Clear();
                        }
                    }
                    if (batch is not null)
                        await CommitAsync(batch, token).ConfigureAwait(false);
                }, ct).ConfigureAwait(false);
            }
            catch
            {
                // Canceled: groups written but not yet in a batch were never committed. A batch whose commit had begun
                // keeps its files, as its outcome is unknown.
                await DeletePendingAsync().ConfigureAwait(false);
                throw;
            }

            if (pending.Count > 0)
            {
                List<(RewriteFileGroup Group, IReadOnlyList<DataFile> Files)> rest = [.. pending];
                pending.Clear();
                await CommitAsync(rest, ct).ConfigureAwait(false);
            }

            int failed = commitErrors.Count;
            if (failed > maxFailedCommits)
                throw new InvalidOperationException(
                    $"partial-progress.enabled is true but {failed} rewrite commits failed. This is more than the maximum " +
                    $"allowed failures of {maxFailedCommits}. Check the logs to determine why the individual commits " +
                    "failed. If this is persistent it may help to increase partial-progress.max-commits which will split " +
                    "the rewrite operation into smaller commits.",
                    new AggregateException(commitErrors));

            var order = _plan.Groups.Select((g, i) => (g.Info, i)).ToDictionary(p => p.Info, p => p.i);
            results.Sort((a, b) => order[a.Info].CompareTo(order[b.Info]));
            failures.Sort((a, b) => order[a.Info].CompareTo(order[b.Info]));
            return new RewriteDataFilesResult(last ?? _plan.Table, snapshots, results, failures);
        }

        /// <summary>
        /// Runs <paramref name="body"/> on each group in plan order, at most <c>max-concurrent-file-group-rewrites</c>
        /// at once. With <paramref name="stopOnFailure"/>, a failure starts no further group (those running finish), and
        /// the first failure is thrown once they have.
        /// </summary>
        private async Task ForEachGroupAsync(
            bool stopOnFailure, Func<RewriteFileGroup, CancellationToken, Task> body, CancellationToken ct)
        {
            int next = -1;
            Exception? first = null;
            async Task WorkerAsync()
            {
                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    if (stopOnFailure && Volatile.Read(ref first) is not null)
                        return;
                    int at = Interlocked.Increment(ref next);
                    if (at >= _plan.Groups.Count)
                        return;
                    try
                    {
                        await body(_plan.Groups[at], ct).ConfigureAwait(false);
                    }
                    catch (Exception e)
                    {
                        Interlocked.CompareExchange(ref first, e, null);
                        if (!stopOnFailure)
                            throw;
                        return;
                    }
                }
            }

            int workers = Math.Min(_owner._maxConcurrent, _plan.Groups.Count);
            await Task.WhenAll(Enumerable.Range(0, workers).Select(_ => Task.Run(WorkerAsync, ct))).ConfigureAwait(false);
            if (first is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(first).Throw();
        }

        /// <summary>Reads a group's live rows (with their lineage, in v3) and writes them as new files, sorted when a sort
        /// was asked for. A failure deletes the files already closed.</summary>
        private async Task<IReadOnlyList<DataFile>> WriteGroupAsync(RewriteFileGroup group, CancellationToken ct)
        {
            var files = _sort is null && _zOrder is null
                ? await WriteUnsortedAsync(group, ct).ConfigureAwait(false)
                : await WriteSortedAsync(group, ct).ConfigureAwait(false);
            if (_owner.AfterGroupWritten is { } hook)
            {
                try
                {
                    await hook(group, ct).ConfigureAwait(false);
                }
                catch
                {
                    await DeleteAsync(files).ConfigureAwait(false);
                    throw;
                }
            }

            return files;
        }

        /// <summary>Bin-pack: the rows in the order read.</summary>
        private async Task<IReadOnlyList<DataFile>> WriteUnsortedAsync(RewriteFileGroup group, CancellationToken ct)
        {
            var writer = new IcebergDataFileWriter(
                _metadata, _owner._resolver, IcebergDataFileWriter.DefaultMaxOpenFiles, _lineage, group.OutputSpecId,
                group.MaxOutputFileSize);
            try
            {
                foreach (var task in group.Tasks)
                {
                    await foreach (var batch in _reader.ReadAsync(task, _readSchema, ct).ConfigureAwait(false))
                    {
                        using (batch)
                            await writer.WriteAsync(batch, ct).ConfigureAwait(false);
                    }
                }
                return await writer.CompleteAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                await DeleteAsync(writer.WrittenFiles.ToList()).ConfigureAwait(false);
                throw;
            }
            finally
            {
                await writer.DisposeAsync().ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Java's <c>SparkSortFileRewriteRunner</c> and <c>SparkZOrderFileRewriteRunner</c>: the rows sorted by the
        /// sort order asked for, or by their z-value (with the output spec's partition fields first when the group's
        /// first file is of another spec, as Java's <c>outputSortOrder</c>), cut into the files the group expects as Spark's range partitioning cuts them when it
        /// samples every row (<c>RangePartitioner.determineBounds</c>): the <c>i</c>th cut follows the first row, at
        /// or past row <c>ceil(i * rows / files)</c>, whose key is past the last cut's, and waits for the end of its run
        /// of equal keys. A file still closes at the group's largest output size, and at a change of partition.
        /// </summary>
        private async Task<IReadOnlyList<DataFile>> WriteSortedAsync(RewriteFileGroup group, CancellationToken ct)
        {
            var outputSpec = _metadata.PartitionSpecs.First(s => s.SpecId == group.OutputSpecId);
            bool prefixed = group.Tasks[0].SpecId != group.OutputSpecId;
            Writing.SortKeys keys;
            if (_zOrder is null)
            {
                var order = prefixed ? SortOrderUtil.BuildSortOrder(outputSpec, _sort!) : _sort!;
                keys = new Writing.SortKeys(_readSchema, order);
            }
            else
            {
                // Java's order is the z-value column alone, with the partition fields it prepends; the z-value
                // matches no partition field, so every field left to cluster by goes first.
                var order = prefixed ? SortOrderUtil.BuildSortOrder(outputSpec, [ZValueSortField]) : [ZValueSortField];
                var zValue = new Writing.ZValue(
                    _readSchema, _zOrder,
                    _owner._varLengthContribution ?? Writing.ZOrder.DefaultVarLengthContribution,
                    _owner._maxOutputSize ?? Writing.ZOrder.DefaultMaxOutputSize);
                keys = new Writing.SortKeys(_readSchema, order.Take(order.Count - 1).ToList(), zValue);
            }

            // Rows reach the writer grouped by output partition when the partition fields lead the order, or when the
            // group is one partition of the current spec written under it; then one file is open at a time.
            bool clustered = prefixed
                || (group.OutputSpecId == _metadata.DefaultSpecId && group.Tasks.All(t => t.SpecId == _metadata.DefaultSpecId));
            int maxOpenFiles = clustered ? 1 : IcebergDataFileWriter.DefaultMaxOpenFiles;

            IcebergDataFileWriter NewWriter() => new(
                _metadata, _owner._resolver, maxOpenFiles, _lineage, group.OutputSpecId, group.MaxOutputFileSize,
                _sortOrderId);

            var files = new List<DataFile>();
            IcebergDataFileWriter? writer = null;
            var sorter = new Writing.ExternalSorter(keys, _owner._sortBufferBytes, _owner._spillDirectory ?? Path.GetTempPath());
            try
            {
                foreach (var task in group.Tasks)
                {
                    await foreach (var batch in _reader.ReadAsync(task, _readSchema, ct).ConfigureAwait(false))
                        await sorter.AddAsync(batch, ct).ConfigureAwait(false);
                }

                long expected = Math.Max(1, group.ExpectedOutputFiles);
                // As determineBounds: the target advances by a step only as a cut is placed, summed in doubles.
                double step = (double)sorter.RowCount / expected;
                double target = step;
                long cuts = 0, written = 0;
                writer = NewWriter();
                Writing.KeyBlock? cutKeys = null;
                int cutRow = 0;
                await foreach (var rows in sorter.SortedAsync(ct).ConfigureAwait(false))
                {
                    int offset = rows.Offset, end = rows.Offset + rows.Length;
                    while (offset < end)
                    {
                        if (cutKeys is not null)
                        {
                            int equal = offset;
                            while (equal < end && keys.Compare(cutKeys, cutRow, rows.Keys, equal) == 0)
                                equal++;
                            if (equal > offset)
                            {
                                await WriteRowsAsync(writer, rows.Batch, offset, equal - offset, ct).ConfigureAwait(false);
                                // Counted, as determineBounds counts every row toward the next target.
                                written += equal - offset;
                                offset = equal;
                                continue;
                            }

                            files.AddRange(await writer.CompleteAsync(ct).ConfigureAwait(false));
                            await writer.DisposeAsync().ConfigureAwait(false);
                            writer = NewWriter();
                            cutKeys = null;
                        }

                        if (cuts >= expected - 1)
                        {
                            await WriteRowsAsync(writer, rows.Batch, offset, end - offset, ct).ConfigureAwait(false);
                            written += end - offset;
                            offset = end;
                            continue;
                        }

                        // Up to the row whose count reaches the target; that row's key is past the last cut's, whose
                        // run is written.
                        long cutAt = (long)Math.Ceiling(target);
                        int take = (int)Math.Min(end - offset, Math.Max(1, cutAt - written));
                        await WriteRowsAsync(writer, rows.Batch, offset, take, ct).ConfigureAwait(false);
                        offset += take;
                        written += take;
                        if (written >= cutAt)
                        {
                            cutKeys = rows.Keys;
                            cutRow = offset - 1;
                            cuts++;
                            target += step;
                        }
                    }
                }

                files.AddRange(await writer.CompleteAsync(ct).ConfigureAwait(false));
                return files;
            }
            catch
            {
                await DeleteAsync(files.Concat(writer?.WrittenFiles ?? []).ToList()).ConfigureAwait(false);
                throw;
            }
            finally
            {
                if (writer is not null)
                    await writer.DisposeAsync().ConfigureAwait(false);
                await sorter.DisposeAsync().ConfigureAwait(false);
            }
        }

        /// <summary>Writes <paramref name="count"/> rows of <paramref name="batch"/> from <paramref name="offset"/>.</summary>
        private static async ValueTask WriteRowsAsync(
            IcebergDataFileWriter writer, Apache.Arrow.RecordBatch batch, int offset, int count, CancellationToken ct)
        {
            if (offset == 0 && count == batch.Length)
            {
                await writer.WriteAsync(batch, ct).ConfigureAwait(false);
                return;
            }

            // Reference-counted slices: disposing them releases only their own hold on the batch's buffers. The writer
            // keeps nothing of a batch once WriteAsync returns.
            var columns = new Apache.Arrow.IArrowArray[batch.ColumnCount];
            for (int c = 0; c < columns.Length; c++)
                columns[c] = Apache.Arrow.ArrowArrayFactory.BuildArray(batch.Column(c).Data.SliceShared(offset, count));
            using var slice = new Apache.Arrow.RecordBatch(batch.Schema, columns, count);
            await writer.WriteAsync(slice, ct).ConfigureAwait(false);
        }

        /// <summary>
        /// Java's <c>RewriteDataFilesCommitManager.commitOrClean</c>: one <c>replace</c> snapshot for the groups,
        /// validated from the planned snapshot. A clean refusal (a validation failure, or a conflict that outlasted the
        /// retries) deletes the files written; an unknown outcome or any other failure leaves them.
        /// </summary>
        private async Task<(Table Table, long SnapshotId)> CommitOrCleanAsync(
            IReadOnlyList<(RewriteFileGroup Group, IReadOnlyList<DataFile> Files)> groups, CancellationToken ct)
        {
            RewriteFiles rewrite;
            try
            {
                // The commit's own REPLACE check, made here so that its refusal deletes the files: it depends on
                // the change alone, never on the table it lands on.
                long added = groups.Sum(g => g.Files.Sum(f => f.RecordCount));
                long replaced = groups.Sum(g => g.Group.Tasks.Sum(t => t.File.RecordCount));
                if (added > replaced)
                    throw SnapshotProducer.ReplaceAddsRecords(added, replaced);
                rewrite = NewCommit(
                    _owner._resolver, _metadata, _plan.StartingSnapshotId!.Value, _owner._useStartingSequenceNumber,
                    _owner._branch, _owner._properties, groups);
            }
            catch
            {
                // Refused before any catalog call (a reserved snapshot property, or more rows than the files replaced
                // held): nothing can reference the files.
                await DeleteAsync(groups.SelectMany(g => g.Files)).ConfigureAwait(false);
                throw;
            }
            try
            {
                var table = await rewrite.CommitAsync(_catalog, _identifier, _retry, ct).ConfigureAwait(false);
                return (table, rewrite.SnapshotId);
            }
            catch (Exception e) when (e is CommitValidationException or CommitFailedException)
            {
                await DeleteAsync(groups.SelectMany(g => g.Files)).ConfigureAwait(false);
                throw;
            }
        }

        private static FileGroupRewriteResult Result(RewriteFileGroup group, IReadOnlyList<DataFile> files) =>
            new(group.Info, group.Tasks.Count, files.Count, group.InputFilesSizeInBytes, group.DeletionVectors.Count);

        /// <summary>Deletes files never committed, as Java's <c>abortFileGroup</c>: failures are ignored, and the files
        /// left for orphan-file removal.</summary>
        private async Task DeleteAsync(IEnumerable<DataFile> files)
        {
            foreach (var file in files.ToList())
            {
                try
                {
                    await _fs.DeleteAsync(file.FilePath, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception e) when (e is not OutOfMemoryException)
                {
                }
            }
        }
    }
}
