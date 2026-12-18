// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.Parquet.Schema;
using EngineeredWood.Scans;

namespace EngineeredWood.Parquet;

public sealed partial class ParquetFileReader
{
    /// <summary>
    /// Streams exactly the rows <paramref name="scan"/> selects: those pruning keeps, that are not
    /// <see cref="ParquetScan.ExcludedRows"/>, and that every predicate of <see cref="ParquetScan.RowFilter"/>
    /// answers TRUE for. Each batch carries the file position of every row.
    /// </summary>
    /// <remarks>
    /// <para>Pruning is as <see cref="ReadWithPositionsAsync(EngineeredWood.Expressions.Predicate?, IReadOnlyList{string}?, RowSkipPredicate?, CancellationToken)"/>
    /// prunes, by <see cref="ParquetScan.Prune"/>, and row groups or runs of rows wholly excluded are skipped
    /// unread. Within the rows read, excluded rows are removed first, then the predicates are applied in order
    /// (<see cref="RowFilter"/>), and the remaining rows are gathered once.</para>
    /// <para>The filtering runs where the batch was decoded, so row groups read in parallel are filtered in
    /// parallel too. Batches come in file order; a batch left with no rows is not returned. A batch's rows need
    /// not be contiguous in the file (<see cref="RowPositions"/>).</para>
    /// <para>The caller disposes each batch (<see cref="SelectedRecordBatch.Dispose"/>).</para>
    /// </remarks>
    /// <exception cref="ArgumentException">A predicate names a column that is not a top-level column of the
    /// file, or one <see cref="ParquetScan.Columns"/> projects only in part.</exception>
    public IAsyncEnumerable<SelectedRecordBatch> ReadSelectedAsync(
        ParquetScan scan, CancellationToken cancellationToken = default)
    {
        if (scan is null)
            throw new ArgumentNullException(nameof(scan));
        return ReadSelectedCoreAsync(scan, cancellationToken);
    }

    private async IAsyncEnumerable<SelectedRecordBatch> ReadSelectedCoreAsync(
        ParquetScan scan,
        [System.Runtime.CompilerServices.EnumeratorCancellation]
        CancellationToken cancellationToken)
    {
        var metadata = await ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
        var selected = await PrepareSelectedAsync(scan, cancellationToken).ConfigureAwait(false);
        var plans = PlanRowGroupsAsync(
            metadata, scan.Prune ?? _options.Filter, selected.ReadColumns, selected.SkipRows, cancellationToken,
            stringIndexColumns: selected.StringIndexColumns);

        int concurrency = Math.Min(EffectiveConcurrentRowGroups, metadata.RowGroups.Count);
        if (concurrency <= 1 || metadata.RowGroups.Count <= 1)
        {
            await foreach (var plan in plans.ConfigureAwait(false))
            {
                await foreach (var batch in selected.ReadAsync(plan, cancellationToken).ConfigureAwait(false))
                    yield return batch;
            }

            yield break;
        }

        // As ReadPositionedAsync, with the filtering inside each row group's producer: that is the point of
        // doing it in the reader, since the consumer's thread is where a filter applied afterwards runs.
        var budget = new ScanMemoryBudget(_options.MaxBufferedReadBytes, _options.MemoryBudget);
        LastScanBudget = budget;
        var growth = new DecodedGrowth();
        await foreach (var marked in OrderedScan.RunAsync(
                           plans,
                           (plan, reservation, token) => Marked(selected.ReadAsync(plan, reservation, growth, token)),
                           // The positions count too: a positions-only read (no columns) holds nothing else.
                           // With the decode a gathered view's later views still read (#1211 review).
                           static b => SelectedBytes(b.Batch) + b.HeldBytes,
                           static b => b.Batch.Dispose(),
                           concurrency,
                           budget,
                           // Slices of a batch (#1193), and the views of a nested row group's decode with what each
                           // becomes (#1210), are charged once, with what each adds.
                           sharesWithNext: static b => b.Batch.SharesBuffersWithNext,
                           sharedSizeOf: static b => b.OwnBytes,
                           sameViewAsNext: static b => b.Batch.SameViewAsNext,
                           viewsDroppedBefore: static b => b.Batch.ViewsDroppedBefore,
                           cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            yield return marked.Batch;
        }
    }

    /// <summary>A selected batch of a parallel read, with what it holds beyond the batches before it that share
    /// its buffers (<see cref="SharedRunMarker"/>): for the budget to charge a run of them once (#1210).</summary>
    private readonly record struct MarkedBatch(SelectedRecordBatch Batch, long OwnBytes, long HeldBytes);

    /// <summary>Each of one row group's selected batches with what it holds beyond the run it continues: the buffers
    /// none of the batches before it in their run holds, and its positions.</summary>
    private static async IAsyncEnumerable<MarkedBatch> Marked(IAsyncEnumerable<SelectedRecordBatch> batches)
    {
        var marker = new SharedRunMarker(measure: true);
        await foreach (var batch in batches.ConfigureAwait(false))
        {
            var (own, held) = marker.Mark(
                batch.Batch, batch.SharesBuffersWithNext, batch.DecodeBuffers, batch.SameViewAsNext);
            own += batch.Positions.Explicit is { } positions ? positions.Length * (long)sizeof(long) : 0;
            yield return new MarkedBatch(batch, own, held);
        }
    }

    /// <summary>
    /// Whether a selected read that may go in two passes plans with its string columns' OffsetIndexes read ahead
    /// (<see cref="SelectedPlanReader.MayReadInTwoPasses"/>, #894); off, its second pass's dictionary, DELTA_BYTE_ARRAY
    /// and FSST slices start unsized unless the page index was read. For tests and the A/B.
    /// </summary>
    internal bool ReadsStringIndexesAhead { get; set; } = true;

    /// <summary>
    /// The smallest share of a batch's rows still live at which a predicate that can answer every row without raising is
    /// asked about the whole batch rather than a gather of the live rows (#502 phase 5a); above 1, never. For tests and
    /// the A/B sweep.
    /// </summary>
    internal double WholeBatchLiveShare { get; set; } = BatchSelector.DefaultWholeBatchLiveShare;

    /// <summary>
    /// Whether adjacent value-wise predicates over one column are answered from its dictionary together (#502 phase 5b);
    /// off, a column two predicates read is asked row by row, as before. For tests and the A/B.
    /// </summary>
    internal bool FusesAnswers { get; set; } = true;

    /// <summary>
    /// Called for each row group a selected read reads with a predicate dropped on its statistics proof (#502 phase 5c):
    /// for tests, which otherwise could not tell a proof that holds from one that never does.
    /// </summary>
    internal Action? OnProvenRowGroup { get; set; }

    /// <summary>
    /// Everything a selected read of <paramref name="scan"/> decides once, before any row group: the columns it
    /// decodes, how it selects rows, whether it may go in two passes. A caller that schedules row groups itself (a
    /// Delta scan, which plans them with <see cref="PlanRowGroupsAsync(EngineeredWood.Expressions.Predicate?, IReadOnlyList{string}?, RowSkipPredicate?, CancellationToken, int, int, Func{int, IReadOnlyList{string}?}?)"/>)
    /// plans with <see cref="SelectedPlanReader.ReadColumns"/> and <see cref="SelectedPlanReader.SkipRows"/> and reads
    /// each plan with <see cref="SelectedPlanReader.ReadAsync(RowGroupPlan, CancellationToken)"/>, which may run
    /// concurrently for different plans.
    /// </summary>
    internal async ValueTask<SelectedPlanReader> PrepareSelectedAsync(ParquetScan scan, CancellationToken cancellationToken)
    {
        if (scan is null)
            throw new ArgumentNullException(nameof(scan));
        var metadata = await ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
        var schema = await GetSchemaAsync(cancellationToken).ConfigureAwait(false);
        var (readColumns, dropped) = ColumnsForSelection(schema, scan.Selection, scan.RowFilter);
        var selector = new BatchSelector(
            scan.RowFilter, scan.ExcludedRows, dropped,
            new HashSet<string>(schema.Root.Children.Select(c => c.Name), StringComparer.Ordinal),
            WholeBatchLiveShare,
            FusesAnswers,
            scan.ExplicitPositions);
        var twoPass = TwoPassColumnsFor(schema, readColumns, dropped, scan.RowFilter, _options);
        RowSkipPredicate? skipRows = scan.ExcludedRows is { } excluded ? excluded.ExcludesAll : null;
        return new SelectedPlanReader(this, metadata, schema, scan, readColumns, selector, twoPass, skipRows);
    }

    /// <summary>
    /// How one row group is read: the columns, the selector and the two-pass split. A scan's own, or one for the
    /// predicates its statistics leave to ask (#502 phase 5c).
    /// </summary>
    private sealed record GroupRead(ColumnSelection ReadColumns, BatchSelector Selector, TwoPassColumns? TwoPass);

    /// <summary>
    /// The read of a row group whose statistics prove the predicates <paramref name="proven"/> (a bit per predicate, by
    /// position) TRUE for every row: those predicates are dropped, and so are the columns only they read.
    /// </summary>
    private GroupRead ReadWithout(SchemaDescriptor schema, ParquetScan scan, ulong proven)
    {
        var remaining = new List<RowPredicate>();
        var predicates = scan.RowFilter!.Predicates;
        for (int i = 0; i < predicates.Count; i++)
        {
            if ((proven & (1UL << i)) == 0)
                remaining.Add(predicates[i]);
        }

        var filter = remaining.Count == 0 ? null : new RowFilter(remaining);
        var (readColumns, dropped) = ColumnsForSelection(schema, scan.Selection, filter);
        var selector = new BatchSelector(
            filter, scan.ExcludedRows, dropped,
            new HashSet<string>(schema.Root.Children.Select(c => c.Name), StringComparer.Ordinal),
            WholeBatchLiveShare,
            FusesAnswers,
            scan.ExplicitPositions);
        return new GroupRead(readColumns, selector, TwoPassColumnsFor(schema, readColumns, dropped, filter, _options));
    }

    /// <summary>A selected read prepared by <see cref="PrepareSelectedAsync"/>: reads its planned row groups.</summary>
    internal sealed class SelectedPlanReader
    {
        private readonly ParquetFileReader _reader;
        private readonly Metadata.FileMetaData _metadata;
        private readonly SchemaDescriptor _schema;
        private readonly ParquetScan _scan;
        private readonly GroupRead _whole;

        // The predicates with a proof, by position (at most 64, so a set of them is one word), and the reads already
        // built for each set a row group proved.
        private readonly (int Index, EngineeredWood.Expressions.Predicate Proof)[] _proofs;
        private readonly ParquetStatisticsAccessor? _accessor;
        private readonly System.Collections.Concurrent.ConcurrentDictionary<ulong, GroupRead> _without = new();

        internal SelectedPlanReader(
            ParquetFileReader reader, Metadata.FileMetaData metadata, SchemaDescriptor schema, ParquetScan scan,
            ColumnSelection readColumns, BatchSelector selector, TwoPassColumns? twoPass, RowSkipPredicate? skipRows)
        {
            _reader = reader;
            _metadata = metadata;
            _schema = schema;
            _scan = scan;
            _whole = new GroupRead(readColumns, selector, twoPass);
            ReadColumns = readColumns;
            SkipRows = skipRows;

            var predicates = scan.RowFilter?.Predicates ?? [];
            _proofs = predicates.Count > 64
                ? []
                : predicates.Select((p, i) => (i, p.Proof)).Where(t => t.Proof is not null)
                    .Select(t => (t.i, t.Proof!)).ToArray();
            _accessor = _proofs.Length > 0 ? new ParquetStatisticsAccessor(schema) : null;
        }

        // How to read the planned row group: without the predicates its statistics prove TRUE for every row.
        private GroupRead ReadFor(RowGroupPlan plan)
        {
            var read = ReadFor(plan.Index, out bool proven);
            if (proven)
                _reader.OnProvenRowGroup?.Invoke();
            return read;
        }

        private GroupRead ReadFor(int rowGroupIndex, out bool proven)
        {
            proven = false;
            if (_proofs.Length == 0)
                return _whole;

            var rowGroup = _metadata.RowGroups[rowGroupIndex];
            ulong set = 0;
            foreach (var (index, proof) in _proofs)
            {
                if (EngineeredWood.Expressions.StatisticsEvaluator.ProvesEveryRowTrue(proof, rowGroup, _accessor!))
                    set |= 1UL << index;
            }

            if (set == 0)
                return _whole;
            proven = true;
            return _without.GetOrAdd(set, s => _reader.ReadWithout(_schema, _scan, s));
        }

        /// <summary>The columns the read decodes, predicate columns included: what to plan row groups with.</summary>
        public ColumnSelection ReadColumns { get; }

        /// <summary>The rows the excluded rows rule out whole, for planning to skip unread; null for none.</summary>
        public RowSkipPredicate? SkipRows { get; }

        /// <summary>
        /// What to plan with, as <c>stringIndexColumns</c>, so that the second pass's string slices are sized from their
        /// OffsetIndexes (#894): of a row group, the columns the second pass of a read of it whole decodes, as
        /// <see cref="ReadAsync(RowGroupPlan, CancellationToken)"/> decides it, with the predicates its statistics prove
        /// dropped; null when the group is read in one pass (#896 review). Null when no group can be read in two.
        /// </summary>
        public Func<int, IReadOnlyList<string>?>? StringIndexColumns => MayReadInTwoPasses ? SecondPassColumns : null;

        private IReadOnlyList<string>? SecondPassColumns(int rowGroupIndex)
        {
            var rowGroup = _metadata.RowGroups[rowGroupIndex];
            var twoPass = _reader.TwoPassColumnsForGroup(ReadFor(rowGroupIndex, out _).TwoPass, rowGroup);
            return _reader.ReadsInTwoPasses(new RowGroupPlan(rowGroupIndex, 0, null, null), twoPass, rowGroup, _proofs.Length > 0)
                ? twoPass!.OutputOnly
                : null;
        }

        /// <summary>
        /// Whether a row group of this read may be read in two passes (<see cref="ReadsInTwoPasses"/>, before the group's
        /// own conditions). With proofs, a group's read may qualify where the whole scan's does not: dropping a proven
        /// predicate can turn a returned predicate column into an output one (#896 review).
        /// </summary>
        public bool MayReadInTwoPasses =>
            _reader.ReadsStringIndexesAhead && (_whole.TwoPass is not null || _proofs.Length > 0)
            && _reader.UsesTwoPasses(_proofs.Length > 0) && _reader._options.MaxBatchByteSize is not > 0;

        /// <summary>The selected rows of one planned row group, read without reserving scan memory.</summary>
        public IAsyncEnumerable<SelectedRecordBatch> ReadAsync(RowGroupPlan plan, CancellationToken cancellationToken)
        {
            var read = ReadFor(plan);
            var twoPass = _reader.TwoPassColumnsForGroup(read.TwoPass, _metadata.RowGroups[plan.Index]);
            return _reader.ReadsInTwoPasses(plan, twoPass, _metadata.RowGroups[plan.Index], _proofs.Length > 0)
                ? _reader.ReadTwoPassAsync(plan, twoPass!, read.Selector, reservation: null, growth: null, default, cancellationToken)
                : read.Selector.SelectAsync(
                    _reader.ReadPlannedAsync(plan, read.ReadColumns, cancellationToken, read.Selector.Answerable));
        }

        /// <summary>The selected rows of one planned row group, as one unit of a parallel read.</summary>
        public IAsyncEnumerable<SelectedRecordBatch> ReadAsync(
            RowGroupPlan plan, ScanReservation reservation, DecodedGrowth growth, CancellationToken cancellationToken)
        {
            var read = ReadFor(plan);
            var twoPass = _reader.TwoPassColumnsForGroup(read.TwoPass, _metadata.RowGroups[plan.Index]);
            return _reader.ReadsInTwoPasses(plan, twoPass, _metadata.RowGroups[plan.Index], _proofs.Length > 0)
                ? _reader.ReadTwoPassAsync(plan, read.ReadColumns, twoPass!, read.Selector, reservation, growth, cancellationToken)
                : read.Selector.SelectAsync(
                    _reader.ReadPlannedAsync(plan, read.ReadColumns, reservation, growth, cancellationToken, read.Selector.Answerable));
        }
    }

    /// <summary>
    /// The columns a selected read decodes: the projection, then each predicate column it does not cover,
    /// which the read drops again. Returns those dropped columns' names: top-level names, which are also their
    /// field names in the decoded batch. A field id the projection names covers its top-level column whole when it is
    /// that column's id, and in part when it is the id of something below it.
    /// </summary>
    internal static (ColumnSelection ReadColumns, IReadOnlyCollection<string> Dropped) ColumnsForSelection(
        SchemaDescriptor schema, ColumnSelection projection, RowFilter? filter)
    {
        var topLevel = new HashSet<string>(StringComparer.Ordinal);
        foreach (var child in schema.Root.Children)
            topLevel.Add(child.Name);

        if (filter is not null)
        {
            foreach (var predicate in filter.Predicates)
            {
                foreach (var name in predicate.Columns)
                {
                    if (!topLevel.Contains(name))
                    {
                        throw new ArgumentException(
                            $"A row predicate reads column '{name}', which is not a top-level column of the file.");
                    }
                }
            }
        }

        if (projection.IsAll)
            return (projection, []);

        // Top-level columns the projection reads whole, and those it reads only some leaves of (a dotted path, or the
        // field id of something below the top level). What lies under a top-level list, map or variant reads the whole
        // column, as its assembly does, so that column is read whole (#1049 review).
        var whole = new HashSet<string>(StringComparer.Ordinal);
        var partial = new HashSet<string>(StringComparer.Ordinal);
        foreach (var node in projection.FieldIdNodes(schema))
        {
            var top = TopLevelOf(node);
            (ReadsWhole(node, top) ? whole : partial).Add(top.Name);
        }

        foreach (var name in projection.Names ?? [])
        {
            if (topLevel.Contains(name))
            {
                whole.Add(name);
                continue;
            }

            foreach (var column in schema.Columns)
            {
                if (column.DottedPath == name)
                {
                    var top = TopLevelOf(column.SchemaNode);
                    (ReadsWhole(column.SchemaNode, top) ? whole : partial).Add(top.Name);
                    break;
                }
            }
        }

        var added = new List<string>();
        var dropped = new HashSet<string>(StringComparer.Ordinal);
        if (filter is not null)
        {
            foreach (var predicate in filter.Predicates)
            {
                foreach (var name in predicate.Columns)
                {
                    if (whole.Contains(name))
                        continue;
                    if (partial.Contains(name))
                    {
                        throw new ArgumentException(
                            $"A row predicate reads column '{name}', which the projection reads only part of. " +
                            "Project the whole column, or leave it out of the projection.");
                    }

                    whole.Add(name);
                    added.Add(name);
                    dropped.Add(name);
                }
            }
        }

        return (projection.WithNames(added), dropped);
    }

    // The top-level column node lies under.
    private static SchemaNode TopLevelOf(SchemaNode node)
    {
        while (node.Parent?.Parent is not null)
            node = node.Parent;
        return node;
    }

    // Whether selecting node reads all of its top-level column top: it is that column, or the column is the outermost
    // group above it that a read cannot cut into (a list, a map, a variant or a repeated group), which the read
    // expands whole (NormalizeNestedSelection).
    private static bool ReadsWhole(SchemaNode node, SchemaNode top) =>
        ReferenceEquals(node, top) || ReferenceEquals(OutermostAtomicGroup(node), top);
}
