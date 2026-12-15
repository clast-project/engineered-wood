// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.IO;
using EngineeredWood.Parquet.Schema;
using EngineeredWood.Scans;

namespace EngineeredWood.Parquet;

public sealed partial class ParquetFileReader
{
    /// <summary>
    /// The columns of a selected read that decodes in two passes (#502 phase 1b): the predicates' columns first,
    /// then the other output columns only for the batches where a row was selected.
    /// </summary>
    /// <param name="Filter">The predicates' columns, decoded in the first pass.</param>
    /// <param name="OutputOnly">The output columns no predicate reads, decoded in the second.</param>
    /// <param name="FilterOutputs">The predicates' columns the read also returns.</param>
    /// <param name="OutputOrder">Every returned column, in the order a one-pass read returns them.</param>
    internal sealed record TwoPassColumns(
        IReadOnlyList<string> Filter,
        IReadOnlyList<string> OutputOnly,
        HashSet<string> FilterOutputs,
        IReadOnlyList<string> OutputOrder);

    /// <summary>
    /// The columns for a two-pass read, or null when the scan cannot be read so: no filter, no output column
    /// beyond the predicates' (one pass already decodes only those), or a column that is not a flat top-level
    /// column (the nested read decodes a row group whole; the batched read below is for flat columns).
    /// </summary>
    /// <remarks>
    /// Nor when a returned predicate column comes back as a type whose gather shares the source's buffers (a view
    /// or dictionary type, see <see cref="ArrowCompute.Take(IArrowArray, ReadOnlySpan{int})"/>): the first pass
    /// decodes it once for the whole row group and every result batch gathers from that one array, so a caller
    /// disposing one result would free buffers the next still shares.
    /// </remarks>
    internal static TwoPassColumns? TwoPassColumnsFor(
        SchemaDescriptor schema, ColumnSelection readColumns, IReadOnlyCollection<string> dropped, RowFilter? filter,
        ParquetReadOptions? options = null)
    {
        if (filter is null)
            return null;

        var flat = new HashSet<string>(StringComparer.Ordinal);
        foreach (var child in schema.Root.Children)
        {
            if (child.IsLeaf && child.Element.RepetitionType != FieldRepetitionType.Repeated)
                flat.Add(child.Name);
        }

        // A field id below the top level is a nested column's, which the batched read cannot read.
        var all = readColumns.TopLevelNames(schema);
        if (all is null)
            return null;
        foreach (var name in all)
        {
            if (!flat.Contains(name))
                return null;
        }

        var filterColumns = new List<string>();
        var filterSet = new HashSet<string>(StringComparer.Ordinal);
        foreach (var predicate in filter.Predicates)
        {
            foreach (var name in predicate.Columns)
            {
                if (filterSet.Add(name))
                    filterColumns.Add(name);
            }
        }

        var outputOrder = all.Where(n => !dropped.Contains(n)).ToList();
        var outputOnly = outputOrder.Where(n => !filterSet.Contains(n)).ToList();
        if (outputOnly.Count == 0)
            return null;

        var filterOutputs = new HashSet<string>(outputOrder.Where(filterSet.Contains), StringComparer.Ordinal);
        foreach (var column in schema.Columns)
        {
            if (column.Path.Count == 1 && filterOutputs.Contains(column.Path[0])
                && GatherShares(Data.ArrowSchemaConverter.ToArrowField(column, options).DataType))
            {
                return null;
            }
        }

        return new TwoPassColumns(filterColumns, outputOnly, filterOutputs, outputOrder);
    }

    // Whether ArrowCompute.Take shares buffers with its source for this type, rather than copying.
    private static bool GatherShares(Apache.Arrow.Types.IArrowType type) => type switch
    {
        Apache.Arrow.Types.StringViewType or Apache.Arrow.Types.BinaryViewType => true,
        Apache.Arrow.Types.DictionaryType => true,
        Apache.Arrow.ExtensionType extension => GatherShares(extension.StorageType),
        _ => false,
    };

    /// <summary>
    /// Whether <paramref name="plan"/> is read in two passes. Only a whole row group (pruning by the page index
    /// hands back the whole group as one range, not null, when it narrows nothing), and only when the caller set
    /// no byte limit on batches.
    /// </summary>
    /// <remarks>
    /// The first pass never decodes more rows at once than a one-pass read would. It follows
    /// <see cref="ParquetReadOptions.BatchSize"/> unless it must keep the predicate columns it returns, which it
    /// decodes for the whole group; for a group a batch size would split, <see cref="TwoPassColumnsForGroup"/> has
    /// the second pass decode them again instead. And a group with a
    /// BYTE_ARRAY chunk past what one Arrow array can hold, which the one-pass read splits under its implicit
    /// budget (<see cref="HasChunkOverArrowLimit"/>), is read in one pass too.
    /// </remarks>
    /// <param name="proofs">Whether the scan's predicates carry statistics proofs (see <see cref="UsesTwoPasses"/>).</param>
    private bool ReadsInTwoPasses(RowGroupPlan plan, TwoPassColumns? columns, Metadata.RowGroup rowGroup, bool proofs) =>
        UsesTwoPasses(proofs) && columns is not null && _options.MaxBatchByteSize is not > 0
        && (plan.Ranges is null
            || (plan.Ranges.Count == 1 && plan.Ranges[0].Start == 0 && plan.Ranges[0].End == rowGroup.NumRows))
        && !rowGroup.Columns.Any(c => c.MetaData is { Type: PhysicalType.ByteArray } m
                                      && m.TotalUncompressedSize > Data.ByteArrayCapacity.MaxBytes)
        && (columns.FilterOutputs.Count == 0 || !SplitsGroup(rowGroup.NumRows));

    /// <summary>
    /// The two-pass columns for one row group: <paramref name="columns"/>, unless the read returns predicate
    /// columns and a batch size splits the group. The first pass would keep those for the whole group, past the
    /// batch bound, so instead it reads them in batches like the other predicate columns and lets them go, and the
    /// second pass decodes them again beside the output columns (#652). That decodes them twice, but the group still
    /// skips the output columns' unselected blocks; read in one pass instead, a selective filter over an object
    /// store fetched and decoded every column whole (TPC-H Q6, one row group at a time: 1.50 s against 1.10 s
    /// unbatched). Null stays null.
    /// </summary>
    internal TwoPassColumns? TwoPassColumnsForGroup(TwoPassColumns? columns, Metadata.RowGroup rowGroup) =>
        columns is { FilterOutputs.Count: > 0 } && SplitsGroup(rowGroup.NumRows)
            ? columns with
            {
                OutputOnly = columns.OutputOrder,
                FilterOutputs = new HashSet<string>(StringComparer.Ordinal),
            }
            : columns;

    /// <summary>
    /// What a keep-rows decode of <paramref name="output"/>'s columns builds: each column's decoded size, scaled to the
    /// rows its buffers hold, the kept ones and room for its largest page (<see cref="Data.ColumnChunkReader.KeepRowsCapacity"/>),
    /// and never less than what those buffers start at (<see cref="Data.ColumnBuildState.StartingBytes"/>).
    /// The pages' sizes come from the headers of the chunks fetched ahead, which the decode reads next anyway; a column
    /// not fetched ahead (too large for one buffer) is taken whole, rather than read twice (#886 review), as is one
    /// whose pages' decoded size the headers do not bound (<see cref="DecodedSizeUnboundedByPage"/>).
    /// </summary>
    private async ValueTask<long> KeepRowsDecodeBytesAsync(
        Metadata.RowGroup rowGroup, SchemaDescriptor schema, RowGroupContext output, PrefetchedFile? io, long kept,
        CancellationToken cancellationToken)
    {
        long total = 0;
        int rows = output.RowCount;
        for (int i = 0; i < output.Count; i++)
        {
            long columnBytes = DecodedBytes(rowGroup, schema, [output.Columns[i].Path[0]], null);
            (int Rows, long Bytes, long DictionaryBytes)? maxPage = null;
            if (io is not null && io.Holds(output.Ranges[i]) && !DecodedSizeUnboundedByPage(output.Chunks[i]))
            {
                using var chunk = await io.ReadAsync(output.Ranges[i], cancellationToken).ConfigureAwait(false);
                maxPage = Data.ColumnChunkReader.LargestDataPages(
                    chunk.Memory.Span, output.Columns[i], output.Chunks[i].MetaData!, _options.MaxPageUncompressedSize);
            }

            long holds = maxPage is { } page ? Math.Min(rows, kept + page.Rows) : rows;
            long scaled = rows == 0 ? 0 : (long)((double)columnBytes * holds / rows);
            // A decoder that does not skip decodes a whole page before its dropped rows go, so the decode holds the
            // kept rows and its largest page in bytes too, decoded at the column's own ratio of decoded to encoded
            // bytes. With uneven values that is not the page with the most rows (#886 review round 3).
            long chunkBytes = output.Chunks[i].MetaData?.TotalUncompressedSize ?? 0;
            if (maxPage is { } largest && chunkBytes > 0 && rows > 0)
            {
                long pageDecoded = (long)((double)columnBytes * largest.Bytes / chunkBytes);
                scaled = Math.Max(scaled, Math.Min(columnBytes, (long)((double)columnBytes * kept / rows) + pageDecoded));
            }

            // The state's buffers are allocated at `holds` slots before a value is decoded: for short strings, more
            // than the decoded share (#886 review round 2).
            var column = output.Columns[i];
            long starting = Data.ColumnBuildState.StartingBytes(
                column.PhysicalType, column.MaxDefinitionLevel, (int)holds,
                Data.ColumnChunkReader.ByteArrayOutputOf(output.LeafArrowFields[i]), column.TypeLength ?? 0);
            // The dictionary is decoded whole, into pooled arrays about its page's size, beside the kept rows' buffers
            // (#886 review round 5).
            total += Math.Max(scaled, starting) + (maxPage?.DictionaryBytes ?? 0);
        }

        return total;
    }

    /// <summary>
    /// Whether a chunk's pages may decode to far more than their bytes say, past the column's average ratio: a
    /// DELTA_BYTE_ARRAY page stores a shared prefix once, and an FSST page one code for up to 8 bytes. Its largest page
    /// cannot be sized from the headers, so a keep-rows decode holds the column whole (#886 review round 4: a page of
    /// 2,000-character values differing in their last character decoded to 20 MB from a few bytes a value).
    /// </summary>
    private static bool DecodedSizeUnboundedByPage(Metadata.ColumnChunk chunk)
    {
        if (chunk.MetaData is not { } meta)
            return true;
        foreach (var encoding in meta.Encodings)
        {
#pragma warning disable EWPARQUET0003 // FSST: an evaluation encoding, checked here only to size its decode
            if (encoding is Encoding.DeltaByteArray or Encoding.Fsst)
                return true;
#pragma warning restore EWPARQUET0003
        }

        return false;
    }

    // Whether BatchSize cuts a group of `rows` rows into more than one batch.
    private bool SplitsGroup(long rows) => _options.BatchSize is int size && size > 0 && size < rows;

    /// <summary>
    /// Whether a selected read may decode in two passes: true or false forces it, for tests and A/B measurement;
    /// null (the default) decides by the file and the scan, see <see cref="UsesTwoPasses"/>.
    /// </summary>
    internal bool? TwoPassReads { get; set; }

    /// <summary>
    /// Whether a selected read of this file may go in two passes. By default, for a file on an object store (one that
    /// reports <see cref="IReadConcurrencyHint.PreferredConcurrentReads"/>, as the S3, Azure and GCS readers do,
    /// through the coalescing and known-length wrappers too), and for a local file when the scan's predicates carry
    /// statistics proofs (<paramref name="proofs"/>, <see cref="RowPredicate.Proof"/>).
    /// </summary>
    /// <remarks>
    /// Locally, two passes win 4-33% wherever a row group is not kept whole, and lose 12-31% on one kept whole, where
    /// the second pass reads everything the first did not and the two decode one after the other
    /// (doc/row-level-filtering.md §23). A proven row group is read in one pass without its predicate (§26), so that
    /// loss is gone where proofs are offered, and only there (decided 2026-11-10).
    /// </remarks>
    private bool UsesTwoPasses(bool proofs) =>
        TwoPassReads ?? ((_file as IReadConcurrencyHint)?.PreferredConcurrentReads is not null || proofs);

    /// <summary>
    /// The block of rows a two-pass read decides to decode or not as one: a block with no selected row has its
    /// output columns skipped. Coarser blocks skip less; finer ones cut more ranges, and a range's pages are
    /// decoded whole, so a page split between two ranges is decoded twice.
    /// </summary>
    internal const int TwoPassBlockRows = 8192;

    /// <summary>
    /// The largest share of a row group's rows that may lie in blocks holding a selected row for the second pass
    /// to decode only those blocks. Above it, decoding the output columns over ranges costs more than it saves
    /// (measured: the batched read over a dense selection was 40-170% slower than one whole-group decode), so the
    /// row group's output columns are decoded whole instead.
    /// </summary>
    internal const double TwoPassMaxCoveredShare = 0.5;

    /// <summary>
    /// Reads one planned row group in two passes. The first decodes the predicates' columns over the whole row
    /// group and works out its selection. The second decodes the other output columns: only over the blocks of
    /// <see cref="TwoPassBlockRows"/> rows holding a selected row when those are few enough
    /// (<see cref="TwoPassMaxCoveredShare"/>), otherwise over the whole group, as a one-pass read does. Its bytes
    /// are requested when the first pass starts, alongside the first pass's own, so that skipping a block saves
    /// its decoding without costing a round trip (doc/row-level-filtering.md §11, F5).
    /// </summary>
    /// <param name="reservation">A parallel read's reservation, or null for a serial read. The first pass's
    /// decoded predicate columns, kept for the whole group when the read returns them, are held against it, and
    /// every decoded batch's RAW size sets its estimate, as the one-pass read's raw batches do.</param>
    /// <param name="growth">A parallel read's decoded-size learning, or null; taught by each pass on its own, against
    /// its baseline in <paramref name="estimate"/>: the first pass from a group it decoded in one batch, the second
    /// from one it decoded whole in one batch, every row built (#848 review round 2).</param>
    /// <param name="estimate">What the first step reserved, and each pass's decoded estimate before growth.</param>
    /// <param name="filterIo">The predicate columns' chunks fetched ahead, or null to fetch them as pass 1 reads.
    /// Not disposed here.</param>
    /// <param name="outputIo">The output columns' chunks fetched ahead, or null to start fetching them here. Not
    /// disposed here.</param>
    /// <param name="prefetchOutput">False when the caller declined to prefetch the output chunks (see
    /// <see cref="TryPrefetch"/>): the second pass then reads them through the file, in page windows, rather than
    /// whole (#882 review).</param>
    private async IAsyncEnumerable<SelectedRecordBatch> ReadTwoPassAsync(
        RowGroupPlan plan,
        TwoPassColumns columns,
        BatchSelector selector,
        ScanReservation? reservation,
        DecodedGrowth? growth,
        TwoPassEstimate estimate,
        [System.Runtime.CompilerServices.EnumeratorCancellation]
        CancellationToken cancellationToken,
        PrefetchedFile? filterIo = null,
        PrefetchedFile? outputIo = null,
        bool prefetchOutput = true)
    {
        var outputCtx = await PrepareRowGroupAsync(plan.Index, ColumnSelection.FromNames(columns.OutputOnly), cancellationToken).ConfigureAwait(false);
        int groupRows = outputCtx.RowCount;
        // Unprefetched when a chunk is too large for one buffer: a >2 GiB chunk could not be fetched whole (#882 review).
        await using var ownPrefetch = outputIo is null && prefetchOutput
            ? TryPrefetch(outputCtx.Ranges, cancellationToken)
            : null;
        IRandomAccessFile prefetched = outputIo ?? ownPrefetch ?? _file;

        // Pass 1: the predicates' columns, in BatchSize batches unless the returned ones must be kept for the
        // whole group (then one batch, which eligibility allowed only where BatchSize would not split it).
        bool keep = columns.FilterOutputs.Count > 0;
        var selection = new ulong[SelectionMask.WordCount(groupRows)];
        RecordBatch? first = null;
        bool[] moved = [];
        long firstPassDecoded = 0, secondPassDecoded = 0;
        int firstPassBatches = 0, secondPassBatches = 0;
        try
        {
            long kept = 0;
            int row = 0;
            await foreach (var batch in ReadBatchesAsync(
                               // The OffsetIndexes planning read with the page index, reused as ReadPlannedAsync
                               // does: a first pass cut into batches builds page maps from them, and would otherwise
                               // fetch them again.
                               plan.Index, ColumnSelection.FromNames(columns.Filter), ranges: null, plan.OffsetIndexes, cancellationToken,
                               io: filterIo,
                               batchRows: keep || !SplitsGroup(groupRows) ? groupRows : null,
                               answers: selector.Answerable).ConfigureAwait(false))
            {
                int start = row;
                row += batch.Length;
                firstPassBatches++;
                long size = ArrowSizes.EstimatedBytes(batch);
                firstPassDecoded += size;
                reservation?.Observe(size);
                // Never yielded, so never settled: charged now where it outgrows the reservation, as when a
                // dictionary declines to answer and the pass decodes values (#848 review).
                reservation?.Cover(size);
                try
                {
                    if (start == 0 && batch.Length == groupRows)
                    {
                        kept += selector.ComputeSelection(batch, plan.GroupStart, selection);
                    }
                    else
                    {
                        var words = new ulong[SelectionMask.WordCount(batch.Length)];
                        kept += selector.ComputeSelection(batch, plan.GroupStart + start, words);
                        OrInto(selection, start, words, batch.Length);
                    }
                }
                catch
                {
                    batch.Dispose();
                    throw;
                }

                if (keep && first is null && start == 0 && batch.Length == groupRows)
                {
                    first = batch;
                    moved = new bool[batch.ColumnCount];
                }
                else
                {
                    batch.Dispose();
                }
            }

            // Each pass learns against its own estimate: one ratio learnt from both summed is diluted by the pass
            // that grew less, and then applied to each alone could leave the one that grew more short (#848 review
            // round 2). The first pass decodes every row, so it learns from any group it read in one batch.
            if (growth is not null && firstPassBatches == 1)
                growth.Observe(estimate.FilterBaseline, firstPassDecoded);

            if (kept == 0)
                yield break;
            if (keep && first is null)
                throw new InvalidOperationException($"Row group {plan.Index}'s predicate columns were not read as one batch.");

            // What the first pass keeps for the whole group is held for as long.
            if (first is not null && reservation is not null)
                await reservation.HoldAsync(ArrowSizes.EstimatedBytes(first), cancellationToken).ConfigureAwait(false);

            // Pass 2: only the blocks holding a selected row, when they are few enough; otherwise everything. Page
            // maps come from the prefetched chunks' headers, never from an OffsetIndex read now: that would be the
            // dependent request the prefetch is there to avoid. The OffsetIndexes planning read with the page index (one
            // that narrowed nothing, or the group would not be read in two passes), or else read ahead for the string
            // columns while the first pass ran, still size the string slices (#894).
            var ranges = SelectedBlocks(selection, groupRows, out long covered);
            IReadOnlyList<RowRange>? passTwoRanges = covered <= groupRows * TwoPassMaxCoveredShare ? ranges : null;

            // A dense second pass read as one batch keeps the selected rows as it decodes (phase 2): each page drops
            // its deselected rows, skipping their values where the decoder can, so the batch comes back holding
            // only the selected rows, with nothing to gather. With decoders that skip, this beats the gather at
            // every selectivity measured (doc/row-level-filtering.md §15).
            // A group a batch size splits keeps rows too when the selected rows fit one batch: the one batch it
            // decodes holds only those, within the bound (#652). Decoded in batches and gathered instead, a selective
            // filter's second pass cost 60-70% more CPU than unbatched.
            byte[]? keepRows = passTwoRanges is null && kept < groupRows
                               && (!SplitsGroup(groupRows) || kept <= _options.BatchSize!.Value)
                ? KeepMask(selection, groupRows)
                : null;
            long wholeGroupHold = 0;
            // From the mask's rent on: a wait below that is cancelled (a consumer that stops early) still returns it,
            // and lets go only of what was held (#903 review).
            try
            {
                // That one decode builds its columns at the kept rows and room for each column's largest page (#880).
                long keepRowsBytes = 0;
                if (keepRows is not null && reservation is not null)
                {
                    var metadata = await ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
                    var schema = await GetSchemaAsync(cancellationToken).ConfigureAwait(false);
                    keepRowsBytes = await KeepRowsDecodeBytesAsync(
                        metadata.RowGroups[plan.Index], schema, outputCtx, prefetched as PrefetchedFile, kept,
                        cancellationToken).ConfigureAwait(false);
                }
                // A group the batch size splits decodes past its batch-sized reservation: held for the pass, and let go
                // after it (#873 review).
                if (keepRows is not null && reservation is not null && SplitsGroup(groupRows))
                {
                    await reservation.HoldAsync(keepRowsBytes, cancellationToken).ConfigureAwait(false);
                    wholeGroupHold = keepRowsBytes;
                }
                // The second pass's first batch is reserved only now, when the first pass has said how many rows it
                // keeps (#887). Reserved up front as if no row were dropped, a selective filter held a whole batch's
                // share of the output columns per group in flight: on a budget it binds, units waited for room their
                // reads never used (TPC-H lineitem, l_quantity < 2, window 16, 256 MiB: 0.42 -> 0.20 s). A unit that
                // waits here holds what its first pass keeps for the group, and the front unit is always admitted
                // (ScanMemoryBudget).
                if (reservation is not null && growth is not null)
                {
                    long passTwo = keepRows is not null
                        // The keep-rows decode, grown as SecondPass is: the footer underestimates dictionary-encoded
                        // strings. A split group holds that decode above, but the one batch it yields is charged against
                        // this reservation, which the hold does not count (#903 review: after a first pass answered
                        // from a dictionary, 193,500 bytes past it). That batch is built in the decode's buffers and
                        // holds at most one batch's rows, so either bounds it.
                        ? SplitsGroup(groupRows)
                            ? Math.Min(estimate.SecondPass, growth.Apply(keepRowsBytes))
                            : growth.Apply(keepRowsBytes)
                        // Selected blocks or not, the whole share: a block's batch holds the whole pages it touches,
                        // which its rows do not bound (block [8192, 16384) over 10,000-row pages decodes 20,000 rows,
                        // #903 review); and a split group's SecondPass is already one batch's (any-start) share (#900).
                        : estimate.SecondPass;
                    long firstBatchRows = _options.BatchSize is int size && size > 0 ? Math.Min(size, kept) : kept;
                    await reservation.RaisePendingAsync(passTwo, firstBatchRows, groupRows, cancellationToken)
                        .ConfigureAwait(false);
                }

                int range = 0;
                long cursor = passTwoRanges?[0].Start ?? 0;
                var passTwoIndexes = plan.OffsetIndexes
                    ?? (plan.StringIndexes is { } ahead ? await ahead.ConfigureAwait(false) : null);
                await foreach (var batch in ReadBatchesAsync(
                                   plan.Index, ColumnSelection.FromNames(columns.OutputOnly), passTwoRanges, passTwoIndexes, cancellationToken,
                                   io: prefetched, batchRows: keepRows is null ? null : groupRows, useOffsetIndex: false,
                                   keepRows: keepRows).ConfigureAwait(false))
                {
                    int start = checked((int)cursor);
                    cursor += batch.Length;
                    if (passTwoRanges is not null && cursor == passTwoRanges[range].End && range + 1 < passTwoRanges.Count)
                        cursor = passTwoRanges[++range].Start;

                    secondPassBatches++;
                    long size = ArrowSizes.EstimatedBytes(batch);
                    secondPassDecoded += size;
                    reservation?.Observe(size);
                    // Settled at the selected rows' size; the raw batch exists until then.
                    reservation?.Cover(size);
                    var selected = keepRows is null
                        ? SecondPass(batch, start, selection, first, plan.GroupStart, columns, moved, selector)
                        : SecondPass(batch, start: 0, selection, first, plan.GroupStart, columns, moved, selector, groupRows);
                    if (selected is { } result)
                        yield return result;
                }
            }
            finally
            {
                if (keepRows is not null)
                    ArrayPool<byte>.Shared.Return(keepRows);
                if (wholeGroupHold > 0)
                    reservation!.ReleaseHeld(wholeGroupHold);
            }

            // The second pass, only from a group it decoded whole in one batch, every row built: one that kept rows as
            // it decoded, or read only some blocks, measured less than it decoded.
            if (growth is not null && passTwoRanges is null && keepRows is null && secondPassBatches == 1)
                growth.Observe(estimate.OutputBaseline, secondPassDecoded);
        }
        finally
        {
            // `first` goes, except a column handed to a result whole (every row kept), which is the result's now and
            // may already be disposed. No gathered result shares its buffers: a returned predicate column of a type
            // whose gather would share them never takes this path (TwoPassColumnsFor).
            if (first is not null)
            {
                for (int i = 0; i < first.ColumnCount; i++)
                {
                    if (!moved[i])
                        first.Column(i).Dispose();
                }
            }
        }
    }

    /// <summary>
    /// Row group <paramref name="rowGroupIndex"/>'s rows that <paramref name="keepRows"/> keeps (one byte per row, 1
    /// to keep), of flat columns, cut as they are decoded: the second pass's path, for tests to compare against a
    /// whole read gathered afterwards.
    /// </summary>
    internal async ValueTask<RecordBatch> ReadRowGroupKeepingAsync(
        int rowGroupIndex, IReadOnlyList<string> columnNames, byte[] keepRows, CancellationToken cancellationToken = default)
    {
        var metadata = await ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
        int rows = checked((int)metadata.RowGroups[rowGroupIndex].NumRows);
        RecordBatch? result = null;
        await foreach (var batch in ReadBatchesAsync(
                           rowGroupIndex, ColumnSelection.FromNames(columnNames), ranges: null, offsetIndexes: null, cancellationToken,
                           batchRows: Math.Max(1, rows), keepRows: keepRows).ConfigureAwait(false))
        {
            result?.Dispose();
            result = batch;
        }

        return result ?? throw new InvalidOperationException($"Row group {rowGroupIndex} returned no batch.");
    }

    /// <summary>The selection as one byte per row (1 keep, 0 drop), from the pool: the decoders' form of it.</summary>
    private static byte[] KeepMask(ulong[] selection, int rows)
    {
        var keep = ArrayPool<byte>.Shared.Rent(rows);
        for (int r = 0; r < rows; r++)
            keep[r] = (byte)((selection[r >> 6] >> (r & 63)) & 1);
        return keep;
    }

    /// <summary>ORs the first <paramref name="rows"/> bits of <paramref name="source"/> into
    /// <paramref name="target"/> from bit <paramref name="offset"/>.</summary>
    private static void OrInto(ulong[] target, int offset, ReadOnlySpan<ulong> source, int rows)
    {
        int shift = offset & 63, baseWord = offset >> 6;
        for (int j = 0; j < SelectionMask.WordCount(rows); j++)
        {
            ulong v = source[j];
            int tail = rows - (j << 6);
            if (tail < 64)
                v &= (1UL << tail) - 1;
            target[baseWord + j] |= v << shift;
            if (shift != 0 && baseWord + j + 1 < target.Length)
                target[baseWord + j + 1] |= v >> (64 - shift);
        }
    }

    /// <summary>
    /// The row ranges of the blocks of <see cref="TwoPassBlockRows"/> rows that hold a selected row, adjacent
    /// blocks merged; <paramref name="covered"/> is how many rows they span.
    /// </summary>
    internal static List<RowRange> SelectedBlocks(ReadOnlySpan<ulong> selection, int rows, out long covered)
    {
        var ranges = new List<RowRange>();
        covered = 0;
        const int wordsPerBlock = TwoPassBlockRows / 64;
        for (int block = 0; block * TwoPassBlockRows < rows; block++)
        {
            int firstWord = block * wordsPerBlock;
            int endWord = Math.Min(firstWord + wordsPerBlock, selection.Length);
            bool any = false;
            for (int w = firstWord; w < endWord && !any; w++)
                any = selection[w] != 0;
            if (!any)
                continue;

            long start = (long)block * TwoPassBlockRows;
            long end = Math.Min(start + TwoPassBlockRows, rows);
            covered += end - start;
            if (ranges.Count > 0 && ranges[^1].End == start)
                ranges[^1] = ranges[^1] with { End = end };
            else
                ranges.Add(new RowRange(start, end));
        }

        return ranges;
    }

    /// <summary>
    /// The selected rows of a second-pass batch (the output columns no predicate reads, rows
    /// [<paramref name="start"/>, start + its length) of the group), joined with the same rows of the returned
    /// predicate columns from <paramref name="first"/>, in the order a one-pass read returns them; null when the
    /// batch holds no selected row. Takes ownership of <paramref name="batch"/>. <paramref name="first"/> is null
    /// when the read returns none of the predicate columns.
    /// </summary>
    /// <param name="compactedFrom">When the batch's rows were already cut to the selection as they were decoded
    /// (it holds only the selected rows of a whole group of this many rows), that group's size; otherwise null,
    /// and the batch holds every row of its range.</param>
    private static SelectedRecordBatch? SecondPass(
        RecordBatch batch, int start, ulong[] selection, RecordBatch? first, long groupStart,
        TwoPassColumns columns, bool[] moved, BatchSelector selector, int? compactedFrom = null)
    {
        int rows = compactedFrom ?? batch.Length;
        int[] indices = ArrayPool<int>.Shared.Rent(Math.Max(1, rows));
        RecordBatch owned = batch; // released on failure: the batch, or once gathered, its copy
        RecordBatch? predicateColumns = null;
        bool done = false, passedThrough = false;
        try
        {
            int kept = SelectedIn(selection, start, rows, indices);
            if (kept == 0)
                return null;

            var local = indices.AsSpan(0, kept);
            RecordBatch output = batch;
            if (compactedFrom is not null)
            {
                if (batch.Length != kept)
                {
                    throw new InvalidOperationException(
                        $"The second pass kept {batch.Length} rows of a selection of {kept}.");
                }
            }
            else if (kept < rows)
            {
                output = BatchSelector.Gather(batch, local, static _ => true);
                BatchSelector.ReleaseAfterGather(batch, output);
                owned = output;
            }

            if (first is not null && kept == rows && start == 0 && rows == first.Length)
            {
                // Every row of the whole group is kept: the predicate columns are returned as they are, as a
                // one-pass read returns such a batch, rather than gathered row by row. They move to the result
                // (`moved`), so the caller's release of `first` leaves them alone.
                var fieldsKept = new List<Field>();
                var arraysKept = new List<IArrowArray>();
                for (int i = 0; i < first.ColumnCount; i++)
                {
                    var field = first.Schema.GetFieldByIndex(i);
                    if (!columns.FilterOutputs.Contains(field.Name))
                        continue;
                    fieldsKept.Add(field);
                    arraysKept.Add(first.Column(i));
                    moved[i] = true;
                }

                predicateColumns = new RecordBatch(new Apache.Arrow.Schema(fieldsKept, null), arraysKept, rows);
                passedThrough = true;
            }
            else if (first is not null)
            {
                // The same rows of the predicate columns, which hold the whole group: shifted by `start`.
                int[] absolute = new int[kept];
                for (int i = 0; i < kept; i++)
                    absolute[i] = start + local[i];
                predicateColumns = BatchSelector.Gather(first, absolute, columns.FilterOutputs.Contains);
            }

            var fields = new List<Field>(columns.OutputOrder.Count);
            var arrays = new List<IArrowArray>(columns.OutputOrder.Count);
            foreach (var name in columns.OutputOrder)
            {
                var source = columns.FilterOutputs.Contains(name) ? predicateColumns! : output;
                int i = source.Schema.GetFieldIndex(name);
                fields.Add(source.Schema.GetFieldByIndex(i));
                arrays.Add(source.Column(i));
            }

            var joined = new RecordBatch(new Apache.Arrow.Schema(fields, output.Schema.Metadata), arrays, kept);
            var result = new SelectedRecordBatch(joined, selector.Positions(groupStart + start, local));
            done = true;
            return result;
        }
        finally
        {
            ArrayPool<int>.Shared.Return(indices);
            if (!done)
            {
                // A gathered copy is ours; the group's own columns (every row kept) stay with `first`'s release.
                if (!passedThrough)
                    predicateColumns?.Dispose();
                else
                    System.Array.Clear(moved, 0, moved.Length); // never reached a result: `first`'s release has them
                owned.Dispose();
            }
        }
    }

    // The positions, relative to `start`, of the selected rows among [start, start + rows) of the group's
    // selection, written to `into`; returns how many.
    private static int SelectedIn(ulong[] selection, int start, int rows, int[] into)
    {
        int n = 0;
        int end = start + rows;
        for (int w = start >> 6; w <= (end - 1) >> 6; w++)
        {
            ulong bits = selection[w];
            int baseRow = w << 6;
            if (baseRow < start)
                bits &= ulong.MaxValue << (start - baseRow);
            if (baseRow + 64 > end)
                bits &= ulong.MaxValue >> (baseRow + 64 - end);
            while (bits != 0)
            {
                into[n++] = baseRow + System.Numerics.BitOperations.TrailingZeroCount(bits) - start;
                bits &= bits - 1;
            }
        }

        return n;
    }

    /// <summary>
    /// A two-pass read as one unit of a parallel read: reserves scan memory as
    /// <see cref="ReadPlannedAsync(RowGroupPlan, IReadOnlyList{string}?, ScanReservation, DecodedGrowth, CancellationToken, IReadOnlyDictionary{string, AnswerPlan}?)"/>
    /// does, holding the row group's compressed bytes for the whole read; the read itself holds what its first
    /// pass keeps and reports raw decoded sizes. As there, both passes' chunks start fetching once the hold is
    /// granted, before the read waits for room to decode (#829).
    /// </summary>
    private async IAsyncEnumerable<SelectedRecordBatch> ReadTwoPassAsync(
        RowGroupPlan plan,
        ColumnSelection readColumns,
        TwoPassColumns columns,
        BatchSelector selector,
        ScanReservation reservation,
        DecodedGrowth growth,
        [System.Runtime.CompilerServices.EnumeratorCancellation]
        CancellationToken cancellationToken)
    {
        var metadata = await ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
        var schema = await GetSchemaAsync(cancellationToken).ConfigureAwait(false);
        // Each pass's chunks are fetched apart, so a column both read (a returned predicate column in a group a batch
        // size splits, TwoPassColumnsForGroup) is held twice and counted twice (#873 review). Disjoint otherwise, and
        // then the same as the read's columns.
        long compressed = PlannedBytes(metadata.RowGroups[plan.Index], schema, columns.Filter, plan.Ranges).Compressed
                          + PlannedBytes(metadata.RowGroups[plan.Index], schema, columns.OutputOnly, plan.Ranges).Compressed;

        PrefetchedFile? filterIo = null, outputIo = null;
        IAsyncEnumerator<SelectedRecordBatch>? e = null;
        try
        {
            await reservation.HoldAsync(compressed, cancellationToken).ConfigureAwait(false);
            var filterCtx = await PrepareRowGroupAsync(plan.Index, ColumnSelection.FromNames(columns.Filter), cancellationToken).ConfigureAwait(false);
            // Null when a chunk is too large for one buffer: pass 1 then reads it as it decodes, as before.
            long prefetchCap = PrefetchCap(reservation);
            filterIo = TryPrefetch(filterCtx.Ranges, cancellationToken, prefetchCap);
            var outputCtx = await PrepareRowGroupAsync(plan.Index, ColumnSelection.FromNames(columns.OutputOnly), cancellationToken).ConfigureAwait(false);
            // Null likewise, or past what remains of the cap: the second pass then reads them in page windows, never
            // whole after all (#882 review).
            long outputCap = prefetchCap - (filterIo is null ? 0 : filterCtx.Ranges.Sum(r => r.Length));
            outputIo = TryPrefetch(outputCtx.Ranges, cancellationToken, outputCap);

            // Sized once the fetches are under way, as a one-pass read's first batch is: the OffsetIndexes it may read
            // take a round trip, and the first pass's page maps reuse them rather than fetch them again.
            var group = metadata.RowGroups[plan.Index];
            var pages = await TwoPassFirstBatchesFromPagesAsync(plan, group, schema, columns, selector.Answerable,
                cancellationToken).ConfigureAwait(false);
            if (pages.OffsetIndexes is { } offsetIndexes)
                plan = plan with { OffsetIndexes = offsetIndexes };
            var estimate = TwoPassFirstBatchEstimate(
                group, schema, columns, selector.Answerable, growth, plan.Ranges, pages.FilterBytes, pages.OutputBytes);
            // The first pass only: the second pass's first batch, and the host's bytes for the rows it hands on, are
            // reserved once the first pass has said how many rows survive (#887).
            reservation.SetInitialEstimate(estimate.FirstPass);

            e = ReadTwoPassAsync(
                    plan, columns, selector, reservation, growth, estimate, cancellationToken, filterIo, outputIo,
                    prefetchOutput: false)
                .GetAsyncEnumerator(cancellationToken);
            while (true)
            {
                await reservation.ReserveNextAsync(cancellationToken).ConfigureAwait(false);
                if (!await e.MoveNextAsync().ConfigureAwait(false))
                    break;
                yield return e.Current;
            }
        }
        finally
        {
            if (e is not null)
                await e.DisposeAsync().ConfigureAwait(false);
            if (outputIo is not null)
                await outputIo.DisposeAsync().ConfigureAwait(false);
            if (filterIo is not null)
                await filterIo.DisposeAsync().ConfigureAwait(false);
            reservation.ReleaseHeld();
        }
    }

    /// <summary>
    /// What a two-pass read of <paramref name="rowGroup"/> decodes for its first step (#846): the first pass, then the
    /// second pass's first batch. The first pass's batches are gone by then, or, when it keeps the returned predicate
    /// columns for the whole group, held apart (<see cref="ScanReservation.HoldAsync"/>). So the two are never summed:
    /// summing the filter and output columns, values included where the first pass decodes only answers, reserved
    /// 3-140x what a TPC-H Q6 scan decoded, and slowed it ~30% at a window of 16 (0.74 -> 0.52 s without). Only the
    /// first pass is reserved before the read. The second is reserved after the first, sized by the rows it kept
    /// (<see cref="ScanReservation.RaisePendingAsync"/>, #887).
    /// <list type="bullet">
    /// <item>The first pass is one batch of the whole group when it keeps returned predicate columns, else its
    /// <see cref="FirstBatchBytes(long, long, Metadata.RowGroup, SchemaDescriptor, ColumnSelection, IReadOnlyList{RowRange}?)"/>
    /// share. A predicate column the read may answer from its dictionary
    /// (<see cref="Data.DictionaryAnswer.MayAnswer"/>) adds the answers (a Boolean column and its validity); its values
    /// are left out only when the read drops it and the chunk is wholly dictionary-encoded, when the answers stand in
    /// for them. A fallback page's values are decoded (#804), and a returned column keeps them beside its answers
    /// (<see cref="Data.DictionaryAnswer"/>).</item>
    /// <item>The second pass's first batch is its
    /// <see cref="FirstBatchBytes(long, long, Metadata.RowGroup, SchemaDescriptor, ColumnSelection, IReadOnlyList{RowRange}?)"/>
    /// share of the output columns, as if no row were dropped: an upper bound, which the read replaces with a keep-rows
    /// decode's size once the first pass has run, and otherwise reserves whole.</item>
    /// </list>
    /// A dictionary can still decline (one no smaller than the batch's rows, or an entry that raises), and the pass then
    /// decodes values: each raw batch is charged as it is measured (<see cref="ScanReservation.Cover"/>). Both passes'
    /// decoded estimates are grown by <paramref name="growth"/>, which each pass teaches against its own baseline
    /// (<see cref="TwoPassEstimate"/>).
    /// </summary>
    internal TwoPassEstimate TwoPassFirstBatchEstimate(
        Metadata.RowGroup rowGroup, SchemaDescriptor schema, TwoPassColumns columns,
        IReadOnlyDictionary<string, AnswerPlan>? answers, DecodedGrowth growth, IReadOnlyList<RowRange>? ranges,
        long? filterPageBytes = null, long? outputPageBytes = null)
    {
        long rows = KeptRows(rowGroup, ranges);
        bool wholeFirstPass = !SplitsFirstPass(columns, rows);
        long bitmap = ((wholeFirstPass ? rows : _options.BatchSize!.Value) + 7) / 8;

        var (decodedFilter, answeredColumns) = TwoPassDecodedFilter(rowGroup, schema, columns, answers);
        // Values and validity of each answered column's Boolean answers. Sized from pages, they are in the pages' size.
        long answerBytes = filterPageBytes is not null && !wholeFirstPass ? 0 : answeredColumns.Count * 2 * bitmap;

        long filterFooter = PlannedBytes(rowGroup, schema, decodedFilter, ranges).Uncompressed;
        long filterGroup = growth.Apply(DecodedBytes(rowGroup, schema, decodedFilter, ranges));
        // Every filter column's values, answered or not: a dictionary that declines decodes them, and measuring that
        // against the answers alone would teach a growth of 30x or more, which every later reservation would carry.
        long filterBaseline = DecodedBytes(rowGroup, schema, columns.Filter, ranges) + answerBytes;
        // A batch holds the whole pages it touches: sized from them where an OffsetIndex says which (#846 gap 2).
        long firstPass = wholeFirstPass
            ? filterGroup
            : filterPageBytes is { } filterPages
                ? growth.Apply(filterPages)
                : FirstBatchBytes(filterGroup, filterFooter, rowGroup, schema, decodedFilter, ranges);
        firstPass += answerBytes;

        long outputFooter = PlannedBytes(rowGroup, schema, columns.OutputOnly, ranges).Uncompressed;
        long outputBaseline = DecodedBytes(rowGroup, schema, columns.OutputOnly, ranges);
        long secondPass = outputPageBytes is { } outputPages
            ? growth.Apply(outputPages)
            : FirstBatchBytes(growth.Apply(outputBaseline), outputFooter, rowGroup, schema, columns.OutputOnly, ranges);

        return new TwoPassEstimate(firstPass, secondPass, filterBaseline, outputBaseline);
    }

    /// <summary>Whether a two-pass read's first pass is cut into batches: only when it keeps no returned predicate
    /// column for the whole group and the batch size splits the group.</summary>
    private bool SplitsFirstPass(TwoPassColumns columns, long rows) => columns.FilterOutputs.Count == 0 && SplitsGroup(rows);

    /// <summary>
    /// The predicate columns a two-pass read's first pass decodes values of, and how many it may answer from their
    /// dictionaries instead (<see cref="TwoPassFirstBatchEstimate"/>): an answered column's values are left out only
    /// when the read drops it and the chunk is wholly dictionary-encoded.
    /// </summary>
    private static (List<string> Decoded, List<string> Answered) TwoPassDecodedFilter(
        Metadata.RowGroup rowGroup, SchemaDescriptor schema, TwoPassColumns columns,
        IReadOnlyDictionary<string, AnswerPlan>? answers)
    {
        var decoded = new List<string>(columns.Filter.Count);
        var answeredColumns = new List<string>();
        var (filterColumns, filterChunks) = ResolveColumns(schema, rowGroup, ColumnSelection.FromNames(columns.Filter));
        for (int i = 0; i < filterColumns.Count; i++)
        {
            var column = filterColumns[i];
            string name = column.Path[0];
            var meta = filterChunks[i].MetaData;
            bool answered = answers is not null && column.Path.Count == 1 && column.MaxRepetitionLevel == 0
                            && answers.ContainsKey(name) && meta is not null && Data.DictionaryAnswer.MayAnswer(meta);
            if (answered)
                answeredColumns.Add(name);
            bool answersStandIn = answered && !answers![name].KeepValues
                                  && MembershipPredicateEvaluator.IsWhollyDictionaryEncoded(meta!);
            if (!answersStandIn)
                decoded.Add(name);
        }
        return (decoded, answeredColumns);
    }

    /// <summary>
    /// #846 gap 2: the first batch of each pass of a two-pass read whose first pass is cut into batches, from the
    /// pages it decodes (<see cref="FirstBatchFromPagesAsync"/>), and the OffsetIndex bytes read to find them, for the
    /// first pass's page maps. A batch is a slice of whole decoded pages and keeps their buffers, so a 10,000-row batch
    /// over 4,096-row pages decodes 12,288 or 16,384 rows; its footer share counted 10,000, and the raw batch was
    /// charged past the budget. The first pass decodes all its batches under this one reservation, so it is sized by
    /// its LARGEST batch, answers included, over whole pages too (#900 review). The second pass is sized as if no row
    /// were dropped, as its footer share is, but for a batch starting at ANY row: it restarts its batches at each
    /// selected block, and a batch of [8192, 18192) over 10,000-row pages holds two (#900 review). Both
    /// passes' indexes come in one request. Null sizes where a pass has no usable index (the footer share stands), and
    /// nothing read when the first pass is one batch of the group.
    /// </summary>
    internal async ValueTask<(long? FilterBytes, long? OutputBytes, Dictionary<long, byte[]>? OffsetIndexes)>
        TwoPassFirstBatchesFromPagesAsync(
            RowGroupPlan plan, Metadata.RowGroup rowGroup, SchemaDescriptor schema, TwoPassColumns columns,
            IReadOnlyDictionary<string, AnswerPlan>? answers, CancellationToken cancellationToken)
    {
        if (!SplitsFirstPass(columns, KeptRows(rowGroup, plan.Ranges)))
            return (null, null, null);
        var (decoded, answered) = TwoPassDecodedFilter(rowGroup, schema, columns, answers);
        // The string columns' indexes the planner read ahead (#894), which the second pass would otherwise use: not
        // fetched again. Without a page index the plan carries no OffsetIndexes, and these are already on the way.
        var readAhead = plan.StringIndexes is { } ahead ? await ahead.ConfigureAwait(false) : null;
        var (filterBytes, indexes) = await FirstBatchFromPagesAsync(
            plan, ColumnSelection.FromNames(columns.Filter), cancellationToken, sized: new HashSet<string>(decoded),
            answered: new HashSet<string>(answered), fetchAlso: columns.OutputOnly, readAhead: readAhead,
            batches: PageBatches.Largest).ConfigureAwait(false);
        var (outputBytes, outputIndexes) = await FirstBatchFromPagesAsync(
            indexes is null ? plan : plan with { OffsetIndexes = indexes }, ColumnSelection.FromNames(columns.OutputOnly), cancellationToken,
            readAhead: readAhead, batches: PageBatches.AnyStart).ConfigureAwait(false);
        return (filterBytes, outputBytes, outputIndexes ?? indexes);
    }

    /// <summary>
    /// A two-pass read's first-step sizes (<see cref="TwoPassFirstBatchEstimate"/>): its first pass, reserved before
    /// the read, and its second pass's first batch as if no row were dropped, from which the read sizes what it reserves
    /// once the first pass is done (#887). Also each pass's decoded estimate before growth, which
    /// <see cref="DecodedGrowth"/> measures that pass against: the first pass's over every filter column's values plus
    /// the answers, the second pass's over the output columns.
    /// </summary>
    internal readonly record struct TwoPassEstimate(
        long FirstPass, long SecondPass, long FilterBaseline, long OutputBaseline);

    /// <summary>A selected batch's size for the scan budget: its columns and its explicit positions.</summary>
    internal static long SelectedBytes(SelectedRecordBatch batch) =>
        ArrowSizes.EstimatedBytes(batch.Batch)
        + (batch.Positions.Explicit is { } positions ? positions.Length * (long)sizeof(long) : 0);
}
