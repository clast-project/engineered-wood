// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Scans;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// #1210: a nested row group is decoded whole and returned as views of the decode, every one but the last saying the
/// next shares its buffers (<see cref="PositionedRecordBatch.SharesBuffersWithNext"/>), so that a parallel read's
/// budget charges the decode once. A selected read passes the flag on through what each view becomes, and ends the run
/// where it drops a decode's last view whole.
/// </summary>
public class NestedViewSharingTests : IDisposable
{
    // Row groups of 1,000, 1,000 and 250 rows, read 300 rows at a time: views of 300, 300, 300 and 100 rows, then one
    // view of the 250-row group's every row.
    private const int Rows = 2_250;
    private const int GroupRows = 1_000;
    private const int ViewRows = 300;

    private static readonly string[] Nested = ["id", "tags", "pt"];

    private readonly string _dir = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "ew-nested-views-" + Guid.NewGuid().ToString("N"))).FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    // ───── The flag on each view ─────

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task EachViewButADecodesLast_SharesTheNext(int concurrency)
    {
        using var reader = await OpenAsync(concurrency);
        var seen = new List<(long First, int Length, bool Shares)>();
        await foreach (var positioned in reader.ReadWithPositionsAsync(null, Nested))
        {
            seen.Add((positioned.FirstRow, positioned.Batch.Length, positioned.SharesBuffersWithNext));
            positioned.Batch.Dispose();
        }

        Assert.Equal(
            [
                (0, 300, true), (300, 300, true), (600, 300, true), (900, 100, false),
                (1000, 300, true), (1300, 300, true), (1600, 300, true), (1900, 100, false),
                (2000, 250, false), // a row group of one view
            ],
            seen);
    }

    /// <summary>A flat read decodes each batch on its own: no batch shares the next's buffers.</summary>
    [Fact]
    public async Task AFlatReadsBatches_ShareNothing()
    {
        using var reader = await OpenAsync(1);
        var seen = new List<(int Length, bool Shares)>();
        await foreach (var positioned in reader.ReadWithPositionsAsync(null, ["id"]))
        {
            seen.Add((positioned.Batch.Length, positioned.SharesBuffersWithNext));
            positioned.Batch.Dispose();
        }

        Assert.Equal(9, seen.Count);
        Assert.All(seen, s => Assert.False(s.Shares));
    }

    /// <summary>
    /// The ranges a plan reads of a row group are one decode: the view that ends a range still shares the next range's
    /// first view; only the last view of the last range does not.
    /// </summary>
    [Fact]
    public async Task ThePlannedRangesOfARowGroup_AreOneDecode()
    {
        using var reader = await OpenAsync(1);
        var plan = new ParquetFileReader.RowGroupPlan(0, 0, [new RowRange(0, 250), new RowRange(500, 1000)], null);
        var seen = new List<(long First, int Length, bool Shares)>();
        await foreach (var positioned in reader.ReadPlannedAsync(plan, ColumnSelection.FromNames(Nested), CancellationToken.None))
        {
            seen.Add((positioned.FirstRow, positioned.Batch.Length, positioned.SharesBuffersWithNext));
            positioned.Batch.Dispose();
        }

        Assert.Equal([(0, 250, true), (500, 300, true), (800, 200, false)], seen);
    }

    /// <summary>
    /// A later view of a decode reserves what the host adds to as many rows as any batch of the read holds, not as the
    /// view before it held (#1211 review): a short view ending a planned range comes before a full one. Both reads that
    /// reserve: a planned row group's, and a whole file's read ahead.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ALaterView_ReservesWhatTheHostAddsToAFullBatch(bool readAhead)
    {
        const long perRow = 1_000;
        using var reader = await OpenAsync(1);
        var budget = new ScanMemoryBudget(1L << 30);
        var reservation = new ScanReservation(budget, 0) { ChargesSharedRunsOnce = true, AddedBytesPerRow = perRow };
        var plan = new ParquetFileReader.RowGroupPlan(0, 0, [new RowRange(0, 250), new RowRange(500, 1000)], null);
        var read = readAhead
            ? reader.ReadFileReservingAsync(ColumnSelection.FromNames(Nested), null, reservation, 1, CancellationToken.None)
            : reader.ReadPlannedAsync(
                plan, ColumnSelection.FromNames(Nested), reservation, new ParquetFileReader.DecodedGrowth(),
                CancellationToken.None);
        long settled = 0;
        bool first = true;
        int laterViews = 0;
        await foreach (var positioned in read)
        {
            if (!first)
            {
                long reserved = budget.Used - settled;
                Assert.True(reserved >= positioned.Batch.Length * perRow,
                    $"the view at {positioned.FirstRow} of {positioned.Batch.Length} rows reserved {reserved} bytes");
                laterViews++;
                reservation.SettleShared(0);
            }
            else
            {
                reservation.Settle(ArrowSizes.EstimatedBytes(positioned.Batch));
            }

            settled = budget.Used;
            first = !positioned.SharesBuffersWithNext;
            positioned.Batch.Dispose();
        }

        Assert.True(laterViews >= 2);
    }

    /// <summary>
    /// A parallel read whose consumer waits holds every row group's views queued: each decode is charged once, not
    /// once per view.
    /// </summary>
    [Fact]
    public async Task AParallelRead_ChargesEachDecodeOnce()
    {
        long expected = 0;
        using (var serial = await OpenAsync(1))
        {
            await foreach (var positioned in serial.ReadWithPositionsAsync(null, Nested))
            {
                if (positioned.FirstRow % GroupRows == 0)
                    expected += ArrowSizes.EstimatedBytes(positioned.Batch);
                positioned.Batch.Dispose();
            }
        }

        using var reader = await OpenAsync(3);
        int rows = 0;
        await foreach (var positioned in reader.ReadWithPositionsAsync(null, Nested))
        {
            if (rows == 0)
            {
                // Every view of every row group is queued once the reads are done: the first, taken, carried
                // nothing; its decode's charge goes with its last view.
                Assert.Equal(expected, await SettledUsedAsync(reader.LastScanBudget!));
            }

            rows += positioned.Batch.Length;
            positioned.Batch.Dispose();
        }

        Assert.Equal(Rows, rows);
        AssertReturned(reader.LastScanBudget);
    }

    /// <summary>
    /// A reserving read reserves a decode before its first view only: before each later view, which decodes nothing,
    /// it reserves what the host adds (here nothing), once the scan charges a run of views once. One that charges each
    /// item on its own reserves each view in full.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AReservingRead_ReservesADecodeOnceForItsViews(bool chargesRunsOnce)
    {
        using var reader = await OpenAsync(1);
        var budget = new ScanMemoryBudget(1L << 30);
        var reservation = new ScanReservation(budget, 0) { ChargesSharedRunsOnce = chargesRunsOnce };
        var plan = new ParquetFileReader.RowGroupPlan(0, 0, null, null);
        long settled = 0; // what the budget held once the view before was settled
        int views = 0;
        await foreach (var positioned in reader.ReadPlannedAsync(
                           plan, ColumnSelection.FromNames(Nested), reservation, new ParquetFileReader.DecodedGrowth(),
                           CancellationToken.None))
        {
            if (views > 0)
            {
                long reserved = budget.Used - settled;
                if (chargesRunsOnce)
                    Assert.True(reserved <= 0, $"view {views} reserved {reserved} bytes");
                else
                    Assert.True(reserved >= ArrowSizes.EstimatedBytes(positioned.Batch), $"view {views} reserved {reserved} bytes");
            }

            // The scan's charge: the decode with the first view, nothing with the others.
            reservation.Settle(views == 0 ? ArrowSizes.EstimatedBytes(positioned.Batch) : 0);
            settled = budget.Used;
            views++;
            positioned.Batch.Dispose();
        }

        Assert.Equal(4, views);
    }

    // ───── A selected read ─────

    // In the first row group, a hole in view 0 (two slices), a third of view 1's rows (gathered), view 2 whole, and
    // view 3 (the decode's last) every row; in the second, view 1 every row (a decode's middle view), and one row of
    // view 3; the third row group untouched.
    private static IEnumerable<long> Excluded() =>
    [
        10,
        .. Enumerable.Range(300, 300).Where(r => (r - 300) % 3 == 0).Select(r => (long)r),
        .. Enumerable.Range(900, 100).Select(r => (long)r),
        .. Enumerable.Range(1300, 300).Select(r => (long)r),
        1999,
    ];

    /// <summary>
    /// What each view becomes says the next shares when the view did: the last of its slices, a gather of it, the
    /// view whole. A view dropped whole in the middle of a decode leaves the run going; the decode's last view dropped
    /// ends it with the item before it.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ASelectedReadsItems_CarryTheirViewsFlag(int concurrency)
    {
        using var reader = await OpenAsync(concurrency);
        var seen = new List<(long FirstId, int Length, bool Shares, bool SameView, bool Decode, int Dropped)>();
        await foreach (var selected in reader.ReadSelectedAsync(Scan()))
        {
            using (selected)
            {
                var ids = (Int64Array)selected.Batch.Column(0);
                seen.Add((ids.GetValue(0)!.Value, selected.Batch.Length, selected.SharesBuffersWithNext,
                    selected.SameViewAsNext, selected.DecodeBuffers is not null, selected.ViewsDroppedBefore));
            }
        }

        // SameView: the next item is cut from the same view. Decode: the first item of a view the decode goes on past
        // carries the view's buffers as read; Dropped, the views of its decode dropped since the item before (#1211 review).
        Assert.Equal(
            [
                (0, 10, true, true, true, 0), (11, 289, true, false, false, 0), // view 0's two slices
                (301, 200, true, false, true, 0), // view 1, gathered
                (600, 300, false, false, true, 0), // view 2, whole: the last item of its decode, as view 3 is dropped
                (1000, 300, true, false, true, 0), // view 1 dropped: the run goes on
                (1600, 300, true, false, true, 1),
                (1900, 99, false, false, false, 0), // view 3's one slice: the decode's last view
                (2000, 250, false, false, false, 0),
            ],
            seen);
    }

    /// <summary>
    /// A selected batch's equality is the batch, its positions and whether it shares its buffers with the next, as it
    /// was before the scan's later bookkeeping was added (#1211 review): that is no part of it.
    /// </summary>
    [Fact]
    public void ASelectedBatchsEquality_IgnoresTheScansBookkeeping()
    {
        using var batch = new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", Int64Type.Default, false)], null),
            [new Int64Array.Builder().Append(1).Build()], 1);
        var plain = new SelectedRecordBatch(batch, new RowPositions(5, null)) { SharesBuffersWithNext = true };
        var marked = plain with { SameViewAsNext = true, DecodeBuffers = [], ViewsDroppedBefore = 2 };

        Assert.Equal(plain, marked);
        Assert.Equal(plain.GetHashCode(), marked.GetHashCode());
        Assert.NotEqual(plain, plain with { SharesBuffersWithNext = false });
    }

    /// <summary>
    /// A parallel selected read in which every view is gathered (#1211 review): the gathers let the views' buffers go,
    /// but each decode stays allocated until its last view, and is charged with its run's first item. A stalled read
    /// holds at least what it holds when no row is excluded, and every item is a view of its decode.
    /// </summary>
    [Fact]
    public async Task AParallelSelectedReadOfGatheredViews_ChargesTheirDecodes()
    {
        long whole = await StalledAsync([Rows - 1]); // one row of the file's last view, so that the read selects
        long gathered = await StalledAsync(Enumerable.Range(0, Rows).Where(r => r % 3 == 0).Select(r => (long)r));
        Assert.True(gathered >= whole, $"gathered views hold {gathered}, the whole views {whole}");

        async Task<long> StalledAsync(IEnumerable<long> excluded)
        {
            using var reader = await OpenAsync(3);
            long stalled = 0;
            int items = 0;
            await foreach (var selected in reader.ReadSelectedAsync(
                               new ParquetScan { Columns = Nested, ExcludedRows = new Exclusions(excluded) }))
            {
                if (items++ == 0)
                    stalled = await SettledUsedAsync(reader.LastScanBudget!);
                selected.Dispose();
            }

            Assert.Equal(0, reader.LastScanBudget!.LeftAtClose);
            return stalled;
        }
    }

    /// <summary>
    /// A parallel selected read whose consumer waits: each decode is charged once, with what a view adds of its own on
    /// top (a gather's copy and its positions), and the charge is all returned when the read ends.
    /// </summary>
    [Fact]
    public async Task AParallelSelectedRead_ChargesEachDecodeOnce_AndWhatAViewAdds()
    {
        long expected = 0;
        using (var serial = await OpenAsync(1))
        {
            bool first = true;
            await foreach (var selected in serial.ReadSelectedAsync(Scan()))
            {
                using (selected)
                {
                    if (first)
                        expected += ParquetFileReader.SelectedBytes(selected); // the decode
                    else if (selected.Positions.Explicit is { } positions) // the gather: all of it its own
                        expected += ArrowSizes.EstimatedBytes(selected.Batch) + positions.Length * sizeof(long);
                    first = !selected.SharesBuffersWithNext;
                }
            }
        }

        using var reader = await OpenAsync(3);
        int items = 0;
        await foreach (var selected in reader.ReadSelectedAsync(Scan()))
        {
            if (items++ == 0)
                Assert.Equal(expected, await SettledUsedAsync(reader.LastScanBudget!));
            selected.Dispose();
        }

        // The second row group's view 1, dropped in the middle of its decode, was reserved, and released before view 2
        // was settled (#1211 review).
        Assert.Equal(1, reader.LastScanBudget!.DroppedViewsReleased);

        Assert.Equal(8, items);
        AssertReturned(reader.LastScanBudget);
    }

    // ───── However a read ends ─────

    /// <summary>
    /// A parallel read that stops part-way through a decode's views, at a decode's end, or is cancelled, returns every
    /// byte it charged: by the read, not swept up when the budget closed.
    /// </summary>
    [Theory]
    [InlineData("positioned", "break", 1)]
    [InlineData("positioned", "break", 4)]
    [InlineData("positioned", "break", 6)]
    [InlineData("positioned", "cancel", 2)]
    [InlineData("selected", "break", 1)]
    [InlineData("selected", "break", 4)]
    [InlineData("selected", "break", 6)]
    [InlineData("selected", "cancel", 2)]
    public async Task HoweverAParallelReadEnds_ItsBudgetIsReturned(string read, string ending, int take)
    {
        using var reader = await OpenAsync(3);
        using var cts = new CancellationTokenSource();
        int n = 0;
        try
        {
            if (read == "positioned")
            {
                await foreach (var positioned in reader.ReadWithPositionsAsync(null, Nested, cts.Token))
                {
                    positioned.Batch.Dispose();
                    if (++n == take && Stop())
                        break;
                }
            }
            else
            {
                await foreach (var selected in reader.ReadSelectedAsync(Scan(), cts.Token))
                {
                    selected.Dispose();
                    if (++n == take && Stop())
                        break;
                }
            }

            Assert.Equal("break", ending);
        }
        catch (OperationCanceledException)
        {
            Assert.Equal("cancel", ending);
        }

        Assert.Equal(take, n);
        AssertReturned(reader.LastScanBudget);

        bool Stop()
        {
            if (ending == "cancel")
            {
                cts.Cancel();
                return false;
            }

            return true;
        }
    }

    /// <summary>
    /// A selection disposes what it has not handed on when the read stops: the item it holds back, because it says the
    /// next shares its buffers, when the read fails before the next comes; the next view, when the consumer stops on the
    /// item held back before it.
    /// </summary>
    [Theory]
    [InlineData("fail")]
    [InlineData("stop")]
    public async Task AHeldBackItem_IsDisposedWhenTheReadStops(string ending)
    {
        var allocator = new CountingAllocator();
        var selector = new BatchSelector(null, null, []);
        int taken = 0;
        try
        {
            await foreach (var selected in selector.SelectAsync(Views(allocator, ending)))
            {
                taken++;
                selected.Dispose();
                break; // the first view, which shares, goes out only once the second has come
            }
        }
        catch (InvalidOperationException) when (ending == "fail")
        {
        }

        Assert.Equal(ending == "stop" ? 1 : 0, taken);
        Assert.Equal(0, allocator.Live);

        static async IAsyncEnumerable<PositionedRecordBatch> Views(CountingAllocator allocator, string ending)
        {
            await Task.Yield();
            yield return new PositionedRecordBatch(Batch(allocator, 0), 0) { SharesBuffersWithNext = true };
            if (ending == "fail")
                throw new InvalidOperationException("the read failed");
            yield return new PositionedRecordBatch(Batch(allocator, 1), 1) { SharesBuffersWithNext = true };
            yield return new PositionedRecordBatch(Batch(allocator, 2), 2) { SharesBuffersWithNext = false };
        }
    }

    /// <summary>
    /// A selection whose input holds two decodes, the first's last view wholly excluded: the item before that view,
    /// held back because it said the next shares, goes out at once and ending its run, not with the next decode's
    /// first item and still saying it shares.
    /// </summary>
    [Fact]
    public async Task ADroppedLastView_EndsItsDecodesRun()
    {
        var allocator = new CountingAllocator();
        var selector = new BatchSelector(null, new Exclusions([1]), []);
        var got = new List<(long First, bool Shares)>();
        await foreach (var selected in selector.SelectAsync(Views()))
        {
            got.Add((selected.Positions[0], selected.SharesBuffersWithNext));
            selected.Dispose();
        }

        Assert.Equal([(0L, false), (2L, false)], got);
        Assert.Equal(0, allocator.Live);

        async IAsyncEnumerable<PositionedRecordBatch> Views()
        {
            await Task.Yield();
            yield return new PositionedRecordBatch(Batch(allocator, 0), 0) { SharesBuffersWithNext = true };
            yield return new PositionedRecordBatch(Batch(allocator, 1), 1); // its decode's last view, excluded
            yield return new PositionedRecordBatch(Batch(allocator, 2), 2); // the next decode's only view
        }
    }

    private static RecordBatch Batch(CountingAllocator allocator, long id) => new(
        new Apache.Arrow.Schema([new Field("id", Int64Type.Default, false)], null),
        [new Int64Array.Builder().Append(id).Build(allocator)], 1);

    [Fact]
    public void APositionedBatchsEquality_IgnoresItsFlag()
    {
        using var batch = new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", Int64Type.Default, false)], null),
            [new Int64Array.Builder().Append(1).Build()], 1);
        var plain = new PositionedRecordBatch(batch, 5);
        var shared = plain with { SharesBuffersWithNext = true };
        Assert.Equal(plain, shared);
        Assert.Equal(plain.GetHashCode(), shared.GetHashCode());
        Assert.NotEqual(plain, plain with { FirstRow = 6 });
    }

    // ───── Helpers ─────

    private static ParquetScan Scan() => new()
    {
        Columns = Nested,
        ExcludedRows = new Exclusions(Excluded()),
    };

    private async Task<ParquetFileReader> OpenAsync(int concurrency)
    {
        string path = await WriteFileAsync();
        var file = new LocalRandomAccessFile(path);
        return new ParquetFileReader(file, ownsFile: true, new ParquetReadOptions
        {
            BatchSize = ViewRows,
            MaxConcurrentRowGroups = concurrency,
        }) { TwoPassReads = false };
    }

    private async Task<string> WriteFileAsync()
    {
        string path = Path.Combine(_dir, "views.parquet");
        if (File.Exists(path))
            return path;

        var id = new Int64Array.Builder();
        var tags = new ListArray.Builder(Int32Type.Default);
        var tagValues = (Int32Array.Builder)tags.ValueBuilder;
        var x = new Int32Array.Builder();
        var y = new StringArray.Builder();
        for (int r = 0; r < Rows; r++)
        {
            id.Append(r);
            if (r % 7 == 3)
            {
                tags.AppendNull();
            }
            else
            {
                tags.Append();
                for (int t = 0; t < r % 4; t++)
                    tagValues.Append(r * 10 + t);
            }

            x.Append(r % 97);
            y.Append("y" + r);
        }

        var pointType = new StructType([new Field("x", Int32Type.Default, false), new Field("y", StringType.Default, false)]);
        var point = new StructArray(pointType, Rows, [x.Build(), y.Build()], ArrowBuffer.Empty, nullCount: 0);
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("tags", new ListType(Int32Type.Default), true))
            .Field(new Field("pt", pointType, false))
            .Build();
        using var batch = new RecordBatch(schema, [id.Build(), tags.Build(), point], Rows);

        await using var output = new LocalSequentialFile(path);
        await using var writer = new ParquetFileWriter(output, ownsFile: false,
            ParquetWriteOptions.Default with { RowGroupMaxRows = GroupRows });
        await writer.WriteRowGroupAsync(batch);
        await writer.CloseAsync();
        return path;
    }

    /// <summary>What the budget holds once it stops changing: the reads have queued all they can.</summary>
    private static async Task<long> SettledUsedAsync(ScanMemoryBudget budget)
    {
        long last = budget.Used;
        int still = 0;
        for (int i = 0; i < 200 && still < 10; i++)
        {
            await Task.Delay(30);
            long now = budget.Used;
            still = now == last ? still + 1 : 0;
            last = now;
        }

        return last;
    }

    private static void AssertReturned(ScanMemoryBudget? budget)
    {
        Assert.NotNull(budget);
        Assert.True(budget!.Peak > 0);
        Assert.Equal(0, budget.Used);
        Assert.Equal(0, budget.LeftAtClose); // returned by the reads, not swept up when the scan closed
    }

    /// <summary>Hands out managed memory, counting the owners not yet disposed.</summary>
    private sealed class CountingAllocator : MemoryAllocator
    {
        private int _live;

        public int Live => Volatile.Read(ref _live);

        protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
        {
            bytesAllocated = length;
            Interlocked.Increment(ref _live);
            return new Owner(this, new byte[length]);
        }

        private sealed class Owner(CountingAllocator allocator, byte[] bytes) : IMemoryOwner<byte>
        {
            private int _disposed;

            public Memory<byte> Memory => bytes;

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                    Interlocked.Decrement(ref allocator._live);
            }
        }
    }

    /// <summary>Excluded positions, from a set.</summary>
    private sealed class Exclusions(IEnumerable<long> positions) : IExcludedRows
    {
        private readonly HashSet<long> _positions = [.. positions];

        public int Count => _positions.Count;

        public bool Contains(long position) => _positions.Contains(position);

        public bool ExcludesAll(long firstRow, long rowCount)
        {
            for (long p = firstRow; p < firstRow + rowCount; p++)
            {
                if (!_positions.Contains(p))
                    return false;
            }

            return true;
        }

        public void ClearExcluded(long firstRow, int rowCount, Span<ulong> selection)
        {
            for (int i = 0; i < rowCount; i++)
            {
                if (_positions.Contains(firstRow + i))
                    selection[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }
}
