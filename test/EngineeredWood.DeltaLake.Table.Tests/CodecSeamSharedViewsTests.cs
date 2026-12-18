// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1213: a host <see cref="IDataFileReader"/> that hands a row group's decode on as several views sharing its buffers
/// says so through <see cref="IDataFileViewReader"/>, and a scan's budget charges the decode once for its views, as it
/// does for the built-in reader's (#1210). A plain <see cref="IDataFileReader"/> returning the same views is charged
/// the decode once per view. A host that says batches share when they do not is still charged what each holds.
/// </summary>
[Collection(NativeMemoryCollection.Name)]
public class CodecSeamSharedViewsTests : IDisposable
{
    // Files of 3 row groups of 1,000 rows; the host decodes a row group whole and hands it on 100 rows at a time.
    private const int FileRows = 3_000;
    private const int RowGroupRows = 1_000;
    private const int ViewRows = 100;

    private readonly string _tempDir = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "ew-seam-views-" + Guid.NewGuid().ToString("N"))).FullName;

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, true); } catch { }
    }

    /// <summary>
    /// The decode is the memory the views hold. A consumer that stalls after its first batch leaves the file's unit
    /// to queue what its channel takes: views of the first decode. Charged once, they hold about the decode; charged
    /// per view, as a plain <see cref="IDataFileReader"/>'s are, they hold a decode for each view queued.
    /// </summary>
    [Theory]
    [InlineData("scan")]
    [InlineData("selected")]
    public async Task AHostsViewsOfOneDecode_AreChargedOnce_WhereAPlainReadersAreChargedEach(string path)
    {
        var fs = await CreateAsync(files: 1);
        var (_, decode) = await ReadAllAsync(fs, new PlainHost(fs), window: 1, path);

        long plain = await StalledUsedAsync(fs, new PlainHost(fs), path);
        var host = new ViewHost(fs);
        long views = await StalledUsedAsync(fs, host, path);

        Assert.True(host.ViewReads > 0, "The scan did not read through ReadBatchesAsync.");
        // Each view counts the decode's every buffer, so a plain reader's queued views are a decode each: measured 5.
        Assert.True(plain >= 4 * decode, $"A plain reader's views held {plain} bytes, under 4 decodes of {decode}.");
        // Charged once: the decode, and what the next view reserves.
        Assert.True(views <= 2 * decode, $"A view reader's views held {views} bytes, over 2 decodes of {decode}.");
    }

    /// <summary>
    /// A parallel read through a host's views returns the rows a serial one does, also where a deletion vector drops a
    /// decode's last view whole (the run must end there) or cuts a view into slices, holds a slow consumer's read to a
    /// decode per file under a budget that admits one unit only, and returns its budget in full.
    /// </summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public async Task AReadOfAHostsViews_ReadsAsASerialReadDoes_AndReturnsItsBudget(string c, string path)
    {
        var fs = await CreateAsync(files: 3);
        await using (var table = await DeltaTable.OpenAsync(fs, Options(new ViewHost(fs), window: 1)))
            await DeleteAsync(table, Deleted(c, files: 3));

        var (expected, largest) = await ReadAllAsync(fs, new PlainHost(fs), window: 1, path);

        var host = new ViewHost(fs);
        await using var parallel = await DeltaTable.OpenAsync(
            fs, Options(host, window: 4) with { MaxBufferedReadBytes = 1 });
        var rows = new List<string>();
        await foreach (var b in Read(parallel, path))
        {
            using (b)
                rows.AddRange(Render(b));
            await Task.Delay(1);
        }

        Assert.Equal(expected, rows);
        Assert.True(host.ViewReads > 0);
        var budget = parallel.LastScanBudget;
        Assert.NotNull(budget);
        // A seam's unit is a whole file, read with no footer to estimate its first decode by: only the front file reads
        // until a decode is measured, and the others reserve that (#1217; before, each reserved nothing and the three
        // decoded at once: 3 decodes). Were the views charged a decode each, or their shared reservations left
        // unsettled by a step that lost their flag, it would be several times that (measured: 15 decodes on the
        // selected path). At most what the budget admits and the front's forced decode (see
        // ASeamReadsFirstDecodes_AreHeldToItsBudget_AsTheBuiltInReadersAre).
        Assert.InRange(budget!.Peak, 1, 2 * largest);
        AssertReturned(parallel);
    }

    /// <summary>
    /// #1217: through the codec seam a file has no footer to size its first decode by. Its first reservation was
    /// nothing, which never waits, so under a budget that admits one unit every file of the window decoded at once
    /// (measured: 3 decodes for 3 files, against about 1.2 for the built-in reader). Now only the front file reads
    /// until a decode has been measured, and the others reserve that: the peak falls to the built-in reader's, for a
    /// plain <see cref="IDataFileReader"/> and an <see cref="IDataFileViewReader"/> alike. The peak depends on timing:
    /// a unit behind the front one may take the room the front's taken decode frees before the front, which is then
    /// forced in, asks for its next. So it is bounded by what the budget admits plus the front's forced decode, 2
    /// decodes; that only one file starts before a decode is measured does not depend on timing.
    /// </summary>
    [Theory]
    [InlineData("plain", "scan")]
    [InlineData("plain", "selected")]
    [InlineData("views", "scan")]
    [InlineData("views", "selected")]
    public async Task ASeamReadsFirstDecodes_AreHeldToItsBudget_AsTheBuiltInReadersAre(string reader, string path)
    {
        var fs = await CreateAsync(files: 3);
        var (expected, largest) = await ReadAllAsync(fs, new PlainHost(fs), window: 1, path);

        var (builtInRows, builtIn) = await TightPeakAsync(fs, host: null, path);
        var first = new FirstBatches();
        IDataFileReader host = reader == "plain" ? new PlainHost(fs, first: first) : new ViewHost(fs, first: first);
        var (rows, seam) = await TightPeakAsync(fs, host, path);

        Assert.Equal(expected, builtInRows);
        Assert.Equal(expected, rows);
        // Before #1217 every file started at once: 3.
        Assert.Equal(1, first.StartedBeforeOne);
        // Measured: the built-in reader 1.2-1.3 decodes, the seam 1.0 and at times 2.0 (before #1217: 2.0 for a
        // selected read, 3.0 for a scan, whichever the host).
        Assert.InRange(builtIn, 1, 2 * largest);
        Assert.InRange(seam, 1, 2 * largest);
    }

    /// <summary>
    /// Waiting for the first decode to be measured costs a scan that one decode, once: under a budget with room for
    /// every file, the files after the first still read at once, a decode reserved for each.
    /// </summary>
    [Theory]
    [InlineData("plain")]
    [InlineData("views")]
    public async Task UnderARoomyBudget_ASeamsFilesStillReadAtOnce(string reader)
    {
        var fs = await CreateAsync(files: 3);
        var host = new SlowHost(fs);
        await using var table = await DeltaTable.OpenAsync(
            fs, Options(reader == "views" ? host : new PlainOf(host), window: 4));
        long rows = 0;
        await foreach (var b in table.ReadAsync())
        {
            using (b)
                rows += b.Length;
        }

        Assert.Equal(3 * FileRows, rows);
        Assert.Equal(3, host.MostAtOnce);
        Assert.NotNull(table.LastScanBudget!.LargestDecode);
        AssertReturned(table);
    }

    /// <summary>
    /// #1217: compaction reads its source files through the seam as a scan does, so its first decodes are held to its
    /// budget too. Measured on the table's own <see cref="DeltaTableOptions.MemoryBudget"/>, which the compaction's read
    /// charges as it charges its own.
    /// </summary>
    [Theory]
    [InlineData("plain")]
    [InlineData("views")]
    public async Task ACompactionsFirstDecodesThroughTheSeam_AreHeldToItsBudget(string reader)
    {
        var fs = await CreateAsync(files: 3);
        var (expected, largest) = await ReadAllAsync(fs, new PlainHost(fs), window: 1, "scan");

        var first = new FirstBatches();
        IDataFileReader host = reader == "plain" ? new PlainHost(fs, first: first) : new ViewHost(fs, first: first);
        var memory = new EngineeredWood.Memory.MemoryBudget(long.MaxValue);
        await using (var compacting = await DeltaTable.OpenAsync(
                         fs, Options(host, window: 4) with { MaxBufferedReadBytes = 1, MemoryBudget = memory }))
        {
            var compacted = await compacting.CompactAsync(new CompactionOptions
            {
                MinFileSize = long.MaxValue,
                TargetFileSize = long.MaxValue,
            });
            Assert.NotNull(compacted);
            Assert.Equal(1, compacting.CurrentSnapshot.FileCount);
        }

        var (after, _) = await ReadAllAsync(fs, new PlainHost(fs), window: 1, "scan");
        Assert.Equal(expected.OrderBy(r => r, StringComparer.Ordinal), after.OrderBy(r => r, StringComparer.Ordinal));
        // Before #1217 every file started at once, and the peak was 3 decodes. Measured since: 1.0, at times 2.0 (see
        // above), where the built-in reader's compaction measures 1.4-1.6.
        Assert.Equal(1, first.StartedBeforeOne);
        Assert.InRange(memory.PeakBytes, 1, 2 * largest);
        Assert.Equal(0, memory.UsedBytes);
    }

    public static IEnumerable<object[]> Cases() =>
        from c in new[] { "none", "tail views", "middle view", "spread" }
        from path in new[] { "scan", "selected" }
        select new object[] { c, path };

    /// <summary>
    /// A host that says every batch shares with the next, its last included, though each is a copy of its own: each is
    /// still charged what it holds, compared by buffer, the read returns what a serial one does, and the run its last
    /// batch claimed to go on does not keep the budget past the read.
    /// </summary>
    [Fact]
    public async Task AHostThatSaysCopiesShare_IsChargedWhatEachHolds()
    {
        var fs = await CreateAsync(files: 1);
        var (expected, largest) = await ReadAllAsync(fs, new PlainHost(fs, copy: true), window: 1, "scan");

        var host = new ViewHost(fs, copy: true, claim: true);
        long stalled = await StalledUsedAsync(fs, host);
        // The queued copies, a view each: charged nothing of their own, they would hold about one.
        Assert.True(stalled >= 3 * largest, $"Copies said to share held {stalled} bytes, under 3 copies of {largest}.");

        await using var table = await DeltaTable.OpenAsync(fs, Options(new ViewHost(fs, copy: true, claim: true), window: 4));
        var rows = new List<string>();
        await foreach (var b in table.ReadAsync())
        {
            using (b)
                rows.AddRange(Render(b));
        }

        Assert.Equal(expected, rows);
        AssertReturned(table);
    }

    /// <summary>
    /// However a read through a host's views ends, it returns its budget and releases every buffer the host handed it:
    /// the batch it held back, and the one it had just taken from the host to learn that the held one's run goes on
    /// (#1218 review).
    /// </summary>
    [Theory]
    [InlineData("scan", "break")]
    [InlineData("scan", "cancel")]
    [InlineData("scan", "limit")]
    [InlineData("selected", "break")]
    [InlineData("selected", "limit")]
    public async Task HoweverAReadOfAHostsViewsEnds_ItReleasesEveryView(string path, string ending)
    {
        var fs = await CreateAsync(files: 3);
        await using var table = await DeltaTable.OpenAsync(fs, Options(new ViewHost(fs), window: 4));
        long live = SettledLiveBytes();
        long allocated = NativeMemoryTracker.TotalAllocated;
        using var cts = new CancellationTokenSource();
        var read = path == "scan"
            ? table.ReadAsync(new DeltaReadOptions { Limit = ending == "limit" ? 250 : null }, cts.Token)
            : table.ReadAsync(new DeltaReadOptions
            {
                Filter = X.GreaterThanOrEqual("id", Expressions.LiteralValue.Of(0L)),
                FilterRows = true,
                Limit = ending == "limit" ? 250 : null,
            }, cts.Token);
        int rows = 0;
        bool cancelled = false;
        try
        {
            await foreach (var b in read)
            {
                rows += b.Length;
                b.Dispose();
                if (ending == "break")
                    break;
                if (ending == "cancel")
                    cts.Cancel();
            }
        }
        catch (OperationCanceledException) when (ending == "cancel")
        {
            cancelled = true;
        }

        Assert.Equal(ending == "cancel", cancelled);
        if (ending == "limit")
            Assert.Equal(250, rows);
        AssertReturned(table);
        Assert.True(NativeMemoryTracker.TotalAllocated > allocated, "The read decoded nothing natively.");
        // Not collected first: a native buffer nothing disposed is freed by its finalizer, which would hide it.
        Assert.Equal(0, NativeMemoryTracker.LiveBytes - live);
    }

    /// <summary>A compaction reads its source files through the host's views, in parallel, and keeps every row.</summary>
    [Fact]
    public async Task ACompaction_ReadsAHostsViews()
    {
        var fs = await CreateAsync(files: 3);
        await using (var table = await DeltaTable.OpenAsync(fs, Options(new ViewHost(fs), window: 1)))
            await DeleteAsync(table, Deleted("tail views", files: 3));
        var (expected, _) = await ReadAllAsync(fs, new PlainHost(fs), window: 1, "scan");

        var host = new ViewHost(fs);
        await using var compacting = await DeltaTable.OpenAsync(fs, Options(host, window: 4));
        var compacted = await compacting.CompactAsync(new CompactionOptions
        {
            MinFileSize = long.MaxValue,
            TargetFileSize = long.MaxValue,
        });
        Assert.NotNull(compacted);
        Assert.True(host.ViewReads >= 3);
        Assert.Equal(1, compacting.CurrentSnapshot.FileCount);

        // The compacted file holds the rows in its own order.
        var (after, _) = await ReadAllAsync(fs, new PlainHost(fs), window: 1, "scan");
        Assert.Equal(expected.OrderBy(r => r, StringComparer.Ordinal), after.OrderBy(r => r, StringComparer.Ordinal));
    }

    /// <summary>
    /// Each batch is reserved before it is asked of the host (#1218 review): a step that holds a batch back until the
    /// next comes, to learn whether its run goes on, asks for the next through the reservation, so a later view's own
    /// buffers, or a whole decode a wrong flag joins to the run, are never live unreserved. The probe host records the
    /// budget as it makes each batch: a reservation came between each two. Through compaction's chain, whose hold-back
    /// (<c>EndingRuns</c>) sits above the reservation; a scan's (<c>ProcessFileBatchesAsync</c>) sits there too.
    /// </summary>
    [Fact]
    public async Task EachBatchOfAHostsViews_IsReservedBeforeTheHostMakesIt()
    {
        var budget = new EngineeredWood.Scans.ScanMemoryBudget(1 << 30);
        var reservation = new EngineeredWood.Scans.ScanReservation(budget, 0)
        {
            ChargesSharedRunsOnce = true,
            AddedBytesPerRow = 1,
        };
        reservation.SetInitialEstimate(1_000);
        var host = new ProbeHost(budget, views: 4, rows: 100);

        int count = 0;
        await foreach (var positioned in DeltaTable.EndingRuns(
                           DeltaTable.ReservedSeamBatches(host, "probe", null, reservation, default), default))
        {
            positioned.Batch.Dispose();
            count++;
        }

        Assert.Equal(4, count);
        for (int k = 1; k < host.UsedWhenMade.Count; k++)
            Assert.True(host.UsedWhenMade[k] > host.UsedWhenMade[k - 1],
                $"View {k} was made with {host.UsedWhenMade[k]} bytes reserved, as view {k - 1} was: not reserved first.");
    }

    // ───── Hosts ─────

    /// <summary>One decode of <paramref name="rows"/>-row views, recording the budget's use as it makes each.</summary>
    private sealed class ProbeHost(EngineeredWood.Scans.ScanMemoryBudget budget, int views, int rows) : IDataFileViewReader
    {
        public List<long> UsedWhenMade { get; } = [];

        public async IAsyncEnumerable<DataFileBatch> ReadBatchesAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await Task.Yield();
            using var decoded = SparseDeleteSliceTests.Data(0, views * rows);
            for (int v = 0; v < views; v++)
            {
                UsedWhenMade.Add(budget.Used);
                yield return new DataFileBatch(RowRuns.Slice(decoded, v * rows, rows), v < views - 1);
            }
        }

        public IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }

    /// <summary>
    /// Decodes each row group whole with the built-in reader and hands it on as views of <see cref="ViewRows"/> rows
    /// (<see cref="RowRuns.Slice(RecordBatch, int, int)"/>, each holding its own reference to the decode's buffers), or
    /// with <paramref name="copy"/> as copies of those rows.
    /// </summary>
    private static async IAsyncEnumerable<DataFileBatch> ViewsAsync(
        ITableFileSystem fs, string relativePath, IReadOnlyList<string>? physicalColumns, bool copy, bool claim,
        [EnumeratorCancellation] CancellationToken cancellationToken, FirstBatches? first = null)
    {
        first?.Started();
        bool yielded = false;
        await using var file = await fs.OpenReadAsync(relativePath, cancellationToken);
        using var reader = new ParquetFileReader(
            file, ownsFile: false, ParquetReadOptions.Default with { BatchSize = RowGroupRows });
        await foreach (var decoded in reader.ReadAllAsync(columnNames: physicalColumns, cancellationToken: cancellationToken))
        {
            using (decoded)
            {
                for (int start = 0; start < decoded.Length; start += ViewRows)
                {
                    int rows = Math.Min(ViewRows, decoded.Length - start);
                    bool last = start + rows == decoded.Length;
                    var batch = copy
                        ? RowRuns.Gather(decoded, Enumerable.Range(start, rows).ToArray())
                        : RowRuns.Slice(decoded, start, rows);
                    if (!yielded)
                    {
                        yielded = true;
                        first?.Yielding();
                    }
                    yield return new DataFileBatch(batch, claim || (!copy && !last));
                }
            }
        }
    }

    /// <summary>A host that says which of its views share their decode.</summary>
    private sealed class ViewHost(ITableFileSystem fs, bool copy = false, bool claim = false, FirstBatches? first = null)
        : IDataFileViewReader
    {
        private int _viewReads;

        public int ViewReads => Volatile.Read(ref _viewReads);

        public async IAsyncEnumerable<DataFileBatch> ReadBatchesAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _viewReads);
            await foreach (var b in ViewsAsync(fs, relativePath, physicalColumns, copy, claim, cancellationToken, first))
                yield return b;
        }

        public async IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var b in ViewsAsync(fs, relativePath, physicalColumns, copy, claim, cancellationToken, first))
                yield return b.Batch;
        }
    }

    /// <summary>
    /// <see cref="ViewHost"/>'s batches, a pause before each decode so that the files' reads overlap, counting the most
    /// files read at once.
    /// </summary>
    private sealed class SlowHost(ITableFileSystem fs) : IDataFileViewReader
    {
        private int _now;
        private int _most;

        public int MostAtOnce => Volatile.Read(ref _most);

        public async IAsyncEnumerable<DataFileBatch> ReadBatchesAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            int now = Interlocked.Increment(ref _now);
            try
            {
                int most;
                while (now > (most = Volatile.Read(ref _most)) && Interlocked.CompareExchange(ref _most, now, most) != most)
                {
                }

                bool firstView = true;
                await foreach (var b in ViewsAsync(fs, relativePath, physicalColumns, copy: false, claim: false,
                                   cancellationToken))
                {
                    // A decode's first view is where the host decodes.
                    if (firstView)
                        await Task.Delay(100, cancellationToken);
                    firstView = !b.SharesBuffersWithNext;
                    yield return b;
                }
            }
            finally
            {
                Interlocked.Decrement(ref _now);
            }
        }

        public async IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var b in ReadBatchesAsync(relativePath, physicalColumns, cancellationToken))
                yield return b.Batch;
        }
    }

    /// <summary>A host's batches through the plain contract only.</summary>
    private sealed class PlainOf(IDataFileReader inner) : IDataFileReader
    {
        public IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns, CancellationToken cancellationToken) =>
            inner.ReadAsync(relativePath, physicalColumns, cancellationToken);
    }

    /// <summary>The same batches through the plain contract, which cannot say that they share: before #1213.</summary>
    private sealed class PlainHost(ITableFileSystem fs, bool copy = false, FirstBatches? first = null) : IDataFileReader
    {
        public async IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var b in ViewsAsync(
                               fs, relativePath, physicalColumns, copy, claim: false, cancellationToken, first))
                yield return b.Batch;
        }
    }

    /// <summary>
    /// How many files a host was asked to read before it handed on any file's first batch: the files whose first decode
    /// was reserved before the scan had measured one (#1217).
    /// </summary>
    private sealed class FirstBatches
    {
        private readonly object _gate = new();
        private bool _any;

        public int StartedBeforeOne { get; private set; }

        public void Started()
        {
            lock (_gate)
            {
                if (!_any)
                    StartedBeforeOne++;
            }
        }

        public void Yielding()
        {
            lock (_gate)
                _any = true;
        }
    }

    // ───── Helpers ─────

    /// <summary>The rows of each file a case deletes, by position in the file.</summary>
    private static IEnumerable<int> DeletedInFile(string c) => c switch
    {
        "none" => [],
        // Each decode's last view, every row of it: the view that would end its decode's run is dropped.
        "tail views" => Enumerable.Range(0, FileRows).Where(r => r % RowGroupRows >= RowGroupRows - ViewRows),
        // A view in the middle of the first decode: the run goes on past it.
        "middle view" => Enumerable.Range(ViewRows, ViewRows),
        // A few rows: those views are cut into slices.
        "spread" => [37, 400, 1_234, 2_999],
        _ => throw new ArgumentOutOfRangeException(nameof(c)),
    };

    private static HashSet<long> Deleted(string c, int files) =>
        [.. Enumerable.Range(0, files).SelectMany(f => DeletedInFile(c).Select(r => (long)f * FileRows + r))];

    /// <summary>A slow consumer's read with 4 files at once under a budget that admits one unit: its rows, and the most
    /// its budget held.</summary>
    private static async Task<(List<string> Rows, long Peak)> TightPeakAsync(
        LocalTableFileSystem fs, IDataFileReader? host, string path)
    {
        await using var table = await DeltaTable.OpenAsync(fs, Options(host, window: 4) with { MaxBufferedReadBytes = 1 });
        var rows = new List<string>();
        await foreach (var b in Read(table, path))
        {
            using (b)
                rows.AddRange(Render(b));
            await Task.Delay(1);
        }

        AssertReturned(table);
        return (rows, table.LastScanBudget!.Peak);
    }

    /// <summary>What the budget holds once a read whose consumer took one batch has queued all it can.</summary>
    private static async Task<long> StalledUsedAsync(LocalTableFileSystem fs, IDataFileReader host, string path = "scan")
    {
        await using var table = await DeltaTable.OpenAsync(fs, Options(host, window: 4));
        long stalled = -1;
        await foreach (var b in Read(table, path))
        {
            if (stalled < 0)
                stalled = await SettledUsedAsync(table.LastScanBudget!);
            b.Dispose();
        }

        AssertReturned(table);
        return stalled;
    }

    private static async Task<(List<string> Rows, long Largest)> ReadAllAsync(
        LocalTableFileSystem fs, IDataFileReader host, int window, string path)
    {
        await using var table = await DeltaTable.OpenAsync(fs, Options(host, window));
        var rows = new List<string>();
        long largest = 0;
        await foreach (var b in Read(table, path))
        {
            using (b)
            {
                largest = Math.Max(largest, ArrowSizes.EstimatedBytes(b));
                rows.AddRange(Render(b));
            }
        }

        return (rows, largest);
    }

    private static IAsyncEnumerable<RecordBatch> Read(DeltaTable table, string path) => path switch
    {
        "scan" => table.ReadAsync(),
        "selected" => table.ReadAsync(new DeltaReadOptions
        {
            Filter = X.GreaterThanOrEqual("id", Expressions.LiteralValue.Of(0L)),
            FilterRows = true,
        }),
        _ => throw new ArgumentOutOfRangeException(nameof(path)),
    };

    private static IEnumerable<string> Render(RecordBatch b)
    {
        for (int r = 0; r < b.Length; r++)
        {
            yield return string.Join("|", Enumerable.Range(0, b.ColumnCount)
                .Select(i => SparseDeleteSliceTests.Render(b.Column(i), r)));
        }
    }

    private static DeltaTableOptions Options(IDataFileReader? host, int window) => new()
    {
        MaxConcurrentReads = window,
        CheckpointInterval = 0,
        DataFileReader = host,
        ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = RowGroupRows },
    };

    private async Task<LocalTableFileSystem> CreateAsync(int files)
    {
        var fs = new LocalTableFileSystem(Path.Combine(_tempDir, Guid.NewGuid().ToString("N")));
        await using var table = await DeltaTable.CreateAsync(
            fs, SparseDeleteSliceTests.Schema, Options(new PlainHost(fs), window: 1), enableDeletionVectors: true);
        for (int f = 0; f < files; f++)
            await table.WriteAsync([SparseDeleteSliceTests.Data(f * FileRows, FileRows)]);
        return fs;
    }

    private static async Task DeleteAsync(DeltaTable table, HashSet<long> deleted)
    {
        if (deleted.Count == 0)
            return;
        var (gone, _) = await table.DeleteAsync(batch =>
        {
            var id = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
            var answer = new BooleanArray.Builder().Reserve(batch.Length);
            for (int i = 0; i < batch.Length; i++)
                answer.Append(deleted.Contains(id.GetValue(i)!.Value));
            return answer.Build();
        }, RowDeleteMode.DeletionVector);
        Assert.Equal(deleted.Count, gone);
    }

    /// <summary>The native bytes live once what was released has been finalized.</summary>
    private static long SettledLiveBytes()
    {
        for (int i = 0; i < 3; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        return NativeMemoryTracker.LiveBytes;
    }

    private static async Task<long> SettledUsedAsync(EngineeredWood.Scans.ScanMemoryBudget budget)
    {
        long last = budget.Used;
        int still = 0;
        for (int i = 0; i < 300 && still < 10; i++)
        {
            await Task.Delay(30);
            long now = budget.Used;
            still = now == last ? still + 1 : 0;
            last = now;
        }

        return last;
    }

    private static void AssertReturned(DeltaTable table)
    {
        var budget = table.LastScanBudget;
        Assert.NotNull(budget);
        Assert.Equal(0, budget!.Used);
        Assert.Equal(0, budget.LeftAtClose);
    }
}
