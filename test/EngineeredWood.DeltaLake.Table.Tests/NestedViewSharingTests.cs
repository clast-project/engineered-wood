// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1210: a nested row group's decode is returned as views (<see cref="BatchRows"/> rows each), which share its buffers.
/// A Delta scan, a selected scan and a change feed charge the decode once for its views and whatever a deletion vector
/// makes of them, release the charge with the last of them, also when the vector deletes a decode's last view whole,
/// and return the budget in full however they end.
/// </summary>
[Collection(NativeMemoryCollection.Name)]
public class NestedViewSharingTests : IDisposable
{
    // Files of 3 row groups of 1,000 rows, read 250 rows at a time: each decode is 4 views.
    private const int FileRows = 3_000;
    private const int RowGroupRows = 1_000;
    private const int BatchRows = 250;
    private const int Files = 3;

    private readonly string _tempDir = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "ew-nested-views-" + Guid.NewGuid().ToString("N"))).FullName;

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, true); } catch { }
    }

    /// <summary>The rows of each file a case deletes, by position in the file.</summary>
    private static IEnumerable<int> DeletedInFile(string c) => c switch
    {
        "none" => [],
        // Each row group's last view, every row of it: the view that would end its decode's run is dropped.
        "tail views" => Enumerable.Range(0, FileRows).Where(r => r % RowGroupRows >= RowGroupRows - BatchRows),
        // A view in the middle of the first decode: the run goes on past it.
        "middle view" => Enumerable.Range(BatchRows, BatchRows),
        // A few rows: those views are cut into slices.
        "spread" => [37, 400, 1_234, 2_999],
        // A third of one view's rows: that view is gathered.
        "gathered view" => Enumerable.Range(BatchRows, BatchRows).Where(r => r % 3 == 0),
        // Every third row: every view is gathered, so no item holds the decode its later views read (#1211 review).
        "every view gathered" => Enumerable.Range(0, FileRows).Where(r => r % 3 == 0),
        // The first view of every decode: the first item of each run is the second view.
        "head views" => Enumerable.Range(0, FileRows).Where(r => r % RowGroupRows < BatchRows),
        _ => throw new ArgumentOutOfRangeException(nameof(c)),
    };

    private static HashSet<long> Deleted(string c) =>
        [.. Enumerable.Range(0, Files).SelectMany(f => DeletedInFile(c).Select(r => (long)f * FileRows + r))];

    public static IEnumerable<object[]> Cases() =>
        from c in new[] { "none", "tail views", "middle view", "spread", "gathered view", "head views" }
        from path in new[] { "scan", "selected", "change feed" }
        select new object[] { c, path };

    /// <summary>
    /// A parallel read returns the rows a serial one does, holds a slow consumer's read to about a decode at a time
    /// under a budget that admits one unit only, and returns its budget in full.
    /// </summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public async Task AReadOfNestedViews_ChargesEachDecodeOnce(string c, string path)
    {
        var deleted = Deleted(c);
        var (fs, _) = await CreateAsync(changeDataFeed: path == "change feed");
        long version;
        await using (var table = await DeltaTable.OpenAsync(fs, Options(1)))
        {
            await DeleteAsync(table, deleted);
            version = table.CurrentSnapshot.Version;
            if (path == "change feed")
            {
                // The overwrite removes every file: the feed reads each one's live rows as its deletes.
                await table.WriteAsync([SparseDeleteSliceTests.Data(0, 1)], DeltaWriteMode.Overwrite);
                version = table.CurrentSnapshot.Version;
            }
        }

        List<string> expected;
        long largest = 0;
        await using (var serial = await DeltaTable.OpenAsync(fs, Options(1)))
        {
            expected = [];
            await foreach (var b in Read(serial, path, version))
            {
                using (b)
                {
                    largest = Math.Max(largest, ArrowSizes.EstimatedBytes(b));
                    expected.AddRange(Render(b));
                }
            }
        }

        Assert.Equal(Files * FileRows - deleted.Count + (path == "change feed" ? 1 : 0), expected.Count);

        await using var parallel = await DeltaTable.OpenAsync(fs, Options(4) with { MaxBufferedReadBytes = 1 });
        var rows = new List<string>();
        await foreach (var b in Read(parallel, path, version))
        {
            using (b)
                rows.AddRange(Render(b));
            await Task.Delay(1);
        }

        Assert.Equal(expected, rows);
        var budget = parallel.LastScanBudget;
        Assert.NotNull(budget);
        // One unit at a time: the decode its views share, what the next decode reserves before the consumer has taken
        // the last view, and what each view adds. Were each view charged the decode, or a run of views left open past a
        // dropped last view into the next decode, it would be several decodes.
        Assert.InRange(budget!.Peak, 1, 5 * largest / 2);
        AssertReturned(parallel);
    }

    /// <summary>
    /// A parallel read whose consumer waits after its first batch, under the default budget: every unit reads as far
    /// as its queue lets it, and the budget holds each decode once, not once per view queued.
    /// </summary>
    [Theory]
    [InlineData("scan", "none")]
    [InlineData("scan", "spread")]
    [InlineData("selected", "none")]
    [InlineData("selected", "gathered view")]
    [InlineData("change feed", "none")]
    [InlineData("change feed", "tail views")]
    public async Task AStalledReadOfNestedViews_HoldsADecodePerUnit(string path, string c)
    {
        var deleted = Deleted(c);
        var (fs, _) = await CreateAsync(changeDataFeed: path == "change feed");
        await using var table = await DeltaTable.OpenAsync(fs, Options(4));
        await DeleteAsync(table, deleted);
        long version = table.CurrentSnapshot.Version;
        if (path == "change feed")
        {
            await table.WriteAsync([SparseDeleteSliceTests.Data(0, 1)], DeltaWriteMode.Overwrite);
            version = table.CurrentSnapshot.Version;
        }

        long largest = 0;
        await foreach (var b in Read(table, path, version))
        {
            largest = Math.Max(largest, ArrowSizes.EstimatedBytes(b));
            b.Dispose();
        }

        bool first = true;
        long stalled = 0;
        await foreach (var b in Read(table, path, version))
        {
            if (first)
                stalled = await SettledUsedAsync(table.LastScanBudget!);
            first = false;
            b.Dispose();
        }

        // Measured: 8 to 9 times the largest batch (a view, which counts its decode's every buffer), for 4 row-group units
        // or 3 file units with their reservations and compressed chunks; charged per view, 17 to 31 times.
        Assert.InRange(stalled, largest, 12 * largest);
        AssertReturned(table);
    }

    /// <summary>
    /// A view a deletion vector deletes whole was reserved by the read, and nothing settles it (#1211 review): the view
    /// after it in its decode says so, and the scan releases its reservation before settling that one. A decode's first
    /// view dropped counts the next view's own reservation too, as that one settles the decode's instead. A decode's
    /// last view dropped has none after it: the read releases what is left when it starts the next decode.
    /// </summary>
    [Theory]
    [MemberData(nameof(DroppedCases))]
    public async Task ADroppedViewsReservation_IsReleased_BeforeTheNextView(string path, string c, int perFile)
    {
        var (fs, _) = await CreateAsync(changeDataFeed: path == "change feed");
        await using var table = await DeltaTable.OpenAsync(fs, Options(2));
        await DeleteAsync(table, Deleted(c));
        long version = table.CurrentSnapshot.Version;
        if (path == "change feed")
        {
            await table.WriteAsync([SparseDeleteSliceTests.Data(0, 1)], DeltaWriteMode.Overwrite);
            version = table.CurrentSnapshot.Version;
        }

        await foreach (var b in Read(table, path, version))
            b.Dispose();

        Assert.Equal(Files * perFile, table.LastScanBudget!.DroppedViewsReleased);
        AssertReturned(table);
    }

    public static IEnumerable<object[]> DroppedCases() =>
        from path in new[] { "scan", "selected", "change feed" }
        from c in new (string Case, int PerFile)[] { ("middle view", 1), ("head views", 3), ("tail views", 0), ("none", 0) }
        select new object[] { path, c.Case, c.PerFile };

    /// <summary>
    /// Every view of every decode gathered (#1211 review): each copy is charged, and so is the decode the later views of
    /// it read, which the gathers let go of but which stays allocated until its last view. A stalled read holds at
    /// least what it holds of the same table read whole, where every item is a view of its decode.
    /// </summary>
    [Theory]
    [InlineData("scan")]
    [InlineData("selected")]
    [InlineData("change feed")]
    public async Task AStalledReadOfGatheredViews_HoldsTheirDecodes(string path)
    {
        long whole = await StalledAsync("none");
        long gathered = await StalledAsync("every view gathered");
        Assert.True(gathered >= whole, $"gathered views hold {gathered}, the whole views {whole}");

        async Task<long> StalledAsync(string c)
        {
            var (fs, _) = await CreateAsync(changeDataFeed: path == "change feed");
            await using var table = await DeltaTable.OpenAsync(fs, Options(2));
            await DeleteAsync(table, Deleted(c));
            long version = table.CurrentSnapshot.Version;
            if (path == "change feed")
            {
                await table.WriteAsync([SparseDeleteSliceTests.Data(0, 1)], DeltaWriteMode.Overwrite);
                version = table.CurrentSnapshot.Version;
            }

            bool first = true;
            long stalled = 0;
            await foreach (var b in Read(table, path, version))
            {
                if (first)
                    stalled = await SettledUsedAsync(table.LastScanBudget!);
                first = false;
                b.Dispose();
            }

            AssertReturned(table);
            return stalled;
        }
    }

    /// <summary>
    /// What a view holds of its own is built once and cut with the view: a scan's locator positions, or a change feed's
    /// change columns. Once the reads have queued all they can, taking the first slice of a view cut into two releases
    /// nothing of the view's own; taking its last slice does (#1211 review).
    /// </summary>
    [Theory]
    [InlineData("scan")]
    [InlineData("selected")]
    [InlineData("change feed")]
    public async Task AViewCutIntoSlices_StaysChargedUntilItsLastSliceIsTaken(string path)
    {
        // Files of one row group, so that a change feed's unit (a file) is one decode. In each: one row of view 2,
        // cutting it into two slices, and view 3 whole, so the read of the decode is four items (view 1, view 2's two
        // slices, view 4), all queued at once.
        string dir = Path.Combine(_tempDir, Guid.NewGuid().ToString("N"));
        var fs = new LocalTableFileSystem(dir);
        var configuration = new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" };
        await using var table = await DeltaTable.CreateAsync(
            fs, SparseDeleteSliceTests.Schema, Options(2), enableDeletionVectors: true, configuration: configuration);
        for (int f = 0; f < Files; f++)
            await table.WriteAsync([SparseDeleteSliceTests.Data(f * RowGroupRows, RowGroupRows)]);
        var deleted = new HashSet<long>(Enumerable.Range(0, Files).SelectMany(f =>
            Enumerable.Range(2 * BatchRows, BatchRows).Append(BatchRows + 50).Select(r => (long)f * RowGroupRows + r)));
        await DeleteAsync(table, deleted);
        if (path == "change feed")
            await table.WriteAsync([SparseDeleteSliceTests.Data(0, 1)], DeltaWriteMode.Overwrite); // the files' rows removed
        long version = table.CurrentSnapshot.Version;

        var used = new List<long>();
        int rows = 0;
        var read = path switch
        {
            "scan" => table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.Locator }),
            "selected" => table.ReadAsync(new DeltaReadOptions
            {
                Metadata = DeltaRowMetadata.Locator,
                Filter = X.GreaterThanOrEqual("id", Expressions.LiteralValue.Of(0L)),
                FilterRows = true,
            }),
            _ => table.ReadChangesAsync(new DeltaChangeReadOptions { StartVersion = version, EndVersion = version }),
        };
        await foreach (var b in read)
        {
            if (used.Count < 3)
                used.Add(await SettledUsedAsync(table.LastScanBudget!));
            rows += b.Length;
            b.Dispose();
        }

        Assert.Equal(Files * RowGroupRows - deleted.Count + (path == "change feed" ? 1 : 0), rows);
        Assert.Equal(used[0], used[1]); // view 2's first slice taken: its slice after it holds the view's own
        Assert.True(used[2] < used[1], $"taking view 2's last slice released nothing: {used[1]} then {used[2]}");
        AssertReturned(table);
    }

    /// <summary>
    /// A read that ends part-way through a decode's views (a consumer that stops, a cancellation, a limit) or fails
    /// after views were queued (a later file missing) still returns its budget in full, by the read rather than swept
    /// up at its close, and releases every buffer it decoded: views it held back or never handed on included.
    /// </summary>
    [Theory]
    [InlineData("scan", "break")]
    [InlineData("scan", "cancel")]
    [InlineData("scan", "limit")]
    [InlineData("scan", "fail")]
    [InlineData("selected", "break")]
    [InlineData("selected", "limit")]
    [InlineData("change feed", "break")]
    [InlineData("change feed", "cancel")]
    public async Task HoweverAReadOfNestedViewsEnds_ItsBudgetIsReturned(string path, string ending)
    {
        var deleted = Deleted("tail views");
        var (fs, dir) = await CreateAsync(changeDataFeed: path == "change feed");
        await using var table = await DeltaTable.OpenAsync(fs, Options(4));
        await DeleteAsync(table, deleted);
        long version = table.CurrentSnapshot.Version;
        if (path == "change feed")
        {
            await table.WriteAsync([SparseDeleteSliceTests.Data(0, 1)], DeltaWriteMode.Overwrite);
            version = table.CurrentSnapshot.Version;
        }

        if (ending == "fail")
        {
            // A change feed takes a missing file for a vacuumed one, so only a scan fails on it.
            var last = table.CurrentSnapshot.ActiveFiles.Values.OrderBy(f => f.Path, StringComparer.Ordinal).Last();
            File.Delete(Path.Combine(dir, last.Path));
        }

        long live = SettledLiveBytes();
        long allocated = NativeMemoryTracker.TotalAllocated;
        using var cts = new CancellationTokenSource();
        int rows = 0;
        bool ended = false;
        try
        {
            await foreach (var b in Read(table, path, version, limit: ending == "limit" ? 600 : null, cts.Token))
            {
                rows += b.Length;
                b.Dispose();
                if (ending == "break" && rows > 0)
                    break;
                if (ending == "cancel")
                    cts.Cancel();
            }
        }
        catch (OperationCanceledException) when (ending == "cancel")
        {
            ended = true;
        }
        catch (Exception) when (ending == "fail")
        {
            ended = true;
        }

        Assert.Equal(ending is "cancel" or "fail", ended);
        if (ending == "limit")
            Assert.Equal(600, rows);
        AssertReturned(table);
        Assert.True(NativeMemoryTracker.TotalAllocated > allocated, "The read decoded nothing natively.");
        Assert.Equal(0, NativeMemoryTracker.LiveBytes - live);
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

    // ───── Helpers ─────

    private static IAsyncEnumerable<RecordBatch> Read(
        DeltaTable table, string path, long version, long? limit = null, CancellationToken ct = default) => path switch
    {
        "scan" => table.ReadAsync(new DeltaReadOptions { Limit = limit }, ct),
        "selected" => table.ReadAsync(new DeltaReadOptions
        {
            Filter = X.GreaterThanOrEqual("id", Expressions.LiteralValue.Of(0L)),
            FilterRows = true,
            Limit = limit,
        }, ct),
        "change feed" => table.ReadChangesAsync(
            new DeltaChangeReadOptions { StartVersion = version, EndVersion = version }, ct),
        _ => throw new ArgumentOutOfRangeException(nameof(path)),
    };

    private static IEnumerable<string> Render(RecordBatch b)
    {
        for (int r = 0; r < b.Length; r++)
        {
            yield return string.Join("|", Enumerable.Range(0, b.ColumnCount)
                .Where(i => b.Schema.GetFieldByIndex(i).Name != "_commit_timestamp")
                .Select(i => SparseDeleteSliceTests.Render(b.Column(i), r)));
        }
    }

    private static DeltaTableOptions Options(int window) => new()
    {
        MaxConcurrentReads = window,
        CheckpointInterval = 0,
        ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = RowGroupRows },
        ParquetReadOptions = ParquetReadOptions.Default with { BatchSize = BatchRows },
    };

    private async Task<(LocalTableFileSystem Fs, string Dir)> CreateAsync(bool changeDataFeed)
    {
        string dir = Path.Combine(_tempDir, Guid.NewGuid().ToString("N"));
        var fs = new LocalTableFileSystem(dir);
        var configuration = changeDataFeed
            ? new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" }
            : null;
        await using var table = await DeltaTable.CreateAsync(
            fs, SparseDeleteSliceTests.Schema, Options(1), enableDeletionVectors: true, configuration: configuration);
        for (int f = 0; f < Files; f++)
            await table.WriteAsync([SparseDeleteSliceTests.Data(f * FileRows, FileRows)]);
        return (fs, dir);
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

    /// <summary>What the budget holds once it stops changing: the reads have queued all they can.</summary>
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
        Assert.Equal(0, budget.LeftAtClose); // returned by the reads, not swept up when the scan closed
    }
}
