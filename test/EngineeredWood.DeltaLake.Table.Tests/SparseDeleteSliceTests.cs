// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#pragma warning disable EWDELTA0001 // the codec seam is experimental

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1208: a batch a deletion vector leaves a few runs of most of the rows of is returned as slices of it, one per run,
/// sharing its buffers (<see cref="RowRuns.Slices"/>); one whose runs are long enough is copied a run at a time; else it
/// is gathered row by row. Whichever way, a scan returns the rows a read of the table before the delete returns, less
/// the deleted ones, with their metadata columns row-aligned, and a parallel scan's budget is returned in full however
/// the scan ends.
/// </summary>
public class SparseDeleteSliceTests : IDisposable
{
    private const int Rows = 2000;
    private const int RowGroupRows = 1000;
    private const int BatchRows = 500;

    private readonly string _tempDir;

    public SparseDeleteSliceTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-sparse-delete-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, true); } catch { }
    }

    private static readonly StructType StructOf = new(
    [
        new Field("x", Int64Type.Default, true),
        new Field("y", StringType.Default, true),
    ]);

    private static readonly MapType MapOf = new(
        new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true));

    internal static readonly Apache.Arrow.Schema Schema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("v", DoubleType.Default, true))
        .Field(new Field("s", StringType.Default, true))
        .Field(new Field("st", StructOf, true))
        .Field(new Field("l", new ListType(new Field("element", Int64Type.Default, true)), true))
        .Field(new Field("m", MapOf, true))
        .Build();

    internal static RecordBatch Data(int first, int rows)
    {
        var ids = new Int64Array.Builder();
        var v = new DoubleArray.Builder();
        var s = new StringArray.Builder();
        var x = new Int64Array.Builder();
        var y = new StringArray.Builder();
        var structNulls = new ArrowBuffer.BitmapBuilder(rows);
        int structNullCount = 0;
        var list = new ListArray.Builder(Int64Type.Default);
        var values = (Int64Array.Builder)list.ValueBuilder;
        var map = new MapArray.Builder(MapOf);
        var keys = (StringArray.Builder)map.KeyBuilder;
        var mapValues = (Int64Array.Builder)map.ValueBuilder;
        for (int r = 0; r < rows; r++)
        {
            int i = first + r;
            ids.Append(i);
            if (i % 7 == 3) v.AppendNull(); else v.Append(i * 0.5);
            if (i % 5 == 2) s.AppendNull(); else s.Append(new string((char)('a' + i % 26), i % 13));
            bool structNull = i % 11 == 5;
            structNulls.Append(!structNull);
            if (structNull) structNullCount++;
            if (i % 3 == 1) x.AppendNull(); else x.Append(i * 10L);
            y.Append("y" + i);
            if (i % 9 == 4)
            {
                list.AppendNull();
            }
            else
            {
                list.Append();
                for (int k = 0; k < i % 4; k++)
                    values.Append(i * 100L + k);
            }

            if (i % 17 == 8)
            {
                map.AppendNull();
            }
            else
            {
                map.Append();
                for (int k = 0; k < i % 3; k++)
                {
                    keys.Append("k" + k);
                    mapValues.Append(i + k);
                }
            }
        }

        var st = new StructArray(StructOf, rows, [x.Build(), y.Build()], structNulls.Build(), structNullCount);
        return new RecordBatch(Schema, [ids.Build(), v.Build(), s.Build(), st, list.Build(), map.Build()], rows);
    }

    /// <summary>The rows each case deletes, by id (which is the row's position in the one file).</summary>
    public static IEnumerable<object[]> Cases() =>
        new[]
        {
            "none", "one", "first", "last", "batch edges", "ten spread", "cluster at end", "32 runs", "33 runs",
            "half kept", "under half kept", "every other", "whole batch",
        }.Select(c => new object[] { c });

    private static HashSet<long> Deleted(string c) => c switch
    {
        "none" => [],
        "one" => [750],
        "first" => [0],
        "last" => [Rows - 1],
        "batch edges" => [BatchRows - 1, BatchRows, 2 * BatchRows - 1],
        "ten spread" => [.. Enumerable.Range(0, 10).Select(k => (long)(k * Rows / 10 + 37))],
        "cluster at end" => [.. Enumerable.Range(Rows - 10, 10).Select(i => (long)i)],
        // 31 holes inside the first batch: 32 runs, the most that are sliced; one more is 33, copied by runs.
        "32 runs" => [.. Enumerable.Range(0, 31).Select(k => (long)(8 + 16 * k))],
        "33 runs" => [.. Enumerable.Range(0, 32).Select(k => (long)(8 + 15 * k))],
        // The first batch's first half: half its rows kept, which is sliced; one more deleted is not.
        "half kept" => [.. Enumerable.Range(0, BatchRows / 2).Select(i => (long)i)],
        "under half kept" => [.. Enumerable.Range(0, BatchRows / 2 + 1).Select(i => (long)i)],
        "every other" => [.. Enumerable.Range(0, Rows).Where(i => i % 2 == 1).Select(i => (long)i)],
        "whole batch" => [.. Enumerable.Range(BatchRows, BatchRows).Select(i => (long)i)],
        _ => throw new ArgumentOutOfRangeException(nameof(c)),
    };

    /// <summary>How many batches a scan returns: per decoded batch of <see cref="BatchRows"/>, none when every row is
    /// deleted, one per run of kept rows when they are sliced, else one.</summary>
    private static int ExpectedBatches(HashSet<long> deleted)
    {
        int batches = 0;
        for (int start = 0; start < Rows; start += BatchRows)
        {
            var kept = Enumerable.Range(start, BatchRows).Where(i => !deleted.Contains(i)).Select(i => i - start).ToArray();
            if (kept.Length == 0)
                continue;
            int runs = RowRuns.Count(kept);
            batches += kept.Length < BatchRows && RowRuns.Slices(BatchRows, kept.Length, runs) ? runs : 1;
        }

        return batches;
    }

    private DeltaTableOptions Options(int window, IDataFileReader? seam = null) => new()
    {
        MaxConcurrentReads = window,
        CheckpointInterval = 0,
        ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = RowGroupRows },
        ParquetReadOptions = ParquetReadOptions.Default with { BatchSize = BatchRows },
        DataFileReader = seam,
    };

    private async Task<(LocalTableFileSystem Fs, string Dir)> CreateAsync(
        HashSet<long> deleted, bool changeDataFeed = false, int files = 1)
    {
        string dir = Path.Combine(_tempDir, Guid.NewGuid().ToString("N"));
        var fs = new LocalTableFileSystem(dir);
        var configuration = changeDataFeed
            ? new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" }
            : null;
        await using var table = await DeltaTable.CreateAsync(
            fs, Schema, Options(1), enableDeletionVectors: true, enableRowTracking: true, configuration: configuration);
        for (int f = 0; f < files; f++)
            await table.WriteAsync([Data(f * Rows, Rows)]);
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
        Assert.Contains(table.CurrentSnapshot.ActiveFiles.Values, f => f.DeletionVector is not null);
    }

    private static readonly DeltaRowMetadata AllMetadata =
        DeltaRowMetadata.RowTracking | DeltaRowMetadata.RowAddress | DeltaRowMetadata.Locator;

    public static IEnumerable<object[]> ScanCases() =>
        from c in Cases()
        from window in new[] { 1, 4 }
        from metadata in new[] { false, true }
        from filtered in new[] { false, true }
        select new object[] { c[0], window, metadata, filtered };

    /// <summary>
    /// The rows of a scan after the delete are the rows before it, less the deleted ones, every column and metadata
    /// column alike, in the batches the rule makes of them. <c>filtered</c> reads through the selected read (#1207),
    /// whose slices a Delta scan now charges once too.
    /// </summary>
    [Theory]
    [MemberData(nameof(ScanCases))]
    public async Task AScan_ReturnsTheLiveRows_InTheBatchesTheRuleMakes(string c, int window, bool metadata, bool filtered)
    {
        var deleted = Deleted(c);
        var (fs, _) = await CreateAsync(deleted);
        await using var table = await DeltaTable.OpenAsync(fs, Options(window));
        var options = new DeltaReadOptions
        {
            Metadata = metadata ? AllMetadata : DeltaRowMetadata.None,
            Filter = filtered ? X.GreaterThanOrEqual("id", Expressions.LiteralValue.Of(0L)) : null,
            FilterRows = filtered,
        };
        var before = await RenderAsync(table.ReadAsync(options));
        Assert.Equal(Rows, before.Rows.Count);

        await DeleteAsync(table, deleted);
        var after = await RenderAsync(table.ReadAsync(options));

        Assert.Equal(before.Rows.Where((_, i) => !deleted.Contains(i)).ToList(), after.Rows);
        Assert.Equal(ExpectedBatches(deleted), after.Batches);
        if (window > 1)
            AssertReturned(table);
    }

    /// <summary>
    /// The batches a scan returns as slices are still a scan's: a projection, the byte-array representations, and the
    /// columns a file predates (backfilled for every row, then cut) come out as they would whole.
    /// </summary>
    [Theory]
    [InlineData(ByteArrayOutputKind.ViewType)]
    [InlineData(ByteArrayOutputKind.LargeOffsets)]
    [InlineData(ByteArrayOutputKind.Default)]
    public async Task Slices_HaveTheShapeOfTheScan(ByteArrayOutputKind kind)
    {
        var deleted = Deleted("ten spread");
        var (fs, _) = await CreateAsync(deleted);
        var options = Options(4) with
        {
            ParquetReadOptions = ParquetReadOptions.Default with { BatchSize = BatchRows, ByteArrayOutput = kind },
        };
        await using (var writer = await DeltaTable.OpenAsync(fs, Options(1)))
        {
            await writer.AddColumnAsync(new Field("added", StringType.Default, nullable: true));
            await DeleteAsync(writer, deleted);
        }

        await using var table = await DeltaTable.OpenAsync(fs, options);
        var readOptions = new DeltaReadOptions { Columns = ["added", "st", "id", "m"], Metadata = DeltaRowMetadata.Locator };
        var expectedSchema = table.GetReadSchema(readOptions);
        int batches = 0, rows = 0;
        await foreach (var b in table.ReadAsync(readOptions))
        {
            using (b)
            {
                Assert.Equal(Render(expectedSchema), Render(b.Schema));
                var added = b.Column(b.Schema.GetFieldIndex("added"));
                Assert.True(Enumerable.Range(0, b.Length).All(added.IsNull));
                Assert.Equal(b.Length, added.NullCount);
                batches++;
                rows += b.Length;
            }
        }

        Assert.Equal(Rows - deleted.Count, rows);
        Assert.Equal(ExpectedBatches(deleted), batches);
        AssertReturned(table);
    }

    /// <summary>
    /// A slow consumer with a budget smaller than one batch holds a sliced scan to a couple of decoded batches: each
    /// batch's slices are charged once, and the charge goes with the last of them, not when the scan ends.
    /// </summary>
    [Theory]
    [InlineData("ten spread")]
    [InlineData("32 runs")]
    public async Task ASlowConsumer_HoldsASlicedScanToTheBudget(string c)
    {
        var deleted = Deleted(c);
        var (fs, _) = await CreateAsync(deleted, files: 3);
        long largest = 0;
        await using (var serial = await DeltaTable.OpenAsync(fs, Options(1)))
        {
            await foreach (var b in serial.ReadAsync(new DeltaReadOptions { Metadata = AllMetadata }))
            {
                largest = Math.Max(largest, RollingDataFileWriter.EstimatedBytes(b));
                b.Dispose();
            }
        }

        await using var table = await DeltaTable.OpenAsync(fs, Options(4) with { MaxBufferedReadBytes = 1 });
        await DeleteAsync(table, [.. deleted, .. deleted.Select(d => d + Rows), .. deleted.Select(d => d + 2 * Rows)]);
        int batches = 0;
        await foreach (var b in table.ReadAsync(new DeltaReadOptions { Metadata = AllMetadata }))
        {
            batches++;
            b.Dispose();
            await Task.Delay(1);
        }

        Assert.Equal(3 * ExpectedBatches(deleted), batches);
        Assert.InRange(table.LastScanBudget!.Peak, 1, 3 * largest);
        AssertReturned(table);
    }

    /// <summary>
    /// A scan that ends part-way through a batch's slices (a consumer that stops, a cancellation, a limit) still returns
    /// its budget in full, by the read rather than swept up at its close; and so does one whose read fails after
    /// slices were queued (a later file missing).
    /// </summary>
    [Theory]
    [InlineData("break")]
    [InlineData("cancel")]
    [InlineData("limit")]
    [InlineData("offset and limit")]
    [InlineData("fail")]
    public async Task HoweverAScanEnds_ItsBudgetIsReturned(string ending)
    {
        var deleted = Deleted("ten spread");
        var (fs, dir) = await CreateAsync(deleted, files: ending == "fail" ? 3 : 1);
        await using var table = await DeltaTable.OpenAsync(fs, Options(4));
        if (ending == "fail")
        {
            await DeleteAsync(table, [.. deleted, .. deleted.Select(d => d + Rows)]);
            var last = table.CurrentSnapshot.ActiveFiles.Values.OrderBy(f => f.Path, StringComparer.Ordinal).Last();
            File.Delete(Path.Combine(dir, last.Path));
        }
        else
        {
            await DeleteAsync(table, deleted);
        }

        var options = new DeltaReadOptions
        {
            Metadata = AllMetadata,
            Offset = ending == "offset and limit" ? 40 : 0,
            Limit = ending.EndsWith("limit", StringComparison.Ordinal) ? 70 : null,
        };
        using var cts = new CancellationTokenSource();
        int rows = 0;
        bool ended = false;
        try
        {
            await foreach (var b in table.ReadAsync(options, cts.Token))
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

        // A cancelled or failing read must end in its exception; the others end normally.
        Assert.Equal(ending is "cancel" or "fail", ended);

        if (ending.EndsWith("limit", StringComparison.Ordinal))
            Assert.Equal(70, rows);
        AssertReturned(table);
    }

    /// <summary>
    /// Through the codec seam the conditions are applied to each batch in turn (#502): the deletion vector's rows
    /// are copied out first, as a condition is asked only about the rows before it kept, and the last condition's rows
    /// are sliced, with the positions, ids and versions cut by the same runs.
    /// </summary>
    [Theory]
    [InlineData("mask")]
    [InlineData("filter and mask")]
    [InlineData("filter")]
    public async Task ThroughTheSeam_TheLastConditionsRowsAreSliced(string conditions)
    {
        var deleted = Deleted("ten spread");
        var (fs, _) = await CreateAsync(deleted);
        HashSet<long> masked = [.. Enumerable.Range(0, Rows).Where(i => i % 100 == 61).Select(i => (long)i)];
        var mask = new DeltaRowMask(["id"], b =>
        {
            var id = (Int64Array)b.Column(0);
            var answer = new BooleanArray.Builder().Reserve(b.Length);
            for (int i = 0; i < b.Length; i++)
                answer.Append(!masked.Contains(id.GetValue(i)!.Value));
            return answer.Build();
        });
        bool filter = conditions.StartsWith("filter", StringComparison.Ordinal);
        var options = new DeltaReadOptions
        {
            Columns = ["st", "l"],
            Metadata = AllMetadata,
            Filter = filter ? X.GreaterThanOrEqual("id", Expressions.LiteralValue.Of(3L)) : null,
            FilterRows = filter,
            RowMasks = conditions.EndsWith("mask", StringComparison.Ordinal) ? [mask] : null,
        };

        await using var table = await DeltaTable.OpenAsync(fs, Options(1, new SeamReader(fs)));
        var before = await RenderAsync(table.ReadAsync(options with { Filter = null, FilterRows = false, RowMasks = null }));
        await DeleteAsync(table, deleted);
        var after = await RenderAsync(table.ReadAsync(options));

        var expected = before.Rows.Where((_, i) => !deleted.Contains(i)
            && (options.RowMasks is null || !masked.Contains(i)) && (!filter || i >= 3)).ToList();
        Assert.Equal(expected, after.Rows);

        // Per decoded batch: the vector's rows copied out, then each condition over the rows the ones before it kept;
        // the last one's runs, of the rows it is asked about, sliced by the rule.
        var asked = new List<Func<long, bool>>();
        if (filter)
            asked.Add(i => i >= 3);
        if (options.RowMasks is not null)
            asked.Add(i => !masked.Contains(i));
        int batches = 0;
        for (int start = 0; start < Rows; start += BatchRows)
        {
            var rows = Enumerable.Range(start, BatchRows).Select(i => (long)i).Where(i => !deleted.Contains(i)).ToList();
            foreach (var condition in asked.Take(asked.Count - 1))
                rows = rows.Where(condition).ToList();
            var kept = Enumerable.Range(0, rows.Count).Where(k => asked[^1](rows[k])).ToArray();
            if (kept.Length == 0)
                continue;
            int runs = RowRuns.Count(kept);
            batches += kept.Length < rows.Count && RowRuns.Slices(rows.Count, kept.Length, runs) ? runs : 1;
        }

        Assert.Equal(batches, after.Batches);
    }

    /// <summary>
    /// The change feed of a file a vector deleted rows of (its <c>delete</c> rows when the file is removed) returns the
    /// file's live rows, sliced like a scan's, with their row ids; a parallel feed's budget is returned in full.
    /// </summary>
    [Theory]
    [InlineData("ten spread", 1)]
    [InlineData("ten spread", 4)]
    [InlineData("32 runs", 4)]
    [InlineData("33 runs", 4)]
    [InlineData("every other", 4)]
    [InlineData("whole batch", 4)]
    [InlineData("half kept", 4)]
    public async Task TheChangeFeed_OfAVectorsFile_IsItsLiveRows(string c, int window)
    {
        var deleted = Deleted(c);
        var (fs, _) = await CreateAsync(deleted, changeDataFeed: true);
        await using var table = await DeltaTable.OpenAsync(fs, Options(window));
        await DeleteAsync(table, deleted);
        var live = await RenderAsync(table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.RowTracking }));

        var one = Data(0, 1);
        await table.WriteAsync([one], DeltaWriteMode.Overwrite);
        long version = table.CurrentSnapshot.Version;

        var changes = new List<string>();
        int batches = 0;
        await foreach (var b in table.ReadChangesAsync(new DeltaChangeReadOptions
                       {
                           StartVersion = version,
                           EndVersion = version,
                           Metadata = DeltaRowMetadata.RowTracking,
                       }))
        {
            using (b)
            {
                int type = b.Schema.GetFieldIndex("_change_type");
                var types = (StringArray)b.Column(type);
                if (types.Length == 0 || types.GetString(0) != "delete")
                    continue;
                batches++;
                var columns = Enumerable.Range(0, b.ColumnCount)
                    .Where(i => !b.Schema.GetFieldByIndex(i).Name.StartsWith("_c", StringComparison.Ordinal))
                    .ToArray();
                for (int r = 0; r < b.Length; r++)
                {
                    Assert.Equal("delete", types.GetString(r));
                    changes.Add(string.Join("|", columns.Select(i => Render(b.Column(i), r))));
                }
            }
        }

        Assert.Equal(live.Rows, changes);
        Assert.Equal(ExpectedBatches(deleted), batches);
    }

    /// <summary>A compaction copies the live rows (never slices them: it writes them), keeping their row ids.</summary>
    [Theory]
    [InlineData("ten spread")]
    [InlineData("33 runs")]
    [InlineData("every other")]
    public async Task Compaction_KeepsTheLiveRowsAndTheirIds(string c)
    {
        var deleted = Deleted(c);
        var (fs, _) = await CreateAsync(deleted, files: 2);
        await using var table = await DeltaTable.OpenAsync(fs, Options(1));
        await DeleteAsync(table, deleted);
        var options = new DeltaReadOptions { Metadata = DeltaRowMetadata.RowTracking };
        var before = await RenderAsync(table.ReadAsync(options));

        await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
        var file = Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
        Assert.Null(file.DeletionVector);
        var after = await RenderAsync(table.ReadAsync(options));
        // The compacted file's rows are in the order its sources were read, which need not be the scan's (by path).
        Assert.Equal(before.Rows.OrderBy(r => r, StringComparer.Ordinal), after.Rows.OrderBy(r => r, StringComparer.Ordinal));
    }

    /// <summary>A DML read copies the rows it reads (it writes them back), so a copy-on-write DELETE of one row of a
    /// vector's file keeps every other live row, with its values and id (#1208).</summary>
    [Theory]
    [InlineData("ten spread")]
    [InlineData("33 runs")]
    public async Task ARewrite_OfAVectorsFile_KeepsEveryOtherRow(string c)
    {
        var deleted = Deleted(c);
        var (fs, _) = await CreateAsync(deleted);
        await using var table = await DeltaTable.OpenAsync(fs, Options(4));
        await DeleteAsync(table, deleted);
        var options = new DeltaReadOptions { Metadata = DeltaRowMetadata.RowTracking };
        var before = await RenderAsync(table.ReadAsync(options));
        int at = before.Rows.FindIndex(r => r.StartsWith("5|", StringComparison.Ordinal));

        var (gone, _) = await table.DeleteAsync(
            X.Equal("id", Expressions.LiteralValue.Of(5L)), RowDeleteMode.CopyOnWrite);
        Assert.Equal(1, gone);
        Assert.Null(Assert.Single(table.CurrentSnapshot.ActiveFiles.Values).DeletionVector);
        var after = await RenderAsync(table.ReadAsync(options));
        Assert.Equal(before.Rows.Where((_, i) => i != at).ToList(), after.Rows);
    }

    /// <summary>
    /// A file a rewrite wrote carries its rows' ids and versions as hidden columns, indexed by raw position: a vector's
    /// slices of it report each row's own, in a serial and a parallel scan.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task MaterializedIds_StayWithTheirRows(int window)
    {
        var (fs, _) = await CreateAsync([]);
        await using var table = await DeltaTable.OpenAsync(fs, Options(window));
        // A copy-on-write delete rewrites the file, materializing every moved row's id and version; an update of every
        // 50th row then gives those rows a later version than the rest, and a compaction puts them back in one file, so
        // its versions differ row by row.
        await table.DeleteAsync(X.Equal("id", Expressions.LiteralValue.Of(1L)), RowDeleteMode.CopyOnWrite);
        await table.UpdateAsync(
            batch =>
            {
                var id = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                var answer = new BooleanArray.Builder().Reserve(batch.Length);
                for (int i = 0; i < batch.Length; i++)
                    answer.Append(id.GetValue(i)!.Value % 50 == 20);
                return answer.Build();
            },
            batch =>
            {
                int v = batch.Schema.GetFieldIndex("v");
                var values = new DoubleArray.Builder();
                for (int i = 0; i < batch.Length; i++)
                    values.Append(-1);
                var columns = Enumerable.Range(0, batch.ColumnCount).Select(c => c == v ? values.Build() : batch.Column(c)).ToArray();
                return new RecordBatch(batch.Schema, columns, batch.Length);
            });
        // One file again, holding both versions: compaction keeps each row's id and version.
        await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
        Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
        var options = new DeltaReadOptions { Metadata = AllMetadata };
        var before = await RenderAsync(table.ReadAsync(options));

        var deleted = Deleted("ten spread");
        deleted.Remove(1);
        await DeleteAsync(table, deleted);
        var after = await RenderAsync(table.ReadAsync(options));
        Assert.Equal(before.Rows.Where(r => !deleted.Contains(long.Parse(r.Split('|')[0], CultureInfo.InvariantCulture))).ToList(), after.Rows);
        Assert.True(after.Batches > 4, $"{after.Batches} batches: the vector's batches were not sliced");
    }

    /// <summary>ReadRowsAsync picks rows out of a vector's file's slices, as it did out of its copies.</summary>
    [Fact]
    public async Task ReadRows_OfAVectorsFile_ReturnsTheRowsAsked()
    {
        var deleted = Deleted("ten spread");
        var (fs, _) = await CreateAsync(deleted);
        await using var table = await DeltaTable.OpenAsync(fs, Options(4));
        await DeleteAsync(table, deleted);

        var locators = new List<RecordBatch>();
        var wanted = new List<string>();
        await foreach (var b in table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.Locator }))
        {
            locators.Add(b);
        }

        var selection = RowSelection.FromLocatorColumns(locators);
        int rows = 0;
        await foreach (var b in table.ReadRowsAsync(selection, new DeltaRowReadOptions()))
        {
            rows += b.Length;
            b.Dispose();
        }

        foreach (var b in locators)
            b.Dispose();
        Assert.Equal(Rows - deleted.Count, rows);
        AssertReturned(table);
    }

    private static void AssertReturned(DeltaTable table)
    {
        var budget = table.LastScanBudget;
        Assert.NotNull(budget);
        Assert.Equal(0, budget!.Used);
        Assert.Equal(0, budget.LeftAtClose); // returned by the reads, not swept up when the scan closed
    }

    private static async Task<(List<string> Rows, int Batches)> RenderAsync(IAsyncEnumerable<RecordBatch> batches)
    {
        var rows = new List<string>();
        int count = 0;
        await foreach (var b in batches)
        {
            using (b)
            {
                count++;
                for (int r = 0; r < b.Length; r++)
                    rows.Add(string.Join("|", Enumerable.Range(0, b.ColumnCount).Select(i => Render(b.Column(i), r))));
            }
        }

        return (rows, count);
    }

    private static string Render(Apache.Arrow.Schema schema) =>
        string.Join(",", schema.FieldsList.Select(f => f.Name + ":" + Render(f.DataType)));

    private static string Render(IArrowType type) => type switch
    {
        StructType s => "struct<" + string.Join(",", s.Fields.Select(f => f.Name + ":" + Render(f.DataType))) + ">",
        MapType m => "map<" + Render(m.KeyField.DataType) + "," + Render(m.ValueField.DataType) + ">",
        ListType l => "list<" + Render(l.ValueDataType) + ">",
        _ => type.Name,
    };

    internal static string Render(IArrowArray array, int row)
    {
        if (array.IsNull(row))
            return "null";
        switch (array)
        {
            case StructArray s:
            {
                var type = (StructType)s.Data.DataType;
                var sb = new StringBuilder("{");
                for (int i = 0; i < type.Fields.Count; i++)
                    sb.Append(type.Fields[i].Name).Append(':').Append(Render(s.Fields[i], row)).Append(',');
                return sb.Append('}').ToString();
            }
            case MapArray m:
                return Elements(m.GetSlicedValues(row), "map");
            case ListArray l:
                return Elements(l.GetSlicedValues(row), "list");
            case LargeListArray l:
                return Elements(l.GetSlicedValues(row), "list");
            case FixedSizeListArray f:
            {
                int size = ((FixedSizeListType)f.Data.DataType).ListSize;
                var values = ArrowArrayFactory.BuildArray(f.Values.Data.Slice((f.Offset + row) * size, size));
                return Elements(values, "pair");
            }
            case Int64Array i:
                return i.GetValue(row)!.Value.ToString(CultureInfo.InvariantCulture);
            case Int32Array i:
                return i.GetValue(row)!.Value.ToString(CultureInfo.InvariantCulture);
            case DoubleArray d:
                return d.GetValue(row)!.Value.ToString("R", CultureInfo.InvariantCulture);
            case StringArray s:
                return "'" + s.GetString(row) + "'";
            case StringViewArray s:
                return "'" + s.GetString(row) + "'";
            case LargeStringArray s:
                return "'" + s.GetString(row) + "'";
            default:
                throw new NotSupportedException(array.GetType().Name);
        }

        static string Elements(IArrowArray values, string kind) =>
            kind + "[" + string.Join(",", Enumerable.Range(0, values.Length).Select(i => Render(values, i))) + "]";
    }

    /// <summary>A codec-seam reader: the built-in decode, <see cref="BatchRows"/> rows a batch.</summary>
    private sealed class SeamReader(ITableFileSystem fs) : IDataFileReader
    {
        public async IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await using var file = await fs.OpenReadAsync(relativePath, cancellationToken);
            using var reader = new ParquetFileReader(
                file, ownsFile: false, ParquetReadOptions.Default with { BatchSize = BatchRows });
            await foreach (var b in reader.ReadAllAsync(columnNames: physicalColumns, cancellationToken: cancellationToken))
                yield return b;
        }
    }
}
