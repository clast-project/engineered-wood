// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using EngineeredWood.Iceberg.Data.Writing;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// The order a sorted compaction (#1163) writes rows in: each type's total order, nulls, direction, transforms and
/// nested sources (<see cref="SortKeys"/>), and the external merge sort that spills runs and merges them stably
/// (<see cref="ExternalSorter"/>).
/// </summary>
public sealed class SortKeysTests : IDisposable
{
    private readonly string _spill = Path.Combine(Path.GetTempPath(), $"iceberg-sort-keys-{Guid.NewGuid():N}");

    public SortKeysTests() => Directory.CreateDirectory(_spill);

    public void Dispose()
    {
        try { Directory.Delete(_spill, recursive: true); } catch (IOException) { }
    }

    private static SortField Asc(int source, Transform? transform = null, NullOrder nulls = NullOrder.NullsFirst) =>
        new(source, transform ?? Transform.Identity, SortDirection.Asc, nulls);

    private static SortField Desc(int source, NullOrder nulls = NullOrder.NullsFirst) =>
        new(source, Transform.Identity, SortDirection.Desc, nulls);

    /// <summary>A one-column table (field 1, <paramref name="type"/>) with a row number in field 2, and a batch of it.</summary>
    private static (Schema Schema, RecordBatch Batch) Table(IcebergType type, IArrowArray values)
    {
        var schema = new Schema(0, [new NestedField(1, "x", type, false), new NestedField(2, "n", IcebergType.Int, true)]);
        var n = new Int32Array.Builder();
        for (int i = 0; i < values.Length; i++)
            n.Append(i);
        var arrow = new Apache.Arrow.Schema(
            [new Field("x", values.Data.DataType, true), new Field("n", Int32Type.Default, false)], null);
        return (schema, new RecordBatch(arrow, [values, n.Build()], values.Length));
    }

    /// <summary>The row numbers of <paramref name="batch"/> in sorted order, through the external sorter.</summary>
    private async Task<List<int>> SortedAsync(
        Schema schema, IReadOnlyList<SortField> order, IEnumerable<RecordBatch> batches, long bufferBytes = 1L << 30,
        Action<ExternalSorter>? check = null, int maxFanIn = ExternalSorter.DefaultMaxFanIn)
    {
        var keys = new SortKeys(schema, order);
        await using var sorter = new ExternalSorter(keys, bufferBytes, _spill, maxFanIn);
        foreach (var batch in batches)
            await sorter.AddAsync(batch, CancellationToken.None);
        check?.Invoke(sorter);
        var result = new List<int>();
        int column = schema.Fields.ToList().FindIndex(f => f.Name == "n");
        await foreach (var rows in sorter.SortedAsync(CancellationToken.None))
        {
            var n = (Int32Array)rows.Batch.Column(column);
            for (int i = rows.Offset; i < rows.Offset + rows.Length; i++)
                result.Add(n.GetValue(i)!.Value);
        }
        check?.Invoke(sorter);
        return result;
    }

    [Fact]
    public async Task Doubles_SortAsJavasDoubleCompare()
    {
        double[] values = [double.NaN, 1, -0.0, 0.0, double.NegativeInfinity, double.PositiveInfinity, -1];
        var builder = new DoubleArray.Builder();
        foreach (var v in values)
            builder.Append(v);
        builder.AppendNull();
        var (schema, batch) = Table(IcebergType.Double, builder.Build());

        var order = await SortedAsync(schema, [Asc(1, nulls: NullOrder.NullsLast)], [batch]);

        // -inf, -1, -0, 0, 1, +inf, NaN, then null.
        Assert.Equal([4, 6, 2, 3, 1, 5, 0, 7], order);
    }

    [Fact]
    public async Task Floats_SortAsJavasFloatCompare()
    {
        var builder = new FloatArray.Builder();
        foreach (var v in new[] { float.NaN, 0.0f, -0.0f, float.MinValue })
            builder.Append(v);
        var (schema, batch) = Table(IcebergType.Float, builder.Build());

        Assert.Equal([3, 2, 1, 0], await SortedAsync(schema, [Asc(1)], [batch]));
    }

    [Fact]
    public async Task Strings_SortByTheirUtf8Bytes()
    {
        // U+FFFD sorts before an emoji in UTF-8 (EF BF BD < F0 9F 98 80), after it in UTF-16 code units (FFFD > D83D).
        var (schema, batch) = Table(IcebergType.String,
            new StringArray.Builder().Append("\U0001F600").Append("�").Append("b").Append("").Append("ab").Build());

        Assert.Equal([3, 4, 2, 1, 0], await SortedAsync(schema, [Asc(1)], [batch]));
    }

    [Fact]
    public async Task Descending_ReversesValues_ButNotWhereNullsGo()
    {
        var (schema, batch) = Table(IcebergType.Long,
            new Int64Array.Builder().Append(3).AppendNull().Append(1).Append(2).AppendNull().Build());

        Assert.Equal([1, 4, 0, 3, 2], await SortedAsync(schema, [Desc(1, NullOrder.NullsFirst)], [batch]));
        Assert.Equal([0, 3, 2, 1, 4], await SortedAsync(schema, [Desc(1, NullOrder.NullsLast)], [Table(IcebergType.Long,
            new Int64Array.Builder().Append(3).AppendNull().Append(1).Append(2).AppendNull().Build()).Batch]));
    }

    [Fact]
    public async Task Decimals_SortByValue_AcrossTheSign()
    {
        var type = new Decimal128Type(20, 2);
        var builder = new Decimal128Array.Builder(type);
        foreach (var v in new[] { 1.5m, -1.25m, 0m, -100m, 99999999999.99m })
            builder.Append(v);
        var (schema, batch) = Table(IcebergType.Decimal(20, 2), builder.Build());

        Assert.Equal([3, 1, 2, 0, 4], await SortedAsync(schema, [Asc(1)], [batch]));
    }

    [Fact]
    public async Task Uuids_SortByTheirBytes_Unsigned()
    {
        // Java's core comparator orders a UUID by its halves as signed longs, putting 8000... first; Spark sorts the
        // text, which is unsigned byte order.
        byte[] bytes =
        [
            0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
        ];
        var uuids = new FixedSizeBinaryArray(
            new ArrayData(new FixedSizeBinaryType(16), 3, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
        var (schema, batch) = Table(IcebergType.Uuid, uuids);

        Assert.Equal([2, 1, 0], await SortedAsync(schema, [Asc(1)], [batch]));
    }

    [Fact]
    public async Task Transforms_SortByTheTransformedValue_ThenTheNextField()
    {
        // day(ts) groups the first and third rows (same day), whose order then comes from n descending.
        long day = 86_400_000_000L;
        var ts = new TimestampArray.Builder(new Apache.Arrow.Types.TimestampType(TimeUnit.Microsecond, (string?)null))
            .Append(DateTimeOffset.FromUnixTimeMilliseconds(day / 1000 + 5_000))
            .Append(DateTimeOffset.FromUnixTimeMilliseconds(0))
            .Append(DateTimeOffset.FromUnixTimeMilliseconds(day / 1000 + 1_000))
            .Append(DateTimeOffset.FromUnixTimeMilliseconds(2 * day / 1000))
            .Build();
        var (schema, batch) = Table(IcebergType.Timestamp, ts);

        var order = await SortedAsync(schema,
            [Asc(1, Transform.Day), new SortField(2, Transform.Identity, SortDirection.Desc, NullOrder.NullsFirst)], [batch]);

        Assert.Equal([1, 2, 0, 3], order);
    }

    [Fact]
    public async Task Bucket_SortsByTheBucketNumber()
    {
        var builder = new Int32Array.Builder();
        for (int i = 0; i < 50; i++)
            builder.Append(i);
        var (schema, batch) = Table(IcebergType.Int, builder.Build());

        var order = await SortedAsync(schema, [Asc(1, new BucketTransform(4))], [batch]);

        var buckets = order.Select(i => (int)Transform.Bucket(4).Apply(IcebergType.Int, global::EngineeredWood.Expressions.LiteralValue.Of(i)).AsInt32).ToList();
        Assert.Equal(buckets.OrderBy(b => b), buckets);
        // Within a bucket, rows keep the order they came in.
        foreach (var group in order.GroupBy(i => buckets[order.IndexOf(i)]))
            Assert.Equal(group.OrderBy(i => i), group);
    }

    [Fact]
    public async Task ANestedSource_IsNullUnderANullStruct()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "s", new StructType([new NestedField(3, "a", IcebergType.Int, true)]), true),
            new NestedField(2, "n", IcebergType.Int, true),
        ]);
        var a = new Int32Array.Builder().Append(5).Append(1).Append(9).Build();
        var structType = new Apache.Arrow.Types.StructType([new Field("a", Int32Type.Default, true)]);
        // Row 2's struct is null, so its a (9 underneath) is null too.
        var validity = new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Append(false).Build();
        var s = new StructArray(structType, 3, [a], validity, nullCount: 1);
        var arrow = new Apache.Arrow.Schema([new Field("s", structType, true), new Field("n", Int32Type.Default, false)], null);
        var batch = new RecordBatch(arrow, [s, new Int32Array.Builder().Append(0).Append(1).Append(2).Build()], 3);

        Assert.Equal([2, 1, 0], await SortedAsync(schema, [Asc(3)], [batch]));
    }

    /// <summary>Twenty runs merge stably: at once, or, when a merge reads at most three, through intermediate merges
    /// of three runs at a time.</summary>
    [Theory]
    [InlineData(ExternalSorter.DefaultMaxFanIn, 0)]
    [InlineData(3, 9)]
    public async Task ManyRuns_MergeStably(int maxFanIn, int intermediateMerges)
    {
        // 20 batches of 500 rows, keys 0-9 with many ties; a buffer of one batch spills each as a run.
        var schema = new Schema(0, [new NestedField(1, "k", IcebergType.Int, true), new NestedField(2, "n", IcebergType.Int, true)]);
        var arrow = new Apache.Arrow.Schema([new Field("k", Int32Type.Default, true), new Field("n", Int32Type.Default, false)], null);
        var random = new Random(1163);
        var batches = new List<RecordBatch>();
        var all = new List<(int K, int N)>();
        for (int b = 0; b < 20; b++)
        {
            var k = new Int32Array.Builder();
            var n = new Int32Array.Builder();
            for (int i = 0; i < 500; i++)
            {
                int key = random.Next(10);
                k.Append(key);
                n.Append(all.Count);
                all.Add((key, all.Count));
            }
            batches.Add(new RecordBatch(arrow, [k.Build(), n.Build()], 500));
        }

        long buffer = EngineeredWood.Arrow.ArrowSizes.EstimatedBytes(batches[0]);
        int runs = 0, merges = 0, chunkRows = 0;
        var order = await SortedAsync(schema, [Asc(1)], batches, bufferBytes: buffer,
            check: s => (runs, merges, chunkRows) = (s.RunCount, s.IntermediateMerges, s.RunChunkRows), maxFanIn: maxFanIn);

        Assert.Equal(20, runs);
        // 20 runs, three at a time: 7 merges (the last of two runs), then 2 of the 7, leaving 3 for the last merge.
        Assert.Equal(intermediateMerges, merges);
        // A run's batches are sized so that one of each of maxFanIn runs takes half the buffer.
        Assert.Equal(buffer / (2 * maxFanIn * Math.Max(1, buffer / 500)), chunkRows);
        // A stable sort: by key, ties in the order added.
        Assert.Equal(all.OrderBy(r => r.K).Select(r => r.N), order);
        Assert.Empty(Directory.EnumerateFileSystemEntries(_spill));
    }

    [Fact]
    public async Task RunBatches_AreSizedSoAMergeHoldsAboutTheBuffer()
    {
        var schema = new Schema(0, [new NestedField(1, "k", IcebergType.Int, true), new NestedField(2, "n", IcebergType.Int, true)]);
        var arrow = new Apache.Arrow.Schema([new Field("k", Int32Type.Default, true), new Field("n", Int32Type.Default, false)], null);
        var k = new Int32Array.Builder();
        var n = new Int32Array.Builder();
        for (int i = 0; i < 100_000; i++)
        {
            k.Append(100_000 - i);
            n.Append(i);
        }
        var batch = new RecordBatch(arrow, [k.Build(), n.Build()], 100_000);
        long bytesPerRow = EngineeredWood.Arrow.ArrowSizes.EstimatedBytes(batch) / 100_000;
        const long buffer = 256 * 1024;

        int chunkRows = 0;
        var order = await SortedAsync(schema, [Asc(1)], [batch], bufferBytes: buffer, check: s => chunkRows = s.RunChunkRows, maxFanIn: 4);

        Assert.Equal(Enumerable.Range(0, 100_000).Reverse(), order);
        // A batch of each of the four runs a merge reads takes half the buffer.
        Assert.Equal(buffer / (2 * 4 * bytesPerRow), chunkRows);
    }

    [Fact]
    public void UnsupportedFields_AreRefused()
    {
        var schema = new Schema(0, [new NestedField(1, "x", new ListType(2, IcebergType.Int, true), true)]);
        Assert.Throws<ArgumentException>(() => new SortKeys(schema, [Asc(1)]));
        Assert.Throws<ArgumentException>(() => new SortKeys(new Schema(0, [new NestedField(1, "x", IcebergType.String, true)]),
            [Asc(1, Transform.Day)]));
        Assert.Equal("Unknown transform zorder is not supported",
            Assert.Throws<NotSupportedException>(() => new SortKeys(schema, [Asc(1, new UnknownTransform("zorder"))])).Message);
        // A void field sorts nothing.
        Assert.True(new SortKeys(schema, [Asc(1, Transform.Void)]).IsEmpty);
    }
}
