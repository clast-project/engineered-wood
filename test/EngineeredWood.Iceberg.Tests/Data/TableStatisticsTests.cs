// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Clast.Sketches;
using Clast.Sketches.Theta;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Puffin;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using A = Apache.Arrow.Types;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// Table statistics (#1239) end to end, on real files: column NDV theta sketches computed from a snapshot's live rows,
/// written to a Puffin file, registered, and read back. Each sketch is checked against one built here from the bytes
/// Iceberg Java's Spark <c>ThetaSketchAgg</c> feeds DataSketches for every value; Spark itself is the oracle in
/// <c>IcebergSparkInteropTests.TableStats</c>.
/// </summary>
public sealed class TableStatisticsTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private static readonly CommitRetryOptions NoRetry =
        new(0, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(1), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-table-stats-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public TableStatisticsTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private StorageResolver Resolver => _catalog.Resolver;

    private async Task<TableMetadata> MetadataAsync() => (await _catalog.LoadTableAsync(_id)).Metadata;

    private string MetadataDirectory(TableMetadata md) =>
        new Uri(StorageLocation.Parse(md.Location).Combine("metadata").ToString()).LocalPath;

    private List<string> StatisticsFilesOnDisk(TableMetadata md) =>
        Directory.GetFiles(MetadataDirectory(md), "*.stats").Select(Path.GetFileName).OrderBy(n => n, StringComparer.Ordinal).ToList()!;

    /// <summary>A table (id, v) with <paramref name="files"/> two-row files: ids 1..2n, v = "v" + id % 3.</summary>
    private async Task<IcebergTable> CreateAsync(int formatVersion, int files = 3)
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(formatVersion));
        var table = new IcebergTable(_catalog, _id, Resolver);
        for (int i = 1; i <= files; i++)
            await table.AppendAsync([RowLevelRows.Batch([(2 * i - 1, $"v{(2 * i - 1) % 3}", null), (2 * i, $"v{2 * i % 3}", null)])]);
        return table;
    }

    // ── What Java feeds DataSketches ──

    /// <summary>The sketch Spark's <c>ThetaSketchAgg</c> builds from <paramref name="values"/>' bytes in one task.</summary>
    private static byte[] Expected(IEnumerable<byte[]?> values)
    {
        var task = UpdateThetaSketch.Builder().SetFamily(SketchFamily.Alpha).Build();
        foreach (var value in values)
        {
            if (value is not null)
                task.Update(value);
        }
        var union = new ThetaUnion();
        union.Union(task.Compact());
        return union.GetResult().ToByteArray();
    }

    private static byte[] Int(int v) { var b = new byte[4]; BinaryPrimitives.WriteInt32LittleEndian(b, v); return b; }
    private static byte[] Long(long v) { var b = new byte[8]; BinaryPrimitives.WriteInt64LittleEndian(b, v); return b; }
    private static byte[] Float(float v) => BitConverter.GetBytes(v);
    private static byte[] Double(double v) => BitConverter.GetBytes(v);
    private static byte[] Utf8(string v) => Encoding.UTF8.GetBytes(v);

    /// <summary>Java's <c>BigInteger.toByteArray</c>: minimal two's complement, big-endian.</summary>
    private static byte[] Unscaled(BigInteger v)
    {
        var b = v.ToByteArray();
        System.Array.Reverse(b);
        return b;
    }

    // ── A table of every type ──

    private static readonly Schema TypedSchema = new(0,
    [
        new NestedField(1, "b", IcebergType.Boolean, false),
        new NestedField(2, "i", IcebergType.Int, false),
        new NestedField(3, "l", IcebergType.Long, false),
        new NestedField(4, "f", IcebergType.Float, false),
        new NestedField(5, "d", IcebergType.Double, false),
        new NestedField(6, "dec", new DecimalType(9, 2), false),
        new NestedField(7, "wide", new DecimalType(38, 0), false),
        new NestedField(8, "dt", IcebergType.Date, false),
        new NestedField(9, "ts", IcebergType.Timestamp, false),
        new NestedField(10, "tstz", IcebergType.Timestamptz, false),
        new NestedField(11, "s", IcebergType.String, false),
        new NestedField(12, "u", IcebergType.Uuid, false),
        new NestedField(13, "fx", new FixedType(3), false),
        new NestedField(14, "bin", IcebergType.Binary, false),
        new NestedField(15, "t", IcebergType.Time, false),
        new NestedField(16, "st", new StructType(
        [
            new NestedField(17, "n", IcebergType.Int, false),
            new NestedField(18, "inner", new StructType([new NestedField(19, "x", IcebergType.String, false)]), false),
        ]), false),
        new NestedField(20, "arr", new ListType(21, IcebergType.Int, false), false),
    ]);

    private static readonly Guid U1 = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e");
    private static readonly Guid U2 = Guid.Parse("7c9e6679-7425-40de-944b-e07fc1f90ae7");

    /// <summary>Row r of the typed table; nulls on every fourth row, and in the struct on every fifth.</summary>
    private sealed record Row(int R)
    {
        public bool Null => R % 4 == 3;
        public bool StructNull => R % 5 == 4;
        public bool B => R % 2 == 0;
        public int I => R % 7 - 3;
        public long L => (long)R * 1_000_000_007L - 5;
        public float F => R % 6 switch { 0 => 0.0f, 1 => -0.0f, 2 => float.NaN, _ => R * 0.5f };
        public double D => R % 6 switch { 0 => 0.0, 1 => -0.0, 2 => double.NaN, _ => R * -1.25 };
        public decimal Dec => (R % 9 - 4) * 128.01m;
        public BigInteger Wide => R % 2 == 0 ? BigInteger.Pow(10, 37) + R : -BigInteger.Pow(2, 100) - R;
        public int Dt => R * 400 - 20_000;
        public long Ts => R * 3_600_000_000L - 1;
        public string S => R % 5 == 0 ? "" : "é" + (R % 4);
        public Guid U => R % 2 == 0 ? U1 : U2;
        public byte[] Fx => [(byte)(R % 3), 0xFF, 0x00];
        public byte[] Bin => R % 3 == 0 ? [] : [(byte)R, 1];
        public long T => R * 60_000_000L;
        public int N => R % 3;
        public string X => "x" + R % 6;
    }

    private static RecordBatch TypedBatch(IEnumerable<Row> rows)
    {
        var list = rows.ToList();
        var arrow = IcebergArrowSchema.ToArrowSchema(TypedSchema);
        var b = new BooleanArray.Builder();
        var i = new Int32Array.Builder();
        var l = new Int64Array.Builder();
        var f = new FloatArray.Builder();
        var d = new DoubleArray.Builder();
        var dec = new Decimal128Array.Builder(new A.Decimal128Type(9, 2));
        var wide = new Decimal128Array.Builder(new A.Decimal128Type(38, 0));
        var dt = new Date32Array.Builder();
        var ts = new TimestampArray.Builder(new A.TimestampType(A.TimeUnit.Microsecond, (string?)null));
        var tstz = new TimestampArray.Builder(new A.TimestampType(A.TimeUnit.Microsecond, "UTC"));
        var s = new StringArray.Builder();
        var u = new FixedBuilder(16);
        var fx = new FixedBuilder(3);
        var bin = new BinaryArray.Builder();
        var t = new Time64Array.Builder(new A.Time64Type(A.TimeUnit.Microsecond));
        var n = new Int32Array.Builder();
        var x = new StringArray.Builder();
        var stValid = new ArrowBuffer.BitmapBuilder();
        var innerValid = new ArrowBuffer.BitmapBuilder();
        var arr = new ListArray.Builder(new A.Int32Type());
        var arrValues = (Int32Array.Builder)arr.ValueBuilder;
        foreach (var row in list)
        {
            if (row.Null)
            {
                b.AppendNull(); i.AppendNull(); l.AppendNull(); f.AppendNull(); d.AppendNull(); dec.AppendNull();
                wide.AppendNull(); dt.AppendNull(); ts.AppendNull(); tstz.AppendNull(); s.AppendNull(); u.AppendNull();
                fx.AppendNull(); bin.AppendNull(); t.AppendNull();
            }
            else
            {
                b.Append(row.B); i.Append(row.I); l.Append(row.L); f.Append(row.F); d.Append(row.D); dec.Append(row.Dec);
                wide.Append(Int128Bytes(row.Wide));
                dt.Append(new DateTime(1970, 1, 1).AddDays(row.Dt));
                ts.Append(DateTimeOffset.FromUnixTimeMilliseconds(0).AddTicks(row.Ts * 10));
                tstz.Append(DateTimeOffset.FromUnixTimeMilliseconds(0).AddTicks(row.Ts * 10));
                s.Append(row.S);
                u.Append(SingleValueUuid(row.U));
                fx.Append(row.Fx);
                bin.Append(row.Bin.AsSpan());
                t.Append(row.T);
            }
            // A null struct holds values underneath: they must not be counted.
            stValid.Append(!row.StructNull);
            innerValid.Append(!row.StructNull);
            n.Append(row.N);
            x.Append(row.X);
            arr.Append();
            arrValues.Append(row.R);
        }
        int nulls = list.Count(r => r.StructNull);
        var innerType = (A.StructType)((A.StructType)arrow.FieldsList[15].DataType).Fields[1].DataType;
        var inner = new StructArray(innerType, list.Count, [x.Build()], innerValid.Build(), nulls);
        var st = new StructArray(arrow.FieldsList[15].DataType, list.Count, [n.Build(), inner], stValid.Build(), nulls);
        var listArray = arr.Build();
        var list2 = new ListArray(arrow.FieldsList[16].DataType, listArray.Length, listArray.ValueOffsetsBuffer, listArray.Values,
            listArray.NullBitmapBuffer, listArray.NullCount);
        return new RecordBatch(arrow,
        [
            b.Build(), i.Build(), l.Build(), f.Build(), d.Build(), dec.Build(), wide.Build(), dt.Build(), ts.Build(),
            tstz.Build(), s.Build(), u.Build(), fx.Build(), bin.Build(), t.Build(), st, list2,
        ], list.Count);
    }

    private static byte[] Int128Bytes(BigInteger v)
    {
        var little = v.ToByteArray();
        var bytes = new byte[16];
        if (v.Sign < 0)
            bytes.AsSpan().Fill(0xFF);
        little.AsSpan(0, Math.Min(16, little.Length)).CopyTo(bytes);
        return bytes;
    }

    private static byte[] SingleValueUuid(Guid g)
    {
        var bytes = g.ToByteArray();
        System.Array.Reverse(bytes, 0, 4);
        System.Array.Reverse(bytes, 4, 2);
        System.Array.Reverse(bytes, 6, 2);
        return bytes;
    }

    /// <summary>What Java feeds the sketch of each column for <paramref name="rows"/>, by field id.</summary>
    private static Dictionary<int, byte[]> ExpectedSketches(IReadOnlyList<Row> rows)
    {
        IEnumerable<byte[]?> Column(Func<Row, byte[]> value) => rows.Select(r => r.Null ? null : value(r));
        IEnumerable<byte[]?> Nested(Func<Row, byte[]> value) => rows.Select(r => r.StructNull ? null : value(r));
        return new Dictionary<int, byte[]>
        {
            [1] = Expected(Column(r => [r.B ? (byte)1 : (byte)0])),
            [2] = Expected(Column(r => Int(r.I))),
            [3] = Expected(Column(r => Long(r.L))),
            [4] = Expected(Column(r => Float(r.F))),
            [5] = Expected(Column(r => Double(r.D))),
            [6] = Expected(Column(r => Unscaled(new BigInteger(r.Dec * 100)))),
            [7] = Expected(Column(r => Unscaled(r.Wide))),
            [8] = Expected(Column(r => Int(r.Dt))),
            [9] = Expected(Column(r => Long(r.Ts))),
            [10] = Expected(Column(r => Long(r.Ts))),
            [11] = Expected(Column(r => Utf8(r.S))),
            // Spark reads a uuid as a string: its text is fed, not its 16 bytes.
            [12] = Expected(Column(r => Utf8(r.U.ToString("D")))),
            [13] = Expected(Column(r => r.Fx)),
            [14] = Expected(Column(r => r.Bin)),
            [15] = Expected(Column(r => Long(r.T))),
            [17] = Expected(Nested(r => Int(r.N))),
            [19] = Expected(Nested(r => Utf8(r.X))),
        };
    }

    private async Task<(IcebergTable Table, List<Row> Rows)> CreateTypedAsync(int formatVersion)
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, TypedSchema, PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(formatVersion));
        var table = new IcebergTable(_catalog, _id, Resolver);
        var rows = Enumerable.Range(0, 60).Select(r => new Row(r)).ToList();
        // Two files, so two tasks are merged.
        await table.AppendAsync([TypedBatch(rows.Take(25))]);
        await table.AppendAsync([TypedBatch(rows.Skip(25))]);
        return (table, rows);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task EveryTopLevelPrimitiveColumn_IsSketchedFromTheBytesJavaFeedsIt(int formatVersion)
    {
        var (table, rows) = await CreateTypedAsync(formatVersion);
        var expected = ExpectedSketches(rows);

        var result = await table.ComputeTableStatisticsAsync(retry: Retry);

        var file = result.StatisticsFile!;
        var md = result.Table.Metadata;
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        Assert.Equal(snapshot.SnapshotId, file.SnapshotId);
        Assert.Equal(file!.StatisticsPath, Assert.Single(md.Statistics!).StatisticsPath);
        // The struct and the list are not top-level primitives.
        Assert.Equal(Enumerable.Range(1, 15), file.BlobMetadata.Select(b => Assert.Single(b.Fields)));
        Assert.All(file.BlobMetadata, b =>
        {
            Assert.Equal("apache-datasketches-theta-v1", b.Type);
            Assert.Equal(snapshot.SnapshotId, b.SnapshotId);
            Assert.Equal(snapshot.SequenceNumber, b.SequenceNumber);
        });

        var sketches = await table.ReadTableStatisticsAsync();
        Assert.Equal(Enumerable.Range(1, 15), sketches.Select(s => s.FieldId));
        foreach (var sketch in sketches)
        {
            Assert.True(expected[sketch.FieldId].AsSpan().SequenceEqual(sketch.Sketch.ToByteArray()), $"field {sketch.FieldId}");
            Assert.Equal((long)sketch.Sketch.Estimate, sketch.Ndv);
            Assert.Equal(sketch.Ndv.ToString(), file.BlobMetadata.Single(b => b.Fields[0] == sketch.FieldId).Properties!["ndv"]);
        }

        // Exact counts, as the values were chosen: -0.0 is not 0.0, a NaN counts once, an empty string not at all.
        long Ndv(int field) => sketches.Single(s => s.FieldId == field).Ndv;
        Assert.Equal(2, Ndv(1));
        Assert.Equal(7, Ndv(2));
        Assert.Equal(45, Ndv(3));
        // "é3" falls on the null rows.
        Assert.Equal(3, Ndv(11));
        Assert.Equal(2, Ndv(12));
        Assert.Equal(3, Ndv(13));
    }

    [Fact]
    public void ASlicedBatch_IsSketchedFromItsOwnRowsOnly()
    {
        // Readers hand out zero-copy slices (an array with a non-zero offset): every column, nested ones included, must
        // read the slice's rows, not the rows before it.
        var rows = Enumerable.Range(0, 60).Select(r => new Row(r)).ToList();
        var whole = TypedBatch(rows);
        var sliced = new RecordBatch(whole.Schema, whole.Arrays.Select(a => ArrowArrayFactory.Slice(a, 17, 30)), 30);
        Assert.All(sliced.Arrays, a => Assert.Equal(17, a.Data.Offset));
        var expected = ExpectedSketches(rows.Skip(17).Take(30).ToList());

        var columns = new (int Field, int[] Path)[]
        {
            (1, [0]), (2, [1]), (3, [2]), (4, [3]), (5, [4]), (6, [5]), (7, [6]), (8, [7]), (9, [8]), (10, [9]),
            (11, [10]), (12, [11]), (13, [12]), (14, [13]), (15, [14]), (17, [15, 0]), (19, [15, 1, 0]),
        };
        foreach (var (field, path) in columns)
        {
            var nested = TypedSchema.Fields.SelectMany(Walk).Single(f => f.Id == field);
            var column = new ThetaSketchColumn(nested, path);
            column.Add(sliced);
            Assert.True(expected[field].AsSpan().SequenceEqual(column.Result().ToByteArray()), $"field {field}");
        }

        static IEnumerable<NestedField> Walk(NestedField f) =>
            f.Type is StructType st ? st.Fields.SelectMany(Walk).Prepend(f) : [f];
    }

    [Fact]
    public async Task NamedColumns_AreSketchedInTheOrderGiven_NestedOnesThroughStructs_AndARepeatOnce()
    {
        var (table, rows) = await CreateTypedAsync(3);
        var expected = ExpectedSketches(rows);

        var result = await table.ComputeTableStatisticsAsync(["st.inner.x", "l", "st.n", "l"], retry: Retry);

        Assert.Equal([19, 3, 17], result.StatisticsFile!.BlobMetadata.Select(b => b.Fields[0]));
        var sketches = await table.ReadTableStatisticsAsync();
        Assert.All(sketches, s => Assert.Equal(expected[s.FieldId], s.Sketch.ToByteArray()));
        // Rows under a null struct are not counted, whatever values sit beneath it.
        Assert.Equal(3, sketches.Single(s => s.FieldId == 17).Ndv);
        Assert.Equal(6, sketches.Single(s => s.FieldId == 19).Ndv);
    }

    [Fact]
    public async Task ColumnsThatCannotBeSketched_AreRefusedAsJavaRefusesThem()
    {
        var (table, _) = await CreateTypedAsync(3);
        var action = () => new ComputeTableStatistics(Resolver);

        // The message's parameter suffix is the runtime's.
        Assert.StartsWith("Columns cannot be null/empty", Assert.Throws<ArgumentException>(() => action().Columns()).Message);
        var missing = await Assert.ThrowsAsync<ArgumentException>(() => action().Columns("nope").ExecuteAsync(_catalog, _id));
        Assert.StartsWith("Can't find column nope in table {", missing.Message);
        var nested = await Assert.ThrowsAsync<ArgumentException>(() => action().Columns("st").ExecuteAsync(_catalog, _id));
        Assert.StartsWith("Can't compute stats on non-primitive type column: st (", nested.Message);
        await Assert.ThrowsAsync<NotSupportedException>(() => action().Columns("arr.element").ExecuteAsync(_catalog, _id));
        // Case-sensitive, as Java's findField.
        await Assert.ThrowsAsync<ArgumentException>(() => action().Columns("L").ExecuteAsync(_catalog, _id));
        Assert.Null((await MetadataAsync()).Statistics);
        Assert.Empty(StatisticsFilesOnDisk(await MetadataAsync()));
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task OnlyTheSnapshotsLiveRows_AreCounted(int formatVersion)
    {
        var table = await CreateAsync(formatVersion);
        var mode = formatVersion >= 3 ? RowDeleteMode.DeletionVector : RowDeleteMode.CopyOnWrite;
        await table.DeleteAsync(IcebergExpressions.LessThan("id", 4L), mode, retry: Retry);
        // ids 4..6 are left, with v = v1, v2, v0.
        await table.ComputeTableStatisticsAsync(retry: Retry);

        var sketches = await table.ReadTableStatisticsAsync();
        Assert.Equal([3L, 3L], sketches.Select(s => s.Ndv));
        Assert.Equal(Expected([Long(4), Long(5), Long(6)]), sketches[0].Sketch.ToByteArray());
    }

    [Fact]
    public async Task TheFile_IsPuffinWithZstdBlobs_NamedForItsSnapshot_InTheMetadataDirectory()
    {
        var table = await CreateAsync(3);

        var result = await table.ComputeTableStatisticsAsync(retry: Retry);

        var file = result.StatisticsFile!;
        string local = new Uri(file.StatisticsPath).LocalPath;
        Assert.Equal(MetadataDirectory(result.Table.Metadata), Path.GetDirectoryName(local));
        Assert.Matches($"^{file.SnapshotId}-[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}\\.stats$", Path.GetFileName(local));
        Assert.Equal(new FileInfo(local).Length, file.FileSizeInBytes);

        await using var reader = new PuffinReader(await new LocalTableFileSystem(Path.GetDirectoryName(local)!).OpenReadAsync(Path.GetFileName(local)));
        var footer = await reader.ReadFileMetadataAsync();
        Assert.Equal(file.FileFooterSizeInBytes, footer.FooterSize);
        Assert.StartsWith("EngineeredWood ", footer.Properties["created-by"]);
        Assert.All(footer.Blobs, b => Assert.Equal("zstd", b.CompressionCodec));
        Assert.Equal(file.BlobMetadata.Select(b => b.Properties!["ndv"]), footer.Blobs.Select(b => b.Properties["ndv"]));
    }

    [Fact]
    public async Task ManyDistinctValues_AreEstimated_AsJavaEstimatesThem()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var table = new IcebergTable(_catalog, _id, Resolver);
        await table.AppendAsync([RowLevelRows.Batch(Enumerable.Range(0, 50_000).Select(i => ((long)i, (string?)("v" + i % 10), (int?)null)))]);

        await table.ComputeTableStatisticsAsync(["id"], retry: Retry);

        var sketch = Assert.Single(await table.ReadTableStatisticsAsync());
        Assert.True(sketch.Sketch.IsEstimationMode);
        Assert.InRange(sketch.Ndv, 50_000 * 0.97, 50_000 * 1.03);
        // One file is one task: the sketch is Spark's for the same rows, bar the sampling-probability bytes.
        Assert.Equal(Expected(Enumerable.Range(0, 50_000).Select(i => Long(i))), sketch.Sketch.ToByteArray());
    }

    [Fact]
    public async Task AnEmptySnapshot_GetsEmptySketches()
    {
        var table = await CreateAsync(3, files: 1);
        await table.DeleteAsync(IcebergExpressions.AlwaysTrue(), RowDeleteMode.DeletionVector, retry: Retry);

        await table.ComputeTableStatisticsAsync(retry: Retry);

        var sketches = await table.ReadTableStatisticsAsync();
        Assert.Equal([0L, 0L], sketches.Select(s => s.Ndv));
        Assert.All(sketches, s => Assert.True(s.Sketch.IsEmpty));
    }

    [Fact]
    public async Task AnOlderSnapshot_IsSketchedWithItsOwnSchemaAndRows_AndARecomputeReplacesItsFile()
    {
        var table = await CreateAsync(3);
        var md = await MetadataAsync();
        long first = md.Snapshots.OrderBy(s => s.SequenceNumber).First().SnapshotId;
        var loaded = await _catalog.LoadTableAsync(_id);
        await _catalog.CommitTableAsync(loaded, new SchemaUpdate(loaded.Metadata).AddColumn("later", IcebergType.Int).Apply());

        var old = await new ComputeTableStatistics(Resolver).Snapshot(first).ExecuteAsync(_catalog, _id, Retry);
        // The first snapshot holds ids 1 and 2, with v = v1, v2.
        Assert.Equal([2L, 2L], (await table.ReadTableStatisticsAsync(first)).Select(s => s.Ndv));
        Assert.Equal(2, old.StatisticsFile!.BlobMetadata.Count);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            new ComputeTableStatistics(Resolver).Snapshot(first).Columns("later").ExecuteAsync(_catalog, _id, Retry));

        var again = await new ComputeTableStatistics(Resolver).Snapshot(first).Columns("v").ExecuteAsync(_catalog, _id, Retry);
        var after = await MetadataAsync();
        Assert.Equal(again.StatisticsFile!.StatisticsPath, Assert.Single(after.Statistics!).StatisticsPath);
        // The file it replaced is left on disk.
        Assert.Equal(2, StatisticsFilesOnDisk(after).Count);
        Assert.Empty(await table.ReadTableStatisticsAsync());
    }

    [Fact]
    public async Task NothingIsComputed_ForATableWithoutSnapshots_AndAnUnknownSnapshotIsRefused()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var before = await MetadataAsync();

        var result = await new ComputeTableStatistics(Resolver).ExecuteAsync(_catalog, _id);

        Assert.Null(result.StatisticsFile);
        Assert.Equal(before.MetadataLog.Count, (await MetadataAsync()).MetadataLog.Count);
        Assert.Null((await MetadataAsync()).Statistics);
        Assert.Empty(await TableStatisticsFiles.ReadAsync(before, Resolver));
        var e = await Assert.ThrowsAsync<ArgumentException>(() =>
            new ComputeTableStatistics(Resolver).Snapshot(42).ExecuteAsync(_catalog, _id));
        Assert.Equal("Snapshot not found: 42", e.Message);
        await Assert.ThrowsAsync<ArgumentException>(() => TableStatisticsFiles.ReadAsync(before, Resolver, 42));
    }

    [Fact]
    public async Task ARivalCommit_IsRetriedPast()
    {
        await CreateAsync(3);
        long snapshot = (await MetadataAsync()).CurrentSnapshotId!.Value;
        var racing = new RaceOnCommitCatalog(_catalog, commit: 1, async inner =>
            await new IcebergTable(inner, _id, Resolver).AppendAsync([RowLevelRows.Batch([(100, "x", null)])]));

        var result = await new ComputeTableStatistics(Resolver).ExecuteAsync(racing, _id, Retry);

        var md = await MetadataAsync();
        Assert.NotEqual(snapshot, md.CurrentSnapshotId);
        Assert.Equal(result.StatisticsFile!.StatisticsPath, Assert.Single(md.Statistics!).StatisticsPath);
        Assert.Equal(6, (await TableStatisticsFiles.ReadAsync(md, Resolver, snapshot))[0].Ndv);
    }

    [Fact]
    public async Task ASnapshotExpiredBeforeItsFileIsRegistered_IsRefused_AndTheFileDeleted()
    {
        await CreateAsync(3);
        long oldest = (await MetadataAsync()).Snapshots.OrderBy(s => s.SequenceNumber).First().SnapshotId;
        var racing = new RaceOnCommitCatalog(_catalog, commit: 1, async inner =>
            await new ExpireSnapshots(Resolver).ExpireSnapshotId(oldest).CommitAsync(inner, _id));

        var e = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new ComputeTableStatistics(Resolver).Snapshot(oldest).ExecuteAsync(racing, _id, Retry));

        Assert.Contains($"snapshot {oldest}", e.Message);
        var after = await MetadataAsync();
        Assert.Null(after.Statistics);
        Assert.Empty(StatisticsFilesOnDisk(after));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailedRegistration_DeletesTheFile(bool dropped)
    {
        await CreateAsync(3);
        var failing = new FailingCatalog(_catalog, dropped
            ? new NoSuchTableException(_id)
            : new CommitFailedException("the commit lost a race"));

        await Assert.ThrowsAsync(dropped ? typeof(NoSuchTableException) : typeof(CommitFailedException), () =>
            new ComputeTableStatistics(Resolver).ExecuteAsync(failing, _id, NoRetry));

        var md = await MetadataAsync();
        Assert.Null(md.Statistics);
        Assert.Empty(StatisticsFilesOnDisk(md));
    }

    [Fact]
    public async Task ATableReCreatedWhileItsStatisticsWereComputed_IsRefused_AndTheFileDeleted()
    {
        await CreateAsync(3, files: 1);
        long snapshot = (await MetadataAsync()).CurrentSnapshotId!.Value;
        // Before the registration's first load, the name comes to hold another table, with a snapshot of the same id.
        var racing = new RaceOnLoadCatalog(_catalog, load: 2, async inner =>
        {
            await inner.DropTableAsync(_id);
            var created = await inner.CreateTableAsync(_id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned,
                properties: TestCatalogs.FormatVersion(3));
            IReadOnlyList<DataFile> files;
            await using (var writer = new IcebergDataFileWriter(created.Metadata, Resolver))
            {
                await writer.WriteAsync(RowLevelRows.Batch([(7, "x", null)]));
                files = await writer.CompleteAsync();
            }
            var append = new AppendFiles(Resolver).BasedOn(created.Metadata).UseSnapshotId(snapshot);
            foreach (var f in files)
                append.AppendFile(f);
            await append.CommitAsync(inner, _id);
        });

        var e = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new ComputeTableStatistics(Resolver).ExecuteAsync(racing, _id, Retry));

        Assert.Contains("dropped and re-created", e.Message);
        var after = await MetadataAsync();
        Assert.Equal(snapshot, after.CurrentSnapshotId);
        Assert.Null(after.Statistics);
        Assert.Empty(StatisticsFilesOnDisk(after));
    }

    [Fact]
    public async Task ACancellationBeforeTheCommitCall_DeletesTheFile()
    {
        await CreateAsync(3);
        var cancelling = new RaceOnLoadCatalog(_catalog, load: 2, _ => throw new OperationCanceledException());

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            new ComputeTableStatistics(Resolver).ExecuteAsync(cancelling, _id, Retry));

        var md = await MetadataAsync();
        Assert.Null(md.Statistics);
        Assert.Empty(StatisticsFilesOnDisk(md));
    }

    [Fact]
    public async Task ACommitWhoseOutcomeIsUnknown_KeepsTheFile()
    {
        await CreateAsync(3);
        var failing = new FailingCatalog(_catalog, new CommitStateUnknownException(_id, "the request timed out"));

        await Assert.ThrowsAsync<CommitStateUnknownException>(() =>
            new ComputeTableStatistics(Resolver).ExecuteAsync(failing, _id, NoRetry));

        Assert.Single(StatisticsFilesOnDisk(await MetadataAsync()));
    }

    [Fact]
    public async Task AnExactName_IsFoundBeforeAPathIntoAListOfTheSamePrefix()
    {
        // A top-level column named "arr.metric" after a list "arr": the name is the column's, whatever the order.
        var schema = new Schema(0,
        [
            new NestedField(1, "arr", new ListType(3, IcebergType.Int, false), false),
            new NestedField(2, "arr.metric", IcebergType.Long, false),
        ]);
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var arrow = IcebergArrowSchema.ToArrowSchema(schema);
        var lists = new ListArray.Builder(new A.Int32Type());
        var metric = new Int64Array.Builder();
        for (int i = 0; i < 4; i++)
        {
            lists.AppendNull();
            metric.Append(i % 3);
        }
        var built = lists.Build();
        var list = new ListArray(arrow.FieldsList[0].DataType, built.Length, built.ValueOffsetsBuffer, built.Values,
            built.NullBitmapBuffer, built.NullCount);
        var table = new IcebergTable(_catalog, _id, Resolver);
        await table.AppendAsync([new RecordBatch(arrow, [list, metric.Build()], 4)]);

        await table.ComputeTableStatisticsAsync(["arr.metric"], retry: Retry);

        var sketch = Assert.Single(await table.ReadTableStatisticsAsync());
        Assert.Equal((2, 3L), (sketch.FieldId, sketch.Ndv));
        await Assert.ThrowsAsync<NotSupportedException>(() => table.ComputeTableStatisticsAsync(["arr.element"]));
    }

    [Fact]
    public async Task ExpiringASnapshot_DeletesItsStatisticsFile()
    {
        var table = await CreateAsync(3);
        long oldest = (await MetadataAsync()).Snapshots.OrderBy(s => s.SequenceNumber).First().SnapshotId;
        var old = await new ComputeTableStatistics(Resolver).Snapshot(oldest).ExecuteAsync(_catalog, _id, Retry);
        var current = await table.ComputeTableStatisticsAsync(retry: Retry);

        await new ExpireSnapshots(Resolver).ExpireSnapshotId(oldest).CommitAsync(_catalog, _id);

        var after = await MetadataAsync();
        Assert.Equal(current.StatisticsFile!.StatisticsPath, Assert.Single(after.Statistics!).StatisticsPath);
        Assert.False(File.Exists(new Uri(old.StatisticsFile!.StatisticsPath).LocalPath));
    }

    [Fact]
    public async Task TheFileSystemTablesOverload_ComputesAndRegisters()
    {
        var tables = new FileSystemTables(Resolver);
        string location = StorageLocation.Parse(new Uri(_warehouse).AbsoluteUri).Combine("fs-table").ToString();
        await tables.CreateTableAsync(location, RowLevelRows.Schema(), PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        var loaded = await tables.LoadTableAsync(location);
        IReadOnlyList<DataFile> files;
        await using (var writer = new IcebergDataFileWriter(loaded.Metadata, Resolver))
        {
            await writer.WriteAsync(RowLevelRows.Batch([(1, "a", null), (2, "a", null)]));
            files = await writer.CompleteAsync();
        }
        var append = new AppendFiles(Resolver).BasedOn(loaded.Metadata);
        foreach (var f in files)
            append.AppendFile(f);
        await append.CommitAsync(tables, location);

        var result = await new ComputeTableStatistics(Resolver).ExecuteAsync(tables, location, Retry);

        var md = (await tables.LoadTableAsync(location)).Metadata;
        Assert.Equal(result.StatisticsFile!.StatisticsPath, Assert.Single(md.Statistics!).StatisticsPath);
        Assert.Equal([2L, 1L], (await TableStatisticsFiles.ReadAsync(md, Resolver)).Select(s => s.Ndv));
    }

    [Fact]
    public async Task UpdateStatistics_ReplacesInPlace_AppliesSetsBeforeRemovals_AndLeavesAnUnchangedTableAlone()
    {
        await CreateAsync(3);
        var md = await MetadataAsync();
        var ids = md.Snapshots.OrderBy(s => s.SequenceNumber).Select(s => s.SnapshotId).ToList();
        StatisticsFile File(long snapshot, string name) => new(snapshot, name, 1, 1, []);

        var set = new UpdateStatistics(md).Set(File(ids[0], "a")).Set(File(ids[1], "b")).Apply();
        Assert.Equal(["a", "b"], set.Statistics!.Select(f => f.StatisticsPath));
        var replaced = new UpdateStatistics(set).Set(File(ids[0], "c")).Apply();
        Assert.Equal(["c", "b"], replaced.Statistics!.Select(f => f.StatisticsPath));
        var both = new UpdateStatistics(replaced).Set(File(ids[1], "d")).Remove(ids[1]).Apply();
        Assert.Equal(["c"], both.Statistics!.Select(f => f.StatisticsPath));
        Assert.Null(new UpdateStatistics(both).Remove(ids[0]).Apply().Statistics);
        Assert.Same(md, new UpdateStatistics(md).Remove(ids[2]).Apply());
    }

    [Fact]
    public async Task UpdateStatistics_LeavesTheTableAlone_WhenSetAnEqualFileBuiltElsewhere()
    {
        await CreateAsync(3, files: 1);
        var md = await MetadataAsync();
        long id = md.CurrentSnapshotId!.Value;
        StatisticsFile File(string ndv, bool reversed)
        {
            var properties = reversed
                ? new Dictionary<string, string> { ["z"] = "1", ["ndv"] = ndv }
                : new Dictionary<string, string> { ["ndv"] = ndv, ["z"] = "1" };
            return new StatisticsFile(id, "s.stats", 10, 5,
                [new BlobMetadata("apache-datasketches-theta-v1", id, 1, new List<int> { 1 }, properties)]);
        }
        var set = new UpdateStatistics(md).Set(File("3", reversed: false)).Apply();

        // Its own lists and its properties in another order: the same file.
        Assert.Same(set, new UpdateStatistics(set).Set(File("3", reversed: true)).Apply());
        var changed = new UpdateStatistics(set).Set(File("4", reversed: false)).Apply();
        Assert.NotSame(set, changed);
        Assert.Equal("4", Assert.Single(changed.Statistics!).BlobMetadata[0].Properties!["ndv"]);
    }

    [Theory]
    [InlineData("0", "00")]
    [InlineData("-1", "FF")]
    [InlineData("127", "7F")]
    [InlineData("128", "0080")]
    [InlineData("-128", "80")]
    [InlineData("-129", "FF7F")]
    [InlineData("12801", "3201")]
    [InlineData("-170141183460469231731687303715884105728", "80000000000000000000000000000000")]
    [InlineData("170141183460469231731687303715884105727", "7FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF")]
    public void ADecimal_IsFedItsMinimalBigEndianUnscaledBytes(string unscaled, string hex)
    {
        Span<byte> scratch = stackalloc byte[36];
        var bytes = ThetaSketchColumn.UnscaledBigEndian(Int128Bytes(BigInteger.Parse(unscaled)), scratch);
        Assert.Equal(hex, BitConverter.ToString(bytes.ToArray()).Replace("-", ""));
        Assert.Equal(Unscaled(BigInteger.Parse(unscaled)), bytes.ToArray());
    }

    /// <summary>Builds a fixed-width binary array.</summary>
    private sealed class FixedBuilder(int width)
    {
        private readonly List<byte[]?> _values = [];

        public void Append(byte[] value) => _values.Add(value);

        public void AppendNull() => _values.Add(null);

        public FixedSizeBinaryArray Build()
        {
            var validity = new ArrowBuffer.BitmapBuilder();
            var data = new byte[_values.Count * width];
            for (int i = 0; i < _values.Count; i++)
            {
                validity.Append(_values[i] is not null);
                _values[i]?.CopyTo(data, i * width);
            }
            return new FixedSizeBinaryArray(new ArrayData(
                new A.FixedSizeBinaryType(width), _values.Count, _values.Count(v => v is null), 0,
                [validity.Build(), new ArrowBuffer(data)]));
        }
    }

    private sealed class RaceOnCommitCatalog(ICatalog inner, int commit, Func<ICatalog, Task> rival)
        : ValidatingCatalog(inner, null)
    {
        private int _commits;

        public override async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        {
            if (++_commits == commit)
                await rival(Inner);
            return await Inner.CommitTableAsync(baseTable, newMetadata, ct);
        }
    }

    /// <summary>Runs <paramref name="rival"/> (which may throw) before the <paramref name="load"/>th load of the table.</summary>
    private sealed class RaceOnLoadCatalog(ICatalog inner, int load, Func<ICatalog, Task> rival) : ValidatingCatalog(inner, null)
    {
        private int _loads;

        public override async Task<Table> LoadTableAsync(TableIdentifier identifier, CancellationToken ct = default)
        {
            if (++_loads == load)
                await rival(Inner);
            return await Inner.LoadTableAsync(identifier, ct);
        }
    }

    private sealed class FailingCatalog(ICatalog inner, Exception failure) : ValidatingCatalog(inner, null)
    {
        public override Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
            throw failure;
    }
}
