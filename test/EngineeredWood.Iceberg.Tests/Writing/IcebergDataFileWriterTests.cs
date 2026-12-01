// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Expressions;
using System.Text.Json;
using Apache.Arrow;
using EngineeredWood.Compression;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Writing;

public sealed class IcebergDataFileWriterTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "ew-icewrite-" + Guid.NewGuid().ToString("N").Substring(0, 8));
    private readonly StorageResolver _resolver;
    private readonly string _location;

    public IcebergDataFileWriterTests()
    {
        Directory.CreateDirectory(_root);
        _resolver = TestResolvers.For(new LocalTableFileSystem(_root));
        _location = StorageLocation.Parse(_root).Combine("t").ToString();
    }

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    private TableMetadata Table(
        Schema? schema = null, PartitionSpec? spec = null, Dictionary<string, string>? properties = null,
        int formatVersion = 2, SortOrder? sortOrder = null) =>
        TableMetadata.Create(schema ?? WriterRows.Schema(), spec, sortOrder, _location, properties, formatVersion);

    private async Task<IReadOnlyList<DataFile>> WriteAsync(TableMetadata table, params RecordBatch[] batches)
    {
        await using var writer = new IcebergDataFileWriter(table, _resolver);
        foreach (var batch in batches)
            await writer.WriteAsync(batch);
        return await writer.CompleteAsync();
    }

    private async Task<List<RecordBatch>> ReadTableAsync(TableMetadata table)
    {
        var plan = await new TableScan(table, _resolver).PlanFilesAsync();
        var batches = new List<RecordBatch>();
        await foreach (var batch in new IcebergTableReader(table, _resolver).ReadAsync(plan))
            batches.Add(batch);
        return batches;
    }

    private async Task<Parquet.Metadata.FileMetaData> FooterAsync(DataFile file)
    {
        var fs = new LocationFileSystem(_resolver);
        using var reader = new ParquetFileReader(await fs.OpenReadAsync(file.FilePath), ownsFile: true);
        return await reader.ReadMetadataAsync();
    }

    private static Field Named(string name, A.IArrowType type, bool nullable = true, int? id = null) =>
        new(name, type, nullable, id is int i ? [new KeyValuePair<string, string>("PARQUET:field_id", i.ToString())] : null);

    private static RecordBatch Batch(params (Field Field, IArrowArray Array)[] columns)
    {
        var schema = new Apache.Arrow.Schema.Builder();
        foreach (var (field, _) in columns)
            schema.Field(field);
        return new RecordBatch(schema.Build(), columns.Select(c => c.Array), columns.Length == 0 ? 0 : columns[0].Array.Length);
    }

    private static Int64Array Longs(params long[] values) => new Int64Array.Builder().AppendRange(values).Build();

    private static StringArray Strings(params string?[] values)
    {
        var builder = new StringArray.Builder();
        foreach (var v in values)
        {
            if (v is null) builder.AppendNull();
            else builder.Append(v);
        }

        return builder.Build();
    }

    // ── Round trip ──

    /// <summary>
    /// Booleans are written PLAIN, as Iceberg Java writes them: Java's vectorized reader, which Spark uses for Iceberg
    /// tables, refuses RLE booleans ("Cannot support vectorized reads for column ... with encoding RLE").
    /// </summary>
    [Fact]
    public async Task BooleansAreWrittenPlain()
    {
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "req", IcebergType.Boolean, true),
            new NestedField(3, "opt", IcebergType.Boolean, false),
        ]);
        var table = Table(schema);
        var req = new BooleanArray.Builder();
        var opt = new BooleanArray.Builder();
        for (int i = 0; i < 100; i++)
        {
            req.Append(i < 60);
            if (i % 5 == 0) opt.AppendNull(); else opt.Append(i % 2 == 0);
        }

        var file = Assert.Single(await WriteAsync(table, Batch(
            (Named("id", A.Int64Type.Default, false), Longs(Enumerable.Range(0, 100).Select(i => (long)i).ToArray())),
            (Named("req", A.BooleanType.Default, false), req.Build()),
            (Named("opt", A.BooleanType.Default), opt.Build()))));

        var footer = await FooterAsync(file);
        foreach (var column in footer.RowGroups[0].Columns.Skip(1))
        {
            var dataPages = column.MetaData!.EncodingStats!
                .Where(e => e.PageType is Parquet.PageType.DataPage or Parquet.PageType.DataPageV2).ToList();
            Assert.NotEmpty(dataPages);
            Assert.All(dataPages, e => Assert.Equal(Parquet.Encoding.Plain, e.Encoding));
        }

        var rows = await ReadTableAsync(await new TestTableOps(_resolver).AppendFilesAsync(table, [file]));
        var batch = Assert.Single(rows);
        Assert.Equal(60, Enumerable.Range(0, 100).Count(i => ((BooleanArray)batch.Column(1)).GetValue(i) == true));
        Assert.Equal(20, batch.Column(2).NullCount);
    }

    [Fact]
    public async Task WrittenRowsReadBackThroughTheTable()
    {
        var table = Table();
        var files = await WriteAsync(table, WriterRows.Batch(0, 40, nans: true), WriterRows.Batch(40, 25, nans: true));
        var file = Assert.Single(files);
        Assert.Equal(65, file.RecordCount);
        Assert.Equal(FileContent.Data, file.Content);
        Assert.Null(file.Partition);
        Assert.Null(file.SortOrderId);
        Assert.StartsWith(_location + "/data/00000-0-", file.FilePath, StringComparison.Ordinal);
        Assert.EndsWith("-00001.parquet", file.FilePath, StringComparison.Ordinal);
        Assert.Equal(new FileInfo(TestResolvers.LocalPath(file.FilePath)).Length, file.FileSizeInBytes);

        var committed = await new TestTableOps(_resolver).AppendFilesAsync(table, files);
        var rows = await ReadTableAsync(committed);
        var ids = rows.SelectMany(b => ((Int64Array)b.Column(0)).Values.ToArray()).ToList();
        Assert.Equal(Enumerable.Range(0, 65).Select(i => (long)i), ids);

        var expected = WriterRows.Batch(0, 65, nans: true);
        var actual = rows.Count == 1 ? rows[0] : throw new InvalidOperationException("one batch expected");
        for (int c = 1; c < expected.ColumnCount; c++)
        {
            for (int r = 0; r < 65; r++)
                Assert.Equal(expected.Column(c).IsNull(r), actual.Column(c).IsNull(r));
        }

        Assert.Equal(((StringArray)expected.Column(1)).GetString(5), ((StringArray)actual.Column(1)).GetString(5));
        Assert.Equal(((Decimal128Array)expected.Column(4)).GetSqlDecimal(9), ((Decimal128Array)actual.Column(4)).GetSqlDecimal(9));
        Assert.Equal(((TimestampArray)expected.Column(3)).GetValue(11), ((TimestampArray)actual.Column(3)).GetValue(11));
        var st = (StructArray)actual.Column(6);
        Assert.Equal(36, ((Int32Array)st.Fields[0]).GetValue(12));
        Assert.Equal("b0", ((StringArray)st.Fields[1]).GetString(12));
    }

    [Fact]
    public async Task TheFileCarriesEveryFieldIdAndJavasListAndMapNames()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "ls", new ListType(3, IcebergType.Int, false), false),
            new NestedField(4, "mp", new MapType(5, IcebergType.String, 6, IcebergType.Int, false), false),
        ]);
        var listType = new A.ListType(new Field("item", A.Int32Type.Default, true));
        var values = new ListArray.Builder(A.Int32Type.Default);
        var ints = (Int32Array.Builder)values.ValueBuilder;
        values.Append(); ints.Append(1); ints.Append(2);
        values.AppendNull();
        var mapType = new A.MapType(A.StringType.Default, A.Int32Type.Default);
        var map = new MapArray.Builder(mapType);
        var keys = (StringArray.Builder)map.KeyBuilder;
        var mapValues = (Int32Array.Builder)map.ValueBuilder;
        map.Append(); keys.Append("k"); mapValues.Append(7);
        map.Append();

        var file = Assert.Single(await WriteAsync(Table(schema), Batch(
            (Named("id", A.Int64Type.Default, false), Longs(1, 2)),
            (Named("ls", listType), values.Build()),
            (Named("mp", mapType), map.Build()))));

        var footer = await FooterAsync(file);
        Assert.Equal(
            new[] { "schema:", "id:1", "ls:2", "list:", "element:3", "mp:4", "key_value:", "key:5", "value:6" },
            footer.Schema.Select(e => $"{e.Name}:{e.FieldId}"));
        // A column in a list or a map has its size, and no counts or bounds.
        Assert.Equal(new[] { 1, 3, 5, 6 }, file.ColumnSizes!.Keys.OrderBy(k => k));
        Assert.Equal(new[] { 1 }, file.ValueCounts!.Keys);
        Assert.Equal(new[] { 1 }, file.LowerBounds!.Keys);
    }

    // ── Schema ──

    [Fact]
    public async Task ColumnsMatchByFieldIdThenByNameInAnyOrder()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "s", IcebergType.String, false),
        ]);
        // s by its id under another name, ahead of id by name.
        var file = Assert.Single(await WriteAsync(Table(schema), Batch(
            (Named("renamed", A.StringType.Default, id: 2), Strings("a", "b")),
            (Named("id", A.Int64Type.Default, false), Longs(10, 20)))));

        var committed = await new TestTableOps(_resolver).AppendFilesAsync(Table(schema), [file]);
        var batch = Assert.Single(await ReadTableAsync(committed));
        Assert.Equal(new[] { 10L, 20L }, ((Int64Array)batch.Column(0)).Values.ToArray());
        Assert.Equal("b", ((StringArray)batch.Column(1)).GetString(1));
    }

    [Fact]
    public async Task AMissingFieldIsItsWriteDefaultElseNull()
    {
        using var defaultJson = JsonDocument.Parse("\"fallback\"");
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "s", IcebergType.String, false),
            new NestedField(3, "w", IcebergType.String, true, WriteDefault: defaultJson.RootElement.Clone()),
        ]);
        var file = Assert.Single(await WriteAsync(Table(schema), Batch((Named("id", A.Int64Type.Default, false), Longs(1, 2)))));

        var committed = await new TestTableOps(_resolver).AppendFilesAsync(Table(schema), [file]);
        var batch = Assert.Single(await ReadTableAsync(committed));
        Assert.Equal(2, batch.Column(1).NullCount);
        Assert.Equal("fallback", ((StringArray)batch.Column(2)).GetString(1));
        Assert.Equal(2, file.NullValueCounts![2]);
        Assert.Equal(0, file.NullValueCounts[3]);
    }

    public static TheoryData<string> RefusedBatches => ["missing required", "null in required", "unknown column", "row id",
        "wrong type", "two for one field", "id not in schema", "null in required struct field"];

    [Theory]
    [MemberData(nameof(RefusedBatches))]
    public async Task ABatchThatDoesNotFitIsRefusedAndTheWriterStaysUsable(string kind)
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "s", IcebergType.String, false),
            new NestedField(3, "st", new StructType([new NestedField(4, "a", IcebergType.Int, true)]), false),
        ]);
        var id = (Named("id", A.Int64Type.Default, false), (IArrowArray)Longs(1, 2));
        RecordBatch batch = kind switch
        {
            "missing required" => Batch((Named("s", A.StringType.Default), Strings("a", "b"))),
            "null in required" => Batch((Named("id", A.Int64Type.Default), new Int64Array.Builder().Append(1).AppendNull().Build())),
            "unknown column" => Batch(id, (Named("nope", A.StringType.Default), Strings("a", "b"))),
            "row id" => Batch(id, (Named("_row_id", A.Int64Type.Default), Longs(5, 6))),
            "wrong type" => Batch((Named("id", A.Int32Type.Default, false), new Int32Array.Builder().Append(1).Append(2).Build())),
            "two for one field" => Batch(id, (Named("other", A.Int64Type.Default, false, id: 1), Longs(3, 4))),
            "id not in schema" => Batch(id, (Named("x", A.StringType.Default, id: 99), Strings("a", "b"))),
            _ => Batch(id, (Named("st", new A.StructType([new Field("a", A.Int32Type.Default, true)])),
                new StructArray(new A.StructType([new Field("a", A.Int32Type.Default, true)]), 2,
                    [new Int32Array.Builder().Append(1).AppendNull().Build()], ArrowBuffer.Empty, 0))),
        };

        await using var writer = new IcebergDataFileWriter(Table(schema), _resolver);
        var e = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(batch).AsTask());
        if (kind == "row id")
            Assert.Contains("lineage", e.Message, StringComparison.Ordinal);

        await writer.WriteAsync(Batch(id));
        Assert.Equal(2, Assert.Single(await writer.CompleteAsync()).RecordCount);
    }

    [Fact]
    public async Task AStructFieldCanBeRequiredUnderANullStruct()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(3, "st", new StructType([new NestedField(4, "a", IcebergType.Int, true)]), false),
        ]);
        var structType = new A.StructType([new Field("a", A.Int32Type.Default, true)]);
        var validity = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build();
        var st = new StructArray(structType, 2, [new Int32Array.Builder().Append(1).AppendNull().Build()], validity, 1);

        var file = Assert.Single(await WriteAsync(Table(schema), Batch(
            (Named("id", A.Int64Type.Default, false), Longs(1, 2)), (Named("st", structType), st))));
        Assert.Equal(2, file.RecordCount);
    }

    [Fact]
    public void AVariantColumnIsNotWrittenYet()
    {
        var schema = new Schema(0, [new NestedField(1, "v", IcebergType.Variant, false)]);
        Assert.Throws<NotSupportedException>(() => new IcebergDataFileWriter(Table(schema, formatVersion: 3), _resolver));
    }

    // ── Partitions ──

    [Fact]
    public async Task EachRowGoesToItsPartitionsDirectory()
    {
        var spec = new PartitionSpec(0,
        [
            new PartitionField(2, 1000, "s first", Transform.Truncate(1)),
            new PartitionField(4, 1001, "ts_day", Transform.Day),
        ]);
        var table = Table(spec: spec);
        var files = await WriteAsync(table, WriterRows.Batch(0, 30));

        int rows = 0;
        foreach (var file in files)
        {
            var values = file.Partition!.Values;
            Assert.Equal(new[] { 1000, 1001 }, values.Select(v => v.FieldId));
            string expectedDirectory = "s+first=" + (values[0].Value is string s ? s : "null") + "/ts_day=" +
                (values[1].Value is int day ? new DateTime(1970, 1, 1).AddDays(day).ToString("yyyy-MM-dd") : "null");
            Assert.StartsWith($"{_location}/data/{expectedDirectory}/00000-0-", file.FilePath, StringComparison.Ordinal);
            rows += (int)file.RecordCount;
        }

        Assert.Equal(30, rows);
        // Every seventh row is all nulls: their partition is (null, null).
        Assert.Contains(files, f => f.Partition!.Values.All(v => v.Value is null));

        var committed = await new TestTableOps(_resolver).AppendFilesAsync(table, files);
        var ids = (await ReadTableAsync(committed)).SelectMany(b => ((Int64Array)b.Column(0)).Values.ToArray()).OrderBy(i => i);
        Assert.Equal(Enumerable.Range(0, 30).Select(i => (long)i), ids);
    }

    [Fact]
    public void AnUnknownTransformIsRefused()
    {
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "z", new UnknownTransform("zorder"))]);
        Assert.Throws<NotSupportedException>(() => new IcebergDataFileWriter(Table(spec: spec), _resolver));
    }

    [Fact]
    public async Task AFileIsClosedOnceItReachesTheTargetSize()
    {
        var table = Table(properties: new()
        {
            ["write.target-file-size-bytes"] = "1",
            ["write.parquet.row-group-size-bytes"] = "1",
        });
        var files = await WriteAsync(table, WriterRows.Batch(0, 100));
        Assert.True(files.Count > 1, $"{files.Count} files");
        Assert.Equal(100, files.Sum(f => f.RecordCount));
        Assert.Equal(files.Count, files.Select(f => f.FilePath).Distinct().Count());
    }

    // ── Metrics ──

    [Fact]
    public async Task MetricsFollowTheTablesModes()
    {
        var table = Table(properties: new()
        {
            ["write.metadata.metrics.default"] = "truncate(4)",
            ["write.metadata.metrics.column.id"] = "none",
            ["write.metadata.metrics.column.d"] = "counts",
            ["write.metadata.metrics.column.st.b"] = "full",
            ["write.metadata.metrics.column.amount"] = "not a mode",
        });
        var file = Assert.Single(await WriteAsync(table, WriterRows.Batch(0, 30, nans: true)));

        // none: nothing, not even a size.
        Assert.False(file.ColumnSizes!.ContainsKey(1));
        Assert.False(file.ValueCounts!.ContainsKey(1));
        // counts: counts, no bounds.
        Assert.Equal(30, file.ValueCounts[3]);
        Assert.Equal(4, file.NullValueCounts![3]);
        Assert.False(file.LowerBounds!.ContainsKey(3));
        // truncate(4): "row-0 café ..." and "row-9" become "row-" and "row." (the last code point incremented).
        Assert.Equal("row-", System.Text.Encoding.UTF8.GetString(file.LowerBounds[2]));
        Assert.Equal("row.", System.Text.Encoding.UTF8.GetString(file.UpperBounds![2]));
        // full: untruncated. The struct's nulls are its fields' nulls.
        Assert.Equal("b0", System.Text.Encoding.UTF8.GetString(file.LowerBounds[9]));
        Assert.Equal(4, file.NullValueCounts[9]);
        // A mode that does not parse falls back to the default, as Java's does; a decimal is never truncated.
        Assert.Equal(EngineeredWood.Iceberg.Values.SingleValueBinary.UnscaledBigEndian(-30000), file.LowerBounds[5]);
        Assert.Equal(EngineeredWood.Iceberg.Values.SingleValueBinary.UnscaledBigEndian(6250), file.UpperBounds[5]);
        // A double's NaN count, its bounds leaving NaN out.
        Assert.Equal(4, file.NanValueCounts![6]);
        Assert.Equal(-29 * 0.75, BitConverter.ToDouble(file.LowerBounds[6], 0));
        Assert.Equal(-0.75, BitConverter.ToDouble(file.UpperBounds[6], 0));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PastTheInferredColumnLimitOnlyTheFirstColumnsAndSortedOnesGetMetrics(bool sourceIds)
    {
        // v3 may spell the one source as "source-ids": [6].
        var order = new SortOrder(1,
            [new SortField(6, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst, sourceIds ? [6] : null)]);
        var table = Table(
            properties: new() { ["write.metadata.metrics.max-inferred-column-defaults"] = "2" },
            sortOrder: order);
        var file = Assert.Single(await WriteAsync(table, WriterRows.Batch(0, 10)));

        // id and s, then score for the sort order; nothing for the rest.
        Assert.Equal(new[] { 1, 2, 6 }, file.ValueCounts!.Keys.OrderBy(k => k));
        Assert.Equal(new[] { 1, 2, 6 }, file.LowerBounds!.Keys.OrderBy(k => k));
    }

    [Fact]
    public async Task AFloatsZeroBoundsAreTheZerosWritten()
    {
        var schema = new Schema(0, [new NestedField(1, "f", IcebergType.Float, false)]);
        var floats = new FloatArray.Builder().Append(0.0f).Append(float.NaN).Append(0.0f).AppendNull().Build();
        var file = Assert.Single(await WriteAsync(Table(schema), Batch((Named("f", A.FloatType.Default), floats))));

        // +0.0 both ways, as Java records it: the Parquet footer would say -0.0 for the lower bound.
        Assert.Equal(new byte[] { 0, 0, 0, 0 }, file.LowerBounds![1]);
        Assert.Equal(new byte[] { 0, 0, 0, 0 }, file.UpperBounds![1]);
        Assert.Equal(1, file.NanValueCounts![1]);
        Assert.Equal(1, file.NullValueCounts![1]);
        Assert.Equal(4, file.ValueCounts![1]);

        // Both zeros: -0.0 below +0.0, as Java's Float.compare orders them.
        var mixed = new FloatArray.Builder().Append(0.0f).Append(-0.0f).Append(0.0f).Build();
        file = Assert.Single(await WriteAsync(Table(schema), Batch((Named("f", A.FloatType.Default), mixed))));
        Assert.Equal(new byte[] { 0, 0, 0, 0x80 }, file.LowerBounds![1]);
        Assert.Equal(new byte[] { 0, 0, 0, 0 }, file.UpperBounds![1]);
    }

    // ── Properties ──

    [Fact]
    public async Task TheParquetSettingsComeFromTheTablesProperties()
    {
        var file = Assert.Single(await WriteAsync(Table(), WriterRows.Batch(0, 5)));
        Assert.Equal(CompressionCodec.Zstd, (await FooterAsync(file)).RowGroups[0].Columns[0].MetaData!.Codec);

        var gzip = Assert.Single(await WriteAsync(Table(properties: new() { ["write.parquet.compression-codec"] = "gzip" }), WriterRows.Batch(0, 5)));
        Assert.Equal(CompressionCodec.Gzip, (await FooterAsync(gzip)).RowGroups[0].Columns[0].MetaData!.Codec);
    }

    [Theory]
    [InlineData("write.object-storage.enabled", "true", typeof(NotSupportedException))]
    [InlineData("write.parquet.compression-codec", "lzo", typeof(NotSupportedException))]
    [InlineData("write.target-file-size-bytes", "0", typeof(ArgumentException))]
    [InlineData("write.parquet.compression-level", "high", typeof(ArgumentException))]
    public void AWritePropertyItCannotHonourIsRefused(string key, string value, Type exception) =>
        Assert.Throws(exception, () => new IcebergDataFileWriter(Table(properties: new() { [key] = value }), _resolver));

    [Fact]
    public async Task FilesGoUnderTheDataPathProperty()
    {
        string elsewhere = StorageLocation.Parse(_root).Combine("elsewhere").ToString();
        var file = Assert.Single(await WriteAsync(Table(properties: new() { ["write.data.path"] = elsewhere + "/" }), WriterRows.Batch(0, 3)));
        Assert.StartsWith(elsewhere + "/00000-0-", file.FilePath, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AV1FileCarriesABlockSize()
    {
        var file = Assert.Single(await WriteAsync(Table(formatVersion: 1), WriterRows.Batch(0, 3)));
        Assert.Equal(64L * 1024 * 1024, file.BlockSizeInBytes);
        Assert.Null(Assert.Single(await WriteAsync(Table(), WriterRows.Batch(0, 3))).BlockSizeInBytes);
    }

    // ── Lifecycle ──

    [Fact]
    public async Task DisposingWithoutCompletingPublishesNoOpenFile()
    {
        await using (var writer = new IcebergDataFileWriter(Table(), _resolver))
            await writer.WriteAsync(WriterRows.Batch(0, 10));

        Assert.False(Directory.Exists(Path.Combine(_root, "t", "data"))
            && Directory.EnumerateFiles(Path.Combine(_root, "t", "data"), "*.parquet", SearchOption.AllDirectories).Any());
    }

    [Fact]
    public async Task ACompletedOrDisposedWriterRefusesMore()
    {
        var writer = new IcebergDataFileWriter(Table(), _resolver);
        await writer.WriteAsync(WriterRows.Batch(0, 3));
        await writer.CompleteAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => writer.WriteAsync(WriterRows.Batch(3, 3)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => writer.CompleteAsync().AsTask());
        await writer.DisposeAsync();
        await writer.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => writer.WriteAsync(WriterRows.Batch(3, 3)).AsTask());
    }

    [Fact]
    public async Task AFailedWriteFaultsTheWriter()
    {
        await using var writer = new IcebergDataFileWriter(Table(), _resolver);
        await writer.WriteAsync(WriterRows.Batch(0, 3));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.WriteAsync(WriterRows.Batch(3, 3), cancelled.Token).AsTask());
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => writer.CompleteAsync().AsTask());
        Assert.IsAssignableFrom<OperationCanceledException>(e.InnerException);
    }
}
