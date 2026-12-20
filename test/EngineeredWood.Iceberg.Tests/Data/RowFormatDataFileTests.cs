// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Avro;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Orc;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="IcebergTableReader"/> over Avro and ORC data files written here (#1241), for what the Spark corpus's
/// <c>avro_v3</c>, <c>orc_v3</c>, <c>avro_types</c> and <c>orc_types</c> do not hold: files without field ids, read
/// through the name mapping; Avro's time and timestamp_ns; a read of no column; and ORC's nanoseconds floored to
/// microseconds.
/// </summary>
public sealed class RowFormatDataFileTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"iceberg-rowformat-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;

    public RowFormatDataFileTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
        _resolver = new StorageResolver().Register(_fs);
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
    }

    [Fact]
    public async Task AnAvroFileReadsByIdWithItsTimeNanosecondTimestampAndIntKeyedMap()
    {
        // As Iceberg Java writes them: ids on the fields, and a map with int keys as an array of key-value records
        // annotated with the map logical type. The names differ from the table's, which matches by id.
        const string avroSchema = """
            {"type": "record", "name": "r", "fields": [
              {"name": "renamed", "type": "long", "field-id": 1},
              {"name": "t", "type": ["null", {"type": "long", "logicalType": "time-micros"}], "default": null, "field-id": 2},
              {"name": "n", "type": ["null", {"type": "long", "logicalType": "timestamp-nanos", "adjust-to-utc": false}],
               "default": null, "field-id": 3},
              {"name": "m", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k4_v5",
                "fields": [{"name": "key", "type": "int", "field-id": 4},
                           {"name": "value", "type": ["null", "string"], "default": null, "field-id": 5}]}}],
               "default": null, "field-id": 6}
            ]}
            """;
        var entry = new A.StructType([new Field("key", A.Int32Type.Default, false), new Field("value", A.StringType.Default, true)]);
        var keys = new Int32Array.Builder().AppendRange([7, 8, 9]).Build();
        var values = new StringArray.Builder().Append("seven").AppendNull().Append("nine").Build();
        var entries = new StructArray(entry, 3, [keys, values], ArrowBuffer.Empty, nullCount: 0);
        var offsets = new ArrowBuffer.Builder<int>().AppendRange([0, 2, 2, 3]).Build();
        var validity = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Append(true).Build();
        var maps = new ListArray(new A.ListType(new Field("item", entry, false)), 3, offsets, entries, validity, nullCount: 1);
        var batch = Batch(
            (new Field("renamed", A.Int64Type.Default, false), Longs(1, 2, 3)),
            (new Field("t", new A.Time64Type(A.TimeUnit.Microsecond), true),
                new Time64Array.Builder(new A.Time64Type(A.TimeUnit.Microsecond)).Append(1L).AppendNull().Append(86_399_999_999L).Build()),
            (new Field("n", new A.TimestampType(A.TimeUnit.Nanosecond, (string?)null), true),
                new TimestampArray.Builder(new A.TimestampType(A.TimeUnit.Nanosecond, (string?)null))
                    .Append(DateTimeOffset.FromUnixTimeMilliseconds(0)).AppendNull().AppendNull().Build()),
            (new Field("m", maps.Data.DataType, true), maps));
        string file = await WriteAvroAsync("ids.avro", batch, avroSchema);
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "time", IcebergType.Time, false),
            new NestedField(3, "ts_ns", IcebergType.TimestampNs, false),
            new NestedField(6, "map", new MapType(4, IcebergType.Int, 5, IcebergType.String, false), false),
        ]);

        var read = await ReadOneAsync(schema, file, FileFormat.Avro);

        Assert.Equal([1L, 2L, 3L], Values((Int64Array)read.Column(0)));
        var time = (Time64Array)read.Column(1);
        Assert.Equal(new A.Time64Type(A.TimeUnit.Microsecond).TypeId, time.Data.DataType.TypeId);
        Assert.Equal([1L, null, 86_399_999_999L], Enumerable.Range(0, 3).Select(i => time.GetValue(i)));
        var nanos = (TimestampArray)read.Column(2);
        Assert.Equal(A.TimeUnit.Nanosecond, ((A.TimestampType)nanos.Data.DataType).Unit);
        Assert.Equal(0L, nanos.GetValue(0));
        var map = Assert.IsType<MapArray>(read.Column(3));
        Assert.True(map.IsNull(1));
        Assert.Equal([7, 8, 9], Enumerable.Range(0, 3).Select(i => ((Int32Array)map.Keys).GetValue(i)!.Value));
        Assert.Equal(["seven", null, "nine"], Enumerable.Range(0, 3).Select(i => ((StringArray)map.Values).GetString(i)));
        Assert.Equal(2, map.GetValueLength(0));
    }

    [Theory]
    [InlineData(FileFormat.Avro)]
    [InlineData(FileFormat.Orc)]
    public async Task AFileWithoutIdsReadsThroughTheNameMappingOnly(FileFormat format)
    {
        var batch = Batch(
            (new Field("old", A.Int64Type.Default, true), Longs(1, 2)),
            (new Field("other", A.StringType.Default, true), new StringArray.Builder().Append("a").Append("b").Build()));
        string file = await WriteAsync("m", batch, format);
        var schema = new Schema(0, [
            new NestedField(1, "new", IcebergType.Long, false),
            new NestedField(2, "other", IcebergType.String, false),
        ]);

        var unmapped = await ReadOneAsync(schema, file, format);
        Assert.Equal(2, unmapped.Column(0).NullCount); // no ids and no mapping: no column matches (no fallback ids)

        var mapping = new Dictionary<string, string>
        {
            ["schema.name-mapping.default"] = """[{"field-id": 1, "names": ["old"]}, {"field-id": 2, "names": ["other"]}]""",
        };
        var mapped = await ReadOneAsync(schema, file, format, mapping);
        Assert.Equal([1L, 2L], Values((Int64Array)mapped.Column(0)));
        Assert.Equal("b", ((StringArray)mapped.Column(1)).GetString(1));
    }

    [Theory]
    [InlineData(FileFormat.Avro)]
    [InlineData(FileFormat.Orc)]
    public async Task AFileWithNoColumnToReadStillHasItsRows(FileFormat format)
    {
        string file = await WriteAsync("n", Batch((new Field("x", A.Int64Type.Default, true), Longs(1, 2, 3))), format);
        var schema = new Schema(0, [new NestedField(9, "absent", IcebergType.Long, false)]);

        var read = await ReadOneAsync(schema, file, format);

        Assert.Equal(3, read.Length);
        Assert.Equal(3, read.Column(0).NullCount);
    }

    [Fact]
    public async Task AnOrcTimestampFloorsItsNanosecondsToMicroseconds()
    {
        // ORC stores nanoseconds; Iceberg's timestamp holds microseconds, and Java floors (a value before 1970 too).
        var type = new A.TimestampType(A.TimeUnit.Nanosecond, (string?)null);
        var nanos = new TimestampArray(new ArrayData(
            type, 3, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer.Builder<long>().AppendRange([-1L, 1_999L, -1_000_001L]).Build()]));
        string file = await WriteAsync("ts", Batch((new Field("ts", type, true), nanos)), FileFormat.Orc);
        var schema = new Schema(0, [new NestedField(1, "ts", IcebergType.Timestamp, false)]);
        var mapping = new Dictionary<string, string> { ["schema.name-mapping.default"] = """[{"field-id": 1, "names": ["ts"]}]""" };

        var read = await ReadOneAsync(schema, file, FileFormat.Orc, mapping);

        var micros = (TimestampArray)read.Column(0);
        Assert.Equal(A.TimeUnit.Microsecond, ((A.TimestampType)micros.Data.DataType).Unit);
        Assert.Equal([-1L, 1L, -1_001L], Enumerable.Range(0, 3).Select(i => micros.GetValue(i)!.Value));
    }

    // ── Helpers ──

    private async Task<RecordBatch> ReadOneAsync(
        Schema schema, string file, FileFormat format, IReadOnlyDictionary<string, string>? properties = null)
    {
        var metadata = TableMetadata.Create(schema, null, properties: properties, formatVersion: 3);
        var reader = new IcebergTableReader(metadata, _resolver);
        var task = new FileScanTask(
            new DataFile { FilePath = file, FileFormat = format, RecordCount = 0, FileSizeInBytes = 0 },
            0, 1, null, [], EngineeredWood.Expressions.Expressions.True);
        var batches = new List<RecordBatch>();
        await foreach (var batch in reader.ReadAsync(task, schema))
            batches.Add(batch);
        return Assert.Single(batches);
    }

    private Task<string> WriteAsync(string name, RecordBatch batch, FileFormat format) =>
        format == FileFormat.Avro ? WriteAvroAsync(name + ".avro", batch, avroSchema: null) : WriteOrcAsync(name + ".orc", batch);

    private async Task<string> WriteAvroAsync(string name, RecordBatch batch, string? avroSchema)
    {
        var builder = new AvroWriterBuilder(batch.Schema);
        if (avroSchema is not null)
            builder.WithAvroSchema(new AvroSchema(avroSchema));
        using (var stream = File.Create(Path.Combine(_root, name)))
        using (var writer = builder.Build(stream))
        {
            writer.Write(batch);
            writer.Finish();
        }
        await Task.CompletedTask;
        return _fs.Location.Combine(name).ToString();
    }

    private async Task<string> WriteOrcAsync(string name, RecordBatch batch)
    {
        await using (var writer = new OrcWriter(await _fs.CreateAsync(name), batch.Schema))
        {
            await writer.WriteBatchAsync(batch);
            await writer.CloseAsync();
        }
        return _fs.Location.Combine(name).ToString();
    }

    private static RecordBatch Batch(params (Field Field, IArrowArray Array)[] columns) =>
        new(new Apache.Arrow.Schema(columns.Select(c => c.Field).ToList(), null), columns.Select(c => c.Array), columns[0].Array.Length);

    private static Int64Array Longs(params long[] values) => new Int64Array.Builder().AppendRange(values).Build();

    private static long[] Values(Int64Array array) => Enumerable.Range(0, array.Length).Select(i => array.GetValue(i)!.Value).ToArray();
}
