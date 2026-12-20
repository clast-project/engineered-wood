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
/// through the name mapping; Avro's time and timestamp_ns; a read of no column; ORC's nanoseconds floored to
/// microseconds, and timestamps no nanosecond count holds; a deleted row's value left unchecked; variants; ORC
/// columns whose names differ only in case; and Avro and ORC position- and equality-delete files (#1243).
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

    [Fact]
    public async Task AnOrcTimestampPastWhatNanosecondsHoldReadsInMicroseconds()
    {
        // 2300-01-01 and 1500-01-01 fit a microsecond count but not a nanosecond one; Iceberg's timestamp holds them.
        const long y2300 = 10_413_792_000_000_000L, y1500 = -14_831_769_600_000_000L;
        var type = new A.TimestampType(A.TimeUnit.Microsecond, (string?)null);
        var micros = new TimestampArray(new ArrayData(
            type, 3, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer.Builder<long>().AppendRange([y2300, y1500, -1L]).Build()]));
        string file = await WriteOrcAsync("far.orc", Batch((new Field("ts", type, true), micros)), Attributes((1, Id(1))));
        var schema = new Schema(0, [new NestedField(1, "ts", IcebergType.Timestamp, false)]);

        var read = await ReadOneAsync(schema, file, FileFormat.Orc);

        var values = (TimestampArray)read.Column(0);
        Assert.Equal([y2300, y1500, -1L], Enumerable.Range(0, 3).Select(i => values.GetValue(i)!.Value));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnOrcTimestampMarkedNanosKeepsItsNanoseconds(bool instant)
    {
        // Both ORC kinds, TIMESTAMP and TIMESTAMP_INSTANT, marked NANOS: neither may be decoded in microseconds.
        var type = new A.TimestampType(A.TimeUnit.Nanosecond, instant ? "UTC" : null);
        var nanos = new TimestampArray(new ArrayData(
            type, 3, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer.Builder<long>().AppendRange([1_000_000_001L, -1L, 999L]).Build()]));
        string file = await WriteOrcAsync("ns.orc", Batch((new Field("ts", type, true), nanos)), Attributes(
            (1, new Dictionary<string, string> { ["iceberg.id"] = "1", ["iceberg.timestamp-unit"] = "NANOS" })));
        var schema = new Schema(0, [
            new NestedField(1, "ts", instant ? IcebergType.TimestamptzNs : IcebergType.TimestampNs, false),
        ]);

        var read = await ReadOneAsync(schema, file, FileFormat.Orc);

        var values = (TimestampArray)read.Column(0);
        Assert.Equal(A.TimeUnit.Nanosecond, ((A.TimestampType)values.Data.DataType).Unit);
        Assert.Equal([1_000_000_001L, -1L, 999L], Enumerable.Range(0, 3).Select(i => values.GetValue(i)!.Value));
    }

    [Fact]
    public async Task ADeletedOrcRowsValueIsNotChecked()
    {
        // A uuid is an ORC binary marked UUID; a value of another length is an error, but not in a deleted row.
        var uuids = new BinaryArray.Builder().Append(new byte[16]).Append(new byte[3]).Append(Enumerable.Repeat((byte)0xff, 16).ToArray()).Build();
        string file = await WriteOrcAsync(
            "uuids.orc",
            Batch((new Field("id", A.Int64Type.Default, true), Longs(0, 1, 2)), (new Field("u", A.BinaryType.Default, true), uuids)),
            Attributes((1, Id(1)), (2, new Dictionary<string, string> { ["iceberg.id"] = "2", ["iceberg.binary-type"] = "UUID" })));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "u", IcebergType.Uuid, false),
        ]);
        var deletes = await WritePositionDeletesAsync("deletes.parquet", file, 1);

        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(schema, file, FileFormat.Orc));
        var read = await ReadOneAsync(schema, file, FileFormat.Orc, deletes: [deletes]);

        Assert.Equal([0L, 2L], Values((Int64Array)read.Column(0)));
        Assert.Equal(16, ((Apache.Arrow.Arrays.FixedSizeBinaryArray)read.Column(1)).GetBytes(1).Length);
    }

    [Theory]
    [InlineData(FileFormat.Avro)]
    [InlineData(FileFormat.Orc)]
    public async Task AVariantReadsFromAvroAndOrc(FileFormat format)
    {
        // The spec's mapping: a record (Avro) or a struct marked VARIANT (ORC) of a binary metadata and value, with
        // no field ids. The file holds value before metadata: they are taken by name.
        byte[] metadata = [0x01, 0x00, 0x00];
        var storage = new A.StructType([new Field("value", A.BinaryType.Default, true), new Field("metadata", A.BinaryType.Default, true)]);
        var values = new BinaryArray.Builder().Append([0x0C, 0x05]).Append([0x00]).Build();
        var metadatas = new BinaryArray.Builder().Append(metadata).Append(metadata).Build();
        var variants = new StructArray(storage, 2, [values, metadatas], ArrowBuffer.Empty, nullCount: 0);
        var batch = Batch((new Field("id", A.Int64Type.Default, false), Longs(1, 2)), (new Field("v", storage, true), variants));
        string file = format == FileFormat.Avro
            ? await WriteAvroAsync("v.avro", batch, """
                {"type": "record", "name": "r", "fields": [
                  {"name": "id", "type": "long", "field-id": 1},
                  {"name": "v", "type": ["null", {"type": "record", "name": "r2", "fields": [
                    {"name": "value", "type": "bytes"}, {"name": "metadata", "type": "bytes"}]}], "default": null, "field-id": 2}
                ]}
                """)
            : await WriteOrcAsync("v.orc", batch, Attributes(
                (1, Id(1)), (2, new Dictionary<string, string> { ["iceberg.id"] = "2", ["iceberg.struct-type"] = "VARIANT" })));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "v", IcebergType.Variant, false),
        ]);

        var read = await ReadOneAsync(schema, file, format);

        var variant = read.Column(1);
        Assert.IsType<Apache.Arrow.VariantType>(variant.Data.DataType);
        var children = variant.Data.Children;
        Assert.Equal(metadata, ((BinaryArray)ArrowArrayFactory.BuildArray(children[0])).GetBytes(1).ToArray());
        Assert.Equal(new byte[] { 0x0C, 0x05 }, ((BinaryArray)ArrowArrayFactory.BuildArray(children[1])).GetBytes(0).ToArray());
    }

    [Fact]
    public async Task OrcColumnsWhoseNamesDifferOnlyInCaseReadApart()
    {
        string file = await WriteOrcAsync(
            "case.orc",
            Batch((new Field("a", A.Int64Type.Default, true), Longs(1, 2)), (new Field("A", A.Int64Type.Default, true), Longs(10, 20))),
            Attributes((1, Id(1)), (2, Id(2))));
        var both = new Schema(0, [new NestedField(1, "a", IcebergType.Long, false), new NestedField(2, "A", IcebergType.Long, false)]);
        var upper = new Schema(0, [new NestedField(2, "A", IcebergType.Long, false)]);

        var read = await ReadOneAsync(both, file, FileFormat.Orc);
        var readUpper = await ReadOneAsync(upper, file, FileFormat.Orc);

        Assert.Equal([1L, 2L], Values((Int64Array)read.Column(0)));
        Assert.Equal([10L, 20L], Values((Int64Array)read.Column(1)));
        Assert.Equal([10L, 20L], Values((Int64Array)readUpper.Column(0)));
    }

    [Theory]
    [InlineData(FileFormat.Avro)]
    [InlineData(FileFormat.Orc)]
    public async Task AnAvroOrOrcPositionDeleteFileRemovesItsRows(FileFormat format)
    {
        // As Java writes one in the table's delete format: file_path and pos with their reserved ids. Rows naming
        // another data file delete nothing here.
        string file = await WriteWithIdsAsync("pd-data", format, ("id", Longs(0, 1, 2, 3), 1));
        string other = _fs.Location.Combine("other.parquet").ToString();
        var deletes = await WritePositionDeletesAsync("pd", format, [(file, 1), (other, 2), (file, 3)]);
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);

        var read = await ReadOneAsync(schema, file, format, deletes: [deletes]);

        Assert.Equal([0L, 2L], Values((Int64Array)read.Column(0)));
    }

    [Theory]
    [InlineData(FileFormat.Avro)]
    [InlineData(FileFormat.Orc)]
    public async Task AnAvroOrOrcPositionDeleteFileRefusesANullOrNegativePosition(FileFormat format)
    {
        string file = await WriteWithIdsAsync("pdbad-data", format, ("id", Longs(0, 1), 1));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var nullPosition = await WritePositionDeletesAsync("pd-null", format, [(file, null)]);
        var negative = await WritePositionDeletesAsync("pd-negative", format, [(file, -1)]);

        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(schema, file, format, deletes: [nullPosition]));
        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(schema, file, format, deletes: [negative]));
    }

    [Theory]
    [InlineData(FileFormat.Avro)]
    [InlineData(FileFormat.Orc)]
    public async Task AnAvroOrOrcEqualityDeleteFileRemovesTheRowsItMatches(FileFormat format)
    {
        string file = await WriteWithIdsAsync(
            "eq-data", format,
            ("id", Longs(0, 1, 2, 3, 4), 1),
            ("name", new StringArray.Builder().Append("a").Append("b").AppendNull().Append("d").Append("e").Build(), 2));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "name", IcebergType.String, false),
        ]);
        // By id, written as int before id was promoted to long: deletes 1; 9 matches nothing.
        var byId = await WriteEqualityDeletesAsync(
            "eq-id", format, [1], ("id", new Int32Array.Builder().Append(1).Append(9).Build(), 1));
        // By name, from a file lacking the name column: every row is name's default, null, which deletes row 2.
        var byName = await WriteEqualityDeletesAsync("eq-name", format, [2], ("unrelated", Longs(7), 99));
        // By (id, name): (4, "e") deletes 4; (3, "x") matches nothing.
        var byBoth = await WriteEqualityDeletesAsync(
            "eq-both", format, [1, 2],
            ("id", Longs(4, 3), 1), ("name", new StringArray.Builder().Append("e").Append("x").Build(), 2));

        var read = await ReadOneAsync(schema, file, format, deletes: [byId, byName, byBoth]);

        Assert.Equal([0L, 3L], Values((Int64Array)read.Column(0)));
    }

    [Theory]
    [InlineData(FileFormat.Avro)]
    [InlineData(FileFormat.Orc)]
    public async Task AnAvroOrOrcEqualityDeleteFileWithoutIdsIsRefused(FileFormat format)
    {
        string file = await WriteWithIdsAsync("eqnoid-data", format, ("id", Longs(0, 1), 1));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var deletes = await WriteEqualityDeletesAsync("eq-noid", format, [1], ("id", Longs(1), null));

        var error = await Assert.ThrowsAsync<NotSupportedException>(() => ReadOneAsync(schema, file, format, deletes: [deletes]));
        Assert.Contains("without field ids", error.Message);
    }

    // ── Helpers ──

    private async Task<RecordBatch> ReadOneAsync(
        Schema schema, string file, FileFormat format, IReadOnlyDictionary<string, string>? properties = null,
        IReadOnlyList<DataFile>? deletes = null)
    {
        var metadata = TableMetadata.Create(schema, null, properties: properties, formatVersion: 3);
        var reader = new IcebergTableReader(metadata, _resolver);
        var task = new FileScanTask(
            new DataFile { FilePath = file, FileFormat = format, RecordCount = 0, FileSizeInBytes = 0 },
            0, 1, null, (deletes ?? []).Select(d => new ScanDeleteFile(d, 0, 1)).ToList(), EngineeredWood.Expressions.Expressions.True);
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

    private async Task<string> WriteOrcAsync(
        string name, RecordBatch batch, IReadOnlyDictionary<int, IReadOnlyDictionary<string, string>>? attributes = null)
    {
        var options = new OrcWriterOptions { TypeAttributes = attributes };
        await using (var writer = new OrcWriter(await _fs.CreateAsync(name), batch.Schema, options: options))
        {
            await writer.WriteBatchAsync(batch);
            await writer.CloseAsync();
        }
        return _fs.Location.Combine(name).ToString();
    }

    /// <summary>ORC type attributes by column id (the root struct is 0, its columns 1 on).</summary>
    private static Dictionary<int, IReadOnlyDictionary<string, string>> Attributes(
        params (int Column, IReadOnlyDictionary<string, string> Pairs)[] columns) =>
        columns.ToDictionary(c => c.Column, c => c.Pairs);

    private static Dictionary<string, string> Id(int id) =>
        new() { ["iceberg.id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) };

    /// <summary>A Parquet position-delete file deleting <paramref name="positions"/> of <paramref name="dataFile"/>.</summary>
    private async Task<DataFile> WritePositionDeletesAsync(string name, string dataFile, params long[] positions)
    {
        static Field WithId(string column, A.IArrowType type, int id) =>
            new(column, type, true, [new KeyValuePair<string, string>("PARQUET:field_id", id.ToString(System.Globalization.CultureInfo.InvariantCulture))]);
        var paths = new StringArray.Builder();
        foreach (var _ in positions)
            paths.Append(dataFile);
        var batch = Batch(
            (WithId("file_path", A.StringType.Default, 2147483546), paths.Build()),
            (WithId("pos", A.Int64Type.Default, 2147483545), Longs(positions)));
        await using (var writer = new EngineeredWood.Parquet.ParquetFileWriter(await _fs.CreateAsync(name)))
        {
            await writer.WriteBatchAsync(batch);
            await writer.CloseAsync();
        }
        return new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = _fs.Location.Combine(name).ToString(),
            FileFormat = FileFormat.Parquet,
            RecordCount = positions.Length,
            FileSizeInBytes = 0,
        };
    }

    /// <summary>
    /// An Avro or ORC file of <paramref name="columns"/>, all nullable, each with its field id (Avro's <c>field-id</c>,
    /// ORC's <c>iceberg.id</c>) when it has one, as Iceberg Java writes them.
    /// </summary>
    private async Task<string> WriteWithIdsAsync(
        string name, FileFormat format, params (string Name, IArrowArray Array, int? Id)[] columns)
    {
        var batch = Batch(columns.Select(c => (new Field(c.Name, c.Array.Data.DataType, true), c.Array)).ToArray());
        if (format == FileFormat.Orc)
        {
            var attributes = Attributes(columns.Select((c, i) => (i + 1, c.Id))
                .Where(c => c.Id is not null)
                .Select(c => (c.Item1, (IReadOnlyDictionary<string, string>)Id(c.Id!.Value)))
                .ToArray());
            return await WriteOrcAsync(name + ".orc", batch, attributes);
        }

        static string AvroType(A.IArrowType type) => type switch
        {
            A.Int64Type => "\"long\"",
            A.Int32Type => "\"int\"",
            A.StringType => "\"string\"",
            _ => throw new ArgumentException($"No Avro type here for {type.Name}."),
        };
        string fields = string.Join(", ", columns.Select(c =>
            $"{{\"name\": \"{c.Name}\", \"type\": [\"null\", {AvroType(c.Array.Data.DataType)}], \"default\": null" +
            (c.Id is { } id ? $", \"field-id\": {id}" : "") + "}"));
        return await WriteAvroAsync(name + ".avro", batch, $"{{\"type\": \"record\", \"name\": \"r\", \"fields\": [{fields}]}}");
    }

    /// <summary>An Avro or ORC position-delete file of <paramref name="rows"/>.</summary>
    private async Task<DataFile> WritePositionDeletesAsync(string name, FileFormat format, (string Path, long? Position)[] rows)
    {
        var paths = new StringArray.Builder();
        var positions = new Int64Array.Builder();
        foreach (var (path, position) in rows)
        {
            paths.Append(path);
            if (position is { } value) positions.Append(value); else positions.AppendNull();
        }
        string location = await WriteWithIdsAsync(
            name, format, ("file_path", paths.Build(), 2147483546), ("pos", positions.Build(), 2147483545));
        return new DataFile
        {
            Content = FileContent.PositionDeletes, FilePath = location, FileFormat = format,
            RecordCount = rows.Length, FileSizeInBytes = 0,
        };
    }

    /// <summary>An Avro or ORC equality-delete file on <paramref name="equalityIds"/>.</summary>
    private async Task<DataFile> WriteEqualityDeletesAsync(
        string name, FileFormat format, int[] equalityIds, params (string Name, IArrowArray Array, int? Id)[] columns)
    {
        string location = await WriteWithIdsAsync(name, format, columns);
        return new DataFile
        {
            Content = FileContent.EqualityDeletes, FilePath = location, FileFormat = format,
            RecordCount = columns[0].Array.Length, FileSizeInBytes = 0, EqualityIds = equalityIds,
        };
    }

    private static RecordBatch Batch(params (Field Field, IArrowArray Array)[] columns) =>
        new(new Apache.Arrow.Schema(columns.Select(c => c.Field).ToList(), null), columns.Select(c => c.Array), columns[0].Array.Length);

    private static Int64Array Longs(params long[] values) => new Int64Array.Builder().AppendRange(values).Build();

    private static long[] Values(Int64Array array) => Enumerable.Range(0, array.Length).Select(i => array.GetValue(i)!.Value).ToArray();
}
