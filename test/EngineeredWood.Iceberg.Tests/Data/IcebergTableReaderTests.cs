// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="IcebergTableReader"/> over files written here, for what the Spark corpus does not hold. The corpus
/// itself is <see cref="Corpus.SparkReaderCorpusTests"/>.
/// </summary>
public sealed class IcebergTableReaderTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"iceberg-read-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;

    public IcebergTableReaderTests()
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
    public async Task ColumnsMatchByIdNotByNameOrPosition()
    {
        // The file has id 2 under the name "a" and id 1 under "b"; the table renamed and reordered them.
        string file = await WriteAsync("f.parquet", Batch((Int64Field("a", 2), Longs(20, 21)), (Int64Field("b", 1), Longs(10, 11))));
        var schema = new Schema(0, [
            new NestedField(1, "x", IcebergType.Long, false),
            new NestedField(2, "y", IcebergType.Long, false),
            new NestedField(3, "z", IcebergType.Long, false),
        ]);

        var batch = await ReadOneAsync(schema, file);

        Assert.Equal(["x", "y", "z"], batch.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal([10L, 11L], Values((Int64Array)batch.Column(0)));
        Assert.Equal([20L, 21L], Values((Int64Array)batch.Column(1)));
        Assert.Equal(2, batch.Column(2).NullCount);
    }

    [Fact]
    public async Task AnIdentityPartitionValueWinsOverTheFilesColumn()
    {
        // Iceberg Java reads an identity-partitioned column from the manifest even when the file holds it.
        string file = await WriteAsync("p.parquet", Batch((Int64Field("p", 1), Longs(1, 2))));
        var schema = new Schema(0, [new NestedField(1, "p", IcebergType.Long, false)]);
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "p", Transform.Identity)]);
        var partition = new PartitionData([new PartitionValue(1000, "p", IcebergType.Long, 7L)]);

        var batch = await ReadOneAsync(schema, file, spec: spec, partition: partition);

        Assert.Equal([7L, 7L], Values((Int64Array)batch.Column(0)));
    }

    [Fact]
    public async Task AnIdentityPartitionValueOfAPromotedTypeIsRefusedUntilPromotion()
    {
        // The file was written when p was an int; the table has since promoted it to long.
        string file = await WriteAsync("q.parquet", Batch((Int64Field("id", 2), Longs(1))));
        var schema = new Schema(0, [
            new NestedField(1, "p", IcebergType.Long, false),
            new NestedField(2, "id", IcebergType.Long, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "p", Transform.Identity)]);
        var partition = new PartitionData([new PartitionValue(1000, "p", IcebergType.Int, 7)]);

        var e = await Assert.ThrowsAsync<NotSupportedException>(() => ReadOneAsync(schema, file, spec: spec, partition: partition));
        Assert.Contains("promoted type", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ANullIdentityPartitionValueReadsAsNull()
    {
        string file = await WriteAsync("n.parquet", Batch((Int64Field("id", 1), Longs(1, 2))));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "s", IcebergType.String, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "s", Transform.Identity)]);
        var partition = new PartitionData([new PartitionValue(1000, "s", IcebergType.String, null)]);

        var batch = await ReadOneAsync(schema, file, spec: spec, partition: partition);

        Assert.Equal(2, batch.Column(1).NullCount);
        Assert.IsType<StringArray>(batch.Column(1));
    }

    [Fact]
    public async Task AFileWithNoColumnToReadStillHasItsRows()
    {
        string file = await WriteAsync("c.parquet", Batch((Int64Field("gone", 9), Longs(1, 2, 3))));
        var schema = new Schema(0, [
            new NestedField(1, "c", IcebergType.Int, false, InitialDefault: Json("34")),
        ]);

        var batch = await ReadOneAsync(schema, file);

        Assert.Equal(3, batch.Length);
        Assert.Equal([34, 34, 34], ((Int32Array)batch.Column(0)).Values.ToArray());
    }

    [Fact]
    public async Task AMissingStructWithAnEmptyDefaultIsNonNullAndHoldsItsFieldsDefaults()
    {
        string file = await WriteAsync("s.parquet", Batch((Int64Field("id", 1), Longs(1, 2))));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "st", new StructType([
                new NestedField(3, "a", IcebergType.String, false, InitialDefault: Json("\"x\"")),
                new NestedField(4, "b", IcebergType.Double, false),
            ]), false, InitialDefault: Json("{}")),
            new NestedField(5, "plain", new StructType([new NestedField(6, "c", IcebergType.Int, false)]), false),
        ]);

        var batch = await ReadOneAsync(schema, file);

        var st = (StructArray)batch.Column(1);
        Assert.Equal(0, st.NullCount);
        Assert.Equal(["x", "x"], new[] { ((StringArray)st.Fields[0]).GetString(0), ((StringArray)st.Fields[0]).GetString(1) });
        Assert.Equal(2, st.Fields[1].NullCount);
        Assert.Equal(2, batch.Column(2).NullCount);
    }

    [Fact]
    public async Task ARequiredFieldMissingWithoutADefaultIsAnError()
    {
        string file = await WriteAsync("r.parquet", Batch((Int64Field("id", 1), Longs(1))));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "must", IcebergType.Long, true),
        ]);

        var e = await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(schema, file));
        Assert.Contains("must", e.Message, StringComparison.Ordinal);

        // An explicit null initial-default is no default: still an error for a required field, still null otherwise.
        var nullDefault = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "must", IcebergType.Long, true, InitialDefault: Json("null")),
        ]);
        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(nullDefault, file));

        var optional = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "may", IcebergType.Long, false, InitialDefault: Json("null")),
        ]);
        Assert.Equal(1, (await ReadOneAsync(optional, file)).Column(1).NullCount);
    }

    [Fact]
    public async Task AFileWithoutIdsReadsThroughTheNameMappingOnly()
    {
        string file = await WriteAsync("m.parquet", Batch((new Field("old", A.Int64Type.Default, true), Longs(1, 2))));
        var schema = new Schema(0, [new NestedField(1, "new", IcebergType.Long, false)]);

        var unmapped = await ReadOneAsync(schema, file);
        Assert.Equal(2, unmapped.Column(0).NullCount); // no ids and no mapping: no column matches (no fallback ids)

        var mapping = new Dictionary<string, string> { ["schema.name-mapping.default"] = """[{"field-id": 1, "names": ["old"]}]""" };
        var mapped = await ReadOneAsync(schema, file, properties: mapping);
        Assert.Equal([1L, 2L], Values((Int64Array)mapped.Column(0)));
    }

    [Fact]
    public async Task AFileWithIdsIgnoresTheNameMapping()
    {
        string file = await WriteAsync("i.parquet", Batch((Int64Field("x", 5), Longs(1, 2))));
        var schema = new Schema(0, [new NestedField(1, "x", IcebergType.Long, false)]);
        var mapping = new Dictionary<string, string> { ["schema.name-mapping.default"] = """[{"field-id": 1, "names": ["x"]}]""" };

        var batch = await ReadOneAsync(schema, file, properties: mapping);

        Assert.Equal(2, batch.Column(0).NullCount);
    }

    [Fact]
    public async Task AFileOfAnotherTypeIsRefusedUntilPromotion()
    {
        string file = await WriteAsync("t.parquet", Batch(
            (new Field("i", A.Int32Type.Default, true, [new("PARQUET:field_id", "1")]), new Int32Array.Builder().Append(1).Build())));
        var schema = new Schema(0, [new NestedField(1, "i", IcebergType.Long, false)]);

        var e = await Assert.ThrowsAsync<NotSupportedException>(() => ReadOneAsync(schema, file));
        Assert.Contains("promoted type", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TasksWithDeletesOrAResidualAreRefused()
    {
        string file = await WriteAsync("d.parquet", Batch((Int64Field("id", 1), Longs(1))));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        var withResidual = Task(file, residual: EngineeredWood.Iceberg.Expressions.Expressions.GreaterThan("id", 0L));
        await Assert.ThrowsAsync<NotSupportedException>(() => DrainAsync(reader.ReadAsync(withResidual, schema)));

        var delete = new ScanDeleteFile(DataFile(file) with { Content = FileContent.PositionDeletes }, 0, 1);
        var withDeletes = Task(file) with { Deletes = [delete] };
        await Assert.ThrowsAsync<NotSupportedException>(() => DrainAsync(reader.ReadAsync(withDeletes, schema)));
    }

    [Fact]
    public async Task ATaskBuiltByHandIsRefusedForAnUnsupportedVersionOrEncryption()
    {
        string file = await WriteAsync("e.parquet", Batch((Int64Field("id", 1), Longs(1))));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);

        var v4 = new IcebergTableReader(TableMetadata.Create(schema) with { FormatVersion = 4 }, _resolver);
        await Assert.ThrowsAsync<UnsupportedTableFeatureException>(() => DrainAsync(v4.ReadAsync(Task(file), schema)));

        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var encrypted = Task(file) with { File = DataFile(file) with { KeyMetadata = [1, 2, 3] } };
        await Assert.ThrowsAsync<UnsupportedTableFeatureException>(() => DrainAsync(reader.ReadAsync(encrypted, schema)));
    }

    [Fact]
    public async Task ASingleSourceIdsIdentityPartitionIsAConstant()
    {
        // v3 may spell one source as "source-ids": [1].
        string file = await WriteAsync("v3.parquet", Batch((Int64Field("id", 2), Longs(1, 2))));
        var schema = new Schema(0, [
            new NestedField(1, "p", IcebergType.Long, false),
            new NestedField(2, "id", IcebergType.Long, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "p", Transform.Identity, SourceIds: [1])]);
        var partition = new PartitionData([new PartitionValue(1000, "p", IcebergType.Long, 7L)]);

        var batch = await ReadOneAsync(schema, file, spec: spec, partition: partition);

        Assert.Equal([7L, 7L], Values((Int64Array)batch.Column(0)));
    }

    [Fact]
    public async Task AHistoricalReadNarrowsAPartitionValueTypedByThePromotedSchema()
    {
        // The manifest reader types a partition tuple by the current schema, where p is now a long; the snapshot read
        // is from before the promotion, when p was an int.
        string file = await WriteAsync("h.parquet", Batch((Int64Field("id", 2), Longs(1))));
        var schema = new Schema(0, [
            new NestedField(1, "p", IcebergType.Int, false),
            new NestedField(2, "f", IcebergType.Float, false),
            new NestedField(3, "d", IcebergType.Decimal(9, 2), false),
            new NestedField(4, "id", IcebergType.Long, false),
        ]);
        var spec = new PartitionSpec(0, [
            new PartitionField(1, 1000, "p", Transform.Identity),
            new PartitionField(2, 1001, "f", Transform.Identity),
            new PartitionField(3, 1002, "d", Transform.Identity),
        ]);
        var partition = new PartitionData([
            new PartitionValue(1000, "p", IcebergType.Long, 7L),
            new PartitionValue(1001, "f", IcebergType.Double, 1.5),
            new PartitionValue(1002, "d", IcebergType.Decimal(18, 2), new System.Numerics.BigInteger(1234)),
        ]);

        var batch = await ReadOneAsync(schema, file, spec: spec, partition: partition);

        Assert.Equal(7, ((Int32Array)batch.Column(0)).GetValue(0));
        Assert.Equal(1.5f, ((FloatArray)batch.Column(1)).GetValue(0));
        Assert.Equal(12.34m, ((Decimal128Array)batch.Column(2)).GetValue(0));

        // A value the narrower type cannot hold was not written at it: that is refused, not wrapped.
        var tooWide = new PartitionData([
            new PartitionValue(1000, "p", IcebergType.Long, 1L << 40),
            new PartitionValue(1001, "f", IcebergType.Double, 1.5),
            new PartitionValue(1002, "d", IcebergType.Decimal(18, 2), new System.Numerics.BigInteger(1234)),
        ]);
        await Assert.ThrowsAsync<NotSupportedException>(() => ReadOneAsync(schema, file, spec: spec, partition: tooWide));

        var tooManyDigits = new PartitionData([
            new PartitionValue(1000, "p", IcebergType.Long, 7L),
            new PartitionValue(1001, "f", IcebergType.Double, 1.5),
            new PartitionValue(1002, "d", IcebergType.Decimal(18, 2), new System.Numerics.BigInteger(12_345_678_901)),
        ]);
        await Assert.ThrowsAsync<NotSupportedException>(() => ReadOneAsync(schema, file, spec: spec, partition: tooManyDigits));
    }

    [Fact]
    public async Task AGroupWithoutTheStructsIdMatchesNothingWhateverItsFieldsCarry()
    {
        // Iceberg Java's ReadBuilder.struct indexes a group's fields by their own ids, skipping one without an id: a
        // struct whose file group has another id, or none, is missing even when the group's fields carry the struct's
        // fields' ids.
        var inner = new Field("a", A.Int64Type.Default, true, [new("PARQUET:field_id", "3")]);
        var group = new StructArray(new A.StructType([inner]), 1, [Longs(5)], ArrowBuffer.Empty);
        string file = await WriteAsync("g.parquet", Batch(
            (Int64Field("id", 1), Longs(1)),
            (new Field("st", new A.StructType([inner]), true), group)));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "st", new StructType([new NestedField(3, "a", IcebergType.Long, false)]), false),
        ]);

        var batch = await ReadOneAsync(schema, file);

        Assert.Equal(1, batch.Column(1).NullCount);

        // Through a name mapping, the same: an entry with fields but no field-id gives the group no id.
        string unmapped = await WriteAsync("gm.parquet", Batch(
            (new Field("id", A.Int64Type.Default, true), Longs(1)),
            (new Field("st", new A.StructType([new Field("a", A.Int64Type.Default, true)]), true),
                new StructArray(new A.StructType([new Field("a", A.Int64Type.Default, true)]), 1, [Longs(5)], ArrowBuffer.Empty))));
        var mapping = new Dictionary<string, string>
        {
            ["schema.name-mapping.default"] = """[{"field-id": 1, "names": ["id"]}, {"names": ["st"], "fields": [{"field-id": 3, "names": ["a"]}]}]""",
        };
        var mapped = await ReadOneAsync(schema, unmapped, properties: mapping);
        Assert.Equal([1L], Values((Int64Array)mapped.Column(0)));
        Assert.Equal(1, mapped.Column(1).NullCount);
    }

    [Fact]
    public async Task AListElementOrMapValueWithAnotherIdIsMissing()
    {
        // The file's list element carries id 99 and its map value id 98, not the 3 and 6 the schema gives them.
        var elementField = new Field("element", A.Int64Type.Default, true, [new("PARQUET:field_id", "99")]);
        var list = new ListArray.Builder(elementField);
        list.Append();
        ((Int64Array.Builder)list.ValueBuilder).Append(1);
        list.Append();
        ((Int64Array.Builder)list.ValueBuilder).Append(2).Append(3);

        var keyField = new Field("key", A.StringType.Default, false, [new("PARQUET:field_id", "5")]);
        var valueField = new Field("value", A.Int64Type.Default, true, [new("PARQUET:field_id", "98")]);
        var mapType = new A.MapType(keyField, valueField);
        var map = new MapArray.Builder(mapType);
        map.Append();
        ((StringArray.Builder)map.KeyBuilder).Append("a");
        ((Int64Array.Builder)map.ValueBuilder).Append(10);
        map.Append();

        string file = await WriteAsync("l.parquet", Batch(
            (new Field("ls", new A.ListType(elementField), true, [new("PARQUET:field_id", "2")]), list.Build()),
            (new Field("mp", mapType, true, [new("PARQUET:field_id", "4")]), map.Build())));
        var schema = new Schema(0, [
            new NestedField(2, "ls", new ListType(3, IcebergType.Long, ElementRequired: false), false),
            new NestedField(4, "mp", new MapType(5, IcebergType.String, 6, IcebergType.Long, ValueRequired: false), false),
        ]);

        var batch = await ReadOneAsync(schema, file);

        var ls = (ListArray)batch.Column(0);
        Assert.Equal(0, ls.NullCount);
        Assert.Equal([1, 2], new[] { ls.GetValueLength(0), ls.GetValueLength(1) });
        Assert.Equal(3, ls.Values.NullCount); // the lists keep their lengths, but no element is id 3
        var mp = (MapArray)batch.Column(1);
        Assert.Equal("a", ((StringArray)mp.Keys).GetString(0));
        Assert.Equal(1, mp.Values.NullCount);

        // A required element with another id is an error.
        var required = new Schema(0, [new NestedField(2, "ls", new ListType(3, IcebergType.Long, ElementRequired: true), false)]);
        var e = await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(required, file));
        Assert.Contains("field id 99", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, "UTC")] // an adjusted (timestamptz) column read as timestamp
    [InlineData(false, null)] // a local (timestamp) column read as timestamptz
    public async Task ATimestampAnnotatedWithTheOtherZoneIsRefused(bool readAsLocal, string? fileZone)
    {
        string file = await WriteAsync("ts.parquet", Batch((
            new Field("ts", new A.TimestampType(A.TimeUnit.Microsecond, fileZone), true, [new("PARQUET:field_id", "1")]),
            new TimestampArray.Builder(new A.TimestampType(A.TimeUnit.Microsecond, fileZone)).Append(new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero)).Build())));
        IcebergType type = readAsLocal ? IcebergType.Timestamp : IcebergType.Timestamptz;

        var e = await Assert.ThrowsAsync<NotSupportedException>(
            () => ReadOneAsync(new Schema(0, [new NestedField(1, "ts", type, false)]), file));
        Assert.Contains("timestamp", e.Message, StringComparison.Ordinal);

        IcebergType same = readAsLocal ? IcebergType.Timestamptz : IcebergType.Timestamp;
        var batch = await ReadOneAsync(new Schema(0, [new NestedField(1, "ts", same, false)]), file);
        Assert.Equal(0L, ((TimestampArray)batch.Column(0)).Values[0]);
    }

    [Theory]
    [InlineData("{}", "is not a list")]
    [InlineData("""[{"field-id": 1}]""", "has no names")]
    [InlineData("""[{"field-id": 1, "names": ["a"]}, {"field-id": 2, "names": ["a"]}]""", "another field")]
    [InlineData("""[{"field-id": "1", "names": ["a"]}]""", "not an int")]
    [InlineData("[", "not JSON")]
    public void ABadNameMappingIsRefused(string json, string why)
    {
        var e = Assert.Throws<InvalidDataException>(() => NameMapping.Parse(json));
        Assert.Contains(why, e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ANameMappingMapsNestedNames()
    {
        var mapping = NameMapping.Parse("""
            [{"field-id": 1, "names": ["s", "s2"], "fields": [{"field-id": 2, "names": ["element"]}]},
             {"names": ["unmapped"]}]
            """);

        Assert.Equal(1, mapping.Find("s")!.FieldId);
        Assert.Same(mapping.Find("s"), mapping.Find("s2"));
        Assert.Equal(2, mapping.Find("s")!.Fields!.Find("element")!.FieldId);
        Assert.Null(mapping.Find("unmapped")!.FieldId);
        Assert.Null(mapping.Find("S"));
    }

    // ── Helpers ──

    private async Task<RecordBatch> ReadOneAsync(
        Schema schema, string file, PartitionSpec? spec = null, PartitionData? partition = null,
        IReadOnlyDictionary<string, string>? properties = null)
    {
        var metadata = TableMetadata.Create(schema, spec, properties: properties);
        var reader = new IcebergTableReader(metadata, _resolver);
        var task = Task(file) with { File = DataFile(file) with { Partition = partition } };
        var batches = await DrainAsync(reader.ReadAsync(task, schema));
        return Assert.Single(batches);
    }

    private FileScanTask Task(string file, Predicate? residual = null) =>
        new(DataFile(file), 0, 1, null, [], residual ?? EngineeredWood.Expressions.Expressions.True);

    private static DataFile DataFile(string location) => new()
    {
        FilePath = location,
        RecordCount = 0,
        FileSizeInBytes = 0, // the reader takes the size from the file
    };

    private static async Task<List<RecordBatch>> DrainAsync(IAsyncEnumerable<RecordBatch> batches)
    {
        var list = new List<RecordBatch>();
        await foreach (var batch in batches)
            list.Add(batch);
        return list;
    }

    private async Task<string> WriteAsync(string name, RecordBatch batch)
    {
        await using (var writer = new ParquetFileWriter(await _fs.CreateAsync(name)))
        {
            await writer.WriteBatchAsync(batch);
            await writer.CloseAsync();
        }
        return _fs.Location.Combine(name).ToString();
    }

    private static RecordBatch Batch(params (Field Field, IArrowArray Array)[] columns) =>
        new(new Apache.Arrow.Schema(columns.Select(c => c.Field).ToList(), null), columns.Select(c => c.Array), columns[0].Array.Length);

    private static Field Int64Field(string name, int id) =>
        new(name, A.Int64Type.Default, true, [new KeyValuePair<string, string>("PARQUET:field_id", id.ToString(System.Globalization.CultureInfo.InvariantCulture))]);

    private static Int64Array Longs(params long[] values) => new Int64Array.Builder().AppendRange(values).Build();

    private static long[] Values(Int64Array array) => Enumerable.Range(0, array.Length).Select(i => array.GetValue(i)!.Value).ToArray();

    private static JsonElement Json(string text) => JsonDocument.Parse(text).RootElement;
}
