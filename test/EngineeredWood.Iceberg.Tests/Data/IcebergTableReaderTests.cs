// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Scalars.Variant;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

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
    public async Task AnIdentityPartitionValueWrittenBeforeAPromotionIsWidened()
    {
        // The file was written when p was an int, f a float and d a decimal(9, 2); the table has since promoted them.
        string file = await WriteAsync("q.parquet", Batch((Int64Field("id", 4), Longs(1))));
        var schema = new Schema(0, [
            new NestedField(1, "p", IcebergType.Long, false),
            new NestedField(2, "f", IcebergType.Double, false),
            new NestedField(3, "d", IcebergType.Decimal(18, 2), false),
            new NestedField(4, "id", IcebergType.Long, false),
        ]);
        var spec = new PartitionSpec(0, [
            new PartitionField(1, 1000, "p", Transform.Identity),
            new PartitionField(2, 1001, "f", Transform.Identity),
            new PartitionField(3, 1002, "d", Transform.Identity),
        ]);
        var partition = new PartitionData([
            new PartitionValue(1000, "p", IcebergType.Int, 7),
            new PartitionValue(1001, "f", IcebergType.Float, 0.1f),
            new PartitionValue(1002, "d", IcebergType.Decimal(9, 2), new System.Numerics.BigInteger(1234)),
        ]);

        var batch = await ReadOneAsync(schema, file, spec: spec, partition: partition);

        Assert.Equal([7L], Values((Int64Array)batch.Column(0)));
        Assert.Equal((double)0.1f, ((DoubleArray)batch.Column(1)).GetValue(0));
        Assert.Equal(18, ((A.Decimal128Type)batch.Column(2).Data.DataType).Precision);
        Assert.Equal(12.34m, ((Decimal128Array)batch.Column(2)).GetValue(0));

        // A value of a type that is no promotion of the field's is not read.
        var other = new PartitionData([
            new PartitionValue(1000, "p", IcebergType.String, "7"),
            new PartitionValue(1001, "f", IcebergType.Float, 0.1f),
            new PartitionValue(1002, "d", IcebergType.Decimal(9, 2), new System.Numerics.BigInteger(1234)),
        ]);
        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(schema, file, spec: spec, partition: other));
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
    public async Task AColumnWrittenBeforeAPromotionIsWidened()
    {
        // Every promotion the spec allows a written column: int to long, float to double, a decimal's precision, and
        // (v3) date to timestamp and timestamp_ns. Nulls stay null.
        var date = new Date32Array.Builder().Append(new DateTime(2024, 2, 29)).AppendNull().Append(new DateTime(1969, 12, 31)).Build();
        string file = await WriteAsync("t.parquet", Batch(
            (Field("i", A.Int32Type.Default, 1), new Int32Array.Builder().Append(int.MinValue).AppendNull().Append(int.MaxValue).Build()),
            (Field("f", A.FloatType.Default, 2), new FloatArray.Builder().Append(0.1f).AppendNull().Append(float.NaN).Build()),
            (Field("d", new A.Decimal128Type(9, 2), 3),
                new Decimal128Array.Builder(new A.Decimal128Type(9, 2)).Append(1234567.89m).AppendNull().Append(-0.01m).Build()),
            (Field("ts", A.Date32Type.Default, 4), date),
            (Field("ns", A.Date32Type.Default, 5), date)));
        var schema = new Schema(0, [
            new NestedField(1, "i", IcebergType.Long, false),
            new NestedField(2, "f", IcebergType.Double, false),
            new NestedField(3, "d", IcebergType.Decimal(38, 2), false),
            new NestedField(4, "ts", IcebergType.Timestamp, false),
            new NestedField(5, "ns", IcebergType.TimestampNs, false),
        ]);

        var batch = await ReadOneAsync(schema, file);

        var longs = (Int64Array)batch.Column(0);
        Assert.Equal([int.MinValue, (long?)null, int.MaxValue], [longs.GetValue(0), longs.GetValue(1), longs.GetValue(2)]);
        var doubles = (DoubleArray)batch.Column(1);
        Assert.Equal((double)0.1f, doubles.GetValue(0));
        Assert.Null(doubles.GetValue(1));
        Assert.True(double.IsNaN(doubles.GetValue(2)!.Value));
        var decimals = (Decimal128Array)batch.Column(2);
        Assert.Equal(38, ((A.Decimal128Type)decimals.Data.DataType).Precision);
        Assert.Equal([1234567.89m, (decimal?)null, -0.01m], [decimals.GetValue(0), decimals.GetValue(1), decimals.GetValue(2)]);

        long leapDay = 19782; // 2024-02-29, days from the epoch
        var micros = (TimestampArray)batch.Column(3);
        Assert.Equal(new A.TimestampType(A.TimeUnit.Microsecond, (string?)null).Unit, ((A.TimestampType)micros.Data.DataType).Unit);
        Assert.Null(((A.TimestampType)micros.Data.DataType).Timezone);
        Assert.Equal([leapDay * 86_400_000_000L, 0, -86_400_000_000L], micros.Values.ToArray());
        Assert.True(micros.IsNull(1));
        var nanos = (TimestampArray)batch.Column(4);
        Assert.Equal(A.TimeUnit.Nanosecond, ((A.TimestampType)nanos.Data.DataType).Unit);
        Assert.Equal(leapDay * 86_400_000_000_000L, nanos.Values[0]);
        Assert.Equal(-86_400_000_000_000L, nanos.Values[2]);
        Assert.True(nanos.IsNull(1));
    }

    [Fact]
    public async Task ADateTimestampNsCannotHoldIsAnError()
    {
        // timestamp_ns ends in 2262; the spec requires a promoted value out of range to fail the read.
        string file = await WriteAsync("far.parquet", Batch(
            (Field("ns", A.Date32Type.Default, 1), new Date32Array.Builder().Append(new DateTime(2300, 1, 1)).Build())));

        var e = await Assert.ThrowsAsync<InvalidDataException>(
            () => ReadOneAsync(new Schema(0, [new NestedField(1, "ns", IcebergType.TimestampNs, false)]), file));
        Assert.Contains("cannot hold", e.Message, StringComparison.Ordinal);

        // As timestamp (microseconds) the same date reads.
        var batch = await ReadOneAsync(new Schema(0, [new NestedField(1, "ns", IcebergType.Timestamp, false)]), file);
        Assert.Equal(new DateTimeOffset(2300, 1, 1, 0, 0, 0, TimeSpan.Zero), ((TimestampArray)batch.Column(0)).GetTimestamp(0));
    }

    [Theory]
    [InlineData("long", "i")] // long to int narrows: not a promotion
    [InlineData("decimal", "d")] // decimal(9, 2) to decimal(9, 3): another scale
    [InlineData("timestamptz", "dt")] // date to timestamptz: not a promotion the spec allows
    [InlineData("string", "i")]
    public async Task AColumnOfATypeThatDoesNotPromoteIsAnError(string to, string column)
    {
        string file = await WriteAsync("bad.parquet", Batch(
            (Field("l", A.Int64Type.Default, 1), Longs(1)),
            (Field("d", new A.Decimal128Type(9, 2), 2), new Decimal128Array.Builder(new A.Decimal128Type(9, 2)).Append(1m).Build()),
            (Field("dt", A.Date32Type.Default, 3), new Date32Array.Builder().Append(new DateTime(2024, 1, 1)).Build()),
            (Field("i", A.Int32Type.Default, 4), new Int32Array.Builder().Append(1).Build())));
        var (id, type) = (to, column) switch
        {
            ("long", _) => (1, (IcebergType)IcebergType.Int),
            ("decimal", _) => (2, IcebergType.Decimal(9, 3)),
            ("timestamptz", _) => (3, IcebergType.Timestamptz),
            _ => (4, IcebergType.String),
        };

        var e = await Assert.ThrowsAsync<InvalidDataException>(
            () => ReadOneAsync(new Schema(0, [new NestedField(id, column, type, false)]), file));
        Assert.Contains("does not promote", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task APromotedFieldInsideAStructListOrMapIsWidened()
    {
        var aField = Field("a", A.Int32Type.Default, 2);
        var st = new StructArray(new A.StructType([aField]), 2, [new Int32Array.Builder().Append(5).AppendNull().Build()], ArrowBuffer.Empty);
        var elementField = Field("element", A.FloatType.Default, 4);
        var list = new ListArray.Builder(elementField);
        list.Append();
        ((FloatArray.Builder)list.ValueBuilder).Append(1.5f).Append(2.5f);
        list.Append();
        var keyField = new Field("key", A.StringType.Default, false, [new("PARQUET:field_id", "6")]);
        var valueField = Field("value", A.Int32Type.Default, 7);
        var map = new MapArray.Builder(new A.MapType(keyField, valueField));
        map.Append();
        ((StringArray.Builder)map.KeyBuilder).Append("k");
        ((Int32Array.Builder)map.ValueBuilder).Append(9);
        map.Append();
        string file = await WriteAsync("n.parquet", Batch(
            (Field("st", new A.StructType([aField]), 1), st),
            (Field("ls", new A.ListType(elementField), 3), list.Build()),
            (Field("mp", new A.MapType(keyField, valueField), 5), map.Build())));
        var schema = new Schema(0, [
            new NestedField(1, "st", new StructType([new NestedField(2, "a", IcebergType.Long, false)]), false),
            new NestedField(3, "ls", new ListType(4, IcebergType.Double, ElementRequired: false), false),
            new NestedField(5, "mp", new MapType(6, IcebergType.String, 7, IcebergType.Long, ValueRequired: false), false),
        ]);

        var batch = await ReadOneAsync(schema, file);

        var a = (Int64Array)((StructArray)batch.Column(0)).Fields[0];
        Assert.Equal([5L, null], [a.GetValue(0), a.GetValue(1)]);
        var elements = (DoubleArray)((ListArray)batch.Column(1)).Values;
        Assert.Equal([1.5, 2.5], elements.Values.ToArray());
        var values = (Int64Array)((MapArray)batch.Column(2)).Values;
        Assert.Equal([9L], values.Values.ToArray());
    }

    /// <summary>
    /// A deleted row's value is not promoted, inside a struct, list or map too (#1207 review). Rows kept around a delete
    /// can come back as slices of the decoded batch, whose nested children still hold the deleted row; its date 2300,
    /// past what timestamp_ns holds, must not fail the read.
    /// </summary>
    [Fact]
    public async Task ADeletedRowsNestedValueIsNotPromoted()
    {
        var far = new DateTime(2300, 1, 1);
        var near = new DateTime(2024, 2, 29);
        var dField = Field("d", A.Date32Type.Default, 3);
        var st = new StructArray(
            new A.StructType([dField]), 3, [new Date32Array.Builder().Append(near).Append(far).Append(near).Build()], ArrowBuffer.Empty);
        var elementField = Field("element", A.Date32Type.Default, 5);
        var list = new ListArray.Builder(elementField);
        foreach (var date in new[] { near, far, near })
        {
            list.Append();
            ((Date32Array.Builder)list.ValueBuilder).Append(date);
        }
        var keyField = new Field("key", A.Int32Type.Default, false, [new("PARQUET:field_id", "7")]);
        var valueField = Field("value", A.Date32Type.Default, 8);
        var map = new MapArray.Builder(new A.MapType(keyField, valueField));
        foreach (var date in new[] { near, far, near })
        {
            map.Append();
            ((Int32Array.Builder)map.KeyBuilder).Append(1);
            ((Date32Array.Builder)map.ValueBuilder).Append(date);
        }
        string file = await WriteAsync("deleted-far.parquet", Batch(
            (Int64Field("id", 1), Longs(0, 1, 2)),
            (Field("st", new A.StructType([dField]), 2), st),
            (Field("ls", new A.ListType(elementField), 4), list.Build()),
            (Field("mp", new A.MapType(keyField, valueField), 6), map.Build())));
        var deletes = await WritePositionDeletesAsync("deleted-far-deletes.parquet", [(file, 1)]);
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "st", new StructType([new NestedField(3, "d", IcebergType.TimestampNs, false)]), false),
            new NestedField(4, "ls", new ListType(5, IcebergType.TimestampNs, ElementRequired: false), false),
            new NestedField(6, "mp", new MapType(7, IcebergType.Int, 8, IcebergType.TimestampNs, ValueRequired: false), false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema, formatVersion: 3), _resolver);

        var batch = Joined(await DrainAsync(reader.ReadAsync(Task(file) with { Deletes = [new ScanDeleteFile(deletes, 0, 1)] }, schema)));

        Assert.Equal([0L, 2], Values((Int64Array)batch.Column(0)));
        long nanos = 19782 * 86_400_000_000_000L; // 2024-02-29
        var d = (TimestampArray)((StructArray)batch.Column(1)).Fields[0];
        Assert.Equal([nanos, nanos], [d.GetValue(0)!.Value, d.GetValue(1)!.Value]);
        var list2 = (ListArray)batch.Column(2);
        var elements = (TimestampArray)list2.Values;
        Assert.Equal([nanos, nanos], [elements.GetValue(list2.ValueOffsets[0])!.Value, elements.GetValue(list2.ValueOffsets[1])!.Value]);
        var map2 = (MapArray)batch.Column(3);
        var mapValues = (TimestampArray)map2.Values;
        Assert.Equal([nanos, nanos], [mapValues.GetValue(map2.ValueOffsets[0])!.Value, mapValues.GetValue(map2.ValueOffsets[1])!.Value]);
    }

    [Fact]
    public async Task AVariantColumnReadsAsAVariantAtAnyDepth()
    {
        var variants = new VariantArray.Builder();
        variants.Append(VariantValue.FromInt32(7));
        variants.AppendNull();
        variants.Append(VariantValue.Null);
        var nested = new VariantArray.Builder();
        nested.Append(VariantValue.FromString("x"));
        nested.Append(VariantValue.FromBoolean(true));
        nested.AppendNull();
        var nestedField = Field("v", Apache.Arrow.VariantType.Default, 5);
        var st = new StructArray(new A.StructType([nestedField]), 3, [nested.Build(allocator: null)], ArrowBuffer.Empty);
        string file = await WriteAsync("v.parquet", Batch(
            (Int64Field("id", 1), Longs(1, 2, 3)),
            (Field("v", Apache.Arrow.VariantType.Default, 2), variants.Build(allocator: null)),
            (Field("st", new A.StructType([nestedField]), 4), st)));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "v", IcebergType.Variant, false),
            new NestedField(3, "missing", IcebergType.Variant, false),
            new NestedField(4, "st", new StructType([new NestedField(5, "v", IcebergType.Variant, false)]), false),
        ]);

        var batch = await ReadOneAsync(schema, file);

        var v = Assert.IsType<VariantArray>(batch.Column(1));
        Assert.Equal(7, v.GetVariantValue(0).AsInt32());
        Assert.True(v.IsNull(1));
        // A variant holding null is not a null variant.
        Assert.False(v.IsNull(2));
        Assert.True(v.GetVariantValue(2).IsNull);
        var missing = Assert.IsType<VariantArray>(batch.Column(2));
        Assert.Equal(3, missing.NullCount);
        var inner = Assert.IsType<VariantArray>(((StructArray)batch.Column(3)).Fields[0]);
        Assert.Equal("x", inner.GetVariantValue(0).AsString());
        Assert.True(inner.GetVariantValue(1).AsBoolean());
        Assert.True(inner.IsNull(2));
    }

    [Fact]
    public async Task AStructWithoutTheVariantAnnotationIsNotReadAsAVariant()
    {
        var storage = new A.StructType([
            new Field("metadata", A.BinaryType.Default, false),
            new Field("value", A.BinaryType.Default, true),
        ]);
        var metadata = new BinaryArray.Builder().Append(new byte[] { 1, 0, 0 }).Build();
        var value = new BinaryArray.Builder().Append(new byte[] { 0 }).Build();
        string file = await WriteAsync("u.parquet", Batch(
            (Field("v", storage, 1), new StructArray(storage, 1, [metadata, value], ArrowBuffer.Empty))));

        var e = await Assert.ThrowsAsync<InvalidDataException>(
            () => ReadOneAsync(new Schema(0, [new NestedField(1, "v", IcebergType.Variant, false)]), file));
        Assert.Contains("VARIANT annotation", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AResidualDropsTheRowsItIsFalseOrNullFor()
    {
        // The file names the column "a"; the residual names it as the schema does.
        string file = await WriteAsync("r.parquet", Batch(
            (Int64Field("a", 1), new Int64Array.Builder().Append(1).Append(2).Append(3).AppendNull().Append(5).Build()),
            (Int64Field("b", 2), Longs(10, 20, 30, 40, 50))));
        var schema = new Schema(0, [
            new NestedField(1, "x", IcebergType.Long, false),
            new NestedField(2, "y", IcebergType.Long, false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(Task(file, residual: GreaterThan("x", 2L)), schema)));

        Assert.Equal([3L, 5L], Values((Int64Array)batch.Column(0)));
        Assert.Equal([30L, 50L], Values((Int64Array)batch.Column(1)));
    }

    [Fact]
    public async Task AResidualThatKeepsNoRowYieldsNoBatch()
    {
        string file = await WriteAsync("n.parquet", Batch((Int64Field("id", 1), Longs(1, 2))));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        Assert.Empty(await DrainAsync(reader.ReadAsync(Task(file, residual: GreaterThan("id", 2L)), schema)));
        Assert.Empty(await DrainAsync(reader.ReadAsync(Task(file, residual: EngineeredWood.Expressions.Expressions.False), schema)));
        var all = Assert.Single(await DrainAsync(reader.ReadAsync(Task(file, residual: GreaterThan("id", 0L)), schema)));
        Assert.Equal([1L, 2L], Values((Int64Array)all.Column(0)));
    }

    [Fact]
    public async Task AResidualOverConstantsAloneFiltersTheFilesRows()
    {
        // Nothing is read from the file: p is its identity partition value, q a column it does not hold (null).
        string file = await WriteAsync("c.parquet", Batch((Int64Field("id", 9), Longs(1, 2, 3))));
        var schema = new Schema(0, [
            new NestedField(1, "p", IcebergType.Long, false),
            new NestedField(2, "q", IcebergType.Long, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "p", Transform.Identity)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema, spec), _resolver);
        var task = Task(file) with
        {
            File = DataFile(file) with { Partition = new PartitionData([new PartitionValue(1000, "p", IcebergType.Long, 7L)]) },
        };

        var kept = Assert.Single(await DrainAsync(reader.ReadAsync(task with { Residual = Equal("p", 7L) }, schema)));
        Assert.Equal(3, kept.Length);
        Assert.Empty(await DrainAsync(reader.ReadAsync(task with { Residual = Equal("p", 8L) }, schema)));
        Assert.Empty(await DrainAsync(reader.ReadAsync(task with { Residual = Equal("q", 1L) }, schema)));
    }

    [Fact]
    public async Task AResidualNamingAColumnTheSchemaToReadDropsIsRefused()
    {
        string file = await WriteAsync("m.parquet", Batch((Int64Field("id", 1), Longs(1)), (Int64Field("v", 2), Longs(2))));
        var full = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "v", IcebergType.Long, false),
        ]);
        var projected = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(full), _resolver);

        var e = await Assert.ThrowsAsync<ArgumentException>(
            () => DrainAsync(reader.ReadAsync(Task(file, residual: GreaterThan("v", 0L)), projected)));
        Assert.Equal("schema", e.ParamName);
        Assert.Contains("'v'", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AUuidResidualComparesTheUuidsBytesUnsigned()
    {
        // Ordered as their canonical text orders, which is the unsigned bytes' order (Java's signed halves would put
        // the 8... uuid first).
        string[] uuids = ["00000000-0000-0000-0000-000000000001", "7fffffff-ffff-ffff-ffff-ffffffffffff", "80000000-0000-0000-0000-000000000000"];
        string file = await WriteAsync("u.parquet", Batch(
            (Int64Field("id", 1), Longs(1, 2, 3)),
            (Field("u", new A.FixedSizeBinaryType(16), 2), Uuids(uuids))));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "u", IcebergType.Uuid, false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        async Task<long[]> Ids(Predicate residual)
        {
            var batches = await DrainAsync(reader.ReadAsync(Task(file, residual: residual), schema));
            return batches.SelectMany(b => Values((Int64Array)b.Column(0))).ToArray();
        }

        var u = new UnboundReference("u");
        Assert.Equal(new long[] { 2L }, await Ids(new ComparisonPredicate(u, ComparisonOperator.Equal, Literal(uuids[1]))));
        Assert.Equal(new long[] { 3L }, await Ids(new ComparisonPredicate(Literal(uuids[1]), ComparisonOperator.LessThan, u)));
        Assert.Equal(new long[] { 1L, 2L }, await Ids(new ComparisonPredicate(u, ComparisonOperator.LessThan, Literal(uuids[2]))));
        Assert.Equal(new long[] { 3L }, await Ids(new ComparisonPredicate(
            u, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(Guid.Parse(uuids[2]))))));
        Assert.Equal(new long[] { 1L, 3L }, await Ids(new SetPredicate(u, [LiteralValue.Of(uuids[0]), LiteralValue.Of(uuids[2])], SetOperator.In)));
        Assert.Empty(await Ids(new UnaryPredicate(u, UnaryOperator.IsNull)));

        // Spark compares the text, so an upper-case literal matches nothing there; Java parses it. Neither is guessed.
        await Assert.ThrowsAsync<NotSupportedException>(() => Ids(new ComparisonPredicate(
            u, ComparisonOperator.Equal, Literal(uuids[1].ToUpperInvariant()))));
        await Assert.ThrowsAsync<NotSupportedException>(() => Ids(new ComparisonPredicate(
            u, ComparisonOperator.StartsWith, Literal("7f"))));
        await Assert.ThrowsAsync<NotSupportedException>(() => Ids(new ComparisonPredicate(
            u, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(7L)))));

        static LiteralExpression Literal(string text) => new(LiteralValue.Of(text));
    }

    [Fact]
    public async Task AUuidColumnKeepsItsRulesThroughABoundReference()
    {
        string[] uuids = ["00000000-0000-0000-0000-000000000001", "7fffffff-ffff-ffff-ffff-ffffffffffff", "80000000-0000-0000-0000-000000000000"];
        string file = await WriteAsync("bu.parquet", Batch(
            (Int64Field("id", 1), Longs(1, 2, 3)),
            (Field("u", new A.FixedSizeBinaryType(16), 2), Uuids(uuids))));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "u", IcebergType.Uuid, false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        async Task<long[]> Ids(Predicate residual)
        {
            var batches = await DrainAsync(reader.ReadAsync(Task(file, residual: residual), schema));
            return batches.SelectMany(b => Values((Int64Array)b.Column(0))).ToArray();
        }

        var u = IcebergExpressions.Ref(2, "u");
        Assert.Equal(new long[] { 2L }, await Ids(new ComparisonPredicate(u, ComparisonOperator.Equal, Literal(uuids[1]))));
        Assert.Equal(new long[] { 3L }, await Ids(new ComparisonPredicate(Literal(uuids[1]), ComparisonOperator.LessThan, u)));
        Assert.Equal(new long[] { 3L }, await Ids(new ComparisonPredicate(
            u, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(Guid.Parse(uuids[2]))))));
        Assert.Equal(new long[] { 1L, 3L }, await Ids(new SetPredicate(u, [LiteralValue.Of(uuids[0]), LiteralValue.Of(uuids[2])], SetOperator.In)));
        Assert.Equal(new long[] { 1L, 2L, 3L }, await Ids(new ComparisonPredicate(u, ComparisonOperator.Equal, new UnboundReference("u"))));
        Assert.Empty(await Ids(new UnaryPredicate(u, UnaryOperator.IsNull)));

        // Refused as a uuid named by its path is, and saying why.
        var upper = await Assert.ThrowsAsync<NotSupportedException>(() => Ids(new ComparisonPredicate(
            u, ComparisonOperator.Equal, Literal(uuids[1].ToUpperInvariant()))));
        Assert.Contains("compares uuid column 'u' with", upper.Message, StringComparison.Ordinal);
        var prefix = await Assert.ThrowsAsync<NotSupportedException>(() => Ids(new ComparisonPredicate(
            u, ComparisonOperator.StartsWith, Literal("7f"))));
        Assert.Contains("uses uuid column 'u' other than", prefix.Message, StringComparison.Ordinal);
        await Assert.ThrowsAsync<NotSupportedException>(() => Ids(new ComparisonPredicate(
            u, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(7L)))));
        await Assert.ThrowsAsync<NotSupportedException>(() => Ids(new SetPredicate(
            u, new Expression[] { new FunctionCall("upper", [Literal(uuids[0])]) }, SetOperator.In)));

        static LiteralExpression Literal(string text) => new(LiteralValue.Of(text));
    }

    [Fact]
    public async Task AFixedResidualComparesTheBytes()
    {
        var bytes = new byte[] { 0x00, 0x01, 0xFF, 0x00 };
        var fixedArray = new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
            new A.FixedSizeBinaryType(2), 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
        string file = await WriteAsync("x.parquet", Batch((Int64Field("id", 1), Longs(1, 2)), (Field("fx", new A.FixedSizeBinaryType(2), 2), fixedArray)));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "fx", IcebergType.Fixed(2), false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var residual = new ComparisonPredicate(
            new UnboundReference("fx"), ComparisonOperator.GreaterThan, new LiteralExpression(LiteralValue.Of(new byte[] { 0x80, 0x00 })));

        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(Task(file, residual: residual), schema)));

        Assert.Equal([2L], Values((Int64Array)batch.Column(0)));
    }

    [Fact]
    public async Task AFixedColumnComparedWithAStringReadsTheStringsBytes()
    {
        // Spark reads an Iceberg fixed as binary and casts a string compared with it to its UTF-8 bytes.
        var fixedArray = new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
            new A.FixedSizeBinaryType(2), 2, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer("ABCD"u8.ToArray())]));
        string file = await WriteAsync("s.parquet", Batch((Int64Field("id", 1), Longs(1, 2)), (Field("fx", new A.FixedSizeBinaryType(2), 2), fixedArray)));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "fx", IcebergType.Fixed(2), false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var residual = new ComparisonPredicate(
            new UnboundReference("fx"), ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of("CD")));

        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(Task(file, residual: residual), schema)));

        Assert.Equal([2L], Values((Int64Array)batch.Column(0)));
    }

    [Fact]
    public async Task AResidualResolvesNamesCaseSensitivelyAsIcebergDoes()
    {
        // a and A are distinct Iceberg fields, as are st.x and st.X; the evaluator alone would call each pair ambiguous.
        var x = new Int64Array.Builder().Append(1).Append(0).Build();
        var upperX = new Int64Array.Builder().Append(0).Append(1).Build();
        var st = new StructArray(
            new A.StructType([Int64Field("x", 4), Int64Field("X", 5)]), 2, [x, upperX], ArrowBuffer.Empty);
        string file = await WriteAsync("k.parquet", Batch(
            (Int64Field("a", 1), Longs(1, 0)),
            (Int64Field("A", 2), Longs(0, 1)),
            (Field("st", st.Data.DataType, 3), st)));
        var schema = new Schema(0, [
            new NestedField(1, "a", IcebergType.Long, false),
            new NestedField(2, "A", IcebergType.Long, false),
            new NestedField(3, "st", new StructType([
                new NestedField(4, "x", IcebergType.Long, false),
                new NestedField(5, "X", IcebergType.Long, false),
            ]), false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        async Task<long[]> Lower(params string[] path)
        {
            var residual = new ComparisonPredicate(
                UnboundReference.FromParts(path), ComparisonOperator.GreaterThan, new LiteralExpression(LiteralValue.Of(0L)));
            var batches = await DrainAsync(reader.ReadAsync(Task(file, residual: residual), schema));
            return batches.SelectMany(b => Values((Int64Array)b.Column(0))).ToArray();
        }

        Assert.Equal(new long[] { 1L }, await Lower("a"));
        Assert.Equal(new long[] { 0L }, await Lower("A"));
        Assert.Equal(new long[] { 1L }, await Lower("st", "x"));
        Assert.Equal(new long[] { 0L }, await Lower("st", "X"));
    }

    [Fact]
    public async Task ATimeOrNanosecondColumnIsOnlyTestedForNull()
    {
        // The evaluator has no time values and reads a timestamp to 100 ns ticks: 1 ns past the epoch would compare
        // equal to it.
        var nsData = new ArrayData(new A.TimestampType(A.TimeUnit.Nanosecond, (string?)null), 2, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(new long[] { 0, 1 }.SelectMany(BitConverter.GetBytes).ToArray())]);
        var timeData = new ArrayData(new A.Time64Type(A.TimeUnit.Microsecond), 2, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(new long[] { 0, 1 }.SelectMany(BitConverter.GetBytes).ToArray())]);
        string file = await WriteAsync("t.parquet", Batch(
            (Field("ts", nsData.DataType, 1), new TimestampArray(nsData)),
            (Field("t", timeData.DataType, 2), new Time64Array(timeData))));
        var schema = new Schema(0, [
            new NestedField(1, "ts", IcebergType.TimestampNs, false),
            new NestedField(2, "t", IcebergType.Time, false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema, formatVersion: 3), _resolver);

        foreach (var column in new[] { "ts", "t" })
        {
            var batch = Assert.Single(await DrainAsync(reader.ReadAsync(
                Task(file, residual: new UnaryPredicate(new UnboundReference(column), UnaryOperator.IsNotNull)), schema)));
            Assert.Equal(2, batch.Length);
            Assert.Empty(await DrainAsync(reader.ReadAsync(
                Task(file, residual: new UnaryPredicate(new UnboundReference(column), UnaryOperator.IsNull)), schema)));
            var e = await Assert.ThrowsAsync<NotSupportedException>(() => DrainAsync(reader.ReadAsync(
                Task(file, residual: new ComparisonPredicate(
                    new UnboundReference(column), ComparisonOperator.GreaterThan, new LiteralExpression(LiteralValue.Of(0L)))),
                schema)));
            // The reason given is the column's type, not a uuid's rules.
            Assert.Contains($"{(column == "t" ? "time" : "timestamp_ns")} column '{column}' other than in a null test", e.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("uuid", e.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ABoundReferenceResolvesByFieldId_UnderTheSameRules()
    {
        // The case-sensitive schema of AResidualResolvesNamesCaseSensitivelyAsIcebergDoes, named by id (#1118).
        var x = new Int64Array.Builder().Append(1).Append(0).Build();
        var upperX = new Int64Array.Builder().Append(0).Append(1).Build();
        var st = new StructArray(
            new A.StructType([Int64Field("x", 4), Int64Field("X", 5)]), 2, [x, upperX], ArrowBuffer.Empty);
        string file = await WriteAsync("b.parquet", Batch(
            (Int64Field("a", 1), Longs(1, 0)),
            (Int64Field("A", 2), Longs(0, 1)),
            (Field("st", st.Data.DataType, 3), st)));
        var schema = new Schema(0, [
            new NestedField(1, "a", IcebergType.Long, false),
            new NestedField(2, "A", IcebergType.Long, false),
            new NestedField(3, "st", new StructType([
                new NestedField(4, "x", IcebergType.Long, false),
                new NestedField(5, "X", IcebergType.Long, false),
            ]), false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        Task<List<RecordBatch>> Read(Expression reference, Schema? read = null) => DrainAsync(reader.ReadAsync(
            Task(file, residual: new ComparisonPredicate(reference, ComparisonOperator.GreaterThan, new LiteralExpression(LiteralValue.Of(0L)))),
            read ?? schema));
        async Task<long[]> Lower(Expression reference) =>
            (await Read(reference)).SelectMany(b => Values((Int64Array)b.Column(0))).ToArray();

        Assert.Equal(new long[] { 1L }, await Lower(IcebergExpressions.Ref(1, "a")));
        Assert.Equal(new long[] { 0L }, await Lower(IcebergExpressions.Ref(2, "A")));
        Assert.Equal(new long[] { 1L }, await Lower(IcebergExpressions.Ref(4, "st.x")));
        Assert.Equal(new long[] { 0L }, await Lower(IcebergExpressions.Ref(5, "st.X")));
        // In a null test and inside a function too.
        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(
            Task(file, residual: new UnaryPredicate(IcebergExpressions.Ref(5, "st.X"), UnaryOperator.IsNotNull)), schema)));
        Assert.Equal(2, batch.Length);
        batch = Assert.Single(await DrainAsync(reader.ReadAsync(Task(file, residual: new ComparisonPredicate(
            new FunctionCall("negative", [IcebergExpressions.Ref(2, "A")]), ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(-1L)))), schema)));
        Assert.Equal([0L], Values((Int64Array)batch.Column(0)));

        // A name that is not the id's field's is refused, naming both: the halves must not name two columns.
        var mismatch = await Assert.ThrowsAsync<ArgumentException>(() => Read(IcebergExpressions.Ref(2, "a")));
        Assert.Contains("field id 2, which is 'A'", mismatch.Message, StringComparison.Ordinal);
        mismatch = await Assert.ThrowsAsync<ArgumentException>(() => Read(IcebergExpressions.Ref(5, "X")));
        Assert.Contains("field id 5, which is 'st.X'", mismatch.Message, StringComparison.Ordinal);

        // An id the schema to read does not have (unknown, or projected away) is named.
        var unknown = await Assert.ThrowsAsync<ArgumentException>(() => Read(IcebergExpressions.Ref(99, "a")));
        Assert.Equal("schema", unknown.ParamName);
        Assert.Contains("'a#99'", unknown.Message, StringComparison.Ordinal);
        Assert.Contains("field id 99", unknown.InnerException!.Message, StringComparison.Ordinal);
        var projected = new Schema(0, [schema.Fields[0]]);
        unknown = await Assert.ThrowsAsync<ArgumentException>(() => Read(IcebergExpressions.Ref(2, "A"), projected));
        Assert.Contains("'A#2'", unknown.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Equality-delete files remove the rows whose equality fields equal one of their rows, as Iceberg Java compares
    /// them: a null equals a null and a NaN any NaN, but <c>-0.0</c> is not <c>0.0</c>. Files with the same
    /// <c>equality_ids</c> pool their rows; files with other ids each delete on their own fields. A delete file holding a
    /// column at a type since promoted (int for a long) matches at the promoted type.
    /// </summary>
    [Fact]
    public async Task EqualityDeleteFilesRemoveTheRowsTheyMatch()
    {
        string file = await WriteAsync("eq.parquet", Batch(
            (Int64Field("id", 1), Longs(0, 1, 2, 3, 4, 5, 6, 7)),
            (Field("name", A.StringType.Default, 2), Strings("a", "b", null, "c", "a", "d", "e", "f")),
            (Field("score", A.DoubleType.Default, 3), Doubles(1, 2, 3, double.NaN, 0.0, -0.0, 7, 8))));
        var schema = Schema3();
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        // By id, written as int: deletes 1 and 7; 9 matches nothing.
        var byId = await WriteEqualityDeletesAsync("by-id.parquet", [1], (Field("id", A.Int32Type.Default, 1), Ints(1, 9)));
        var byIdToo = await WriteEqualityDeletesAsync("by-id-2.parquet", [1], (Int64Field("id", 1), Longs(7)));
        // By (name, score): (null, 3) deletes 2, ("c", NaN) deletes 3, ("d", 0.0) does not delete -0.0's row 5,
        // ("a", 2) matches no row.
        var byNameScore = await WriteEqualityDeletesAsync("by-name-score.parquet", [3, 2],
            (Field("name", A.StringType.Default, 2), Strings(null, "c", "d", "a")),
            (Field("score", A.DoubleType.Default, 3), Doubles(3, BitConverter.Int64BitsToDouble(unchecked((long)0xFFF8000000000001)), 0.0, 2)));
        var task = Task(file) with
        {
            Deletes = [new ScanDeleteFile(byId, 0, 2), new ScanDeleteFile(byIdToo, 0, 2), new ScanDeleteFile(byNameScore, 0, 2)],
        };

        var batches = await DrainAsync(reader.ReadAsync(task, schema));
        Assert.Equal([0L, 4, 5, 6], batches.SelectMany(b => Values((Int64Array)b.Column(0))));

        // The equality fields are read even when the schema to read leaves them out, and are not returned.
        var nameOnly = new Schema(0, [schema.Fields[1]]);
        batches = await DrainAsync(reader.ReadAsync(task, nameOnly));
        var batch = Joined(batches);
        Assert.Equal(1, batch.ColumnCount);
        Assert.Equal(["a", "a", "d", "e"], Enumerable.Range(0, batch.Length).Select(i => ((StringArray)batch.Column(0)).GetString(i)));

        // With nothing to read but the equality fields, and with a residual.
        Assert.Equal(4, (await DrainAsync(reader.ReadAsync(task, new Schema(0, [])))).Sum(b => b.Length));
        var filtered = await DrainAsync(reader.ReadAsync(task with { Residual = GreaterThan("id", 4) }, schema));
        Assert.Equal([5L, 6], filtered.SelectMany(b => Values((Int64Array)b.Column(0))));
    }

    /// <summary>A task's position deletes and equality deletes both apply.</summary>
    [Fact]
    public async Task PositionAndEqualityDeletesApplyTogether()
    {
        string file = await WriteAsync(
            "both.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))), rowGroupMaxRows: 4);
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var positions = await WritePositionDeletesAsync("both-pos.parquet", [(file, 0), (file, 4), (file, 5), (file, 6), (file, 7)]);
        var equality = await WriteEqualityDeletesAsync("both-eq.parquet", [1], (Int64Field("id", 1), Longs(2, 9)));
        var task = Task(file) with { Deletes = [new ScanDeleteFile(positions, 0, 2), new ScanDeleteFile(equality, 0, 2)] };

        var batches = await DrainAsync(reader.ReadAsync(task, schema));
        Assert.Equal([1L, 3, 8], batches.SelectMany(b => Values((Int64Array)b.Column(0))));
    }

    /// <summary>
    /// An equality-delete file that lacks one of its fields reads it as its default or null; one whose rows are all
    /// null in a field deletes the rows null in it.
    /// </summary>
    [Fact]
    public async Task AnEqualityFieldTheDeleteFileLacksReadsAsItsDefault()
    {
        string file = await WriteAsync("eqdef.parquet", Batch(
            (Int64Field("id", 1), Longs(0, 1, 2)),
            (Field("name", A.StringType.Default, 2), Strings("a", null, "b"))));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false), new NestedField(2, "name", IcebergType.String, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var lacking = await WriteEqualityDeletesAsync("lacking.parquet", [2], (Int64Field("other", 99), Longs(5)));
        var task = Task(file) with { Deletes = [new ScanDeleteFile(lacking, 0, 2)] };

        Assert.Equal([0L, 2], (await DrainAsync(reader.ReadAsync(task, schema))).SelectMany(b => Values((Int64Array)b.Column(0))));
    }

    /// <summary>
    /// An equality field neither the schema to read nor the current schema holds is taken from the newest schema that
    /// does, by schema id, though the metadata lists its schemas out of order: here schema 1 (field 1 a long) is listed
    /// before schema 0 (field 1 an int), and schema 2 dropped it. Taking schema 0's int would refuse the long delete
    /// column as a narrowing.
    /// </summary>
    [Fact]
    public async Task AnEqualityFieldTheCurrentSchemaDroppedComesFromTheNewestSchemaById()
    {
        string file = await WriteAsync("eqdropped.parquet", Batch(
            (Int64Field("k", 1), Longs(4, 5, 6)),
            (Field("name", A.StringType.Default, 2), Strings("a", "b", "c"))));
        var name = new NestedField(2, "name", IcebergType.String, false);
        var current = new Schema(2, [name]);
        var metadata = TableMetadata.Create(current) with
        {
            Schemas = [
                new Schema(1, [new NestedField(1, "k", IcebergType.Long, false), name]),
                new Schema(0, [new NestedField(1, "k", IcebergType.Int, false), name]),
                current,
            ],
            CurrentSchemaId = 2,
        };
        var reader = new IcebergTableReader(metadata, _resolver);
        var deletes = await WriteEqualityDeletesAsync("eqdropped-deletes.parquet", [1], (Int64Field("k", 1), Longs(5)));
        var task = Task(file) with { Deletes = [new ScanDeleteFile(deletes, 0, 2)] };

        var batch = Joined(await DrainAsync(reader.ReadAsync(task, current)));
        Assert.Equal(["a", "c"], Enumerable.Range(0, batch.Length).Select(i => ((StringArray)batch.Column(0)).GetString(i)));
    }

    /// <summary>
    /// Equality deletes pushed into the Parquet row filter (#1057 part 1) keep exactly the rows that applying them to
    /// the batches read keeps: single-field groups (answered from the dictionary when the key column has one) and a
    /// multi-field group, over nulls, NaN and <c>-0.0</c>, across row groups, with or without the equality fields
    /// returned, with <c>_pos</c>, and together with a deletion vector.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PushedDownEqualityDeletesKeepTheRowsAppliedOnesKeep(bool dictionary)
    {
        const int rows = 3000;
        var ids = Enumerable.Range(0, rows).Select(i => (long)i).ToArray();
        var cats = Enumerable.Range(0, rows).Select(i => i % 23 == 0 ? null : "c" + (i * 7 % 20)).ToArray();
        var qtys = Enumerable.Range(0, rows).Select(i => i % 31 == 0 ? (int?)null : i * 13 % 50).ToArray();
        var scores = Enumerable.Range(0, rows)
            .Select(i => (i % 5) switch { 0 => double.NaN, 1 => -0.0, 2 => 0.0, _ => i % 9 }).ToArray();
        string file = await WriteAsync($"push-{dictionary}.parquet", Batch(
                (Int64Field("id", 1), Longs(ids)),
                (Field("cat", A.StringType.Default, 2), Strings(cats)),
                (Field("qty", A.Int32Type.Default, 3), NullableInts(qtys)),
                (Field("score", A.DoubleType.Default, 4), Doubles(scores))),
            rowGroupMaxRows: 1000, dictionary: dictionary);
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "cat", IcebergType.String, false),
            new NestedField(3, "qty", IcebergType.Int, false),
            new NestedField(4, "score", IcebergType.Double, false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        var byCat = await WriteEqualityDeletesAsync($"pcat-{dictionary}.parquet", [2],
            (Field("cat", A.StringType.Default, 2), Strings("c3", null, "c17", "zz")));
        var byQtyScore = await WriteEqualityDeletesAsync($"pqs-{dictionary}.parquet", [3, 4],
            (Field("qty", A.Int32Type.Default, 3), NullableInts(null, 4, 9, 11)),
            (Field("score", A.DoubleType.Default, 4), Doubles(double.NaN, 0.0, -0.0, 7)));
        var byId = await WriteEqualityDeletesAsync($"pid-{dictionary}.parquet", [1], (Int64Field("id", 1), Longs(5, 999, 1000, 2999, 7777)));
        var dv = await WriteDeletionVectorAsync($"push-{dictionary}.bin", file, [0L, 1, 2, 1500, 2998], prefix: [1]);

        var reads = new[]
        {
            schema,
            new Schema(0, [schema.Fields[0]]), // the equality fields read only for the deletes
            new Schema(0, [schema.Fields[1], MetadataColumns.RowPosition]),
            new Schema(0, []),
        };
        var deleteSets = new ScanDeleteFile[][]
        {
            [new(byCat, 0, 2)],
            [new(byQtyScore, 0, 2)],
            [new(byCat, 0, 2), new(byQtyScore, 0, 2), new(byId, 0, 2)],
            [new(byCat, 0, 2), new(byQtyScore, 0, 2), new(dv, 0, 1)],
        };
        foreach (var deletes in deleteSets)
        {
            foreach (var read in reads)
            {
                var task = Task(file) with { Deletes = deletes };
                var pushed = await ReadBothWaysAsync(reader, task, read);
                Assert.InRange(pushed.Count, 1, rows - 1);
            }
        }

        // The kept rows, checked by hand for the multi-field group: (null, NaN), (4, 0.0), (9, -0.0), (11, 7).
        var kept = await ReadBothWaysAsync(reader, Task(file) with { Deletes = [new(byQtyScore, 0, 2)] }, new Schema(0, [schema.Fields[0]]));
        var expected = Enumerable.Range(0, rows).Where(i => !(
            (qtys[i] is null && double.IsNaN(scores[i]))
            || (qtys[i] == 4 && BitConverter.DoubleToInt64Bits(scores[i]) == 0)
            || (qtys[i] == 9 && BitConverter.DoubleToInt64Bits(scores[i]) == BitConverter.DoubleToInt64Bits(-0.0))
            || (qtys[i] == 11 && scores[i] == 7))).Select(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(expected, kept);
    }

    /// <summary>
    /// A pushed-down equality delete is asked about the file's own values, so it promotes them before probing: an int
    /// column of a field since promoted to long matches long delete keys (one past int's range matches nothing), a float
    /// column of a double field matches a delete key only at the float's exact double value, and a date column of a
    /// timestamp field matches midnight. With and without the key's dictionary.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PushedDownEqualityDeletesPromoteTheFilesTypes(bool dictionary)
    {
        // 100 repeats of 8 rows: few enough distinct values for the writer to keep a dictionary when it may.
        const int repeats = 100;
        int[] k = [1, 2, 3, 1, 2, 3, int.MaxValue, -1];
        float[] f = [0.1f, 0.5f, 1.5f, 0.1f, 0.5f, 1.5f, 2f, 3f];
        int[] d = [0, 1, 2, 3, 0, 1, 2, 3];
        string file = await WriteAsync($"prom-{dictionary}.parquet", Batch(
                (Field("k", A.Int32Type.Default, 1), Ints(Repeat(k))),
                (Field("f", A.FloatType.Default, 2), Floats(Repeat(f))),
                (Field("d", A.Date32Type.Default, 3), Dates(Repeat(d)))),
            dictionary: dictionary);
        var schema = new Schema(0, [
            new NestedField(1, "k", IcebergType.Long, false),
            new NestedField(2, "f", IcebergType.Double, false),
            new NestedField(3, "d", IcebergType.Timestamp, false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema, formatVersion: 3), _resolver);

        async Task<int[]> KeptAsync(DataFile deletes)
        {
            var rows = await ReadBothWaysAsync(reader, Task(file) with { Deletes = [new ScanDeleteFile(deletes, 0, 2)] },
                new Schema(0, [schema.Fields[0], MetadataColumns.RowPosition]));
            return rows.Select(r => int.Parse(r.Split('|')[1], System.Globalization.CultureInfo.InvariantCulture) % k.Length).ToArray();
        }

        // Longs 2, 2^31 (past int's range: no row holds it) and int.MaxValue.
        var longs = await WriteEqualityDeletesAsync($"prom-k-{dictionary}.parquet", [1],
            (Int64Field("k", 1), Longs(2, 1L << 31, int.MaxValue)));
        Assert.Equal(Repeat([0, 2, 3, 5, 7]), await KeptAsync(longs));

        // 0.1 as a double is not 0.1f widened; 0.5 is.
        var doubles = await WriteEqualityDeletesAsync($"prom-f-{dictionary}.parquet", [2],
            (Field("f", A.DoubleType.Default, 2), Doubles(0.1, 0.5)));
        Assert.Equal(Repeat([0, 2, 3, 5, 6, 7]), await KeptAsync(doubles));

        // Midnight of day 1 matches the date 1; a microsecond past day 2 matches nothing.
        var timestamps = await WriteEqualityDeletesAsync($"prom-d-{dictionary}.parquet", [3],
            (Field("d", new A.TimestampType(A.TimeUnit.Microsecond, (string?)null), 3), Timestamps(86_400_000_000L, 2 * 86_400_000_000L + 1)));
        Assert.Equal(Repeat([0, 2, 3, 4, 6, 7]), await KeptAsync(timestamps));

        static T[] Repeat<T>(T[] values) => Enumerable.Range(0, repeats).SelectMany(_ => values).ToArray();
    }

    /// <summary>
    /// An equality field every row of the file holds the same value of (an identity-partition value, or a field the file
    /// lacks, which reads as its <c>initial-default</c> or null) is answered once for the file: a group of only such
    /// fields deletes every row or none. In a group with a column of the file, it narrows the delete rows that column
    /// is asked about.
    /// </summary>
    [Fact]
    public async Task FileConstantEqualityFieldsAreAnsweredOncePerFile()
    {
        string file = await WriteAsync("const.parquet", Batch(
            (Int64Field("id", 1), Longs(0, 1, 2, 3)),
            (Int64Field("p", 2), Longs(99, 99, 99, 99)))); // the partition value wins over the file's column
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "p", IcebergType.Long, false),
            new NestedField(3, "added", IcebergType.Int, false, InitialDefault: Json("34")),
            new NestedField(4, "absent", IcebergType.String, false),
        ]);
        var spec = new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema, spec, formatVersion: 3), _resolver);
        var task = Task(file) with
        {
            File = DataFile(file) with { Partition = new PartitionData([new PartitionValue(1000, "p", IcebergType.Long, 7L)]) },
        };

        async Task<string[]> KeptAsync(params DataFile[] deletes) =>
            (await ReadBothWaysAsync(reader, task with { Deletes = deletes.Select(d => new ScanDeleteFile(d, 0, 2)).ToList() },
                new Schema(0, [schema.Fields[0]]))).ToArray();

        var p7 = await WriteEqualityDeletesAsync("c-p7.parquet", [2], (Int64Field("p", 2), Longs(7)));
        var p99 = await WriteEqualityDeletesAsync("c-p99.parquet", [2], (Int64Field("p", 2), Longs(99, 8)));
        Assert.Empty(await KeptAsync(p7));
        Assert.Equal(["0", "1", "2", "3"], await KeptAsync(p99));

        var added34 = await WriteEqualityDeletesAsync("c-a34.parquet", [3], (Field("added", A.Int32Type.Default, 3), Ints(34)));
        var addedNull = await WriteEqualityDeletesAsync("c-anull.parquet", [3], (Field("added", A.Int32Type.Default, 3), NullableInts(null, 35)));
        Assert.Empty(await KeptAsync(added34));
        Assert.Equal(4, (await KeptAsync(addedNull)).Length);

        var absentNull = await WriteEqualityDeletesAsync("c-bnull.parquet", [4], (Field("absent", A.StringType.Default, 4), Strings([null])));
        var absentX = await WriteEqualityDeletesAsync("c-bx.parquet", [4], (Field("absent", A.StringType.Default, 4), Strings("x")));
        Assert.Empty(await KeptAsync(absentNull));
        Assert.Equal(4, (await KeptAsync(absentX)).Length);

        // (p, id): only the delete rows whose p is 7 apply, to the rows with their id.
        var pAndId = await WriteEqualityDeletesAsync("c-pid.parquet", [1, 2],
            (Int64Field("id", 1), Longs(1, 2, 3)),
            (Int64Field("p", 2), Longs(7, 99, 7)));
        Assert.Equal(["0", "2"], await KeptAsync(pAndId));
        // A constant group that deletes nothing leaves the other groups to delete.
        Assert.Equal(["0", "2"], await KeptAsync(pAndId, p99, absentX));
    }

    /// <summary>
    /// Pushed-down equality deletes apply together with a task's position-delete files, and with the rows of a file
    /// whose ids come from the name mapping.
    /// </summary>
    [Fact]
    public async Task PushedDownEqualityDeletesApplyWithPositionDeletesAndNameMapping()
    {
        string file = await WriteAsync(
            "pm.parquet", Batch((new Field("old", A.Int64Type.Default, true), Longs(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))), rowGroupMaxRows: 4);
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var mapping = new Dictionary<string, string> { ["schema.name-mapping.default"] = """[{"field-id": 1, "names": ["old"]}]""" };
        var reader = new IcebergTableReader(TableMetadata.Create(schema, properties: mapping), _resolver);
        var positions = await WritePositionDeletesAsync("pm-pos.parquet", [(file, 0), (file, 4), (file, 5)]);
        var equality = await WriteEqualityDeletesAsync("pm-eq.parquet", [1], (Int64Field("id", 1), Longs(2, 6, 9)));
        var task = Task(file) with { Deletes = [new ScanDeleteFile(positions, 0, 2), new ScanDeleteFile(equality, 0, 2)] };

        var withPositions = new Schema(0, [schema.Fields[0], MetadataColumns.RowPosition]);
        Assert.Equal(["1|1", "3|3", "7|7", "8|8"], await ReadBothWaysAsync(reader, task, withPositions));
    }

    /// <summary>
    /// A reader reads an equality-delete file shared by several data files once (#1057 part 4), whether its tasks are
    /// read one after another or at the same time, and whether the deletes are pushed down or applied afterwards. Files
    /// with the same <c>equality_ids</c> are read once each, and their union once per list of files; the rows are those
    /// read without the cache.
    /// </summary>
    [Fact]
    public async Task ASharedEqualityDeleteFileIsReadOncePerReader()
    {
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var files = new List<string>();
        for (int f = 0; f < 4; f++)
            files.Add(await WriteAsync($"shared-{f}.parquet", Batch((Int64Field("id", 1), Longs(Enumerable.Range(10 * f, 10).Select(i => (long)i).ToArray())))));
        var partition = await WriteEqualityDeletesAsync("shared-eq.parquet", [1], (Int64Field("id", 1), Longs(1, 12, 23, 34)));
        var later = await WriteEqualityDeletesAsync("shared-eq-2.parquet", [1], (Int64Field("id", 1), Longs(25, 35)));
        // The last two files are older than the second delete file as well: their lists are the same two files.
        var tasks = files.Select((file, f) => Task(file) with
        {
            Deletes = f < 2
                ? [new ScanDeleteFile(partition, 0, 2)]
                : [new ScanDeleteFile(partition, 0, 2), new ScanDeleteFile(later, 0, 3)],
        }).ToList();

        async Task<List<long>> ReadAllAsync(IcebergTableReader reader, bool together)
        {
            var reads = new List<Task<List<RecordBatch>>>();
            foreach (var task in tasks)
            {
                var read = DrainAsync(reader.ReadAsync(task, schema));
                if (!together)
                    await read;
                reads.Add(read);
            }
            return (await System.Threading.Tasks.Task.WhenAll(reads)).SelectMany(b => b).SelectMany(b => Values((Int64Array)b.Column(0))).OrderBy(v => v).ToList();
        }

        var uncached = new IcebergTableReader(TableMetadata.Create(schema), _resolver) { EqualityDeleteCache = null };
        var expected = await ReadAllAsync(uncached, together: false);
        Assert.Equal(40 - 6, expected.Count);
        Assert.DoesNotContain(25L, expected);

        foreach (bool together in new[] { false, true })
        {
            foreach (bool pushDown in new[] { true, false })
            {
                var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver) { PushesEqualityDeletes = pushDown };
                Assert.Equal(expected, await ReadAllAsync(reader, together));
                Assert.Equal(expected, await ReadAllAsync(reader, together));
                // The first file, the second, and their union.
                Assert.Equal(3, reader.EqualityDeleteCache!.Loads);
                Assert.Equal(3, reader.EqualityDeleteCache.Count);
            }
        }
    }

    /// <summary>
    /// A delete file's rows are kept at the types they were read as: read for a field of another type (an int field the
    /// table has since promoted to long), they are another entry, and each matches the rows of its own type.
    /// </summary>
    [Fact]
    public async Task EqualityDeleteRowsReadAtAnotherTypeAreAnotherEntry()
    {
        var delete = await WriteEqualityDeletesAsync("typed-eq.parquet", [1], (Field("id", A.Int32Type.Default, 1), Ints(5)));
        var cache = new EqualityDeleteCache();
        async Task<EqualityDeletes> ReadAsync(IcebergType type) =>
            (await EqualityDeletes.ReadAsync(
                [delete], "data.parquet", id => new NestedField(id, "id", type, false), _resolver, cache, CancellationToken.None))!;

        var asInt = await ReadAsync(IcebergType.Int);
        var asLong = await ReadAsync(IcebergType.Long);
        Assert.Same(asInt.GroupRows(0), (await ReadAsync(IcebergType.Int)).GroupRows(0));

        Assert.Equal(2, cache.Loads);
        Assert.NotSame(asInt.GroupRows(0), asLong.GroupRows(0));
        Assert.False(asInt.Keeps(0, [Ints(5)], 1).GetValue(0));
        Assert.True(asInt.Keeps(0, [Ints(6)], 1).GetValue(0));
        Assert.False(asLong.Keeps(0, [Longs(5)], 1).GetValue(0));
        Assert.True(asLong.Keeps(0, [Longs(6)], 1).GetValue(0));
    }

    /// <summary>
    /// The same delete file read as byte keys (the tests' oracle) and as a typed set is two entries: the oracle is never
    /// handed the typed set it checks.
    /// </summary>
    [Fact]
    public async Task EqualityDeleteRowsReadAsByteKeysAreAnotherEntry()
    {
        var delete = await WriteEqualityDeletesAsync("oracle-eq.parquet", [1], (Int64Field("id", 1), Longs(5)));
        var cache = new EqualityDeleteCache();
        async Task<EqualityDeleteSet> ReadAsync(bool typed) =>
            (await EqualityDeletes.ReadAsync(
                [delete], "data.parquet", id => new NestedField(id, "id", IcebergType.Long, false), _resolver, cache,
                CancellationToken.None, typed))!.GroupRows(0);

        Assert.IsType<LongDeleteSet>(await ReadAsync(typed: true));
        Assert.IsType<KeyDeleteSet>(await ReadAsync(typed: false));
        Assert.Equal(2, cache.Loads);
    }

    /// <summary>
    /// A delete file lacking an equality field is read as that field's nulls only while the field is optional: read for
    /// a schema where it is required (with no default), it is refused even after its rows were kept as optional.
    /// </summary>
    [Fact]
    public async Task EqualityDeleteRowsReadForAnOptionalFieldDoNotPassForARequiredOne()
    {
        // The file's only column is field 9: it lacks field 1, the one it deletes by.
        var delete = await WriteEqualityDeletesAsync("lacking-eq.parquet", [1], (Int64Field("other", 9), Longs(5)));
        var cache = new EqualityDeleteCache();
        Task<EqualityDeletes?> ReadAsync(bool required) =>
            EqualityDeletes.ReadAsync(
                [delete], "data.parquet", id => new NestedField(id, "id", IcebergType.Long, required), _resolver, cache,
                CancellationToken.None).AsTask();

        var optional = (await ReadAsync(required: false))!;
        Assert.False(optional.Keeps(0, [new Int64Array.Builder().AppendNull().Build()], 1).GetValue(0));
        Assert.Contains("Required field 1", (await Assert.ThrowsAsync<InvalidDataException>(() => ReadAsync(required: true))).Message);
        Assert.Equal(2, cache.Loads);
    }

    /// <summary>
    /// The union of several delete files is charged for its keys, not only its table: it keeps them alive once the
    /// files' own entries are dropped. Long string keys make the keys most of what it holds.
    /// </summary>
    [Fact]
    public async Task AnEqualityDeleteUnionIsChargedForItsKeys()
    {
        string Long(char c, int i) => new string(c, 1000) + i;
        var first = await WriteEqualityDeletesAsync("union-eq-1.parquet", [1], (Field("s", A.StringType.Default, 1), Strings(Enumerable.Range(0, 50).Select(i => Long('a', i)).ToArray())));
        var second = await WriteEqualityDeletesAsync("union-eq-2.parquet", [1], (Field("s", A.StringType.Default, 1), Strings(Enumerable.Range(0, 50).Select(i => Long('b', i)).ToArray())));
        var cache = new EqualityDeleteCache();
        Task<EqualityDeletes?> ReadAsync(params DataFile[] files) =>
            EqualityDeletes.ReadAsync(files, "data.parquet", id => new NestedField(id, "s", IcebergType.String, false), _resolver, cache, CancellationToken.None).AsTask();

        await ReadAsync(first);
        await ReadAsync(second);
        long files = cache.Bytes;
        await ReadAsync(first, second);
        Assert.Equal(3, cache.Count);
        // The union's 100 keys hold over 100 kB between them; its table alone is a few kB.
        Assert.True(cache.Bytes - files > 100 * 1000, $"the union was charged {cache.Bytes - files} bytes");
    }

    /// <summary>
    /// The rows of <paramref name="task"/>, one string per row, read with the equality deletes pushed down; asserted to
    /// be the rows read with them applied to the batches afterwards, with typed sets (#1057 part 3) and with every group
    /// held as byte keys (the oracle).
    /// </summary>
    private static async Task<List<string>> ReadBothWaysAsync(IcebergTableReader reader, FileScanTask task, Schema schema)
    {
        reader.PushesEqualityDeletes = false;
        reader.TypedEqualityDeletes = false;
        var oracle = Rows(await DrainAsync(reader.ReadAsync(task, schema)));
        reader.TypedEqualityDeletes = true;
        var applied = Rows(await DrainAsync(reader.ReadAsync(task, schema)));
        reader.PushesEqualityDeletes = true;
        var pushed = Rows(await DrainAsync(reader.ReadAsync(task, schema)));
        Assert.Equal(oracle, applied);
        Assert.Equal(oracle, pushed);
        return pushed;

        List<string> Rows(List<RecordBatch> batches)
        {
            var rows = new List<string>();
            foreach (var batch in batches)
            {
                Assert.Equal(schema.Fields.Count, batch.ColumnCount);
                for (int i = 0; i < batch.Length; i++)
                    rows.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c => Format(batch.Column(c), i))));
                batch.Dispose();
            }
            return rows;
        }

        static string Format(IArrowArray array, int row) => array.IsNull(row) ? "null" : array switch
        {
            Int64Array a => a.GetValue(row)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Int32Array a => a.GetValue(row)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            DoubleArray a => a.GetValue(row)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture),
            StringArray a => a.GetString(row),
            TimestampArray a => a.GetValue(row)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            _ => throw new NotSupportedException(array.Data.DataType.Name),
        };
    }

    private static Int32Array NullableInts(params int?[] values)
    {
        var builder = new Int32Array.Builder();
        foreach (var value in values)
        {
            if (value is { } v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static FloatArray Floats(params float[] values) => new FloatArray.Builder().AppendRange(values).Build();

    private static Date32Array Dates(params int[] days)
    {
        var data = new byte[days.Length * 4];
        System.Buffer.BlockCopy(days, 0, data, 0, data.Length);
        return new Date32Array(new ArrowBuffer(data), ArrowBuffer.Empty, days.Length, 0, 0);
    }

    private static TimestampArray Timestamps(params long[] micros)
    {
        var data = new byte[micros.Length * 8];
        System.Buffer.BlockCopy(micros, 0, data, 0, data.Length);
        return new TimestampArray(
            new A.TimestampType(A.TimeUnit.Microsecond, (string?)null), new ArrowBuffer(data), ArrowBuffer.Empty, micros.Length, 0, 0);
    }

    [Fact]
    public async Task AnUnsupportedOrInvalidEqualityDeleteFileIsRefused()
    {
        string file = await WriteAsync("eqbad.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2))));
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(4, "st", new StructType([new NestedField(5, "a", IcebergType.Long, false)]), false),
            new NestedField(6, "g", IcebergType.Geometry("srid:4326"), false),
        ]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema, formatVersion: 3), _resolver);

        async Task<string> RefusedAsync<T>(DataFile delete)
            where T : Exception
        {
            var task = Task(file) with { Deletes = [new ScanDeleteFile(delete, 0, 2)] };
            return (await Assert.ThrowsAsync<T>(() => DrainAsync(reader.ReadAsync(task, schema)))).Message;
        }

        var valid = await WriteEqualityDeletesAsync("eqvalid.parquet", [1], (Int64Field("id", 1), Longs(1)));
        // Read and kept first: a kept entry must not let a refused file through.
        Assert.Equal(2, (await DrainAsync(reader.ReadAsync(Task(file) with { Deletes = [new ScanDeleteFile(valid, 0, 2)] }, schema))).Sum(b => b.Length));
        Assert.Contains("no equality_ids", await RefusedAsync<InvalidDataException>(valid with { EqualityIds = null }));
        Assert.Contains("does not have", await RefusedAsync<InvalidDataException>(valid with { EqualityIds = [77] }));
        Assert.Contains("nested", await RefusedAsync<NotSupportedException>(valid with { EqualityIds = [5] }));
        Assert.Contains("of type", await RefusedAsync<NotSupportedException>(valid with { EqualityIds = [6] }));
        // Parquet, Avro and ORC are read (#1243); Puffin holds no equality deletes.
        Assert.Contains("only Parquet, Avro and ORC", await RefusedAsync<NotSupportedException>(valid with { FileFormat = FileFormat.Puffin }));
        await RefusedAsync<UnsupportedTableFeatureException>(valid with { KeyMetadata = [1] });
        var withoutIds = await WriteEqualityDeletesAsync("eq-no-ids.parquet", [1], (new Field("id", A.Int64Type.Default, true), Longs(1)));
        Assert.Contains("without field ids", await RefusedAsync<NotSupportedException>(withoutIds));
        Assert.Contains("holds Data", await RefusedAsync<InvalidDataException>(valid with { Content = FileContent.Data }));
    }

    /// <summary>
    /// Position-delete files remove the rows of the task's file they name, all of them together: a partition-scoped one
    /// that also names other files' rows (out of order, and twice), and a file-scoped one. Rows of other files, and a
    /// path that only differs in case or by a suffix, delete nothing. A row group deleted whole yields nothing, and with
    /// no column to read the rows are counted from the footer less the deleted ones.
    /// </summary>
    [Fact]
    public async Task PositionDeleteFilesRemoveTheRowsTheyNameForTheTasksFile()
    {
        string file = await WriteAsync(
            "pd.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))), rowGroupMaxRows: 4);
        string other = _fs.Location.Combine("other.parquet").ToString();
        var partitionScoped = await WritePositionDeletesAsync(
            "partition-deletes.parquet",
            [(other, 0), (file, 7), (file, 1), (other, 2), (file.ToUpperInvariant(), 3), (file + "x", 3), (file, 4), (file, 1)]);
        var fileScoped = await WritePositionDeletesAsync("file-deletes.parquet", [(file, 5), (file, 6), (file, 12)])
            with { ReferencedDataFile = file };
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var task = Task(file) with
        {
            Deletes = [new ScanDeleteFile(partitionScoped, 0, 1), new ScanDeleteFile(fileScoped, 0, 1)],
        };

        var batches = await DrainAsync(reader.ReadAsync(task, schema));

        // Rows 4-7 are the second row group, deleted whole; position 12 is past the file's end and deletes nothing.
        Assert.Equal([0L, 2, 3, 8, 9], batches.SelectMany(b => Values((Int64Array)b.Column(0))));
        Assert.All(batches, b => Assert.NotEqual(0, b.Length));

        var defaults = new Schema(0, [new NestedField(5, "c", IcebergType.Int, false, InitialDefault: Json("34"))]);
        batches = await DrainAsync(reader.ReadAsync(task, defaults));
        Assert.Equal(5, batches.Sum(b => b.Length));

        var filtered = await DrainAsync(reader.ReadAsync(task with { Residual = GreaterThan("id", 2) }, schema));
        Assert.Equal([3L, 8, 9], filtered.SelectMany(b => Values((Int64Array)b.Column(0))));

        // A delete file naming none of the file's rows deletes nothing.
        var elsewhere = await WritePositionDeletesAsync("elsewhere.parquet", [(other, 0), (other, 1)]);
        batches = await DrainAsync(reader.ReadAsync(task with { Deletes = [new ScanDeleteFile(elsewhere, 0, 1)] }, schema));
        Assert.Equal(10, batches.Sum(b => b.Length));
    }

    /// <summary>
    /// A position-delete file's columns are found by their reserved field ids, whatever they are called; one written
    /// without field ids is read by the columns' reserved names.
    /// </summary>
    [Fact]
    public async Task PositionDeleteColumnsAreFoundByIdOrElseByName()
    {
        string file = await WriteAsync("ids.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2))));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        var renamed = await WritePositionDeletesAsync("renamed.parquet", [(file, 0)], pathName: "p", positionName: "n");
        var withoutIds = await WritePositionDeletesAsync("no-ids.parquet", [(file, 2)], ids: false);
        var task = Task(file) with { Deletes = [new ScanDeleteFile(renamed, 0, 1), new ScanDeleteFile(withoutIds, 0, 1)] };

        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(task, schema)));
        Assert.Equal([1L], Values((Int64Array)batch.Column(0)));
    }

    [Fact]
    public async Task AnInvalidPositionDeleteFileIsRefused()
    {
        string file = await WriteAsync("pbad.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2))));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        async Task<string> RefusedAsync<T>(params DataFile[] deletes)
            where T : Exception
        {
            var task = Task(file) with { Deletes = deletes.Select(d => new ScanDeleteFile(d, 0, 1)).ToList() };
            return (await Assert.ThrowsAsync<T>(() => DrainAsync(reader.ReadAsync(task, schema)))).Message;
        }

        var valid = await WritePositionDeletesAsync("valid.parquet", [(file, 1)]);
        // Java's bitmap refuses a negative position, and the spec makes both columns required.
        Assert.Contains("position -1", await RefusedAsync<InvalidDataException>(
            await WritePositionDeletesAsync("negative.parquet", [(file, 0), (file, -1)])));
        Assert.Contains("null pos", await RefusedAsync<InvalidDataException>(
            await WritePositionDeletesAsync("null-pos.parquet", [(file, null)])));
        Assert.Contains("null file_path", await RefusedAsync<InvalidDataException>(
            await WritePositionDeletesAsync("null-path.parquet", [(file, 0), (null, 1)])));
        Assert.Contains("no pos column", await RefusedAsync<InvalidDataException>(
            await WritePositionDeletesAsync("no-pos.parquet", [(file, 0)], positionId: 7)));
        // A deletion vector replaces its file's position-delete files; the planner never attaches both.
        var dv = await WriteDeletionVectorAsync("pbad.puffin", file, [0L], prefix: "PFA1"u8.ToArray());
        Assert.Contains("replaces", await RefusedAsync<InvalidDataException>(dv, valid));
        // Parquet, Avro and ORC are read (#1243); a format beyond those is refused.
        Assert.Contains("only Parquet, Avro and ORC", await RefusedAsync<NotSupportedException>(valid with { FileFormat = (FileFormat)99 }));
        await RefusedAsync<UnsupportedTableFeatureException>(valid with { KeyMetadata = [1] });
    }

    /// <summary>
    /// A deletion vector removes its rows, in every row group, whether or not the file has columns to read. Its blob is
    /// read at the entry's offset and size alone: here it sits in a Delta Lake <c>.bin</c> file after the version byte,
    /// as Databricks' IcebergCompatV3 DVs do, with no Puffin footer anywhere.
    /// </summary>
    [Fact]
    public async Task ADeletionVectorRemovesItsRowsWhereverItIsStored()
    {
        string file = await WriteAsync(
            "dv.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))), rowGroupMaxRows: 4);
        var dv = await WriteDeletionVectorAsync("deletion_vector.bin", file, [1L, 4, 5, 6, 7, 9], prefix: [1]);
        Assert.Equal(1, dv.ContentOffset);
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var task = Task(file) with { Deletes = [new ScanDeleteFile(dv, 0, 1)] };

        var batches = await DrainAsync(reader.ReadAsync(task, schema));

        // The second row group (rows 4-7) is deleted whole and yields nothing.
        Assert.Equal([0L, 2, 3, 8], batches.SelectMany(b => Values((Int64Array)b.Column(0))));

        // No column to read: the rows are counted from the footer, less the deleted ones.
        var defaults = new Schema(0, [new NestedField(5, "c", IcebergType.Int, false, InitialDefault: Json("34"))]);
        batches = await DrainAsync(reader.ReadAsync(task, defaults));
        Assert.Equal(4, batches.Sum(b => b.Length));
        Assert.Equal(2, batches.Count);
    }

    [Fact]
    public async Task ADeletionVectorUnderAResidualRemovesItsRowsToo()
    {
        string file = await WriteAsync("dvr.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2, 3, 4, 5))));
        var dv = await WriteDeletionVectorAsync("dvr.puffin", file, [4L], prefix: "PFA1"u8.ToArray());
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var task = Task(file, GreaterThan("id", 2)) with { Deletes = [new ScanDeleteFile(dv, 0, 1)] };

        var batch = Joined(await DrainAsync(reader.ReadAsync(task, schema)));

        Assert.Equal([3L, 5L], Values((Int64Array)batch.Column(0)));
    }

    [Fact]
    public async Task AnInvalidDeletionVectorIsRefused()
    {
        string file = await WriteAsync("bad.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2))));
        var dv = await WriteDeletionVectorAsync("bad.puffin", file, [0L, 2], prefix: "PFA1"u8.ToArray());
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);

        async Task<string> RefusedAsync<T>(params DataFile[] dvs)
            where T : Exception
        {
            var task = Task(file) with { Deletes = dvs.Select(d => new ScanDeleteFile(d, 0, 1)).ToList() };
            return (await Assert.ThrowsAsync<T>(() => DrainAsync(reader.ReadAsync(task, schema)))).Message;
        }

        // Iceberg Java's checks: the data file it is for, where its blob is, how many rows it deletes.
        Assert.Contains("references", await RefusedAsync<InvalidDataException>(dv with { ReferencedDataFile = file + ".other" }));
        Assert.Contains("references", await RefusedAsync<InvalidDataException>(dv with { ReferencedDataFile = null }));
        Assert.Contains("content_offset", await RefusedAsync<InvalidDataException>(dv with { ContentOffset = null }));
        Assert.Contains("content_offset", await RefusedAsync<InvalidDataException>(dv with { ContentSizeInBytes = 11 }));
        Assert.Contains("record_count", await RefusedAsync<InvalidDataException>(dv with { RecordCount = 3 }));
        // A blob read from the wrong offset fails its own framing.
        Assert.Contains("offset 3", await RefusedAsync<InvalidDataException>(dv with { ContentOffset = 3 }));
        Assert.Contains("at most one", await RefusedAsync<InvalidDataException>(dv, dv));
        await RefusedAsync<UnsupportedTableFeatureException>(dv with { KeyMetadata = [1] });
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
        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(schema, file, spec: spec, partition: tooWide));

        var tooManyDigits = new PartitionData([
            new PartitionValue(1000, "p", IcebergType.Long, 7L),
            new PartitionValue(1001, "f", IcebergType.Double, 1.5),
            new PartitionValue(1002, "d", IcebergType.Decimal(18, 2), new System.Numerics.BigInteger(12_345_678_901)),
        ]);
        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(schema, file, spec: spec, partition: tooManyDigits));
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

        var e = await Assert.ThrowsAsync<InvalidDataException>(
            () => ReadOneAsync(new Schema(0, [new NestedField(1, "ts", type, false)]), file));
        Assert.Contains("does not promote", e.Message, StringComparison.Ordinal);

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

    [Fact]
    public async Task MetadataColumnsCountPositionsAcrossDeletedRowsWithOrWithoutDataColumns()
    {
        string file = await WriteAsync(
            "meta.parquet", Batch((Int64Field("id", 1), Longs(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))), rowGroupMaxRows: 4);
        var dv = await WriteDeletionVectorAsync("meta.bin", file, [1L, 4, 5, 6, 7, 9], prefix: [1]);
        var id = new NestedField(1, "id", IcebergType.Long, false);
        var reader = new IcebergTableReader(TableMetadata.Create(new Schema(0, [id])), _resolver);
        var task = Task(file) with { SpecId = 0, FirstRowId = 100, DataSequenceNumber = 7, Deletes = [new ScanDeleteFile(dv, 0, 1)] };
        long[] live = [0, 2, 3, 8];

        // With a data column (rows decoded with their positions), and without one (rows counted from the footer).
        foreach (var fields in new[] { new[] { id }, [] })
        {
            var schema = new Schema(0,
            [
                .. fields,
                MetadataColumns.FilePath,
                MetadataColumns.RowPosition,
                MetadataColumns.SpecId,
                MetadataColumns.RowId,
                MetadataColumns.LastUpdatedSequenceNumber,
            ]);
            var batches = await DrainAsync(reader.ReadAsync(task, schema));

            Assert.Equal(["_file", "_pos", "_spec_id", "_row_id", "_last_updated_sequence_number"],
                batches[0].Schema.FieldsList.Skip(fields.Length).Select(f => f.Name));
            Assert.Equal(live, batches.SelectMany(b => Values((Int64Array)b.Column("_pos"))));
            Assert.Equal(live.Select(p => 100 + p), batches.SelectMany(b => Values((Int64Array)b.Column("_row_id"))));
            Assert.All(batches.SelectMany(b => Values((Int64Array)b.Column("_last_updated_sequence_number"))), v => Assert.Equal(7, v));
            Assert.All(batches, b => Assert.All(Enumerable.Range(0, b.Length), i =>
            {
                Assert.Equal(file, ((StringArray)b.Column("_file")).GetString(i));
                Assert.Equal(0, ((Int32Array)b.Column("_spec_id")).GetValue(i));
            }));
            if (fields.Length > 0)
                Assert.Equal(live, batches.SelectMany(b => Values((Int64Array)b.Column("id"))));
        }
    }

    [Fact]
    public async Task StoredLineageValuesWinAndOnlyTheirNullsAreInherited()
    {
        var rowIds = new Int64Array.Builder().Append(50).AppendNull().Append(52).Build();
        var sequenceNumbers = new Int64Array.Builder().AppendNull().Append(3).Append(4).Build();
        string file = await WriteAsync("lineage.parquet", Batch(
            (Int64Field("id", 1), Longs(0, 1, 2)),
            (Field("_row_id", A.Int64Type.Default, MetadataColumns.RowIdId), rowIds),
            (Field("_last_updated_sequence_number", A.Int64Type.Default, MetadataColumns.LastUpdatedSequenceNumberId), sequenceNumbers)));
        var schema = new Schema(0,
            [new NestedField(1, "id", IcebergType.Long, false), MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber]);
        var reader = new IcebergTableReader(TableMetadata.Create(new Schema(0, [schema.Fields[0]])), _resolver);

        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(Task(file) with { FirstRowId = 10, DataSequenceNumber = 9 }, schema)));
        Assert.Equal([50L, 11, 52], Values((Int64Array)batch.Column(1)));
        Assert.Equal([9L, 3, 4], Values((Int64Array)batch.Column(2)));

        // A file with no first row id (from before the upgrade) has no lineage, whatever it stores.
        batch = Assert.Single(await DrainAsync(reader.ReadAsync(Task(file) with { FirstRowId = null }, schema)));
        Assert.Equal(3, batch.Column(1).NullCount);
        Assert.Equal(3, batch.Column(2).NullCount);
    }

    [Fact]
    public async Task APlanReadWithADefaultTokenReadsThePlansSchema()
    {
        string file = await WriteAsync("plan.parquet", Batch((Int64Field("id", 1), Longs(4, 5))));
        var schema = new Schema(0, [new NestedField(1, "id", IcebergType.Long, false)]);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), _resolver);
        var plan = new ScanPlan(null, schema, [Task(file)], new ScanMetrics());

        // default binds to the cancellation token, not to the overload's schema, which would be null.
        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(plan, default)));

        Assert.Equal([4L, 5L], Values((Int64Array)batch.Column(0)));
    }

    [Fact]
    public async Task UnknownOrMistypedMetadataColumnsAreRefused()
    {
        string file = await WriteAsync("refuse.parquet", Batch((Int64Field("id", 1), Longs(0))));
        var id = new NestedField(1, "id", IcebergType.Long, false);
        var reader = new IcebergTableReader(TableMetadata.Create(new Schema(0, [id])), _resolver);

        var deleted = new Schema(0, [id, new NestedField(MetadataColumns.IsDeletedId, "_deleted", IcebergType.Boolean, true)]);
        var e = await Assert.ThrowsAsync<NotSupportedException>(() => DrainAsync(reader.ReadAsync(Task(file), deleted)));
        Assert.Contains("_deleted", e.Message, StringComparison.Ordinal);

        // Another type, or another optionality: _row_id may be null, so it cannot be required; _pos is never null.
        foreach (var wrong in new[]
        {
            MetadataColumns.RowPosition with { Type = IcebergType.Int },
            MetadataColumns.RowPosition with { IsRequired = false },
            MetadataColumns.RowId with { IsRequired = true },
            MetadataColumns.LastUpdatedSequenceNumber with { IsRequired = true },
        })
        {
            await Assert.ThrowsAsync<ArgumentException>(
                () => DrainAsync(reader.ReadAsync(Task(file), new Schema(0, [id, wrong]))));
        }
    }

    [Fact]
    public async Task ThePartitionColumnMustBeTheTablesOrAProjectionOfIt()
    {
        string file = await WriteAsync("pp.parquet", Batch((Int64Field("id", 1), Longs(1, 2))));
        var id = new NestedField(1, "id", IcebergType.Long, false);
        var s = new NestedField(2, "s", IcebergType.String, false);
        var spec = new PartitionSpec(0,
        [
            new PartitionField(1, 1000, "id_bucket", new BucketTransform(4)),
            new PartitionField(2, 1001, "s", Transform.Identity),
        ]);
        var md = TableMetadata.Create(new Schema(0, [id, s]), spec);
        var reader = new IcebergTableReader(md, _resolver);
        var task = Task(file) with
        {
            File = DataFile(file) with
            {
                Partition = new PartitionData(
                    [new PartitionValue(1000, "id_bucket", IcebergType.Int, 3), new PartitionValue(1001, "s", IcebergType.String, "x")]),
            },
        };
        var partition = MetadataColumns.Partition(md);
        var whole = (StructType)partition.Type;

        // The whole struct, and a projection of some of its fields (renamed, too).
        var batch = Assert.Single(await DrainAsync(reader.ReadAsync(task, new Schema(0, [id, partition]))));
        Assert.Equal(3, ((Int32Array)((StructArray)batch.Column(1)).Fields[0]).GetValue(1));
        var projected = partition with { Type = new StructType([whole.Fields[1] with { Name = "s_value" }]) };
        batch = Assert.Single(await DrainAsync(reader.ReadAsync(task, new Schema(0, [id, projected]))));
        Assert.Equal("x", ((StringArray)((StructArray)batch.Column(1)).Fields[0]).GetString(0));

        // A field the table's partition type lacks, or holds at another type or optionality, is refused.
        foreach (var wrong in new[]
        {
            new NestedField(1002, "other", IcebergType.Int, false),
            whole.Fields[0] with { Type = IcebergType.Long },
            whole.Fields[0] with { IsRequired = true },
        })
        {
            var schema = new Schema(0, [id, partition with { Type = new StructType([wrong]) }]);
            await Assert.ThrowsAsync<ArgumentException>(() => DrainAsync(reader.ReadAsync(task, schema)));
        }
        await Assert.ThrowsAsync<ArgumentException>(
            () => DrainAsync(reader.ReadAsync(task, new Schema(0, [id, partition with { Type = IcebergType.Int }]))));
        await Assert.ThrowsAsync<ArgumentException>(
            () => DrainAsync(reader.ReadAsync(task, new Schema(0, [id, partition with { IsRequired = true }]))));
    }

    [Fact]
    public void ThePartitionColumnSpansEverySpecNamedAsTheNewestNamesIt()
    {
        var schema = new Schema(0,
            [new NestedField(1, "a", IcebergType.Int, false), new NestedField(2, "b", IcebergType.String, false)]);
        var spec0 = new PartitionSpec(0, [new PartitionField(1, 1000, "a_old", new IdentityTransform())]);
        // v1 keeps a dropped field as void; the next spec renames field 1000 and adds 1001.
        var spec1 = new PartitionSpec(1,
        [
            new PartitionField(1, 1000, "a_new", new IdentityTransform()),
            new PartitionField(2, 1001, "b_bucket", new BucketTransform(4)),
        ]);
        var spec2 = new PartitionSpec(2,
        [
            new PartitionField(1, 1000, "a_new", new VoidTransform()),
            new PartitionField(2, 1001, "b_bucket", new BucketTransform(4)),
        ]);
        var md = TableMetadata.Create(schema, spec0) with { PartitionSpecs = [spec0, spec1, spec2] };

        var partition = MetadataColumns.Partition(md);

        Assert.Equal(MetadataColumns.PartitionId, partition.Id);
        var type = Assert.IsType<StructType>(partition.Type);
        Assert.Equal([(1000, "a_new", (IcebergType)IcebergType.Int), (1001, "b_bucket", IcebergType.Int)],
            type.Fields.Select(f => (f.Id, f.Name, f.Type)));
        Assert.All(type.Fields, f => Assert.False(f.IsRequired));

        var conflicting = md with
        {
            PartitionSpecs = [spec0, new PartitionSpec(1, [new PartitionField(2, 1000, "b", new IdentityTransform())])],
        };
        Assert.Throws<InvalidDataException>(() => MetadataColumns.Partition(conflicting));

        var unpartitioned = TableMetadata.Create(schema);
        Assert.Empty(Assert.IsType<StructType>(MetadataColumns.Partition(unpartitioned).Type).Fields);
    }

    [Fact]
    public void ThePartitionColumnLeavesOutFieldsWhoseSourceTheCurrentSchemaDropped()
    {
        var old = new Schema(0,
            [new NestedField(1, "a", IcebergType.Int, false), new NestedField(2, "gone", IcebergType.Long, false)]);
        var current = new Schema(1, [old.Fields[0]]);
        var spec0 = new PartitionSpec(0, [new PartitionField(2, 1000, "gone", new IdentityTransform())]);
        var spec1 = new PartitionSpec(1, [new PartitionField(1, 1001, "a", new IdentityTransform())]);
        var md = TableMetadata.Create(old, spec0) with
        {
            Schemas = [old, current],
            CurrentSchemaId = 1,
            PartitionSpecs = [spec0, spec1],
        };

        var type = Assert.IsType<StructType>(MetadataColumns.Partition(md).Type);
        Assert.Equal([1001], type.Fields.Select(f => f.Id));

        // With only the dropped field, the struct is empty, so _partition reads as null.
        type = Assert.IsType<StructType>(MetadataColumns.Partition(md with { PartitionSpecs = [spec0] }).Type);
        Assert.Empty(type.Fields);
    }

    [Fact]
    public async Task AStructWithNoFieldsReadsOnlyWhereItIsNull()
    {
        var aField = Field("a", A.Int32Type.Default, 3);
        var validity = new ArrowBuffer.BitmapBuilder().Append(false).Append(false).Build();
        var allNull = new StructArray(new A.StructType([aField]), 2, [Ints(1, 2)], validity, nullCount: 2);
        var someNonNull = new StructArray(new A.StructType([aField]), 2, [Ints(1, 2)], ArrowBuffer.Empty);
        string nulls = await WriteAsync("empty-null.parquet", Batch((Int64Field("id", 1), Longs(1, 2)), (Field("st", new A.StructType([aField]), 2), allNull)));
        string values = await WriteAsync("empty-values.parquet", Batch((Int64Field("id", 1), Longs(1, 2)), (Field("st", new A.StructType([aField]), 2), someNonNull)));
        // Field 3 was dropped from the struct, leaving it no fields.
        var schema = new Schema(0,
            [new NestedField(1, "id", IcebergType.Long, false), new NestedField(2, "st", new StructType([]), false)]);

        var batch = await ReadOneAsync(schema, nulls);
        Assert.Equal(2, batch.Column(1).NullCount);

        await Assert.ThrowsAsync<NotSupportedException>(() => ReadOneAsync(schema, values));

        // A missing one reads as null. A non-null {} default has no value to read: the table is refused (when its
        // metadata is built, as when it is loaded), not read as null.
        var missing = new Schema(0, [schema.Fields[0], new NestedField(4, "other", new StructType([]), false)]);
        Assert.Equal(2, (await ReadOneAsync(missing, nulls)).Column(1).NullCount);
        var defaulted = new Schema(0,
            [schema.Fields[0], new NestedField(4, "other", new StructType([]), false, InitialDefault: Json("{}"))]);
        await Assert.ThrowsAsync<InvalidDataException>(() => ReadOneAsync(defaulted, nulls));
    }

    // ── Helpers ──

    private async Task<RecordBatch> ReadOneAsync(
        Schema schema, string file, PartitionSpec? spec = null, PartitionData? partition = null,
        IReadOnlyDictionary<string, string>? properties = null)
    {
        // v3, so that a schema may hold the types and defaults v3 introduced.
        var metadata = TableMetadata.Create(schema, spec, properties: properties, formatVersion: 3);
        var reader = new IcebergTableReader(metadata, _resolver);
        var task = Task(file) with { File = DataFile(file) with { Partition = partition } };
        var batches = await DrainAsync(reader.ReadAsync(task, schema));
        return Assert.Single(batches);
    }

    private static Predicate GreaterThan(string column, long value) =>
        EngineeredWood.Iceberg.Expressions.Expressions.GreaterThan(column, value);

    private static Predicate Equal(string column, long value) =>
        EngineeredWood.Iceberg.Expressions.Expressions.Equal(column, value);

    private FileScanTask Task(string file, Predicate? residual = null) =>
        new(DataFile(file), 0, 1, null, [], residual ?? EngineeredWood.Expressions.Expressions.True);

    private static DataFile DataFile(string location) => new()
    {
        FilePath = location,
        RecordCount = 0,
        FileSizeInBytes = 0, // the reader takes the size from the file
    };

    /// <summary>
    /// The rows of <paramref name="batches"/> as one batch: a file's selected rows may come back as several, one per run
    /// of them between deleted rows (#1193).
    /// </summary>
    private static RecordBatch Joined(List<RecordBatch> batches)
    {
        Assert.NotEmpty(batches);
        if (batches.Count == 1)
            return batches[0];
        var columns = new IArrowArray[batches[0].ColumnCount];
        for (int c = 0; c < columns.Length; c++)
            columns[c] = EngineeredWood.Arrow.ArrowCompute.Concatenate([.. batches.Select(b => b.Column(c))]);
        return new RecordBatch(batches[0].Schema, columns, batches.Sum(b => b.Length));
    }

    private static async Task<List<RecordBatch>> DrainAsync(IAsyncEnumerable<RecordBatch> batches)
    {
        var list = new List<RecordBatch>();
        await foreach (var batch in batches)
            list.Add(batch);
        return list;
    }

    /// <summary>
    /// Writes a deletion vector of <paramref name="positions"/> for <paramref name="dataFile"/> as one
    /// <c>deletion-vector-v1</c> blob after <paramref name="prefix"/>, and returns its manifest entry.
    /// </summary>
    private async Task<DataFile> WriteDeletionVectorAsync(string name, string dataFile, long[] positions, byte[] prefix)
    {
        byte[] bitmap = EngineeredWood.Encodings.RoaringPositionBitmap.FromPositions(positions).Serialize();
        var blob = new byte[bitmap.Length + 12];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32BigEndian(blob, bitmap.Length + 4);
        blob[4] = 0xD1; blob[5] = 0xD3; blob[6] = 0x39; blob[7] = 0x64;
        bitmap.CopyTo(blob, 8);
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(
            blob.AsSpan(blob.Length - 4), System.IO.Hashing.Crc32.HashToUInt32(blob.AsSpan(4, bitmap.Length + 4)));
        await _fs.WriteAllBytesAsync(name, prefix.Concat(blob).Concat("trailing"u8.ToArray()).ToArray());
        return new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = _fs.Location.Combine(name).ToString(),
            FileFormat = FileFormat.Puffin,
            RecordCount = positions.Length,
            FileSizeInBytes = prefix.Length + blob.Length,
            ReferencedDataFile = dataFile,
            ContentOffset = prefix.Length,
            ContentSizeInBytes = blob.Length,
        };
    }

    /// <summary>
    /// Writes a position-delete file of <paramref name="rows"/>, its <c>file_path</c> and <c>pos</c> columns carrying
    /// the reserved field ids (or <paramref name="positionId"/>) unless <paramref name="ids"/> is false, and returns its
    /// manifest entry, partition-scoped.
    /// </summary>
    private async Task<DataFile> WritePositionDeletesAsync(
        string name, (string? Path, long? Position)[] rows, bool ids = true, string pathName = "file_path",
        string positionName = "pos", int positionId = 2147483545)
    {
        var paths = new StringArray.Builder();
        var positions = new Int64Array.Builder();
        foreach (var (path, position) in rows)
        {
            if (path is null) paths.AppendNull(); else paths.Append(path);
            if (position is { } p) positions.Append(p); else positions.AppendNull();
        }
        Field Column(string column, A.IArrowType type, int id) =>
            ids ? Field(column, type, id) : new Field(column, type, true);
        string location = await WriteAsync(name, Batch(
            (Column(pathName, A.StringType.Default, 2147483546), paths.Build()),
            (Column(positionName, A.Int64Type.Default, positionId), positions.Build())));
        return new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = location,
            FileFormat = FileFormat.Parquet,
            RecordCount = rows.Length,
            FileSizeInBytes = 0,
        };
    }

    /// <summary>Writes an equality-delete file of <paramref name="columns"/> and returns its manifest entry.</summary>
    private async Task<DataFile> WriteEqualityDeletesAsync(string name, int[] equalityIds, params (Field Field, IArrowArray Array)[] columns)
    {
        string location = await WriteAsync(name, Batch(columns));
        return new DataFile
        {
            Content = FileContent.EqualityDeletes,
            FilePath = location,
            FileFormat = FileFormat.Parquet,
            RecordCount = columns[0].Array.Length,
            FileSizeInBytes = 0,
            EqualityIds = equalityIds,
        };
    }

    private static Schema Schema3() => new(0, [
        new NestedField(1, "id", IcebergType.Long, false),
        new NestedField(2, "name", IcebergType.String, false),
        new NestedField(3, "score", IcebergType.Double, false),
    ]);

    private static StringArray Strings(params string?[] values)
    {
        var builder = new StringArray.Builder();
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull(); else builder.Append(value);
        }
        return builder.Build();
    }

    private static DoubleArray Doubles(params double[] values) => new DoubleArray.Builder().AppendRange(values).Build();

    private static Int32Array Ints(params int[] values) => new Int32Array.Builder().AppendRange(values).Build();

    private async Task<string> WriteAsync(string name, RecordBatch batch, int? rowGroupMaxRows = null, bool? dictionary = null)
    {
        var options = rowGroupMaxRows is null && dictionary is null ? null : new ParquetWriteOptions
        {
            RowGroupMaxRows = rowGroupMaxRows ?? new ParquetWriteOptions().RowGroupMaxRows,
            DictionaryEnabled = dictionary ?? true,
        };
        await using (var writer = new ParquetFileWriter(await _fs.CreateAsync(name), options: options))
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

    private static Field Field(string name, A.IArrowType type, int id) =>
        new(name, type, true, [new KeyValuePair<string, string>("PARQUET:field_id", id.ToString(System.Globalization.CultureInfo.InvariantCulture))]);

    private static Apache.Arrow.Arrays.FixedSizeBinaryArray Uuids(params string[] uuids)
    {
        var bytes = uuids.SelectMany(u => Guid.Parse(u).ToByteArray() is var b
            ? new[] { b[3], b[2], b[1], b[0], b[5], b[4], b[7], b[6] }.Concat(b.Skip(8)) : []).ToArray();
        return new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
            new A.FixedSizeBinaryType(16), uuids.Length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    private static Int64Array Longs(params long[] values) => new Int64Array.Builder().AppendRange(values).Build();

    private static long[] Values(Int64Array array) => Enumerable.Range(0, array.Length).Select(i => array.GetValue(i)!.Value).ToArray();

    private static JsonElement Json(string text) => JsonDocument.Parse(text).RootElement;
}
