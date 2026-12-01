// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>
/// Requiredness is enforced only where a value is present, and a <c>void</c> partition field needs no source column
/// (#1071 review).
/// </summary>
public sealed class IcebergDataFileWriterReviewTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "ew-icewrite-r-" + Guid.NewGuid().ToString("N").Substring(0, 8));
    private readonly StorageResolver _resolver;
    private readonly string _location;

    public IcebergDataFileWriterReviewTests()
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

    private async Task<DataFile> WriteOneAsync(TableMetadata table, RecordBatch batch)
    {
        await using var writer = new IcebergDataFileWriter(table, _resolver);
        await writer.WriteAsync(batch);
        return Assert.Single(await writer.CompleteAsync());
    }

    private static RecordBatch Batch(string name, IArrowArray array) =>
        new(new Apache.Arrow.Schema.Builder().Field(new Field(name, array.Data.DataType, true)).Build(), [array], array.Length);

    private static ArrowBuffer Bits(params bool[] bits)
    {
        var builder = new ArrowBuffer.BitmapBuilder();
        foreach (bool b in bits)
            builder.Append(b);
        return builder.Build();
    }

    [Fact]
    public async Task ARequiredFieldMayBeNullUnderANullOuterStruct()
    {
        // st struct<inner struct<x int required>>: row 1's st is null, so its inner (not null) and x (null) hold no
        // value.
        var schema = new Schema(0,
        [
            new NestedField(1, "st", new StructType(
            [
                new NestedField(2, "inner", new StructType([new NestedField(3, "x", IcebergType.Int, true)]), false),
            ]), false),
        ]);
        var innerType = new A.StructType([new Field("x", A.Int32Type.Default, true)]);
        var outerType = new A.StructType([new Field("inner", innerType, true)]);
        var x = new Int32Array.Builder().Append(1).AppendNull().Build();
        var inner = new StructArray(innerType, 2, [x], Bits(true, true), 0);
        var outer = new StructArray(outerType, 2, [inner], Bits(true, false), 1);

        var file = await WriteOneAsync(TableMetadata.Create(schema, location: _location), Batch("st", outer));
        Assert.Equal(2, file.RecordCount);

        // Where the outer struct is present, the null is refused.
        var present = new StructArray(outerType, 2, [inner], Bits(true, true), 0);
        await using var writer = new IcebergDataFileWriter(TableMetadata.Create(schema, location: _location), _resolver);
        var e = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(Batch("st", present)).AsTask());
        Assert.Contains("st.inner.x", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARequiredElementOutsideASlicedListIsNoValue()
    {
        var schema = new Schema(0, [new NestedField(1, "ls", new ListType(2, IcebergType.Int, true), false)]);
        var lists = new ListArray.Builder(A.Int32Type.Default);
        var ints = (Int32Array.Builder)lists.ValueBuilder;
        lists.Append(); ints.AppendNull(); // [null], sliced away
        lists.Append(); ints.Append(1);
        lists.Append(); ints.Append(2); ints.Append(3);
        var all = lists.Build();
        var sliced = (ListArray)all.Slice(1, 2);

        var file = await WriteOneAsync(TableMetadata.Create(schema, location: _location), Batch("ls", sliced));
        Assert.Equal(2, file.RecordCount);

        await using var writer = new IcebergDataFileWriter(TableMetadata.Create(schema, location: _location), _resolver);
        var e = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(Batch("ls", all)).AsTask());
        Assert.Contains("ls.element", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARequiredFieldMayBeMissingUnderAStructThatIsNullInEveryRow()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "st", new StructType(
            [
                new NestedField(2, "a", IcebergType.Int, false),
                new NestedField(3, "r", IcebergType.String, true),
            ]), false),
        ]);
        var type = new A.StructType([new Field("a", A.Int32Type.Default, true)]);
        var a = new Int32Array.Builder().AppendNull().AppendNull().Build();

        var file = await WriteOneAsync(TableMetadata.Create(schema, location: _location),
            Batch("st", new StructArray(type, 2, [a], Bits(false, false), 2)));
        Assert.Equal(2, file.RecordCount);

        await using var writer = new IcebergDataFileWriter(TableMetadata.Create(schema, location: _location), _resolver);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            writer.WriteAsync(Batch("st", new StructArray(type, 2, [a], Bits(false, true), 1))).AsTask());
    }

    [Fact]
    public async Task AVoidFieldNeedsNoSourceColumn()
    {
        // A v1 table whose partition field p went void, and whose column p was then dropped.
        var before = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "p", IcebergType.String, false),
        ]);
        var after = new Schema(1, [new NestedField(1, "id", IcebergType.Long, true)]);
        var spec = new PartitionSpec(1, [new PartitionField(2, 1000, "p", Transform.Void)]);
        var table = TableMetadata.Create(after, spec, location: _location, formatVersion: 1) with
        {
            Schemas = [before, after],
        };

        var ids = new Int64Array.Builder().Append(1).Append(2).Build();
        var file = await WriteOneAsync(table,
            new RecordBatch(new Apache.Arrow.Schema.Builder().Field(new Field("id", A.Int64Type.Default, false)).Build(), [ids], 2));

        var value = Assert.Single(file.Partition!.Values);
        Assert.Null(value.Value);
        Assert.Equal(IcebergType.String, value.Type);
        Assert.Equal(_location + "/data/" + Path.GetFileName(file.FilePath), file.FilePath);
    }
}
