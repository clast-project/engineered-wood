// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// An extension over a list, fixed-size list or map storage is written as that storage, as one over a struct or a flat
/// storage is. The schema converter routed only struct storage to the nested path, so ext&lt;list&lt;string&gt;&gt; was
/// refused as "type 'list' is not supported", while ext&lt;list&lt;large_string&gt;&gt; was written, because converting
/// its strings unwrapped the extension first. Sibling-divergence audit finding #9.
/// </summary>
public class NestedStorageExtensionTests : IDisposable
{
    private readonly string _tempDir;

    public NestedStorageExtensionTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-nested-ext-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    public enum Writer { RowGroup, Batch, Buffered }

    private const string TagName = "ew.test.nested-tag";

    private sealed class TagType(IArrowType storage) : ExtensionType(storage)
    {
        public override string Name => TagName;

        public override string ExtensionMetadata => "";

        public override ExtensionArray CreateArray(IArrowArray storageArray) => new TagArray(this, storageArray);
    }

    private sealed class TagArray(ExtensionType type, IArrowArray storage) : ExtensionArray(type, storage);

    private sealed class TagDefinition : ExtensionDefinition
    {
        public override string ExtensionName => TagName;

        public override bool TryCreateType(IArrowType storageType, string metadata, out ExtensionType type)
        {
            type = new TagType(storageType);
            return true;
        }
    }

    private static readonly string[] Storages =
        ["list<string>", "list<large_string>", "map<string,int32>", "fixed_size_list<int32>[2]", "struct<a:int32,b:string>"];

    public static TheoryData<string, Writer> Matrix()
    {
        var data = new TheoryData<string, Writer>();
        foreach (var storage in Storages)
            foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
                data.Add(storage, writer);
        return data;
    }

    private static IArrowArray Storage(string name)
    {
        switch (name)
        {
            case "list<string>":
            {
                var builder = new ListArray.Builder(StringType.Default);
                var values = (StringArray.Builder)builder.ValueBuilder;
                builder.Append(); values.Append("a").Append("").AppendNull();
                builder.AppendNull();
                builder.Append();
                builder.Append(); values.Append("xyz");
                return builder.Build();
            }
            case "list<large_string>":
            {
                var builder = new ListArray.Builder(LargeStringType.Default);
                var values = (LargeStringArray.Builder)builder.ValueBuilder;
                builder.Append(); values.Append("a").Append("").AppendNull();
                builder.AppendNull();
                builder.Append();
                builder.Append(); values.Append("xyz");
                return builder.Build();
            }
            case "map<string,int32>":
            {
                var builder = new MapArray.Builder(new MapType(StringType.Default, Int32Type.Default));
                var keys = (StringArray.Builder)builder.KeyBuilder;
                var items = (Int32Array.Builder)builder.ValueBuilder;
                builder.Append(); keys.Append("k1"); items.Append(1); keys.Append("k2"); items.AppendNull();
                builder.AppendNull();
                builder.Append();
                builder.Append(); keys.Append("only"); items.Append(-7);
                return builder.Build();
            }
            case "fixed_size_list<int32>[2]":
            {
                var values = new Int32Array.Builder().Append(1).Append(2).Append(0).Append(0).AppendNull().Append(4)
                    .Append(5).Append(6).Build();
                var type = new FixedSizeListType(new Field("item", Int32Type.Default, nullable: true), 2);
                var validity = new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Append(true).Append(true).Build();
                return new FixedSizeListArray(new ArrayData(type, 4, 1, 0, [validity], [values.Data]));
            }
            case "struct<a:int32,b:string>":
            {
                var a = new Int32Array.Builder().Append(1).AppendNull().Append(3).Append(4).Build();
                var b = new StringArray.Builder().Append("one").Append("two").AppendNull().Append("").Build();
                var type = new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);
                return new StructArray(type, 4, [a, b], ArrowBuffer.Empty, nullCount: 0);
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(name), name, null);
        }
    }

    private async Task<string> WriteAsync(Writer writer, RecordBatch batch)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        switch (writer)
        {
            case Writer.RowGroup:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false);
                await w.WriteRowGroupAsync(batch);
                await w.CloseAsync();
                break;
            }
            case Writer.Batch:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false);
                await w.WriteBatchAsync(batch);
                await w.CloseAsync();
                break;
            }
            default:
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false);
                await w.AppendAsync(batch);
                await w.CloseAsync();
                break;
            }
        }

        return path;
    }

    private static RecordBatch Batch(IArrowArray column) => new(
        new Apache.Arrow.Schema([new Field("c", column.Data.DataType, nullable: true)], null), [column], column.Length);

    private static async Task<(IArrowType Type, List<string> Rows, EngineeredWood.Parquet.Metadata.FileMetaData Footer)> ReadAsync(string path)
    {
        var registry = new ExtensionTypeRegistry();
        registry.Register(new TagDefinition());
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false,
            new ParquetReadOptions { ExtensionRegistry = registry });
        var footer = await reader.ReadMetadataAsync();
        var rows = new List<string>();
        IArrowType? type = null;
        await foreach (var batch in reader.ReadAllAsync())
        {
            type = batch.Column(0).Data.DataType;
            rows.AddRange(Enumerable.Range(0, batch.Length).Select(i => ArrowValues.Render(batch.Column(0), i)));
        }

        return (type!, rows, footer);
    }

    [Theory]
    [MemberData(nameof(Matrix))]
    public async Task AnExtensionOverNestedStorage_IsWrittenAsItsStorage(string storageName, Writer writer)
    {
        var storage = Storage(storageName);
        string bare = await WriteAsync(writer, Batch(storage));
        string tagged = await WriteAsync(writer, Batch(new TagType(storage.Data.DataType).CreateArray(storage)));

        var (bareType, bareRows, bareFooter) = await ReadAsync(bare);
        var (taggedType, taggedRows, taggedFooter) = await ReadAsync(tagged);

        // The values: the extension's equal to the bare storage's, and to what was written.
        var expected = Enumerable.Range(0, storage.Length).Select(i => ArrowValues.Render(storage, i)).ToList();
        Assert.Equal(expected, bareRows);
        Assert.Equal(expected, taggedRows);

        // The Parquet schema is the bare storage's, element for element.
        Assert.Equal(bareFooter.Schema.Count, taggedFooter.Schema.Count);
        for (int i = 0; i < bareFooter.Schema.Count; i++)
        {
            Assert.Equal(bareFooter.Schema[i].Name, taggedFooter.Schema[i].Name);
            Assert.Equal(bareFooter.Schema[i].Type, taggedFooter.Schema[i].Type);
            Assert.Equal(bareFooter.Schema[i].RepetitionType, taggedFooter.Schema[i].RepetitionType);
            Assert.Equal(bareFooter.Schema[i].LogicalType, taggedFooter.Schema[i].LogicalType);
            Assert.Equal(bareFooter.Schema[i].ConvertedType, taggedFooter.Schema[i].ConvertedType);
        }

        // Read back as the storage, even with the extension registered: the reader restores an extension only from a
        // Parquet annotation (UUID, VARIANT), never from ARROW:schema, for any storage, flat or nested. Pinned so that
        // a change to that is made on purpose.
        Assert.IsNotType<TagType>(taggedType);
        Assert.True(EngineeredWood.Arrow.ArrowTypeEquality.SameType(bareType, taggedType),
            $"extension read back as {taggedType}, bare storage as {bareType}");
    }

    // A large list is refused bare, and the same, saying the same, under an extension.
    [Theory]
    [InlineData(Writer.RowGroup)]
    [InlineData(Writer.Batch)]
    [InlineData(Writer.Buffered)]
    public async Task AnExtensionOverALargeList_IsRefusedAsTheBareLargeListIs(Writer writer)
    {
        var values = new Int32Array.Builder().Append(1).Append(2).Build();
        var storage = new LargeListArray(new LargeListType(Int32Type.Default), 1,
            new ArrowBuffer.Builder<long>().Append(0).Append(2).Build(), values, ArrowBuffer.Empty, 0, 0);

        var bare = await Assert.ThrowsAsync<NotSupportedException>(() => WriteAsync(writer, Batch(storage)));
        var tagged = await Assert.ThrowsAsync<NotSupportedException>(
            () => WriteAsync(writer, Batch(new TagType(storage.Data.DataType).CreateArray(storage))));
        Assert.Equal(bare.Message, tagged.Message);
    }
}
