// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using EngineeredWood.Compression;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Tests.Parquet.Interop;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// A flat top-level column is written with the physical type and type length of ITS OWN schema element: the root's
/// i-th child. Both writers used to look the element up by name anywhere in the schema, so a nested element of the
/// same name that came earlier (s.id before id) lent the flat column its type: int64 values were encoded as INT32 and
/// read back wrong, fsb(4) values were written as fsb(16), and a string column resolved to an INT32 list element.
/// Sibling-divergence audit finding #3.
/// </summary>
public class FlatLeafByPositionTests : IDisposable
{
    private readonly string _tempDir;

    public FlatLeafByPositionTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-flat-leaf-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    public enum Writer { RowGroup, Batch, Buffered }

    public enum Options { Default, V1NoDictionary }

    /// <summary>
    /// One schema: the batch, which top-level column is the flat one under test, and what its leaf must be declared as.
    /// <see cref="Shadowed"/> says whether a same-named nested element comes before it (the bug's precondition).
    /// </summary>
    private sealed record Case(RecordBatch Batch, int FlatColumn, PhysicalType Type, int? TypeLength, bool Shadowed);

    public static readonly string[] CaseNames =
    [
        "struct_int32_then_int64",
        "struct_fsb16_then_fsb4",
        "list_item_int32_then_string",
        "deep_struct_int32_then_int64",
        "map_key_int32_then_string",
        "map_value_int32_then_int64",
        "list_group_then_int64",
        "control_int64_then_struct_int32",
    ];

    public static TheoryData<string, Writer, Options, bool> Matrix()
    {
        var data = new TheoryData<string, Writer, Options, bool>();
        foreach (var name in CaseNames)
            foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
                foreach (var options in (Options[])Enum.GetValues(typeof(Options)))
                    foreach (bool pageIndex in new[] { true, false })
                        data.Add(name, writer, options, pageIndex);
        return data;
    }

    private static Case Build(string name) => name switch
    {
        "struct_int32_then_int64" => new(
            Batch(("s", Struct(("id", Int32s(10, 20, 30)))), ("id", Int64s(1, 2, 3))),
            1, PhysicalType.Int64, null, true),
        "struct_fsb16_then_fsb4" => new(
            Batch(("s", Struct(("k", Fsb(16, 3)))), ("k", Fsb(4, 3))),
            1, PhysicalType.FixedLenByteArray, 4, true),
        "list_item_int32_then_string" => new(
            Batch(("l", ListOfInt32s()), ("item", Strings("a", null, "ccc"))),
            1, PhysicalType.ByteArray, null, true),
        "deep_struct_int32_then_int64" => new(
            Batch(("s", Struct(("t", Struct(("id", Int32s(10, 20, 30)))))), ("id", Int64s(1L << 40, -2, 3))),
            1, PhysicalType.Int64, null, true),
        "map_key_int32_then_string" => new(
            Batch(("m", MapOf(Int32Type.Default, StringType.Default)), ("key", Strings("x", "yy", null))),
            1, PhysicalType.ByteArray, null, true),
        "map_value_int32_then_int64" => new(
            Batch(("m", MapOf(StringType.Default, Int32Type.Default)), ("value", Int64s(1L << 33, 2, 3))),
            1, PhysicalType.Int64, null, true),
        // The LIST's repeated group is named "list": a group, with no physical type at all.
        "list_group_then_int64" => new(
            Batch(("l", ListOfInt32s()), ("list", Int64s(7, 8, 9))),
            1, PhysicalType.Int64, null, true),
        // The nested element comes AFTER the flat column: name lookup found the right one. Passed before the fix.
        "control_int64_then_struct_int32" => new(
            Batch(("id", Int64s(1, 2, 3)), ("s", Struct(("id", Int32s(10, 20, 30))))),
            0, PhysicalType.Int64, null, false),
        _ => throw new ArgumentOutOfRangeException(nameof(name)),
    };

    [Theory]
    [MemberData(nameof(Matrix))]
    public async Task AFlatColumn_IsWrittenWithItsOwnElement(string caseName, Writer writer, Options options, bool pageIndex)
    {
        var c = Build(caseName);
        string path = await WriteAsync(writer, WriteOptions(options, pageIndex), c.Batch);

        // Values: every column, every row.
        Assert.Equal(Rows(c.Batch), await ReadRowsAsync(path));

        // Footer: the flat column's element, and its chunk, carry its own physical type and length.
        var metadata = await ReadMetadataAsync(path);
        string flatName = c.Batch.Schema.FieldsList[c.FlatColumn].Name;
        var element = RootChild(metadata.Schema, c.FlatColumn);
        Assert.Equal(flatName, element.Name);
        Assert.Equal(c.Type, element.Type);
        Assert.Equal(c.TypeLength, element.TypeLength);

        var chunk = Assert.Single(
            Assert.Single(metadata.RowGroups).Columns,
            col => col.MetaData!.PathInSchema!.SequenceEqual(new[] { flatName }));
        Assert.Equal(c.Type, chunk.MetaData!.Type);

        // The precondition: a same-named nested element comes first, and it is not the flat column's type.
        int firstByName = Enumerable.Range(1, metadata.Schema.Count - 1).First(i => metadata.Schema[i].Name == flatName);
        bool shadowed = !ReferenceEquals(metadata.Schema[firstByName], element)
            && (metadata.Schema[firstByName].Type != c.Type || metadata.Schema[firstByName].TypeLength != c.TypeLength);
        Assert.Equal(c.Shadowed, shadowed);
    }

    public static TheoryData<Writer> Writers()
    {
        var data = new TheoryData<Writer>();
        foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
            data.Add(writer);
        return data;
    }

    /// <summary>
    /// Two top-level columns of the same name are refused: positionally they would now encode correctly, but nothing
    /// downstream can tell them apart (path_in_schema, the per-column options, a read by name, pyarrow's read_table).
    /// The refusal comes before anything is captured, so the same writer then takes a valid batch.
    /// </summary>
    [Theory]
    [MemberData(nameof(Writers))]
    public async Task DuplicateTopLevelNames_AreRefused_AndTheWriterStaysUsable(Writer writer)
    {
        var duplicate = Batch(("id", Int32s(1, 2, 3)), ("id", Int64s(1, 2, 3)));
        var valid = Batch(("id", Int32s(1, 2, 3)), ("id2", Int64s(1, 2, 3)));
        var options = WriteOptions(Options.Default, pageIndex: true);

        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using (var file = new LocalSequentialFile(path))
        {
            if (writer == Writer.Buffered)
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false, options);
                var e = await Assert.ThrowsAsync<ArgumentException>(async () => await w.AppendAsync(duplicate));
                Assert.Contains("more than one top-level column named 'id'", e.Message);
                await w.AppendAsync(valid);
                await w.CloseAsync();
            }
            else
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                var e = await Assert.ThrowsAsync<ArgumentException>(async () =>
                {
                    if (writer == Writer.RowGroup) await w.WriteRowGroupAsync(duplicate);
                    else await w.WriteBatchAsync(duplicate);
                });
                Assert.Contains("more than one top-level column named 'id'", e.Message);
                if (writer == Writer.RowGroup) await w.WriteRowGroupAsync(valid);
                else await w.WriteBatchAsync(valid);
                await w.CloseAsync();
            }
        }

        Assert.Equal(Rows(valid), await ReadRowsAsync(path));
    }

    [Theory]
    [MemberData(nameof(DeclaringWriter.Kinds), MemberType = typeof(DeclaringWriter))]
    public async Task DeclareSchema_RefusesDuplicateTopLevelNames(DeclaringWriterKind kind)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        await using var w = new DeclaringWriter(kind, file);
        var schema = Batch(("id", Int32s(1)), ("id", Int64s(1))).Schema;
        var e = Assert.Throws<ArgumentException>(() => w.DeclareSchema(schema));
        Assert.Contains("more than one top-level column named 'id'", e.Message);
    }

    /// <summary>A nested field may share a top-level column's name, in either order: the paths differ.</summary>
    [Theory]
    [MemberData(nameof(Writers))]
    public async Task ANestedFieldNamedLikeATopLevelColumn_IsNotADuplicate(Writer writer)
    {
        var batch = Batch(("s", Struct(("id", Int32s(1, 2, 3)))), ("id", Int64s(4, 5, 6)), ("t", Struct(("id", Strings("a", "b", "c")))));
        string path = await WriteAsync(writer, WriteOptions(Options.Default, pageIndex: true), batch);
        Assert.Equal(Rows(batch), await ReadRowsAsync(path));
    }

    /// <summary>The probe batch, through the outside readers: the flat column decodes as a file holding it alone.</summary>
    [SkippableTheory]
    [InlineData(ExternalParquetReaders.DuckDb)]
    [InlineData(ExternalParquetReaders.DataFusion)]
    public async Task AFlatColumn_ReadsTheSameInAnOutsideReader(string reader)
    {
        Skip.IfNot(ExternalParquetReaders.Available, "the Parquet readers interop tier is not available");

        var c = Build("struct_int32_then_int64");
        string shadowed = await WriteAsync(Writer.Batch, WriteOptions(Options.Default, pageIndex: true), c.Batch);
        string alone = await WriteAsync(
            Writer.Batch, WriteOptions(Options.Default, pageIndex: true),
            Batch(("id", Int64s(1, 2, 3))));

        var fromAlone = ExternalParquetReaders.Read(reader, alone);
        Skip.IfNot(fromAlone.Installed, $"{reader} is not installed: {fromAlone.Error}");
        var fromShadowed = ExternalParquetReaders.Read(reader, shadowed);

        Assert.True(fromAlone.Result is not null, fromAlone.Error);
        Assert.True(fromShadowed.Result is not null, fromShadowed.Error);
        Assert.Equal(
            Assert.Single(fromAlone.Result!.Columns, col => col.Name == "id").Digest,
            Assert.Single(fromShadowed.Result!.Columns, col => col.Name == "id").Digest);
    }

    // ───── Writing and reading ─────

    private static ParquetWriteOptions WriteOptions(Options options, bool pageIndex) => options switch
    {
        Options.Default => new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            WritePageIndex = pageIndex,
        },
        Options.V1NoDictionary => new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DataPageVersion = DataPageVersion.V1,
            DictionaryEnabled = false,
            WritePageIndex = pageIndex,
        },
        _ => throw new ArgumentOutOfRangeException(nameof(options)),
    };

    private async Task<string> WriteAsync(Writer writer, ParquetWriteOptions options, RecordBatch batch)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        switch (writer)
        {
            case Writer.RowGroup:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                await w.WriteRowGroupAsync(batch);
                await w.CloseAsync();
                break;
            }
            case Writer.Batch:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                await w.WriteBatchAsync(batch);
                await w.CloseAsync();
                break;
            }
            default:
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false, options);
                await w.AppendAsync(batch);
                await w.CloseAsync();
                break;
            }
        }

        return path;
    }

    private static List<string> Rows(RecordBatch batch) =>
        [.. Enumerable.Range(0, batch.Length).Select(row => ArrowValues.RenderRow(batch, row))];

    private static async Task<List<string>> ReadRowsAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var rows = new List<string>();
        await foreach (var batch in reader.ReadAllAsync())
            rows.AddRange(Rows(batch));
        return rows;
    }

    private static async Task<FileMetaData> ReadMetadataAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        return await reader.ReadMetadataAsync();
    }

    /// <summary>The root's <paramref name="index"/>-th child, walking past each earlier child's subtree.</summary>
    private static SchemaElement RootChild(IReadOnlyList<SchemaElement> schema, int index)
    {
        int at = 1;
        for (int i = 0; i < index; i++)
            at = PastSubtree(schema, at);
        return schema[at];

        static int PastSubtree(IReadOnlyList<SchemaElement> schema, int at)
        {
            int children = schema[at].NumChildren ?? 0;
            at++;
            for (int c = 0; c < children; c++)
                at = PastSubtree(schema, at);
            return at;
        }
    }

    // ───── Arrays ─────

    private static RecordBatch Batch(params (string Name, IArrowArray Array)[] columns)
    {
        var builder = new Apache.Arrow.Schema.Builder();
        foreach (var (name, array) in columns)
            builder.Field(new Field(name, array.Data.DataType, nullable: true));
        return new RecordBatch(builder.Build(), columns.Select(c => c.Array), columns[0].Array.Length);
    }

    private static StructArray Struct(params (string Name, IArrowArray Array)[] fields)
    {
        var type = new StructType(fields.Select(f => new Field(f.Name, f.Array.Data.DataType, nullable: true)).ToList());
        return new StructArray(type, fields[0].Array.Length, fields.Select(f => f.Array), ArrowBuffer.Empty, nullCount: 0);
    }

    private static Int32Array Int32s(params int[] values) => new Int32Array.Builder().AppendRange(values).Build();

    private static Int64Array Int64s(params long[] values)
    {
        // A null in the middle, so the flat column's definition levels are exercised too.
        var builder = new Int64Array.Builder();
        for (int i = 0; i < values.Length; i++)
        {
            if (i == 1) builder.AppendNull();
            else builder.Append(values[i]);
        }
        return builder.Build();
    }

    private static StringArray Strings(params string?[] values)
    {
        var builder = new StringArray.Builder();
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull();
            else builder.Append(value);
        }
        return builder.Build();
    }

    private static FixedSizeBinaryArray Fsb(int width, int count)
    {
        var bytes = new byte[width * count];
        for (int i = 0; i < bytes.Length; i++)
            bytes[i] = (byte)(i * 7 + width);
        return new FixedSizeBinaryArray(new ArrayData(
            new FixedSizeBinaryType(width), count, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    /// <summary>list&lt;int32&gt;, element named "item": [1, 2], [], [3].</summary>
    private static ListArray ListOfInt32s()
    {
        var builder = new ListArray.Builder(Int32Type.Default);
        var values = (Int32Array.Builder)builder.ValueBuilder;
        builder.Append(); values.Append(1); values.Append(2);
        builder.Append();
        builder.Append(); values.Append(3);
        return builder.Build();
    }

    /// <summary>A three-row map of <paramref name="keyType"/> to <paramref name="valueType"/> (int32 or string each).</summary>
    private static MapArray MapOf(IArrowType keyType, IArrowType valueType)
    {
        var mapType = new MapType(keyType, valueType);
        IArrowArray keys = keyType is Int32Type ? Int32s(1, 2, 3) : Strings("a", "b", "c");
        IArrowArray values = valueType is Int32Type ? Int32s(10, 20, 30) : Strings("x", "y", "z");
        var entries = new StructArray(new StructType([mapType.KeyField, mapType.ValueField]), 3,
            [keys, values], ArrowBuffer.Empty, nullCount: 0);
        // Rows: {k1: v1, k2: v2}, {}, {k3: v3}.
        var offsets = new ArrowBuffer.Builder<int>().Append(0).Append(2).Append(2).Append(3).Build();
        return new MapArray(mapType, 3, offsets, entries, ArrowBuffer.Empty, nullCount: 0);
    }
}
