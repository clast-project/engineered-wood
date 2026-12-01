// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using EngineeredWood.Compression;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Data;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Tests.Parquet;

public class ParquetFileWriterTests : IDisposable
{
    private readonly string _tempDir;

    public ParquetFileWriterTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-write-test-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private string TempPath(string name) => Path.Combine(_tempDir, name);

    // --- Schema Conversion Tests ---

    [Fact]
    public void ArrowToSchema_Int32Column()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, nullable: false))
            .Build();

        var elements = ArrowToSchemaConverter.Convert(schema);

        Assert.Equal(2, elements.Count);
        Assert.Equal("schema", elements[0].Name);
        Assert.Equal(1, elements[0].NumChildren);
        Assert.Null(elements[0].Type);

        Assert.Equal("id", elements[1].Name);
        Assert.Equal(PhysicalType.Int32, elements[1].Type);
        Assert.Equal(FieldRepetitionType.Required, elements[1].RepetitionType);
    }

    [Fact]
    public void ArrowToSchema_StringColumn()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("name", StringType.Default, nullable: true))
            .Build();

        var elements = ArrowToSchemaConverter.Convert(schema);

        Assert.Equal("name", elements[1].Name);
        Assert.Equal(PhysicalType.ByteArray, elements[1].Type);
        Assert.Equal(FieldRepetitionType.Optional, elements[1].RepetitionType);
        Assert.IsType<LogicalType.StringType>(elements[1].LogicalType);
        Assert.Equal(ConvertedType.Utf8, elements[1].ConvertedType);
    }

    [Fact]
    public void ArrowToSchema_AllPrimitiveTypes()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("bool_col", BooleanType.Default, false))
            .Field(new Field("int8_col", Int8Type.Default, false))
            .Field(new Field("int16_col", Int16Type.Default, false))
            .Field(new Field("int32_col", Int32Type.Default, false))
            .Field(new Field("int64_col", Int64Type.Default, false))
            .Field(new Field("uint8_col", UInt8Type.Default, false))
            .Field(new Field("float_col", FloatType.Default, false))
            .Field(new Field("double_col", DoubleType.Default, false))
            .Field(new Field("string_col", StringType.Default, true))
            .Field(new Field("binary_col", BinaryType.Default, true))
            .Field(new Field("date_col", Date32Type.Default, false))
            .Build();

        var elements = ArrowToSchemaConverter.Convert(schema);
        Assert.Equal(12, elements.Count); // root + 11 fields
        Assert.Equal(11, elements[0].NumChildren);
    }

    // --- Round-Trip Tests ---

    [Fact]
    public async Task RoundTrip_SingleInt32Column_Required()
    {
        string path = TempPath("int32_required.parquet");
        var values = new int[] { 1, 2, 3, 4, 5 };
        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: false),
            new Int32Array.Builder().AppendRange(values).Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(5, col.Length);
            for (int i = 0; i < values.Length; i++)
                Assert.Equal(values[i], col.GetValue(i));
        });
    }

    [Fact]
    public async Task RoundTrip_SingleInt32Column_Optional()
    {
        string path = TempPath("int32_optional.parquet");
        var builder = new Int32Array.Builder();
        builder.Append(1);
        builder.AppendNull();
        builder.Append(3);
        builder.AppendNull();
        builder.Append(5);

        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: true),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(5, col.Length);
            Assert.Equal(1, col.GetValue(0));
            Assert.True(col.IsNull(1));
            Assert.Equal(3, col.GetValue(2));
            Assert.True(col.IsNull(3));
            Assert.Equal(5, col.GetValue(4));
        });
    }

    // Int8/UInt8/Int16/UInt16 are all written as the 4-byte Int32 PHYSICAL type, but every downstream
    // value extraction (dictionary encoder, PLAIN, the V2 encoders, statistics) reinterprets the Arrow
    // value buffer AT THE PHYSICAL WIDTH — so a 1-byte buffer read as int packs four rows into one value,
    // which the buffer's 64-byte padding hides instead of faulting. Pinned at the type boundaries, over
    // both the dictionary and the plain path.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RoundTrip_NarrowIntegerColumns(bool dictionaryEnabled)
    {
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DictionaryEnabled = dictionaryEnabled,
        };

        async Task Check<TArray, T>(string name, IArrowType type, T?[] expected, IArrowArray array)
            where TArray : IArrowArray, IReadOnlyList<T?>
            where T : struct
        {
            await WriteAndVerify(
                TempPath($"{name}_{dictionaryEnabled}.parquet"),
                MakeBatch(new Field("v", type, nullable: true), array),
                readBatch =>
                {
                    var col = Assert.IsType<TArray>(readBatch.Column(0));
                    Assert.Equal(expected, col);
                },
                options);
        }

        var int8 = new sbyte?[] { 1, -2, sbyte.MinValue, sbyte.MaxValue, null, 0 };
        var int8Builder = new Int8Array.Builder();
        foreach (var v in int8) { if (v is null) int8Builder.AppendNull(); else int8Builder.Append(v.Value); }
        await Check<Int8Array, sbyte>("int8", Int8Type.Default, int8, int8Builder.Build());

        var uint8 = new byte?[] { 1, 200, byte.MaxValue, null, 0 };
        var uint8Builder = new UInt8Array.Builder();
        foreach (var v in uint8) { if (v is null) uint8Builder.AppendNull(); else uint8Builder.Append(v.Value); }
        await Check<UInt8Array, byte>("uint8", UInt8Type.Default, uint8, uint8Builder.Build());

        var int16 = new short?[] { 1, -2, short.MinValue, short.MaxValue, null, 0 };
        var int16Builder = new Int16Array.Builder();
        foreach (var v in int16) { if (v is null) int16Builder.AppendNull(); else int16Builder.Append(v.Value); }
        await Check<Int16Array, short>("int16", Int16Type.Default, int16, int16Builder.Build());

        var uint16 = new ushort?[] { 1, 40000, ushort.MaxValue, null, 0 };
        var uint16Builder = new UInt16Array.Builder();
        foreach (var v in uint16) { if (v is null) uint16Builder.AppendNull(); else uint16Builder.Append(v.Value); }
        await Check<UInt16Array, ushort>("uint16", UInt16Type.Default, uint16, uint16Builder.Build());
    }

    // A required (no def levels) narrow column takes the direct buffer-copy path rather than the
    // per-row extraction — the same width assumption, a different branch.
    [Fact]
    public async Task RoundTrip_NarrowIntegerColumn_Required()
    {
        string path = TempPath("int8_required.parquet");
        var values = new sbyte[] { 1, 2, 3, 4, 5, sbyte.MinValue, sbyte.MaxValue };
        var batch = MakeBatch(
            new Field("v", Int8Type.Default, nullable: false),
            new Int8Array.Builder().AppendRange(values).Build());

        await WriteAndVerify(path, batch, readBatch =>
        {
            var col = Assert.IsType<Int8Array>(readBatch.Column(0));
            Assert.Equal(values.Length, col.Length);
            for (int i = 0; i < values.Length; i++)
                Assert.Equal(values[i], col.GetValue(i));
        });
    }

    // A SLICED array — Arrow's zero-copy view onto a sub-range (Data.Offset != 0), which is the idiomatic way
    // to take part of a column. Every encoder here indexes the raw value buffer from slot 0, so an
    // unnormalized view writes rows 0..len where the caller meant N..N+len. Nothing raises: the def levels
    // come from the offset-aware IsNull, so a nullable column comes back with its nulls in the RIGHT places
    // and its values from the WRONG rows. Pinned per type, since each takes a different encoder.
    [Fact]
    public async Task RoundTrip_SlicedColumns_WriteTheSlicedRows()
    {
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        async Task Check(string name, Field field, IArrowArray sliced, Action<IArrowArray> verify)
        {
            Assert.NotEqual(0, sliced.Data.Offset); // the test is meaningless if the slice was materialized
            await WriteAndVerify(
                TempPath($"sliced_{name}.parquet"),
                MakeBatch(field, sliced),
                readBatch => verify(readBatch.Column(0)),
                options);
        }

        // Fixed-width, required.
        var i32 = new Int32Array.Builder()
            .AppendRange(Enumerable.Range(0, 10).Select(i => i * 100)).Build();
        await Check("int32", new Field("v", Int32Type.Default, false), i32.Slice(3, 4), col =>
        {
            var a = Assert.IsType<Int32Array>(col);
            Assert.Equal([300, 400, 500, 600], Enumerable.Range(0, a.Length).Select(i => a.GetValue(i)!.Value));
        });

        // Fixed-width, NULLABLE — validity is offset-aware while the values were not, so this is the case
        // that produced a plausible-looking batch with the wrong values under the right nulls.
        var nb = new Int32Array.Builder();
        for (int i = 0; i < 10; i++) { if (i % 3 == 0) nb.AppendNull(); else nb.Append(i * 100); }
        await Check("int32_null", new Field("v", Int32Type.Default, true), nb.Build().Slice(3, 4), col =>
        {
            var a = Assert.IsType<Int32Array>(col);
            Assert.Equal([null, 400, 500, null],
                Enumerable.Range(0, a.Length).Select(i => a.IsNull(i) ? (int?)null : a.GetValue(i)!.Value));
        });

        // Byte array — the offsets buffer is the indirection.
        var sb = new StringArray.Builder();
        foreach (var s in new[] { "a0", "b1", "c2", "d3", "e4", "f5", "g6", "h7" }) sb.Append(s);
        await Check("string", new Field("v", StringType.Default, false), sb.Build().Slice(3, 4), col =>
        {
            var a = Assert.IsType<StringArray>(col);
            Assert.Equal(["d3", "e4", "f5", "g6"], Enumerable.Range(0, a.Length).Select(i => a.GetString(i)));
        });

        // Bit-packed, where the offset is a BIT offset. This path was already correct (it reads through
        // GetValue rather than the raw buffer); it is here so a future rewrite cannot regress it silently.
        var bb = new BooleanArray.Builder();
        for (int i = 0; i < 12; i++) bb.Append(i % 2 == 0);
        await Check("bool", new Field("v", BooleanType.Default, false), bb.Build().Slice(3, 4), col =>
        {
            var a = Assert.IsType<BooleanArray>(col);
            Assert.Equal([false, true, false, true],
                Enumerable.Range(0, a.Length).Select(i => a.GetValue(i)!.Value));
        });

        // 8-byte width, to show this is not specific to the 4-byte physical type.
        var i64 = new Int64Array.Builder()
            .AppendRange(Enumerable.Range(0, 10).Select(i => (long)i * 1000)).Build();
        await Check("int64", new Field("v", Int64Type.Default, false), i64.Slice(3, 4), col =>
        {
            var a = Assert.IsType<Int64Array>(col);
            Assert.Equal([3000L, 4000L, 5000L, 6000L],
                Enumerable.Range(0, a.Length).Select(i => a.GetValue(i)!.Value));
        });
    }

    // A sliced NESTED column decomposes through a different path (NestedLevelWriter), and was wrong in the
    // same way — struct children are not sliced with their parent, so the parent's offset is what selects
    // the child's rows.
    [Fact]
    public async Task RoundTrip_SlicedStructColumn_WritesTheSlicedRows()
    {
        var inner = new Int32Array.Builder()
            .AppendRange(Enumerable.Range(0, 10).Select(i => i * 100)).Build();
        var structType = new Apache.Arrow.Types.StructType([new Field("n", Int32Type.Default, false)]);
        var full = new StructArray(structType, 10, [inner], ArrowBuffer.Empty, nullCount: 0);
        var sliced = (StructArray)((Apache.Arrow.Array)full).Slice(3, 4);
        Assert.NotEqual(0, sliced.Data.Offset);

        await WriteAndVerify(
            TempPath("sliced_struct.parquet"),
            MakeBatch(new Field("s", structType, false), sliced),
            readBatch =>
            {
                var st = Assert.IsType<StructArray>(readBatch.Column(0));
                var n = Assert.IsType<Int32Array>(st.Fields[0]);
                Assert.Equal([300, 400, 500, 600],
                    Enumerable.Range(0, n.Length).Select(i => n.GetValue(i)!.Value));
            },
            new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed });
    }

    // Auto-split slices the batch per row group, and a STRUCT has no flat value buffer for the slice copy to
    // work from — its children are separate arrays that are not sliced with the parent. That used to refuse
    // the write outright ("Auto-split does not support column type struct"), so ANY batch with a nested
    // column above RowGroupMaxRows failed. Each row group must now carry its own rows, in order.
    [Fact]
    public async Task RoundTrip_NestedColumn_AutoSplitAcrossRowGroups()
    {
        const int rows = 10;
        var inner = new Int32Array.Builder()
            .AppendRange(Enumerable.Range(0, rows).Select(i => i * 100)).Build();
        var structType = new Apache.Arrow.Types.StructType([new Field("n", Int32Type.Default, false)]);
        var st = new StructArray(structType, rows, [inner], ArrowBuffer.Empty, nullCount: 0);

        string path = TempPath("nested_autosplit.parquet");
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("s", structType, false)).Build();
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            RowGroupMaxRows = 4, // forces 4 + 4 + 2
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(new RecordBatch(schema, [st], rows));
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Equal(3, metadata.RowGroups.Count);
        Assert.Equal(rows, metadata.NumRows);

        // Read every group back in order — the values must be the original sequence, not group 0 repeated.
        var seen = new List<int>();
        for (int g = 0; g < metadata.RowGroups.Count; g++)
        {
            var batch = await reader.ReadRowGroupAsync(g);
            var s = Assert.IsType<StructArray>(batch.Column(0));
            var n = Assert.IsType<Int32Array>(s.Fields[0]);
            for (int i = 0; i < batch.Length; i++)
                seen.Add(n.GetValue(i)!.Value);
        }

        Assert.Equal(Enumerable.Range(0, rows).Select(i => i * 100), seen);
    }

    // A NULLABLE column auto-split across row groups used to be re-aligned against the WRONG validity bits
    // from the first boundary onward (issue #155). The slice handed to CopyArray has an unknown (negative)
    // null count, so the branch that copies the bitmap with the slice's offset applied was skipped and the
    // ORIGINAL bitmap was reused unshifted — row group N read its validity starting at bit 0.
    //
    // ['A', null, 'C'] happened to survive by luck (unshifted bit 0 is 'A', valid), so the case that pins
    // this down is one whose nulls fall BEFORE a boundary.
    [Theory]
    [InlineData("A,B,C")]
    [InlineData("A,-,C")]
    [InlineData("-,B,C")]
    [InlineData("-,-,C")]
    [InlineData("-,B,C,-,E")]
    [InlineData("-,B,C,D")] // nulls only in group 1: later groups are null-free
    public async Task RoundTrip_NullableStringColumn_AutoSplitPreservesNullPositions(string spec)
    {
        // "-" is a null; anything else is that literal string.
        string?[] values = spec.Split(',').Select(v => v == "-" ? null : v).ToArray();

        var builder = new StringArray.Builder();
        foreach (var v in values)
        {
            if (v is null) builder.AppendNull();
            else builder.Append(v);
        }

        var column = builder.Build();
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("s", StringType.Default, nullable: true)).Build();
        var batch = new RecordBatch(schema, [column], values.Length);

        string path = TempPath($"nullable_autosplit_{spec.Replace(',', '_')}.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            RowGroupMaxRows = 2,
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        Assert.Equal(values, await ReadStringColumn(path));
    }

    // The int64 shape of the same defect: a fixed-width column takes a different arm of CopyArray's switch
    // but shares the one bitmap decision above.
    [Fact]
    public async Task RoundTrip_NullableInt64Column_AutoSplitPreservesNullPositions()
    {
        const int rows = 11;
        var builder = new Int64Array.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (i % 3 == 0) builder.AppendNull();
            else builder.Append(i);
        }

        var column = builder.Build();
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("n", Int64Type.Default, nullable: true)).Build();
        var batch = new RecordBatch(schema, [column], rows);

        string path = TempPath("nullable_int64_autosplit.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            RowGroupMaxRows = 2,
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();

        var seen = new List<long?>();
        for (int g = 0; g < metadata.RowGroups.Count; g++)
        {
            var read = await reader.ReadRowGroupAsync(g);
            var n = Assert.IsType<Int64Array>(read.Column(0));
            for (int i = 0; i < read.Length; i++)
                seen.Add(n.GetValue(i));
        }

        var expected = Enumerable.Range(0, rows).Select(i => i % 3 == 0 ? (long?)null : i);
        Assert.Equal(expected, seen);
    }

    // A BOOLEAN column packs its values into a bitmap as well, so the value copy and the validity copy must
    // both honour the slice offset — a shift of either one is invisible in a single-row-group file.
    [Fact]
    public async Task RoundTrip_NullableBooleanColumn_AutoSplitPreservesNullPositions()
    {
        const int rows = 11;
        var builder = new BooleanArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (i % 3 == 0) builder.AppendNull();
            else builder.Append(i % 2 == 0);
        }

        var column = builder.Build();
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("b", BooleanType.Default, nullable: true)).Build();
        var batch = new RecordBatch(schema, [column], rows);

        string path = TempPath("nullable_bool_autosplit.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            RowGroupMaxRows = 2,
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();

        var seen = new List<bool?>();
        for (int g = 0; g < metadata.RowGroups.Count; g++)
        {
            var read = await reader.ReadRowGroupAsync(g);
            var b = Assert.IsType<BooleanArray>(read.Column(0));
            for (int i = 0; i < read.Length; i++)
                seen.Add(b.GetValue(i));
        }

        var expected = Enumerable.Range(0, rows).Select(i => i % 3 == 0 ? (bool?)null : i % 2 == 0);
        Assert.Equal(expected, seen);
    }

    /// <summary>Reads every row group of a single-string-column file back, in order.</summary>
    private static async Task<string?[]> ReadStringColumn(string path)
    {
        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();

        var seen = new List<string?>();
        for (int g = 0; g < metadata.RowGroups.Count; g++)
        {
            var batch = await reader.ReadRowGroupAsync(g);
            var s = Assert.IsType<StringArray>(batch.Column(0));
            for (int i = 0; i < batch.Length; i++)
                seen.Add(s.IsNull(i) ? null : s.GetString(i));
        }

        return seen.ToArray();
    }

    /// <summary>Rows 0..n of a list column as flat int arrays, for comparing what came back.</summary>
    private static int[][] ListRows(ListArray list) =>
        Enumerable.Range(0, list.Length)
            .Select(i =>
            {
                var slice = (Int32Array)list.GetSlicedValues(i)!;
                return Enumerable.Range(0, slice.Length).Select(j => slice.GetValue(j)!.Value).ToArray();
            })
            .ToArray();

    private static ListArray BuildListColumn(int rows, ListType type)
    {
        // Row i is [i*10, i*10+1, ... ] of length (i % 3) + 1, so lengths vary and the offsets buffer is the
        // only thing that says where a row's values start.
        var values = new Int32Array.Builder();
        var offsets = new int[rows + 1];
        int total = 0;
        for (int i = 0; i < rows; i++)
        {
            offsets[i] = total;
            int len = (i % 3) + 1;
            for (int k = 0; k < len; k++) values.Append(i * 10 + k);
            total += len;
        }
        offsets[rows] = total;

        var offsetBytes = new byte[offsets.Length * 4];
        System.Runtime.InteropServices.MemoryMarshal.AsBytes(offsets.AsSpan()).CopyTo(offsetBytes);
        return new ListArray(
            type, rows, new ArrowBuffer(offsetBytes), values.Build(), ArrowBuffer.Empty, nullCount: 0);
    }

    private static MapArray BuildMapColumn(int rows, MapType type)
    {
        // Row i is {"k<i>": i * 100} — one entry each, so a mis-slotted gather shows up as the wrong key.
        var keys = new StringArray.Builder();
        var vals = new Int32Array.Builder();
        var offsets = new int[rows + 1];
        for (int i = 0; i < rows; i++)
        {
            offsets[i] = i;
            keys.Append($"k{i}");
            vals.Append(i * 100);
        }
        offsets[rows] = rows;

        var offsetBytes = new byte[offsets.Length * 4];
        System.Runtime.InteropServices.MemoryMarshal.AsBytes(offsets.AsSpan()).CopyTo(offsetBytes);

        var entries = new StructArray(
            type.KeyValueType, rows, [keys.Build(), vals.Build()], ArrowBuffer.Empty, nullCount: 0);
        return new MapArray(
            type, rows, new ArrowBuffer(offsetBytes), entries, ArrowBuffer.Empty, nullCount: 0);
    }

    // A sliced LIST or MAP column used to be the one shape CompactSlicedColumns could not normalize —
    // ArrowCompute.Take had no arm for it, so the write refused outright. A list reaches its child through
    // its offsets buffer rather than by being sliced with its parent, so the parent's offset is what picks
    // which offset PAIR a row uses; ignoring it writes rows 0..len where the caller meant N..N+len.
    [Fact]
    public async Task RoundTrip_SlicedListAndMapColumns_WriteTheSlicedRows()
    {
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        var listType = new ListType(new Field("element", Int32Type.Default, nullable: false));
        var slicedList = (ListArray)((Apache.Arrow.Array)BuildListColumn(10, listType)).Slice(3, 4);
        Assert.NotEqual(0, slicedList.Data.Offset); // meaningless if the slice was materialized

        await WriteAndVerify(
            TempPath("sliced_list.parquet"),
            MakeBatch(new Field("numbers", listType, nullable: false), slicedList),
            readBatch =>
            {
                var list = Assert.IsType<ListArray>(readBatch.Column(0));
                Assert.Equal(4, list.Length);
                // Rows 3..6, whose lengths are 1, 2, 3, 1 — not rows 0..3.
                Assert.Equal(
                    [[30], [40, 41], [50, 51, 52], [60]],
                    ListRows(list));
            },
            options);

        var mapType = new MapType(
            new Field("key", StringType.Default, nullable: false),
            new Field("value", Int32Type.Default, nullable: true));
        var slicedMap = (MapArray)((Apache.Arrow.Array)BuildMapColumn(10, mapType)).Slice(3, 4);
        Assert.NotEqual(0, slicedMap.Data.Offset);

        await WriteAndVerify(
            TempPath("sliced_map.parquet"),
            MakeBatch(new Field("m", mapType, nullable: false), slicedMap),
            readBatch =>
            {
                var map = Assert.IsType<MapArray>(readBatch.Column(0));
                Assert.Equal(4, map.Length);

                var keys = Assert.IsType<StringArray>(map.Keys);
                var vals = Assert.IsType<Int32Array>(map.Values);
                Assert.Equal(
                    ["k3", "k4", "k5", "k6"],
                    Enumerable.Range(0, keys.Length).Select(i => keys.GetString(i)));
                Assert.Equal(
                    [300, 400, 500, 600],
                    Enumerable.Range(0, vals.Length).Select(i => vals.GetValue(i)!.Value));
            },
            options);
    }

    // The other half of the same gap: auto-split slices the batch per row group, and a LIST or MAP column
    // used to hit CopyArray's refusal ("Auto-split does not support column type list"), so ANY batch with a
    // list or map column above RowGroupMaxRows could not be written at all. Each row group must now carry
    // its own rows, in order.
    [Fact]
    public async Task RoundTrip_ListAndMapColumns_AutoSplitAcrossRowGroups()
    {
        const int rows = 10;
        var listType = new ListType(new Field("element", Int32Type.Default, nullable: false));
        var mapType = new MapType(
            new Field("key", StringType.Default, nullable: false),
            new Field("value", Int32Type.Default, nullable: true));

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("numbers", listType, nullable: false))
            .Field(new Field("m", mapType, nullable: false))
            .Build();

        string path = TempPath("list_map_autosplit.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            RowGroupMaxRows = 4, // forces 4 + 4 + 2
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(new RecordBatch(
                schema, [BuildListColumn(rows, listType), BuildMapColumn(rows, mapType)], rows));
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Equal(3, metadata.RowGroups.Count);
        Assert.Equal(rows, metadata.NumRows);

        // Read every group back in order — the rows must be the original sequence, not group 0 repeated.
        var seenLists = new List<int[]>();
        var seenKeys = new List<string>();
        for (int g = 0; g < metadata.RowGroups.Count; g++)
        {
            var batch = await reader.ReadRowGroupAsync(g);
            seenLists.AddRange(ListRows(Assert.IsType<ListArray>(batch.Column(0))));

            var map = Assert.IsType<MapArray>(batch.Column(1));
            var keys = Assert.IsType<StringArray>(map.Keys);
            for (int i = 0; i < keys.Length; i++)
                seenKeys.Add(keys.GetString(i));
        }

        var expectedLists = ListRows(BuildListColumn(rows, listType));
        Assert.Equal(expectedLists, seenLists);
        Assert.Equal(Enumerable.Range(0, rows).Select(i => $"k{i}"), seenKeys);
    }

    [Fact]
    public async Task RoundTrip_Int64Column()
    {
        string path = TempPath("int64.parquet");
        var values = new long[] { long.MinValue, -1, 0, 1, long.MaxValue };
        var batch = MakeBatch(
            new Field("val", Int64Type.Default, nullable: false),
            new Int64Array.Builder().AppendRange(values).Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int64Array)readBatch.Column(0);
            for (int i = 0; i < values.Length; i++)
                Assert.Equal(values[i], col.GetValue(i));
        });
    }

    [Fact]
    public async Task RoundTrip_FloatAndDouble()
    {
        string path = TempPath("float_double.parquet");
        var floats = new float[] { 0f, 1.5f, -3.14f, float.MaxValue, float.MinValue };
        var doubles = new double[] { 0.0, 2.718281828, -1e100, double.MaxValue, double.MinValue };

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("f", FloatType.Default, false))
            .Field(new Field("d", DoubleType.Default, false))
            .Build();

        var batch = new RecordBatch(schema,
            [
                new FloatArray.Builder().AppendRange(floats).Build(),
                new DoubleArray.Builder().AppendRange(doubles).Build()
            ], 5);

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var fCol = (FloatArray)readBatch.Column(0);
            var dCol = (DoubleArray)readBatch.Column(1);
            for (int i = 0; i < 5; i++)
            {
                Assert.Equal(floats[i], fCol.GetValue(i));
                Assert.Equal(doubles[i], dCol.GetValue(i));
            }
        });
    }

    [Fact]
    public async Task RoundTrip_BooleanColumn()
    {
        string path = TempPath("bool.parquet");
        var builder = new BooleanArray.Builder();
        builder.Append(true);
        builder.Append(false);
        builder.Append(true);
        builder.Append(true);
        builder.Append(false);

        var batch = MakeBatch(
            new Field("flag", BooleanType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (BooleanArray)readBatch.Column(0);
            Assert.True(col.GetValue(0));
            Assert.False(col.GetValue(1));
            Assert.True(col.GetValue(2));
            Assert.True(col.GetValue(3));
            Assert.False(col.GetValue(4));
        });
    }

    [Fact]
    public async Task RoundTrip_StringColumn()
    {
        string path = TempPath("string.parquet");
        var strings = new[] { "hello", "world", "", "parquet", "test" };
        var builder = new StringArray.Builder();
        foreach (var s in strings) builder.Append(s);

        var batch = MakeBatch(
            new Field("text", StringType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (StringArray)readBatch.Column(0);
            for (int i = 0; i < strings.Length; i++)
                Assert.Equal(strings[i], col.GetString(i));
        });
    }

    [Fact]
    public async Task RoundTrip_StringColumn_WithNulls()
    {
        string path = TempPath("string_null.parquet");
        var builder = new StringArray.Builder();
        builder.Append("hello");
        builder.AppendNull();
        builder.Append("world");
        builder.AppendNull();
        builder.Append("");

        var batch = MakeBatch(
            new Field("text", StringType.Default, nullable: true),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (StringArray)readBatch.Column(0);
            Assert.Equal("hello", col.GetString(0));
            Assert.True(col.IsNull(1));
            Assert.Equal("world", col.GetString(2));
            Assert.True(col.IsNull(3));
            Assert.Equal("", col.GetString(4));
        });
    }

    [Fact]
    public async Task RoundTrip_BinaryColumn()
    {
        string path = TempPath("binary.parquet");
        var builder = new BinaryArray.Builder();
        builder.Append(new byte[] { 1, 2, 3 });
        builder.Append(new byte[] { 4, 5 });
        builder.Append(System.Array.Empty<byte>());
        builder.Append(new byte[] { 6 });

        var batch = MakeBatch(
            new Field("data", BinaryType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (BinaryArray)readBatch.Column(0);
            Assert.Equal(new byte[] { 1, 2, 3 }, col.GetBytes(0).ToArray());
            Assert.Equal(new byte[] { 4, 5 }, col.GetBytes(1).ToArray());
            Assert.Empty(col.GetBytes(2).ToArray());
            Assert.Equal(new byte[] { 6 }, col.GetBytes(3).ToArray());
            GC.KeepAlive(col);
        });
    }

    [Fact]
    public async Task RoundTrip_MultipleColumns_MixedTypes()
    {
        string path = TempPath("mixed.parquet");

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, false))
            .Field(new Field("value", DoubleType.Default, true))
            .Field(new Field("name", StringType.Default, true))
            .Build();

        var idBuilder = new Int32Array.Builder();
        var valBuilder = new DoubleArray.Builder();
        var nameBuilder = new StringArray.Builder();

        for (int i = 0; i < 100; i++)
        {
            idBuilder.Append(i);
            if (i % 5 == 0) valBuilder.AppendNull(); else valBuilder.Append(i * 1.5);
            if (i % 7 == 0) nameBuilder.AppendNull(); else nameBuilder.Append($"name_{i}");
        }

        var batch = new RecordBatch(schema,
            [idBuilder.Build(), valBuilder.Build(), nameBuilder.Build()], 100);

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            Assert.Equal(100, readBatch.Length);
            Assert.Equal(3, readBatch.ColumnCount);

            var ids = (Int32Array)readBatch.Column(0);
            var vals = (DoubleArray)readBatch.Column(1);
            var names = (StringArray)readBatch.Column(2);

            for (int i = 0; i < 100; i++)
            {
                Assert.Equal(i, ids.GetValue(i));
                if (i % 5 == 0) Assert.True(vals.IsNull(i));
                else Assert.Equal(i * 1.5, vals.GetValue(i));
                if (i % 7 == 0) Assert.True(names.IsNull(i));
                else Assert.Equal($"name_{i}", names.GetString(i));
            }
        });
    }

    [Fact]
    public async Task RoundTrip_LargeDataset_MultiplePages()
    {
        string path = TempPath("large.parquet");
        int rowCount = 100_000;

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, false))
            .Field(new Field("value", Int64Type.Default, false))
            .Build();

        var idBuilder = new Int32Array.Builder();
        var valBuilder = new Int64Array.Builder();
        for (int i = 0; i < rowCount; i++)
        {
            idBuilder.Append(i);
            valBuilder.Append((long)i * 1000);
        }

        var batch = new RecordBatch(schema,
            [idBuilder.Build(), valBuilder.Build()], rowCount);

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            Assert.Equal(rowCount, readBatch.Length);
            var ids = (Int32Array)readBatch.Column(0);
            var vals = (Int64Array)readBatch.Column(1);

            // Spot-check
            Assert.Equal(0, ids.GetValue(0));
            Assert.Equal(0L, vals.GetValue(0));
            Assert.Equal(50_000, ids.GetValue(50_000));
            Assert.Equal(50_000_000L, vals.GetValue(50_000));
            Assert.Equal(rowCount - 1, ids.GetValue(rowCount - 1));
        });
    }

    [Fact]
    public async Task RoundTrip_AllNullColumn()
    {
        string path = TempPath("all_null.parquet");
        var builder = new Int32Array.Builder();
        for (int i = 0; i < 10; i++) builder.AppendNull();

        var batch = MakeBatch(
            new Field("val", Int32Type.Default, nullable: true),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(10, col.Length);
            for (int i = 0; i < 10; i++)
                Assert.True(col.IsNull(i));
        });
    }

    [Fact]
    public async Task RoundTrip_DateColumn()
    {
        string path = TempPath("date.parquet");
        var builder = new Date32Array.Builder();
        builder.Append(new DateTime(2024, 1, 15));
        builder.Append(new DateTime(2025, 6, 30));
        builder.Append(new DateTime(1970, 1, 1));

        var batch = MakeBatch(
            new Field("date", Date32Type.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Date32Array)readBatch.Column(0);
            Assert.Equal(3, col.Length);
            // Date32 stores days since epoch
            Assert.Equal(new DateTime(2024, 1, 15), col.GetDateTimeOffset(0)!.Value.Date);
            Assert.Equal(new DateTime(2025, 6, 30), col.GetDateTimeOffset(1)!.Value.Date);
            Assert.Equal(new DateTime(1970, 1, 1), col.GetDateTimeOffset(2)!.Value.Date);
        });
    }

    [Fact]
    public async Task RoundTrip_WithCompression_Snappy()
    {
        string path = TempPath("snappy.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Snappy };

        var values = Enumerable.Range(0, 1000).ToArray();
        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: false),
            new Int32Array.Builder().AppendRange(values).Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(1000, col.Length);
            for (int i = 0; i < 1000; i++)
                Assert.Equal(i, col.GetValue(i));
        }, options);
    }

    [Fact]
    public async Task RoundTrip_WithCompression_Zstd()
    {
        string path = TempPath("zstd.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Zstd };

        var values = Enumerable.Range(0, 1000).ToArray();
        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: false),
            new Int32Array.Builder().AppendRange(values).Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(1000, col.Length);
            for (int i = 0; i < 1000; i++)
                Assert.Equal(i, col.GetValue(i));
        }, options);
    }

    [Fact]
    public async Task RoundTrip_DataPageV1()
    {
        string path = TempPath("v1.parquet");
        var options = new ParquetWriteOptions
        {
            DataPageVersion = DataPageVersion.V1,
            Compression = CompressionCodec.Uncompressed,
        };

        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: true),
            new Int32Array.Builder().Append(1).AppendNull().Append(3).Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(3, col.Length);
            Assert.Equal(1, col.GetValue(0));
            Assert.True(col.IsNull(1));
            Assert.Equal(3, col.GetValue(2));
        }, options);
    }

    [Fact]
    public async Task RoundTrip_MultipleRowGroups()
    {
        string path = TempPath("multi_rg.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, false))
            .Build();

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            // Write 3 row groups
            for (int rg = 0; rg < 3; rg++)
            {
                int start = rg * 100;
                var builder = new Int32Array.Builder();
                for (int i = 0; i < 100; i++) builder.Append(start + i);
                var batch = new RecordBatch(schema, [builder.Build()], 100);
                await writer.WriteRowGroupAsync(batch);
            }

            await writer.CloseAsync();
        }

        // Read back
        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);

        var metadata = await reader.ReadMetadataAsync();
        Assert.Equal(3, metadata.RowGroups.Count);
        Assert.Equal(300, metadata.NumRows);

        for (int rg = 0; rg < 3; rg++)
        {
            var batch = await reader.ReadRowGroupAsync(rg);
            Assert.Equal(100, batch.Length);
            var col = (Int32Array)batch.Column(0);
            Assert.Equal(rg * 100, col.GetValue(0));
            Assert.Equal(rg * 100 + 99, col.GetValue(99));
        }
    }

    [Fact]
    public async Task RoundTrip_TimestampColumn()
    {
        string path = TempPath("timestamp.parquet");
        var tsType = new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, TimeZoneInfo.Utc);

        var builder = new TimestampArray.Builder(tsType);
        var dt1 = new DateTimeOffset(2024, 6, 15, 10, 30, 0, TimeSpan.Zero);
        var dt2 = new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero);
        builder.Append(dt1);
        builder.Append(dt2);

        var batch = MakeBatch(
            new Field("ts", tsType, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (TimestampArray)readBatch.Column(0);
            Assert.Equal(2, col.Length);
            Assert.Equal(dt1, col.GetTimestamp(0));
            Assert.Equal(dt2, col.GetTimestamp(1));
        });
    }

    // --- Dictionary Encoding Tests ---

    [Fact]
    public async Task Dictionary_LowCardinalityInt32_RoundTrip()
    {
        string path = TempPath("dict_int32.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        // 100 rows with only 5 unique values → 5% cardinality, well under 20% threshold
        var builder = new Int32Array.Builder();
        for (int i = 0; i < 100; i++)
            builder.Append(i % 5);

        var batch = MakeBatch(
            new Field("category", Int32Type.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(100, col.Length);
            for (int i = 0; i < 100; i++)
                Assert.Equal(i % 5, col.GetValue(i));
        }, options);

        // Verify dictionary encoding was used by checking metadata
        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var colMeta = metadata.RowGroups[0].Columns[0].MetaData!;
        Assert.Contains(Encoding.RleDictionary, colMeta.Encodings);
        Assert.NotNull(colMeta.DictionaryPageOffset);
    }

    [Fact]
    public async Task Dictionary_LowCardinalityString_RoundTrip()
    {
        string path = TempPath("dict_string.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        var categories = new[] { "alpha", "beta", "gamma", "delta" };
        var builder = new StringArray.Builder();
        for (int i = 0; i < 200; i++)
            builder.Append(categories[i % categories.Length]);

        var batch = MakeBatch(
            new Field("cat", StringType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (StringArray)readBatch.Column(0);
            Assert.Equal(200, col.Length);
            for (int i = 0; i < 200; i++)
                Assert.Equal(categories[i % categories.Length], col.GetString(i));
        }, options);

        // Verify dictionary encoding was used
        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var colMeta = metadata.RowGroups[0].Columns[0].MetaData!;
        Assert.Contains(Encoding.RleDictionary, colMeta.Encodings);
    }

    [Fact]
    public async Task Dictionary_NullableWithLowCardinality_RoundTrip()
    {
        string path = TempPath("dict_nullable.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        var builder = new Int32Array.Builder();
        for (int i = 0; i < 100; i++)
        {
            if (i % 10 == 0)
                builder.AppendNull();
            else
                builder.Append(i % 3); // 3 unique values
        }

        var batch = MakeBatch(
            new Field("val", Int32Type.Default, nullable: true),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(100, col.Length);
            for (int i = 0; i < 100; i++)
            {
                if (i % 10 == 0)
                    Assert.True(col.IsNull(i));
                else
                    Assert.Equal(i % 3, col.GetValue(i));
            }
        }, options);
    }

    [Fact]
    public async Task Dictionary_HighCardinality_FallsBackToPlain()
    {
        string path = TempPath("dict_fallback.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        // 100 unique values out of 100 → 100% cardinality, exceeds 20% threshold
        var builder = new Int32Array.Builder();
        for (int i = 0; i < 100; i++)
            builder.Append(i);

        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            for (int i = 0; i < 100; i++)
                Assert.Equal(i, col.GetValue(i));
        }, options);

        // Verify PLAIN encoding was used (no dictionary)
        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var colMeta = metadata.RowGroups[0].Columns[0].MetaData!;
        Assert.DoesNotContain(Encoding.RleDictionary, colMeta.Encodings);
        Assert.Null(colMeta.DictionaryPageOffset);
    }

    [Fact]
    public async Task Dictionary_Disabled_UsesPlain()
    {
        string path = TempPath("dict_disabled.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DictionaryEnabled = false,
        };

        // Low cardinality that would normally trigger dictionary
        var builder = new Int32Array.Builder();
        for (int i = 0; i < 100; i++)
            builder.Append(i % 3);

        var batch = MakeBatch(
            new Field("val", Int32Type.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            for (int i = 0; i < 100; i++)
                Assert.Equal(i % 3, col.GetValue(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var colMeta = metadata.RowGroups[0].Columns[0].MetaData!;
        Assert.DoesNotContain(Encoding.RleDictionary, colMeta.Encodings);
    }

    [Fact]
    public async Task Dictionary_WithCompression_Snappy()
    {
        string path = TempPath("dict_snappy.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Snappy };

        var builder = new Int64Array.Builder();
        for (int i = 0; i < 500; i++)
            builder.Append(i % 10);

        var batch = MakeBatch(
            new Field("val", Int64Type.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int64Array)readBatch.Column(0);
            Assert.Equal(500, col.Length);
            for (int i = 0; i < 500; i++)
                Assert.Equal(i % 10, col.GetValue(i));
        }, options);
    }

    [Fact]
    public async Task Dictionary_DataPageV1()
    {
        string path = TempPath("dict_v1.parquet");
        var options = new ParquetWriteOptions
        {
            DataPageVersion = DataPageVersion.V1,
            Compression = CompressionCodec.Uncompressed,
        };

        var builder = new Int32Array.Builder();
        for (int i = 0; i < 100; i++)
            builder.Append(i % 4);

        var batch = MakeBatch(
            new Field("val", Int32Type.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            for (int i = 0; i < 100; i++)
                Assert.Equal(i % 4, col.GetValue(i));
        }, options);
    }

    [Fact]
    public async Task Dictionary_DoubleColumn_LowCardinality()
    {
        string path = TempPath("dict_double.parquet");
        var options = new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        var uniqueValues = new[] { 1.1, 2.2, 3.3 };
        var builder = new DoubleArray.Builder();
        for (int i = 0; i < 150; i++)
            builder.Append(uniqueValues[i % 3]);

        var batch = MakeBatch(
            new Field("val", DoubleType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (DoubleArray)readBatch.Column(0);
            for (int i = 0; i < 150; i++)
                Assert.Equal(uniqueValues[i % 3], col.GetValue(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Contains(Encoding.RleDictionary, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
    }

    [Fact]
    public async Task Dictionary_CrossValidation_ParquetSharp()
    {
        string path = TempPath("dict_cross_ps.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
        };

        var categories = new[] { "cat_a", "cat_b", "cat_c" };
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, false))
            .Field(new Field("category", StringType.Default, false))
            .Build();

        var idBuilder = new Int32Array.Builder();
        var catBuilder = new StringArray.Builder();
        for (int i = 0; i < 60; i++)
        {
            idBuilder.Append(i % 5);
            catBuilder.Append(categories[i % 3]);
        }

        var batch = new RecordBatch(schema,
            [idBuilder.Build(), catBuilder.Build()], 60);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        // Read with ParquetSharp
        using var psReader = new ParquetSharp.ParquetFileReader(path);
        using var rowGroup = psReader.RowGroup(0);
        Assert.Equal(60, rowGroup.MetaData.NumRows);

        using var idCol = rowGroup.Column(0).LogicalReader<int>();
        var idValues = new int[60];
        idCol.ReadBatch(idValues);
        for (int i = 0; i < 60; i++)
            Assert.Equal(i % 5, idValues[i]);

        using var catCol = rowGroup.Column(1).LogicalReader<string>();
        var catValues = new string[60];
        catCol.ReadBatch(catValues);
        for (int i = 0; i < 60; i++)
            Assert.Equal(categories[i % 3], catValues[i]);
    }

    // --- V2 Advanced Encoding Tests ---

    /// <summary>
    /// <para>The default <c>created_by</c> must carry a parseable version. Readers use that field to
    /// decide whether a file needs a version-keyed workaround and they fail CLOSED: parquet-java's
    /// <c>CorruptDeltaByteArrays</c> treats a <c>created_by</c> its <c>VersionParser</c> cannot read
    /// as possibly affected by PARQUET-246, so a bare application name made Spark's non-vectorized
    /// reader refuse every DELTA_BYTE_ARRAY column we wrote (#275).</para>
    ///
    /// <para>The " version " keyword is the load-bearing part — measured, every
    /// <c>&lt;app&gt; version &lt;v&gt;</c> spelling is accepted and the bare name is not.</para>
    ///
    /// <para>The emptiness assertion is not padding. <c>ParquetWriteOptions.Default</c> is a static
    /// field declared above the default's own storage, and a first attempt held that default in a
    /// sibling static field: initializers run in declaration order, so <c>Default</c> was built
    /// while the field was still null and <c>Default.CreatedBy</c> came out EMPTY, silently. Only
    /// reading the value back catches that.</para>
    /// </summary>
    [Fact]
    public async Task DefaultCreatedBy_CarriesAParseableVersion()
    {
        string createdBy = ParquetWriteOptions.Default.CreatedBy;

        Assert.False(string.IsNullOrWhiteSpace(createdBy));
        Assert.StartsWith("EngineeredWood version ", createdBy, StringComparison.Ordinal);
        // parquet-java's VersionParser wants a semantic version after the keyword.
        Assert.Matches(@"^EngineeredWood version \d+\.\d+\.\d+", createdBy);

        // And it must survive the round trip into the footer, since that is where readers look.
        string path = TempPath("default_created_by.parquet");
        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: false),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 10)).Build());

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, ParquetWriteOptions.Default))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Equal(createdBy, metadata.CreatedBy);
    }

    [Fact]
    public async Task V2Encoding_Int32_UsesDeltaBinaryPacked()
    {
        string path = TempPath("v2_delta_int32.parquet");
        // High cardinality forces non-dictionary path; V2 default → DELTA_BINARY_PACKED
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DataPageVersion = DataPageVersion.V2,   // the subject of the test, not a default to inherit
        };
        var values = Enumerable.Range(0, 200).ToArray();
        var batch = MakeBatch(
            new Field("id", Int32Type.Default, nullable: false),
            new Int32Array.Builder().AppendRange(values).Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            for (int i = 0; i < 200; i++)
                Assert.Equal(i, col.GetValue(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Contains(Encoding.DeltaBinaryPacked, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
    }

    /// <summary>
    /// The default float encoding is PLAIN, and nothing else asserted that. BYTE_STREAM_SPLIT
    /// compresses better and was the default until #269, but Spark's vectorized Parquet reader
    /// rejects it outright in either data page version (SPARK-37975, open, no fix version) — so an
    /// EW-written float column was unreadable by the most widely deployed Parquet consumer, and every
    /// cheaper oracle we had (PyArrow, DuckDB, delta-rs, Polars, DataFusion) decodes it happily and
    /// said nothing. Pin the default here so a future encoding change has to be deliberate.
    /// </summary>
    [Theory]
    [InlineData(DataPageVersion.V1)]
    [InlineData(DataPageVersion.V2)]
    public async Task DefaultOptions_FloatAndDouble_UsePlainNotByteStreamSplit(DataPageVersion pageVersion)
    {
        Assert.Equal(FloatingPointEncoding.Plain, ParquetWriteOptions.Default.FloatingPointEncoding);

        string path = TempPath($"default_float_{pageVersion}.parquet");
        // Uncompressed and dictionary off so the fallback encoding is what reaches the file;
        // everything else is left at the library defaults, which is the point of the test.
        var options = ParquetWriteOptions.Default with
        {
            Compression = CompressionCodec.Uncompressed,
            DictionaryEnabled = false,
            DataPageVersion = pageVersion,
        };

        var floats = new FloatArray.Builder();
        var doubles = new DoubleArray.Builder();
        for (int i = 0; i < 200; i++)
        {
            floats.Append(i * 1.1f);
            doubles.Append(i * 2.718);
        }

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("f32", FloatType.Default, false))
            .Field(new Field("f64", DoubleType.Default, false))
            .Build();
        var batch = new RecordBatch(schema, [floats.Build(), doubles.Build()], 200);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        foreach (var column in metadata.RowGroups[0].Columns)
        {
            Assert.Contains(Encoding.Plain, column.MetaData!.Encodings);
            Assert.DoesNotContain(Encoding.ByteStreamSplit, column.MetaData!.Encodings);
        }
    }

    /// <summary>
    /// <see cref="ParquetWriteOptions.BooleanEncoding"/> chooses the encoding of BOOLEAN data pages, on both page
    /// versions, for a required column and for an optional one with nulls: RLE by default, PLAIN on request (what
    /// Iceberg Java's vectorized reader needs). The values read back either way.
    /// </summary>
    [Theory]
    [InlineData(DataPageVersion.V1, BooleanEncoding.Rle)]
    [InlineData(DataPageVersion.V1, BooleanEncoding.Plain)]
    [InlineData(DataPageVersion.V2, BooleanEncoding.Rle)]
    [InlineData(DataPageVersion.V2, BooleanEncoding.Plain)]
    public async Task BooleanEncoding_ChoosesTheDataPageEncoding(DataPageVersion pageVersion, BooleanEncoding booleanEncoding)
    {
        string path = TempPath($"booleans_{pageVersion}_{booleanEncoding}.parquet");
        var options = ParquetWriteOptions.Default with { DataPageVersion = pageVersion, BooleanEncoding = booleanEncoding };
        Assert.Equal(BooleanEncoding.Rle, ParquetWriteOptions.Default.BooleanEncoding);

        var required = new BooleanArray.Builder();
        var optional = new BooleanArray.Builder();
        for (int i = 0; i < 1000; i++)
        {
            required.Append(i % 3 == 0 || i > 600);
            if (i % 7 == 0)
                optional.AppendNull();
            else
                optional.Append(i % 2 == 0);
        }

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("req", BooleanType.Default, false))
            .Field(new Field("opt", BooleanType.Default, true))
            .Build();
        var batch = new RecordBatch(schema, [required.Build(), optional.Build()], 1000);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var expected = booleanEncoding == BooleanEncoding.Plain ? Encoding.Plain : Encoding.Rle;
        foreach (var column in metadata.RowGroups[0].Columns)
        {
            var dataPages = column.MetaData!.EncodingStats!
                .Where(e => e.PageType is PageType.DataPage or PageType.DataPageV2).ToList();
            Assert.NotEmpty(dataPages);
            Assert.All(dataPages, e => Assert.Equal(expected, e.Encoding));
        }

        var read = new List<(bool, bool?)>();
        await foreach (var b in reader.ReadAllAsync())
        {
            for (int i = 0; i < b.Length; i++)
                read.Add((((BooleanArray)b.Column(0)).GetValue(i)!.Value, ((BooleanArray)b.Column(1)).GetValue(i)));
        }

        Assert.Equal(
            Enumerable.Range(0, 1000).Select(i => (i % 3 == 0 || i > 600, i % 7 == 0 ? (bool?)null : i % 2 == 0)),
            read);
    }

    /// <summary>
    /// A V1 data page honours the encoding options, same as a V2 page (#270). It used to write PLAIN
    /// for every type no matter what was asked for — the option was accepted and discarded, with the
    /// footer honestly reporting PLAIN and nothing reporting that a choice had been dropped.
    /// </summary>
    /// <remarks>
    /// The encoding lives in the page header on both page versions, and the values section holds the
    /// same bytes; only the level framing and the compression boundary are V1-specific. Every encoding
    /// below is long ratified, and the reader already dispatched on the V1 header's encoding field, so
    /// this is a write-side gap rather than a format limit — pyarrow writes V1 BYTE_STREAM_SPLIT too.
    /// </remarks>
    [Theory]
    [InlineData(DataPageVersion.V1)]
    [InlineData(DataPageVersion.V2)]
    public async Task EncodingOptions_AreHonoured_OnBothPageVersions(DataPageVersion pageVersion)
    {
        string path = TempPath($"encodings_{pageVersion}.parquet");
        var options = ParquetWriteOptions.Default with
        {
            DataPageVersion = pageVersion,
            Compression = CompressionCodec.Uncompressed,
            DictionaryEnabled = false,   // otherwise the dictionary answers and no fallback is reached
            FloatingPointEncoding = FloatingPointEncoding.ByteStreamSplit,
            IntegerEncoding = IntegerEncoding.DeltaBinaryPacked,
            ByteArrayEncoding = ByteArrayEncoding.DeltaByteArray,
        };

        const int rows = 200;
        var i32 = new Int32Array.Builder();
        var f64 = new DoubleArray.Builder();
        var str = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            i32.Append(i * 7);
            f64.Append(i * 2.718);
            str.Append($"prefix-shared-{i:D5}");
        }

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("i32", Int32Type.Default, false))
            .Field(new Field("f64", DoubleType.Default, false))
            .Field(new Field("str", StringType.Default, false))
            .Build();
        var batch = new RecordBatch(schema, [i32.Build(), f64.Build(), str.Build()], rows);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var columns = metadata.RowGroups[0].Columns;

        Assert.Contains(Encoding.DeltaBinaryPacked, columns[0].MetaData!.Encodings);
        Assert.Contains(Encoding.ByteStreamSplit, columns[1].MetaData!.Encodings);
        Assert.Contains(Encoding.DeltaByteArray, columns[2].MetaData!.Encodings);

        // And the values still survive the round trip on the encoding that was actually written.
        await foreach (var readBatch in reader.ReadAllAsync())
        {
            var readInts = (Int32Array)readBatch.Column(0);
            var readDoubles = (DoubleArray)readBatch.Column(1);
            var readStrings = (StringArray)readBatch.Column(2);
            for (int i = 0; i < rows; i++)
            {
                Assert.Equal(i * 7, readInts.GetValue(i));
                Assert.Equal(i * 2.718, readDoubles.GetValue(i));
                Assert.Equal($"prefix-shared-{i:D5}", readStrings.GetString(i));
            }
        }
    }

    /// <summary>
    /// PLAIN byte arrays stay reachable. Before #270, <see cref="DataPageVersion.V1"/> wrote PLAIN for
    /// every type, so selecting V1 was the only way to ask for them; now that V1 honours the options,
    /// <see cref="ByteArrayEncoding.Plain"/> is how, on either page version.
    /// </summary>
    [Theory]
    [InlineData(DataPageVersion.V1)]
    [InlineData(DataPageVersion.V2)]
    public async Task ByteArrayEncodingPlain_WritesPlain_OnBothPageVersions(DataPageVersion pageVersion)
    {
        string path = TempPath($"plain_ba_{pageVersion}.parquet");
        var options = ParquetWriteOptions.Default with
        {
            DataPageVersion = pageVersion,
            Compression = CompressionCodec.Uncompressed,
            DictionaryEnabled = false,
            ByteArrayEncoding = ByteArrayEncoding.Plain,
        };

        var str = new StringArray.Builder();
        for (int i = 0; i < 200; i++) str.Append($"value-{i:D5}");
        var batch = MakeBatch(new Field("s", StringType.Default, nullable: false), str.Build());

        await WriteAndVerify(path, batch, readBatch =>
        {
            var col = (StringArray)readBatch.Column(0);
            for (int i = 0; i < 200; i++)
                Assert.Equal($"value-{i:D5}", col.GetString(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Contains(Encoding.Plain, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
        Assert.DoesNotContain(
            Encoding.DeltaLengthByteArray, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
    }

    /// <summary>
    /// FSST is the one option a V1 page cannot honour — it needs a symbol table page only the V2
    /// writer emits — so the combination is refused rather than quietly downgraded to
    /// DELTA_LENGTH_BYTE_ARRAY. A silent downgrade is the exact defect #270 was filed for.
    /// </summary>
    [Fact]
    public async Task FsstOnV1Pages_IsRefused_NotSilentlyDowngraded()
    {
        string path = TempPath("fsst_v1.parquet");
#pragma warning disable EWPARQUET0003
        var options = ParquetWriteOptions.Default with
        {
            DataPageVersion = DataPageVersion.V1,
            ByteArrayEncoding = ByteArrayEncoding.Fsst,
        };
#pragma warning restore EWPARQUET0003

        var str = new StringArray.Builder();
        for (int i = 0; i < 200; i++) str.Append($"http://example.com/path/{i:D5}");
        var batch = MakeBatch(new Field("s", StringType.Default, nullable: false), str.Build());

        await using var file = new LocalSequentialFile(path);
        await using var writer = new ParquetFileWriter(file, ownsFile: false, options);

        // Columns are encoded in parallel, so a per-column refusal reaches the caller wrapped, the
        // same as any other failure raised while writing one.
        var ex = await Assert.ThrowsAsync<AggregateException>(
            async () => await writer.WriteRowGroupAsync(batch));
        await writer.CloseAsync();
        var inner = Assert.IsType<NotSupportedException>(ex.Flatten().InnerExceptions.Single());
        Assert.Contains("DataPageVersion.V2", inner.Message);
    }

    [Fact]
    public async Task V2Encoding_Float_UsesByteStreamSplit()
    {
        string path = TempPath("v2_bss_float.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            FloatingPointEncoding = FloatingPointEncoding.ByteStreamSplit,
            DataPageVersion = DataPageVersion.V2,   // the subject of the test, not a default to inherit
        };
        var builder = new FloatArray.Builder();
        for (int i = 0; i < 200; i++) builder.Append(i * 1.1f);

        var batch = MakeBatch(
            new Field("val", FloatType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (FloatArray)readBatch.Column(0);
            for (int i = 0; i < 200; i++)
                Assert.Equal(i * 1.1f, col.GetValue(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Contains(Encoding.ByteStreamSplit, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
    }

    [Fact]
    public async Task V2Encoding_Double_UsesByteStreamSplit()
    {
        string path = TempPath("v2_bss_double.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            FloatingPointEncoding = FloatingPointEncoding.ByteStreamSplit,
            DataPageVersion = DataPageVersion.V2,   // the subject of the test, not a default to inherit
        };
        var builder = new DoubleArray.Builder();
        for (int i = 0; i < 200; i++) builder.Append(i * 2.718);

        var batch = MakeBatch(
            new Field("val", DoubleType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (DoubleArray)readBatch.Column(0);
            for (int i = 0; i < 200; i++)
                Assert.Equal(i * 2.718, col.GetValue(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Contains(Encoding.ByteStreamSplit, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
    }

    [Fact]
    public async Task V2Encoding_String_UsesDeltaLengthByteArray()
    {
        string path = TempPath("v2_dlba_string.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DataPageVersion = DataPageVersion.V2,   // the subject of the test, not a default to inherit
        };
        var builder = new StringArray.Builder();
        for (int i = 0; i < 200; i++) builder.Append($"value_{i:D5}");

        var batch = MakeBatch(
            new Field("text", StringType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (StringArray)readBatch.Column(0);
            for (int i = 0; i < 200; i++)
                Assert.Equal($"value_{i:D5}", col.GetString(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Contains(Encoding.DeltaLengthByteArray, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
    }

    [Fact]
    public async Task V2Encoding_Boolean_UsesRle()
    {
        string path = TempPath("v2_rle_bool.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DataPageVersion = DataPageVersion.V2,   // the subject of the test, not a default to inherit
        };
        var builder = new BooleanArray.Builder();
        for (int i = 0; i < 100; i++) builder.Append(i % 3 == 0);

        var batch = MakeBatch(
            new Field("flag", BooleanType.Default, nullable: false),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (BooleanArray)readBatch.Column(0);
            for (int i = 0; i < 100; i++)
                Assert.Equal(i % 3 == 0, col.GetValue(i));
        }, options);

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.Contains(Encoding.Rle, metadata.RowGroups[0].Columns[0].MetaData!.Encodings);
    }

    [Fact]
    public async Task V2Encoding_NullableInt32_DeltaBinaryPacked()
    {
        string path = TempPath("v2_delta_nullable.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            DataPageVersion = DataPageVersion.V2,   // the subject of the test, not a default to inherit
        };
        var builder = new Int32Array.Builder();
        for (int i = 0; i < 200; i++)
        {
            if (i % 7 == 0) builder.AppendNull();
            else builder.Append(i * 10);
        }

        var batch = MakeBatch(
            new Field("val", Int32Type.Default, nullable: true),
            builder.Build());

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var col = (Int32Array)readBatch.Column(0);
            Assert.Equal(200, col.Length);
            for (int i = 0; i < 200; i++)
            {
                if (i % 7 == 0) Assert.True(col.IsNull(i));
                else Assert.Equal(i * 10, col.GetValue(i));
            }
        }, options);
    }

    [Fact]
    public async Task V2Encoding_WithCompression_Snappy()
    {
        string path = TempPath("v2_advanced_snappy.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Snappy,
            DataPageVersion = DataPageVersion.V2,   // the subject of the test, not a default to inherit
        };

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, false))
            .Field(new Field("value", DoubleType.Default, false))
            .Field(new Field("name", StringType.Default, false))
            .Build();

        var idBuilder = new Int32Array.Builder();
        var valBuilder = new DoubleArray.Builder();
        var nameBuilder = new StringArray.Builder();
        for (int i = 0; i < 200; i++)
        {
            idBuilder.Append(i);
            valBuilder.Append(i * 3.14);
            nameBuilder.Append($"item_{i}");
        }

        var batch = new RecordBatch(schema,
            [idBuilder.Build(), valBuilder.Build(), nameBuilder.Build()], 200);

        await WriteAndVerify(path, batch, (readBatch) =>
        {
            var ids = (Int32Array)readBatch.Column(0);
            var vals = (DoubleArray)readBatch.Column(1);
            var names = (StringArray)readBatch.Column(2);
            for (int i = 0; i < 200; i++)
            {
                Assert.Equal(i, ids.GetValue(i));
                Assert.Equal(i * 3.14, vals.GetValue(i));
                Assert.Equal($"item_{i}", names.GetString(i));
            }
        }, options);
    }

    // --- ParquetSharp Cross-Validation ---

    [Fact]
    public async Task CrossValidation_ParquetSharp_CanReadOurFile()
    {
        string path = TempPath("cross_ps.parquet");
        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
        };

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int32Type.Default, false))
            .Field(new Field("value", DoubleType.Default, true))
            .Field(new Field("name", StringType.Default, true))
            .Build();

        var idBuilder = new Int32Array.Builder();
        var valBuilder = new DoubleArray.Builder();
        var nameBuilder = new StringArray.Builder();

        for (int i = 0; i < 50; i++)
        {
            idBuilder.Append(i);
            if (i % 3 == 0) valBuilder.AppendNull(); else valBuilder.Append(i * 2.5);
            if (i % 4 == 0) nameBuilder.AppendNull(); else nameBuilder.Append($"item_{i}");
        }

        var batch = new RecordBatch(schema,
            [idBuilder.Build(), valBuilder.Build(), nameBuilder.Build()], 50);

        // Write with EngineeredWood
        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        // Read with ParquetSharp
        using var psReader = new ParquetSharp.ParquetFileReader(path);
        using var rowGroup = psReader.RowGroup(0);
        Assert.Equal(50, rowGroup.MetaData.NumRows);

        // Verify int column
        using var idCol = rowGroup.Column(0).LogicalReader<int>();
        var idValues = new int[50];
        idCol.ReadBatch(idValues);
        for (int i = 0; i < 50; i++)
            Assert.Equal(i, idValues[i]);

        // Verify nullable double column
        using var valCol = rowGroup.Column(1).LogicalReader<double?>();
        var valValues = new double?[50];
        valCol.ReadBatch(valValues);
        for (int i = 0; i < 50; i++)
        {
            if (i % 3 == 0) Assert.Null(valValues[i]);
            else Assert.Equal(i * 2.5, valValues[i]);
        }

        // Verify nullable string column
        using var nameCol = rowGroup.Column(2).LogicalReader<string>();
        var nameValues = new string[50];
        nameCol.ReadBatch(nameValues);
        for (int i = 0; i < 50; i++)
        {
            if (i % 4 == 0)
                Assert.Null(nameValues[i]);
            else
                Assert.Equal($"item_{i}", nameValues[i]);
        }
    }

    // --- Statistics Tests ---

    [Fact]
    public async Task Statistics_Int32_Required_MinMaxNullCount()
    {
        string path = TempPath("stats_int32_required.parquet");
        var values = new int[] { 5, 1, 9, -3, 7 };
        var batch = MakeBatch(
            new Field("x", Int32Type.Default, nullable: false),
            new Int32Array.Builder().AppendRange(values).Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(0L, stats.NullCount);
            Assert.Equal(BitConverter.GetBytes(-3), stats.MinValue);
            Assert.Equal(BitConverter.GetBytes(9), stats.MaxValue);
            Assert.True(stats.IsMinValueExact);
            Assert.True(stats.IsMaxValueExact);
        });
    }

    [Fact]
    public async Task Statistics_Int32_Nullable_MinMaxNullCount()
    {
        string path = TempPath("stats_int32_nullable.parquet");
        var builder = new Int32Array.Builder();
        builder.Append(10);
        builder.AppendNull();
        builder.Append(3);
        builder.AppendNull();
        builder.Append(7);

        var batch = MakeBatch(
            new Field("x", Int32Type.Default, nullable: true),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(2L, stats.NullCount);
            Assert.Equal(BitConverter.GetBytes(3), stats.MinValue);
            Assert.Equal(BitConverter.GetBytes(10), stats.MaxValue);
        });
    }

    // Statistics read the same value buffer at the physical width, so a narrow column's min/max is
    // corrupt in exactly the way the values are — and a wrong min/max prunes real rows away at read.
    [Fact]
    public async Task Statistics_Int8_MinMaxAtPhysicalWidth()
    {
        string path = TempPath("stats_int8.parquet");
        var builder = new Int8Array.Builder();
        builder.Append((sbyte)7);
        builder.AppendNull();
        builder.Append((sbyte)-3);
        builder.Append((sbyte)9);

        var batch = MakeBatch(
            new Field("x", Int8Type.Default, nullable: true),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(1L, stats.NullCount);
            // Int32 physical type → the bound is the 4-byte encoding of the logical value.
            Assert.Equal(BitConverter.GetBytes(-3), stats.MinValue);
            Assert.Equal(BitConverter.GetBytes(9), stats.MaxValue);
        });
    }

    [Fact]
    public async Task Statistics_Int64_MinMax()
    {
        string path = TempPath("stats_int64.parquet");
        var values = new long[] { 100L, -500L, 200L, 0L };
        var batch = MakeBatch(
            new Field("x", Int64Type.Default, nullable: false),
            new Int64Array.Builder().AppendRange(values).Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(0L, stats.NullCount);
            Assert.Equal(BitConverter.GetBytes(-500L), stats.MinValue);
            Assert.Equal(BitConverter.GetBytes(200L), stats.MaxValue);
        });
    }

    [Fact]
    public async Task Statistics_Float_SkipsNaN_HandlesNegativeZero()
    {
        string path = TempPath("stats_float.parquet");
        var builder = new FloatArray.Builder();
        builder.Append(float.NaN);
        builder.Append(-0.0f);
        builder.Append(0.0f);
        builder.Append(3.14f);
        builder.Append(float.NaN);

        var batch = MakeBatch(
            new Field("x", FloatType.Default, nullable: false),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(0L, stats.NullCount);
            Assert.Equal(2L, stats.NanCount); // two NaN values, excluded from min/max
            // Min should be -0.0, max should be 3.14
            float min = BitConverter.ToSingle(stats.MinValue!, 0);
            float max = BitConverter.ToSingle(stats.MaxValue!, 0);
#if NET8_0_OR_GREATER
            Assert.True(float.IsNegative(min) && min == 0f, "Min should be -0.0");
#else
            Assert.True(min == 0f && float.NegativeInfinity.Equals(1.0f / min), "Min should be -0.0");
#endif
            Assert.Equal(3.14f, max);
        });
    }

    [Fact]
    public async Task Statistics_Double_MinMax()
    {
        string path = TempPath("stats_double.parquet");
        var values = new double[] { 1.0, -2.5, 100.0, 0.0 };
        var batch = MakeBatch(
            new Field("x", DoubleType.Default, nullable: false),
            new DoubleArray.Builder().AppendRange(values).Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(BitConverter.GetBytes(-2.5), stats.MinValue);
            Assert.Equal(BitConverter.GetBytes(100.0), stats.MaxValue);
            Assert.Equal(0L, stats.NanCount); // mandatory for FP columns even when zero
        });
    }

    [Fact]
    public async Task Statistics_Float_AllNaN_TypeOrder_OmitsMinMaxButRecordsNanCount()
    {
        string path = TempPath("stats_all_nan.parquet");
        var builder = new FloatArray.Builder();
        builder.Append(float.NaN);
        builder.Append(float.NaN);
        builder.Append(float.NaN);

        var batch = MakeBatch(
            new Field("x", FloatType.Default, nullable: false),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            // TYPE_ORDER: all values NaN ⇒ min/max omitted, but nan_count recorded.
            Assert.Null(stats.MinValue);
            Assert.Null(stats.MaxValue);
            Assert.Equal(3L, stats.NanCount);
        });
    }

    [Fact]
    public async Task Statistics_Float_DictionaryEncoded_CountsAllNaNOccurrences()
    {
        // A low-cardinality FP column would dictionary-encode; nan_count must still
        // reflect every occurrence, not the distinct dictionary entries.
        string path = TempPath("stats_dict_nan.parquet");
        var builder = new FloatArray.Builder();
        for (int i = 0; i < 100; i++)
        {
            builder.Append(i % 3 == 0 ? float.NaN : 1.0f);
        }

        var batch = MakeBatch(
            new Field("x", FloatType.Default, nullable: false),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(34L, stats.NanCount); // indices 0,3,...,99 ⇒ 34 values
            Assert.Equal(1.0f, BitConverter.ToSingle(stats.MaxValue!, 0));
        });
    }

    [Fact]
    public async Task ColumnOrders_DefaultsToTypeDefinedForEveryColumn()
    {
        string path = TempPath("column_orders_default.parquet");
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("i", Int32Type.Default, nullable: false))
            .Field(new Field("f", FloatType.Default, nullable: false))
            .Field(new Field("s", StringType.Default, nullable: false))
            .Build();
        var batch = new RecordBatch(schema,
        [
            new Int32Array.Builder().AppendRange([1, 2, 3]).Build(),
            new FloatArray.Builder().AppendRange([1f, 2f, 3f]).Build(),
            new StringArray.Builder().Append("a").Append("b").Append("c").Build(),
        ], 3);

        var orders = await WriteAndReadColumnOrders(path, batch);
        Assert.Equal(
            [ColumnOrder.TypeDefined, ColumnOrder.TypeDefined, ColumnOrder.TypeDefined],
            orders);
    }

    [Fact]
    public async Task ColumnOrders_Ieee754TotalOrder_AppliesToFloatingPointColumnsOnly()
    {
        string path = TempPath("column_orders_total.parquet");
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("i", Int32Type.Default, nullable: false))
            .Field(new Field("f", FloatType.Default, nullable: false))
            .Field(new Field("d", DoubleType.Default, nullable: false))
            .Field(new Field("s", StringType.Default, nullable: false))
            .Build();
        var batch = new RecordBatch(schema,
        [
            new Int32Array.Builder().AppendRange([1, 2, 3]).Build(),
            new FloatArray.Builder().AppendRange([1f, 2f, 3f]).Build(),
            new DoubleArray.Builder().AppendRange([1.0, 2.0, 3.0]).Build(),
            new StringArray.Builder().Append("a").Append("b").Append("c").Build(),
        ], 3);

        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            FloatingPointOrder = FloatingPointColumnOrder.Ieee754TotalOrder,
        };

        var orders = await WriteAndReadColumnOrders(path, batch, options);
        Assert.Equal(
        [
            ColumnOrder.TypeDefined,        // i
            ColumnOrder.Ieee754TotalOrder,  // f
            ColumnOrder.Ieee754TotalOrder,  // d
            ColumnOrder.TypeDefined,        // s
        ], orders);
    }

    private async Task<IReadOnlyList<ColumnOrder>> WriteAndReadColumnOrders(
        string path, RecordBatch batch, ParquetWriteOptions? options = null)
    {
        options ??= new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        Assert.NotNull(metadata.ColumnOrders);
        return metadata.ColumnOrders!;
    }

    [Fact]
    public async Task Statistics_Float_Ieee754TotalOrder_AllNaN_WritesNanBounds()
    {
        string path = TempPath("stats_total_order.parquet");
        var builder = new FloatArray.Builder();
        builder.Append(float.NaN);
        builder.Append(float.NaN);

        var batch = MakeBatch(
            new Field("x", FloatType.Default, nullable: false),
            builder.Build());

        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Uncompressed,
            FloatingPointOrder = FloatingPointColumnOrder.Ieee754TotalOrder,
        };

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(2L, stats.NanCount);
            // Total order: an all-NaN chunk records NaN as both bounds.
            Assert.NotNull(stats.MinValue);
            Assert.True(float.IsNaN(BitConverter.ToSingle(stats.MinValue!, 0)));
            Assert.True(float.IsNaN(BitConverter.ToSingle(stats.MaxValue!, 0)));
        }, options);
    }

    [Fact]
    public async Task Statistics_String_LexicographicMinMax()
    {
        string path = TempPath("stats_string.parquet");
        var builder = new StringArray.Builder();
        builder.Append("banana");
        builder.Append("apple");
        builder.Append("cherry");

        var batch = MakeBatch(
            new Field("x", StringType.Default, nullable: false),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal("apple", System.Text.Encoding.UTF8.GetString(stats.MinValue!));
            Assert.Equal("cherry", System.Text.Encoding.UTF8.GetString(stats.MaxValue!));
        });
    }

    [Fact]
    public async Task Statistics_Boolean_MinMax()
    {
        string path = TempPath("stats_bool.parquet");
        var builder = new BooleanArray.Builder();
        builder.Append(true);
        builder.Append(false);
        builder.Append(true);

        var batch = MakeBatch(
            new Field("x", BooleanType.Default, nullable: false),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(new byte[] { 0 }, stats.MinValue);
            Assert.Equal(new byte[] { 1 }, stats.MaxValue);
        });
    }

    [Fact]
    public async Task Statistics_AllNull_NoMinMax()
    {
        string path = TempPath("stats_all_null.parquet");
        var builder = new Int32Array.Builder();
        builder.AppendNull();
        builder.AppendNull();
        builder.AppendNull();

        var batch = MakeBatch(
            new Field("x", Int32Type.Default, nullable: true),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(3L, stats.NullCount);
            Assert.Null(stats.MinValue);
            Assert.Null(stats.MaxValue);
        });
    }

    [Fact]
    public async Task Statistics_LegacyMinMax_SameAsMinValueMaxValue()
    {
        string path = TempPath("stats_legacy.parquet");
        var values = new int[] { 10, 20, 30 };
        var batch = MakeBatch(
            new Field("x", Int32Type.Default, nullable: false),
            new Int32Array.Builder().AppendRange(values).Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            // Legacy Min/Max should equal MinValue/MaxValue
            Assert.Equal(stats.MinValue, stats.Min);
            Assert.Equal(stats.MaxValue, stats.Max);
        });
    }

    [Fact]
    public async Task Statistics_DictionaryEncoded_StillPresent()
    {
        string path = TempPath("stats_dict.parquet");
        // Low cardinality → dictionary encoding
        var builder = new StringArray.Builder();
        for (int i = 0; i < 100; i++)
            builder.Append(i % 3 == 0 ? "aaa" : i % 3 == 1 ? "bbb" : "ccc");

        var batch = MakeBatch(
            new Field("x", StringType.Default, nullable: false),
            builder.Build());

        await WriteAndVerifyStats(path, batch, stats =>
        {
            Assert.NotNull(stats);
            Assert.Equal(0L, stats.NullCount);
            Assert.Equal("aaa", System.Text.Encoding.UTF8.GetString(stats.MinValue!));
            Assert.Equal("ccc", System.Text.Encoding.UTF8.GetString(stats.MaxValue!));
        });
    }

    private async Task WriteAndVerifyStats(
        string path, RecordBatch batch, Action<Statistics?> verifyStats,
        ParquetWriteOptions? options = null)
    {
        options ??= new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);

        var metadata = await reader.ReadMetadataAsync();
        var colStats = metadata.RowGroups[0].Columns[0].MetaData!.Statistics;
        verifyStats(colStats);
    }

    // --- Nested Type Tests ---

    [Fact]
    public async Task RoundTrip_StructColumn_Required()
    {
        string path = TempPath("struct_required.parquet");
        var childId = new Int32Array.Builder().AppendRange([1, 2, 3]).Build();
        var childName = new StringArray.Builder().Append("a").Append("b").Append("c").Build();

        var structType = new StructType(new[]
        {
            new Field("id", Int32Type.Default, nullable: false),
            new Field("name", StringType.Default, nullable: false),
        });
        var structArray = new StructArray(structType, 3, [childId, childName], ArrowBuffer.Empty, nullCount: 0);

        var field = new Field("s", structType, nullable: false);
        var batch = MakeBatch(field, structArray);

        await WriteAndVerify(path, batch, readBatch =>
        {
            var s = (StructArray)readBatch.Column(0);
            Assert.Equal(3, s.Length);
            var ids = (Int32Array)s.Fields[0];
            var names = (StringArray)s.Fields[1];
            Assert.Equal(1, ids.GetValue(0));
            Assert.Equal(2, ids.GetValue(1));
            Assert.Equal(3, ids.GetValue(2));
            Assert.Equal("a", names.GetString(0));
            Assert.Equal("b", names.GetString(1));
            Assert.Equal("c", names.GetString(2));
        });
    }

    [Fact]
    public async Task RoundTrip_StructColumn_Nullable()
    {
        string path = TempPath("struct_nullable.parquet");
        var childId = new Int32Array.Builder().Append(1).Append(0).Append(3).Build();
        var childName = new StringArray.Builder().Append("a").Append("").Append("c").Build();

        var structType = new StructType(new[]
        {
            new Field("id", Int32Type.Default, nullable: false),
            new Field("name", StringType.Default, nullable: false),
        });

        // Row 1: null struct
        var bitmap = new byte[] { 0b101 }; // rows 0 and 2 present, row 1 null
        var structArray = new StructArray(structType, 3, [childId, childName], new ArrowBuffer(bitmap), nullCount: 1);

        var field = new Field("s", structType, nullable: true);
        var batch = MakeBatch(field, structArray);

        await WriteAndVerify(path, batch, readBatch =>
        {
            var s = (StructArray)readBatch.Column(0);
            Assert.Equal(3, s.Length);
            Assert.False(s.IsNull(0));
            Assert.True(s.IsNull(1));
            Assert.False(s.IsNull(2));
            var ids = (Int32Array)s.Fields[0];
            Assert.Equal(1, ids.GetValue(0));
            Assert.Equal(3, ids.GetValue(2));
        });
    }

    [Fact]
    public async Task RoundTrip_ListColumn_Int32()
    {
        string path = TempPath("list_int32.parquet");
        // Row 0: [1, 2, 3], Row 1: [4], Row 2: [5, 6]
        var valueBuilder = new Int32Array.Builder();
        valueBuilder.AppendRange([1, 2, 3, 4, 5, 6]);
        var values = valueBuilder.Build();

        var offsets = new int[] { 0, 3, 4, 6 };
        var offsetBytes = new byte[offsets.Length * 4];
        System.Runtime.InteropServices.MemoryMarshal.AsBytes(offsets.AsSpan()).CopyTo(offsetBytes);

        var elementField = new Field("element", Int32Type.Default, nullable: false);
        var listType = new ListType(elementField);
        var listArray = new ListArray(listType, 3, new ArrowBuffer(offsetBytes), values, ArrowBuffer.Empty, nullCount: 0);

        var field = new Field("numbers", listType, nullable: false);
        var batch = MakeBatch(field, listArray);

        await WriteAndVerify(path, batch, readBatch =>
        {
            var list = (ListArray)readBatch.Column(0);
            Assert.Equal(3, list.Length);

            // Row 0: [1, 2, 3]
            var slice0 = (Int32Array)list.GetSlicedValues(0);
            Assert.Equal(3, slice0.Length);
            Assert.Equal(1, slice0.GetValue(0));
            Assert.Equal(2, slice0.GetValue(1));
            Assert.Equal(3, slice0.GetValue(2));

            // Row 1: [4]
            var slice1 = (Int32Array)list.GetSlicedValues(1);
            Assert.Equal(1, slice1.Length);
            Assert.Equal(4, slice1.GetValue(0));

            // Row 2: [5, 6]
            var slice2 = (Int32Array)list.GetSlicedValues(2);
            Assert.Equal(2, slice2.Length);
            Assert.Equal(5, slice2.GetValue(0));
            Assert.Equal(6, slice2.GetValue(1));
        });
    }

    [Fact]
    public async Task RoundTrip_ListColumn_Nullable_WithEmptyAndNull()
    {
        string path = TempPath("list_nullable.parquet");
        // Row 0: [1, 2], Row 1: null, Row 2: [], Row 3: [3]
        var values = new Int32Array.Builder().AppendRange([1, 2, 3]).Build();

        var offsets = new int[] { 0, 2, 2, 2, 3 };
        var offsetBytes = new byte[offsets.Length * 4];
        System.Runtime.InteropServices.MemoryMarshal.AsBytes(offsets.AsSpan()).CopyTo(offsetBytes);

        var elementField = new Field("element", Int32Type.Default, nullable: false);
        var listType = new ListType(elementField);
        var bitmap = new byte[] { 0b1101 }; // row 1 is null
        var listArray = new ListArray(listType, 4, new ArrowBuffer(offsetBytes), values, new ArrowBuffer(bitmap), nullCount: 1);

        var field = new Field("numbers", listType, nullable: true);
        var batch = MakeBatch(field, listArray);

        await WriteAndVerify(path, batch, readBatch =>
        {
            var list = (ListArray)readBatch.Column(0);
            Assert.Equal(4, list.Length);

            // Row 0: [1, 2]
            Assert.False(list.IsNull(0));
            var s0 = (Int32Array)list.GetSlicedValues(0);
            Assert.Equal(2, s0.Length);

            // Row 1: null
            Assert.True(list.IsNull(1));

            // Row 2: []
            Assert.False(list.IsNull(2));
            var s2 = (Int32Array)list.GetSlicedValues(2);
            Assert.Equal(0, s2.Length);

            // Row 3: [3]
            Assert.False(list.IsNull(3));
            var s3 = (Int32Array)list.GetSlicedValues(3);
            Assert.Equal(1, s3.Length);
            Assert.Equal(3, s3.GetValue(0));
        });
    }

    [Fact]
    public async Task RoundTrip_MapColumn()
    {
        string path = TempPath("map_basic.parquet");
        // Row 0: {"a": 1, "b": 2}, Row 1: {"c": 3}
        var keys = new StringArray.Builder().Append("a").Append("b").Append("c").Build();
        var vals = new Int32Array.Builder().AppendRange([1, 2, 3]).Build();

        var offsets = new int[] { 0, 2, 3 };
        var offsetBytes = new byte[offsets.Length * 4];
        System.Runtime.InteropServices.MemoryMarshal.AsBytes(offsets.AsSpan()).CopyTo(offsetBytes);

        var keyField = new Field("key", StringType.Default, nullable: false);
        var valueField = new Field("value", Int32Type.Default, nullable: true);
        var mapType = new MapType(keyField, valueField);

        var kvStructType = new StructType(new[] { keyField, valueField });
        var kvStruct = new StructArray(kvStructType, 3, [keys, vals], ArrowBuffer.Empty, nullCount: 0);

        var mapArray = new MapArray(mapType, 2, new ArrowBuffer(offsetBytes), kvStruct, ArrowBuffer.Empty, nullCount: 0);

        var field = new Field("m", mapType, nullable: false);
        var batch = MakeBatch(field, mapArray);

        await WriteAndVerify(path, batch, readBatch =>
        {
            var map = (MapArray)readBatch.Column(0);
            Assert.Equal(2, map.Length);

            // Row 0: 2 entries
            Assert.Equal(2, map.GetValueLength(0));
            // Row 1: 1 entry
            Assert.Equal(1, map.GetValueLength(1));

            var readKeys = (StringArray)map.Keys;
            Assert.Equal("a", readKeys.GetString(0));
            Assert.Equal("b", readKeys.GetString(1));
            Assert.Equal("c", readKeys.GetString(2));

            var readVals = (Int32Array)map.Values;
            Assert.Equal(1, readVals.GetValue(0));
            Assert.Equal(2, readVals.GetValue(1));
            Assert.Equal(3, readVals.GetValue(2));
        });
    }

    [Fact]
    public async Task RoundTrip_StructWithNullableChildren()
    {
        string path = TempPath("struct_nullable_children.parquet");
        // Struct with one nullable child
        var childId = new Int32Array.Builder().Append(1).AppendNull().Append(3).Build();

        var structType = new StructType(new[]
        {
            new Field("id", Int32Type.Default, nullable: true),
        });
        var structArray = new StructArray(structType, 3, [childId], ArrowBuffer.Empty, nullCount: 0);

        var field = new Field("s", structType, nullable: false);
        var batch = MakeBatch(field, structArray);

        await WriteAndVerify(path, batch, readBatch =>
        {
            var s = (StructArray)readBatch.Column(0);
            Assert.Equal(3, s.Length);
            var ids = (Int32Array)s.Fields[0];
            Assert.Equal(1, ids.GetValue(0));
            Assert.True(ids.IsNull(1));
            Assert.Equal(3, ids.GetValue(2));
        });
    }

    [Fact]
    public async Task RoundTrip_NestedStructAndList_OmitPathInSchema()
    {
        // Verifies that we can write a nested schema with path_in_schema omitted
        // (opt-in only — see EWPARQUET0002) and still round-trip the data correctly. The reader
        // matches columns to the schema by ordinal position, so the missing field
        // should not affect any value, definition level, or repetition level.
        string path = TempPath("nested_no_path_in_schema.parquet");

        // Build a schema with two leaf paths inside a struct, plus a list<int>:
        //   s: struct<id: int32, name: string>
        //   tags: list<int32>
        var childId = new Int32Array.Builder().AppendRange([10, 20, 30]).Build();
        var childName = new StringArray.Builder().Append("a").Append("b").Append("c").Build();
        var structType = new StructType(new[]
        {
            new Field("id", Int32Type.Default, nullable: false),
            new Field("name", StringType.Default, nullable: false),
        });
        var structArray = new StructArray(structType, 3,
            [childId, childName], ArrowBuffer.Empty, nullCount: 0);

        // tags = [[1,2], [], [3,4,5]]
        var listValues = new Int32Array.Builder().AppendRange([1, 2, 3, 4, 5]).Build();
        var offsetsBuf = new ArrowBuffer.Builder<int>().AppendRange([0, 2, 2, 5]).Build();
        var listType = new Apache.Arrow.Types.ListType(
            new Field("item", Int32Type.Default, nullable: false));
        var listArray = new ListArray(listType, 3, offsetsBuf, listValues,
            ArrowBuffer.Empty, nullCount: 0);

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("s", structType, nullable: false))
            .Field(new Field("tags", listType, nullable: false))
            .Build();
        var batch = new RecordBatch(schema, [structArray, listArray], 3);

        // Default options omit path_in_schema.
#pragma warning disable EWPARQUET0002 // This test exists specifically to cover the opt-in omission.
        var omitOptions = new ParquetWriteOptions { OmitPathInSchema = true };
#pragma warning restore EWPARQUET0002

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, omitOptions))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        // Verify the field is genuinely absent in every column chunk metadata.
        await using (var readFile = new LocalRandomAccessFile(path))
        await using (var reader = new ParquetFileReader(readFile, ownsFile: false))
        {
            var meta = await reader.ReadMetadataAsync();
            Assert.Single(meta.RowGroups);
            foreach (var chunk in meta.RowGroups[0].Columns)
                Assert.Null(chunk.MetaData!.PathInSchema);
        }

        // Read back and verify all values, including struct fields and list shape.
        await using (var readFile = new LocalRandomAccessFile(path))
        await using (var reader = new ParquetFileReader(readFile, ownsFile: false))
        {
            var readBatch = await reader.ReadRowGroupAsync(0);
            Assert.Equal(3, readBatch.Length);
            Assert.Equal(2, readBatch.ColumnCount);

            var s = (StructArray)readBatch.Column(0);
            var ids = (Int32Array)s.Fields[0];
            var names = (StringArray)s.Fields[1];
            Assert.Equal(10, ids.GetValue(0));
            Assert.Equal(20, ids.GetValue(1));
            Assert.Equal(30, ids.GetValue(2));
            Assert.Equal("a", names.GetString(0));
            Assert.Equal("b", names.GetString(1));
            Assert.Equal("c", names.GetString(2));

            var list = (ListArray)readBatch.Column(1);
            var listInts = (Int32Array)list.Values;
            // [[1,2], [], [3,4,5]]
            Assert.Equal(0, list.ValueOffsets[0]);
            Assert.Equal(2, list.GetValueLength(0));
            Assert.Equal(0, list.GetValueLength(1));
            Assert.Equal(3, list.GetValueLength(2));
            Assert.Equal(1, listInts.GetValue(0));
            Assert.Equal(2, listInts.GetValue(1));
            Assert.Equal(3, listInts.GetValue(2));
            Assert.Equal(4, listInts.GetValue(3));
            Assert.Equal(5, listInts.GetValue(4));
        }
    }

    // --- Helpers ---

    private static RecordBatch MakeBatch(Field field, IArrowArray array)
    {
        var schema = new Apache.Arrow.Schema.Builder().Field(field).Build();
        return new RecordBatch(schema, [array], array.Length);
    }

    private async Task WriteAndVerify(
        string path, RecordBatch batch, Action<RecordBatch> verify,
        ParquetWriteOptions? options = null)
    {
        options ??= new ParquetWriteOptions { Compression = CompressionCodec.Uncompressed };

        // Write
        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        // Read back with our reader
        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);

        var metadata = await reader.ReadMetadataAsync();
        Assert.Equal(batch.Length, metadata.NumRows);
        Assert.Single(metadata.RowGroups);

        var readBatch = await reader.ReadRowGroupAsync(0);
        Assert.Equal(batch.Length, readBatch.Length);
        Assert.Equal(batch.ColumnCount, readBatch.ColumnCount);

        verify(readBatch);
    }

    // --- Binary Stat Truncation Tests ---

    [Fact]
    public async Task Stats_LongStringValues_Truncated()
    {
        var path = TempPath("truncated_stats.parquet");

        // Both min and max are > 64 bytes, so both should be truncated
        // Use lowercase to ensure lexicographic min/max work as expected
        string longMin = new string('a', 100);
        string longMax = new string('z', 100);

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("s", StringType.Default, nullable: false))
            .Build();
        var batch = new RecordBatch(schema,
            [new StringArray.Builder().Append(longMin).Append(longMax).Build()], 2);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false,
            new ParquetWriteOptions { DictionaryEnabled = false }))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        // Read back and check stats
        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var colMeta = metadata.RowGroups[0].Columns![0].MetaData!;

        // Min should be truncated to 64-byte prefix (exact = false)
        Assert.NotNull(colMeta.Statistics?.MinValue);
        Assert.Equal(64, colMeta.Statistics!.MinValue!.Length);
        Assert.False(colMeta.Statistics.IsMinValueExact);

        // Max should be truncated and incremented
        Assert.NotNull(colMeta.Statistics.MaxValue);
        Assert.True(colMeta.Statistics.MaxValue!.Length <= 64);
        Assert.False(colMeta.Statistics.IsMaxValueExact);
    }

    [Fact]
    public async Task Stats_ShortStringValues_NotTruncated()
    {
        var path = TempPath("short_stats.parquet");

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("s", StringType.Default, nullable: false))
            .Build();
        var batch = new RecordBatch(schema,
            [new StringArray.Builder().Append("alpha").Append("beta").Append("gamma").Build()], 3);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false,
            new ParquetWriteOptions { DictionaryEnabled = false }))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var stats = metadata.RowGroups[0].Columns![0].MetaData!.Statistics!;

        Assert.True(stats.IsMinValueExact);
        Assert.True(stats.IsMaxValueExact);
        Assert.Equal("alpha"u8.ToArray(), stats.MinValue);
        Assert.Equal("gamma"u8.ToArray(), stats.MaxValue);
    }

    // --- Dictionary-based Statistics Tests ---

    [Fact]
    public async Task Stats_DictEncoded_MatchesFullScan()
    {
        var path = TempPath("dict_stats.parquet");

        // Low-cardinality string column — will use dictionary encoding
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("category", StringType.Default, nullable: true))
            .Build();
        var builder = new StringArray.Builder();
        var values = new[] { "cherry", "apple", null, "banana", "apple", "cherry" };
        foreach (var v in values)
        {
            if (v == null) builder.AppendNull();
            else builder.Append(v);
        }
        var batch = new RecordBatch(schema, [builder.Build()], values.Length);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var stats = metadata.RowGroups[0].Columns![0].MetaData!.Statistics!;

        Assert.Equal(1, stats.NullCount);
        Assert.Equal("apple"u8.ToArray(), stats.MinValue);
        Assert.Equal("cherry"u8.ToArray(), stats.MaxValue);
        Assert.True(stats.IsMinValueExact);
        Assert.True(stats.IsMaxValueExact);
    }

    [Fact]
    public async Task Stats_DictEncodedInt32_CorrectMinMax()
    {
        var path = TempPath("dict_int_stats.parquet");

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("val", Int32Type.Default, nullable: false))
            .Build();
        // Low cardinality: 3 unique values repeated
        var arr = new Int32Array.Builder().Append(10).Append(5).Append(20).Append(5).Append(10).Build();
        var batch = new RecordBatch(schema, [arr], 5);

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var stats = metadata.RowGroups[0].Columns![0].MetaData!.Statistics!;

        var minVal = BitConverter.ToInt32(stats.MinValue!, 0);
        var maxVal = BitConverter.ToInt32(stats.MaxValue!, 0);
        Assert.Equal(5, minVal);
        Assert.Equal(20, maxVal);
    }

    // --- Per-Column Codec/Encoding Override Tests ---

    [Fact]
    public async Task PerColumnCodec_OverridesDefault()
    {
        var path = TempPath("per_col_codec.parquet");

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("a", Int32Type.Default, nullable: false))
            .Field(new Field("b", Int32Type.Default, nullable: false))
            .Build();
        var batch = new RecordBatch(schema,
        [
            new Int32Array.Builder().Append(1).Append(2).Append(3).Build(),
            new Int32Array.Builder().Append(4).Append(5).Append(6).Build(),
        ], 3);

        var options = new ParquetWriteOptions
        {
            Compression = CompressionCodec.Snappy,
            ColumnCodecs = new Dictionary<string, CompressionCodec>
            {
                ["b"] = CompressionCodec.Uncompressed,
            },
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();

        var colA = metadata.RowGroups[0].Columns![0].MetaData!;
        var colB = metadata.RowGroups[0].Columns![1].MetaData!;

        Assert.Equal(CompressionCodec.Snappy, colA.Codec);
        Assert.Equal(CompressionCodec.Uncompressed, colB.Codec);

        // Verify data roundtrips
        var readBatch = await reader.ReadRowGroupAsync(0);
        Assert.Equal(3, readBatch.Length);
    }

    [Fact]
    public async Task PerColumnEncoding_DeltaByteArrayOverride()
    {
        var path = TempPath("per_col_enc.parquet");

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("plain_col", StringType.Default, nullable: false))
            .Field(new Field("dba_col", StringType.Default, nullable: false))
            .Build();
        var batch = new RecordBatch(schema,
        [
            new StringArray.Builder().Append("foo").Append("bar").Append("baz").Build(),
            new StringArray.Builder().Append("prefix_a").Append("prefix_b").Append("prefix_c").Build(),
        ], 3);

        var options = new ParquetWriteOptions
        {
            DictionaryEnabled = false,
            ByteArrayEncoding = ByteArrayEncoding.DeltaLengthByteArray,
            ColumnEncodings = new Dictionary<string, ByteArrayEncoding>
            {
                ["dba_col"] = ByteArrayEncoding.DeltaByteArray,
            },
        };

        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false, options))
        {
            await writer.WriteRowGroupAsync(batch);
            await writer.CloseAsync();
        }

        await using var readFile = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(readFile, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();

        var colPlain = metadata.RowGroups[0].Columns![0].MetaData!;
        var colDba = metadata.RowGroups[0].Columns![1].MetaData!;

        Assert.Contains(Encoding.DeltaLengthByteArray, colPlain.Encodings!);
        Assert.Contains(Encoding.DeltaByteArray, colDba.Encodings!);

        // Verify data roundtrips
        var readBatch = await reader.ReadRowGroupAsync(0);
        var plain = (StringArray)readBatch.Column(0);
        var dba = (StringArray)readBatch.Column(1);
        Assert.Equal("foo", plain.GetString(0));
        Assert.Equal("prefix_a", dba.GetString(0));
    }

    // --- EncodingStrategyResolver Tests ---

    [Fact]
    public void EncodingStrategyResolver_V2_Int32_DeltaBinaryPacked()
    {
        var enc = EncodingStrategyResolver.GetValueEncoding(PhysicalType.Int32, ByteArrayEncoding.DeltaLengthByteArray, FloatingPointEncoding.ByteStreamSplit, IntegerEncoding.DeltaBinaryPacked);
        Assert.Equal(Encoding.DeltaBinaryPacked, enc);
    }

    [Fact]
    public void EncodingStrategyResolver_V2_Float_ByteStreamSplit()
    {
        var enc = EncodingStrategyResolver.GetValueEncoding(PhysicalType.Float, ByteArrayEncoding.DeltaLengthByteArray, FloatingPointEncoding.ByteStreamSplit, IntegerEncoding.DeltaBinaryPacked);
        Assert.Equal(Encoding.ByteStreamSplit, enc);
    }

    [Fact]
    public void EncodingStrategyResolver_V2_Float_Alp()
    {
        var enc = EncodingStrategyResolver.GetValueEncoding(PhysicalType.Float, ByteArrayEncoding.DeltaLengthByteArray, FloatingPointEncoding.Alp, IntegerEncoding.DeltaBinaryPacked);
        Assert.Equal(Encoding.Alp, enc);
    }

    [Fact]
    public void EncodingStrategyResolver_V2_Double_Plain()
    {
        var enc = EncodingStrategyResolver.GetValueEncoding(PhysicalType.Double, ByteArrayEncoding.DeltaLengthByteArray, FloatingPointEncoding.Plain, IntegerEncoding.DeltaBinaryPacked);
        Assert.Equal(Encoding.Plain, enc);
    }

    [Fact]
    public void EncodingStrategyResolver_V2_ByteArray_Default_DLBA()
    {
        var enc = EncodingStrategyResolver.GetValueEncoding(PhysicalType.ByteArray, ByteArrayEncoding.DeltaLengthByteArray, FloatingPointEncoding.ByteStreamSplit, IntegerEncoding.DeltaBinaryPacked);
        Assert.Equal(Encoding.DeltaLengthByteArray, enc);
    }

    [Fact]
    public void EncodingStrategyResolver_V2_ByteArray_DBA()
    {
        var enc = EncodingStrategyResolver.GetValueEncoding(PhysicalType.ByteArray, ByteArrayEncoding.DeltaByteArray, FloatingPointEncoding.ByteStreamSplit, IntegerEncoding.DeltaBinaryPacked);
        Assert.Equal(Encoding.DeltaByteArray, enc);
    }

    /// <summary>
    /// The fallback encoding no longer depends on the data page version (#270). It used to return
    /// PLAIN for V1 whatever the caller asked for, which is how <c>FloatingPointEncoding</c>,
    /// <c>ByteArrayEncoding</c> and <c>IntegerEncoding</c> came to be accepted and silently discarded
    /// on that page version.
    /// </summary>
    [Theory]
    [InlineData(DataPageVersion.V1)]
    [InlineData(DataPageVersion.V2)]
    public void EncodingStrategyResolver_Fallback_HonoursOptionsOnBothPageVersions(
        DataPageVersion pageVersion)
    {
        var options = new ParquetWriteOptions { DataPageVersion = pageVersion };
        Assert.Equal(
            Encoding.DeltaBinaryPacked,
            EncodingStrategyResolver.GetFallbackEncoding(PhysicalType.Int32, options));

        var plainInts = options with { IntegerEncoding = IntegerEncoding.Plain };
        Assert.Equal(
            Encoding.Plain,
            EncodingStrategyResolver.GetFallbackEncoding(PhysicalType.Int32, plainInts));
    }

    [Fact]
    public void EncodingStrategyResolver_ShouldAttemptDictionary_Boolean_False()
    {
        Assert.False(EncodingStrategyResolver.ShouldAttemptDictionary(
            PhysicalType.Boolean, ParquetWriteOptions.Default));
    }

    [Fact]
    public void EncodingStrategyResolver_ShouldAttemptDictionary_Int32_True()
    {
        Assert.True(EncodingStrategyResolver.ShouldAttemptDictionary(
            PhysicalType.Int32, ParquetWriteOptions.Default));
    }

    // ───── Dispose without CloseAsync (#501) ─────

    /// <summary>
    /// A writer disposed without <see cref="ParquetFileWriter.CloseAsync"/> abandons the file: dispose used
    /// to write the footer, so a write that failed part-way published a well-formed file missing whatever
    /// had not been written yet.
    /// </summary>
    [Fact]
    public async Task DisposeWithoutClose_OwnedFile_PublishesNothing()
    {
        string path = TempPath("abandoned.parquet");
        await using (var writer = new ParquetFileWriter(new LocalSequentialFile(path), ownsFile: true))
        {
            await writer.WriteRowGroupAsync(MakeInt32Batch(10));
        }

        Assert.False(File.Exists(path));
        Assert.Empty(Directory.GetFileSystemEntries(_tempDir));
    }

    /// <summary>
    /// The case the change exists for: the caller's own code fails between row groups. The rows already
    /// written must not be published as though they were the whole file.
    /// </summary>
    [Fact]
    public async Task FailureBetweenRowGroups_PublishesNothing()
    {
        string path = TempPath("half-written.parquet");

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var file = new LocalSequentialFile(path);
            await using var writer = new ParquetFileWriter(file, ownsFile: false);
            await writer.WriteRowGroupAsync(MakeInt32Batch(10));
            throw new InvalidOperationException("the next batch could not be produced (injected)");
        });

        Assert.False(File.Exists(path));
        Assert.Empty(Directory.GetFileSystemEntries(_tempDir));
    }

    [Fact]
    public async Task CloseThenDispose_Publishes()
    {
        string path = TempPath("closed.parquet");
        await using (var file = new LocalSequentialFile(path))
        await using (var writer = new ParquetFileWriter(file, ownsFile: false))
        {
            await writer.WriteRowGroupAsync(MakeInt32Batch(10));
            await writer.CloseAsync();
            Assert.True(File.Exists(path));
            Assert.Equal(new FileInfo(path).Length, file.Position);
        }

        await using var read = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(read, ownsFile: false);
        Assert.Equal(10, (await reader.ReadMetadataAsync()).NumRows);
    }

    private static RecordBatch MakeInt32Batch(int rows)
    {
        var values = new Int32Array.Builder();
        for (int i = 0; i < rows; i++)
            values.Append(i);
        var schema = new Apache.Arrow.Schema([new Field("id", Int32Type.Default, nullable: false)], null);
        return new RecordBatch(schema, [values.Build()], rows);
    }
}
