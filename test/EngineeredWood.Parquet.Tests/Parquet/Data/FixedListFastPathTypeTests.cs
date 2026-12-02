// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Data;
using ArrowSchema = Apache.Arrow.Schema;
using FileMetaData = EngineeredWood.Parquet.Metadata.FileMetaData;
using LogicalType = EngineeredWood.Parquet.Metadata.LogicalType;
using SchemaElement = EngineeredWood.Parquet.Metadata.SchemaElement;

namespace EngineeredWood.Tests.Parquet.Data;

/// <summary>
/// The fixed-list fast path across element types and map shapes. It fires only when every list in a chunk has the
/// same length and nothing is null at any level, so each test builds exactly that shape (random data almost never
/// does), checks that the fast path really engaged, and then requires the fast read to equal the general read, type
/// included.
/// </summary>
public class FixedListFastPathTypeTests : IDisposable
{
    private const int Rows = 40;
    private const int Length = 3;

    private readonly string _tempDir;

    public FixedListFastPathTypeTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-fixedlist-types-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private string NewPath() => Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");

    // ---- list<T>: one arm per Arrow element type ----

    [Theory]
    [InlineData("decimal128(38,5)")]   // FLBA(16): read byte-reversed before the fix
    [InlineData("decimal256(76,10)")]  // FLBA(32): read byte-reversed
    [InlineData("decimal128(20,2)")]   // FLBA(9): threw
    [InlineData("decimal256(40,4)")]   // FLBA(17): threw
    [InlineData("decimal32(9,2)")]     // INT32
    [InlineData("decimal64(18,3)")]    // INT64
    [InlineData("bool")]
    [InlineData("int8")]
    [InlineData("uint16")]
    [InlineData("int32")]
    [InlineData("uint64")]
    [InlineData("double")]
    [InlineData("date32")]
    [InlineData("timestamp")]
    [InlineData("fsb(5)")]
    [InlineData("string")]
    [InlineData("binary")]
#if NET6_0_OR_GREATER
    [InlineData("halffloat")]
#endif
    public async Task FastPath_MatchesGeneralPath_ForElementType(string type)
    {
        var values = Elements(type, Rows * Length);
        string path = await WriteListAsync(values);
        await AssertFastMatchesGeneral(path, new ParquetReadOptions(), fastLeaves: [0], written: FixedLists(values));
    }

    [Theory]
    [InlineData("decimal32(9,2)")]
    [InlineData("decimal64(18,3)")]
    [InlineData("decimal128(20,2)")]
    public async Task FastPath_MatchesGeneralPath_ForDecimalsWidenedToDecimal128(string type)
    {
        // DecimalOutput=Decimal128 widens INT32/INT64 decimals: their 4- and 8-byte values, handed to a 16-byte
        // array as they were, threw.
        string path = await WriteListAsync(Elements(type, Rows * Length));
        var read = await AssertFastMatchesGeneral(
            path, new ParquetReadOptions { DecimalOutput = DecimalOutputKind.Decimal128 }, fastLeaves: [0]);
        Assert.IsType<Decimal128Type>(((ListType)read.Schema.FieldsList[0].DataType).ValueDataType);
    }

    [Theory]
    [InlineData("string", ByteArrayOutputKind.ViewType)]   // threw
    [InlineData("binary", ByteArrayOutputKind.ViewType)]   // threw
    [InlineData("string", ByteArrayOutputKind.LargeOffsets)]
    [InlineData("binary", ByteArrayOutputKind.LargeOffsets)]
    public async Task FastPath_MatchesGeneralPath_ForByteArrayOutput(string type, ByteArrayOutputKind output)
    {
        string path = await WriteListAsync(Elements(type, Rows * Length));
        await AssertFastMatchesGeneral(path, new ParquetReadOptions { ByteArrayOutput = output }, fastLeaves: [0]);
    }

    [Theory]
    [InlineData(9, DecimalOutputKind.Default)]
    [InlineData(20, DecimalOutputKind.Default)]
    [InlineData(40, DecimalOutputKind.Default)]
    [InlineData(9, DecimalOutputKind.Decimal128)]
    public async Task FastPath_MatchesGeneralPath_ForByteArrayDecimals(int precision, DecimalOutputKind output)
    {
        // EW never writes a BYTE_ARRAY decimal, but other writers do: write minimal big-endian two's complement
        // binary and annotate it DECIMAL, dropping ARROW:schema, which would say binary.
        const int scale = 2;
        var builder = new BinaryArray.Builder();
        var expected = new List<long>();
        for (int i = 0; i < Rows * Length; i++)
        {
            long unscaled = (i % 2 == 0 ? 1 : -1) * (i * 1_000_003L % 99_999_999);
            expected.Add(unscaled);
            builder.Append(MinimalBigEndian(unscaled).AsSpan());
        }
        string path = await WriteListAsync(builder.Build());
        FooterRewrite.Rewrite(path, metadata =>
        {
            var annotated = metadata.Schema.Select(e => e.Type is null ? e : FooterRewrite.With(FooterRewrite.With(
                    FooterRewrite.With(FooterRewrite.With(e,
                        nameof(SchemaElement.LogicalType), new LogicalType.DecimalType(scale, precision)),
                        nameof(SchemaElement.ConvertedType), ConvertedType.Decimal),
                    nameof(SchemaElement.Scale), scale),
                    nameof(SchemaElement.Precision), precision))
                .ToList();
            return FooterRewrite.With(
                FooterRewrite.With(metadata, nameof(FileMetaData.Schema), annotated),
                nameof(FileMetaData.KeyValueMetadata), null);
        });

        var read = await AssertFastMatchesGeneral(path, new ParquetReadOptions { DecimalOutput = output }, fastLeaves: [0]);

        // And the values are the ones written, not merely the same on both paths.
        var elements = ((ListArray)read.Column(0)).Values;
        Assert.StartsWith("decimal", elements.Data.DataType.Name);
        int width = ((FixedWidthType)elements.Data.DataType).BitWidth / 8;
        for (int i = 0; i < expected.Count; i++)
            Assert.Equal(Hex(LittleEndian(expected[i], width)), Render(elements, i));
    }

    [Fact]
    public async Task FastPath_MatchesGeneralPath_ForUuidExtension()
    {
        var builder = new GuidArray.Builder();
        for (int i = 0; i < Rows * Length; i++)
            builder.Append(new Guid(i, (short)i, (short)(i * 7), 1, 2, 3, 4, 5, 6, 7, (byte)i));
        string path = await WriteListAsync(builder.Build(allocator: null));

        var registry = new ExtensionTypeRegistry();
        registry.Register(GuidExtensionDefinition.Instance);
        var read = await AssertFastMatchesGeneral(path, new ParquetReadOptions { ExtensionRegistry = registry }, fastLeaves: [0]);
        Assert.IsType<GuidArray>(((ListArray)read.Column(0)).Values);
    }

    // ---- map<K, V> ----

    [Fact]
    public async Task FastPath_MatchesGeneralPath_ForMap()
    {
        // Two entries in every map: before the fix every map read back empty.
        var keys = new StringArray.Builder();
        var values = new Int32Array.Builder();
        for (int i = 0; i < Rows * 2; i++)
        {
            keys.Append($"k{i % 2}");
            values.Append(i * 3 - 50);
        }
        var map = BuildMap(keys.Build(), values.Build(), entriesPerRow: 2);
        string path = await WriteAsync(map);

        var read = await AssertFastMatchesGeneral(path, new ParquetReadOptions(), fastLeaves: [0, 1], written: map);
        var readMap = (MapArray)read.Column(0);
        Assert.Equal(Rows * 2, readMap.KeyValues.Length);
    }

    [Fact]
    public async Task FastPath_MatchesGeneralPath_ForMapOfLists()
    {
        // map<int8, list<string>>: the key leaf (maxRep 1) is fast-pathed, the value leaf (maxRep 2) never is. The
        // map's offsets come from the key, so they must honour its fixed length; before the fix this threw a false
        // "holds 0 list(s), but its repetition levels start more".
        var keys = new Int8Array.Builder();
        var strings = new StringArray.Builder();
        var innerOffsets = new List<int> { 0 };
        for (int i = 0; i < Rows * 2; i++)
        {
            keys.Append((sbyte)(i % 2));
            int innerLength = i % 3; // ragged inner lists, including empty ones
            for (int j = 0; j < innerLength; j++)
                strings.Append($"v{i}-{j}");
            innerOffsets.Add(innerOffsets[^1] + innerLength);
        }
        var innerType = new ListType(new Field("element", StringType.Default, nullable: false));
        var inner = new ListArray(innerType, Rows * 2, Buffer(innerOffsets), strings.Build(), ArrowBuffer.Empty, 0);
        var map = BuildMap(keys.Build(), inner, entriesPerRow: 2);
        string path = await WriteAsync(map);

        await AssertFastMatchesGeneral(path, new ParquetReadOptions(), fastLeaves: [0], written: map);
    }

    [Fact]
    public async Task FastPath_MatchesGeneralPath_ForMapWithNullValues()
    {
        // Keys are never null, so the key leaf is fast-pathed; the value leaf holds nulls and is not.
        var keys = new Int32Array.Builder();
        var values = new StringArray.Builder();
        for (int i = 0; i < Rows * 2; i++)
        {
            keys.Append(i);
            if (i % 5 == 0) values.AppendNull();
            else values.Append($"value-{i}");
        }
        var map = BuildMap(keys.Build(), values.Build(), entriesPerRow: 2, valueNullable: true);
        string path = await WriteAsync(map);

        await AssertFastMatchesGeneral(path, new ParquetReadOptions(), fastLeaves: [0], written: map);
    }

    [Fact]
    public async Task FastPath_MatchesGeneralPath_ForMapOfStructs()
    {
        var keys = new Int64Array.Builder();
        var a = new DoubleArray.Builder();
        var b = new StringArray.Builder();
        for (int i = 0; i < Rows * 3; i++)
        {
            keys.Append(i * 11L);
            a.Append(i / 4.0);
            b.Append(new string('x', i % 20));
        }
        var structType = new StructType(
        [
            new Field("a", DoubleType.Default, nullable: false),
            new Field("b", StringType.Default, nullable: false),
        ]);
        var structs = new StructArray(structType, Rows * 3, [a.Build(), b.Build()], ArrowBuffer.Empty, 0);
        var map = BuildMap(keys.Build(), structs, entriesPerRow: 3);
        string path = await WriteAsync(map);

        await AssertFastMatchesGeneral(path, new ParquetReadOptions(), fastLeaves: [0, 1, 2], written: map);
    }

    // ---- helpers ----

    private static IArrowArray Elements(string type, int count)
    {
        switch (type)
        {
            case "bool":
            {
                var b = new BooleanArray.Builder();
                for (int i = 0; i < count; i++) b.Append(i % 3 == 1);
                return b.Build();
            }
            case "int8":
            {
                var b = new Int8Array.Builder();
                for (int i = 0; i < count; i++) b.Append((sbyte)(i - 60));
                return b.Build();
            }
            case "uint16":
            {
                var b = new UInt16Array.Builder();
                for (int i = 0; i < count; i++) b.Append((ushort)(i * 500));
                return b.Build();
            }
            case "int32":
            {
                var b = new Int32Array.Builder();
                for (int i = 0; i < count; i++) b.Append(i * -7919);
                return b.Build();
            }
            case "uint64":
            {
                var b = new UInt64Array.Builder();
                for (int i = 0; i < count; i++) b.Append(ulong.MaxValue - (ulong)i);
                return b.Build();
            }
            case "double":
            {
                var b = new DoubleArray.Builder();
                for (int i = 0; i < count; i++) b.Append(i * -0.25);
                return b.Build();
            }
            case "date32":
            {
                var b = new Date32Array.Builder();
                for (int i = 0; i < count; i++) b.Append(new DateTime(2000, 1, 1).AddDays(i * 37));
                return b.Build();
            }
            case "timestamp":
            {
                var b = new TimestampArray.Builder(new TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, "UTC"));
                for (int i = 0; i < count; i++) b.Append(new DateTimeOffset(2020, 1, 1, 0, 0, 0, TimeSpan.Zero).AddSeconds(i * 97));
                return b.Build();
            }
            case "fsb(5)":
                return Fixed(new FixedSizeBinaryType(5), count, i => [(byte)i, (byte)(i >> 8), 0xAB, 0xCD, (byte)(255 - i)]);
#if NET6_0_OR_GREATER
            case "halffloat":
            {
                var b = new HalfFloatArray.Builder();
                for (int i = 0; i < count; i++) b.Append((Half)(i * 0.5f - 10));
                return b.Build();
            }
#endif
            case "string":
            {
                // Short values sit inline in a view, long ones go to its data buffer: cover both.
                var b = new StringArray.Builder();
                for (int i = 0; i < count; i++) b.Append(i % 2 == 0 ? $"s{i}" : $"a longer string value number {i}");
                return b.Build();
            }
            case "binary":
            {
                var b = new BinaryArray.Builder();
                for (int i = 0; i < count; i++)
                    b.Append(Enumerable.Range(0, i % 2 == 0 ? 3 : 20).Select(j => (byte)(i + j)).ToArray().AsSpan());
                return b.Build();
            }
            case "decimal32(9,2)": return Decimals(new Decimal32Type(9, 2), count, 4, 9);
            case "decimal64(18,3)": return Decimals(new Decimal64Type(18, 3), count, 8, 18);
            case "decimal128(20,2)": return Decimals(new Decimal128Type(20, 2), count, 16, 20);
            case "decimal128(38,5)": return Decimals(new Decimal128Type(38, 5), count, 16, 38);
            case "decimal256(40,4)": return Decimals(new Decimal256Type(40, 4), count, 32, 40);
            case "decimal256(76,10)": return Decimals(new Decimal256Type(76, 10), count, 32, 76);
            default:
                throw new ArgumentOutOfRangeException(nameof(type), type, null);
        }
    }

    /// <summary>Decimals of the given width, alternating sign, with magnitudes that fill a precision of 9 or more.</summary>
    private static IArrowArray Decimals(FixedSizeBinaryType type, int count, int width, int precision)
    {
        long max = precision >= 18 ? 999_999_999_999_999_999L : 999_999_999L;
        return Fixed(type, count, i => LittleEndian((i % 2 == 0 ? 1 : -1) * (max - i * 12_345L), width));
    }

    private static IArrowArray Fixed(FixedSizeBinaryType type, int count, Func<int, byte[]> value)
    {
        var bytes = new byte[count * type.ByteWidth];
        for (int i = 0; i < count; i++)
            value(i).CopyTo(bytes, i * type.ByteWidth);
        return Apache.Arrow.ArrowArrayFactory.BuildArray(
            new ArrayData(type, count, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
    }

    private static byte[] LittleEndian(long value, int width)
    {
        var bytes = new byte[width];
        for (int i = 0; i < width; i++)
            bytes[i] = i < 8 ? (byte)(value >> (8 * i)) : (byte)(value < 0 ? 0xFF : 0x00);
        return bytes;
    }

    private static byte[] MinimalBigEndian(long value)
    {
        var le = LittleEndian(value, 8);
        int length = 8;
        while (length > 1 && ((le[length - 1] == 0x00 && (le[length - 2] & 0x80) == 0)
                              || (le[length - 1] == 0xFF && (le[length - 2] & 0x80) != 0)))
            length--;
        var be = new byte[length];
        for (int i = 0; i < length; i++)
            be[i] = le[length - 1 - i];
        return be;
    }

    private static ArrowBuffer Buffer(IEnumerable<int> offsets)
    {
        var builder = new ArrowBuffer.Builder<int>();
        foreach (int o in offsets) builder.Append(o);
        return builder.Build();
    }

    private static ListArray FixedLists(IArrowArray values)
    {
        var type = new ListType(new Field("element", values.Data.DataType, nullable: false));
        return new ListArray(type, Rows, Buffer(Enumerable.Range(0, Rows + 1).Select(i => i * Length)), values,
            ArrowBuffer.Empty, nullCount: 0);
    }

    private static MapArray BuildMap(IArrowArray keys, IArrowArray values, int entriesPerRow, bool valueNullable = false)
    {
        var keyField = new Field("key", keys.Data.DataType, nullable: false);
        var valueField = new Field("value", values.Data.DataType, valueNullable);
        var mapType = new MapType(keyField, valueField);
        var entries = new StructArray(new StructType([keyField, valueField]), keys.Length, [keys, values],
            ArrowBuffer.Empty, nullCount: 0);
        return new MapArray(mapType, Rows,
            Buffer(Enumerable.Range(0, Rows + 1).Select(i => i * entriesPerRow)), entries, ArrowBuffer.Empty, 0);
    }

    private Task<string> WriteListAsync(IArrowArray values) => WriteAsync(FixedLists(values));

    private async Task<string> WriteAsync(IArrowArray column)
    {
        string path = NewPath();
        var schema = new ArrowSchema.Builder().Field(new Field("c", column.Data.DataType, nullable: true)).Build();
        await using var file = new LocalSequentialFile(path);
        await using var writer = new ParquetFileWriter(file, ownsFile: false);
        await writer.WriteRowGroupAsync(new RecordBatch(schema, [column], Rows));
        await writer.CloseAsync();
        return path;
    }

    private static async Task<RecordBatch> ReadAsync(string path, ParquetReadOptions options)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false, options);
        return await reader.ReadRowGroupAsync(0);
    }

    /// <summary>
    /// Reads the file with the fast path off and on, requires the same type and values from both (and, when given,
    /// the values written), and checks the fast path really engaged for <paramref name="fastLeaves"/>: an equality
    /// test would otherwise also pass if it had silently never fired.
    /// </summary>
    private static async Task<RecordBatch> AssertFastMatchesGeneral(
        string path, ParquetReadOptions options, int[] fastLeaves, IArrowArray? written = null)
    {
        foreach (int leaf in fastLeaves)
            Assert.Equal(written is MapArray m ? m.ValueOffsets[1] : Length, await FixedListLengthAsync(path, leaf, options));

        using var general = await ReadAsync(path, options with { FixedListFastPath = false });
        var fast = await ReadAsync(path, options with { FixedListFastPath = true });

        Assert.Equal(Describe(general.Schema.FieldsList[0].DataType), Describe(fast.Schema.FieldsList[0].DataType));
        var g = general.Column(0);
        var f = fast.Column(0);
        Assert.Equal(Describe(g.Data.DataType), Describe(f.Data.DataType));
        Assert.Equal(g.GetType(), f.GetType());
        Assert.Equal(Rows, f.Length);
        for (int i = 0; i < Rows; i++)
            Assert.Equal(Render(g, i), Render(f, i));

        if (written is not null)
        {
            Assert.Equal(Describe(written.Data.DataType), Describe(f.Data.DataType));
            for (int i = 0; i < Rows; i++)
                Assert.Equal(Render(written, i), Render(f, i));
        }
        return fast;
    }

    private static async Task<int> FixedListLengthAsync(string path, int leafIndex, ParquetReadOptions options)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var schema = await reader.GetSchemaAsync();
        var rowGroup = metadata.RowGroups[0];
        var meta = rowGroup.Columns[leafIndex].MetaData!;
        long start = meta.DictionaryPageOffset is > 0 and long dpo ? dpo : meta.DataPageOffset;
        using var buffer = await file.ReadAsync(new EngineeredWood.IO.FileRange(start, meta.TotalCompressedSize));

        var column = schema.Columns[leafIndex];
        var result = ColumnChunkReader.ReadColumn(
            buffer.Memory.Span, column, meta, checked((int)rowGroup.NumRows),
            ArrowSchemaConverter.ToArrowField(column, options), fixedListFastPath: true);
        result.Array.Dispose();
        return result.FixedListLength;
    }

    private static string Describe(IArrowType type) => type switch
    {
        ExtensionType ext => $"ext<{ext.Name}>({Describe(ext.StorageType)})",
        MapType map => $"map<{Describe(map.KeyField.DataType)},{Describe(map.ValueField.DataType)}>",
        NestedType nested => $"{type.Name}<{string.Join(",", nested.Fields.Select(f => $"{f.Name}:{Describe(f.DataType)}"))}>",
        Decimal32Type d => $"{type.Name}({d.Precision},{d.Scale})",
        Decimal64Type d => $"{type.Name}({d.Precision},{d.Scale})",
        Decimal128Type d => $"{type.Name}({d.Precision},{d.Scale})",
        Decimal256Type d => $"{type.Name}({d.Precision},{d.Scale})",
        FixedSizeBinaryType fsb => $"{type.Name}({fsb.ByteWidth})",
        TimestampType ts => $"{type.Name}({ts.Unit},{ts.Timezone})",
        _ => type.Name,
    };

    /// <summary>One slot as text: nested values recursively, every fixed-width value as its raw bytes.</summary>
    private static string Render(IArrowArray array, int i)
    {
        if (array.IsNull(i))
            return "null";

        switch (array)
        {
            case ExtensionArray ext:
                return Render(ext.Storage, i);
            case ListArray list:
            {
                var values = list.Values;
                int start = list.ValueOffsets[i], end = list.ValueOffsets[i + 1];
                return "[" + string.Join(", ", Enumerable.Range(start, end - start).Select(j => Render(values, j))) + "]";
            }
            case StructArray s:
                return "{" + string.Join(", ", s.Fields.Select(c => Render(c, i))) + "}";
            case BooleanArray b:
                return b.GetValue(i)!.Value ? "true" : "false";
            case StringArray s:
                return "\"" + s.GetString(i) + "\"";
            case StringViewArray s:
                return "\"" + s.GetString(i) + "\"";
            case LargeStringArray s:
                return "\"" + s.GetString(i) + "\"";
            case BinaryArray b:
                return Hex(b.GetBytes(i).ToArray());
            case BinaryViewArray b:
                return Hex(b.GetBytes(i).ToArray());
            case LargeBinaryArray b:
                return Hex(b.GetBytes(i).ToArray());
        }

        if (array.Data.DataType is FixedWidthType fixedWidth)
        {
            int width = fixedWidth.BitWidth / 8;
            var bytes = array.Data.Buffers[1].Span.Slice((array.Data.Offset + i) * width, width);
            return Hex(bytes.ToArray());
        }
        throw new NotSupportedException(array.GetType().Name);
    }

    private static string Hex(byte[] bytes)
    {
        var sb = new StringBuilder(bytes.Length * 2);
        foreach (byte b in bytes) sb.Append(b.ToString("x2"));
        return sb.ToString();
    }
}
