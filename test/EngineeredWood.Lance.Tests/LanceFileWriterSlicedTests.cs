// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Lance.Format;

namespace EngineeredWood.Lance.Tests;

/// <summary>
/// A sliced array (nonzero <c>Offset</c>, or children longer than its rows) round-trips through the 2.1/2.2
/// writer as the rows it shows, not the rows its buffers start with (#1015). Each case writes a slice of a
/// 20-row array and compares what the reader returns with the slice as Arrow renders it.
/// </summary>
public class LanceFileWriterSlicedTests
{
    private const int Rows = 20;

    public static TheoryData<string, string, int, int> Cases()
    {
        var data = new TheoryData<string, string, int, int>();
        foreach (string version in new[] { "2.1", "2.2" })
        {
            foreach (string shape in Shapes.Keys)
            {
                if (shape == "map" && version == "2.1")
                    continue; // The writer writes maps only to 2.2.
                data.Add(version, shape, 4, 13);  // not on a byte boundary, nor on the null period
                data.Add(version, shape, 8, 9);   // on a byte boundary
                data.Add(version, shape, 19, 1);  // last row
                if (shape != "fsl")               // the writer refuses an empty FSL, sliced or not
                    data.Add(version, shape, 5, 0);   // empty
            }
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task SlicedColumnRoundTrips(string version, string shape, int offset, int length)
    {
        var full = Shapes[shape]();
        var slice = ArrowArrayFactory.BuildArray(full.Data.Slice(offset, length));
        string expected = RenderArray(slice);

        string actual = await RoundTripAsync(Version(version), w => w.WriteColumnAsync("c", slice));

        Assert.Equal(expected, actual);
    }

    public static TheoryData<string> PagedShapes() =>
        new() { "int32", "int64nn", "bool", "string", "binary", "fsb", "decimal128", "date32" };

    [Theory]
    [MemberData(nameof(PagedShapes))]
    public async Task SlicedPagesRoundTrip(string shape)
    {
        // A column split into pages by slicing it, the way a batch split into pages hands them over.
        var full = Shapes[shape]();
        var pages = new IArrowArray[]
        {
            ArrowArrayFactory.BuildArray(full.Data.Slice(0, 7)),
            ArrowArrayFactory.BuildArray(full.Data.Slice(7, 6)),
            ArrowArrayFactory.BuildArray(full.Data.Slice(13, 7)),
        };

        string actual = await RoundTripAsync(LanceVersion.V2_2, w => w.WriteColumnAsync("c", pages));

        Assert.Equal(RenderArray(full), actual);
    }

    [Fact]
    public async Task ListWhoseOffsetsStartPastZero()
    {
        // Offset 0, but the offsets start at item 2: rows [2,3], [], [4,5,6].
        var child = new Int32Array.Builder().AppendRange(Enumerable.Range(0, 10)).Build();
        var list = new ListArray(new ArrayData(
            new ListType(new Field("item", Int32Type.Default, true)), 3, 0, 0,
            new[] { ArrowBuffer.Empty, Int32Buffer(2, 4, 4, 7) }, new[] { child.Data }));

        string actual = await RoundTripAsync(LanceVersion.V2_2, w => w.WriteColumnAsync("c", list));

        Assert.Equal("[2,3]|[]|[4,5,6]", actual);
    }

    [Fact]
    public async Task StringWhoseOffsetsStartPastZero()
    {
        var strings = new StringArray(new ArrayData(
            StringType.Default, 2, 0, 0,
            new[] { ArrowBuffer.Empty, Int32Buffer(3, 5, 6), new ArrowBuffer("xyzabc"u8.ToArray()) }));

        string actual = await RoundTripAsync(LanceVersion.V2_2, w => w.WriteColumnAsync("c", strings));

        Assert.Equal("ab|c", actual);
    }

    [Fact]
    public async Task StructWithChildrenLongerThanItsRows()
    {
        // Offset 0, three rows, children of five: only the first three of each are the struct's.
        var type = new StructType(new[]
        {
            new Field("x", Int32Type.Default, true), new Field("y", StringType.Default, true),
        });
        var structArr = new StructArray(new ArrayData(type, 3, 0, 0, new[] { ArrowBuffer.Empty }, new[]
        {
            new Int32Array.Builder().Append(1).AppendNull().Append(3).Append(4).Append(5).Build().Data,
            new StringArray.Builder().Append("a").Append("b").AppendNull().Append("d").Append("e").Build().Data,
        }));

        string actual = await RoundTripAsync(LanceVersion.V2_2, w => w.WriteColumnAsync("c", structArr));

        Assert.Equal("{1,a}|{null,b}|{3,null}", actual);
    }

    [Fact]
    public async Task EmptyMapWhoseEntryChildrenAreLongerThanItsEntries()
    {
        // Zero rows and zero entries, but the key and value children still hold three items each: the
        // check must look past the empty entries struct to see them.
        var map = new MapArray(new ArrayData(
            new MapType(new StructType(new[]
            {
                new Field("key", StringType.Default, nullable: false),
                new Field("value", Int32Type.Default, nullable: true),
            })), 0, 0, 0,
            new[] { ArrowBuffer.Empty, Int32Buffer(0) },
            new[] { EntriesOverLongerChildren() }));

        string actual = await RoundTripAsync(LanceVersion.V2_2, w => w.WriteColumnAsync("c", map));

        Assert.Equal("", actual);
    }

    private static ArrayData EntriesOverLongerChildren() => new(
        new StructType(new[]
        {
            new Field("key", StringType.Default, nullable: false),
            new Field("value", Int32Type.Default, nullable: true),
        }),
        0, 0, 0, new[] { ArrowBuffer.Empty }, new[]
        {
            new StringArray.Builder().Append("a").Append("b").Append("c").Build().Data,
            new Int32Array.Builder().Append(1).Append(2).Append(3).Build().Data,
        });

    [Fact]
    public async Task UnslicedArrayIsWrittenAsIs()
    {
        // The rebase is skipped for an array already at offset 0; it must still round-trip.
        var full = Shapes["struct_list"]();

        string actual = await RoundTripAsync(LanceVersion.V2_2, w => w.WriteColumnAsync("c", full));

        Assert.Equal(RenderArray(full), actual);
    }

    // ---- shapes: each is Rows rows, with nulls every third row (where the type allows) ----

    private static bool IsNullRow(int i) => i % 3 == 1;

    private static readonly Dictionary<string, Func<IArrowArray>> Shapes = new()
    {
        ["int32"] = () => Build(new Int32Array.Builder(), (b, i) => b.Append(i * 10), b => b.AppendNull()),
        ["int64nn"] = () => new Int64Array.Builder().AppendRange(Enumerable.Range(0, Rows).Select(i => (long)i * 7)).Build(),
        ["int8"] = () => Build(new Int8Array.Builder(), (b, i) => b.Append((sbyte)(i - 10)), b => b.AppendNull()),
        ["double"] = () => Build(new DoubleArray.Builder(), (b, i) => b.Append(i + 0.5), b => b.AppendNull()),
        ["date32"] = () => Build(new Date32Array.Builder(), (b, i) => b.Append(new DateTime(2020, 1, 1).AddDays(i)), b => b.AppendNull()),
        ["timestamp"] = () => Build(new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC")),
            (b, i) => b.Append(new DateTimeOffset(2020, 1, 1, 0, 0, i, TimeSpan.Zero)), b => b.AppendNull()),
        ["bool"] = () => Build(new BooleanArray.Builder(), (b, i) => b.Append(i % 4 == 0 || i % 5 == 0), b => b.AppendNull()),
        ["boolnn"] = () => new BooleanArray.Builder().AppendRange(Enumerable.Range(0, Rows).Select(i => i % 3 == 0)).Build(),
        ["string"] = () => Build(new StringArray.Builder(), (b, i) => b.Append(new string((char)('a' + i), i % 4)), b => b.AppendNull()),
        ["binary"] = () => Build(new BinaryArray.Builder(), (b, i) => b.Append(Enumerable.Repeat((byte)i, i % 3 + 1).ToArray().AsSpan()), b => b.AppendNull()),
        ["fsb"] = () => Fsb(),
        ["decimal128"] = () => Build(new Decimal128Array.Builder(new Decimal128Type(10, 2)), (b, i) => b.Append(i * 1.25m), b => b.AppendNull()),
        ["decimal256"] = () => Build(new Decimal256Array.Builder(new Decimal256Type(40, 3)), (b, i) => b.Append(i * -2.5m), b => b.AppendNull()),
        ["fsl"] = () => FixedSizeList(),
        ["list"] = () => IntList(),
        ["list_string"] = () => StringList(),
        ["large_list"] = () => LargeIntList(),
        ["struct"] = () => Struct(),
        ["struct_list"] = () => StructOfList(),
        ["map"] = () => Map(),
    };

    private static IArrowArray Build<TArray, TBuilder>(
        IArrowArrayBuilder<TArray, TBuilder> builder, Action<TBuilder, int> value, Action<TBuilder> appendNull)
        where TArray : IArrowArray
        where TBuilder : IArrowArrayBuilder<TArray>
    {
        for (int i = 0; i < Rows; i++)
        {
            if (IsNullRow(i)) appendNull((TBuilder)builder);
            else value((TBuilder)builder, i);
        }
        return builder.Build(default);
    }

    private static IArrowArray Fsb()
    {
        var values = new byte[Rows * 3];
        for (int i = 0; i < values.Length; i++)
            values[i] = (byte)i;
        return new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
            new FixedSizeBinaryType(3), Rows, -1, 0, new[] { Validity(Rows, IsNullRow), new ArrowBuffer(values) }));
    }

    private static IArrowArray FixedSizeList()
    {
        // Built by hand: the builder puts null items under a null row, and the writer refuses item nulls.
        var child = new Int16Array.Builder()
            .AppendRange(Enumerable.Range(0, Rows * 2).Select(v => (short)(v % 2 == 0 ? v : -v))).Build();
        return new FixedSizeListArray(new ArrayData(
            new FixedSizeListType(new Field("item", Int16Type.Default, true), 2), Rows, -1, 0,
            new[] { Validity(Rows, IsNullRow) }, new[] { child.Data }));
    }

    private static IArrowArray IntList()
    {
        var builder = new ListArray.Builder(Int32Type.Default);
        var values = (Int32Array.Builder)builder.ValueBuilder;
        for (int i = 0; i < Rows; i++)
        {
            if (IsNullRow(i)) { builder.AppendNull(); continue; }
            builder.Append();
            for (int k = 0; k < i % 4; k++)
            {
                if ((i + k) % 5 == 0) values.AppendNull(); else values.Append(i * 100 + k);
            }
        }
        return builder.Build();
    }

    private static IArrowArray StringList()
    {
        var builder = new ListArray.Builder(StringType.Default);
        var values = (StringArray.Builder)builder.ValueBuilder;
        for (int i = 0; i < Rows; i++)
        {
            if (IsNullRow(i)) { builder.AppendNull(); continue; }
            builder.Append();
            for (int k = 0; k < i % 3; k++)
            {
                if (k == 1 && i % 2 == 0) values.AppendNull(); else values.Append($"{i}.{k}");
            }
        }
        return builder.Build();
    }

    private static IArrowArray LargeIntList()
    {
        var lengths = Enumerable.Range(0, Rows).Select(i => IsNullRow(i) ? 0 : i % 3 + 1).ToArray();
        var child = new Int64Array.Builder().AppendRange(Enumerable.Range(0, lengths.Sum()).Select(v => (long)v)).Build();
        var offsets = new long[Rows + 1];
        for (int i = 0; i < Rows; i++)
            offsets[i + 1] = offsets[i] + lengths[i];
        return new LargeListArray(new ArrayData(
            new LargeListType(new Field("item", Int64Type.Default, true)), Rows, -1, 0,
            new[] { Validity(Rows, IsNullRow), new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray()) },
            new[] { child.Data }));
    }

    private static StructType XyType() => new(new[]
    {
        new Field("x", Int32Type.Default, true), new Field("y", StringType.Default, true),
    });

    private static StructArray XyStruct(int rows, Func<int, bool> isNull)
    {
        var x = new Int32Array.Builder();
        var y = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (i % 4 == 2) x.AppendNull(); else x.Append(i);
            if (i % 5 == 3) y.AppendNull(); else y.Append($"s{i}");
        }
        return new StructArray(XyType(), rows, new IArrowArray[] { x.Build(), y.Build() },
            Validity(rows, isNull), -1);
    }

    private static IArrowArray Struct() => XyStruct(Rows, IsNullRow);

    private static IArrowArray StructOfList()
    {
        var list = (ListArray)IntList();
        var type = new StructType(new[] { new Field("q", list.Data.DataType, true) });
        return new StructArray(type, Rows, new IArrowArray[] { list }, Validity(Rows, i => i % 7 == 6), -1);
    }

    private static IArrowArray Map()
    {
        var lengths = Enumerable.Range(0, Rows).Select(i => IsNullRow(i) ? 0 : i % 3).ToArray();
        int items = lengths.Sum();
        var keys = new StringArray.Builder();
        var values = new Int32Array.Builder();
        for (int k = 0; k < items; k++)
        {
            keys.Append($"k{k}");
            if (k % 4 == 1) values.AppendNull(); else values.Append(k);
        }
        var entriesType = new StructType(new[]
        {
            new Field("key", StringType.Default, nullable: false),
            new Field("value", Int32Type.Default, nullable: true),
        });
        var entries = new ArrayData(entriesType, items, 0, 0, new[] { ArrowBuffer.Empty },
            new[] { keys.Build().Data, values.Build().Data });
        var offsets = new int[Rows + 1];
        for (int i = 0; i < Rows; i++)
            offsets[i + 1] = offsets[i] + lengths[i];
        return new MapArray(new ArrayData(
            new MapType(entriesType), Rows, -1, 0,
            new[] { Validity(Rows, IsNullRow), Int32Buffer(offsets) }, new[] { entries }));
    }

    private static ArrowBuffer Validity(int rows, Func<int, bool> isNull)
    {
        var bits = new byte[(rows + 7) / 8];
        for (int i = 0; i < rows; i++)
        {
            if (!isNull(i)) bits[i >> 3] |= (byte)(1 << (i & 7));
        }
        return new ArrowBuffer(bits);
    }

    private static ArrowBuffer Int32Buffer(params int[] values) =>
        new(MemoryMarshal.AsBytes(values.AsSpan()).ToArray());

    // ---- round trip + render ----

    private static LanceVersion Version(string v) => v == "2.1" ? LanceVersion.V2_1 : LanceVersion.V2_2;

    private static async Task<string> RoundTripAsync(LanceVersion version, Func<LanceFileWriter, Task> write)
    {
        string path = Path.Combine(Path.GetTempPath(), $"ew-lance-sliced-{Guid.NewGuid():N}.lance");
        try
        {
            await using (var w = await LanceFileWriter.CreateAsync(path, version: version))
            {
                await write(w);
                await w.FinishAsync();
            }
            using var reader = await LanceFileReader.OpenAsync(path);
            return RenderArray(await reader.ReadColumnAsync(0));
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    private static string RenderArray(IArrowArray array)
    {
        var sb = new StringBuilder();
        for (int row = 0; row < array.Length; row++)
        {
            if (row > 0) sb.Append('|');
            Render(sb, array, row);
        }
        return sb.ToString();
    }

    private static void Render(StringBuilder sb, IArrowArray array, int index)
    {
        if (array.IsNull(index)) { sb.Append("null"); return; }
        switch (array)
        {
            case BooleanArray a: sb.Append(a.GetValue(index)!.Value ? "true" : "false"); break;
            case Int8Array a: sb.Append(a.GetValue(index)); break;
            case Int16Array a: sb.Append(a.GetValue(index)); break;
            case Int32Array a: sb.Append(a.GetValue(index)); break;
            case Int64Array a: sb.Append(a.GetValue(index)); break;
            case DoubleArray a: sb.Append(a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture)); break;
            case TimestampArray a: sb.Append(a.Values[index]); break;
            case Date32Array a: sb.Append(a.Values[index]); break;
            case Decimal128Array a: sb.Append(a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture)); break;
            case Decimal256Array a: sb.Append(a.GetString(index)); break;
            case StringArray a: sb.Append(a.GetString(index)); break;
            case BinaryArray a: sb.Append(Hex(a.GetBytes(index))); break;
            case Apache.Arrow.Arrays.FixedSizeBinaryArray a: sb.Append(Hex(a.GetBytes(index))); break;
            case StructArray a:
                sb.Append('{');
                for (int f = 0; f < a.Fields.Count; f++)
                {
                    if (f > 0) sb.Append(',');
                    Render(sb, a.Fields[f], index);
                }
                sb.Append('}');
                break;
            case ListArray a: RenderItems(sb, a.GetSlicedValues(index)); break;
            case LargeListArray a: RenderItems(sb, a.GetSlicedValues(index)); break;
            case FixedSizeListArray a: RenderItems(sb, a.GetSlicedValues(index)); break;
            default:
                throw new NotSupportedException($"No rendering for {array.GetType().Name}.");
        }
    }

    private static void RenderItems(StringBuilder sb, IArrowArray values)
    {
        sb.Append('[');
        for (int v = 0; v < values.Length; v++)
        {
            if (v > 0) sb.Append(',');
            Render(sb, values, v);
        }
        sb.Append(']');
    }

    private static string Hex(ReadOnlySpan<byte> bytes)
    {
        var sb = new StringBuilder(bytes.Length * 2);
        foreach (byte b in bytes) sb.Append(b.ToString("X2", CultureInfo.InvariantCulture));
        return sb.ToString();
    }
}
