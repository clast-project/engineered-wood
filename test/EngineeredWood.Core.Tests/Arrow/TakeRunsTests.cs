// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;

namespace EngineeredWood.Core.Tests.Arrow;

/// <summary>
/// <see cref="ArrowCompute.TakeRuns"/> (#1193) against the gather by index it stands in for: for every layout the gather
/// handles, sliced or not, with and without nulls, over runs that start and end on and off word and byte boundaries,
/// the two give the same values, the same nulls and the same type.
/// </summary>
public class TakeRunsTests
{
    private const int Rows = 200;

    /// <summary>The sources, each <see cref="Rows"/> rows long before it is sliced.</summary>
    public static TheoryData<string> Sources() => [.. SourceFactories.Keys];

    private static readonly Dictionary<string, Func<IArrowArray>> SourceFactories = new()
    {
        ["int32-nulls"] = () => Int32s(withNulls: true),
        ["int64"] = () => Fixed(Int64Type.Default, i => BitConverter.GetBytes((long)i * 1_000_003), withNulls: false),
        ["decimal128-nulls"] = () => Fixed(new Decimal128Type(38, 4), i => Bytes(16, i), withNulls: true),
        ["fixed-binary-3"] = () => Fixed(new FixedSizeBinaryType(3), i => Bytes(3, i), withNulls: true),
        ["timestamp-tz"] = () => Fixed(new TimestampType(TimeUnit.Microsecond, "UTC"), i => BitConverter.GetBytes((long)i << 20), withNulls: true),
        ["boolean-nulls"] = () => RawArrays.Boolean(Bools(i => i % 3 == 0), Valid(true)),
        ["boolean"] = () => RawArrays.Boolean(Bools(i => i % 7 < 3)),
        ["string-nulls"] = () => RawArrays.VarBinary(StringType.Default, Strings(), large: false, Valid(true)),
        ["binary"] = () => RawArrays.VarBinary(BinaryType.Default, Strings(), large: false),
        ["large-string-nulls"] = () => RawArrays.VarBinary(LargeStringType.Default, Strings(), large: true, Valid(true)),
        ["string-view-nulls"] = () => RawArrays.VarBinaryView(StringViewType.Default, Strings(), Valid(true)),
        ["binary-view"] = () => RawArrays.VarBinaryView(BinaryViewType.Default, Strings()),
        ["struct-nulls"] = () => Struct(withNulls: true),
        ["struct-of-sliced-children"] = StructOfSlicedChildren,
        ["list-nulls"] = () => List(large: false, withNulls: true),
        ["large-list-nulls"] = () => List(large: true, withNulls: true),
        ["list-nulls-spanning-children"] = () => List(large: false, withNulls: true, nullsSpan: true),
        ["large-list-nulls-spanning-children"] = () => List(large: true, withNulls: true, nullsSpan: true),
        ["list-of-struct-of-list"] = ListOfStructOfList,
        ["map"] = Map,
        ["fixed-size-list-nulls"] = FixedSizeList,
        ["dictionary"] = Dictionary,
        ["extension"] = () => new MoneyType().CreateArray(Int64s(withNulls: true)),
        ["null"] = () => new NullArray(Rows),
        ["run-end-encoded"] = RunEndEncoded,
    };

    /// <summary>Run shapes, over an array of <c>length</c> rows.</summary>
    private static IEnumerable<(string Name, (int Start, int Length)[] Runs)> Shapes(int length)
    {
        yield return ("all", [(0, length)]);
        yield return ("none", []);
        yield return ("first row", [(0, 1)]);
        yield return ("last row", [(length - 1, 1)]);
        foreach (int hole in new[] { 0, 1, 7, 8, 63, 64, 65, length - 1 })
            yield return ($"hole at {hole}", [(0, hole), (hole + 1, length - hole - 1)]);
        yield return ("every other row", [.. Enumerable.Range(0, length / 2).Select(i => (2 * i, 1))]);
        yield return ("runs across words", [(3, 70), (75, 40), (120, length - 120)]);
        yield return ("empty runs", [(5, 0), (6, 9), (length, 0), (20, 0), (30, 1)]);
        yield return ("out of order and repeated", [(100, 12), (0, 5), (100, 12), (30, 70)]);
        var random = new Random(1193);
        var runs = new List<(int, int)>();
        for (int at = random.Next(3); at < length; at += 1 + random.Next(4))
        {
            int n = Math.Min(1 + random.Next(20), length - at);
            runs.Add((at, n));
            at += n;
        }
        yield return ("random", [.. runs]);
    }

    [Theory]
    [MemberData(nameof(Sources))]
    public void MatchesTheGatherByIndex(string source)
    {
        var full = SourceFactories[source]();
        foreach (int offset in new[] { 0, 1, 3, 64, 67 })
        {
            int length = Rows - offset - 5;
            var array = offset == 0 ? full : ArrowArrayFactory.BuildArray(full.Data.Slice(offset, length));
            foreach (var (shape, runs) in Shapes(array.Length))
            {
                int[] starts = [.. runs.Select(r => r.Start)];
                int[] lengths = [.. runs.Select(r => r.Length)];
                int[] indices = [.. runs.SelectMany(r => Enumerable.Range(r.Start, r.Length))];

                var expected = ArrowCompute.Take(array, indices);
                var actual = ArrowCompute.TakeRuns(array, starts, lengths);
                string where = $"{source} at offset {offset}, {shape}";
                Assert.True(actual.Data.Offset == 0, where);
                AssertSame(expected, actual, where);
            }
        }
    }

    [Theory]
    [MemberData(nameof(Sources))]
    public void SharesWithTheSourceOnlyWhatTheGatherShares(string source)
    {
        var array = SourceFactories[source]();
        var shared = new HashSet<ReadOnlyMemory<byte>>();
        Collect(array.Data, shared);
        var taken = ArrowCompute.TakeRuns(array, [0, 50], [20, 30]);
        int[] indices = [.. Enumerable.Range(0, 20), .. Enumerable.Range(50, 30)];
        var gathered = ArrowCompute.Take(array, indices);

        var takenShares = new HashSet<ReadOnlyMemory<byte>>();
        Collect(taken.Data, takenShares);
        takenShares.IntersectWith(shared);
        var gatheredShares = new HashSet<ReadOnlyMemory<byte>>();
        Collect(gathered.Data, gatheredShares);
        gatheredShares.IntersectWith(shared);
        Assert.Equal(gatheredShares, takenShares);
    }

    [Fact]
    public void ARunOutsideTheArrayIsRefused()
    {
        var array = Int32s(withNulls: false);
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowCompute.TakeRuns(array, [Rows - 3], [4]));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowCompute.TakeRuns(array, [-1], [1]));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowCompute.TakeRuns(array, [3], [-1]));
        Assert.Throws<ArgumentException>(() => ArrowCompute.TakeRuns(array, [1, 2], [1]));

        var sliced = ArrowArrayFactory.BuildArray(array.Data.Slice(10, 20));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowCompute.TakeRuns(sliced, [15], [6]));
        Assert.Equal(6, ArrowCompute.TakeRuns(sliced, [14], [6]).Length);
    }

    [Fact]
    public void AFixedWidthSlotUnderANullIsZeroedAsTheGatherLeavesIt()
    {
        // Values in every slot, nulls included: the copy carries the slot over and must clear it.
        var array = Fixed(Int64Type.Default, i => BitConverter.GetBytes(-1L - i), withNulls: true);
        var taken = ArrowCompute.TakeRuns(array, [0], [Rows]);
        for (int i = 0; i < Rows; i++)
        {
            if (taken.IsNull(i))
                Assert.Equal(new byte[8], RawArrays.Slot(taken, i, 8));
        }
    }

    [Fact]
    public void ABooleanValueUnderANullIsCleared()
    {
        var array = RawArrays.Boolean(Bools(_ => true), Valid(true));
        var taken = ArrowCompute.TakeRuns(array, [1], [Rows - 1]);
        var values = taken.Data.Buffers[1].Span;
        for (int i = 0; i < taken.Length; i++)
            Assert.Equal(!taken.IsNull(i), (values[i >> 3] & (1 << (i & 7))) != 0);
    }

    /// <summary>
    /// A null list row takes no children, as in the gather, even where its offsets span some (#1207 review): the copy
    /// holds only children some row can reach, which a reader of the values (a promotion, say) may then check.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ANullListRowTakesNoChildrenAsInTheGather(bool large)
    {
        var full = List(large, withNulls: true, nullsSpan: true);
        foreach (int offset in new[] { 0, 3 })
        {
            var array = offset == 0 ? full : ArrowArrayFactory.BuildArray(full.Data.Slice(offset, Rows - offset - 5));
            foreach (var (shape, runs) in Shapes(array.Length))
            {
                int[] indices = [.. runs.SelectMany(r => Enumerable.Range(r.Start, r.Length))];
                var expected = ArrowCompute.Take(array, indices);
                var actual = ArrowCompute.TakeRuns(array, [.. runs.Select(r => r.Start)], [.. runs.Select(r => r.Length)]);
                string where = $"offset {offset}, {shape}";
                Assert.True(expected.Data.Buffers[1].Span.SequenceEqual(actual.Data.Buffers[1].Span), where);
                Assert.Equal(expected.Data.Children[0].Length, actual.Data.Children[0].Length);
            }
        }
    }

    [Fact]
    public void NoNullInTheRunsLeavesNoBitmap()
    {
        var array = Int32s(withNulls: true); // null where i % 5 == 2
        var taken = ArrowCompute.TakeRuns(array, [3, 8], [4, 4]);
        Assert.Equal(0, taken.NullCount);
        Assert.True(taken.Data.Buffers[0].IsEmpty);
    }

    // ------------------------------------------------------------------ comparison

    private static void AssertSame(IArrowArray expected, IArrowArray actual, string where)
    {
        Assert.True(expected.Data.DataType.TypeId == actual.Data.DataType.TypeId, where);
        Assert.Equal(expected.Data.DataType.ToString(), actual.Data.DataType.ToString());
        Assert.True(expected.Length == actual.Length, $"{where}: {expected.Length} rows, not {actual.Length}");
        Assert.True(expected.NullCount == actual.NullCount, $"{where}: {expected.NullCount} nulls, not {actual.NullCount}");
        for (int i = 0; i < expected.Length; i++)
            Assert.True(expected.IsNull(i) == actual.IsNull(i), $"{where}: row {i}'s null");

        switch (expected)
        {
            case ExtensionArray e:
                AssertSame(e.Storage, ((ExtensionArray)actual).Storage, where);
                return;
            case NullArray:
                return;
            case DictionaryArray e:
                Assert.Same(e.Dictionary, ((DictionaryArray)actual).Dictionary);
                AssertSame(e.Indices, ((DictionaryArray)actual).Indices, where);
                return;
            case BooleanArray e:
                for (int i = 0; i < e.Length; i++)
                    Assert.True(e.GetValue(i) == ((BooleanArray)actual).GetValue(i), $"{where}: row {i}");
                return;
            case BinaryArray e:
                EachValid(e, i => Assert.Equal(e.GetBytes(i).ToArray(), ((BinaryArray)actual).GetBytes(i).ToArray()));
                AssertOffsetsStartAtZero(actual, where);
                return;
            case LargeBinaryArray e:
                EachValid(e, i => Assert.Equal(e.GetBytes(i).ToArray(), ((LargeBinaryArray)actual).GetBytes(i).ToArray()));
                return;
            case BinaryViewArray e:
                EachValid(e, i => Assert.Equal(e.GetBytes(i).ToArray(), ((BinaryViewArray)actual).GetBytes(i).ToArray()));
                AssertZeroUnderNulls(actual, 16, where);
                return;
            case StructArray e:
                for (int f = 0; f < e.Fields.Count; f++)
                    AssertSame(e.Fields[f], ((StructArray)actual).Fields[f], $"{where}, field {f}");
                return;
            case ListArray e: // and MapArray
                EachValid(e, i => AssertSame(e.GetSlicedValues(i), ((ListArray)actual).GetSlicedValues(i), $"{where}, row {i}"));
                AssertOffsetsStartAtZero(actual, where);
                return;
            case LargeListArray e:
                EachValid(e, i => AssertSame(e.GetSlicedValues(i), ((LargeListArray)actual).GetSlicedValues(i), $"{where}, row {i}"));
                return;
            case FixedSizeListArray e:
                Assert.Equal(e.Values.Length, ((FixedSizeListArray)actual).Values.Length);
                EachValid(e, i => AssertSame(e.GetSlicedValues(i), ((FixedSizeListArray)actual).GetSlicedValues(i), $"{where}, row {i}"));
                return;
            case RunEndEncodedArray e:
                var a = (RunEndEncodedArray)actual;
                for (int i = 0; i < e.Length; i++)
                    Assert.Equal(e.FindPhysicalIndex(i) >= 0, a.FindPhysicalIndex(i) >= 0);
                AssertSame(e.Values, a.Values, where);
                AssertSame(e.RunEnds, a.RunEnds, where);
                return;
        }

        int width = ((FixedWidthType)expected.Data.DataType).BitWidth / 8;
        EachValid(expected, i => Assert.Equal(RawArrays.Slot(expected, i, width), RawArrays.Slot(actual, i, width)));
        AssertZeroUnderNulls(actual, width, where);
    }

    private static void EachValid(IArrowArray array, Action<int> check)
    {
        for (int i = 0; i < array.Length; i++)
        {
            if (!array.IsNull(i))
                check(i);
        }
    }

    private static void AssertZeroUnderNulls(IArrowArray array, int width, string where)
    {
        for (int i = 0; i < array.Length; i++)
        {
            if (array.IsNull(i))
                Assert.True(RawArrays.Slot(array, i, width).All(b => b == 0), $"{where}: row {i}'s slot under its null");
        }
    }

    private static void AssertOffsetsStartAtZero(IArrowArray array, string where) =>
        Assert.True(MemoryMarshal.Cast<byte, int>(array.Data.Buffers[1].Span)[0] == 0, $"{where}: first offset");

    private static void Collect(ArrayData data, HashSet<ReadOnlyMemory<byte>> into)
    {
        foreach (var buffer in data.Buffers ?? [])
        {
            if (!buffer.IsEmpty)
                into.Add(buffer.Memory);
        }
        foreach (var child in data.Children ?? [])
            Collect(child, into);
        if (data.Dictionary is { } dictionary)
            Collect(dictionary, into);
    }

    // ------------------------------------------------------------------ sources

    private static bool[] Valid(bool withNulls) => [.. Enumerable.Range(0, Rows).Select(i => !withNulls || i % 5 != 2)];

    private static bool[] Bools(Func<int, bool> value) => [.. Enumerable.Range(0, Rows).Select(value)];

    private static byte[] Bytes(int width, int i) => [.. Enumerable.Range(0, width).Select(b => (byte)(i * 31 + b * 7 + 1))];

    private static string[] Strings() =>
        [.. Enumerable.Range(0, Rows).Select(i => i % 4 == 0 ? "" : i % 4 == 1 ? $"v{i}" : $"a longer value, {i * 17}, spilled")];

    private static IArrowArray Fixed(IArrowType type, Func<int, byte[]> value, bool withNulls)
    {
        var first = value(0);
        var bytes = new byte[Rows * first.Length];
        for (int i = 0; i < Rows; i++)
            value(i).CopyTo(bytes, i * first.Length);
        return RawArrays.Fixed(type, first.Length, bytes, withNulls ? Valid(true) : null);
    }

    private static IArrowArray Int32s(bool withNulls) =>
        RawArrays.Fixed(Int32Type.Default, [.. Enumerable.Range(0, Rows).Select(i => i * 3 + 1)], withNulls ? Valid(true) : null);

    private static IArrowArray Int64s(bool withNulls) =>
        RawArrays.Fixed(Int64Type.Default, [.. Enumerable.Range(0, Rows).Select(i => (long)i * 11)], withNulls ? Valid(true) : null);

    private static StructType PairType => new(
    [
        new Field("a", Int32Type.Default, true),
        new Field("b", StringType.Default, true),
    ]);

    private static IArrowArray Struct(bool withNulls) =>
        RawArrays.Struct(
            PairType, Rows,
            [Int32s(withNulls: true), RawArrays.VarBinary(StringType.Default, Strings(), large: false)],
            withNulls ? [.. Enumerable.Range(0, Rows).Select(i => i % 7 != 3)] : null);

    // A struct whose children are themselves slices, at offsets of their own.
    private static IArrowArray StructOfSlicedChildren()
    {
        var ints = ArrowArrayFactory.BuildArray(
            RawArrays.Fixed(Int32Type.Default, [.. Enumerable.Range(0, Rows + 9).Select(i => i)], [.. Enumerable.Range(0, Rows + 9).Select(i => i % 6 != 0)]).Data.Slice(9, Rows));
        var strings = ArrowArrayFactory.BuildArray(
            RawArrays.VarBinary(StringType.Default, [.. Strings(), "x", "y", "z"], large: false).Data.Slice(3, Rows));
        return RawArrays.Struct(PairType, Rows, [ints, strings]);
    }

    // Row i holds i % 4 items; nulls where i % 5 == 2 (holding none).
    // nullsSpan: a null row's offsets span children too, which Arrow allows and nothing reads.
    private static IArrowArray List(bool large, bool withNulls, bool nullsSpan = false)
    {
        var valid = Valid(withNulls);
        var offsets = new long[Rows + 1];
        for (int i = 0; i < Rows; i++)
            offsets[i + 1] = offsets[i] + (valid[i] || nullsSpan ? i % 4 : 0);
        var child = RawArrays.Fixed(
            Int32Type.Default, [.. Enumerable.Range(0, (int)offsets[Rows]).Select(i => i * 5)],
            [.. Enumerable.Range(0, (int)offsets[Rows]).Select(i => i % 9 != 4)]);
        var field = new Field("item", Int32Type.Default, true);
        return large
            ? RawArrays.LargeList(new LargeListType(field), offsets, child, valid)
            : RawArrays.List(new ListType(field), [.. offsets.Select(o => (int)o)], child, valid);
    }

    // list<struct<n: int, items: list<int>>>, every level with nulls.
    private static IArrowArray ListOfStructOfList()
    {
        var outerValid = Enumerable.Range(0, Rows).Select(i => i % 11 != 5).ToArray();
        var outerOffsets = new int[Rows + 1];
        for (int i = 0; i < Rows; i++)
            outerOffsets[i + 1] = outerOffsets[i] + (outerValid[i] ? i % 3 : 0);
        int entries = outerOffsets[Rows];

        var listValid = Enumerable.Range(0, entries).Select(j => j % 6 != 2).ToArray();
        var listOffsets = new int[entries + 1];
        for (int j = 0; j < entries; j++)
            listOffsets[j + 1] = listOffsets[j] + (listValid[j] ? j % 3 : 0);
        var items = RawArrays.Fixed(Int32Type.Default, [.. Enumerable.Range(0, listOffsets[entries]).Select(k => k * 7)]);
        var inner = new ListType(new Field("item", Int32Type.Default, true));
        var lists = RawArrays.List(inner, listOffsets, items, listValid);
        var ns = RawArrays.Fixed(
            Int32Type.Default, [.. Enumerable.Range(0, entries).Select(j => j * 10)],
            [.. Enumerable.Range(0, entries).Select(j => j % 4 != 1)]);
        var structType = new StructType([new Field("n", Int32Type.Default, true), new Field("items", inner, true)]);
        var structs = RawArrays.Struct(
            structType, entries, [ns, lists], [.. Enumerable.Range(0, entries).Select(j => j % 10 != 7)]);
        return RawArrays.List(new ListType(new Field("item", structType, true)), outerOffsets, structs, outerValid);
    }

    private static IArrowArray Map()
    {
        var builder = new MapArray.Builder(new MapType(StringType.Default, Int32Type.Default, keySorted: false));
        var keys = (StringArray.Builder)builder.KeyBuilder;
        var values = (Int32Array.Builder)builder.ValueBuilder;
        for (int i = 0; i < Rows; i++)
        {
            if (i % 9 == 4)
            {
                builder.AppendNull();
                continue;
            }

            builder.Append();
            for (int k = 0; k < i % 3; k++)
            {
                keys.Append($"k{k}");
                if ((i + k) % 5 == 0) values.AppendNull(); else values.Append(i * 100 + k);
            }
        }

        return builder.Build();
    }

    private static IArrowArray FixedSizeList()
    {
        var child = RawArrays.Fixed(
            Int32Type.Default, [.. Enumerable.Range(0, Rows * 3).Select(i => i)],
            [.. Enumerable.Range(0, Rows * 3).Select(i => i % 8 != 5)]);
        return RawArrays.FixedSizeList(
            new FixedSizeListType(new Field("item", Int32Type.Default, true), 3), Rows, child, Valid(true));
    }

    private static IArrowArray Dictionary()
    {
        var dictionary = RawArrays.VarBinary(StringType.Default, ["zero", "one", "two", "three"], large: false);
        var indices = RawArrays.Fixed(Int32Type.Default, [.. Enumerable.Range(0, Rows).Select(i => i % 4)], Valid(true));
        return new DictionaryArray(new DictionaryType(Int32Type.Default, StringType.Default, false), indices, dictionary);
    }

    private static IArrowArray RunEndEncoded()
    {
        var values = new StringArray.Builder();
        var ends = new Int32Array.Builder();
        int end = 0;
        for (int run = 0; end < Rows; run++)
        {
            if (run % 4 == 3) values.AppendNull(); else values.Append($"r{run}");
            end = Math.Min(Rows, end + 1 + run % 7);
            ends.Append(end);
        }

        return new RunEndEncodedArray(ends.Build(), values.Build());
    }
}
