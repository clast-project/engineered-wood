// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Memory;
using EngineeredWood.Iceberg.Data;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// #1057 part 3: the typed equality-delete sets of single-field groups delete exactly the rows the byte-key sets (the
/// oracle) delete, and the rows Iceberg Java's <c>StructLikeSet</c> would: a null equals a null, any NaN equals any NaN,
/// <c>-0.0</c> is not <c>0.0</c>, an empty string is not a null, and bytes compare whole.
/// </summary>
public class EqualityDeleteSetTests
{
    private static readonly double OtherNaN = BitConverter.Int64BitsToDouble(unchecked((long)0xFFF8000000000001));

    public static TheoryData<string> Cases() => new(CaseList.Keys);

    /// <summary>Each case: the field's type, the delete column, the probed column, and which probed rows are deleted.</summary>
    private static readonly Dictionary<string, (IcebergType Type, Func<IArrowArray> Deletes, Func<IArrowArray> Probes, bool[] Deleted)> CaseList = new()
    {
        ["boolean"] = (IcebergType.Boolean,
            () => new BooleanArray.Builder().Append(true).AppendNull().Build(),
            () => new BooleanArray.Builder().Append(true).Append(false).AppendNull().Append(true).Build(),
            [true, false, true, true]),
        ["boolean false only"] = (IcebergType.Boolean,
            () => new BooleanArray.Builder().Append(false).Build(),
            () => new BooleanArray.Builder().Append(true).Append(false).AppendNull().Build(),
            [false, true, false]),
        ["int"] = (IcebergType.Int,
            () => Ints(5, -1, int.MinValue),
            () => Ints(5, 6, -1, null, int.MinValue, int.MaxValue, 0),
            [true, false, true, false, true, false, false]),
        ["int with a null delete"] = (IcebergType.Int,
            () => Ints(null, 3),
            () => Ints(null, 3, 0),
            [true, true, false]),
        ["date"] = (IcebergType.Date,
            () => Raw(A.Date32Type.Default, 4, [Le(19000), null]),
            () => Raw(A.Date32Type.Default, 4, [Le(19000), Le(19001), null]),
            [true, false, true]),
        ["long"] = (IcebergType.Long,
            () => Longs(1L << 40, -7, long.MinValue),
            () => Longs(1L << 40, (1L << 40) + 1, -7, 7, null, long.MinValue, 0),
            [true, false, true, false, false, true, false]),
        ["timestamp"] = (IcebergType.Timestamp,
            () => Raw(new A.TimestampType(A.TimeUnit.Microsecond, (string?)null), 8, [Le(1_700_000_000_000_000L)]),
            () => Raw(new A.TimestampType(A.TimeUnit.Microsecond, (string?)null), 8, [Le(1_700_000_000_000_000L), Le(1_700_000_000_000_001L), null]),
            [true, false, false]),
        ["time"] = (IcebergType.Time,
            () => Raw(new A.Time64Type(A.TimeUnit.Microsecond), 8, [Le(3_600_000_000L)]),
            () => Raw(new A.Time64Type(A.TimeUnit.Microsecond), 8, [Le(3_600_000_000L), Le(0L)]),
            [true, false]),
        ["double"] = (IcebergType.Double,
            () => Doubles(BitConverter.Int64BitsToDouble(0x7FF0000000000ABC), 0.0, 1.5, double.PositiveInfinity),
            () => Doubles(OtherNaN, -0.0, 0.0, 1.5, 1.5000000000000002, null, double.NegativeInfinity, double.PositiveInfinity, -double.NaN),
            [true, false, true, true, false, false, false, true, true]),
        ["double -0.0"] = (IcebergType.Double,
            () => Doubles(-0.0, null),
            () => Doubles(0.0, -0.0, null),
            [false, true, true]),
        ["float"] = (IcebergType.Float,
            () => Floats(Single(0x7FC00005), -0.0f, 0.1f),
            () => Floats(Single(unchecked((int)0xFFC00001)), 0.0f, -0.0f, 0.1f, null, 0.2f, float.NaN),
            [true, false, true, true, false, false, true]),
        ["string"] = (IcebergType.String,
            () => Strings("", "ab", "été", null),
            () => Strings("", null, "a", "ab", "abc", "été", "ete", "b"),
            [true, true, false, true, false, true, false, false]),
        ["string empty is not null"] = (IcebergType.String,
            () => Strings(""),
            () => Strings(null, "", " "),
            [false, true, false]),
        ["string null is not empty"] = (IcebergType.String,
            () => Strings((string?)null),
            () => Strings(null, ""),
            [true, false]),
        ["string duplicates"] = (IcebergType.String,
            () => Strings("a", null, "a", null, "b", "a"),
            () => Strings("a", "b", null, "c"),
            [true, true, true, false]),
        ["long duplicates"] = (IcebergType.Long,
            () => Longs(3, null, 3, null),
            () => Longs(3, 4, null),
            [true, false, true]),
        ["binary"] = (IcebergType.Binary,
            () => Binaries([0, 1], [], [0]),
            () => Binaries([0, 1], [0, 1, 0], [], [0], [1], null),
            [true, false, true, true, false, false]),
        ["fixed"] = (new FixedType(3),
            () => Fixed(3, [1, 2, 3], null),
            () => Fixed(3, [1, 2, 3], [1, 2, 4], [3, 2, 1], null),
            [true, false, false, true]),
        ["uuid"] = (IcebergType.Uuid,
            () => Fixed(16, Enumerable.Range(0, 16).Select(i => (byte)i).ToArray()),
            () => Fixed(16, Enumerable.Range(0, 16).Select(i => (byte)i).ToArray(), Enumerable.Range(0, 16).Select(i => (byte)(15 - i)).ToArray(), null),
            [true, false, false]),
        ["decimal"] = (new DecimalType(10, 2),
            () => Decimals(10, 2, 1.25m, -3.00m, null),
            () => Decimals(10, 2, 1.25m, 1.26m, -3.00m, 3.00m, null, 0m),
            [true, false, true, false, true, false]),
    };

    /// <summary>The typed set deletes the rows listed, and the byte-key oracle deletes the same rows.</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void ATypedSetDeletesWhatTheOracleDeletes(string name)
    {
        var (type, deletes, probes, expected) = CaseList[name];
        var typed = Build(type, typed: true, deletes());
        Assert.IsNotType<KeyDeleteSet>(typed);
        var oracle = Build(type, typed: false, deletes());
        Assert.IsType<KeyDeleteSet>(oracle);

        Assert.Equal(expected, Deleted(oracle, probes()));
        Assert.Equal(expected, Deleted(typed, probes()));
        Assert.Equal(oracle.Count, typed.Count);
    }

    /// <summary>
    /// The byte values compare whole when their hashes are equal: with every value hashed alike, every probe compares
    /// bytes, and a prefix, an extension or a reordering of a member is no member.
    /// </summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void ByteValuesCompareWholeWhenTheirHashesCollide(string name)
    {
        var (type, deletes, probes, expected) = CaseList[name];
        if (BytesDeleteSet.WidthOf(type) is not { } width)
            return;
        var set = new BytesDeleteSet(width, collideAll: true);
        var column = deletes();
        set.Add([column], column.Length);
        set.Seal();
        Assert.Equal(expected, Deleted(set, probes()));
        Assert.Equal(Build(type, typed: false, deletes()).Count, set.Count);
    }

    /// <summary>
    /// A set of byte values fills one segment after another (so that it may hold more than one array can): with segments
    /// of two values or three bytes, a set holds and finds each value once, whichever segment it is in, and so does a
    /// union of such sets.
    /// </summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void ASegmentedSetDeletesWhatTheOracleDeletes(string name)
    {
        var (type, deletes, probes, expected) = CaseList[name];
        if (BytesDeleteSet.WidthOf(type) is not { } width)
            return;
        int oracleCount = Build(type, typed: false, deletes()).Count;
        foreach (var (bytes, values) in new[] { (int.MaxValue, 2), (3, int.MaxValue), (1, 1) })
        {
            var column = deletes();
            var set = new BytesDeleteSet(width, collideAll: false, bytes, values);
            set.Add([column], column.Length);
            set.Add([column], column.Length); // every value again: each is found in its segment and not added
            set.Seal();
            Assert.Equal(expected, Deleted(set, probes()));
            Assert.Equal(oracleCount, set.Count);
            int distinct = oracleCount - (column.NullCount > 0 ? 1 : 0);
            if (values == 2)
                Assert.Equal(Math.Max(1, (distinct + 1) / 2), set.SegmentCount);
            else if (values == 1)
                Assert.Equal(Math.Max(1, distinct), set.SegmentCount);

            var union = new BytesDeleteSet(width, collideAll: false, bytes, values);
            union.UnionWith(set);
            union.UnionWith(set);
            union.Seal();
            Assert.Equal(expected, Deleted(union, probes()));
            Assert.Equal(oracleCount, union.Count);
            Assert.Equal(set.SegmentCount, union.SegmentCount);
            Assert.Equal(set.EstimatedBytes, union.EstimatedBytes);
        }
    }

    /// <summary>Many string values in many segments agree with the oracle row for row; each segment is charged for.</summary>
    [Fact]
    public void ManySegmentsAgreeWithTheOracle()
    {
        const int count = 1 << 14;
        var members = Strings(Enumerable.Range(0, count).Select(i => "m" + i.ToString("x", System.Globalization.CultureInfo.InvariantCulture)).ToArray());
        var others = Strings(Enumerable.Range(0, 2 * count).Select(i => (i % 2 == 0 ? "m" : "o") + (i / 2).ToString("x", System.Globalization.CultureInfo.InvariantCulture)).ToArray());
        var whole = new BytesDeleteSet(BytesDeleteSet.Variable);
        whole.Add([members], count);
        whole.Seal();
        var set = new BytesDeleteSet(BytesDeleteSet.Variable, collideAll: false, 1 << 10, 1 << 9);
        set.Add([members], count);
        set.Seal();
        Assert.Equal(count, set.Count);
        Assert.True(set.SegmentCount >= count / (1 << 9));
        Assert.Equal(Enumerable.Range(0, 2 * count).Select(i => i % 2 == 0).ToArray(), Deleted(set, others));
        Assert.InRange(set.EstimatedBytes, whole.EstimatedBytes * 3 / 4, whole.EstimatedBytes * 2);
    }

    /// <summary>A value larger than a segment has a segment of its own.</summary>
    [Fact]
    public void AValueLargerThanASegmentHasOneOfItsOwn()
    {
        var set = new BytesDeleteSet(BytesDeleteSet.Variable, collideAll: false, 4, 100);
        var column = Strings("ab", "abcdefghij", "cd", "klmnopqrstuvwxyz", "e");
        set.Add([column], column.Length);
        set.Seal();
        Assert.Equal(5, set.SegmentCount); // ab | abcdefghij | cd | klm...z | e
        Assert.Equal([true, true, true, true, true, false, false], Deleted(set, Strings("ab", "abcdefghij", "cd", "klmnopqrstuvwxyz", "e", "abcd", "")));
    }

    /// <summary>A segment is filled to its bytes exactly, and no further.</summary>
    [Fact]
    public void ASegmentIsFilledToItsBytes()
    {
        var full = new BytesDeleteSet(BytesDeleteSet.Variable, collideAll: false, 4, 100);
        full.Add([Strings("ab", "cd")], 2);
        Assert.Equal(1, full.SegmentCount);
        var over = new BytesDeleteSet(BytesDeleteSet.Variable, collideAll: false, 4, 100);
        over.Add([Strings("ab", "cd", "efgh")], 3);
        Assert.Equal(2, over.SegmentCount);
    }

    /// <summary>
    /// A probed column that starts at an offset into its buffers (a slice) is read from that offset, its validity too.
    /// (<see cref="AUnionHoldsBothSets"/> adds a slice.)
    /// </summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void ASlicedColumnIsReadFromItsOffset(string name)
    {
        var (type, deletes, probes, expected) = CaseList[name];
        var typed = Build(type, typed: true, deletes());
        for (int offset = 1; offset < expected.Length; offset++)
        {
            var sliced = Slice(probes(), offset, expected.Length - offset);
            Assert.Equal(expected.Skip(offset).ToArray(), Deleted(typed, sliced));
        }
    }

    /// <summary>A union holds both sets' values and nulls; the second set is added from a slice of the delete column.</summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public void AUnionHoldsBothSets(string name)
    {
        var (type, deletes, probes, expected) = CaseList[name];
        var full = deletes();
        var first = Build(type, typed: true, Slice(full, 0, full.Length / 2));
        var second = Build(type, typed: true, Slice(full, full.Length / 2, full.Length - full.Length / 2));
        var union = EqualityDeleteSet.Create([Field(type)], typed: true);
        union.UnionWith(first);
        union.UnionWith(second);
        union.Seal();
        Assert.Equal(expected, Deleted(union, probes()));
    }

    /// <summary>
    /// Many string values, probed with as many others: the typed table agrees with the oracle row for row. With 2^17 of
    /// each, some values outside the set share a member's 32-bit hash, so a table that trusted the hash would delete them.
    /// </summary>
    [Fact]
    public void ALargeStringSetAgreesWithTheOracle()
    {
        const int count = 1 << 17;
        var members = Strings(Enumerable.Range(0, count).Select(i => "m" + i.ToString("x", System.Globalization.CultureInfo.InvariantCulture)).ToArray());
        var others = Strings(Enumerable.Range(0, 2 * count).Select(i => (i % 2 == 0 ? "m" : "o") + (i / 2).ToString("x", System.Globalization.CultureInfo.InvariantCulture)).ToArray());
        var typed = Build(IcebergType.String, typed: true, members);
        Assert.Equal(count, typed.Count);
        var deleted = Deleted(typed, others);
        Assert.Equal(Enumerable.Range(0, 2 * count).Select(i => i % 2 == 0).ToArray(), deleted);
    }

    /// <summary>A long set of many values agrees with what it was given; nothing else is deleted.</summary>
    [Fact]
    public void ALargeLongSetHoldsExactlyItsValues()
    {
        const int count = 100_000;
        var members = Longs(Enumerable.Range(0, count).Select(i => (long?)(i * 3L)).ToArray());
        var probes = Longs(Enumerable.Range(0, 3 * count).Select(i => (long?)i).ToArray());
        var typed = Build(IcebergType.Long, typed: true, members);
        Assert.Equal(Enumerable.Range(0, 3 * count).Select(i => i % 3 == 0).ToArray(), Deleted(typed, probes));
    }

    /// <summary>
    /// A set is only given columns of its field's Arrow type (both sides are promoted before they get here): any other is
    /// a bug, refused rather than matching nothing.
    /// </summary>
    [Fact]
    public void AColumnOfAnotherTypeIsRefused()
    {
        var longs = Build(IcebergType.Long, typed: true, Longs(1));
        Assert.Throws<InvalidOperationException>(() => Deleted(longs, Ints(1)));
        Assert.Throws<InvalidOperationException>(() => Deleted(longs, Doubles(1)));
        var ints = Build(IcebergType.Int, typed: true, Ints(1));
        Assert.Throws<InvalidOperationException>(() => Deleted(ints, Floats(1)));
        Assert.Throws<InvalidOperationException>(() => Deleted(ints, Longs(1)));
        var doubles = Build(IcebergType.Double, typed: true, Doubles(1));
        Assert.Throws<InvalidOperationException>(() => Deleted(doubles, Longs(1)));
        var strings = Build(IcebergType.String, typed: true, Strings("a"));
        Assert.Throws<InvalidOperationException>(() => Deleted(strings, Fixed(1, [97])));
        var fixed3 = Build(new FixedType(3), typed: true, Fixed(3, [1, 2, 3]));
        Assert.Throws<InvalidOperationException>(() => Deleted(fixed3, Fixed(4, [1, 2, 3, 4])));
        Assert.Throws<InvalidOperationException>(() => Deleted(fixed3, Binaries([1, 2, 3])));
    }

    /// <summary>A group of several fields keeps byte keys; so does any group when typed sets are off.</summary>
    [Fact]
    public void OnlyASingleFieldGroupIsTyped()
    {
        Assert.IsType<LongDeleteSet>(EqualityDeleteSet.Create([Field(IcebergType.Long)], typed: true));
        Assert.IsType<BytesDeleteSet>(EqualityDeleteSet.Create([Field(IcebergType.String)], typed: true));
        Assert.IsType<KeyDeleteSet>(EqualityDeleteSet.Create([Field(IcebergType.Long), new NestedField(2, "b", IcebergType.Long, false)], typed: true));
        Assert.IsType<KeyDeleteSet>(EqualityDeleteSet.Create([Field(IcebergType.Long)], typed: false));
    }

    /// <summary>
    /// The sealed sets' estimates, which the cache charges, are near what they hold: a long about 20-24 bytes, a short
    /// string its bytes and about 16 more; both well under the byte keys' (about 80).
    /// </summary>
    [Fact]
    public void ASealedSetsEstimateIsItsSize()
    {
        const int count = 100_000;
        var longs = Build(IcebergType.Long, typed: true, Longs(Enumerable.Range(0, count).Select(i => (long?)i).ToArray()));
        Assert.InRange(longs.EstimatedBytes / (double)count, 20, 25);
        var strings = Build(IcebergType.String, typed: true,
            Strings(Enumerable.Range(0, count).Select(i => "k" + i.ToString("D10", System.Globalization.CultureInfo.InvariantCulture)).ToArray()));
        Assert.InRange(strings.EstimatedBytes / (double)count, 11 + 8, 11 + 24);
        var keys = Build(IcebergType.Long, typed: false, Longs(Enumerable.Range(0, count).Select(i => (long?)i).ToArray()));
        Assert.True(keys.EstimatedBytes > 3 * longs.EstimatedBytes);
    }

    /// <summary>
    /// #1212: a set reads its columns through spans over their buffers, which root nothing, and an Arrow buffer's memory
    /// is released by a finalizer once its array is unreachable (an Arrow builder's is native memory, freed). So the set
    /// must keep the columns alive until it has read them. Here nothing else can: each column is built in the call that
    /// hands it to the set. Collections run all the while, and the allocator overwrites a buffer when it is released, so
    /// a read after release returns wrong values. The root is in the base class, so one kind of set stands for all.
    /// Without it this failed 20 runs in 20 on net472; it shows only where the JIT ends a variable's life at its last use, which
    /// tier-0 code on .NET 10 and 11 does not.
    /// </summary>
    [Fact]
    public void ASetKeepsTheColumnsItReadsAlive()
    {
        var allocator = new PoisoningAllocator();
        using var stop = new CancellationTokenSource();
        var collector = Task.Run(() =>
        {
            // The columns are new, so a young collection finds them; a full one would starve the reads.
            while (!stop.IsCancellationRequested)
            {
                GC.Collect(1);
                GC.WaitForPendingFinalizers();
            }
        });
        try
        {
            for (int round = 0; round < 100; round++)
            {
                var longs = EqualityDeleteSet.Create([Field(IcebergType.Long)], typed: true);
                AddSequence(longs, allocator);
                Assert.Equal(LiveCount, longs.Count);
                Assert.Equal(LiveCount, DeletedOfSequence(longs, allocator));
            }
        }
        finally
        {
            stop.Cancel();
            collector.Wait();
        }
    }

    private const int LiveCount = 1 << 18;

    // Each column below is built in the call that hands it to the set, in a method of its own: in the test method, which
    // has a try/finally, the JIT may report a temporary live to the method's end, and so root the column itself.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void AddSequence(EqualityDeleteSet set, MemoryAllocator allocator) =>
        set.Add([Sequence(LiveCount, allocator)], LiveCount);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int DeletedOfSequence(EqualityDeleteSet set, MemoryAllocator allocator)
    {
        var keep = AllKept(LiveCount);
        set.ClearDeleted([Sequence(LiveCount, allocator)], LiveCount, keep);
        return LiveCount - BitUtility.CountBits(keep);
    }

    private static byte[] AllKept(int count)
    {
        var keep = new byte[(count + 7) / 8];
        keep.AsSpan().Fill(0xFF);
        return keep;
    }

    // 0, 1, ..., count - 1.
    private static Int64Array Sequence(int count, MemoryAllocator allocator)
    {
        var builder = new Int64Array.Builder().Reserve(count);
        for (long i = 0; i < count; i++)
            builder.Append(i);
        return builder.Build(allocator);
    }

    /// <summary>Managed buffers, overwritten when released, so a read after release returns wrong values.</summary>
    private sealed class PoisoningAllocator : MemoryAllocator
    {
        protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
        {
            bytesAllocated = length;
            return new Owner(new byte[length]);
        }

        private sealed class Owner(byte[] bytes) : IMemoryOwner<byte>
        {
            public Memory<byte> Memory => bytes;

            public void Dispose() => bytes.AsSpan().Fill(0xEE);
        }
    }

    private static NestedField Field(IcebergType type) => new(1, "f", type, false);

    // BitConverter.Int32BitsToSingle, which .NET Framework lacks.
    private static float Single(int bits) => System.Runtime.InteropServices.MemoryMarshal.Cast<int, float>(new[] { bits })[0];

    private static EqualityDeleteSet Build(IcebergType type, bool typed, IArrowArray deletes)
    {
        var set = EqualityDeleteSet.Create([Field(type)], typed);
        set.Add([deletes], deletes.Length);
        set.Seal();
        return set;
    }

    private static bool[] Deleted(EqualityDeleteSet set, IArrowArray probes)
    {
        var keep = new byte[(probes.Length + 7) / 8];
        keep.AsSpan().Fill(0xFF);
        set.ClearDeleted([probes], probes.Length, keep);
        return Enumerable.Range(0, probes.Length).Select(i => !BitUtility.GetBit(keep, i)).ToArray();
    }

    // Rows [offset, offset + length) of the array, as a slice: an array with an offset into its buffers.
    private static IArrowArray Slice(IArrowArray array, int offset, int length) => ArrowArrayFactory.Slice(array, offset, length);

    private static Int32Array Ints(params int?[] values)
    {
        var builder = new Int32Array.Builder();
        foreach (var value in values)
        {
            if (value is { } v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static Int64Array Longs(params long?[] values)
    {
        var builder = new Int64Array.Builder();
        foreach (var value in values)
        {
            if (value is { } v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static DoubleArray Doubles(params double?[] values)
    {
        var builder = new DoubleArray.Builder();
        foreach (var value in values)
        {
            if (value is { } v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static FloatArray Floats(params float?[] values)
    {
        var builder = new FloatArray.Builder();
        foreach (var value in values)
        {
            if (value is { } v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static StringArray Strings(params string?[] values)
    {
        var builder = new StringArray.Builder();
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull(); else builder.Append(value);
        }
        return builder.Build();
    }

    private static BinaryArray Binaries(params byte[]?[] values)
    {
        var builder = new BinaryArray.Builder();
        foreach (var value in values)
        {
            if (value is null) builder.AppendNull(); else builder.Append(value.AsSpan());
        }
        return builder.Build();
    }

    private static Decimal128Array Decimals(int precision, int scale, params decimal?[] values)
    {
        var builder = new Decimal128Array.Builder(new A.Decimal128Type(precision, scale));
        foreach (var value in values)
        {
            if (value is { } v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static FixedSizeBinaryArray Fixed(int width, params byte[]?[] values) =>
        (FixedSizeBinaryArray)Raw(new A.FixedSizeBinaryType(width), width, values);

    private static byte[] Le(int value) => BitConverter.GetBytes(value);

    private static byte[] Le(long value) => BitConverter.GetBytes(value);

    // A fixed-width array of `type` whose rows are `values` (each `width` bytes), null where null.
    private static IArrowArray Raw(A.IArrowType type, int width, byte[]?[] values)
    {
        var data = new byte[values.Length * width];
        var validity = new byte[(values.Length + 7) / 8];
        int nulls = 0;
        for (int i = 0; i < values.Length; i++)
        {
            if (values[i] is { } value)
            {
                Assert.Equal(width, value.Length);
                value.CopyTo(data, i * width);
                BitUtility.SetBit(validity, i);
            }
            else
            {
                nulls++;
            }
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(
            type, values.Length, nulls, 0, [new ArrowBuffer(validity), new ArrowBuffer(data)]));
    }
}
