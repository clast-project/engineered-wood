// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using EngineeredWood.Parquet;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1208: <see cref="ByteArrayRepresentation.Apply"/> over a slice converts only the entries the slice's rows reach
/// (as <see cref="NestedWindow"/> does for widening). A slice's struct children and list values span the whole batch it
/// was cut from, so converting them whole converted the batch once per slice. The values are the slice's, nulls at every
/// level included (a NULL list row whose offsets still span entries among them), and the source, which other slices
/// still read, is left intact.
/// </summary>
public class ByteArrayRepresentationWindowTests
{
    private const int Rows = 12;

    private static readonly StructType StructOf = new(
        [new Field("s", StringType.Default, true), new Field("n", Int32Type.Default, true)]);

    private static readonly ListType ListOf = new(new Field("element", StringType.Default, true));

    private static readonly MapType MapOf = new(
        new Field("key", StringType.Default, false), new Field("value", StringType.Default, true));

    private static readonly FixedSizeListType PairOf = new(new Field("element", StringType.Default, true), 2);

    private static readonly StructType StructOfList = new([new Field("l", ListOf, true), new Field("n", Int32Type.Default, true)]);

    /// <summary>Overwrites what it allocated when it is released, so a read after release reads wrong values.</summary>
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

    private static readonly PoisoningAllocator Poisoning = new();

    private static StringArray Strings(int count, string prefix)
    {
        var b = new StringArray.Builder();
        for (int i = 0; i < count; i++)
        {
            if (i % 5 == 3) b.AppendNull();
            else b.Append(prefix + i + new string('x', i % 4 * 5));
        }

        return b.Build(Poisoning);
    }

    private static ArrowBuffer Bits(int length, Func<int, bool> valid)
    {
        var bits = new byte[(length + 7) / 8];
        for (int i = 0; i < length; i++)
        {
            if (valid(i))
                bits[i >> 3] |= (byte)(1 << (i & 7));
        }

        return new ArrowBuffer(bits);
    }

    private static ArrowBuffer Offsets(int[] offsets) => new(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray());

    // Row 4 is NULL but its offsets still span three entries, as a writer may leave them; rows 6 and 10 are empty.
    private static ArrayData List()
    {
        int[] offsets = [0, 2, 3, 5, 6, 9, 11, 11, 12, 14, 15, 15, 17];
        var values = Strings(offsets[^1], "e");
        return new ArrayData(ListOf, Rows, 1, 0, [Bits(Rows, i => i != 4), Offsets(offsets)], [values.Data]);
    }

    private static IArrowArray Column(string shape) => shape switch
    {
        "struct" => new StructArray(StructOf, Rows, [Strings(Rows, "s"), Ints()], Bits(Rows, i => i % 4 != 1), 3),
        "list" => new ListArray(List()),
        "map" => Map(),
        "fixed size list" => new FixedSizeListArray(new ArrayData(
            PairOf, Rows, 2, 0, [Bits(Rows, i => i is not (2 or 9))], [Strings(2 * Rows, "p").Data])),
        "struct of list" => new StructArray(
            StructOfList, Rows, [new ListArray(List()), Ints()], Bits(Rows, i => i != 7), 1),
        _ => throw new ArgumentOutOfRangeException(nameof(shape)),
    };

    private static Int32Array Ints()
    {
        var b = new Int32Array.Builder();
        for (int i = 0; i < Rows; i++)
            b.Append(i);
        return b.Build();
    }

    private static MapArray Map()
    {
        var map = new MapArray.Builder(MapOf);
        var keys = (StringArray.Builder)map.KeyBuilder;
        var values = (StringArray.Builder)map.ValueBuilder;
        for (int i = 0; i < Rows; i++)
        {
            if (i == 5)
            {
                map.AppendNull();
                continue;
            }

            map.Append();
            for (int k = 0; k < i % 3; k++)
            {
                keys.Append("k" + k);
                if ((i + k) % 4 == 0) values.AppendNull(); else values.Append("v" + i + k);
            }
        }

        return map.Build();
    }

    public static IEnumerable<object[]> Cases() =>
        from shape in new[] { "struct", "list", "map", "fixed size list", "struct of list" }
        from kind in new[] { ByteArrayOutputKind.ViewType, ByteArrayOutputKind.LargeOffsets }
        from window in new[] { (0, Rows), (0, 5), (3, 4), (4, 1), (4, 3), (7, 5), (11, 1) }
        from shared in new[] { true, false }
        select new object[] { shape, kind, window.Item1, window.Item2, shared };

    [Theory]
    [MemberData(nameof(Cases))]
    public void ASlice_ConvertsItsOwnRows(string shape, ByteArrayOutputKind kind, int offset, int length, bool shared)
    {
        var column = Column(shape);
        var type = column.Data.DataType;
        var expectedAll = Enumerable.Range(0, Rows).Select(r => SparseDeleteSliceTests.Render(column, r)).ToList();
        var schema = new Apache.Arrow.Schema([new Field("c", type, true)], null);
        // A scan's slices hold references of their own (a read's batches, a deletion vector's runs); a codec-seam host
        // may hand back a plain slice, which holds none.
        var slice = ArrowArrayFactory.BuildArray(
            shared ? column.Data.SliceShared(offset, length) : column.Data.Slice(offset, length));
        var batch = new RecordBatch(schema, [slice], length);

        var result = ByteArrayRepresentation.Apply(batch, kind);
        var converted = result.Column(0);
        Assert.Equal(ByteArrayRepresentation.Of(type, kind).ToString(), converted.Data.DataType.ToString());
        Assert.Equal(length, converted.Length);
        Assert.Equal(expectedAll.Skip(offset).Take(length), Enumerable.Range(0, length).Select(r => SparseDeleteSliceTests.Render(converted, r)));
        AssertBounded(converted.Data);

        // The rows outside the slice are another slice's: the source still reads them. What the conversion replaced
        // is released, but never a window of part of a child: a plain slice's buffers are the source's own, and a
        // shared slice's reference is released once, by the slice. (A plain slice of the whole source is the caller's
        // to give up: its replaced children are released, as they always were.)
        if (shared || length < Rows)
            Assert.Equal(expectedAll, Enumerable.Range(0, Rows).Select(r => SparseDeleteSliceTests.Render(column, r)));
        if (shared)
        {
            // Released as a scan's consumer releases it: the result, then (the slice it was built from being a
            // reference of its own) the slice. The source keeps its reference.
            result.Dispose();
            batch.Dispose();
            Assert.Equal(expectedAll, Enumerable.Range(0, Rows).Select(r => SparseDeleteSliceTests.Render(column, r)));
        }

        GC.KeepAlive(column);
    }

    // A converted container holds only what its rows reach: a struct's children its own length, a list's or map's
    // values the entries its offsets span from 0, a fixed-size list's its rows' entries.
    private static void AssertBounded(ArrayData data)
    {
        switch (data.DataType)
        {
            case StructType:
                Assert.Equal(0, data.Offset);
                foreach (var child in data.Children)
                {
                    Assert.Equal(data.Length, child.Length);
                    AssertBounded(child);
                }
                break;
            case ListType or MapType:
            {
                Assert.Equal(0, data.Offset);
                var offsets = MemoryMarshal.Cast<byte, int>(data.Buffers[1].Span);
                Assert.Equal(0, offsets[0]);
                Assert.Equal(offsets[data.Length], data.Children[0].Length);
                AssertBounded(data.Children[0]);
                break;
            }
            case FixedSizeListType f:
                Assert.Equal(0, data.Offset);
                Assert.Equal(data.Length * f.ListSize, data.Children[0].Length);
                break;
        }
    }
}

