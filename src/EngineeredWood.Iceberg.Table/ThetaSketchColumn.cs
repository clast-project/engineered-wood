// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Clast.Sketches;
using Clast.Sketches.Theta;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// <para>The theta sketch of one column's values, built as Iceberg Java 1.12's Spark <c>ThetaSketchAgg</c> builds it:
/// an Alpha-family update sketch with the default seed and nominal entries (4096) per task, fed each non-null value's
/// bytes, and the tasks' sketches merged through a default union into one ordered compact sketch.</para>
/// <para>The bytes are the value's Iceberg single-value serialization of the type Spark reads the column as, which is
/// the column's own except for <c>uuid</c>: Spark reads that as a string, so a UUID is fed as the UTF-8 of its
/// lowercase hyphenated text, not its 16 bytes. Floating-point values are fed by their bits (so <c>-0.0</c> is not
/// <c>0.0</c>), as Java's <c>putFloat</c> writes them. As DataSketches, an empty string or binary is not counted.
/// Types Spark cannot read (<c>time</c>, <c>timestamp_ns</c>, <c>timestamptz_ns</c>) are fed their spec
/// serialization: 8 little-endian bytes.</para>
/// </summary>
internal sealed class ThetaSketchColumn
{
    private const int UuidTextLength = 36;

    private readonly IcebergType _type;
    private readonly ThetaUnion _union = new();
    private UpdateThetaSketch? _task;

    /// <param name="field">The column's field, of a type <see cref="IsSupported"/> accepts.</param>
    /// <param name="path">The column's position under the top level: the batch column, then each struct field index.</param>
    public ThetaSketchColumn(NestedField field, IReadOnlyList<int> path)
    {
        Field = field;
        _type = field.Type;
        Path = path;
    }

    /// <summary>The column.</summary>
    public NestedField Field { get; }

    /// <summary>The column's position in the batches read: the top-level column, then each struct field index.</summary>
    public IReadOnlyList<int> Path { get; }

    /// <summary>Whether a column of <paramref name="type"/> can be sketched: a primitive type other than
    /// <c>variant</c> (which Java does not count as one), <c>geometry</c> and <c>geography</c>.</summary>
    public static bool IsSupported(IcebergType type) =>
        type is PrimitiveType and not (VariantType or GeometryType or GeographyType);

    /// <summary>Adds the column's values in <paramref name="batch"/> to the current task's sketch.</summary>
    public void Add(RecordBatch batch)
    {
        var sketch = _task ??= NewTaskSketch();
        IArrowArray array = batch.Column(Path[0]);
        StructArray[]? parents = null;
        if (Path.Count > 1)
        {
            parents = new StructArray[Path.Count - 1];
            for (int i = 1; i < Path.Count; i++)
            {
                var parent = (StructArray)array;
                parents[i - 1] = parent;
                array = parent.Fields[Path[i]];
            }
        }

        // Each loop reads the spans of an array it mentions afterwards (GC.KeepAlive), so that the array, and the native
        // memory under its spans, outlives them (doc/arrow-span-lifetime.md).
        int length = batch.Length;
        Span<byte> scratch = stackalloc byte[UuidTextLength];
        switch (array)
        {
            case BooleanArray b:
                for (int row = 0; row < length; row++)
                {
                    if (Skip(b, parents, row))
                        continue;
                    scratch[0] = b.GetValue(row) == true ? (byte)1 : (byte)0;
                    sketch.Update(scratch.Slice(0, 1));
                }
                break;
            // int, date: 4 bytes; long, time, timestamps: 8; float, double: their bits. All little-endian, as Arrow
            // holds them on a little-endian machine.
            case PrimitiveArray<int> i:
                AddPrimitive(sketch, i, parents, sizeof(int));
                break;
            case PrimitiveArray<long> l:
                AddPrimitive(sketch, l, parents, sizeof(long));
                break;
            case PrimitiveArray<float> f:
                AddPrimitive(sketch, f, parents, sizeof(float));
                break;
            case PrimitiveArray<double> d:
                AddPrimitive(sketch, d, parents, sizeof(double));
                break;
            case Decimal128Array dec:
            {
                var values = dec.ValueBuffer.Span.Slice(dec.Offset * 16, length * 16);
                for (int row = 0; row < length; row++)
                {
                    if (!Skip(dec, parents, row))
                        sketch.Update(UnscaledBigEndian(values.Slice(row * 16, 16), scratch));
                }
                GC.KeepAlive(dec);
                break;
            }
            case BinaryArray bin:
                // string (UTF-8) and binary.
                for (int row = 0; row < length; row++)
                {
                    if (!Skip(bin, parents, row))
                        sketch.Update(bin.GetBytes(row));
                }
                GC.KeepAlive(bin);
                break;
            case FixedSizeBinaryArray fixedArray:
                bool uuid = _type is UuidType;
                for (int row = 0; row < length; row++)
                {
                    if (Skip(fixedArray, parents, row))
                        continue;
                    var bytes = fixedArray.GetBytes(row);
                    sketch.Update(uuid ? UuidText(bytes, scratch) : bytes);
                }
                GC.KeepAlive(fixedArray);
                break;
            case NullArray:
                // unknown: every value is null.
                break;
            default:
                throw new NotSupportedException(
                    $"Column {Field.Name} ({_type}) reads as Arrow {array.Data.DataType.Name}, which cannot be sketched.");
        }
    }

    private static void AddPrimitive<T>(UpdateThetaSketch sketch, PrimitiveArray<T> array, StructArray[]? parents, int size)
        where T : struct, IEquatable<T>
    {
        if (!BitConverter.IsLittleEndian)
            throw new PlatformNotSupportedException("Theta sketches are computed on little-endian machines only.");
        var values = MemoryMarshal.AsBytes(array.Values);
        for (int row = 0; row < array.Length; row++)
        {
            if (!Skip(array, parents, row))
                sketch.Update(values.Slice(row * size, size));
        }
        GC.KeepAlive(array);
    }

    /// <summary>Whether row <paramref name="row"/> is null: the value, or a struct it lies in.</summary>
    private static bool Skip(IArrowArray array, StructArray[]? parents, int row)
    {
        if (array.IsNull(row))
            return true;
        if (parents is not null)
        {
            foreach (var parent in parents)
            {
                if (parent.IsNull(row))
                    return true;
            }
        }
        return false;
    }

    /// <summary>Ends the current task: its sketch is merged into the column's.</summary>
    public void EndTask()
    {
        if (_task is null)
            return;
        _union.Union(_task.Compact());
        _task = null;
    }

    /// <summary>The column's sketch: of every task ended so far.</summary>
    public CompactThetaSketch Result()
    {
        EndTask();
        return _union.GetResult();
    }

    private static UpdateThetaSketch NewTaskSketch() =>
        UpdateThetaSketch.Builder().SetFamily(SketchFamily.Alpha).Build();

    /// <summary>
    /// An Arrow decimal's 16 little-endian two's-complement bytes as Java's <c>BigInteger.toByteArray</c> writes the
    /// unscaled value: big-endian, in the fewest bytes that keep its sign.
    /// </summary>
    internal static ReadOnlySpan<byte> UnscaledBigEndian(ReadOnlySpan<byte> littleEndian, Span<byte> scratch)
    {
        var bytes = scratch.Slice(0, 16);
        for (int i = 0; i < 16; i++)
            bytes[i] = littleEndian[15 - i];
        int start = 0;
        // A leading 0x00 (0xFF) is redundant while the next byte's top bit says the same sign.
        while (start < 15
            && ((bytes[start] == 0x00 && (bytes[start + 1] & 0x80) == 0)
                || (bytes[start] == 0xFF && (bytes[start + 1] & 0x80) != 0)))
            start++;
        return bytes.Slice(start);
    }

    /// <summary>A UUID's 16 bytes as the UTF-8 of Java's <c>UUID.toString</c>: lowercase, hyphenated.</summary>
    internal static ReadOnlySpan<byte> UuidText(ReadOnlySpan<byte> uuid, Span<byte> scratch)
    {
        const string Hex = "0123456789abcdef";
        int o = 0;
        for (int i = 0; i < 16; i++)
        {
            if (i is 4 or 6 or 8 or 10)
                scratch[o++] = (byte)'-';
            scratch[o++] = (byte)Hex[uuid[i] >> 4];
            scratch[o++] = (byte)Hex[uuid[i] & 0xF];
        }
        return scratch.Slice(0, UuidTextLength);
    }
}
