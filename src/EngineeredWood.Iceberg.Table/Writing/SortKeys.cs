// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// The sort keys of a table's rows under a sort order: each field's transform applied to its source column, compared
/// in a total order. Keys are computed once per batch (<see cref="Of"/>) into managed arrays, so they outlive the
/// batch, and compared row against row (<see cref="Compare"/>).
/// </summary>
/// <remarks>
/// <para>The order of each type: numbers, dates, times and timestamps by value; <c>float</c> and <c>double</c> as Java's
/// <c>Double.compare</c> (<c>-0</c> before <c>0</c>, NaN after everything); <c>decimal</c> by unscaled value;
/// <c>string</c> by its UTF-8 bytes, which is code point order; <c>binary</c>, <c>fixed</c> and <c>uuid</c> by their
/// bytes, unsigned. That is the order Spark sorts in (a UUID reaches Spark as its text); Java's core comparators order a
/// UUID by its two halves, signed.</para>
/// <para>Nulls sort first or last by the field's null order, whatever its direction; a descending field reverses the
/// rest.</para>
/// </remarks>
internal sealed class SortKeys
{
    private readonly Field[] _fields;
    private readonly ZValue? _zValue;

    /// <summary>The fields of <paramref name="order"/>, resolved against <paramref name="schema"/>.</summary>
    /// <exception cref="NotSupportedException">A field's transform is unknown (Java's <c>Unknown transform %s is not
    /// supported</c>) or takes several source columns.</exception>
    /// <exception cref="ArgumentException">A field's source is not a primitive column outside lists and maps, or does
    /// not take its transform.</exception>
    public SortKeys(Schema schema, IReadOnlyList<SortField> order)
        : this(schema, order, zValue: null)
    {
    }

    /// <summary>
    /// The fields of <paramref name="order"/>, then, when <paramref name="zValue"/> is given, the rows' z-value,
    /// ascending: Java's z-order sort, whose order is the output spec's partition fields (when they are prepended) and
    /// then the z-value column.
    /// </summary>
    public SortKeys(Schema schema, IReadOnlyList<SortField> order, ZValue? zValue)
    {
        _zValue = zValue;
        var fields = new List<Field>(order.Count);
        foreach (var field in order)
        {
            if (field.Transform is VoidTransform)
                continue;
            if (field.Transform is UnknownTransform unknown)
                throw new NotSupportedException($"Unknown transform {unknown.Name} is not supported");
            if (field.SourceIds is { Count: > 1 })
                throw new NotSupportedException(
                    $"Sort field with transform {TransformConverter.Format(field.Transform)} has several source columns, which cannot be sorted by here.");
            var (path, type) = SourceColumns.Find(schema, field.SourceId)
                ?? throw new ArgumentException(
                    $"Sort field source {field.SourceId} is not a primitive column outside lists and maps in the current schema.");
            if (!field.Transform.CanTransform(type))
                throw new ArgumentException(
                    $"Sort field source {field.SourceId}: transform {TransformConverter.Format(field.Transform)} does not apply to its type {type}.");
            fields.Add(new Field(path, type, field.Transform, field.Transform.ResultType(type),
                field.Direction == SortDirection.Desc, field.NullOrder == NullOrder.NullsFirst));
        }

        _fields = fields.ToArray();
    }

    /// <summary>Whether there is anything to sort by.</summary>
    public bool IsEmpty => _fields.Length == 0 && _zValue is null;

    /// <summary>The bytes each row's keys take whatever its values: the z-value's width, which a sort's buffer counts.
    /// Other keys are not counted.</summary>
    public int FixedKeyBytesPerRow => _zValue?.Width ?? 0;

    /// <summary>The keys of each row of <paramref name="batch"/>, a batch of the table's rows in its Arrow form.</summary>
    public KeyBlock Of(RecordBatch batch)
    {
        var columns = new KeyColumn[_fields.Length + (_zValue is null ? 0 : 1)];
        for (int f = 0; f < _fields.Length; f++)
            columns[f] = _fields[f].Keys(batch);
        if (_zValue is not null)
            columns[_fields.Length] = _zValue.Keys(batch);
        return new KeyBlock(columns, batch.Length);
    }

    /// <summary>Compares row <paramref name="i"/> of <paramref name="a"/> with row <paramref name="j"/> of
    /// <paramref name="b"/>.</summary>
    public int Compare(KeyBlock a, int i, KeyBlock b, int j)
    {
        for (int f = 0; f < _fields.Length; f++)
        {
            var left = a.Columns[f];
            var right = b.Columns[f];
            bool leftNull = left.IsNull(i), rightNull = right.IsNull(j);
            int c;
            if (leftNull || rightNull)
            {
                if (leftNull && rightNull)
                    continue;
                bool first = _fields[f].NullsFirst;
                c = leftNull == first ? -1 : 1;
                return c;
            }

            c = left.CompareTo(i, right, j);
            if (c != 0)
                return _fields[f].Descending ? -c : c;
        }

        // The z-value is never null, and sorts ascending.
        return _zValue is null ? 0 : a.Columns[_fields.Length].CompareTo(i, b.Columns[_fields.Length], j);
    }

    /// <summary>A sort field resolved against the schema.</summary>
    private sealed record Field(
        int[] Path, IcebergType SourceType, Transform Transform, IcebergType ResultType, bool Descending, bool NullsFirst)
    {
        public KeyColumn Keys(RecordBatch batch)
        {
            var path = SourceColumns.Arrays(batch, Path);
            int length = batch.Length;
            var nulls = new bool[length];
            bool anyNull = false;
            for (int row = 0; row < length; row++)
                anyNull |= nulls[row] = SourceColumns.IsNull(path, row);
            return Transform is IdentityTransform
                ? Identity(path[path.Length - 1], SourceType, length, anyNull ? nulls : null)
                : Transformed(path, length, nulls);
        }

        /// <summary>Keys read straight from the source column.</summary>
        private static KeyColumn Identity(IArrowArray leaf, IcebergType type, int length, bool[]? nulls)
        {
            switch (type)
            {
                case BooleanType:
                {
                    var array = (BooleanArray)leaf;
                    var values = new long[length];
                    for (int i = 0; i < length; i++)
                        values[i] = array.GetValue(i) == true ? 1 : 0;
                    return new LongKeys(values, nulls);
                }
                case IntegerType:
                    return new LongKeys(Widen(((Int32Array)leaf).Values, length), nulls);
                case DateType:
                    return new LongKeys(Widen(((Date32Array)leaf).Values, length), nulls);
                case LongType:
                    return new LongKeys(((Int64Array)leaf).Values.Slice(0, length).ToArray(), nulls);
                case TimeType:
                    return new LongKeys(((Time64Array)leaf).Values.Slice(0, length).ToArray(), nulls);
                case TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType:
                    return new LongKeys(((TimestampArray)leaf).Values.Slice(0, length).ToArray(), nulls);
                case FloatType:
                {
                    var source = ((FloatArray)leaf).Values;
                    var values = new double[length];
                    for (int i = 0; i < length; i++)
                        values[i] = source[i];
                    return new DoubleKeys(values, nulls);
                }
                case DoubleType:
                    return new DoubleKeys(((DoubleArray)leaf).Values.Slice(0, length).ToArray(), nulls);
                case DecimalType:
                {
                    var array = (Decimal128Array)leaf;
                    var bytes = array.ValueBuffer.Span.Slice(array.Offset * 16, length * 16);
                    var high = new long[length];
                    var low = new ulong[length];
                    for (int i = 0; i < length; i++)
                    {
                        low[i] = BinaryPrimitives.ReadUInt64LittleEndian(bytes.Slice(i * 16));
                        high[i] = BinaryPrimitives.ReadInt64LittleEndian(bytes.Slice(i * 16 + 8));
                    }
                    return new DecimalKeys(high, low, nulls);
                }
                case StringType:
                {
                    var array = (StringArray)leaf;
                    return BytesKeys.From(length, nulls, i => array.GetBytes(i));
                }
                case BinaryType:
                {
                    var array = (BinaryArray)leaf;
                    return BytesKeys.From(length, nulls, i => array.GetBytes(i));
                }
                case FixedType or UuidType:
                {
                    var array = (FixedSizeBinaryArray)leaf;
                    return BytesKeys.From(length, nulls, i => array.GetBytes(i));
                }
                default:
                    throw new NotSupportedException($"A {type} column cannot be sorted by.");
            }
        }

        /// <summary>Keys of the transform's values, computed row by row.</summary>
        private KeyColumn Transformed(IArrowArray[] path, int length, bool[] nulls)
        {
            var values = new object?[length];
            bool anyNull = false;
            for (int i = 0; i < length; i++)
            {
                var value = nulls[i]
                    ? LiteralValue.Null
                    : Transform.Apply(SourceType, SourceColumns.Read(path, SourceType, i));
                values[i] = value.IsNull ? null : ConstantArrays.Physical(ResultType, value);
                anyNull |= nulls[i] = values[i] is null;
            }

            var keyNulls = anyNull ? nulls : null;
            switch (ResultType)
            {
                case BooleanType:
                    return new LongKeys(values.Select(v => v is true ? 1L : 0L).ToArray(), keyNulls);
                case IntegerType or LongType or DateType or TimeType or TimestampType or TimestamptzType
                    or TimestampNsType or TimestamptzNsType:
                    return new LongKeys(values.Select(v => v is null ? 0L : Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture)).ToArray(), keyNulls);
                case FloatType or DoubleType:
                    return new DoubleKeys(values.Select(v => v is null ? 0d : Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture)).ToArray(), keyNulls);
                case DecimalType:
                {
                    var high = new long[length];
                    var low = new ulong[length];
                    for (int i = 0; i < length; i++)
                    {
                        if (values[i] is BigInteger unscaled)
                            (high[i], low[i]) = Split(unscaled);
                    }
                    return new DecimalKeys(high, low, keyNulls);
                }
                case StringType:
                {
                    // Encoded once: From reads each value twice, to size its buffer and then to fill it.
                    var encoded = values.Select(v => v is string s ? System.Text.Encoding.UTF8.GetBytes(s) : []).ToArray();
                    return BytesKeys.From(length, keyNulls, i => encoded[i]);
                }
                case BinaryType or FixedType:
                    return BytesKeys.From(length, keyNulls, i => values[i] as byte[] ?? []);
                case UuidType:
                {
                    var encoded = values.Select(v => v is Guid g ? UuidBytes(g) : []).ToArray();
                    return BytesKeys.From(length, keyNulls, i => encoded[i]);
                }
                default:
                    throw new NotSupportedException($"A {ResultType} sort key is not supported.");
            }
        }

        private static long[] Widen(ReadOnlySpan<int> source, int length)
        {
            var values = new long[length];
            for (int i = 0; i < length; i++)
                values[i] = source[i];
            return values;
        }

        /// <summary>A 128-bit two's complement value's high (signed) and low (unsigned) halves.</summary>
        private static (long High, ulong Low) Split(BigInteger value)
        {
            var mask = (BigInteger.One << 64) - 1;
            ulong low = (ulong)(value & mask);
            long high = (long)(value >> 64);
            return (high, low);
        }

        /// <summary>A UUID's 16 bytes in the big-endian order Iceberg stores them in.</summary>
        private static byte[] UuidBytes(Guid guid)
        {
            var bytes = guid.ToByteArray();
            // Guid.ToByteArray puts the first three groups little-endian.
            System.Array.Reverse(bytes, 0, 4);
            System.Array.Reverse(bytes, 4, 2);
            System.Array.Reverse(bytes, 6, 2);
            return bytes;
        }
    }
}

/// <summary>
/// The z-value of a table's rows: Java's <c>ICEZVALUE</c>, the interleaved ordered bytes of its columns
/// (<see cref="ZOrder"/>), compared as unsigned bytes, as Spark compares binary.
/// </summary>
internal sealed class ZValue
{
    private readonly int[][] _paths;
    private readonly IcebergType[] _types;
    private readonly int[] _contributions;
    private readonly int[] _stored;

    /// <summary>About the most bytes of encoded columns a batch is interleaved from at once; a batch is encoded in
    /// chunks of rows that fit.</summary>
    internal const int ScratchBytes = 1 << 20;

    /// <summary>The z-value of <paramref name="columns"/>, top-level primitive columns of <paramref name="schema"/>
    /// that <see cref="ZOrder.Supports"/>, in order.</summary>
    public ZValue(Schema schema, IReadOnlyList<NestedField> columns, int varLengthContribution, int maxOutputSize)
    {
        _paths = new int[columns.Count][];
        _types = new IcebergType[columns.Count];
        for (int c = 0; c < columns.Count; c++)
        {
            var (path, type) = SourceColumns.Find(schema, columns[c].Id)
                ?? throw new ArgumentException($"Z-order column {columns[c].Id} is not a primitive column of the schema.");
            _paths[c] = path;
            _types[c] = type;
        }

        (_contributions, Width) = ZOrder.Widths(_types, varLengthContribution, maxOutputSize);
        // A z-value of Width bytes reads no column past its first Width bytes: interleaving reads a column's byte j
        // only once j whole bytes of it are already in the z-value. So a column stores no more than Width bytes,
        // whatever its contribution, and max-output-size bounds every buffer.
        _stored = _contributions.Select(c => Math.Min(c, Width)).ToArray();
    }

    /// <summary>The bytes of each row's z-value.</summary>
    public int Width { get; }

    public KeyColumn Keys(RecordBatch batch)
    {
        int length = batch.Length;
        long total = (long)length * Width;
        if (total > int.MaxValue)
            throw new InvalidOperationException(
                $"The z-values of a batch of {length} rows, {Width} bytes each, do not fit in one array; lower " +
                "max-output-size or var-length-contribution.");
        var data = new byte[total];
        if (length == 0)
            return new FixedBytesKeys(data, Width);

        var leaves = new IArrowArray[_types.Length];
        for (int c = 0; c < _types.Length; c++)
        {
            var path = SourceColumns.Arrays(batch, _paths[c]);
            leaves[c] = path[path.Length - 1];
        }

        // Encode a chunk of rows at a time, so the encoded columns stay near ScratchBytes however wide they are.
        long rowBytes = _stored.Sum(s => (long)s);
        int chunk = (int)Math.Max(1, Math.Min(length, ScratchBytes / rowBytes));
        var encoded = new byte[_types.Length][];
        for (int c = 0; c < _types.Length; c++)
            encoded[c] = new byte[chunk * _stored[c]];
        for (int start = 0; start < length; start += chunk)
        {
            int count = Math.Min(chunk, length - start);
            for (int c = 0; c < _types.Length; c++)
                ZOrder.Encode(leaves[c], _types[c], _contributions[c], _stored[c], start, count, encoded[c]);
            for (int r = 0; r < count; r++)
                ZOrder.Interleave(encoded, _stored, r, data.AsSpan((start + r) * Width, Width));
        }

        return new FixedBytesKeys(data, Width);
    }
}

/// <summary>The sort keys of a batch's rows, one column per sort field.</summary>
internal sealed class KeyBlock(KeyColumn[] columns, int length)
{
    public KeyColumn[] Columns { get; } = columns;

    public int Length { get; } = length;
}

/// <summary>One sort field's keys for a batch's rows.</summary>
internal abstract class KeyColumn(bool[]? nulls)
{
    public bool IsNull(int row) => nulls is not null && nulls[row];

    /// <summary>Compares two non-null keys; <paramref name="other"/> is a column of the same field.</summary>
    public abstract int CompareTo(int row, KeyColumn other, int otherRow);
}

internal sealed class LongKeys(long[] values, bool[]? nulls) : KeyColumn(nulls)
{
    private readonly long[] _values = values;

    public override int CompareTo(int row, KeyColumn other, int otherRow) =>
        _values[row].CompareTo(((LongKeys)other)._values[otherRow]);
}

internal sealed class DoubleKeys(double[] values, bool[]? nulls) : KeyColumn(nulls)
{
    private readonly double[] _values = values;

    public override int CompareTo(int row, KeyColumn other, int otherRow) =>
        JavaCompare(_values[row], ((DoubleKeys)other)._values[otherRow]);

    /// <summary>Java's <c>Double.compare</c>: <c>-0</c> before <c>0</c>, every NaN equal and after everything.</summary>
    internal static int JavaCompare(double a, double b)
    {
        bool aNaN = double.IsNaN(a), bNaN = double.IsNaN(b);
        if (aNaN || bNaN)
            return aNaN == bNaN ? 0 : aNaN ? 1 : -1;
        if (a < b)
            return -1;
        if (a > b)
            return 1;
        return BitConverter.DoubleToInt64Bits(a).CompareTo(BitConverter.DoubleToInt64Bits(b));
    }
}

internal sealed class DecimalKeys(long[] high, ulong[] low, bool[]? nulls) : KeyColumn(nulls)
{
    private readonly long[] _high = high;
    private readonly ulong[] _low = low;

    public override int CompareTo(int row, KeyColumn other, int otherRow)
    {
        var o = (DecimalKeys)other;
        int c = _high[row].CompareTo(o._high[otherRow]);
        return c != 0 ? c : _low[row].CompareTo(o._low[otherRow]);
    }
}

/// <summary>Keys compared as unsigned bytes, held in one buffer.</summary>
internal sealed class BytesKeys(byte[] data, int[] offsets, bool[]? nulls) : KeyColumn(nulls)
{
    public delegate ReadOnlySpan<byte> Source(int row);

    public static BytesKeys From(int length, bool[]? nulls, Source value)
    {
        var offsets = new int[length + 1];
        int total = 0;
        for (int i = 0; i < length; i++)
        {
            if (nulls is null || !nulls[i])
                total = checked(total + value(i).Length);
        }

        var data = new byte[total];
        int at = 0;
        for (int i = 0; i < length; i++)
        {
            offsets[i] = at;
            if (nulls is null || !nulls[i])
            {
                var bytes = value(i);
                bytes.CopyTo(data.AsSpan(at));
                at += bytes.Length;
            }
        }

        offsets[length] = at;
        return new BytesKeys(data, offsets, nulls);
    }

    private ReadOnlySpan<byte> Value(int row) => data.AsSpan(offsets[row], offsets[row + 1] - offsets[row]);

    public override int CompareTo(int row, KeyColumn other, int otherRow) =>
        Math.Sign(Value(row).SequenceCompareTo(((BytesKeys)other).Value(otherRow)));
}

/// <summary>Keys of one width, never null, compared as unsigned bytes, held in one buffer.</summary>
internal sealed class FixedBytesKeys(byte[] data, int width) : KeyColumn(null)
{
    /// <summary>A row's key.</summary>
    public ReadOnlySpan<byte> Value(int row) => data.AsSpan(row * width, width);

    public override int CompareTo(int row, KeyColumn other, int otherRow) =>
        Math.Sign(Value(row).SequenceCompareTo(((FixedBytesKeys)other).Value(otherRow)));
}
