// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.TableFormat;

/// <summary>A MERGE key as bytes: each key value length-prefixed, so equal keys and only those encode equally.</summary>
internal static class MergeKeys
{
    /// <summary>Row <paramref name="row"/>'s key across <paramref name="columns"/>, or null when any part is NULL
    /// (a NULL key matches nothing). Both sides of a MERGE hold each key in the same table type, but not always in
    /// the same Arrow type: a source may supply a <c>timestamp</c> in milliseconds against the table's
    /// microseconds, or (under a host's codec) a decimal or integer at another width. So each value is encoded in
    /// one form per table type: integers, signed or unsigned, as 64 bits; dates as milliseconds; timestamps and times
    /// of day as microseconds plus any nanoseconds; floating-point values, of any width, as doubles; decimals by value
    /// whatever their width and scale. Floating-point zeros and NaNs are canonicalized too, since SQL takes
    /// <c>-0.0 = 0.0</c> and Spark <c>NaN = NaN</c>. Any other fixed-width value is compared by its raw bytes.</summary>
    public static byte[]? Encode(IArrowArray[] columns, int row)
    {
        Span<byte> scratch = stackalloc byte[32];
        int length = 0;
        foreach (var column in columns)
        {
            if (column.IsNull(row))
                return null;
            length += 4 + Value(column, row, scratch).Length;
        }

        var key = new byte[length];
        int at = 0;
        foreach (var column in columns)
        {
            var value = Value(column, row, scratch);
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(key.AsSpan(at), value.Length);
            value.CopyTo(key.AsSpan(at + 4));
            at += 4 + value.Length;
        }
        return key;
    }

    private static ReadOnlySpan<byte> Value(IArrowArray column, int row, Span<byte> scratch)
    {
        switch (column)
        {
            case Int8Array i8:
                return Int64(i8.GetValue(row)!.Value, scratch);
            case Int16Array i16:
                return Int64(i16.GetValue(row)!.Value, scratch);
            case Int32Array i32:
                return Int64(i32.GetValue(row)!.Value, scratch);
            case Int64Array i64:
                return Int64(i64.GetValue(row)!.Value, scratch);
            case UInt8Array u8:
                return Int64(u8.GetValue(row)!.Value, scratch);
            case UInt16Array u16:
                return Int64(u16.GetValue(row)!.Value, scratch);
            case UInt32Array u32:
                return Int64(u32.GetValue(row)!.Value, scratch);
            case UInt64Array u64:
            {
                ulong value = u64.GetValue(row)!.Value;
                if (value <= long.MaxValue)
                    return Int64((long)value, scratch);
                // Equal to no signed value: nine bytes, so it never encodes as a 64-bit integer does.
                System.Buffers.Binary.BinaryPrimitives.WriteUInt64LittleEndian(scratch, value);
                scratch[8] = 1;
                return scratch.Slice(0, 9);
            }
            case Date32Array d32:
                return Int64(d32.GetValue(row)!.Value * 86_400_000L, scratch);
            case Date64Array d64:
                return Int64(d64.GetValue(row)!.Value, scratch);
            case TimestampArray ts:
                return Micros(ts.GetValue(row)!.Value, ((Apache.Arrow.Types.TimestampType)ts.Data.DataType).Unit, ts, scratch);
            case Time32Array t32: // seconds or milliseconds
                return Micros(t32.GetValue(row)!.Value, ((Apache.Arrow.Types.Time32Type)t32.Data.DataType).Unit, t32, scratch);
            case Time64Array t64: // microseconds or nanoseconds
                return Micros(t64.GetValue(row)!.Value, ((Apache.Arrow.Types.Time64Type)t64.Data.DataType).Unit, t64, scratch);
            case Apache.Arrow.Arrays.FixedSizeBinaryArray dec when dec.Data.DataType is
                Apache.Arrow.Types.Decimal32Type or Apache.Arrow.Types.Decimal64Type
                or Apache.Arrow.Types.Decimal128Type or Apache.Arrow.Types.Decimal256Type:
            {
                // By value, whatever the width and scale: the unscaled integer with its trailing zeros moved into
                // the scale, so 1.00 at scale 2 and 1.000 at scale 3 are both (1, 0). (The bytes are little-endian
                // two's complement at the type's width, as BigInteger reads them.)
                int scale = dec.Data.DataType switch
                {
                    Apache.Arrow.Types.Decimal32Type t => t.Scale,
                    Apache.Arrow.Types.Decimal64Type t => t.Scale,
                    Apache.Arrow.Types.Decimal128Type t => t.Scale,
                    Apache.Arrow.Types.Decimal256Type t => t.Scale,
                    _ => 0,
                };
                var value = new System.Numerics.BigInteger(dec.GetBytes(row).ToArray());
                if (value.IsZero)
                    scale = 0;
                while (scale > 0)
                {
                    var quotient = System.Numerics.BigInteger.DivRem(value, 10, out var remainder);
                    if (!remainder.IsZero)
                        break;
                    value = quotient;
                    scale--;
                }
                byte[] unscaled = value.ToByteArray();
                var encoded = new byte[4 + unscaled.Length];
                System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(encoded, scale);
                unscaled.CopyTo(encoded, 4);
                return encoded;
            }
            case BooleanArray b:
                scratch[0] = b.GetValue(row) == true ? (byte)1 : (byte)0;
                return scratch.Slice(0, 1);
            case FloatArray f:
                return Double(f.GetValue(row)!.Value, scratch); // widened exactly, so a float equals the same double
            case DoubleArray d:
                return Double(d.GetValue(row)!.Value, scratch);
#if NET6_0_OR_GREATER
            case HalfFloatArray h: // Apache.Arrow has no half-float array before .NET 6
                return Double((double)h.GetValue(row)!.Value, scratch);
#endif
            case BinaryArray binary: // and StringArray
                return binary.GetBytes(row);
            case LargeBinaryArray large: // and LargeStringArray
                return large.GetBytes(row);
            case BinaryViewArray view: // and StringViewArray
                return view.GetBytes(row);
            case Apache.Arrow.Arrays.FixedSizeBinaryArray fixedSize: // and the decimals
                return fixedSize.GetBytes(row);
        }

        if (column.Data.DataType is Apache.Arrow.Types.FixedWidthType { BitWidth: >= 8 } fixedWidth)
        {
            int width = fixedWidth.BitWidth / 8;
            return column.Data.Buffers[1].Span.Slice((column.Data.Offset + row) * width, width);
        }
        throw new NotSupportedException(
            $"MERGE cannot compare keys of Arrow type {column.Data.DataType.Name}.");
    }

    private static ReadOnlySpan<byte> Int64(long value, Span<byte> scratch)
    {
        System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(scratch, value);
        return scratch.Slice(0, 8);
    }

    private static ReadOnlySpan<byte> Double(double value, Span<byte> scratch)
    {
        value = double.IsNaN(value) ? double.NaN : value == 0d ? 0d : value;
        System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(scratch, BitConverter.DoubleToInt64Bits(value));
        return scratch.Slice(0, 8);
    }

    // A timestamp or a time of day in any unit, as microseconds plus the nanoseconds left over (0 to 999).
    private static ReadOnlySpan<byte> Micros(
        long value, Apache.Arrow.Types.TimeUnit unit, IArrowArray column, Span<byte> scratch)
    {
        long micros, nanos = 0;
        try
        {
            switch (unit)
            {
                case Apache.Arrow.Types.TimeUnit.Second: micros = checked(value * 1_000_000); break;
                case Apache.Arrow.Types.TimeUnit.Millisecond: micros = checked(value * 1_000); break;
                case Apache.Arrow.Types.TimeUnit.Microsecond: micros = value; break;
                default:
                    micros = value / 1_000;
                    nanos = value % 1_000;
                    if (nanos < 0)
                    {
                        micros--;
                        nanos += 1_000;
                    }
                    break;
            }
        }
        catch (OverflowException)
        {
            throw new ArgumentException(
                $"MERGE: the key value {value} ({column.Data.DataType.Name}) is outside the range of a value in "
                + "microseconds.");
        }
        System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(scratch, micros);
        System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(scratch.Slice(8), nanos);
        return scratch.Slice(0, 16);
    }
}

/// <summary>Compares MERGE keys by content.</summary>
internal sealed class MergeKeyComparer : IEqualityComparer<byte[]>
{
    public static readonly MergeKeyComparer Instance = new();

    public bool Equals(byte[]? x, byte[]? y) =>
        ReferenceEquals(x, y) || (x is not null && y is not null && x.AsSpan().SequenceEqual(y));

    public int GetHashCode(byte[] key)
    {
        unchecked
        {
            uint hash = 2166136261;
            foreach (byte b in key)
                hash = (hash ^ b) * 16777619;
            return (int)hash;
        }
    }
}
