// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.TableFormat;

/// <summary>
/// The extremes of a MERGE's source keys, from which a table format builds the key-range predicate that prunes the
/// target files no source key can match (Delta Lake's #578, Iceberg's #1108). Only the rows are found here; each
/// format turns the two values into literals of the kind its file statistics decode to.
/// </summary>
internal static class MergeKeyRange
{
    /// <summary>
    /// The rows holding the least and the greatest non-null value of a MERGE's source key, for an Arrow form whose raw
    /// values order as its table type does (integers, dates, microsecond timestamps and decimals); null for any other
    /// form, or when every value is null. A timestamp in another unit is not bounded: it would decode wrongly.
    /// </summary>
    public static (int Min, int Max)? Extremes(IArrowArray array) => array switch
    {
        Int8Array a => PrimitiveExtremes(a),
        Int16Array a => PrimitiveExtremes(a),
        Int32Array a => PrimitiveExtremes(a),
        Int64Array a => PrimitiveExtremes(a),
        Date32Array a => PrimitiveExtremes(a),
        TimestampArray a when ((Apache.Arrow.Types.TimestampType)a.Data.DataType).Unit
            == Apache.Arrow.Types.TimeUnit.Microsecond => PrimitiveExtremes(a),
        Decimal32Array a => DecimalExtremes(a, a.ValueBuffer, 4),
        Decimal64Array a => DecimalExtremes(a, a.ValueBuffer, 8),
        Decimal128Array a => DecimalExtremes(a, a.ValueBuffer, 16),
        Decimal256Array a => DecimalExtremes(a, a.ValueBuffer, 32),
        _ => null,
    };

    private static (int Min, int Max)? PrimitiveExtremes<T>(PrimitiveArray<T> a)
        where T : struct, IEquatable<T>, IComparable<T>
    {
        var values = a.Values;
        int min = -1, max = -1;
        for (int i = 0; i < a.Length; i++)
        {
            if (a.IsNull(i))
                continue;
            if (min < 0 || values[i].CompareTo(values[min]) < 0)
                min = i;
            if (max < 0 || values[i].CompareTo(values[max]) > 0)
                max = i;
        }
        return min < 0 ? null : (min, max);
    }

    // Unscaled two's-complement little-endian values of one width; all of one scale, the table's.
    private static (int Min, int Max)? DecimalExtremes(IArrowArray a, ArrowBuffer buffer, int width)
    {
        var data = buffer.Span.Slice(a.Data.Offset * width, a.Length * width);
        int min = -1, max = -1;
        for (int i = 0; i < a.Length; i++)
        {
            if (a.IsNull(i))
                continue;
            var value = data.Slice(i * width, width);
            if (min < 0 || CompareSigned(value, data.Slice(min * width, width)) < 0)
                min = i;
            if (max < 0 || CompareSigned(value, data.Slice(max * width, width)) > 0)
                max = i;
        }
        return min < 0 ? null : (min, max);
    }

    // The most significant word decides the sign, so it compares signed and the lower words unsigned.
    private static int CompareSigned(ReadOnlySpan<byte> x, ReadOnlySpan<byte> y)
    {
        if (x.Length == 4)
        {
            return System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(x)
                .CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(y));
        }
        int top = x.Length - 8;
        int c = System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(x.Slice(top))
            .CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(y.Slice(top)));
        for (int w = top - 8; c == 0 && w >= 0; w -= 8)
        {
            c = System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(x.Slice(w, 8))
                .CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(y.Slice(w, 8)));
        }
        return c;
    }
}
