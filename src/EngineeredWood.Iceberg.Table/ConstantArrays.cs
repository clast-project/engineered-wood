// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Values;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>Columns that hold one value in every row: identity-partition values, defaults and nulls.</summary>
internal static class ConstantArrays
{
    /// <summary>
    /// <paramref name="length"/> rows of <paramref name="value"/>, a value of <paramref name="type"/> in its Iceberg
    /// physical form (as <see cref="Manifest.PartitionData"/> holds it), or null.
    /// </summary>
    public static ArrayData Of(IcebergType type, object? value, int length)
    {
        if (value is null)
            return Nulls(type, length);

        var arrowType = IcebergArrowSchema.ToArrowType(type);
        switch (type)
        {
            case BooleanType:
            {
                var bits = new byte[(length + 7) / 8];
                if ((bool)value)
                    SetAll(bits, length);
                return Fixed(arrowType, length, bits);
            }
            case StringType:
                return Variable(arrowType, length, System.Text.Encoding.UTF8.GetBytes((string)value));
            case BinaryType or GeometryType or GeographyType:
                return Variable(arrowType, length, (byte[])value);
            default:
            {
                // Encoded once, before any row: a value that does not fit is refused even for no rows.
                var one = new byte[Width(type)];
                Write(type, value, one);
                return Repeat(arrowType, length, one.Length, span => one.CopyTo(span));
            }
        }
    }

    /// <summary>
    /// A column of <paramref name="values"/>, each a value of <paramref name="type"/> in its Iceberg physical form (as
    /// <see cref="Manifest.PartitionData"/> holds it) or null: built in one pass, not a constant array per row.
    /// </summary>
    public static ArrayData Values(IcebergType type, IReadOnlyList<object?> values)
    {
        var arrowType = IcebergArrowSchema.ToArrowType(type);
        int length = values.Count;
        var validity = new byte[(length + 7) / 8];
        int nulls = 0;
        for (int i = 0; i < length; i++)
        {
            if (values[i] is null)
                nulls++;
            else
                validity[i >> 3] |= (byte)(1 << (i & 7));
        }
        var validityBuffer = nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity);

        switch (type)
        {
            case BooleanType:
            {
                var bits = new byte[(length + 7) / 8];
                for (int i = 0; i < length; i++)
                {
                    if (values[i] is true)
                        bits[i >> 3] |= (byte)(1 << (i & 7));
                }
                return new ArrayData(arrowType, length, nulls, 0, [validityBuffer, new ArrowBuffer(bits)]);
            }
            case StringType or BinaryType or GeometryType or GeographyType:
            {
                var offsets = new byte[checked((length + 1) * 4)];
                var encoded = new byte[length][];
                int total = 0;
                for (int i = 0; i < length; i++)
                {
                    encoded[i] = values[i] switch
                    {
                        null => [],
                        string text => System.Text.Encoding.UTF8.GetBytes(text),
                        var bytes => (byte[])bytes,
                    };
                    total = checked(total + encoded[i].Length);
                    BinaryPrimitives.WriteInt32LittleEndian(offsets.AsSpan((i + 1) * 4), total);
                }
                var data = new byte[total];
                for (int i = 0, at = 0; i < length; at += encoded[i].Length, i++)
                    encoded[i].CopyTo(data, at);
                return new ArrayData(arrowType, length, nulls, 0,
                    [validityBuffer, new ArrowBuffer(offsets), new ArrowBuffer(data)]);
            }
            default:
            {
                int width = Width(type);
                var data = new byte[checked(length * width)];
                for (int i = 0; i < length; i++)
                {
                    if (values[i] is { } value)
                        Write(type, value, data.AsSpan(i * width, width));
                }
                return new ArrayData(arrowType, length, nulls, 0, [validityBuffer, new ArrowBuffer(data)]);
            }
        }
    }

    /// <summary>The bytes a value of fixed-width <paramref name="type"/> takes in its Arrow column.</summary>
    private static int Width(IcebergType type) => type switch
    {
        IntegerType or DateType or FloatType => 4,
        LongType or TimeType or TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType or DoubleType => 8,
        DecimalType or UuidType => 16,
        FixedType f => f.Length,
        _ => throw new NotSupportedException($"A constant {type} column is not supported."),
    };

    /// <summary>Writes <paramref name="value"/>, of fixed-width <paramref name="type"/>, as its Arrow column holds it.</summary>
    private static void Write(IcebergType type, object value, Span<byte> span)
    {
        switch (type)
        {
            case IntegerType or DateType:
                BinaryPrimitives.WriteInt32LittleEndian(span, (int)value);
                break;
            case LongType or TimeType or TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType:
                BinaryPrimitives.WriteInt64LittleEndian(span, (long)value);
                break;
            case FloatType:
                BinaryPrimitives.WriteInt32LittleEndian(span, SingleToInt32Bits((float)value));
                break;
            case DoubleType:
                BinaryPrimitives.WriteInt64LittleEndian(span, BitConverter.DoubleToInt64Bits((double)value));
                break;
            case DecimalType:
            {
                byte[] unscaled = ((BigInteger)value).ToByteArray(); // little-endian two's complement
                if (unscaled.Length > 16)
                    throw new InvalidDataException($"Decimal value {value} does not fit {type}.");
                span.Fill((unscaled[unscaled.Length - 1] & 0x80) != 0 ? (byte)0xFF : (byte)0);
                unscaled.CopyTo(span);
                break;
            }
            case UuidType:
                SingleValueBinary.UuidBytes((Guid)value).CopyTo(span);
                break;
            case FixedType f:
            {
                byte[] bytes = (byte[])value;
                if (bytes.Length != f.Length)
                    throw new InvalidDataException($"A {type} value holds {bytes.Length} bytes.");
                bytes.CopyTo(span);
                break;
            }
            default:
                throw new NotSupportedException($"A constant {type} column is not supported.");
        }
    }

    /// <summary>
    /// <paramref name="length"/> rows of a field's <c>initial-default</c>, which must be set: a primitive value, or
    /// <c>{}</c> for a struct, whose rows are then non-null and whose fields take their own defaults.
    /// </summary>
    public static ArrayData Default(NestedField field, int length)
    {
        var json = field.InitialDefault!.Value;
        if (json.ValueKind == JsonValueKind.Null)
            return Nulls(field.Type, length);

        if (field.Type is StructType st)
        {
            // The spec allows a struct only null or {} as a default (and Java writes no other).
            if (json.ValueKind != JsonValueKind.Object || json.EnumerateObject().Any())
                throw new InvalidDataException(
                    $"Field {field.Id} ({field.Name}) has initial-default {json.GetRawText()}; a struct's may only be null or {{}}.");
            if (st.Fields.Count == 0)
                throw new NotSupportedException(
                    $"Field {field.Id} ({field.Name}) is a struct with no fields and initial-default {{}}; a non-null " +
                    "struct with no fields has no Arrow type, so it is not read.");
            var children = st.Fields.Select(f => Missing(f, length)).ToList();
            return new ArrayData(IcebergArrowSchema.ToArrowType(st), length, 0, 0, [ArrowBuffer.Empty], children);
        }

        if (field.Type is NestedType)
            throw new InvalidDataException(
                $"Field {field.Id} ({field.Name}) is a {field.Type} with initial-default {json.GetRawText()}; only a null one is allowed.");

        return Of(field.Type, Physical(field.Type, SingleValueJson.Parse(field.Type, json)), length);
    }

    /// <summary>
    /// <paramref name="length"/> rows of a field a data file does not have: its <c>initial-default</c>, else null.
    /// </summary>
    /// <exception cref="InvalidDataException">The field is required and has no default.</exception>
    public static ArrayData Missing(NestedField field, int length)
    {
        // An explicit null default is no default (as Iceberg Java reads one): a required field still has no value.
        if (field.InitialDefault is { } json && json.ValueKind != JsonValueKind.Null)
            return Default(field, length);
        if (field.IsRequired)
            throw new InvalidDataException(
                $"Required field {field.Id} ({field.Name}) is missing from a data file and has no non-null initial-default.");
        return Nulls(field.Type, length);
    }

    /// <summary><paramref name="length"/> null rows of <paramref name="type"/>.</summary>
    public static ArrayData Nulls(IcebergType type, int length) => Nulls(IcebergArrowSchema.ToArrowType(type), length);

    private static ArrayData Nulls(A.IArrowType type, int length)
    {
        if (type is A.NullType)
            return new ArrayData(type, length, length, 0, []);

        var validity = new ArrowBuffer(new byte[(length + 7) / 8]);
        switch (type)
        {
            case A.StructType st:
                return new ArrayData(type, length, length, 0, [validity],
                    st.Fields.Select(f => Nulls(f.DataType, length)).ToList());
            case Apache.Arrow.ExtensionType extension:
            {
                // Laid out as its storage, under the extension type.
                var storage = Nulls(extension.StorageType, length);
                return new ArrayData(type, length, length, 0, storage.Buffers, storage.Children);
            }
            case A.MapType map:
                return new ArrayData(type, length, length, 0, [validity, ZeroOffsets(length)],
                    [Nulls(map.KeyValueType, 0)]);
            case A.ListType list:
                return new ArrayData(type, length, length, 0, [validity, ZeroOffsets(length)],
                    [Nulls(list.ValueDataType, 0)]);
            case A.StringType or A.BinaryType:
                return new ArrayData(type, length, length, 0, [validity, ZeroOffsets(length), ArrowBuffer.Empty]);
            case A.FixedWidthType fixedWidth:
                int bits = fixedWidth.BitWidth;
                return new ArrayData(type, length, length, 0,
                    [validity, new ArrowBuffer(new byte[bits == 1 ? (length + 7) / 8 : checked(length * (bits / 8))])]);
            default:
                throw new NotSupportedException($"A null {type.Name} column is not supported.");
        }
    }

    /// <summary>A value of <paramref name="type"/> in its Iceberg physical form.</summary>
    internal static object? Physical(IcebergType type, LiteralValue value)
    {
        if (value.IsNull)
            return null;
        value = IcebergLiterals.Coerce(type, value);
        return type switch
        {
            BooleanType => value.AsBoolean,
            IntegerType => value.AsInt32,
            LongType => value.AsInt64,
            FloatType => value.AsFloat,
            DoubleType => value.AsDouble,
            DecimalType => value.AsHighPrecisionDecimal.UnscaledValue,
            DateType => IcebergLiterals.ToEpochDays(type, value),
            TimeType => IcebergLiterals.ToTimeMicros(type, value),
            TimestampType or TimestamptzType => IcebergLiterals.ToEpochMicros(type, value),
            TimestampNsType or TimestamptzNsType => IcebergLiterals.ToEpochNanos(type, value),
            StringType => value.AsString,
            UuidType => value.AsGuid,
            FixedType or BinaryType or GeometryType or GeographyType => value.AsBinary,
            _ => throw new NotSupportedException($"A constant {type} value is not supported."),
        };
    }

    private static ArrayData Repeat(A.IArrowType type, int length, int width, SpanAction write)
    {
        var values = new byte[checked(length * width)];
        if (length > 0)
        {
            write(values.AsSpan(0, width));
            for (int i = 1; i < length; i++)
                values.AsSpan(0, width).CopyTo(values.AsSpan(i * width, width));
        }
        return Fixed(type, length, values);
    }

    private static ArrayData Fixed(A.IArrowType type, int length, byte[] values) =>
        new(type, length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(values)]);

    private static ArrayData Variable(A.IArrowType type, int length, byte[] value)
    {
        var offsets = new byte[checked((length + 1) * 4)];
        for (int i = 0; i <= length; i++)
            BinaryPrimitives.WriteInt32LittleEndian(offsets.AsSpan(i * 4), checked(i * value.Length));
        var data = new byte[checked(length * value.Length)];
        for (int i = 0; i < length; i++)
            value.CopyTo(data, i * value.Length);
        return new ArrayData(type, length, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(offsets), new ArrowBuffer(data)]);
    }

    private static ArrowBuffer ZeroOffsets(int length) => new(new byte[checked((length + 1) * 4)]);

    private static void SetAll(byte[] bits, int length)
    {
        for (int i = 0; i < length; i++)
            bits[i >> 3] |= (byte)(1 << (i & 7));
    }

    private static int SingleToInt32Bits(float value) => BitConverter.ToInt32(BitConverter.GetBytes(value), 0);

    private delegate void SpanAction(Span<byte> span);
}
