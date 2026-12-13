// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// The source column of a partition or sort field in a batch of a table's rows: a primitive column, perhaps nested in
/// structs, found by field id. Shared by <see cref="PartitionKeys"/> and <see cref="SortKeys"/>.
/// </summary>
internal static class SourceColumns
{
    /// <summary>The field-index path and type of a primitive column outside lists and maps, by id.</summary>
    public static (int[] Path, IcebergType Type)? Find(Schema schema, int id)
    {
        return Search(schema.Fields, []);

        (int[], IcebergType)? Search(IReadOnlyList<NestedField> fields, int[] parents)
        {
            for (int i = 0; i < fields.Count; i++)
            {
                var field = fields[i];
                int[] path = [.. parents, i];
                if (field.Id == id)
                    return field.Type is PrimitiveType ? (path, field.Type) : null;
                if (field.Type is StructType s && Search(s.Fields, path) is { } found)
                    return found;
            }

            return null;
        }
    }

    /// <summary>The arrays along <paramref name="path"/> in <paramref name="batch"/>: the top-level column, then each
    /// struct child down to the leaf.</summary>
    public static IArrowArray[] Arrays(RecordBatch batch, int[] path)
    {
        var arrays = new IArrowArray[path.Length];
        IArrowArray array = batch.Column(path[0]);
        arrays[0] = array;
        for (int k = 1; k < path.Length; k++)
        {
            array = ((StructArray)array).Fields[path[k]];
            arrays[k] = array;
        }

        return arrays;
    }

    /// <summary>Whether a row's source is null: the leaf, or any struct above it.</summary>
    public static bool IsNull(IArrowArray[] path, int row)
    {
        foreach (var array in path)
        {
            if (array.IsNull(row))
                return true;
        }

        return false;
    }

    /// <summary>A source column's value in a row: null when it, or any struct above it, is null.</summary>
    public static LiteralValue Read(IArrowArray[] path, IcebergType type, int row)
    {
        if (IsNull(path, row))
            return LiteralValue.Null;

        var leaf = path[path.Length - 1];
        return type switch
        {
            BooleanType => LiteralValue.Of(((BooleanArray)leaf).GetValue(row)!.Value),
            IntegerType => LiteralValue.Of(((Int32Array)leaf).GetValue(row)!.Value),
            LongType => LiteralValue.Of(((Int64Array)leaf).GetValue(row)!.Value),
            FloatType => LiteralValue.Of(((FloatArray)leaf).GetValue(row)!.Value),
            DoubleType => LiteralValue.Of(((DoubleArray)leaf).GetValue(row)!.Value),
            DecimalType d => LiteralValue.HighPrecisionDecimalOf(Unscaled((Decimal128Array)leaf, row), d.Scale),
            DateType => IcebergLiterals.DateLiteral(((Date32Array)leaf).GetValue(row)!.Value),
            TimeType => IcebergLiterals.TimeLiteral(((Time64Array)leaf).GetValue(row)!.Value),
            TimestampType or TimestamptzType => IcebergLiterals.MicrosLiteral(((TimestampArray)leaf).GetValue(row)!.Value),
            TimestampNsType or TimestamptzNsType => LiteralValue.TimestampNanosOf(((TimestampArray)leaf).GetValue(row)!.Value),
            StringType => LiteralValue.Of(((StringArray)leaf).GetString(row)),
            BinaryType => LiteralValue.Of(((BinaryArray)leaf).GetBytes(row).ToArray()),
            UuidType => LiteralValue.Of(SingleValueBinary.ReadUuid(((Apache.Arrow.Arrays.FixedSizeBinaryArray)leaf).GetBytes(row))),
            FixedType => LiteralValue.Of(((Apache.Arrow.Arrays.FixedSizeBinaryArray)leaf).GetBytes(row).ToArray()),
            _ => throw new NotSupportedException($"A {type} column cannot be read as a partition or sort source."),
        };
    }

    /// <summary>A <c>decimal(P, S)</c> value's unscaled 128-bit integer.</summary>
    public static BigInteger Unscaled(Decimal128Array array, int row)
    {
        var bytes = array.ValueBuffer.Span.Slice((array.Offset + row) * 16, 16);
#if NETSTANDARD2_0
        return new BigInteger(bytes.ToArray());
#else
        return new BigInteger(bytes, isUnsigned: false, isBigEndian: false);
#endif
    }
}
