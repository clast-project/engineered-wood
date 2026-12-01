// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// Each row's partition under a spec: its partition fields' transforms applied to their source columns, which may be
/// nested in structs (a source under a null struct is null).
/// </summary>
internal sealed class PartitionKeys
{
    private readonly PartitionSpec _spec;
    private readonly Source[] _sources;

    /// <exception cref="NotSupportedException">A partition field's transform cannot be evaluated: an unknown or
    /// multi-argument one.</exception>
    /// <exception cref="ArgumentException">A source column is missing, is not a primitive outside lists and maps, or
    /// does not take its transform; a <c>void</c> field's source may be anything, or dropped.</exception>
    public PartitionKeys(TableMetadata table, Schema schema, PartitionSpec spec)
    {
        _spec = spec;
        _sources = new Source[spec.Fields.Count];
        for (int i = 0; i < spec.Fields.Count; i++)
        {
            var field = spec.Fields[i];
            // v3 may spell a single source as "source-ids": [id], which SourceId already holds.
            bool multiArgument = field.SourceIds is { Count: > 1 };
            if (multiArgument || field.Transform is UnknownTransform)
                throw new NotSupportedException(
                    $"Partition field {field.FieldId} ({field.Name}) has transform {Serialization.TransformConverter.Format(field.Transform)}" +
                    (multiArgument ? " over several source columns" : "") + ", which this writer cannot evaluate.");
            if (field.Transform is VoidTransform)
            {
                // Always null, so its source is not read: it may since have been dropped, and its type is the one the
                // manifests give the field, resolved through earlier schemas as the manifest codec resolves it.
                _sources[i] = new Source(null, IcebergType.Unknown, VoidType(table, spec, field));
                continue;
            }

            var (path, type) = Find(schema, field.SourceId)
                ?? throw new ArgumentException(
                    $"Partition field {field.FieldId} ({field.Name}) has source column {field.SourceId}, which is not a " +
                    "primitive column outside lists and maps in the current schema.");
            if (!field.Transform.CanTransform(type))
                throw new ArgumentException(
                    $"Partition field {field.FieldId} ({field.Name}): transform {Serialization.TransformConverter.Format(field.Transform)} " +
                    $"does not apply to its source column's type {type}.");
            _sources[i] = new Source(path, type, field.Transform.ResultType(type));
        }
    }

    /// <summary>Whether the spec has partition fields, and so each file a partition tuple.</summary>
    public bool IsPartitioned => _spec.Fields.Count > 0;

    /// <summary>
    /// Whether a partition's files go in a directory of their own: unless every field is <c>void</c>, as in a v1 table
    /// whose partition fields were dropped. Java's <c>PartitionSpec.isPartitioned</c> says so, and Spark then writes
    /// the files in the data directory itself, each still with its tuple of nulls.
    /// </summary>
    public bool HasDirectories => _spec.Fields.Any(f => f.Transform is not VoidTransform);

    /// <summary>The partition of each row of <paramref name="batch"/>, a batch in the write schema's Arrow form.</summary>
    public PartitionData[] Of(RecordBatch batch)
    {
        var result = new PartitionData[batch.Length];
        var arrays = new IArrowArray[_sources.Length][];
        for (int f = 0; f < _sources.Length; f++)
        {
            var path = _sources[f].Path;
            if (path is null)
                continue;
            arrays[f] = new IArrowArray[path.Length];
            IArrowArray array = batch.Column(path[0]);
            arrays[f][0] = array;
            for (int k = 1; k < path.Length; k++)
            {
                array = ((StructArray)array).Fields[path[k]];
                arrays[f][k] = array;
            }
        }

        // Consecutive rows usually share a partition: reuse the last one's tuple.
        PartitionData? previous = null;
        var values = new PartitionValue[_sources.Length];
        for (int row = 0; row < batch.Length; row++)
        {
            for (int f = 0; f < _sources.Length; f++)
            {
                var source = _sources[f];
                var field = _spec.Fields[f];
                object? value = null;
                if (source.Path is not null)
                {
                    var transformed = field.Transform.Apply(source.Type, Read(arrays[f], source.Type, row));
                    value = ConstantArrays.Physical(source.ResultType, transformed);
                }

                values[f] = new PartitionValue(field.FieldId, field.Name, source.ResultType, value);
            }

            var partition = new PartitionData(values);
            if (previous is not null && previous.Equals(partition))
            {
                result[row] = previous;
            }
            else
            {
                result[row] = partition;
                previous = partition;
                values = new PartitionValue[_sources.Length];
            }
        }

        return result;
    }

    /// <summary>A source column's value in a row: null when it, or any struct above it, is null.</summary>
    private static LiteralValue Read(IArrowArray[] path, IcebergType type, int row)
    {
        foreach (var array in path)
        {
            if (array.IsNull(row))
                return LiteralValue.Null;
        }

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
            _ => throw new NotSupportedException($"A {type} column cannot be a partition source here."),
        };
    }

    private static BigInteger Unscaled(Decimal128Array array, int row)
    {
        var bytes = array.ValueBuffer.Span.Slice((array.Offset + row) * 16, 16);
#if NETSTANDARD2_0
        return new BigInteger(bytes.ToArray());
#else
        return new BigInteger(bytes, isUnsigned: false, isBigEndian: false);
#endif
    }

    /// <summary>The field-index path and type of a primitive column outside lists and maps, by id.</summary>
    private static (int[] Path, IcebergType Type)? Find(Schema schema, int id)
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

    /// <summary>The type of a <c>void</c> field's values, as the table's manifests give it.</summary>
    private static IcebergType VoidType(TableMetadata table, PartitionSpec spec, PartitionField field)
    {
        // The current schema first, then the others newest first; a source no schema has leaves the type int, which
        // the spec allows any void field.
        var schemas = table.Schemas.Where(s => s.SchemaId == table.CurrentSchemaId)
            .Concat(table.Schemas.Where(s => s.SchemaId != table.CurrentSchemaId).Reverse());
        return PartitionTypes.TryResolve(new PartitionSpec(spec.SpecId, [field]), schemas, out var types, out _)
            ? types[0].Type
            : IcebergType.Int;
    }

    /// <summary>A partition field's source: its field-index path (null for a <c>void</c> field, which reads none),
    /// its type, and the field's result type.</summary>
    private readonly record struct Source(int[]? Path, IcebergType Type, IcebergType ResultType);
}
