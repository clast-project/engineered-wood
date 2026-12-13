// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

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

            var (path, type) = SourceColumns.Find(schema, field.SourceId)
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
            arrays[f] = SourceColumns.Arrays(batch, path);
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
                    var transformed = field.Transform.Apply(source.Type, SourceColumns.Read(arrays[f], source.Type, row));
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
