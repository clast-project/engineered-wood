// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Manifest;

/// <summary>The type of a partition spec's tuple: each field's result type, from its transform and source.</summary>
internal static class PartitionTypes
{
    /// <summary>
    /// The partition type of <paramref name="spec"/>, resolving each source field in <paramref name="schemas"/>
    /// (searched in order). Returns false when a field's type cannot be known: an unknown or multi-argument
    /// transform, or a source field no schema has.
    /// </summary>
    public static bool TryResolve(
        PartitionSpec spec, IEnumerable<Schema> schemas, out IReadOnlyList<PartitionValueType> type, out string? reason)
    {
        var schemaList = schemas as IReadOnlyList<Schema> ?? schemas.ToList();
        var fields = new List<PartitionValueType>(spec.Fields.Count);
        foreach (var field in spec.Fields)
        {
            if (field.SourceIds is { Count: > 1 } || field.Transform is UnknownTransform)
            {
                type = [];
                reason = $"partition field '{field.Name}' uses transform '{TransformName(field.Transform)}', which this library does not know";
                return false;
            }

            IcebergType? source = null;
            foreach (var schema in schemaList)
            {
                source = FindField(schema.Fields, field.SourceId)?.Type;
                if (source is not null)
                    break;
            }
            if (source is null)
            {
                type = [];
                reason = $"partition field '{field.Name}' has source field {field.SourceId}, which no schema has";
                return false;
            }

            fields.Add(new PartitionValueType(field.FieldId, field.Name, ResultType(field.Transform, source)));
        }

        type = fields;
        reason = null;
        return true;
    }

    /// <summary>The partition type of <paramref name="spec"/> in <paramref name="table"/>, current schema first.</summary>
    public static IReadOnlyList<PartitionValueType> Resolve(PartitionSpec spec, TableMetadata table)
    {
        var schemas = table.Schemas.Where(s => s.SchemaId == table.CurrentSchemaId)
            .Concat(table.Schemas.Where(s => s.SchemaId != table.CurrentSchemaId).Reverse());
        if (!TryResolve(spec, schemas, out var type, out var reason))
            throw new NotSupportedException($"Cannot write manifests for partition spec {spec.SpecId}: {reason}.");
        return type;
    }

    /// <summary>
    /// Refuses a file whose partition tuple does not fit <paramref name="partitionType"/>, its spec's type: values for
    /// an unpartitioned spec, none for a partitioned one, a missing or extra field, a value typed otherwise, or a value
    /// whose physical form the manifest cannot encode as its type (a <c>long</c> for an <c>int</c> field, a decimal
    /// with more digits than its precision), checked by the encoder's own conversion. Iceberg
    /// Java's file builders are bound to a spec and cannot build such a file. Throws <see cref="ArgumentException"/>,
    /// and <see cref="NotSupportedException"/> for a non-null fixed value, which no manifest can encode safely yet.
    /// </summary>
    public static void ThrowIfNotFit(DataFile df, IReadOnlyList<PartitionValueType> partitionType)
    {
        var partition = df.Partition;
        string spec = df.SpecId is { } id ? $"partition spec {id}" : "its partition spec";
        if (partitionType.Count == 0)
        {
            if (partition is { Values.Count: > 0 })
                throw new ArgumentException($"Data file '{df.FilePath}' has partition values, but {spec} is unpartitioned.");
            return;
        }

        if (partition is null)
            throw new ArgumentException(
                $"Data file '{df.FilePath}' has no partition values, but {spec} has {partitionType.Count} field(s).");
        if (partition.Values.Count != partitionType.Count)
            throw new ArgumentException(
                $"Data file '{df.FilePath}' has {partition.Values.Count} partition value(s); {spec} has {partitionType.Count}.");

        foreach (var t in partitionType)
        {
            if (!partition.TryGetValue(t.FieldId, out var value))
                throw new ArgumentException($"Data file '{df.FilePath}' has no value for partition field {t.FieldId} ({t.Name}) of {spec}.");
            // The physical value means something only in its own type: unscaled 123 is 1.23 as decimal(9, 2) and
            // 0.123 as decimal(9, 3), and a long is micros or nanos by its type. Refuse a value typed otherwise.
            var declared = partition.Values.First(v => v.FieldId == t.FieldId).Type;
            if (!declared.Equals(t.Type))
                throw new ArgumentException(
                    $"Data file '{df.FilePath}' has partition field {t.FieldId} ({t.Name}) typed {declared}; {spec} types it {t.Type}.");
            // Iceberg Java (1.8 on) reads a fixed partition value with a length prefix, though the spec and the
            // schema say fixed has none (apache/iceberg#17501). Either encoding would be misread by one group of
            // readers, so refuse to write one until that is settled. A null value is encoded the same either way.
            if (t.Type is FixedType && value is not null)
                throw new NotSupportedException(
                    $"Cannot write data file '{df.FilePath}': its partition field '{t.Name}' is a non-null fixed " +
                    "value, and readers disagree on how a manifest encodes fixed (apache/iceberg#17501).");
            // The conversion the manifest encoder makes, so a value it would refuse is refused before any manifest of
            // the commit is written.
            try
            {
                IcebergAvroTypes.ToAvro(value, t.Type);
            }
            catch (ArgumentException e)
            {
                throw new ArgumentException(
                    $"Data file '{df.FilePath}' has partition field {t.FieldId} ({t.Name}) of {spec} with a value it cannot hold: {e.Message}", e);
            }
        }
    }

    /// <summary>
    /// A single-argument transform's result type for a source of type <paramref name="source"/>, as a manifest
    /// stores it: <see cref="Transform.ResultType"/>, but for <c>void</c> over a type with no manifest encoding.
    /// </summary>
    public static IcebergType ResultType(Transform transform, IcebergType source) => transform switch
    {
        // A void field is always null, and the spec lets its type be the source's or int. Use int where the
        // source type has no manifest encoding (variant, geometry, geography, unknown).
        VoidTransform => source is VariantType or GeometryType or GeographyType or UnknownType or NestedType
            ? IcebergType.Int
            : source,
        UnknownTransform => throw new NotSupportedException(
            $"Transform '{TransformName(transform)}' has no known result type."),
        _ => transform.ResultType(source),
    };

    private static string TransformName(Transform t) =>
        t is UnknownTransform u ? u.Name : t.GetType().Name;

    internal static NestedField? FindField(IReadOnlyList<NestedField> fields, int id)
    {
        foreach (var f in fields)
        {
            if (f.Id == id)
                return f;
            if (f.Type is StructType s && FindField(s.Fields, id) is { } nested)
                return nested;
        }
        return null;
    }
}
