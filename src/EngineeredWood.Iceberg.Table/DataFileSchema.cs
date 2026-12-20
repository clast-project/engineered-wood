// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Parquet.Schema;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// What <see cref="FileProjection"/> needs to know about a data file's schema, whatever its format: its top-level
/// columns with their field ids, whether it carries field ids at all, and whether a timestamp column's own annotation
/// says if it is adjusted to UTC.
/// </summary>
internal sealed class DataFileSchema
{
    private readonly Func<int, bool> _logicalTimestamp;

    private DataFileSchema(IReadOnlyList<(string Name, int? FieldId)> columns, bool hasIds, Func<int, bool> logicalTimestamp)
    {
        Columns = columns;
        HasIds = hasIds;
        _logicalTimestamp = logicalTimestamp;
    }

    /// <summary>The file's top-level columns, in order, with the field id each carries.</summary>
    public IReadOnlyList<(string Name, int? FieldId)> Columns { get; }

    /// <summary>Whether any column of the file, at any depth, carries a field id.</summary>
    public bool HasIds { get; }

    /// <summary>
    /// Whether the column with field id <paramref name="fieldId"/> is a timestamp whose annotation in the file says
    /// whether it is adjusted to UTC, so the file, not the table, says which of timestamp and timestamptz it holds.
    /// </summary>
    public bool HasLogicalTimestamp(int fieldId) => HasIds && _logicalTimestamp(fieldId);

    /// <summary>A Parquet file's schema. A column annotated with the logical TIMESTAMP type says its own zone.</summary>
    public static DataFileSchema Of(SchemaDescriptor schema) =>
        new(
            schema.Root.Children.Select(c => (c.Name, c.FieldId)).ToList(),
            AnyIds(schema.Root),
            id => schema.FindFieldId(id)?.Element.LogicalType is LogicalType.TimestampType);

    /// <summary>
    /// A file read as Arrow batches of <paramref name="schema"/>, whose fields carry their ids under
    /// <see cref="IcebergArrowSchema.FieldIdKey"/>, as <see cref="AvroDataFile"/> and <see cref="OrcDataFile"/> give
    /// them. The table says whether a timestamp is adjusted to UTC, as Iceberg Java's Avro and ORC readers let it.
    /// </summary>
    public static DataFileSchema Of(Apache.Arrow.Schema schema) =>
        new(
            schema.FieldsList.Select(f => (f.Name, FieldId(f))).ToList(),
            schema.FieldsList.Any(AnyIds),
            static _ => false);

    /// <summary>The field id an Arrow field carries, or null.</summary>
    public static int? FieldId(Apache.Arrow.Field field) =>
        field.Metadata is { } metadata && metadata.TryGetValue(IcebergArrowSchema.FieldIdKey, out string? text)
            ? int.Parse(text, NumberStyles.Integer, CultureInfo.InvariantCulture)
            : null;

    private static bool AnyIds(SchemaNode node)
    {
        foreach (var child in node.Children)
        {
            if (child.FieldId is not null || AnyIds(child))
                return true;
        }
        return false;
    }

    private static bool AnyIds(Apache.Arrow.Field field)
    {
        if (FieldId(field) is not null)
            return true;
        return field.DataType switch
        {
            Apache.Arrow.Types.StructType s => s.Fields.Any(AnyIds),
            Apache.Arrow.Types.MapType m => AnyIds(m.KeyField) || AnyIds(m.ValueField),
            Apache.Arrow.Types.ListType l => AnyIds(l.ValueField),
            _ => false,
        };
    }
}
