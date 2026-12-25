// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.TableFormat;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// The schema change <see cref="MergeOptions.MergeSchema"/> makes, as Spark 4.1's <c>MERGE WITH SCHEMA EVOLUTION</c> makes
/// it to an Iceberg 1.12 table (measured, #1121). See <see cref="IcebergTable.MergeAsync"/>.
/// </summary>
/// <remarks>
/// <para>The columns that evolve the schema are the source columns an update or insert writes under their own name: every
/// one for <c>*</c>, those of a column list, and an assignment <c>c = source.c</c>. Any other assignment
/// (<c>c = source.c + 1</c>) stores its value in the column the table has, and evolves nothing.</para>
/// <para>Spark commits the schema first and the rows in a second commit, so its schema stays changed when the MERGE then
/// fails. Here one commit holds both. The new columns' field ids are in the data files already, so the change is carried
/// to a table another writer has changed only if its schema is still the one the MERGE read, or already the evolved one.
/// </para>
/// </remarks>
internal sealed class MergeSchemaEvolution
{
    private readonly IReadOnlyList<NestedField> _columns;
    private readonly Schema _base;
    private readonly int _baseLastColumnId;

    private MergeSchemaEvolution(
        TableMetadata metadata, Schema schema, IReadOnlyList<NestedField> columns)
    {
        _columns = columns;
        _base = schema;
        _baseLastColumnId = metadata.LastColumnId;
        Metadata = columns.Count == 0 ? metadata : Evolve(metadata);
        Schema = MergeOperation.CurrentSchema(Metadata);
        AddedColumns = new HashSet<string>(
            Schema.Fields.Select(f => f.Name).Except(schema.Fields.Select(f => f.Name)), StringComparer.Ordinal);
    }

    /// <summary>The table's metadata with the schema evolved; the table's own when nothing needed to change.</summary>
    public TableMetadata Metadata { get; }

    /// <summary><see cref="Metadata"/>'s current schema.</summary>
    public Schema Schema { get; }

    /// <summary>The table's schema before the change.</summary>
    public Schema Base => _base;

    /// <summary>Whether the schema changes; if not, the MERGE commits as a plain one, which another writer's schema
    /// change stops only if it replaced a column the MERGE wrote (#1284).</summary>
    public bool ChangesSchema => !ReferenceEquals(Schema, _base);

    /// <summary>The top-level columns the evolution adds.</summary>
    public ISet<string> AddedColumns { get; }

    /// <summary>
    /// Whether the table lets a MERGE evolve its schema: unless <c>write.spark.auto-schema-evolution.enabled</c> is there and
    /// not <c>true</c>. Spark then runs <c>MERGE WITH SCHEMA EVOLUTION</c> as a plain MERGE (measured), and so does this.
    /// </summary>
    public static bool IsEnabled(TableMetadata metadata) =>
        !metadata.Properties.TryGetValue("write.spark.auto-schema-evolution.enabled", out var value)
        || string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);

    /// <exception cref="ArgumentException">A source column's name differs from a table column's only in case, or is a
    /// metadata column's.</exception>
    /// <exception cref="InvalidOperationException">A new column's type needs a later format version than the table's.</exception>
    /// <exception cref="NotSupportedException">A written source column's type has no Iceberg type.</exception>
    public static MergeSchemaEvolution Create(
        MergeOptions options, TableMetadata metadata, Schema schema, Apache.Arrow.Schema source)
    {
        // MergePlan.Create refuses what is malformed here (a null list or action, an unknown column).
        var written = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (action, table) in (options.WhenMatched ?? []).Select(a => (a, (Schema?)schema))
            .Concat((options.WhenNotMatched ?? []).Select(a => (a, (Schema?)null))))
        {
            if (action is null || action.Kind == MergeActionKind.Delete)
                continue;
            written.UnionWith(
                action.Assignments?.Where(a => SourceColumn(a.Value, table, source) is { } from
                    && source.GetFieldByIndex(from).Name == a.Column).Select(a => a.Column)
                ?? action.Columns
                ?? source.FieldsList.Select(f => f.Name));
        }

        var columns = new List<NestedField>();
        foreach (var field in source.FieldsList)
        {
            if (!written.Contains(field.Name))
                continue;
            var existing = schema.Fields.FirstOrDefault(f => f.Name == field.Name);
            if (existing is null || !StoreAssignment.SameType(field.DataType, IcebergArrowSchema.ToArrowType(existing.Type)))
                columns.Add(new NestedField(0, field.Name, ColumnType(field.DataType, field.Name), IsRequired: false));
        }
        return new MergeSchemaEvolution(metadata, schema, columns);
    }

    /// <summary>
    /// The position of the source column <paramref name="value"/> is (<c>source.c</c>, or a bare <c>c</c> that
    /// <paramref name="table"/>, the schema before the MERGE, does not have), or null when it is anything else. An insert
    /// sees no target row, so its <paramref name="table"/> is null: every bare name is the source's (measured).
    /// </summary>
    public static int? SourceColumn(Expression value, Schema? table, Apache.Arrow.Schema source)
    {
        if (value is not UnboundReference reference)
            return null;
        string? name = reference.NameParts switch
        {
            [MergeOperation.SourceName, var column] => column,
            [var column] when column is not (MergeOperation.SourceName or MergeOperation.TargetName)
                && table?.Fields.Any(f => f.Name == column) != true => column,
            _ => null,
        };
        int index = name is null ? -1 : source.FieldsList.ToList().FindIndex(f => f.Name == name);
        return index < 0 ? null : index;
    }

    /// <summary>The schema change for the table an attempt to commit finds (<c>SnapshotProducer.SchemaChange</c>).</summary>
    /// <exception cref="CommitValidationException">Another writer changed the table's schema to something else.</exception>
    public TableMetadata Apply(TableMetadata current)
    {
        var schema = MergeOperation.CurrentSchema(current);
        if (MetadataBuilder.SameSchema(schema, Schema))
            return current; // another MERGE made the same change, ids included
        if (!MetadataBuilder.SameSchema(schema, _base) || current.LastColumnId != _baseLastColumnId)
        {
            throw new CommitValidationException(
                $"Cannot commit the MERGE's schema change to table {current.TableUuid}: its schema was changed since the MERGE " +
                "read it, and the data files written hold the field ids the MERGE gave its new columns. Run the MERGE again.");
        }
        return Evolve(current);
    }

    private TableMetadata Evolve(TableMetadata metadata) => new SchemaUpdate(metadata).UnionByName(_columns).Apply();

    /// <summary>
    /// The type a new column takes from the source's: <see cref="MergeOperation.MergePlan.SourceType"/>'s, but with a nested
    /// field, element or value the source declares not null required, as Spark adds it (measured).
    /// </summary>
    private static IcebergType ColumnType(A.IArrowType type, string name)
    {
        switch (type)
        {
            case A.StructType s:
                return new StructType(s.Fields
                    .Select(f => new NestedField(0, f.Name, ColumnType(f.DataType, name), IsRequired: !f.IsNullable)).ToList());
            case A.ListType l:
                return new ListType(0, ColumnType(l.ValueDataType, name), ElementRequired: !l.ValueField.IsNullable);
            case A.MapType m:
                return new MapType(
                    0, ColumnType(m.KeyField.DataType, name), 0, ColumnType(m.ValueField.DataType, name),
                    ValueRequired: !m.ValueField.IsNullable);
        }
        var primitive = MergeOperation.MergePlan.SourceType(type, name);
        // Arrow allows a scale below zero or above the precision; table metadata that names one cannot be read.
        if (primitive is DecimalType d && (d.Precision is < 1 or > 38 || d.Scale < 0 || d.Scale > d.Precision))
            throw new NotSupportedException(
                $"MERGE cannot take source column '{name}', a decimal({d.Precision}, {d.Scale}): Iceberg's hold 1 to 38 digits, " +
                "with a scale from 0 to that number.");
        return primitive;
    }
}
