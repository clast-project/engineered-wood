// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The metadata columns a reader can add to a table's rows, with the field ids the spec reserves for them.
/// </summary>
/// <remarks>
/// <para>To read one, add its field to the schema the rows are read as, as Iceberg Java joins
/// <c>MetadataColumns</c> to a projection: <c>new Schema(id, [.. schema.Fields, MetadataColumns.FilePath])</c>.
/// A reader recognizes the field by its id, whatever its name.</para>
/// <para>A row's values are:</para>
/// <list type="bullet">
/// <item><c>_file</c>: its data file's location, as the file's manifest entry spells it;</item>
/// <item><c>_pos</c>: its position in the data file, counting from 0 before any row is deleted;</item>
/// <item><c>_spec_id</c>: the id of the partition spec the data file was written with;</item>
/// <item><c>_partition</c>: the data file's partition tuple, as a struct of <see cref="Partition"/>'s type;</item>
/// <item><c>_row_id</c> (v3 row lineage): the value the data file stores, or else the file's
/// <c>first_row_id</c> plus <c>_pos</c>; null in every row of a file with no <c>first_row_id</c> (one added before
/// the table was upgraded to v3, and read at a snapshot from before the upgrade);</item>
/// <item><c>_last_updated_sequence_number</c> (v3 row lineage): the value the data file stores, or else the file's
/// data sequence number; null wherever <c>_row_id</c> is.</item>
/// </list>
/// </remarks>
public static class MetadataColumns
{
    /// <summary>The field id of <c>_file</c>.</summary>
    public const int FilePathId = int.MaxValue - 1;

    /// <summary>The field id of <c>_pos</c>.</summary>
    public const int RowPositionId = int.MaxValue - 2;

    /// <summary>The field id of <c>_deleted</c>, which no reader here produces.</summary>
    public const int IsDeletedId = int.MaxValue - 3;

    /// <summary>The field id of <c>_spec_id</c>.</summary>
    public const int SpecIdId = int.MaxValue - 4;

    /// <summary>The field id of <c>_partition</c>.</summary>
    public const int PartitionId = int.MaxValue - 5;

    /// <summary>The field id of <c>_row_id</c>.</summary>
    public const int RowIdId = int.MaxValue - 107;

    /// <summary>The field id of <c>_last_updated_sequence_number</c>.</summary>
    public const int LastUpdatedSequenceNumberId = int.MaxValue - 108;

    /// <summary>
    /// The greatest field id a table's own fields may have (<c>Integer.MAX_VALUE - 200</c>); the ids above it are
    /// reserved.
    /// </summary>
    public const int MaxTableFieldId = int.MaxValue - 200;

    /// <summary><c>_file</c>: the row's data file's location.</summary>
    public static readonly NestedField FilePath =
        new(FilePathId, "_file", IcebergType.String, IsRequired: true, Doc: "Path of the file in which a row is stored");

    /// <summary><c>_pos</c>: the row's position in its data file.</summary>
    public static readonly NestedField RowPosition =
        new(RowPositionId, "_pos", IcebergType.Long, IsRequired: true, Doc: "Ordinal position of a row in the source data file");

    /// <summary><c>_spec_id</c>: the id of the partition spec the row's data file was written with.</summary>
    public static readonly NestedField SpecId =
        new(SpecIdId, "_spec_id", IcebergType.Int, IsRequired: true, Doc: "Spec ID used to track the file containing a row");

    /// <summary><c>_row_id</c>: the row's id (v3 row lineage).</summary>
    public static readonly NestedField RowId =
        new(RowIdId, "_row_id", IcebergType.Long, IsRequired: false, Doc: "Implicit row ID that is automatically assigned");

    /// <summary><c>_last_updated_sequence_number</c>: the sequence number of the commit that last updated the row.</summary>
    public static readonly NestedField LastUpdatedSequenceNumber =
        new(LastUpdatedSequenceNumberId, "_last_updated_sequence_number", IcebergType.Long, IsRequired: false,
            Doc: "Sequence number when the row was last updated");

    /// <summary>
    /// <c>_partition</c> for <paramref name="table"/>: an optional struct of every partition field of every one of
    /// the table's specs whose source field the table's current schema still has, ordered by field id, each optional,
    /// typed by the current schema and named as the newest spec holding it names it, as Iceberg Java's
    /// <c>Partitioning.partitionType</c> builds it. A row's value holds its file's partition values and null for the
    /// fields its file's spec lacks; it is null itself when the struct has no fields.
    /// </summary>
    /// <exception cref="NotSupportedException">
    /// A spec has a field whose type cannot be known: one of an unknown or multi-argument transform.
    /// </exception>
    /// <exception cref="InvalidDataException">
    /// Two specs give one partition field id to fields of different sources or transforms, or the table has no
    /// current schema.
    /// </exception>
    public static NestedField Partition(TableMetadata table)
    {
        if (table is null)
            throw new ArgumentNullException(nameof(table));

        // As Java, which cannot type an unknown transform's values, even of a field the current schema dropped.
        if (table.PartitionSpecs.SelectMany(s => s.Fields).FirstOrDefault(f => f.SourceIds is { Count: > 1 } || f.Transform is UnknownTransform)
            is { } unknown)
            throw new NotSupportedException(
                $"_partition cannot be typed: partition field '{unknown.Name}' has a transform this library does not know.");
        var current = table.Schemas.FirstOrDefault(s => s.SchemaId == table.CurrentSchemaId)
            ?? throw new InvalidDataException($"The table has no schema {table.CurrentSchemaId}, its current schema.");

        var fields = new SortedDictionary<int, (PartitionField Field, string Name, IcebergType Type)>();
        foreach (var spec in table.PartitionSpecs.OrderByDescending(s => s.SpecId))
        {
            foreach (var field in spec.Fields)
            {
                // A field whose source was dropped is left out (Java's allActiveFieldIds).
                if (PartitionTypes.FindField(current.Fields, field.SourceId) is not { } source)
                    continue;
                var fieldType = PartitionTypes.ResultType(field.Transform, source.Type);
                if (!fields.TryGetValue(field.FieldId, out var existing))
                {
                    fields[field.FieldId] = (field, field.Name, fieldType);
                    continue;
                }
                if (!Equivalent(field, existing.Field))
                    throw new InvalidDataException(
                        $"Partition field id {field.FieldId} is '{existing.Field.Name}' in one spec and '{field.Name}' " +
                        $"in spec {spec.SpecId}, over another source or transform.");
                // A v1 table keeps a dropped field as void; its type is the live field's.
                if (existing.Field.Transform is VoidTransform && field.Transform is not VoidTransform)
                    fields[field.FieldId] = (field, existing.Name, fieldType);
            }
        }

        var type = new StructType(fields.Select(f => new NestedField(f.Key, f.Value.Name, f.Value.Type, IsRequired: false)).ToList());
        return new NestedField(PartitionId, "_partition", type, IsRequired: false, Doc: "Partition to which a row belongs to");
    }

    /// <summary>Whether <paramref name="fieldId"/> is reserved for a metadata column.</summary>
    public static bool IsMetadataColumn(int fieldId) => fieldId > MaxTableFieldId;

    /// <summary>Whether <paramref name="name"/> is a metadata column's in any case, since Spark resolves names ignoring case.</summary>
    internal static bool IsReservedName(string name) => name.ToLowerInvariant() is "_file" or "_pos" or "_deleted" or "_spec_id"
        or "_partition" or "_row_id" or "_last_updated_sequence_number";

    // Java's equivalentIgnoringNames: one source, and one transform unless either is void (a v1 dropped field).
    private static bool Equivalent(PartitionField a, PartitionField b) =>
        a.SourceId == b.SourceId &&
        (a.Transform == b.Transform || a.Transform is VoidTransform || b.Transform is VoidTransform);
}
