// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using Apache.Arrow;
using EngineeredWood.Iceberg.Expressions;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Fills the metadata columns (<see cref="MetadataColumns"/>) of one task's rows. <c>_file</c>, <c>_pos</c>,
/// <c>_spec_id</c> and <c>_partition</c> are not in the data file, so they are left out of what is read from it and
/// added to each batch it gives; <c>_row_id</c> and <c>_last_updated_sequence_number</c> are read from the file like
/// any field (they are null where it lacks them), and their nulls are then inherited.
/// </summary>
internal sealed class TaskMetadataColumns
{
    private readonly FileScanTask _task;
    private readonly IReadOnlyList<NestedField> _fields;
    private readonly Apache.Arrow.Schema _arrowSchema;

    private TaskMetadataColumns(FileScanTask task, IReadOnlyList<NestedField> fields)
    {
        _task = task;
        _fields = fields;
        _arrowSchema = new Apache.Arrow.Schema(fields.Select(IcebergArrowSchema.ToArrowField).ToList(), metadata: null);
        FileFields = fields.Where(f => !IsConstant(f.Id)).ToList();
        NeedsPositions = fields.Any(f => f.Id is MetadataColumns.RowPositionId or MetadataColumns.RowIdId);
    }

    /// <summary>The fields to read from the data file: all but the metadata columns it cannot hold.</summary>
    public IReadOnlyList<NestedField> FileFields { get; }

    /// <summary>Whether <see cref="Assemble"/> uses the rows' file positions.</summary>
    public bool NeedsPositions { get; }

    /// <summary>
    /// The metadata columns of <paramref name="fields"/> (the fields the rows are to hold, in order) for
    /// <paramref name="task"/>'s rows, or null when it has none.
    /// </summary>
    /// <exception cref="NotSupportedException">A field has a reserved id other than these metadata columns'.</exception>
    /// <param name="task">The task.</param>
    /// <param name="fields">The fields the rows are to hold, in order.</param>
    /// <param name="partitionType">
    /// The table's <c>_partition</c> type (<see cref="MetadataColumns.Partition"/>), asked for only when
    /// <paramref name="fields"/> has <c>_partition</c>.
    /// </param>
    /// <exception cref="ArgumentException">
    /// A metadata column's field has another type or optionality than its own (<c>_file</c>, <c>_pos</c> and
    /// <c>_spec_id</c> are required, the others optional); <c>_partition</c>'s may keep only some of its fields.
    /// </exception>
    public static TaskMetadataColumns? Create(FileScanTask task, IReadOnlyList<NestedField> fields, Func<StructType> partitionType)
    {
        bool any = false;
        foreach (var field in fields)
        {
            if (!MetadataColumns.IsMetadataColumn(field.Id))
                continue;
            any = true;
            // _row_id and _last_updated_sequence_number are null before the upgrade, and _partition in an
            // unpartitioned table, so those must be optional; the others are never null, as Java declares them.
            var (expected, required) = field.Id switch
            {
                MetadataColumns.FilePathId => (MetadataColumns.FilePath.Type, MetadataColumns.FilePath.IsRequired),
                MetadataColumns.RowPositionId => (MetadataColumns.RowPosition.Type, MetadataColumns.RowPosition.IsRequired),
                MetadataColumns.SpecIdId => (MetadataColumns.SpecId.Type, MetadataColumns.SpecId.IsRequired),
                MetadataColumns.RowIdId => (MetadataColumns.RowId.Type, MetadataColumns.RowId.IsRequired),
                MetadataColumns.LastUpdatedSequenceNumberId =>
                    (MetadataColumns.LastUpdatedSequenceNumber.Type, MetadataColumns.LastUpdatedSequenceNumber.IsRequired),
                MetadataColumns.PartitionId => (ProjectedPartitionType(field, partitionType()), false),
                _ => throw new NotSupportedException(
                    $"Field '{field.Name}' has id {field.Id}, which is reserved for a metadata column this reader does not produce."),
            };
            if (expected != field.Type || required != field.IsRequired)
                throw new ArgumentException(
                    $"Metadata column '{field.Name}' (id {field.Id}) is {(field.IsRequired ? "a required" : "an optional")} " +
                    $"{field.Type}; it must be {(required ? "a required" : "an optional")} " +
                    (expected is null ? "struct of the table's partition fields" : expected.ToString()) + ".",
                    nameof(fields));
        }
        return any ? new TaskMetadataColumns(task, fields) : null;
    }

    /// <summary>
    /// <paramref name="field"/>'s own type when it is a struct of fields of the table's <c>_partition</c> type
    /// <paramref name="table"/>, each with its id, type and optionality (a projection of it, as a name may differ);
    /// null otherwise.
    /// </summary>
    private static IcebergType? ProjectedPartitionType(NestedField field, StructType table)
    {
        if (field.Type is not StructType projected)
            return null;
        foreach (var child in projected.Fields)
        {
            if (table.Fields.FirstOrDefault(f => f.Id == child.Id) is not { } partitionField
                || partitionField.Type != child.Type
                || partitionField.IsRequired != child.IsRequired)
                return null;
        }
        return projected;
    }

    /// <summary>
    /// The rows of <paramref name="projected"/> (the <see cref="FileFields"/> of rows whose file positions are
    /// <paramref name="positions"/>, or from <paramref name="firstRow"/> on when that is null) with the metadata
    /// columns. Takes over <paramref name="projected"/>'s columns.
    /// </summary>
    public RecordBatch Assemble(RecordBatch projected, long firstRow, Int64Array? positions)
    {
        int length = projected.Length;
        var columns = new IArrowArray[_fields.Count];
        int next = 0;
        for (int i = 0; i < _fields.Count; i++)
        {
            var field = _fields[i];
            if (IsConstant(field.Id))
            {
                columns[i] = ArrowArrayFactory.BuildArray(Constant(field, length, firstRow, positions));
                continue;
            }

            var column = projected.Column(next++);
            switch (field.Id)
            {
                case MetadataColumns.RowIdId:
                    columns[i] = Inherit((Int64Array)column, row => checked(_task.FirstRowId!.Value + Position(row, firstRow, positions)));
                    break;
                case MetadataColumns.LastUpdatedSequenceNumberId:
                    columns[i] = Inherit((Int64Array)column, _ => _task.DataSequenceNumber);
                    break;
                default:
                    columns[i] = column;
                    break;
            }
        }
        return new RecordBatch(_arrowSchema, columns, length);
    }

    private static bool IsConstant(int id) =>
        id is MetadataColumns.FilePathId or MetadataColumns.RowPositionId or MetadataColumns.SpecIdId or MetadataColumns.PartitionId;

    private static long Position(int row, long firstRow, Int64Array? positions) =>
        positions is null ? firstRow + row : positions.Values[row];

    private ArrayData Constant(NestedField field, int length, long firstRow, Int64Array? positions)
    {
        switch (field.Id)
        {
            case MetadataColumns.FilePathId:
                return ConstantArrays.Of(field.Type, _task.File.FilePath, length);
            case MetadataColumns.SpecIdId:
                return ConstantArrays.Of(field.Type, _task.SpecId, length);
            case MetadataColumns.RowPositionId:
            {
                var values = new byte[checked(length * sizeof(long))];
                var span = MemoryMarshal.Cast<byte, long>(values.AsSpan());
                for (int row = 0; row < length; row++)
                    span[row] = Position(row, firstRow, positions);
                return new ArrayData(IcebergArrowSchema.ToArrowType(field.Type), length, 0, 0,
                    [ArrowBuffer.Empty, new ArrowBuffer(values)]);
            }
            default:
                return Partition(field, length);
        }
    }

    /// <summary>
    /// The file's partition tuple as a value of <c>_partition</c>'s struct: the file's value of each of its fields,
    /// null for a field the file's spec lacks. Null when the struct has no fields, as Iceberg Java reads it.
    /// </summary>
    private ArrayData Partition(NestedField field, int length)
    {
        var type = (StructType)field.Type;
        if (type.Fields.Count == 0)
            return ConstantArrays.Nulls(type, length);
        var partition = _task.File.Partition;
        var children = new List<ArrayData>(type.Fields.Count);
        foreach (var child in type.Fields)
        {
            object? value = null;
            foreach (var held in partition?.Values ?? [])
            {
                if (held.FieldId == child.Id)
                    value = FileProjection.PartitionConstant(child, held, $"{field.Name}.{child.Name}");
            }
            children.Add(ConstantArrays.Of(child.Type, value, length));
        }
        return new ArrayData(IcebergArrowSchema.ToArrowType(type), length, 0, 0, [ArrowBuffer.Empty], children);
    }

    /// <summary>
    /// A lineage column: the values the file stores, and <paramref name="inherited"/>'s where it stores none; null in
    /// every row of a file with no first row id. Takes over <paramref name="stored"/>.
    /// </summary>
    private Int64Array Inherit(Int64Array stored, Func<int, long> inherited)
    {
        int length = stored.Length;
        if (_task.FirstRowId is null)
        {
            stored.Dispose();
            return (Int64Array)ArrowArrayFactory.BuildArray(ConstantArrays.Nulls(IcebergType.Long, length));
        }
        if (stored.NullCount == 0)
            return stored;

        var values = new byte[checked(length * sizeof(long))];
        var span = MemoryMarshal.Cast<byte, long>(values.AsSpan());
        var held = stored.Values;
        for (int row = 0; row < length; row++)
            span[row] = stored.IsNull(row) ? inherited(row) : held[row];
        stored.Dispose();
        return new Int64Array(new ArrowBuffer(values), ArrowBuffer.Empty, length, 0, 0);
    }
}
