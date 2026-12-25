// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using EngineeredWood.Iceberg.Values;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>
/// Turns batches a caller writes into rows of a table schema's Arrow form (<see cref="IcebergArrowSchema"/>), which
/// carries every field's Iceberg id for the Parquet writer.
/// </summary>
/// <remarks>
/// <para>A column of a batch, at any struct depth, is matched to the schema's field by its <c>PARQUET:field_id</c>
/// when it has one, else by its exact name. A list's element and a map's key and value are matched by position.
/// A column the schema does not have is refused: so are <c>_row_id</c> and <c>_last_updated_sequence_number</c>,
/// which new rows leave null for readers to inherit, unless the rows carry their row lineage.</para>
/// <para>Rows that carry their row lineage (a rewrite of a v3 table's rows) are written with both lineage columns
/// after the schema's own, as optional longs under their reserved field ids, as Iceberg Java's Spark writer adds them.
/// A batch may leave either out, for null. A row with no <c>_row_id</c> but a <c>_last_updated_sequence_number</c> is
/// refused: it would take a new id with an old row's sequence number.</para>
/// <para>A field the batch does not have is written as its <c>write-default</c>, else null; a required field with no
/// default is refused, as is a null in a required field; both only where the field has a value: not under a null
/// struct, nor outside the range of a sliced list or map.</para>
/// <para>A column's Arrow type must be the one the field's Iceberg type is read as, with two allowances: field names
/// and metadata may differ, and a <c>timestamptz</c> may carry any time zone, since its values are UTC instants
/// either way. Nothing is cast.</para>
/// </remarks>
internal sealed class WriteSchema
{
    private readonly IReadOnlyList<NestedField> _fields;
    private readonly bool _rowLineage;

    /// <summary>Writes rows of <paramref name="schema"/>, with their row lineage when <paramref name="rowLineage"/>.</summary>
    public WriteSchema(Schema schema, bool rowLineage = false)
    {
        foreach (var field in schema.Fields)
            ThrowIfUnwritable(field.Type, field.Name);
        _rowLineage = rowLineage;
        TableSchema = schema;
        FileSchema = rowLineage
            ? schema with { Fields = [.. schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber] }
            : schema;
        _fields = FileSchema.Fields;
        ArrowSchema = IcebergArrowSchema.ToArrowSchema(FileSchema);
    }

    /// <summary>The table's schema.</summary>
    public Schema TableSchema { get; }

    /// <summary>The schema rows are written as: the table's, and the row lineage columns when rows carry them.</summary>
    public Schema FileSchema { get; }

    /// <summary>The Arrow schema rows are written as.</summary>
    public Apache.Arrow.Schema ArrowSchema { get; }

    /// <summary>
    /// Adds to <paramref name="into"/> the ids of the table's fields that a batch of <paramref name="columns"/> gives
    /// values for, nested ones and those that hold them included; not the row lineage columns.
    /// </summary>
    /// <param name="columns">The batch's columns, which <see cref="Conform(RecordBatch)"/> has accepted.</param>
    /// <param name="only">The top-level columns to consider, by id; all of them when null.</param>
    /// <param name="into">The ids.</param>
    public void AddSupplied(IReadOnlyList<Field> columns, IReadOnlyCollection<int>? only, HashSet<int> into)
    {
        var inputs = MatchFields(_fields, columns, "");
        for (int i = 0; i < _fields.Count; i++)
        {
            if (inputs[i] is int index && !MetadataColumns.IsMetadataColumn(_fields[i].Id)
                && only?.Contains(_fields[i].Id) != false)
                AddSupplied(_fields[i].Id, _fields[i].Type, columns[index].DataType, into);
        }
    }

    private static void AddSupplied(int id, IcebergType type, A.IArrowType input, HashSet<int> into)
    {
        into.Add(id);
        switch (type, input)
        {
            case (StructType st, A.StructType from):
            {
                var inputs = MatchFields(st.Fields, from.Fields, "");
                for (int i = 0; i < st.Fields.Count; i++)
                {
                    if (inputs[i] is int index)
                        AddSupplied(st.Fields[i].Id, st.Fields[i].Type, from.Fields[index].DataType, into);
                }
                break;
            }
            case (ListType lt, A.ListType from):
                AddSupplied(lt.ElementId, lt.ElementType, from.ValueDataType, into);
                break;
            case (MapType mt, A.MapType from):
                AddSupplied(mt.KeyId, mt.KeyType, from.KeyField.DataType, into);
                AddSupplied(mt.ValueId, mt.ValueType, from.ValueField.DataType, into);
                break;
        }
    }

    public RecordBatch Conform(RecordBatch batch)
    {
        var columns = new IArrowArray[_fields.Count];
        var inputs = MatchFields(_fields, batch.Schema.FieldsList, "");
        for (int i = 0; i < columns.Length; i++)
        {
            var field = _fields[i];
            var arrowField = ArrowSchema.FieldsList[i];
            ArrayData data = inputs[i] is int index
                ? Conform(batch.Column(index).Data, field.Type, arrowField, field.Name, field.IsRequired, present: null)
                : Missing(field, field.Name, batch.Length, present: null);
            columns[i] = ArrowArrayFactory.BuildArray(data);
        }

        if (_rowLineage)
            ThrowIfSequenceWithoutRowId((Int64Array)columns[columns.Length - 2], (Int64Array)columns[columns.Length - 1]);
        return new RecordBatch(ArrowSchema, columns, batch.Length);
    }

    /// <summary>
    /// Refuses a row with a <c>_last_updated_sequence_number</c> but no <c>_row_id</c>. A reader would give it a new id
    /// (the file's <c>first_row_id</c> plus its position) under the sequence number of an older row.
    /// </summary>
    private static void ThrowIfSequenceWithoutRowId(Int64Array rowIds, Int64Array sequenceNumbers)
    {
        if (rowIds.NullCount == 0)
            return;
        for (int i = 0; i < rowIds.Length; i++)
        {
            if (rowIds.IsNull(i) && sequenceNumbers.IsValid(i))
                throw new ArgumentException(
                    $"Row {i} has _last_updated_sequence_number {sequenceNumbers.GetValue(i)} but no _row_id. A new row " +
                    "leaves both null; a rewritten one keeps its _row_id.");
        }
    }

    /// <summary>
    /// For each of <paramref name="fields"/>, the index of the input field that supplies it, or null; refusing an
    /// input field that matches none of them.
    /// </summary>
    private static int?[] MatchFields(IReadOnlyList<NestedField> fields, IReadOnlyList<Field> inputs, string parent)
    {
        var matched = new int?[fields.Count];
        for (int k = 0; k < inputs.Count; k++)
        {
            var input = inputs[k];
            int target = -1;
            if (FieldId(input) is int id)
            {
                for (int i = 0; i < fields.Count && target < 0; i++)
                {
                    if (fields[i].Id == id)
                        target = i;
                }

                if (target < 0)
                    throw new ArgumentException(
                        $"Column {Path(parent, input.Name)} has field id {id}, which the table schema has no field of here" +
                        (MetadataColumns.IsMetadataColumn(id) ? LineageNote : "."));
            }
            else
            {
                for (int i = 0; i < fields.Count && target < 0; i++)
                {
                    if (string.Equals(fields[i].Name, input.Name, StringComparison.Ordinal))
                        target = i;
                }

                if (target < 0)
                    throw new ArgumentException(
                        $"Column {Path(parent, input.Name)} is not in the table schema" +
                        (input.Name is "_row_id" or "_last_updated_sequence_number" ? LineageNote : "."));
            }

            if (matched[target] is not null)
                throw new ArgumentException(
                    $"Columns {Path(parent, inputs[matched[target]!.Value].Name)} and {Path(parent, input.Name)} both match " +
                    $"field {fields[target].Id} ({Path(parent, fields[target].Name)}).");
            matched[target] = k;
        }

        return matched;
    }

    private const string LineageNote =
        "; new rows leave the row lineage columns out, null, for readers to inherit. A rewrite of existing rows " +
        "carries them with a writer created for row lineage.";

    private static int? FieldId(Field field) =>
        field.Metadata is not null
        && field.Metadata.TryGetValue(IcebergArrowSchema.FieldIdKey, out string? text)
        && int.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int id)
            ? id
            : null;

    /// <summary>
    /// <paramref name="data"/> as the Arrow form of <paramref name="type"/>, refusing a null in a required field where
    /// the value is present: where <paramref name="present"/> says so for its slot (every struct above it is not null,
    /// and it is inside a list or map entry that is), or everywhere when <paramref name="present"/> is null. A slot
    /// outside every present entry (under a null struct, or past a sliced list's range) holds no value.
    /// </summary>
    private static ArrayData Conform(ArrayData data, IcebergType type, Field target, string path, bool required, bool[]? present)
    {
        var targetType = target.DataType;
        if (required)
            ThrowIfNullWherePresent(data, present, path);

        switch (type)
        {
            case StructType st:
            {
                if (data.DataType is not A.StructType inputType)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var targetStruct = (A.StructType)targetType;
                var inputs = MatchFields(st.Fields, inputType.Fields, path);
                // A struct's children are indexed as the struct is, its offset included.
                int childLength = data.Offset + data.Length;
                var childPresent = new bool[childLength];
                var array = ArrowArrayFactory.BuildArray(data);
                for (int i = 0; i < data.Length; i++)
                    childPresent[data.Offset + i] = (present is null || present[i]) && !array.IsNull(i);

                var children = new List<ArrayData>(st.Fields.Count);
                for (int i = 0; i < st.Fields.Count; i++)
                {
                    var field = st.Fields[i];
                    string childPath = Path(path, field.Name);
                    children.Add(inputs[i] is int index
                        ? Conform(data.Children[index], field.Type, targetStruct.Fields[i], childPath, field.IsRequired,
                            Fit(childPresent, data.Children[index].Length))
                        : Missing(field, childPath, childLength, childPresent));
                }

                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, children);
            }

            case ListType lt:
            {
                if (data.DataType is not A.ListType)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var element = ((A.ListType)targetType).ValueField;
                var values = data.Children[0];
                var valuesPresent = EntriesPresent((ListArray)ArrowArrayFactory.BuildArray(data), present, values.Length);
                var conformed = Conform(values, lt.ElementType, element, path + ".element", lt.ElementRequired, valuesPresent);
                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, [conformed]);
            }

            case MapType mt:
            {
                if (data.DataType is not A.MapType)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var targetMap = (A.MapType)targetType;
                var entries = data.Children[0];
                if (entries.Children.Length != 2)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var entriesPresent = EntriesPresent((ListArray)ArrowArrayFactory.BuildArray(data), present, entries.Length);
                // The key and value are indexed as the entries are, their offset included.
                var fieldsPresent = new bool[entries.Offset + entries.Length];
                System.Array.Copy(entriesPresent, 0, fieldsPresent, entries.Offset, entries.Length);
                var key = Conform(entries.Children[0], mt.KeyType, targetMap.KeyField, path + ".key", required: true,
                    Fit(fieldsPresent, entries.Children[0].Length));
                var value = Conform(entries.Children[1], mt.ValueType, targetMap.ValueField, path + ".value", mt.ValueRequired,
                    Fit(fieldsPresent, entries.Children[1].Length));
                var conformedEntries = new ArrayData(
                    targetMap.KeyValueType, entries.Length, entries.NullCount, entries.Offset, entries.Buffers, [key, value]);
                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, [conformedEntries]);
            }

            case VariantType:
                return Variant(data, type, targetType, path);

            default:
                if (!SameLeaf(data.DataType, targetType))
                    throw TypeMismatch(path, type, data.DataType, targetType);
                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, data.Children, data.Dictionary);
        }
    }

    /// <summary>
    /// A variant column as its unshredded storage: a struct of binary <c>metadata</c> and <c>value</c>, taken by name. A
    /// shredded input is reassembled first; the Parquet writer shreds it again only as the table asks.
    /// </summary>
    private static ArrayData Variant(ArrayData data, IcebergType type, A.IArrowType targetType, string path)
    {
        if (data.DataType is not Apache.Arrow.VariantType)
            throw TypeMismatch(path, type, data.DataType, targetType);
        var array = (VariantArray)ArrowArrayFactory.BuildArray(data);
        if (array.IsShredded)
            data = EngineeredWood.Parquet.VariantShredding.Reassemble(array).Data;

        var storage = (A.StructType)((Apache.Arrow.VariantType)data.DataType).StorageType;
        var targetStorage = (A.StructType)((Apache.Arrow.VariantType)targetType).StorageType;
        var children = new ArrayData[targetStorage.Fields.Count];
        for (int i = 0; i < children.Length; i++)
        {
            int index = storage.GetFieldIndex(targetStorage.Fields[i].Name);
            if (storage.Fields.Count != children.Length || index < 0 || storage.Fields[index].DataType is not A.BinaryType)
                throw TypeMismatch(path, type, data.DataType, targetType);
            var child = data.Children[index];
            children[i] = new ArrayData(
                targetStorage.Fields[i].DataType, child.Length, child.NullCount, child.Offset, child.Buffers, []);
        }

        return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, children);
    }

    /// <summary>
    /// Which of a list's (or map's) <paramref name="valuesLength"/> values are present: those in the range of an entry
    /// that is present and not null. A sliced list leaves values outside its range.
    /// </summary>
    private static bool[] EntriesPresent(ListArray lists, bool[]? present, int valuesLength)
    {
        var values = new bool[valuesLength];
        var offsets = lists.ValueOffsets;
        for (int i = 0; i < lists.Length; i++)
        {
            if ((present is null || present[i]) && !lists.IsNull(i))
            {
                for (int k = offsets[i]; k < offsets[i + 1]; k++)
                    values[k] = true;
            }
        }

        return values;
    }

    /// <summary><paramref name="present"/> at <paramref name="length"/> slots, a slot past its end not present.</summary>
    private static bool[] Fit(bool[] present, int length)
    {
        if (present.Length == length)
            return present;
        var fitted = new bool[length];
        System.Array.Copy(present, fitted, Math.Min(length, present.Length));
        return fitted;
    }

    private static void ThrowIfNullWherePresent(ArrayData data, bool[]? present, string path)
    {
        var array = ArrowArrayFactory.BuildArray(data);
        if (array.NullCount == 0)
            return;
        for (int i = 0; i < data.Length; i++)
        {
            if ((present is null || present[i]) && array.IsNull(i))
                throw new ArgumentException($"Column {path} is required, and the batch holds a null in it.");
        }
    }

    private static bool SameLeaf(A.IArrowType input, A.IArrowType target) => (input, target) switch
    {
        (A.Decimal128Type a, A.Decimal128Type b) => a.Precision == b.Precision && a.Scale == b.Scale,
        (A.FixedSizeBinaryType a, A.FixedSizeBinaryType b) => a.ByteWidth == b.ByteWidth,
        (A.TimestampType a, A.TimestampType b) =>
            a.Unit == b.Unit && string.IsNullOrEmpty(a.Timezone) == string.IsNullOrEmpty(b.Timezone),
        (A.Time64Type a, A.Time64Type b) => a.Unit == b.Unit,
        (Apache.Arrow.ExtensionType, _) or (_, Apache.Arrow.ExtensionType) => false,
        _ => input.TypeId == target.TypeId && input.TypeId is not (A.ArrowTypeId.Dictionary or A.ArrowTypeId.Struct
            or A.ArrowTypeId.List or A.ArrowTypeId.Map),
    };

    /// <summary>
    /// The rows of a field the batch does not have: its <c>write-default</c>, else null. A required field with no
    /// default is refused unless no row has a value of it (<paramref name="present"/>, as for
    /// <see cref="Conform(ArrayData, IcebergType, Field, string, bool, bool[])"/>).
    /// </summary>
    private static ArrayData Missing(NestedField field, string path, int length, bool[]? present)
    {
        if (field.WriteDefault is { } json && json.ValueKind != JsonValueKind.Null)
        {
            if (field.Type is StructType st)
            {
                // The spec allows a struct only null or {} as a default.
                if (json.ValueKind != JsonValueKind.Object || json.EnumerateObject().Any())
                    throw new InvalidDataException(
                        $"Field {field.Id} ({path}) has write-default {json.GetRawText()}; a struct's may only be null or {{}}.");
                var children = st.Fields.Select(f => Missing(f, Path(path, f.Name), length, present)).ToList();
                return new ArrayData(IcebergArrowSchema.ToArrowType(st), length, 0, 0, [ArrowBuffer.Empty], children);
            }

            if (field.Type is NestedType)
                throw new InvalidDataException(
                    $"Field {field.Id} ({path}) is a {field.Type} with write-default {json.GetRawText()}; only a null one is allowed.");
            return ConstantArrays.Of(field.Type, ConstantArrays.Physical(field.Type, SingleValueJson.Parse(field.Type, json)), length);
        }

        if (field.IsRequired && (present is null || System.Array.IndexOf(present, true) >= 0))
            throw new ArgumentException($"Column {path} is required, and the batch does not have it.");
        return ConstantArrays.Nulls(field.Type, length);
    }

    /// <summary>Refuses a type the writer cannot write yet.</summary>
    private static void ThrowIfUnwritable(IcebergType type, string path)
    {
        switch (type)
        {
            case StructType { Fields.Count: 0 }:
                throw new NotSupportedException($"Column {path} is a struct with no fields, which has no Arrow form to write.");
            case StructType st:
                foreach (var field in st.Fields)
                    ThrowIfUnwritable(field.Type, Path(path, field.Name));
                break;
            case ListType lt:
                ThrowIfUnwritable(lt.ElementType, path + ".element");
                break;
            case MapType mt:
                ThrowIfUnwritable(mt.KeyType, path + ".key");
                ThrowIfUnwritable(mt.ValueType, path + ".value");
                break;
            case GeometryType or GeographyType or UnknownType:
                throw new NotSupportedException(
                    $"Column {path} is of type {type}, which this writer does not write yet.");
        }
    }

    private static ArgumentException TypeMismatch(string path, IcebergType type, A.IArrowType input, A.IArrowType target) =>
        new($"Column {path} is Arrow {Describe(input)}; the table's {type} is written from Arrow {Describe(target)}.");

    private static string Describe(A.IArrowType type) => type switch
    {
        A.TimestampType t => $"{t.Name}[{t.Unit}{(string.IsNullOrEmpty(t.Timezone) ? "" : ", " + t.Timezone)}]",
        A.Decimal128Type d => $"{d.Name}({d.Precision}, {d.Scale})",
        A.FixedSizeBinaryType f => $"{f.Name}({f.ByteWidth})",
        _ => type.Name,
    };

    private static string Path(string parent, string name) => parent.Length == 0 ? name : parent + "." + name;
}
