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
/// which new rows leave null for readers to inherit.</para>
/// <para>A field the batch does not have is written as its <c>write-default</c>, else null; a required field with no
/// default is refused, as is a null in a required field.</para>
/// <para>A column's Arrow type must be the one the field's Iceberg type is read as, with two allowances: field names
/// and metadata may differ, and a <c>timestamptz</c> may carry any time zone, since its values are UTC instants
/// either way. Nothing is cast.</para>
/// </remarks>
internal sealed class WriteSchema
{
    private readonly Schema _schema;

    public WriteSchema(Schema schema)
    {
        _schema = schema;
        foreach (var field in schema.Fields)
            ThrowIfUnwritable(field.Type, field.Name);
        ArrowSchema = IcebergArrowSchema.ToArrowSchema(schema);
    }

    /// <summary>The Arrow schema rows are written as.</summary>
    public Apache.Arrow.Schema ArrowSchema { get; }

    public RecordBatch Conform(RecordBatch batch)
    {
        var columns = new IArrowArray[_schema.Fields.Count];
        var inputs = MatchFields(_schema.Fields, batch.Schema.FieldsList, "");
        for (int i = 0; i < columns.Length; i++)
        {
            var field = _schema.Fields[i];
            var arrowField = ArrowSchema.FieldsList[i];
            ArrayData data = inputs[i] is int index
                ? Conform(batch.Column(index).Data, field.Type, arrowField, field.Name, field.IsRequired)
                : Missing(field, field.Name, batch.Length);
            columns[i] = ArrowArrayFactory.BuildArray(data);
        }

        return new RecordBatch(ArrowSchema, columns, batch.Length);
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
        "; new rows leave the row lineage columns out, null, for readers to inherit.";

    private static int? FieldId(Field field) =>
        field.Metadata is not null
        && field.Metadata.TryGetValue(IcebergArrowSchema.FieldIdKey, out string? text)
        && int.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int id)
            ? id
            : null;

    private static ArrayData Conform(ArrayData data, IcebergType type, Field target, string path, bool required)
    {
        var targetType = target.DataType;
        if (required && NullCount(data) > 0)
            throw new ArgumentException($"Column {path} is required, and the batch holds a null in it.");

        switch (type)
        {
            case StructType st:
            {
                if (data.DataType is not A.StructType inputType)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var targetStruct = (A.StructType)targetType;
                var inputs = MatchFields(st.Fields, inputType.Fields, path);
                var children = new List<ArrayData>(st.Fields.Count);
                int childLength = data.Offset + data.Length;
                for (int i = 0; i < st.Fields.Count; i++)
                {
                    var field = st.Fields[i];
                    string childPath = Path(path, field.Name);
                    if (inputs[i] is int index)
                    {
                        var child = data.Children[index];
                        if (field.IsRequired)
                            ThrowIfNullUnderValidParent(data, child, childPath);
                        children.Add(Conform(child, field.Type, targetStruct.Fields[i], childPath, required: false));
                    }
                    else
                    {
                        children.Add(Missing(field, childPath, childLength));
                    }
                }

                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, children);
            }

            case ListType lt:
            {
                if (data.DataType is not A.ListType)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var element = ((A.ListType)targetType).ValueField;
                var values = Conform(data.Children[0], lt.ElementType, element, path + ".element", lt.ElementRequired);
                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, [values]);
            }

            case MapType mt:
            {
                if (data.DataType is not A.MapType)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var targetMap = (A.MapType)targetType;
                var entries = data.Children[0];
                if (entries.Children.Length != 2)
                    throw TypeMismatch(path, type, data.DataType, targetType);
                var key = Conform(entries.Children[0], mt.KeyType, targetMap.KeyField, path + ".key", required: true);
                var value = Conform(entries.Children[1], mt.ValueType, targetMap.ValueField, path + ".value", mt.ValueRequired);
                var conformedEntries = new ArrayData(
                    targetMap.KeyValueType, entries.Length, entries.NullCount, entries.Offset, entries.Buffers, [key, value]);
                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, [conformedEntries]);
            }

            default:
                if (!SameLeaf(data.DataType, targetType))
                    throw TypeMismatch(path, type, data.DataType, targetType);
                return new ArrayData(targetType, data.Length, data.NullCount, data.Offset, data.Buffers, data.Children, data.Dictionary);
        }
    }

    /// <summary>Refuses a null in a required struct field where its struct is not null.</summary>
    private static void ThrowIfNullUnderValidParent(ArrayData parent, ArrayData child, string path)
    {
        if (NullCount(child) == 0)
            return;
        var parentArray = ArrowArrayFactory.BuildArray(parent);
        var childArray = ArrowArrayFactory.BuildArray(child);
        for (int i = 0; i < parent.Length; i++)
        {
            if (!parentArray.IsNull(i) && childArray.IsNull(parent.Offset + i))
                throw new ArgumentException($"Column {path} is required, and the batch holds a null in it.");
        }
    }

    private static int NullCount(ArrayData data) =>
        data.NullCount >= 0 ? data.NullCount : ArrowArrayFactory.BuildArray(data).NullCount;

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

    /// <summary>The rows of a field the batch does not have: its <c>write-default</c>, else null.</summary>
    private static ArrayData Missing(NestedField field, string path, int length)
    {
        if (field.WriteDefault is { } json && json.ValueKind != JsonValueKind.Null)
        {
            if (field.Type is StructType st)
            {
                // The spec allows a struct only null or {} as a default.
                if (json.ValueKind != JsonValueKind.Object || json.EnumerateObject().Any())
                    throw new InvalidDataException(
                        $"Field {field.Id} ({path}) has write-default {json.GetRawText()}; a struct's may only be null or {{}}.");
                var children = st.Fields.Select(f => Missing(f, Path(path, f.Name), length)).ToList();
                return new ArrayData(IcebergArrowSchema.ToArrowType(st), length, 0, 0, [ArrowBuffer.Empty], children);
            }

            if (field.Type is NestedType)
                throw new InvalidDataException(
                    $"Field {field.Id} ({path}) is a {field.Type} with write-default {json.GetRawText()}; only a null one is allowed.");
            return ConstantArrays.Of(field.Type, ConstantArrays.Physical(field.Type, SingleValueJson.Parse(field.Type, json)), length);
        }

        if (field.IsRequired)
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
            case VariantType or GeometryType or GeographyType or UnknownType:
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
