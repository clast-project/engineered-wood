// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Parquet.Schema;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// Turns the batches read from one data file into rows of the table schema: columns matched by field id and
/// renamed, and the fields the file lacks filled in.
/// </summary>
/// <remarks>
/// <para>A field's value comes, in the spec's order, from:</para>
/// <list type="number">
/// <item>the file's identity-partition value for it, when the file's partition spec has one (a null value
/// included), whether or not the file also holds the column, as Iceberg Java reads it;</item>
/// <item>the file's column with the field's id. A file whose schema carries no field ids at all takes its ids from
/// the table's name mapping, matching names exactly; a file with ids never consults the mapping. Ids are matched
/// level by level, as Iceberg Java's readers match them: a struct's fields among the fields of the file's group that
/// carries the struct's id, a list's element and a map's key and value inside the file's list or map with the
/// field's id. A file group with another id, or none (a name-mapping entry without a <c>field-id</c>), matches no
/// field, whatever ids its own fields carry, so the field it would hold is missing;</item>
/// <item>the field's <c>initial-default</c>;</item>
/// <item>null, unless the field is required, which is an error.</item>
/// </list>
/// <para>Iceberg Java also assigns positional "fallback" ids to a file with neither ids nor a name mapping. The spec
/// has no such rule, and this reader does not: every field of such a file is missing.</para>
/// </remarks>
internal sealed class FileProjection
{
    private readonly IReadOnlyList<NestedField> _fields;
    private readonly IReadOnlyDictionary<int, PartitionValue> _constants;
    private readonly bool _fileHasIds;
    private readonly NameMapping? _mapping;
    private readonly SchemaDescriptor _fileSchema;

    /// <param name="fields">The table schema's fields, as the rows are to hold them.</param>
    /// <param name="constants">
    /// Values by source field id that every row of the file holds: its identity partition values, typed as the
    /// partition spec typed them when the file was written.
    /// </param>
    /// <param name="fileSchema">The data file's schema.</param>
    /// <param name="mapping">The table's name mapping, or null.</param>
    public FileProjection(
        IReadOnlyList<NestedField> fields,
        IReadOnlyDictionary<int, PartitionValue> constants,
        SchemaDescriptor fileSchema,
        NameMapping? mapping)
    {
        _fields = fields;
        _constants = constants;
        _fileSchema = fileSchema;
        _fileHasIds = HasIds(fileSchema.Root);
        _mapping = _fileHasIds ? null : mapping;
        ArrowSchema = new Apache.Arrow.Schema(fields.Select(IcebergArrowSchema.ToArrowField).ToList(), metadata: null);
        ReadColumns = SelectColumns(fileSchema);
    }

    /// <summary>The schema of the rows <see cref="Project"/> returns.</summary>
    public Apache.Arrow.Schema ArrowSchema { get; }

    /// <summary>
    /// The names of the file's top-level columns to read: those holding a field the rows need. Empty when none
    /// does, and then <see cref="Project"/> takes batches of no columns.
    /// </summary>
    public IReadOnlyList<string> ReadColumns { get; }

    /// <summary>A batch of the file's <see cref="ReadColumns"/> as rows of the table schema.</summary>
    /// <param name="batch">
    /// The file's columns. A batch of no columns says only how many rows there are. The batch is consumed: it is
    /// disposed here, whether or not the projection succeeds, and the rows returned hold their own references to
    /// the buffers they share with it, so disposing them releases what it decoded.
    /// </param>
    public RecordBatch Project(RecordBatch batch)
    {
        using (batch)
        {
            var fileFields = batch.Schema.FieldsList;
            var data = new ArrayData[fileFields.Count];
            for (int i = 0; i < data.Length; i++)
                data[i] = batch.Column(i).Data;

            var columns = ProjectFields(_fields, fileFields, data, batch.Length, _mapping, "");
            return new RecordBatch(ArrowSchema, columns.Select(ArrowArrayFactory.BuildArray), batch.Length);
        }
    }

    private IReadOnlyList<string> SelectColumns(SchemaDescriptor fileSchema)
    {
        var wanted = new HashSet<int>(_fields.Where(f => !_constants.ContainsKey(f.Id)).Select(f => f.Id));
        var names = new List<string>();
        foreach (var column in fileSchema.Root.Children)
        {
            if (FileId(column.Name, column.FieldId, _mapping)?.Id is { } id && wanted.Contains(id))
                names.Add(column.Name);
        }
        return names;
    }

    private List<ArrayData> ProjectFields(
        IReadOnlyList<NestedField> fields,
        IReadOnlyList<Field> fileFields,
        IReadOnlyList<ArrayData> fileData,
        int length,
        NameMapping? mapping,
        string path)
    {
        // The file's fields by id. A constant or a default must cover as many rows as the file's columns do, which
        // under a sliced struct is the children's length, not the struct's.
        var byId = new Dictionary<int, (int Index, NameMapping? Mapping)>();
        for (int i = 0; i < fileFields.Count; i++)
        {
            if (FileId(fileFields[i], mapping) is not { } resolved)
                continue;
            if (byId.ContainsKey(resolved.Id))
                throw new InvalidDataException($"The data file holds field id {resolved.Id} twice under '{path}'.");
            byId[resolved.Id] = (i, resolved.Mapping);
        }

        var columns = new List<ArrayData>(fields.Count);
        foreach (var field in fields)
        {
            string at = path.Length == 0 ? field.Name : path + "." + field.Name;
            if (_constants.TryGetValue(field.Id, out var constant))
                columns.Add(ConstantArrays.Of(field.Type, PartitionConstant(field, constant, at), length));
            else if (byId.TryGetValue(field.Id, out var match))
                columns.Add(ProjectValue(field.Type, field.Id, fileFields[match.Index], fileData[match.Index], match.Mapping, at));
            else
                columns.Add(ConstantArrays.Missing(field, length));
        }
        return columns;
    }

    /// <summary>
    /// An identity-partition value as a value of the field's type in the schema read. The manifest reader types a
    /// partition tuple by the table's current schema, so a snapshot read from before a promotion (an int column since
    /// promoted to long) gets its value at the promoted type: the value was written at the field's type, and narrows
    /// back exactly.
    /// </summary>
    private static object? PartitionConstant(NestedField field, PartitionValue constant, string path)
    {
        if (constant.Type == field.Type || constant.Value is null)
            return constant.Value;

        switch (field.Type, constant.Type, constant.Value)
        {
            case (IntegerType, LongType, long value) when value is >= int.MinValue and <= int.MaxValue:
                return (int)value;
            case (FloatType, DoubleType, double value) when (double)(float)value == value || double.IsNaN(value):
                return (float)value;
            case (DecimalType to, DecimalType from, System.Numerics.BigInteger value)
                when to.Scale == from.Scale && to.Precision <= from.Precision
                    && Values.IcebergLiterals.FitsPrecision(value, to.Precision):
                return value;
        }

        throw new NotSupportedException(
            $"Field '{path}' is {Describe(field.Type)} in the table schema, but the data file's identity partition holds " +
            $"it as {Describe(constant.Type)}; reading a promoted type is not supported yet.");
    }

    /// <summary>
    /// A file column's values as values of <paramref name="type"/>. The result holds its own references to the buffers
    /// it shares with <paramref name="data"/> (<see cref="ArrowBuffer.Retain"/>), so the file's batch can be disposed.
    /// </summary>
    private ArrayData ProjectValue(
        IcebergType type, int fieldId, Field fileField, ArrayData data, NameMapping? mapping, string path)
    {
        switch (type)
        {
            case StructType st when fileField.DataType is A.StructType fileStruct:
            {
                // A struct's children cover its offset as well as its length.
                int childLength = data.Offset + data.Length;
                var children = ProjectFields(st.Fields, fileStruct.Fields, data.Children, childLength, mapping, path);
                return new ArrayData(
                    IcebergArrowSchema.ToArrowType(st), data.Length, data.NullCount, data.Offset, Retain([data.Buffers[0]]), children);
            }
            case MapType mt when fileField.DataType is A.MapType fileMap:
            {
                var entries = data.Children[0];
                var key = ProjectChild(mt.KeyId, mt.KeyType, required: true, fileMap.KeyField, entries.Children[0], mapping, "key", path);
                var value = ProjectChild(mt.ValueId, mt.ValueType, mt.ValueRequired, fileMap.ValueField, entries.Children[1], mapping, "value", path);
                var mapType = (A.MapType)IcebergArrowSchema.ToArrowType(mt);
                var projectedEntries = new ArrayData(
                    mapType.KeyValueType, entries.Length, entries.NullCount, entries.Offset, Retain(entries.Buffers), [key, value]);
                return new ArrayData(mapType, data.Length, data.NullCount, data.Offset, Retain(data.Buffers), [projectedEntries]);
            }
            case ListType lt when fileField.DataType is A.ListType fileList:
            {
                var element = ProjectChild(
                    lt.ElementId, lt.ElementType, lt.ElementRequired, fileList.ValueField, data.Children[0], mapping, "element", path);
                return new ArrayData(
                    IcebergArrowSchema.ToArrowType(lt), data.Length, data.NullCount, data.Offset, Retain(data.Buffers), [element]);
            }
            case NestedType:
                throw new InvalidDataException(
                    $"Field '{path}' is a {Describe(type)} in the table schema, but the data file holds {fileField.DataType.Name}.");
        }

        var expected = IcebergArrowSchema.ToArrowType(type);
        if (SameLayout(expected, data.DataType, fieldId))
            return new ArrayData(expected, data.Length, data.NullCount, data.Offset, Retain(data.Buffers), [], null);

        throw new NotSupportedException(
            $"Field '{path}' is {Describe(type)} in the table schema, but the data file holds {Describe(data.DataType)}; " +
            "reading a promoted type is not supported yet.");
    }

    /// <summary>
    /// A list's element or a map's key or value, which must carry the id the schema gives it, as a struct's fields
    /// must. One the file does not have (another id, none, or a name mapping without it) is missing: null when optional
    /// (the elements, keys or values themselves, not the lists or maps), and an error when required.
    /// </summary>
    private ArrayData ProjectChild(
        int id, IcebergType type, bool required, Field fileField, ArrayData data, NameMapping? mapping, string name, string path)
    {
        string at = path + "." + name;
        var resolved = _fileHasIds ? FileId(fileField, null) : FileId(name, null, mapping);
        if (resolved?.Id == id)
            return ProjectValue(type, id, fileField, data, resolved.Value.Mapping, at);
        if (required)
            throw new InvalidDataException(
                $"Required field {id} ('{at}') is missing from a data file: its {name} has " +
                (resolved is { } other ? $"field id {other.Id}." : "no field id."));
        return ConstantArrays.Nulls(type, data.Offset + data.Length);
    }

    /// <summary>
    /// Whether a file's values are the table type's values as they are. A timestamp's zone is the file's to say when
    /// it annotates the column with a logical TIMESTAMP type, whose <c>isAdjustedToUTC</c> tells timestamptz from
    /// timestamp; a column with only the legacy <c>TIMESTAMP_MICROS</c> converted type reads back as UTC either way, and
    /// then the table says which it is. Without field ids the annotation is not looked up, and the table says.
    /// </summary>
    private bool SameLayout(A.IArrowType expected, A.IArrowType actual, int fieldId) => (expected, actual) switch
    {
        (A.TimestampType e, A.TimestampType a) => e.Unit == a.Unit && (SameZone(e, a) || !HasLogicalTimestamp(fieldId)),
        (A.Time64Type e, A.Time64Type a) => e.Unit == a.Unit,
        (A.Decimal128Type e, A.Decimal128Type a) => e.Precision == a.Precision && e.Scale == a.Scale,
        (A.FixedSizeBinaryType e, A.FixedSizeBinaryType a) => e.ByteWidth == a.ByteWidth,
        _ => expected.TypeId == actual.TypeId,
    };

    private static bool SameZone(A.TimestampType e, A.TimestampType a) =>
        string.IsNullOrEmpty(e.Timezone) == string.IsNullOrEmpty(a.Timezone);

    private bool HasLogicalTimestamp(int fieldId) =>
        _fileHasIds && _fileSchema.FindFieldId(fieldId)?.Element.LogicalType is LogicalType.TimestampType;

    private static ArrowBuffer[] Retain(IReadOnlyList<ArrowBuffer> buffers)
    {
        var retained = new ArrowBuffer[buffers.Count];
        for (int i = 0; i < retained.Length; i++)
            retained[i] = buffers[i].Retain();
        return retained;
    }

    /// <summary>The id of a file field, and the mapping of its own fields when ids come from a name mapping.</summary>
    private (int Id, NameMapping? Mapping)? FileId(Field field, NameMapping? mapping)
    {
        int? id = null;
        if (field.Metadata is { } metadata && metadata.TryGetValue(IcebergArrowSchema.FieldIdKey, out string? text))
            id = int.Parse(text, NumberStyles.Integer, CultureInfo.InvariantCulture);
        return FileId(field.Name, id, mapping);
    }

    private (int Id, NameMapping? Mapping)? FileId(string name, int? fieldId, NameMapping? mapping)
    {
        if (_fileHasIds)
            return fieldId is { } id ? (id, null) : null;
        return mapping?.Find(name) is { FieldId: { } mapped } field ? (mapped, field.Fields) : null;
    }

    private NameMapping? Child(NameMapping? mapping, string name) =>
        _fileHasIds ? null : mapping?.Find(name)?.Fields;

    private static bool HasIds(SchemaNode node)
    {
        foreach (var child in node.Children)
        {
            if (child.FieldId is not null || HasIds(child))
                return true;
        }
        return false;
    }

    private static string Describe(IcebergType type) => type switch
    {
        StructType => "struct",
        ListType => "list",
        MapType => "map",
        _ => type.GetType().Name,
    };

    private static string Describe(A.IArrowType type) => type switch
    {
        A.TimestampType ts => $"timestamp[{ts.Unit}, {ts.Timezone ?? "no zone"}]",
        A.Decimal128Type d => $"decimal128({d.Precision}, {d.Scale})",
        A.Decimal64Type d => $"decimal64({d.Precision}, {d.Scale})",
        A.FixedSizeBinaryType f => $"fixed_size_binary({f.ByteWidth})",
        _ => type.Name,
    };
}
