// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using EngineeredWood.Iceberg.Manifest;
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
/// the table's name mapping, matching names exactly; a file with ids never consults the mapping;</item>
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
    /// <param name="batch">The file's columns. A batch of no columns says only how many rows there are.</param>
    public RecordBatch Project(RecordBatch batch)
    {
        var fileFields = batch.Schema.FieldsList;
        var data = new ArrayData[fileFields.Count];
        for (int i = 0; i < data.Length; i++)
            data[i] = batch.Column(i).Data;

        var columns = ProjectFields(_fields, fileFields, data, batch.Length, _mapping, "");
        return new RecordBatch(ArrowSchema, columns.Select(ArrowArrayFactory.BuildArray), batch.Length);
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
            {
                // The partition tuple holds the value at the type the file was written with.
                if (constant.Type != field.Type)
                    throw new NotSupportedException(
                        $"Field '{at}' is {Describe(field.Type)} in the table schema, but the data file's identity partition " +
                        $"holds it as {Describe(constant.Type)}; reading a promoted type is not supported yet.");
                columns.Add(ConstantArrays.Of(field.Type, constant.Value, length));
            }
            else if (byId.TryGetValue(field.Id, out var match))
                columns.Add(ProjectValue(field.Type, fileFields[match.Index], fileData[match.Index], match.Mapping, at));
            else
                columns.Add(ConstantArrays.Missing(field, length));
        }
        return columns;
    }

    private ArrayData ProjectValue(IcebergType type, Field fileField, ArrayData data, NameMapping? mapping, string path)
    {
        switch (type)
        {
            case StructType st when fileField.DataType is A.StructType fileStruct:
            {
                // A struct's children cover its offset as well as its length.
                int childLength = data.Offset + data.Length;
                var children = ProjectFields(st.Fields, fileStruct.Fields, data.Children, childLength, mapping, path);
                return new ArrayData(
                    IcebergArrowSchema.ToArrowType(st), data.Length, data.NullCount, data.Offset, [data.Buffers[0]], children);
            }
            case MapType mt when fileField.DataType is A.MapType fileMap:
            {
                var entries = data.Children[0];
                var key = ProjectValue(mt.KeyType, fileMap.KeyField, entries.Children[0], Child(mapping, "key"), path + ".key");
                var value = ProjectValue(mt.ValueType, fileMap.ValueField, entries.Children[1], Child(mapping, "value"), path + ".value");
                var mapType = (A.MapType)IcebergArrowSchema.ToArrowType(mt);
                var projectedEntries = new ArrayData(
                    mapType.KeyValueType, entries.Length, entries.NullCount, entries.Offset, entries.Buffers, [key, value]);
                return new ArrayData(mapType, data.Length, data.NullCount, data.Offset, data.Buffers, [projectedEntries]);
            }
            case ListType lt when fileField.DataType is A.ListType fileList:
            {
                var element = ProjectValue(lt.ElementType, fileList.ValueField, data.Children[0], Child(mapping, "element"), path + ".element");
                return new ArrayData(
                    IcebergArrowSchema.ToArrowType(lt), data.Length, data.NullCount, data.Offset, data.Buffers, [element]);
            }
            case NestedType:
                throw new InvalidDataException(
                    $"Field '{path}' is a {Describe(type)} in the table schema, but the data file holds {fileField.DataType.Name}.");
        }

        var expected = IcebergArrowSchema.ToArrowType(type);
        if (SameLayout(expected, data.DataType))
            return data.DataType is A.TimestampType ? Relabel(data, expected) : data;

        throw new NotSupportedException(
            $"Field '{path}' is {Describe(type)} in the table schema, but the data file holds {Describe(data.DataType)}; " +
            "reading a promoted type is not supported yet.");
    }

    /// <summary>
    /// Whether a file's values are the table type's values as they are. A timestamp's zone is the table's to say:
    /// a file that annotates with the legacy <c>TIMESTAMP_MICROS</c> converted type reads back as UTC either way.
    /// </summary>
    private static bool SameLayout(A.IArrowType expected, A.IArrowType actual) => (expected, actual) switch
    {
        (A.TimestampType e, A.TimestampType a) => e.Unit == a.Unit,
        (A.Time64Type e, A.Time64Type a) => e.Unit == a.Unit,
        (A.Decimal128Type e, A.Decimal128Type a) => e.Precision == a.Precision && e.Scale == a.Scale,
        (A.FixedSizeBinaryType e, A.FixedSizeBinaryType a) => e.ByteWidth == a.ByteWidth,
        _ => expected.TypeId == actual.TypeId,
    };

    private static ArrayData Relabel(ArrayData data, A.IArrowType type) =>
        new(type, data.Length, data.NullCount, data.Offset, data.Buffers, data.Children, data.Dictionary);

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
