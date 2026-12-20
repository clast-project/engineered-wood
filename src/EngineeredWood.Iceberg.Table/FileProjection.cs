// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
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
    private readonly DataFileSchema _fileSchema;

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
        : this(fields, constants, DataFileSchema.Of(fileSchema), mapping)
    {
    }

    /// <param name="fields">The table schema's fields, as the rows are to hold them.</param>
    /// <param name="constants">As the other constructor's.</param>
    /// <param name="fileSchema">The data file's schema, in any format.</param>
    /// <param name="mapping">The table's name mapping, or null.</param>
    public FileProjection(
        IReadOnlyList<NestedField> fields,
        IReadOnlyDictionary<int, PartitionValue> constants,
        DataFileSchema fileSchema,
        NameMapping? mapping)
    {
        _fields = fields;
        _constants = constants;
        _fileSchema = fileSchema;
        _fileHasIds = fileSchema.HasIds;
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
            return ProjectBorrowed(batch);
    }

    /// <summary>
    /// As <see cref="Project"/>, but <paramref name="batch"/> stays its owner's (a batch a <c>RowPredicate</c> is asked
    /// about): the rows returned hold their own references to the buffers they share with it.
    /// </summary>
    public RecordBatch ProjectBorrowed(RecordBatch batch)
    {
        var fileFields = batch.Schema.FieldsList;
        var data = new ArrayData[fileFields.Count];
        for (int i = 0; i < data.Length; i++)
            data[i] = batch.Column(i).Data;

        var columns = ProjectFields(_fields, fileFields, data, batch.Length, new Reach(0, batch.Length), _mapping, "");
        return new RecordBatch(ArrowSchema, columns.Select(ArrowArrayFactory.BuildArray), batch.Length);
    }

    private IReadOnlyList<string> SelectColumns(DataFileSchema fileSchema)
    {
        var wanted = new HashSet<int>(_fields.Where(f => !_constants.ContainsKey(f.Id)).Select(f => f.Id));
        var names = new List<string>();
        foreach (var (name, fieldId) in fileSchema.Columns)
        {
            if (FileId(name, fieldId, _mapping)?.Id is { } id && wanted.Contains(id))
                names.Add(name);
        }
        return names;
    }

    private List<ArrayData> ProjectFields(
        IReadOnlyList<NestedField> fields,
        IReadOnlyList<Field> fileFields,
        IReadOnlyList<ArrayData> fileData,
        int length,
        Reach reach,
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
                columns.Add(ProjectValue(field.Type, field.Id, fileFields[match.Index], fileData[match.Index], reach, match.Mapping, at));
            else
                columns.Add(ConstantArrays.Missing(field, length));
        }
        return columns;
    }

    /// <summary>
    /// An identity-partition value as a value of the field's type in the schema read. A value written before its source
    /// column was promoted (an int since promoted to long) is widened. The manifest reader may also type a partition
    /// tuple by the table's current schema, so a snapshot read from before a promotion gets its value at the promoted
    /// type: the value was written at the field's type, and narrows back exactly.
    /// </summary>
    /// <remarks>The spec forbids promoting a partition source from date to timestamp, so that is not read.</remarks>
    internal static object? PartitionConstant(NestedField field, PartitionValue constant, string path)
    {
        if (constant.Type == field.Type || constant.Value is null)
            return constant.Value;

        switch (field.Type, constant.Type, constant.Value)
        {
            // Widening: the file was written before the promotion.
            case (LongType, IntegerType, int value):
                return (long)value;
            case (DoubleType, FloatType, float value):
                return (double)value;
            case (DecimalType to, DecimalType from, System.Numerics.BigInteger value)
                when to.Scale == from.Scale && to.Precision >= from.Precision:
                return value;

            // Narrowing: the tuple was typed by a schema newer than the one read.
            case (IntegerType, LongType, long value) when value is >= int.MinValue and <= int.MaxValue:
                return (int)value;
            case (FloatType, DoubleType, double value) when (double)(float)value == value || double.IsNaN(value):
                return (float)value;
            case (DecimalType to, DecimalType from, System.Numerics.BigInteger value)
                when to.Scale == from.Scale && to.Precision <= from.Precision
                    && Values.IcebergLiterals.FitsPrecision(value, to.Precision):
                return value;
        }

        throw new InvalidDataException(
            $"Field '{path}' is {Describe(field.Type)} in the table schema, but the data file's identity partition holds " +
            $"{constant.Value} as {Describe(constant.Type)}, which is not a value of that type.");
    }

    /// <summary>
    /// A file column's values as values of <paramref name="type"/>. The result holds its own references to the buffers
    /// it shares with <paramref name="data"/> (<see cref="ArrowBuffer.Retain"/>), so the file's batch can be disposed.
    /// <para>Only the slots in <paramref name="reach"/> are rows of the batch: a value elsewhere is not checked
    /// (<see cref="Reach"/>).</para>
    /// </summary>
    private ArrayData ProjectValue(
        IcebergType type, int fieldId, Field fileField, ArrayData data, Reach reach, NameMapping? mapping, string path)
    {
        switch (type)
        {
            // No Arrow struct has no fields, so a struct whose fields were all dropped reads as Arrow's null type
            // (see IcebergArrowSchema), which can hold only nulls.
            case StructType { Fields.Count: 0 } when fileField.DataType is A.StructType:
                if (data.NullCount != data.Length)
                    throw new NotSupportedException(
                        $"Field '{path}' is a struct with no fields, and the data file holds non-null values of it; a " +
                        "non-null struct with no fields has no Arrow type, so it is not read.");
                return ConstantArrays.Nulls(type, data.Length);
            case StructType st when fileField.DataType is A.StructType fileStruct:
            {
                // A struct's children cover its offset as well as its length.
                int childLength = data.Offset + data.Length;
                var children = ProjectFields(
                    st.Fields, fileStruct.Fields, data.Children, childLength, reach.Shifted(data.Offset), mapping, path);
                return new ArrayData(
                    IcebergArrowSchema.ToArrowType(st), data.Length, data.NullCount, data.Offset, Retain([data.Buffers[0]]), children);
            }
            case MapType mt when fileField.DataType is A.MapType fileMap:
            {
                var entries = data.Children[0];
                var keyReach = Reach.Elements(data, reach).Shifted(entries.Offset);
                var key = ProjectChild(
                    mt.KeyId, mt.KeyType, required: true, fileMap.KeyField, entries.Children[0], keyReach, mapping, "key", path);
                var value = ProjectChild(
                    mt.ValueId, mt.ValueType, mt.ValueRequired, fileMap.ValueField, entries.Children[1], keyReach, mapping, "value", path);
                var mapType = (A.MapType)IcebergArrowSchema.ToArrowType(mt);
                var projectedEntries = new ArrayData(
                    mapType.KeyValueType, entries.Length, entries.NullCount, entries.Offset, Retain(entries.Buffers), [key, value]);
                return new ArrayData(mapType, data.Length, data.NullCount, data.Offset, Retain(data.Buffers), [projectedEntries]);
            }
            case ListType lt when fileField.DataType is A.ListType fileList:
            {
                var element = ProjectChild(
                    lt.ElementId, lt.ElementType, lt.ElementRequired, fileList.ValueField, data.Children[0],
                    Reach.Elements(data, reach), mapping, "element", path);
                return new ArrayData(
                    IcebergArrowSchema.ToArrowType(lt), data.Length, data.NullCount, data.Offset, Retain(data.Buffers), [element]);
            }
            case VariantType:
                return Variant(fileField, data, path);
            case NestedType:
                throw new InvalidDataException(
                    $"Field '{path}' is a {Describe(type)} in the table schema, but the data file holds {fileField.DataType.Name}.");
        }

        var expected = IcebergArrowSchema.ToArrowType(type);
        if (SameLayout(expected, data.DataType, fieldId))
            return new ArrayData(expected, data.Length, data.NullCount, data.Offset, Retain(data.Buffers), [], null);
        if (Promote(type, expected, data, reach, path) is { } promoted)
            return promoted;
        if (expected is A.TimestampType { Unit: A.TimeUnit.Microsecond or A.TimeUnit.Nanosecond } to
            && data.DataType is A.TimestampType { Unit: A.TimeUnit.Millisecond } from
            && (SameZone(to, from) || !HasLogicalTimestamp(fieldId)))
        {
            return FromMillis(expected, data, to.Unit == A.TimeUnit.Microsecond ? 1000 : 1_000_000, reach, path);
        }

        throw new InvalidDataException(
            $"Field '{path}' is {Describe(type)} in the table schema, but the data file holds {Describe(data.DataType)}, " +
            "which does not promote to it.");
    }

    /// <summary>
    /// A variant column as the reader's variant type. The Parquet reader gives a VARIANT-annotated group the variant
    /// extension type, a shredded one reassembled into <c>metadata</c> and <c>value</c>; its storage fields are taken
    /// by name, so their order and nullability in the file do not matter.
    /// </summary>
    private static ArrayData Variant(Field fileField, ArrayData data, string path)
    {
        if (fileField.DataType is not Apache.Arrow.VariantType { StorageType: A.StructType storage })
            throw new InvalidDataException(
                $"Field '{path}' is a variant in the table schema, but the data file holds {Describe(fileField.DataType)} " +
                "without the VARIANT annotation.");

        var expected = IcebergArrowSchema.ToArrowType(IcebergType.Variant);
        var expectedStorage = (A.StructType)((Apache.Arrow.VariantType)expected).StorageType;
        var children = new ArrayData[expectedStorage.Fields.Count];
        for (int i = 0; i < children.Length; i++)
        {
            string name = expectedStorage.Fields[i].Name;
            int index = storage.GetFieldIndex(name);
            if (index < 0 || storage.Fields.Count != children.Length || storage.Fields[index].DataType is not A.BinaryType)
                throw new InvalidDataException(
                    $"Field '{path}' is a variant, but the data file's variant is not a struct of binary metadata and value.");
            var child = data.Children[index];
            children[i] = new ArrayData(
                expectedStorage.Fields[i].DataType, child.Length, child.NullCount, child.Offset, Retain(child.Buffers), [], null);
        }
        return new ArrayData(expected, data.Length, data.NullCount, data.Offset, Retain(data.Buffers), children);
    }

    /// <summary>
    /// A file column written before its field was promoted, as values of the promoted type, or null when
    /// <paramref name="type"/> is not a promotion of the file's type. The spec's promotions are int to long, float to
    /// double, decimal(P, S) to decimal(P', S) with P' &gt; P, and from v3, date to timestamp or timestamp_ns (midnight
    /// of the date; a date the promoted type cannot hold is an error, as the spec requires). An <c>unknown</c> column
    /// is never written, so a field promoted from one is missing from the file, not read here.
    /// </summary>
    /// <remarks>
    /// <para>An <c>int</c> is also read from an INT32 column annotated INT(8) or INT(16), which the Parquet reader
    /// gives as Int8 or Int16, as Java's Parquet readers read it as an int: Delta writes its byte and short columns
    /// so, and UniForm converts them to <c>int</c> (#1134). A millisecond timestamp column (TIMESTAMP(MILLIS)) is
    /// read as a timestamp the same way, its values rescaled (see <see cref="FromMillis"/>).</para>
    /// <para>The result keeps the file's validity bitmap and offset; only the values buffer is new, converted for every
    /// slot up to the offset plus the length. A decimal's values are already 16 bytes (the Parquet reader reads every
    /// decimal as Decimal128 here), so it only takes the wider type.</para>
    /// </remarks>
    private static ArrayData? Promote(IcebergType type, A.IArrowType expected, ArrayData data, Reach reach, string path) =>
        (type, data.DataType) switch
        {
            (LongType, A.Int32Type) => Widen<int, long>(expected, data, static v => v),
            (IntegerType, A.Int8Type) => Widen<sbyte, int>(expected, data, static v => v),
            (IntegerType, A.Int16Type) => Widen<short, int>(expected, data, static v => v),
            (DoubleType, A.FloatType) => Widen<float, double>(expected, data, static v => v),
            (DecimalType to, A.Decimal128Type from) when to.Scale == from.Scale && to.Precision >= from.Precision =>
                new ArrayData(expected, data.Length, data.NullCount, data.Offset, Retain(data.Buffers), [], null),
            (TimestampType, A.Date32Type) => FromDates(expected, data, MicrosPerDay, reach, path),
            (TimestampNsType, A.Date32Type) => FromDates(expected, data, MicrosPerDay * 1000, reach, path),
            _ => null,
        };

    private const long MicrosPerDay = 86_400_000_000L;

    private static ArrayData Widen<TFrom, TTo>(A.IArrowType expected, ArrayData data, Func<TFrom, TTo> widen)
        where TFrom : struct
        where TTo : struct
    {
        // Null slots too: whatever they hold widens as harmlessly as it reads.
        var from = data.Buffers[1].Span.CastTo<TFrom>();
        int end = data.Offset + data.Length;
        var bytes = new byte[checked(end * Unsafe.SizeOf<TTo>())];
        var to = MemoryMarshal.Cast<byte, TTo>(bytes.AsSpan());
        for (int i = 0; i < end; i++)
            to[i] = widen(from[i]);
        return new ArrayData(
            expected, data.Length, data.NullCount, data.Offset, [data.Buffers[0].Retain(), new ArrowBuffer(bytes)], [], null);
    }

    /// <summary>A millisecond timestamp column as microseconds or nanoseconds (<paramref name="factor"/> per
    /// millisecond); a value the finer unit cannot hold is an error.</summary>
    private static ArrayData FromMillis(A.IArrowType expected, ArrayData data, long factor, Reach reach, string path)
    {
        // Only valid slots of the batch's rows are checked: a null slot's garbage, or a deleted row's value beside the
        // rows a slice keeps, must not fail the read. The others are left zero.
        var millis = data.Buffers[1].Span.CastTo<long>();
        var validity = data.Buffers[0];
        int end = data.Offset + data.Length;
        var bytes = new byte[checked(end * sizeof(long))];
        var values = MemoryMarshal.Cast<byte, long>(bytes.AsSpan());
        for (int i = data.Offset + reach.Start; i < data.Offset + reach.End; i++)
        {
            if (!validity.IsEmpty && !BitUtility.GetBit(validity.Span, i))
                continue;
            long ms = millis[i];
            if (ms > long.MaxValue / factor || ms < long.MinValue / factor)
                throw new InvalidDataException(
                    $"Field '{path}' is {Describe(expected)}, which cannot hold the data file's timestamp of {ms} ms " +
                    "from the epoch.");
            values[i] = ms * factor;
        }
        return new ArrayData(
            expected, data.Length, data.NullCount, data.Offset, [validity.Retain(), new ArrowBuffer(bytes)], [], null);
    }

    private static ArrayData FromDates(A.IArrowType expected, ArrayData data, long unitsPerDay, Reach reach, string path)
    {
        // Only valid slots of the batch's rows are checked: a null slot's garbage, or a deleted row's value beside the
        // rows a slice keeps, must not fail the read. The others are left zero.
        var days = data.Buffers[1].Span.CastTo<int>();
        var validity = data.Buffers[0];
        int end = data.Offset + data.Length;
        var bytes = new byte[checked(end * sizeof(long))];
        var values = MemoryMarshal.Cast<byte, long>(bytes.AsSpan());
        for (int i = data.Offset + reach.Start; i < data.Offset + reach.End; i++)
        {
            if (!validity.IsEmpty && !BitUtility.GetBit(validity.Span, i))
                continue;
            long day = days[i];
            if (day > long.MaxValue / unitsPerDay || day < long.MinValue / unitsPerDay)
                throw new InvalidDataException(
                    $"Field '{path}' was promoted from date to {Describe(expected)}, which cannot hold the data file's date " +
                    $"{day} days from the epoch.");
            values[i] = day * unitsPerDay;
        }
        return new ArrayData(
            expected, data.Length, data.NullCount, data.Offset, [validity.Retain(), new ArrowBuffer(bytes)], [], null);
    }

    /// <summary>
    /// A list's element or a map's key or value, which must carry the id the schema gives it, as a struct's fields
    /// must. One the file does not have (another id, none, or a name mapping without it) is missing: null when optional
    /// (the elements, keys or values themselves, not the lists or maps), and an error when required.
    /// </summary>
    private ArrayData ProjectChild(
        int id, IcebergType type, bool required, Field fileField, ArrayData data, Reach reach, NameMapping? mapping,
        string name, string path)
    {
        string at = path + "." + name;
        var resolved = _fileHasIds ? FileId(fileField, null) : FileId(name, null, mapping);
        if (resolved?.Id == id)
            return ProjectValue(type, id, fileField, data, reach, resolved.Value.Mapping, at);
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

    private bool HasLogicalTimestamp(int fieldId) => _fileSchema.HasLogicalTimestamp(fieldId);

    /// <summary>
    /// The slots of an array, [<see cref="Start"/>, <see cref="End"/>) counted from its offset, that hold rows of the
    /// batch. At the top level that is every slot. A struct's children cover its offset too, and a list's or map's
    /// values hold every entry of the decode it was sliced from; a batch of the rows kept around a delete is such a
    /// slice (#1193), so its nested children also hold the deleted rows, which a promotion must not check (#1207).
    /// </summary>
    private readonly record struct Reach(int Start, int End)
    {
        /// <summary>The same slots of a struct's child, which counts from the struct's <paramref name="offset"/>.</summary>
        public Reach Shifted(int offset) => new(offset + Start, offset + End);

        /// <summary>The entries of a list's or map's child that the slots <paramref name="reach"/> of
        /// <paramref name="list"/> hold, from its offsets.</summary>
        public static Reach Elements(ArrayData list, Reach reach)
        {
            if (reach.Start == reach.End)
                return new(0, 0); // an empty list may have no offsets buffer
            var offsets = MemoryMarshal.Cast<byte, int>(list.Buffers[1].Span);
            return new(offsets[list.Offset + reach.Start], offsets[list.Offset + reach.End]);
        }
    }

    private static ArrowBuffer[] Retain(IReadOnlyList<ArrowBuffer> buffers)
    {
        var retained = new ArrowBuffer[buffers.Count];
        for (int i = 0; i < retained.Length; i++)
            retained[i] = buffers[i].Retain();
        return retained;
    }

    /// <summary>The id of a file field, and the mapping of its own fields when ids come from a name mapping.</summary>
    private (int Id, NameMapping? Mapping)? FileId(Field field, NameMapping? mapping) =>
        FileId(field.Name, DataFileSchema.FieldId(field), mapping);

    private (int Id, NameMapping? Mapping)? FileId(string name, int? fieldId, NameMapping? mapping)
    {
        if (_fileHasIds)
            return fieldId is { } id ? (id, null) : null;
        return mapping?.Find(name) is { FieldId: { } mapped } field ? (mapped, field.Fields) : null;
    }

    private NameMapping? Child(NameMapping? mapping, string name) =>
        _fileHasIds ? null : mapping?.Find(name)?.Fields;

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
