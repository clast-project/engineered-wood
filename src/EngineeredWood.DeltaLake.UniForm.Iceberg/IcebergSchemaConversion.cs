// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

using System.Text;
using System.Text.Json;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;

/// <summary>
/// The Iceberg schema of a Delta table, with the column-mapping ids as field ids, as delta-spark's converter builds
/// it (<c>IcebergSchemaUtils</c>, read from <c>delta-iceberg_2.13:4.4.1</c>), plus what the metrics and partition
/// conversions need to find a column by its Delta physical path.
/// </summary>
internal sealed class IcebergSchemaConversion
{
    private readonly Dictionary<string, Column> _byPhysicalPath = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Column> _topLevelByName = new(StringComparer.Ordinal);
    private readonly Dictionary<int, string> _physicalById = [];

    private readonly int _formatVersion;

    private IcebergSchemaConversion(Delta.ColumnMappingMode mode, int formatVersion)
    {
        Mode = mode;
        _formatVersion = formatVersion;
    }

    /// <summary>The column-mapping mode the physical paths were read under.</summary>
    public Delta.ColumnMappingMode Mode { get; }

    /// <summary>The top-level Iceberg fields; the schema id is the caller's to choose.</summary>
    public IReadOnlyList<Ice.NestedField> Fields { get; private set; } = [];

    /// <summary>
    /// The table's default name mapping (<c>schema.name-mapping.default</c>), which an Iceberg reader uses for a data
    /// file without Parquet field ids. Such a file names its columns as Delta wrote them, by PHYSICAL name: a file
    /// written before column mapping was enabled (its names then became the physical names), or by a writer that
    /// writes no ids. So each field is mapped from its physical name, and also from its logical name, as Iceberg's
    /// <c>MappingUtil.create</c> (delta-spark's mapping) maps it, unless that is the physical name of another field
    /// at the same level, where it would bind that field's column to this one.
    /// </summary>
    public string NameMappingJson { get; private set; } = "[]";

    /// <summary>
    /// A column Delta keeps statistics for or partitions by: a field outside any list or map, found by the dotted
    /// path of PHYSICAL names its statistics are keyed by.
    /// </summary>
    public sealed record Column(
        int Id, string Name, string PhysicalName, Ice.IcebergType Type, string DeltaTypeName);

    /// <summary>The column at the dotted physical path <paramref name="path"/>, outside any list or map.</summary>
    public bool TryGetByPhysicalPath(string path, out Column column) =>
        _byPhysicalPath.TryGetValue(path, out column!);

    /// <summary>The top-level column a Delta partition column names (by its logical name).</summary>
    public bool TryGetTopLevel(string name, out Column column) =>
        _topLevelByName.TryGetValue(name, out column!);

    /// <summary>Converts <paramref name="schema"/> for an Iceberg table of <paramref name="formatVersion"/>.</summary>
    /// <exception cref="NotSupportedException">A column has a type Iceberg cannot hold, or no column-mapping id.
    /// </exception>
    public static IcebergSchemaConversion Convert(
        Delta.StructType schema, Delta.ColumnMappingMode mode, int formatVersion)
    {
        var conversion = new IcebergSchemaConversion(mode, formatVersion);
        var fields = new List<Ice.NestedField>(schema.Fields.Count);
        foreach (var field in schema.Fields)
            fields.Add(conversion.ConvertField(field, physicalPrefix: null, topLevel: true, underCollection: false));
        conversion.Fields = fields;
        conversion.NameMappingJson = conversion.NameMapping(fields);
        return conversion;
    }

    private Ice.NestedField ConvertField(
        Delta.StructField field, string? physicalPrefix, bool topLevel, bool underCollection)
    {
        int id = Delta.ColumnMapping.GetFieldId(field)
            ?? throw new NotSupportedException(
                $"Column '{field.Name}' has no column-mapping id ('{Delta.ColumnMapping.FieldIdKey}'). Iceberg " +
                "conversion takes field ids from column mapping, which IcebergCompat requires.");
        string physical = Delta.ColumnMapping.GetPhysicalName(field, Mode);
        _physicalById[id] = physical;
        string physicalPath = physicalPrefix is null ? physical : physicalPrefix + "." + physical;

        // The nested ids of a list or map below this field are recorded on it, keyed by its physical name.
        var nestedIds = Delta.ColumnMapping.GetNestedIds(field);
        var type = ConvertType(field.Type, field.Name, physical, nestedIds, physicalPath, underCollection);

        if (!underCollection && type is Ice.PrimitiveType)
        {
            var column = new Column(id, field.Name, physical, type, ((Delta.PrimitiveType)field.Type).TypeName);
            _byPhysicalPath[physicalPath] = column;
            if (topLevel)
                _topLevelByName[field.Name] = column;
        }

        string? doc = field.Metadata is not null && field.Metadata.TryGetValue("comment", out string? comment)
            ? comment
            : null;
        // As delta-spark does, a default becomes a write-default from format version 3, and never an initial-default: that
        // is what a file without the column reads as, and Delta reads null there. It adds no column with a default, and
        // one set later applies to later writes only.
        JsonElement? writeDefault = _formatVersion >= 3
            && field.Type is Delta.PrimitiveType primitive
            && field.Metadata is not null
            && field.Metadata.TryGetValue(Delta.IcebergCompat.CurrentDefaultKey, out string? defaultText)
                ? IcebergWriteDefault.Convert(defaultText, primitive, type)
                : null;
        return new Ice.NestedField(
            id, field.Name, type, IsRequired: !field.Nullable, Doc: doc, WriteDefault: writeDefault);
    }

    private Ice.IcebergType ConvertType(
        Delta.DeltaDataType type,
        string columnName,
        string nestedIdPath,
        IReadOnlyList<KeyValuePair<string, int>> nestedIds,
        string physicalPath,
        bool underCollection)
    {
        switch (type)
        {
            case Delta.PrimitiveType primitive:
                return ConvertPrimitive(primitive.TypeName, columnName, _formatVersion);
            case Delta.StructType st:
            {
                var fields = new List<Ice.NestedField>(st.Fields.Count);
                foreach (var child in st.Fields)
                    fields.Add(ConvertField(child, physicalPath, topLevel: false, underCollection));
                return new Ice.StructType(fields);
            }
            case Delta.ArrayType array:
            {
                string elementPath = nestedIdPath + ".element";
                int elementId = NestedId(nestedIds, elementPath, columnName);
                var element = ConvertType(
                    array.ElementType, columnName, elementPath, nestedIds, physicalPath + ".element", true);
                return new Ice.ListType(elementId, element, ElementRequired: !array.ContainsNull);
            }
            case Delta.MapType map:
            {
                string keyPath = nestedIdPath + ".key";
                string valuePath = nestedIdPath + ".value";
                int keyId = NestedId(nestedIds, keyPath, columnName);
                int valueId = NestedId(nestedIds, valuePath, columnName);
                var key = ConvertType(map.KeyType, columnName, keyPath, nestedIds, physicalPath + ".key", true);
                var value = ConvertType(
                    map.ValueType, columnName, valuePath, nestedIds, physicalPath + ".value", true);
                return new Ice.MapType(keyId, key, valueId, value, ValueRequired: !map.ValueContainsNull);
            }
            default:
                throw new NotSupportedException(
                    $"Column '{columnName}' has a Delta type ({type}) that has no Iceberg equivalent.");
        }
    }

    private static int NestedId(IReadOnlyList<KeyValuePair<string, int>> nestedIds, string path, string columnName)
    {
        foreach (var entry in nestedIds)
        {
            if (string.Equals(entry.Key, path, StringComparison.Ordinal))
                return entry.Value;
        }
        throw new NotSupportedException(
            $"Column '{columnName}' records no nested id for '{path}' ('{Delta.ColumnMapping.NestedIdsKey}'). " +
            "IcebergCompatV2 requires one for every list element and map key and value.");
    }

    /// <summary>
    /// delta-spark's <c>IcebergSchemaUtils.convertAtomic</c>: byte and short widen to int, Delta's timestamp (which is
    /// UTC-adjusted) is <c>timestamptz</c>, and <c>timestamp_ntz</c> is <c>timestamp</c>. A <c>variant</c> is
    /// <c>variant</c>, which Iceberg has from format version 3 (IcebergCompatV3).
    /// </summary>
    internal static Ice.IcebergType ConvertPrimitive(string typeName, string columnName, int formatVersion)
    {
        switch (typeName)
        {
            case "string": return Ice.IcebergType.String;
            case "long": return Ice.IcebergType.Long;
            case "integer" or "short" or "byte": return Ice.IcebergType.Int;
            case "float": return Ice.IcebergType.Float;
            case "double": return Ice.IcebergType.Double;
            case "boolean": return Ice.IcebergType.Boolean;
            case "binary": return Ice.IcebergType.Binary;
            case "date": return Ice.IcebergType.Date;
            case "timestamp": return Ice.IcebergType.Timestamptz;
            case "timestamp_ntz": return Ice.IcebergType.Timestamp;
            case "variant" when formatVersion >= 3: return Ice.IcebergType.Variant;
            case "variant":
                throw new NotSupportedException(
                    $"Column '{columnName}' is a variant, which an Iceberg table below format version 3 cannot hold: " +
                    "variant columns convert with IcebergCompatV3.");
        }

        if (TryParseDecimal(typeName, out int precision, out int scale))
            return Ice.IcebergType.Decimal(precision, scale);

        throw new NotSupportedException(
            $"Column '{columnName}' has the Delta type '{typeName}', which this converter does not map to Iceberg.");
    }

    /// <summary>The precision and scale of a Delta <c>decimal(p,s)</c> type name.</summary>
    internal static bool TryParseDecimal(string typeName, out int precision, out int scale)
    {
        precision = scale = 0;
        if (!typeName.StartsWith("decimal(", StringComparison.Ordinal) || !typeName.EndsWith(")", StringComparison.Ordinal))
            return false;
        string[] parts = typeName.Substring(8, typeName.Length - 9).Split(',');
        return parts.Length == 2
            && int.TryParse(parts[0].Trim(), System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture, out precision)
            && int.TryParse(parts[1].Trim(), System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture, out scale)
            && precision is >= 1 and <= 38 && scale <= precision;
    }

    // ── The name mapping ──

    private string NameMapping(IReadOnlyList<Ice.NestedField> fields)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            WriteFields(writer, fields);
        }
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    private void WriteFields(Utf8JsonWriter writer, IReadOnlyList<Ice.NestedField> fields)
    {
        var physicalNames = new HashSet<string>(fields.Select(f => _physicalById[f.Id]), StringComparer.Ordinal);
        writer.WriteStartArray();
        foreach (var field in fields)
        {
            string physical = _physicalById[field.Id];
            string[] names = field.Name == physical ? [physical]
                : physicalNames.Contains(field.Name) ? [physical]
                : [field.Name, physical];
            WriteField(writer, field.Id, names, field.Type);
        }
        writer.WriteEndArray();
    }

    // Iceberg Java's NameMappingParser writes "names", then "field-id", then "fields" when there are any.
    private void WriteField(Utf8JsonWriter writer, int id, IReadOnlyList<string> names, Ice.IcebergType type)
    {
        writer.WriteStartObject();
        writer.WriteStartArray("names");
        foreach (string name in names)
            writer.WriteStringValue(name);
        writer.WriteEndArray();
        writer.WriteNumber("field-id", id);
        switch (type)
        {
            case Ice.StructType st:
                writer.WritePropertyName("fields");
                WriteFields(writer, st.Fields);
                break;
            case Ice.ListType list:
                writer.WritePropertyName("fields");
                writer.WriteStartArray();
                WriteField(writer, list.ElementId, ["element"], list.ElementType);
                writer.WriteEndArray();
                break;
            case Ice.MapType map:
                writer.WritePropertyName("fields");
                writer.WriteStartArray();
                WriteField(writer, map.KeyId, ["key"], map.KeyType);
                WriteField(writer, map.ValueId, ["value"], map.ValueType);
                writer.WriteEndArray();
                break;
        }
        writer.WriteEndObject();
    }
}
