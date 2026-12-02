// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace EngineeredWood.Iceberg.Serialization;

/// <summary>
/// Serializes and deserializes Iceberg metadata objects to and from JSON using kebab-case naming
/// and Iceberg-specific converters for types, transforms, schemas, and table identifiers.
/// </summary>
public static class IcebergJsonSerializer
{
    private static readonly JsonSerializerOptions Options = CreateOptions();

    public static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions
        {
            PropertyNamingPolicy = KebabCaseNamingPolicy.Instance,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
            WriteIndented = false,
            // Source-generated context only — no reflection fallback, so the library stays trim/AOT safe.
            TypeInfoResolver = IcebergJsonContext.Default,
        };

        options.Converters.Add(new IcebergTypeConverter());
        options.Converters.Add(new TransformConverter());
        options.Converters.Add(new SchemaConverter());
        options.Converters.Add(new TableIdentifierConverter());

        return options;
    }

    /// <summary>Serializes a value to its Iceberg JSON representation.</summary>
    public static string Serialize<T>(T value) => value switch
    {
        // IcebergType / Transform are polymorphic hierarchies handled by a custom converter.
        // Route them through their (converter-backed) base type info so any concrete subtype
        // serializes correctly without registering each one in the source-generated context.
        IcebergType icebergType => JsonSerializer.Serialize(icebergType, Options.TypeInfo<IcebergType>()),
        Transform transform => JsonSerializer.Serialize(transform, Options.TypeInfo<Transform>()),
        TableMetadata { FormatVersion: 1 } v1 => SerializeV1(v1),
        // Polymorphic like the types above: any concrete update or requirement goes through its base's converter.
        TableUpdate update => JsonSerializer.Serialize(update, Options.TypeInfo<TableUpdate>()),
        TableRequirement requirement => JsonSerializer.Serialize(requirement, Options.TypeInfo<TableRequirement>()),
        _ => JsonSerializer.Serialize(value, Options.TypeInfo<T>()),
    };

    /// <summary>
    /// v1 table metadata as Iceberg Java's <c>TableMetadataParser</c> writes it: the current schema as
    /// <c>schema</c> and the default spec's fields as <c>partition-spec</c> (both required in v1, and all a v1 reader
    /// such as pyiceberg reads), and no <c>last-sequence-number</c> or snapshot <c>sequence-number</c>, which v1 does
    /// not have (iceberg-go refuses metadata that carries them).
    /// </summary>
    private static string SerializeV1(TableMetadata metadata)
    {
        var written = JsonNode.Parse(JsonSerializer.Serialize(metadata, Options.TypeInfo<TableMetadata>()))!.AsObject();
        var schema = JsonNode.Parse(Serialize(metadata.Schemas.First(s => s.SchemaId == metadata.CurrentSchemaId)));
        var spec = JsonNode.Parse(Serialize(metadata.PartitionSpecs.First(s => s.SpecId == metadata.DefaultSpecId)))!["fields"]!;

        var v1 = new JsonObject();
        foreach (var property in written.ToList())
        {
            written.Remove(property.Key);
            switch (property.Key)
            {
                case "last-sequence-number" or "schema" or "partition-spec":
                    continue; // v1 has no sequence numbers; schema and partition-spec are written from the metadata
                case "current-schema-id":
                    v1["schema"] = schema;
                    break;
                case "default-spec-id":
                    v1["partition-spec"] = spec.DeepClone();
                    break;
                case "snapshots" when property.Value is JsonArray snapshots:
                    foreach (var snapshot in snapshots.OfType<JsonObject>())
                        snapshot.Remove("sequence-number");
                    break;
            }

            v1[property.Key] = property.Value;
        }

        return v1.ToJsonString();
    }

    /// <summary>Deserializes an Iceberg JSON string into the specified type.</summary>
    public static T Deserialize<T>(string json) =>
        JsonSerializer.Deserialize(typeof(T) == typeof(TableMetadata) ? NormalizeV1(json) : json, Options.TypeInfo<T>())
        ?? throw new JsonException($"Failed to deserialize {typeof(T).Name}");

    /// <summary>
    /// v1 table metadata as Iceberg Java's <c>TableMetadataParser</c> reads it when it has only v1's singular
    /// fields, as older writers wrote it: <c>schema</c> is the only schema and the current one (its <c>schema-id</c>,
    /// else 0), <c>partition-spec</c> is spec 0 and the default spec (a field without a <c>field-id</c> takes 1000,
    /// 1001, ... by position), a missing <c>last-partition-id</c> is the greatest field id (999 with none), and missing
    /// <c>sort-orders</c> are the unsorted order alone, as default. Any
    /// other metadata is returned as it is.
    /// </summary>
    private static string NormalizeV1(string json)
    {
        if (JsonNode.Parse(json) is not JsonObject root
            || root["format-version"] is not JsonValue version || !version.TryGetValue(out int formatVersion) || formatVersion != 1)
            return json;

        bool changed = false;
        if (!root.ContainsKey("schemas") && root["schema"] is JsonObject schema)
        {
            var only = schema.DeepClone().AsObject();
            int schemaId = only["schema-id"] is JsonValue id && id.TryGetValue(out int sid) ? sid : 0;
            only["schema-id"] = schemaId;
            root["schemas"] = new JsonArray(only);
            if (!root.ContainsKey("current-schema-id"))
                root["current-schema-id"] = schemaId;
            changed = true;
        }

        if (!root.ContainsKey("partition-specs") && root["partition-spec"] is JsonArray specFields)
        {
            var fields = new JsonArray();
            int position = 0;
            foreach (var field in specFields)
            {
                var copy = field!.DeepClone().AsObject();
                if (!copy.ContainsKey("field-id"))
                    copy["field-id"] = 1000 + position;
                fields.Add((JsonNode)copy);
                position++;
            }

            root["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = fields });
            if (!root.ContainsKey("default-spec-id"))
                root["default-spec-id"] = 0;
            changed = true;
        }

        // v1 may leave sort orders out: the table is unsorted, as Java's parser reads it.
        if (!root.ContainsKey("sort-orders"))
        {
            root["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() });
            root["default-sort-order-id"] = 0;
            changed = true;
        }

        if (!root.ContainsKey("last-partition-id") && root["partition-specs"] is JsonArray specs)
        {
            int last = 999;
            foreach (var spec in specs)
            {
                if (spec?["fields"] is JsonArray fs)
                {
                    foreach (var f in fs)
                    {
                        if (f?["field-id"] is JsonValue fid && fid.TryGetValue(out int fieldId))
                            last = Math.Max(last, fieldId);
                    }
                }
            }
            root["last-partition-id"] = last;
            changed = true;
        }

        return changed ? root.ToJsonString() : json;
    }

    /// <summary>Returns the shared <see cref="JsonSerializerOptions"/> configured for Iceberg serialization.</summary>
    public static JsonSerializerOptions GetOptions() => Options;
}
