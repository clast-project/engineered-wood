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
        JsonSerializer.Deserialize(json, Options.TypeInfo<T>())
        ?? throw new JsonException($"Failed to deserialize {typeof(T).Name}");

    /// <summary>Returns the shared <see cref="JsonSerializerOptions"/> configured for Iceberg serialization.</summary>
    public static JsonSerializerOptions GetOptions() => Options;
}
