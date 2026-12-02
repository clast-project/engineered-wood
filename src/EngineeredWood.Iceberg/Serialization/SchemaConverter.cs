// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Serialization;

namespace EngineeredWood.Iceberg.Serialization;

internal sealed class SchemaConverter : JsonConverter<Schema>
{
    private static readonly HashSet<string> KnownProperties =
        ["schema-id", "type", "fields", "identifier-field-ids"];

    public override Schema Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        using var doc = JsonDocument.ParseValue(ref reader);
        var root = doc.RootElement;

        // Optional, as in Java's SchemaParser, which reads a schema without one as schema 0.
        var schemaId = root.TryGetProperty("schema-id", out var idElement) && idElement.ValueKind != JsonValueKind.Null
            ? idElement.GetInt32()
            : 0;
        var fields = root.GetProperty("fields").Deserialize(options.TypeInfo<List<NestedField>>())!;

        IReadOnlyList<int>? identifierFieldIds = null;
        if (root.TryGetProperty("identifier-field-ids", out var idsElement))
            identifierFieldIds = idsElement.Deserialize(options.TypeInfo<List<int>>());

        return new Schema(schemaId, fields, identifierFieldIds)
        {
            AdditionalProperties = UnknownProperties.Collect(root, KnownProperties),
        };
    }

    public override void Write(Utf8JsonWriter writer, Schema value, JsonSerializerOptions options)
    {
        writer.WriteStartObject();
        writer.WriteNumber("schema-id", value.SchemaId);
        writer.WriteString("type", "struct");
        writer.WritePropertyName("fields");
        JsonSerializer.Serialize(writer, value.Fields, options.TypeInfo<IReadOnlyList<NestedField>>());

        if (value.IdentifierFieldIds is not null)
        {
            writer.WritePropertyName("identifier-field-ids");
            JsonSerializer.Serialize(writer, value.IdentifierFieldIds, options.TypeInfo<IReadOnlyList<int>>());
        }

        UnknownProperties.Write(writer, value.AdditionalProperties, KnownProperties);

        writer.WriteEndObject();
    }
}
