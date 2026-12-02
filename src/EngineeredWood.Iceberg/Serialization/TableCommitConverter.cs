// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Serialization;

namespace EngineeredWood.Iceberg.Serialization;

/// <summary>
/// Reads and writes a <see cref="TableCommit"/> as the body of the REST spec's commit request
/// (<c>{"requirements": [...], "updates": [...]}</c>), as Iceberg Java's <c>UpdateTableRequestParser</c> does: a
/// missing list is empty, and an <c>identifier</c> (sent in a multi-table commit) is not part of the commit itself.
/// </summary>
internal sealed class TableCommitConverter : JsonConverter<TableCommit>
{
    public override TableCommit Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        using var document = JsonDocument.ParseValue(ref reader);
        var node = document.RootElement;
        if (node.ValueKind != JsonValueKind.Object)
            throw new JsonException($"Cannot parse update table request from non-object value: {JavaJsonUtil.Text(node)}");

        var requirements = new List<TableRequirement>();
        if (node.TryGetProperty("requirements", out var reqs) && reqs.ValueKind != JsonValueKind.Null)
        {
            foreach (var item in Array(reqs, "requirements"))
                requirements.Add(TableRequirementConverter.Read(item));
        }

        var updates = new List<TableUpdate>();
        if (node.TryGetProperty("updates", out var ups) && ups.ValueKind != JsonValueKind.Null)
        {
            foreach (var item in Array(ups, "updates"))
                updates.Add(TableUpdateConverter.Read(item, options));
        }

        return new TableCommit(requirements, updates);
    }

    private static JsonElement.ArrayEnumerator Array(JsonElement value, string property) =>
        value.ValueKind == JsonValueKind.Array
            ? value.EnumerateArray()
            : throw new JsonException($"Cannot parse {property} from non-array: {JavaJsonUtil.Text(value)}");

    public override void Write(Utf8JsonWriter writer, TableCommit value, JsonSerializerOptions options)
    {
        writer.WriteStartObject();
        writer.WriteStartArray("requirements");
        foreach (var requirement in value.Requirements)
            JsonSerializer.Serialize(writer, requirement, options.TypeInfo<TableRequirement>());
        writer.WriteEndArray();
        writer.WriteStartArray("updates");
        foreach (var update in value.Updates)
            JsonSerializer.Serialize(writer, update, options.TypeInfo<TableUpdate>());
        writer.WriteEndArray();
        writer.WriteEndObject();
    }
}
