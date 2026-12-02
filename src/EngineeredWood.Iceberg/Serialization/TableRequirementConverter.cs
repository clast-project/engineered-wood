// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Serialization;
using static EngineeredWood.Iceberg.Serialization.JavaJsonUtil;

namespace EngineeredWood.Iceberg.Serialization;

/// <summary>
/// Reads and writes a <see cref="TableRequirement"/> as the REST catalog spec spells it, following Iceberg Java's
/// <c>UpdateRequirementParser</c>: the type is matched ignoring case, and refusals carry Java's messages.
/// </summary>
internal sealed class TableRequirementConverter : JsonConverter<TableRequirement>
{
    public override TableRequirement Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        using var document = JsonDocument.ParseValue(ref reader);
        return Read(document.RootElement);
    }

    internal static TableRequirement Read(JsonElement node)
    {
        if (node.ValueKind != JsonValueKind.Object)
            throw new JsonException($"Cannot parse update requirement from non-object value: {Text(node)}");
        if (!node.TryGetProperty("type", out var typeNode) || typeNode.ValueKind == JsonValueKind.Null)
            throw new JsonException("Cannot parse update requirement. Missing field: type");

        var type = GetString(node, "type").ToLowerInvariant();
        return type switch
        {
            "assert-create" => new TableRequirement.AssertCreate(),
            "assert-table-uuid" => new TableRequirement.AssertTableUuid(GetString(node, "uuid")),
            "assert-ref-snapshot-id" => new TableRequirement.AssertRefSnapshotId(
                GetString(node, "ref"), GetLongOrNull(node, "snapshot-id")),
            "assert-last-assigned-field-id" => new TableRequirement.AssertLastAssignedFieldId(
                GetInt(node, "last-assigned-field-id")),
            "assert-current-schema-id" => new TableRequirement.AssertCurrentSchemaId(GetInt(node, "current-schema-id")),
            "assert-last-assigned-partition-id" => new TableRequirement.AssertLastAssignedPartitionId(
                GetInt(node, "last-assigned-partition-id")),
            "assert-default-spec-id" => new TableRequirement.AssertDefaultSpecId(GetInt(node, "default-spec-id")),
            "assert-default-sort-order-id" => new TableRequirement.AssertDefaultSortOrderId(
                GetInt(node, "default-sort-order-id")),
            _ => throw new JsonException($"Unrecognized update requirement. Cannot convert to json: {type}"),
        };
    }

    public override void Write(Utf8JsonWriter writer, TableRequirement value, JsonSerializerOptions options)
    {
        writer.WriteStartObject();
        writer.WriteString("type", value.Type);
        switch (value)
        {
            case TableRequirement.AssertCreate:
                break;
            case TableRequirement.AssertTableUuid r:
                writer.WriteString("uuid", r.Uuid);
                break;
            case TableRequirement.AssertRefSnapshotId r:
                writer.WriteString("ref", r.Ref);
                // Written as null, not left out, when the ref must not exist, as Java writes it.
                if (r.SnapshotId is { } id)
                    writer.WriteNumber("snapshot-id", id);
                else
                    writer.WriteNull("snapshot-id");
                break;
            case TableRequirement.AssertLastAssignedFieldId r:
                writer.WriteNumber("last-assigned-field-id", r.LastAssignedFieldId);
                break;
            case TableRequirement.AssertCurrentSchemaId r:
                writer.WriteNumber("current-schema-id", r.CurrentSchemaId);
                break;
            case TableRequirement.AssertLastAssignedPartitionId r:
                writer.WriteNumber("last-assigned-partition-id", r.LastAssignedPartitionId);
                break;
            case TableRequirement.AssertDefaultSpecId r:
                writer.WriteNumber("default-spec-id", r.DefaultSpecId);
                break;
            case TableRequirement.AssertDefaultSortOrderId r:
                writer.WriteNumber("default-sort-order-id", r.DefaultSortOrderId);
                break;
            default:
                throw new JsonException($"Cannot write update requirement {value.GetType().Name}.");
        }
        writer.WriteEndObject();
    }
}
