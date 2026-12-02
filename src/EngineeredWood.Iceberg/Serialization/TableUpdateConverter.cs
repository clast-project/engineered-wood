// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using static EngineeredWood.Iceberg.Serialization.JavaJsonUtil;

namespace EngineeredWood.Iceberg.Serialization;

/// <summary>
/// Reads and writes a <see cref="TableUpdate"/> as the REST catalog spec spells it, following Iceberg Java's
/// <c>MetadataUpdateParser</c>: the action is matched ignoring case, unknown fields are ignored, the legacy
/// <c>updated</c>/<c>removed</c> keys of <c>set-properties</c>/<c>remove-properties</c> are read, and refusals carry
/// Java's messages.
/// </summary>
internal sealed class TableUpdateConverter : JsonConverter<TableUpdate>
{
    public override TableUpdate Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        using var document = JsonDocument.ParseValue(ref reader);
        return Read(document.RootElement, options);
    }

    internal static TableUpdate Read(JsonElement node, JsonSerializerOptions options)
    {
        if (node.ValueKind != JsonValueKind.Object)
            throw new JsonException($"Cannot parse metadata update from non-object value: {Text(node)}");
        if (!node.TryGetProperty("action", out var actionNode) || actionNode.ValueKind == JsonValueKind.Null)
            throw new JsonException("Cannot parse metadata update. Missing field: action");

        var action = GetString(node, "action").ToLowerInvariant();
        return action switch
        {
            "assign-uuid" => new TableUpdate.AssignUuid(GetString(node, "uuid")),
            "upgrade-format-version" => new TableUpdate.UpgradeFormatVersion(GetInt(node, "format-version")),
            // last-column-id is not read: the server computes it, as Java's does.
            "add-schema" => new TableUpdate.AddSchema(ReadSchema(Get(node, "schema"), options)),
            "set-current-schema" => new TableUpdate.SetCurrentSchema(GetInt(node, "schema-id")),
            "add-spec" => new TableUpdate.AddPartitionSpec(ReadSpec(Get(node, "spec"), options)),
            "set-default-spec" => new TableUpdate.SetDefaultSpec(GetInt(node, "spec-id")),
            "add-sort-order" => new TableUpdate.AddSortOrder(Nested<SortOrder>(node, "sort-order", options)),
            "set-default-sort-order" => new TableUpdate.SetDefaultSortOrder(GetInt(node, "sort-order-id")),
            "add-snapshot" => new TableUpdate.AddSnapshot(ReadSnapshot(Get(node, "snapshot"), options)),
            "set-snapshot-ref" => ReadSetSnapshotRef(node),
            "remove-snapshot-ref" => new TableUpdate.RemoveSnapshotRef(GetString(node, "ref-name")),
            "remove-snapshots" => new TableUpdate.RemoveSnapshots(GetLongListOrNull(node, "snapshot-ids")
                ?? throw new JsonException("Invalid set of snapshot ids to remove: must be non-null [null]")),
            "set-location" => new TableUpdate.SetLocation(GetString(node, "location")),
            "set-properties" => new TableUpdate.SetProperties(
                GetStringMap(node, node.TryGetProperty("updates", out _) || !node.TryGetProperty("updated", out _)
                    ? "updates"
                    : "updated")),
            "remove-properties" => new TableUpdate.RemoveProperties(
                GetStringList(node, node.TryGetProperty("removals", out _) || !node.TryGetProperty("removed", out _)
                    ? "removals"
                    : "removed")),
            // The top-level snapshot-id Java writes beside the file is not read: the file names its snapshot.
            "set-statistics" => new TableUpdate.SetStatistics(Nested<StatisticsFile>(node, "statistics", options)),
            "remove-statistics" => new TableUpdate.RemoveStatistics(GetLong(node, "snapshot-id")),
            "set-partition-statistics" => new TableUpdate.SetPartitionStatistics(
                Nested<PartitionStatisticsFile>(node, "partition-statistics", options)),
            "remove-partition-statistics" => new TableUpdate.RemovePartitionStatistics(GetLong(node, "snapshot-id")),
            "remove-partition-specs" => new TableUpdate.RemovePartitionSpecs(GetIntList(node, "spec-ids")),
            "remove-schemas" => new TableUpdate.RemoveSchemas(GetIntList(node, "schema-ids")),
            "add-encryption-key" => new TableUpdate.AddEncryptionKey(Nested<EncryptedKey>(node, "encryption-key", options)),
            "remove-encryption-key" => new TableUpdate.RemoveEncryptionKey(GetString(node, "key-id")),
            _ => throw new JsonException($"Cannot convert metadata update action to json: {action}"),
        };
    }

    private static T Nested<T>(JsonElement node, string property, JsonSerializerOptions options) =>
        Get(node, property).Deserialize(options.TypeInfo<T>())
        ?? throw new JsonException($"Cannot parse missing field: {property}");

    private static Schema ReadSchema(JsonElement node, JsonSerializerOptions options)
    {
        var schema = node.Deserialize(options.TypeInfo<Schema>())
            ?? throw new JsonException("Cannot parse missing field: schema");
        // Java's Schema constructor refuses invalid identifier fields, so its parser does.
        try
        {
            SchemaIdentifierFields.Validate(schema);
        }
        catch (ArgumentException e)
        {
            throw new JsonException(e.Message, e);
        }
        return schema;
    }

    private static PartitionSpec ReadSpec(JsonElement spec, JsonSerializerOptions options)
    {
        // Java's PartitionSpecParser requires a spec id for a spec in an update.
        GetInt(spec, "spec-id");
        return spec.Deserialize(options.TypeInfo<PartitionSpec>())
            ?? throw new JsonException("Cannot parse missing field: spec");
    }

    private static Snapshot ReadSnapshot(JsonElement node, JsonSerializerOptions options)
    {
        // Java's SnapshotParser requires these; read as a record, a missing one would be 0.
        GetLong(node, "snapshot-id");
        GetLong(node, "timestamp-ms");
        if (!node.TryGetProperty("manifest-list", out _))
        {
            // Java also takes v1's embedded "manifests" list, which this library does not model.
            throw new JsonException(node.TryGetProperty("manifests", out _)
                ? "A snapshot with an embedded manifests list (v1) is not supported; it needs a manifest-list."
                : "Cannot parse missing list: manifests");
        }
        // Present, it must be a string: a null one would commit a snapshot no reader can open.
        GetString(node, "manifest-list");

        var snapshot = node.Deserialize(options.TypeInfo<Snapshot>())
            ?? throw new JsonException("Cannot parse missing field: snapshot");
        if (snapshot.FirstRowId is not null && snapshot.AddedRows is null)
            throw new JsonException("Invalid added-rows (required when first-row-id is set): null");
        return snapshot;
    }

    private static TableUpdate ReadSetSnapshotRef(JsonElement node)
    {
        var name = GetString(node, "ref-name");
        var snapshotId = GetLong(node, "snapshot-id");
        var typeText = GetString(node, "type");
        var type = typeText.ToLowerInvariant() switch
        {
            "branch" => SnapshotRefType.Branch,
            "tag" => SnapshotRefType.Tag,
            _ => throw new JsonException($"Invalid snapshot ref type: {typeText}"),
        };
        return new TableUpdate.SetSnapshotRef(name, new SnapshotRef
        {
            SnapshotId = snapshotId,
            Type = type,
            MinSnapshotsToKeep = GetIntOrNull(node, "min-snapshots-to-keep"),
            MaxSnapshotAgeMs = GetLongOrNull(node, "max-snapshot-age-ms"),
            MaxRefAgeMs = GetLongOrNull(node, "max-ref-age-ms"),
        });
    }

    public override void Write(Utf8JsonWriter writer, TableUpdate value, JsonSerializerOptions options)
    {
        writer.WriteStartObject();
        writer.WriteString("action", value.Action);
        switch (value)
        {
            case TableUpdate.AssignUuid u:
                writer.WriteString("uuid", u.Uuid);
                break;
            case TableUpdate.UpgradeFormatVersion u:
                writer.WriteNumber("format-version", u.FormatVersion);
                break;
            case TableUpdate.AddSchema u:
                writer.WritePropertyName("schema");
                JsonSerializer.Serialize(writer, u.Schema, options.TypeInfo<Schema>());
                writer.WriteNumber("last-column-id", TableMetadata.ComputeMaxFieldId(u.Schema));
                break;
            case TableUpdate.SetCurrentSchema u:
                writer.WriteNumber("schema-id", u.SchemaId);
                break;
            case TableUpdate.AddPartitionSpec u:
                writer.WritePropertyName("spec");
                JsonSerializer.Serialize(writer, u.Spec, options.TypeInfo<PartitionSpec>());
                break;
            case TableUpdate.SetDefaultSpec u:
                writer.WriteNumber("spec-id", u.SpecId);
                break;
            case TableUpdate.AddSortOrder u:
                writer.WritePropertyName("sort-order");
                JsonSerializer.Serialize(writer, u.SortOrder, options.TypeInfo<SortOrder>());
                break;
            case TableUpdate.SetDefaultSortOrder u:
                writer.WriteNumber("sort-order-id", u.SortOrderId);
                break;
            case TableUpdate.AddSnapshot u:
                writer.WritePropertyName("snapshot");
                WriteSnapshot(writer, u.Snapshot, options);
                break;
            case TableUpdate.SetSnapshotRef u:
                writer.WriteString("ref-name", u.RefName);
                writer.WriteNumber("snapshot-id", u.Ref.SnapshotId);
                writer.WriteString("type", u.Ref.Type == SnapshotRefType.Branch ? "branch" : "tag");
                if (u.Ref.MinSnapshotsToKeep is { } min)
                    writer.WriteNumber("min-snapshots-to-keep", min);
                if (u.Ref.MaxSnapshotAgeMs is { } maxSnapshotAge)
                    writer.WriteNumber("max-snapshot-age-ms", maxSnapshotAge);
                if (u.Ref.MaxRefAgeMs is { } maxRefAge)
                    writer.WriteNumber("max-ref-age-ms", maxRefAge);
                break;
            case TableUpdate.RemoveSnapshotRef u:
                writer.WriteString("ref-name", u.RefName);
                break;
            case TableUpdate.RemoveSnapshots u:
                writer.WriteStartArray("snapshot-ids");
                foreach (var id in u.SnapshotIds)
                    writer.WriteNumberValue(id);
                writer.WriteEndArray();
                break;
            case TableUpdate.SetLocation u:
                writer.WriteString("location", u.Location);
                break;
            case TableUpdate.SetProperties u:
                writer.WriteStartObject("updates");
                foreach (var pair in u.Updates)
                    writer.WriteString(pair.Key, pair.Value);
                writer.WriteEndObject();
                break;
            case TableUpdate.RemoveProperties u:
                writer.WriteStartArray("removals");
                foreach (var key in u.Removals)
                    writer.WriteStringValue(key);
                writer.WriteEndArray();
                break;
            case TableUpdate.SetStatistics u:
                // Java writes the snapshot id beside the file too, for readers of older REST specs.
                writer.WriteNumber("snapshot-id", u.Statistics.SnapshotId);
                writer.WritePropertyName("statistics");
                JsonSerializer.Serialize(writer, u.Statistics, options.TypeInfo<StatisticsFile>());
                break;
            case TableUpdate.RemoveStatistics u:
                writer.WriteNumber("snapshot-id", u.SnapshotId);
                break;
            case TableUpdate.SetPartitionStatistics u:
                writer.WritePropertyName("partition-statistics");
                JsonSerializer.Serialize(writer, u.PartitionStatistics, options.TypeInfo<PartitionStatisticsFile>());
                break;
            case TableUpdate.RemovePartitionStatistics u:
                writer.WriteNumber("snapshot-id", u.SnapshotId);
                break;
            case TableUpdate.RemovePartitionSpecs u:
                writer.WriteStartArray("spec-ids");
                foreach (var id in u.SpecIds)
                    writer.WriteNumberValue(id);
                writer.WriteEndArray();
                break;
            case TableUpdate.RemoveSchemas u:
                writer.WriteStartArray("schema-ids");
                foreach (var id in u.SchemaIds)
                    writer.WriteNumberValue(id);
                writer.WriteEndArray();
                break;
            case TableUpdate.AddEncryptionKey u:
                writer.WritePropertyName("encryption-key");
                JsonSerializer.Serialize(writer, u.EncryptionKey, options.TypeInfo<EncryptedKey>());
                break;
            case TableUpdate.RemoveEncryptionKey u:
                writer.WriteString("key-id", u.KeyId);
                break;
            default:
                throw new JsonException($"Cannot write metadata update {value.GetType().Name}.");
        }
        writer.WriteEndObject();
    }

    /// <summary>A snapshot as Java's <c>SnapshotParser</c> writes it: without a sequence number when it is 0 (v1).</summary>
    private static void WriteSnapshot(Utf8JsonWriter writer, Snapshot snapshot, JsonSerializerOptions options)
    {
        var node = JsonSerializer.SerializeToNode(snapshot, options.TypeInfo<Snapshot>())!.AsObject();
        if (snapshot.SequenceNumber == 0)
            node.Remove("sequence-number");
        node.WriteTo(writer);
    }
}
