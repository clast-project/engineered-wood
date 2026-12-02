// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests.Serialization;

/// <summary>
/// v1 table metadata is written as Iceberg Java 1.12's <c>TableMetadataParser</c> writes it (checked with a probe: a
/// v1 table with an append, a schema change and a spec change): the current schema as <c>schema</c> and the default
/// spec's fields as <c>partition-spec</c>, both of which v1 requires and v1 readers read (pyiceberg refuses v1 metadata
/// without <c>schema</c>), and no <c>last-sequence-number</c> or snapshot <c>sequence-number</c> (iceberg-go refuses v1
/// metadata that carries them). v2 and v3 metadata is written as before.
/// </summary>
public class V1MetadataSerializationTests
{
    private static readonly Schema Initial = new(0, [
        new NestedField(1, "id", IcebergType.Int, true),
        new NestedField(2, "p", IcebergType.Int, false),
    ]);

    private static TableMetadata Evolved(int formatVersion)
    {
        var md = TableMetadata.Create(Initial, new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity)]),
            location: "file:/t", formatVersion: formatVersion);
        md = new SchemaUpdate(md).AddColumn("z", IcebergType.Long).Apply();
        md = new PartitionSpecUpdate(md).AddField("id", Transform.Bucket(2)).Apply();
        var snapshot = new Snapshot(7, null, 1, 1, "file:/t/metadata/snap-7.avro",
            new Dictionary<string, string> { ["operation"] = "append" }, SchemaId: 1);
        return md with { Snapshots = [snapshot], CurrentSnapshotId = 7, LastSequenceNumber = 1 };
    }

    [Fact]
    public void V1_WritesSchemaAndPartitionSpec_AndNoSequenceNumbers()
    {
        var md = Evolved(1);
        using var doc = JsonDocument.Parse(IcebergJsonSerializer.Serialize(md));
        var root = doc.RootElement;

        // The current schema (with z, id 3), and the default spec's fields (with the bucket field).
        Assert.Equal(1, root.GetProperty("schema").GetProperty("schema-id").GetInt32());
        Assert.Equal(["id", "p", "z"], root.GetProperty("schema").GetProperty("fields").EnumerateArray().Select(f => f.GetProperty("name").GetString()));
        Assert.Equal(["p", "id_bucket_2"], root.GetProperty("partition-spec").EnumerateArray().Select(f => f.GetProperty("name").GetString()));
        Assert.False(root.TryGetProperty("last-sequence-number", out _));
        Assert.False(root.GetProperty("snapshots")[0].TryGetProperty("sequence-number", out _));
        // Next to the fields they stand for, as Java orders them.
        var keys = root.EnumerateObject().Select(p => p.Name).ToList();
        Assert.Equal(keys.IndexOf("current-schema-id") - 1, keys.IndexOf("schema"));
        Assert.Equal(keys.IndexOf("default-spec-id") - 1, keys.IndexOf("partition-spec"));

        // Read back, it is the same table: the v1-only fields are written from the metadata, not kept from the read.
        var back = IcebergJsonSerializer.Deserialize<TableMetadata>(IcebergJsonSerializer.Serialize(md));
        Assert.Equal(IcebergJsonSerializer.Serialize(md), IcebergJsonSerializer.Serialize(back));
        var evolvedAgain = new SchemaUpdate(back).AddColumn("w", IcebergType.String).Apply();
        using var again = JsonDocument.Parse(IcebergJsonSerializer.Serialize(evolvedAgain));
        Assert.Equal(4, again.RootElement.GetProperty("schema").GetProperty("fields").GetArrayLength());
        Assert.Single(again.RootElement.EnumerateObject(), p => p.Name == "schema");
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public void V1ReadBack_ThenUpgraded_WritesNoV1Fields(int formatVersion)
    {
        // v1 metadata as read from a file carries schema and partition-spec. They stand for the current schema and the
        // default spec, so an upgraded table must not keep a copy of them (Java's v2 writer drops them, and the copy
        // would go stale with the next schema or spec change).
        var read = IcebergJsonSerializer.Deserialize<TableMetadata>(IcebergJsonSerializer.Serialize(Evolved(1)));
        using var doc = JsonDocument.Parse(IcebergJsonSerializer.Serialize(read.UpgradeFormatVersion(formatVersion)));
        Assert.False(doc.RootElement.TryGetProperty("schema", out _));
        Assert.False(doc.RootElement.TryGetProperty("partition-spec", out _));
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public void V2AndV3_KeepUnmodelledPropertiesNamedLikeV1Fields(int formatVersion)
    {
        // Only v1's are the legacy aliases; in v2 and v3 they are unknown properties, which a rewrite keeps.
        var node = System.Text.Json.Nodes.JsonNode.Parse(IcebergJsonSerializer.Serialize(Evolved(formatVersion)))!.AsObject();
        node["schema"] = "kept";
        node["partition-spec"] = 7;
        var read = IcebergJsonSerializer.Deserialize<TableMetadata>(node.ToJsonString());

        using var doc = JsonDocument.Parse(IcebergJsonSerializer.Serialize(read));
        Assert.Equal("kept", doc.RootElement.GetProperty("schema").GetString());
        Assert.Equal(7, doc.RootElement.GetProperty("partition-spec").GetInt32());
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public void V2AndV3_KeepTheirSequenceNumbers_AndWriteNoV1Fields(int formatVersion)
    {
        using var doc = JsonDocument.Parse(IcebergJsonSerializer.Serialize(Evolved(formatVersion)));
        Assert.Equal(1, doc.RootElement.GetProperty("last-sequence-number").GetInt64());
        Assert.Equal(1, doc.RootElement.GetProperty("snapshots")[0].GetProperty("sequence-number").GetInt64());
        Assert.False(doc.RootElement.TryGetProperty("schema", out _));
        Assert.False(doc.RootElement.TryGetProperty("partition-spec", out _));
    }
}
