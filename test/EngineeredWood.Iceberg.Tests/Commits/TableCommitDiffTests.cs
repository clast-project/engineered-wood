// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Corpus;
using EngineeredWood.Iceberg.Tests.Lineage;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para><see cref="TableCommit.Diff"/> against Iceberg Java 1.12. <c>TestData/rest-model/DiffOracle.java</c> ran
/// Java's own operations (creates, appends, schema, spec and sort-order changes, properties, refs, statistics,
/// expiry, an upgrade) and recorded the metadata before and after each commit with the updates Java sent and the
/// requirements its REST client derived. Diff of the same two versions must give the same lists, and applying them
/// must give the later version back.</para>
/// <para>Every commit the tests' catalogs take is checked the same way by <see cref="CommitRoundTrip"/>; the
/// corpora written by Spark, iceberg-go and iceberg-rust are checked here, one version against the next.</para>
/// </summary>
public class TableCommitDiffTests
{
    private static readonly Lazy<JsonElement> Root = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "rest-model", "rest-diff-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.Clone();
    });

    /// <summary>Cases where Diff's list is Java's in another order: Java sends a transaction's updates in the order
    /// its operations ran, which the metadata does not record, so Diff uses its own order.</summary>
    private static readonly HashSet<string> OrderDivergences = ["append and set a property in one transaction"];

    /// <summary>Cases where Java also moves a ref through a snapshot the same commit adds after it (each operation of
    /// a transaction moves the branch). The metadata shows only where the ref ends, so Diff sets it there once; Java's
    /// server leaves the intermediate snapshot out of the log, so the table is the same.</summary>
    private static readonly HashSet<string> IntermediateRefDivergences = ["two appends in one transaction"];

    public static TheoryData<string> Cases()
    {
        var data = new TheoryData<string>();
        foreach (var c in Root.Value.GetProperty("cases").EnumerateArray())
            data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Diff_SendsWhatJavaSends(string name)
    {
        var c = Root.Value.GetProperty("cases").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        var current = c.GetProperty("base").ValueKind == JsonValueKind.Null
            ? null
            : IcebergJsonSerializer.Deserialize<TableMetadata>(c.GetProperty("base").GetRawText());
        var updated = IcebergJsonSerializer.Deserialize<TableMetadata>(c.GetProperty("updated").GetRawText());

        var commit = TableCommit.Diff(current, updated);

        var updates = commit.Updates.Select(u => Canonical(IcebergJsonSerializer.Serialize(u))).ToList();
        var requirements = commit.Requirements.Select(r => Canonical(IcebergJsonSerializer.Serialize(r))).ToList();
        var javaUpdates = c.GetProperty("updates").EnumerateArray().Select(u => Canonical(u.GetRawText())).ToList();
        var javaRequirements = c.GetProperty("requirements").EnumerateArray().Select(r => Canonical(r.GetRawText())).ToList();

        if (IntermediateRefDivergences.Contains(name))
        {
            var final = c.GetProperty("updates").EnumerateArray()
                .Where(u => u.GetProperty("action").GetString() == "set-snapshot-ref")
                .GroupBy(u => u.GetProperty("ref-name").GetString())
                .ToDictionary(g => g.Key!, g => g.Last().GetProperty("snapshot-id").GetInt64());
            var kept = c.GetProperty("updates").EnumerateArray()
                .Where(u => u.GetProperty("action").GetString() != "set-snapshot-ref" ||
                            final[u.GetProperty("ref-name").GetString()!] == u.GetProperty("snapshot-id").GetInt64())
                .Select(u => Canonical(u.GetRawText())).ToList();
            Assert.NotEqual(javaUpdates, kept);
            javaUpdates = kept;
        }

        if (OrderDivergences.Contains(name))
        {
            Assert.NotEqual(javaUpdates, updates);
            javaUpdates.Sort(StringComparer.Ordinal);
            updates.Sort(StringComparer.Ordinal);
            javaRequirements.Sort(StringComparer.Ordinal);
            requirements.Sort(StringComparer.Ordinal);
        }

        Assert.Equal(javaUpdates, updates);
        Assert.Equal(javaRequirements, requirements);
        CommitRoundTrip.Check(current, updated);
    }

    public static TheoryData<string, string> CorpusTables()
    {
        var data = new TheoryData<string, string>();
        foreach (var corpus in new[] { IcebergCorpus.Spark, IcebergCorpus.IcebergGo, IcebergCorpus.IcebergRust })
            foreach (var table in corpus.Tables)
                data.Add(corpus.Engine, table);
        return data;
    }

    /// <summary>Each version of each corpus table, from its creation on, sent as the updates from the one before.</summary>
    [Theory]
    [MemberData(nameof(CorpusTables))]
    public void Diff_RoundTripsEachCorpusCommit(string engine, string table)
    {
        var corpus = engine switch
        {
            "spark" => IcebergCorpus.Spark,
            "iceberg-go" => IcebergCorpus.IcebergGo,
            _ => IcebergCorpus.IcebergRust,
        };
        var last = corpus.Metadata(table);
        var versions = last.MetadataLog
            .Select(e => IcebergJsonSerializer.Deserialize<TableMetadata>(File.ReadAllText(corpus.LocalPath(e.MetadataFile))))
            .Append(last)
            .ToList();

        TableMetadata? previous = null;
        foreach (var version in versions)
        {
            CommitRoundTrip.Check(previous, version);
            previous = version;
        }
    }

    // ── EW's producers make what Java's make, so that what they commit is what a REST server would build ──

    private static (TableMetadata Base, TableMetadata Java) JavaCommit(string name)
    {
        var c = Root.Value.GetProperty("cases").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        return (IcebergJsonSerializer.Deserialize<TableMetadata>(c.GetProperty("base").GetRawText()),
            IcebergJsonSerializer.Deserialize<TableMetadata>(c.GetProperty("updated").GetRawText()));
    }

    [Fact]
    public void SchemaUpdate_MakesAnIdenticalEarlierSchemaCurrent_AsJavaDoes()
    {
        var (current, java) = JavaCommit("drop that column again");

        var updated = new SchemaUpdate(current).DropColumn("note").Apply();

        Assert.Equal(java.CurrentSchemaId, updated.CurrentSchemaId);
        Assert.Equal(java.Schemas.Select(s => s.SchemaId), updated.Schemas.Select(s => s.SchemaId));
        // Java's builder: the current schema again is no change at all.
        Assert.Same(updated, new SchemaUpdate(updated).Apply());
    }

    [Fact]
    public void SetBranch_LogsMainsNewSnapshot_AsJavaDoes()
    {
        var (current, java) = JavaCommit("roll back main");
        long target = java.CurrentSnapshotId!.Value;

        var updated = SnapshotRefs.SetBranch(current, SnapshotRefs.MainBranch, target);

        Assert.Equal(java.SnapshotLog.Select(e => e.SnapshotId), updated.SnapshotLog.Select(e => e.SnapshotId));
        Assert.Equal(updated.LastUpdatedMs, updated.SnapshotLog[^1].TimestampMs);
        // The same ref again is no change.
        Assert.Same(updated, SnapshotRefs.SetBranch(updated, SnapshotRefs.MainBranch, target));
    }

    [Fact]
    public async Task ExpireSnapshots_DropsTheLogBeforeAnExpiredSnapshot_AsJavaDoes()
    {
        var (current, java) = JavaCommit("expire with metadata cleanup");
        var kept = java.Snapshots.Select(s => s.SnapshotId).ToHashSet();
        var expire = new ExpireSnapshots();
        foreach (var snapshot in current.Snapshots.Where(s => !kept.Contains(s.SnapshotId)))
            expire.ExpireSnapshotId(snapshot.SnapshotId);

        var updated = (await expire.ApplyAsync(current)).Metadata;

        Assert.Equal(java.SnapshotLog, updated.SnapshotLog);
        // Here Java drops more than the expired snapshots' own entries.
        Assert.NotEqual(current.SnapshotLog.Where(e => kept.Contains(e.SnapshotId)), java.SnapshotLog);
    }

    [Fact]
    public void Requirements_AssertEachRefOnce_AndEveryOtherBranchForEachRemoval()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef>
        {
            ["main"] = SnapshotRef.Branch(2),
            ["b1"] = SnapshotRef.Branch(1),
            ["t1"] = SnapshotRef.Tag(1),
        });
        var updates = new TableUpdate[]
        {
            new TableUpdate.SetSnapshotRef("b1", SnapshotRef.Branch(2)),
            new TableUpdate.SetSnapshotRef("b1", SnapshotRef.Branch(1)),
            new TableUpdate.SetSnapshotRef("new", SnapshotRef.Branch(2)),
            new TableUpdate.AddSchema(md.Schemas[0]),
            new TableUpdate.AddSchema(md.Schemas[0]),
            new TableUpdate.SetCurrentSchema(0),
            new TableUpdate.RemoveSchemas([7]),
            new TableUpdate.RemovePartitionSpecs([7]),
            new TableUpdate.SetDefaultSpec(0),
        };

        var requirements = TableCommit.RequirementsFor(md, updates);

        Assert.Equal<TableRequirement>(
        [
            new TableRequirement.AssertTableUuid(md.TableUuid),
            new TableRequirement.AssertRefSnapshotId("b1", 1),
            new TableRequirement.AssertRefSnapshotId("new", null),
            new TableRequirement.AssertLastAssignedFieldId(md.LastColumnId),
            new TableRequirement.AssertCurrentSchemaId(md.CurrentSchemaId),
            new TableRequirement.AssertRefSnapshotId("b1", 1),
            new TableRequirement.AssertDefaultSpecId(md.DefaultSpecId),
            new TableRequirement.AssertRefSnapshotId("b1", 1),
        ], requirements);
    }

    [Fact]
    public void Diff_RefusesAChangeNoUpdateCarries()
    {
        var md = Table();
        var renamed = md with
        {
            Schemas = [md.Schemas[0] with { Fields = [new NestedField(1, "other", IcebergType.Long, true)] }],
        };

        var ex = Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, renamed));
        Assert.StartsWith("Cannot express this change as Iceberg table updates: schema 0 changed.", ex.Message);
    }

    [Fact]
    public void Diff_RefusesASnapshotChangedUnderItsId()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(2) });
        var relabelled = md with
        {
            Snapshots = [md.Snapshots[0], md.Snapshots[1] with { Summary = new Dictionary<string, string> { ["operation"] = "replace" } }],
        };

        var ex = Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, relabelled));
        Assert.StartsWith("Cannot express this change as Iceberg table updates: snapshot 2 changed.", ex.Message);
    }

    private static TableMetadata Table(IReadOnlyDictionary<string, SnapshotRef>? refs = null)
    {
        var md = TableMetadata.Create(new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)]), location: "file:/t");
        if (refs is null)
            return md;
        var snapshots = new[] { 1L, 2L }.Select(id => new Snapshot(
            id, id == 1 ? null : 1, id, md.LastUpdatedMs + id, $"file:/t/metadata/snap-{id}.avro",
            new Dictionary<string, string> { ["operation"] = "append" }, SchemaId: 0)).ToList();
        return md with { Snapshots = snapshots, Refs = refs, CurrentSnapshotId = 2, LastSequenceNumber = 2 };
    }

    /// <summary>JSON with its object keys in order and its numbers in one form, for comparing.</summary>
    private static string Canonical(string json) => Sorted(JsonNode.Parse(json))?.ToJsonString() ?? "null";

    private static JsonNode? Sorted(JsonNode? node) => node switch
    {
        JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal)
            .Select(p => new KeyValuePair<string, JsonNode?>(p.Key, Sorted(p.Value?.DeepClone())))),
        JsonArray a => new JsonArray(a.Select(e => Sorted(e?.DeepClone())).ToArray()),
        JsonValue v when v.GetValue<JsonElement>() is { ValueKind: JsonValueKind.Number } e && e.TryGetDecimal(out var d) =>
            JsonValue.Create(d),
        _ => node?.DeepClone(),
    };
}
