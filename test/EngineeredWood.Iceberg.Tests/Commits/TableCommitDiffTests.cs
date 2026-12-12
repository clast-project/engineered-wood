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

        var updated = (await expire.PlanAsync(current)).Metadata;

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

        // No update removes a sort order.
        var sorted = md with
        {
            SortOrders = [.. md.SortOrders, new SortOrder(1, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)])],
        };
        Assert.StartsWith("Cannot express this change as Iceberg table updates: sort order 1 was removed.",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(sorted, md)).Message);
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

    [Fact]
    public void Diff_RefusesStatsFieldsOnACreate()
    {
        var md = Table() with { StatsFields = [new StatsField(1000, "value-count")] };

        var ex = Assert.Throws<ArgumentException>(() => TableCommit.Diff(null, md));
        Assert.StartsWith("Cannot express this change as Iceberg table updates: its stats-fields changed.", ex.Message);
        // None written as an empty list is none.
        TableCommit.Diff(null, md with { StatsFields = [] });
    }

    [Fact]
    public void Diff_RefusesAnIdAServerWouldNotGive()
    {
        var md = Table();
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "id", Transform.Identity)]);

        // add-schema, add-spec and add-sort-order take the next id (or an identical item's), not the one sent.
        Assert.Contains("schema 7 would be added as schema 0",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(null, md with
            {
                Schemas = [md.Schemas[0] with { SchemaId = 7 }],
                CurrentSchemaId = 7,
            })).Message);
        Assert.Contains("partition spec 2 would be added as spec 1",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, md with
            {
                PartitionSpecs = [.. md.PartitionSpecs, spec with { SpecId = 2 }],
            })).Message);
        Assert.Contains("schema 1 is schema 0 again",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, md with
            {
                Schemas = [md.Schemas[0], md.Schemas[0] with { SchemaId = 1 }],
            })).Message);
        Assert.Contains("sort order 2 would be added as sort order 1",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, md with
            {
                SortOrders = [.. md.SortOrders, new SortOrder(2, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)])],
            })).Message);

        // An item the same as one added before it would be given that one's id.
        var order = new SortOrder(1, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)]);
        Assert.Contains("sort order 2 is sort order 1 again",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, md with
            {
                SortOrders = [.. md.SortOrders, order, order with { OrderId = 2 }],
            })).Message);
        Assert.Contains("partition spec 2 has spec 1's fields",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, md with
            {
                PartitionSpecs = [.. md.PartitionSpecs, spec with { SpecId = 1 }, spec with { SpecId = 2 }],
                LastPartitionId = 1000,
            })).Message);
    }

    [Fact]
    public void Diff_AddsInIdOrder()
    {
        var md = Table();
        var specs = new[] { "id", "id_bucket" }.Select((name, i) => new PartitionSpec(i + 1,
            [new PartitionField(1, 1000, name, i == 0 ? Transform.Identity : Transform.Bucket(4))])).ToArray();
        var updated = md with { PartitionSpecs = [md.PartitionSpecs[0], specs[1], specs[0]], LastPartitionId = 1000 };

        Assert.Equal([1, 2], TableCommit.Diff(md, updated).Updates.OfType<TableUpdate.AddPartitionSpec>().Select(a => a.Spec.SpecId));
        CommitRoundTrip.Check(md, updated);
    }

    [Fact]
    public void Diff_AddsASpecOnAColumnItDropsBeforeTheSchema()
    {
        // One transaction: partition by cat, revert to unpartitioned, drop cat. The spec it added binds only before the
        // drop, so it is sent first, as Java's transaction sends it.
        var md = TableMetadata.Create(new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "cat", IcebergType.String, false),
        ]), location: "file:/t");
        var partitioned = new PartitionSpecUpdate(md).AddField("cat").Apply();
        var reverted = new PartitionSpecUpdate(partitioned).RemoveField("cat").Apply();
        var updated = new SchemaUpdate(reverted).DropColumn("cat").Apply();
        Assert.Equal(0, updated.DefaultSpecId);
        Assert.Equal(2, updated.PartitionSpecs.Count);

        // And a sort order on cat, made and then replaced in the same transaction.
        updated = updated with
        {
            SortOrders = [.. updated.SortOrders, new SortOrder(1, [new SortField(2, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)])],
        };

        var updates = TableCommit.Diff(md, updated).Updates.ToList();
        Assert.IsType<TableUpdate.AddPartitionSpec>(updates[0]);
        Assert.IsType<TableUpdate.AddSortOrder>(updates[1]);
        Assert.IsType<TableUpdate.AddSchema>(updates[2]);
        CommitRoundTrip.Check(md, updated);
    }

    [Fact]
    public void Diff_AddsAV1SpecWithAVoidFieldOnADroppedColumnAfterTheSchema()
    {
        // v1 keeps a removed field as void, which binds with its column gone; the spec's other field is on a column
        // the commit adds, so it goes after the schema.
        var md = TableMetadata.Create(new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "cat", IcebergType.String, false),
        ]), new PartitionSpec(0, [new PartitionField(2, 1000, "cat", Transform.Identity)]), location: "file:/t", formatVersion: 1);
        var updated = new SchemaUpdate(md).AddColumn("x", IcebergType.Long).Apply();
        updated = new PartitionSpecUpdate(updated).RemoveField("cat").AddField("x").Apply();
        updated = new SchemaUpdate(updated).DropColumn("cat").Apply();
        Assert.Contains(updated.PartitionSpecs.Single(s => s.SpecId == updated.DefaultSpecId).Fields,
            f => f.Transform is VoidTransform && f.SourceId == 2);

        var updates = TableCommit.Diff(md, updated).Updates.ToList();
        Assert.True(updates.FindIndex(u => u is TableUpdate.AddSchema) < updates.FindIndex(u => u is TableUpdate.AddPartitionSpec));
        CommitRoundTrip.Check(md, updated);
    }

    [Fact]
    public void Diff_RefusesACurrentSnapshotMainDoesNotHold()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(2) });

        var ex = Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, md with { CurrentSnapshotId = 1 }));
        Assert.StartsWith(
            "Cannot express this change as Iceberg table updates: its current snapshot (1) is not main's (2).", ex.Message);
    }

    [Fact]
    public void RollbackAndCherryPick_MoveMain()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(2, minSnapshotsToKeep: 5) });

        var rolledBack = TimeTravel.Rollback(md, 1);
        Assert.Equal(SnapshotRef.Branch(1, minSnapshotsToKeep: 5), rolledBack.Refs["main"]);
        Assert.Equal(1, rolledBack.CurrentSnapshotId);
        Assert.Equal(1, rolledBack.SnapshotLog[^1].SnapshotId);
        CommitRoundTrip.Check(md, rolledBack);

        var picked = TimeTravel.CherryPick(rolledBack, 2);
        Assert.Equal(picked.CurrentSnapshotId, picked.Refs["main"].SnapshotId);
        Assert.Equal(5, picked.Refs["main"].MinSnapshotsToKeep);
        Assert.Equal(picked.CurrentSnapshotId, picked.SnapshotLog[^1].SnapshotId);
        // Logged at the snapshot's own timestamp, as a server logs a snapshot the commit adds.
        Assert.Equal(picked.Snapshots.Single(s => s.SnapshotId == picked.CurrentSnapshotId).TimestampMs,
            picked.SnapshotLog[^1].TimestampMs);
        CommitRoundTrip.Check(rolledBack, picked);
    }

    [Fact]
    public void Diff_ReplacesASnapshotsDuplicateStatistics()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(2) });
        var a = new StatisticsFile(2, "file:/t/metadata/a.stats", 10, 5, []);
        var b = a with { StatisticsPath = "file:/t/metadata/b.stats" };
        var c = a with { StatisticsPath = "file:/t/metadata/c.stats" };
        var both = md with { Statistics = [a, b] };

        // Setting one file replaces every file the snapshot has.
        var one = both with { Statistics = [a] };
        Assert.Equal([new TableUpdate.SetStatistics(a)], TableCommit.Diff(both, one).Updates);
        CommitRoundTrip.Check(both, one);
        // Two files cannot be set, but two left as they were need no update, in either order.
        Assert.Empty(TableCommit.Diff(both, both with { Statistics = [b, a] }).Updates);
        Assert.Contains("snapshot 2 has 2 statistics files",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(both, both with { Statistics = [a, c] })).Message);
        Assert.Equal([new TableUpdate.SetLocation("file:/u")], TableCommit.Diff(both, both with { Location = "file:/u" }).Updates);
    }

    [Fact]
    public void Diff_ComparesTheUuidAsTheServerDoes()
    {
        var md = Table();
        var upper = md with { TableUuid = md.TableUuid.ToUpperInvariant() };
        Assert.NotEqual(md.TableUuid, upper.TableUuid);

        Assert.Equal([new TableUpdate.AssignUuid(upper.TableUuid)], TableCommit.Diff(md, upper).Updates);
        CommitRoundTrip.Check(md, upper);
    }

    [Fact]
    public void Diff_SetsARefOnATableThatListsNone()
    {
        // A v1 table may list no refs: main is implied at its current snapshot, also once a branch stands beside it.
        var md = Table(refs: new Dictionary<string, SnapshotRef>());
        Assert.Same(md, SnapshotRefs.SetBranch(md, SnapshotRefs.MainBranch, 2));

        var branched = SnapshotRefs.SetBranch(md, "b1", 1);
        Assert.Equal([new TableUpdate.SetSnapshotRef("b1", SnapshotRef.Branch(1))], TableCommit.Diff(md, branched).Updates);
        CommitRoundTrip.Check(md, branched);
    }

    /// <summary>
    /// A ref is asserted as the server's metadata lists it, as Java's <c>base.ref(name)</c> reads it. A v1 table that
    /// lists no refs has no <c>main</c> there, whatever its current snapshot: Java's parser implies <c>main</c> only when
    /// the refs field is missing, and keeps an empty map empty. Asserting the implied <c>main</c> would make the server
    /// refuse every commit that moves it.
    /// </summary>
    [Fact]
    public void Diff_AssertsMainAbsent_OnATableThatListsNoRefs()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef>());
        var moved = md with
        {
            Refs = new Dictionary<string, SnapshotRef> { [SnapshotRefs.MainBranch] = SnapshotRef.Branch(1) },
            CurrentSnapshotId = 1,
        };

        var commit = TableCommit.Diff(md, moved);
        Assert.Contains(new TableRequirement.AssertRefSnapshotId(SnapshotRefs.MainBranch, null), commit.Requirements);
        commit.Requirements.ToList().ForEach(r => r.Validate(md));
        Assert.Throws<CommitFailedException>(() =>
            new TableRequirement.AssertRefSnapshotId(SnapshotRefs.MainBranch, 2).Validate(md));
    }

    [Fact]
    public void Diff_StripsALocationsTrailingSlashAsTheServerDoes()
    {
        var md = Table();

        Assert.Empty(TableCommit.Diff(md, md with { Location = "file:/t/" }).Updates);
        Assert.Equal([new TableUpdate.SetLocation("file:/u/")], TableCommit.Diff(md, md with { Location = "file:/u/" }).Updates);
        CommitRoundTrip.Check(md, md with { Location = "file:/u/" });
    }

    [Theory]
    [InlineData("top level")]
    [InlineData("schema")]
    [InlineData("schema field")]
    [InlineData("sort field")]
    public void Diff_RefusesAChangeToPropertiesItDoesNotModel(string where)
    {
        var json = JsonNode.Parse(IcebergJsonSerializer.Serialize(Table() with
        {
            SortOrders = [SortOrder.Unsorted, new SortOrder(1, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)])],
        }))!;
        var md = IcebergJsonSerializer.Deserialize<TableMetadata>(json.ToJsonString());
        var target = where switch
        {
            "top level" => json,
            "schema" => json["schemas"]![0]!,
            "schema field" => json["schemas"]![0]!["fields"]![0]!,
            _ => json["sort-orders"]![1]!["fields"]![0]!,
        };
        target["x-extra"] = 1;
        var changed = IcebergJsonSerializer.Deserialize<TableMetadata>(json.ToJsonString());

        // No update carries them, so a server would keep the old values.
        var ex = Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, changed));
        Assert.StartsWith("Cannot express this change as Iceberg table updates: ", ex.Message);
    }

    [Fact]
    public async Task ExpireSnapshots_KeepsEveryRefsSnapshot_AsJavaDoes()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(2), ["t1"] = SnapshotRef.Tag(1) });

        var result = await new ExpireSnapshots().ExpireOlderThan(long.MaxValue).PlanAsync(md);
        Assert.Same(md, result.Metadata);
        var ex = await Assert.ThrowsAsync<ArgumentException>(async () => await new ExpireSnapshots().ExpireSnapshotId(1).PlanAsync(md));
        Assert.Equal("Cannot expire 1. Still referenced by refs: [t1]", ex.Message);
        // main as a table that lists no refs implies it.
        var noRefs = Table(refs: new Dictionary<string, SnapshotRef>());
        ex = await Assert.ThrowsAsync<ArgumentException>(async () => await new ExpireSnapshots().ExpireSnapshotId(2).PlanAsync(noRefs));
        Assert.Equal("Cannot expire 2. Still referenced by refs: [main]", ex.Message);
    }

    [Fact]
    public void Diff_RefusesWhatTheUpdatesCannotReach()
    {
        var md = Table(refs: new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(2), ["t1"] = SnapshotRef.Tag(1) });
        string Refusal(TableMetadata updated) => Assert.Throws<ArgumentException>(() => TableCommit.Diff(md, updated)).Message;

        // upgrade-format-version only upgrades.
        Assert.Contains("its format version went down from 2 to 1", Refusal(md with { FormatVersion = 1 }));
        // remove-snapshots takes the snapshot's refs and statistics with it.
        Assert.Contains("ref t1 is to snapshot 1, which the table does not have",
            Refusal(md with { Snapshots = [md.Snapshots[1]] }));
        var withStatistics = md with
        {
            Refs = new Dictionary<string, SnapshotRef> { ["main"] = SnapshotRef.Branch(2) },
            Statistics = [new StatisticsFile(1, "file:/t/metadata/a.stats", 10, 5, [])],
        };
        Assert.Contains("snapshot 1 is removed but its statistics are kept",
            Assert.Throws<ArgumentException>(() => TableCommit.Diff(withStatistics, withStatistics with { Snapshots = [md.Snapshots[1]] })).Message);

        // A spec or sort order on a column added and dropped within the commit: neither schema binds it.
        var x = new NestedField(2, "x", IcebergType.Long, false);
        var transient = md with
        {
            Schemas = [md.Schemas[0], md.Schemas[0] with { SchemaId = 1, Fields = [.. md.Schemas[0].Fields, x] }, md.Schemas[0] with { SchemaId = 2, Fields = [.. md.Schemas[0].Fields, x with { Id = 3, Name = "y" }] }],
            CurrentSchemaId = 2,
            LastColumnId = 3,
        };
        Assert.Contains("partition spec 1 is on field 2, which neither the current schema nor the new one has",
            Refusal(transient with
            {
                PartitionSpecs = [.. md.PartitionSpecs, new PartitionSpec(1, [new PartitionField(2, 1000, "x", Transform.Identity)])],
                LastPartitionId = 1000,
            }));
        Assert.Contains("sort order 1 is on field 2, which neither the current schema nor the new one has",
            Refusal(transient with
            {
                SortOrders = [.. md.SortOrders, new SortOrder(1, [new SortField(2, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)])],
            }));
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
