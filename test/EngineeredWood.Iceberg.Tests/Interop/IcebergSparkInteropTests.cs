// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using System.Text.Json;
using System.Text.Json.Nodes;

using Apache.Arrow;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Puffin;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>The Spark tier (#953 item 6) and phase 0's exit criterion: "an EW append to a Spark-written table leaves
/// Spark reading identical rows and identical other metadata".</para>
///
/// <para>Each scenario has Spark build a target table and a stage table from the same DDL. EW, through its own
/// <see cref="FileSystemCatalog"/>, appends the stage's data files to the target. Spark must then read:</para>
/// <list type="bullet">
/// <item>the target's rows plus the stage's;</item>
/// <item>every file it listed before, and every stage file, field by field;</item>
/// <item>its own snapshots and every other ref unchanged;</item>
/// <item>the same rows under its own pruning as without any.</item>
/// </list>
/// <para>The metadata JSON outside what a commit changes must be byte-for-byte Spark's. Spark then commits on top of
/// EW's commit and rewrites every manifest, and EW reads the result as Spark lists it.</para>
///
/// <para>EW adds rows to v2 tables only: it refuses v3 until it assigns row lineage (#1034, #955). The v3 scenario
/// checks that refusal and an EW removal instead, which assigns no row ids, with Spark's <c>_row_id</c> as the
/// oracle.</para>
/// </summary>
public sealed partial class IcebergSparkInteropTests : IDisposable
{
    // Short: the warehouse is under %TEMP%, and Spark's partition directories add to every path (MAX_PATH).
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ewisp_" + Guid.NewGuid().ToString("N").Substring(0, 8));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    public static TheoryData<string> V2Scenarios => ["v2_typed", "v2_part", "v2_evolved", "v2_posdel", "v2_branches"];

    private static readonly TableIdentifier Target = new(Namespace.Of("db"), "target");

    private static readonly TableIdentifier Stage = new(Namespace.Of("db"), "stage");

    [SkippableTheory]
    [MemberData(nameof(V2Scenarios))]
    public async Task Spark_ReadsEwsAppendToItsTable(string scenario)
    {
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");
        var staged = created.GetProperty("stage");
        var beforeJson = JsonNode.Parse(File.ReadAllText(before.GetProperty("metadata_location").GetString()!))!;
        // The scenario holds a statistics file, or the metadata comparison below has none to keep.
        if (scenario == "v2_typed")
            Assert.NotEmpty(beforeJson["statistics"]?.AsArray() ?? []);

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        var (stageFiles, stageDeletes) = await ops.ScanFilesAsync((await catalog.LoadTableAsync(Stage)).Metadata);
        Assert.Empty(stageDeletes);
        var committed = await catalog.CommitTableAsync(target, await ops.AppendFilesAsync(target.Metadata, stageFiles));
        long ewSnapshot = committed.Metadata.CurrentSnapshotId!.Value;

        var after = IcebergSpark.Describe(_warehouse, scenario);

        AssertSameRows(Concat(before, staged, "rows"), Items(after, "rows"));
        AssertPrunesAsItScans(after);

        // Every file Spark listed, and every stage file, as Spark reports them: partition tuple, metrics, bounds,
        // spec and sort order. A field EW dropped or changed in its manifest shows up here.
        Assert.Equal(
            Canonical(Concat(before, staged, "files")),
            Canonical(Items(after, "files")));

        // Spark's own snapshots are untouched, and EW's follows the last of them.
        var beforeSnapshots = Items(before, "snapshots");
        var afterSnapshots = Items(after, "snapshots");
        Assert.Equal(beforeSnapshots.Count + 1, afterSnapshots.Count);
        Assert.Equal(Canonical(beforeSnapshots), Canonical(afterSnapshots.Take(beforeSnapshots.Count)));
        var mine = afterSnapshots[^1];
        Assert.Equal(ewSnapshot, mine.GetProperty("snapshot_id").GetInt64());
        Assert.Equal(beforeSnapshots[^1].GetProperty("snapshot_id").GetInt64(), mine.GetProperty("parent_id").GetInt64());
        Assert.Equal("append", mine.GetProperty("operation").GetString());
        var summary = mine.GetProperty("summary");
        Assert.Equal(stageFiles.Count.ToString(), summary.GetProperty("added-data-files").GetString());
        long stageRows = stageFiles.Sum(f => f.RecordCount);
        Assert.Equal(stageRows.ToString(), summary.GetProperty("added-records").GetString());
        long priorTotal = long.Parse(beforeSnapshots[^1].GetProperty("summary").GetProperty("total-records").GetString()!);
        Assert.Equal((priorTotal + stageRows).ToString(), summary.GetProperty("total-records").GetString());

        // Every other ref, and what it reads, is where Spark left it.
        AssertOtherRefsUnchanged(before, after, ewSnapshot);

        AssertOnlyCommitFieldsChanged(beforeJson, JsonNode.Parse(File.ReadAllText(after.GetProperty("metadata_location").GetString()!))!);

        await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, ewSnapshot, lineageBefore: null);
    }

    /// <summary>
    /// <para>EW appends the stage table's files to Spark's v3 table (#1064): Spark reads the new rows with
    /// <c>_row_id</c>s from the table's <c>next-row-id</c> on, and every earlier row as before. Then EW removes one data
    /// file, with the deletion vector that names it, from a table whose three DVs share a Puffin file. Spark reads every
    /// other row with the <c>_row_id</c> and <c>_last_updated_sequence_number</c> it read before, and EW's snapshot
    /// takes the row ids Iceberg Java would: its <c>first-row-id + added-rows</c> is the new <c>next-row-id</c>.</para>
    ///
    /// <para>Then Spark commits on top (new rows and a DELETE) and rewrites every manifest. Row ids stay unique, the
    /// new rows' start at the <c>next-row-id</c> EW left, and the rewrite moves none of them.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsEwsAppendAndRemovalOnItsV3Table_WithRowLineage()
    {
        const string scenario = "v3_dv";
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");
        var beforeJson = JsonNode.Parse(File.ReadAllText(before.GetProperty("metadata_location").GetString()!))!;
        long nextRowId = beforeJson["next-row-id"]!.GetValue<long>();

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        var (stageFiles, _) = await ops.ScanFilesAsync((await catalog.LoadTableAsync(Stage)).Metadata);
        long stageRows = stageFiles.Sum(f => f.RecordCount);
        target = await new AppendFiles(catalog.Resolver).AppendFile(Assert.Single(stageFiles)).CommitAsync(catalog, Target);
        long appendSequence = target.Metadata.LastSequenceNumber;

        // Spark reads the appended rows with new row ids, and every earlier row's lineage as it was.
        var appended = IcebergSpark.Describe(_warehouse, scenario);
        var earlier = Items(before, "lineage").ToDictionary(r => r.GetProperty("id").GetInt64());
        var added = Items(appended, "lineage").Where(r => !earlier.ContainsKey(r.GetProperty("id").GetInt64())).ToList();
        Assert.Equal(stageRows, added.Count);
        Assert.Equal(
            Enumerable.Range(0, (int)stageRows).Select(i => nextRowId + i),
            added.Select(r => r.GetProperty("_row_id").GetInt64()).OrderBy(x => x));
        Assert.All(added, r => Assert.Equal(appendSequence, r.GetProperty("_last_updated_sequence_number").GetInt64()));
        AssertSameRows(Items(before, "lineage"), Items(appended, "lineage").Where(r => earlier.ContainsKey(r.GetProperty("id").GetInt64())).ToList());
        nextRowId += stageRows;
        Assert.Equal(nextRowId, target.Metadata.NextRowId);

        var (data, deletes) = await ops.ScanFilesAsync(target.Metadata);
        var victim = data.Where(f => deletes.Any(d => d.ReferencedDataFile == f.FilePath))
            .OrderBy(f => f.FilePath, StringComparer.Ordinal).Last();
        var victimDvs = deletes.Where(d => d.ReferencedDataFile == victim.FilePath).ToList();
        Assert.Single(victimDvs);
        var committed = await catalog.CommitTableAsync(
            target, await ops.OverwriteFilesAsync(target.Metadata, [victim, .. victimDvs], []));

        var after = IcebergSpark.Describe(_warehouse, scenario);
        static bool Survives(JsonElement row, string path) => row.GetProperty("_file").GetString() != path;
        var survivors = Items(appended, "lineage").Where(r => Survives(r, victim.FilePath)).ToList();
        Assert.True(survivors.Count < Items(appended, "lineage").Count);
        AssertSameRows(survivors, Items(after, "lineage"));
        AssertPrunesAsItScans(after);

        var afterJson = JsonNode.Parse(File.ReadAllText(after.GetProperty("metadata_location").GetString()!))!;
        var snapshot = afterJson["snapshots"]!.AsArray().Single(s => s!["snapshot-id"]!.GetValue<long>() == committed.Metadata.CurrentSnapshotId);
        Assert.Equal(nextRowId, snapshot!["first-row-id"]!.GetValue<long>());
        // A rewritten manifest's EXISTING rows take new ids, as in Iceberg Java (their own row ids do not change).
        nextRowId += snapshot["added-rows"]!.GetValue<long>();
        Assert.Equal(nextRowId, afterJson["next-row-id"]!.GetValue<long>());
        AssertOtherRefsUnchanged(appended, after, committed.Metadata.CurrentSnapshotId!.Value);

        var top = await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, committed.Metadata.CurrentSnapshotId!.Value, Items(after, "lineage"));
        var rowIds = Items(top, "lineage").Select(r => r.GetProperty("_row_id").GetInt64()).ToList();
        Assert.Equal(rowIds.Count, rowIds.Distinct().Count());
        var newRows = Items(top, "lineage").Where(r => r.GetProperty("id").GetInt64() is >= 300 and < 500).ToList();
        Assert.NotEmpty(newRows);
        Assert.All(newRows, r => Assert.True(r.GetProperty("_row_id").GetInt64() >= nextRowId));
    }

    /// <summary>
    /// <para>Partition evolution meets row-level deletes (#1074). Spark wrote the target's first files under spec 0
    /// (part) and the rest under spec 1 (part, bucket(2, id)). In one snapshot EW adds the stage's rows (spec 1) and a
    /// deletion vector for one of Spark's spec-0 files, which goes under spec 0 as Iceberg Java lists it: one data
    /// manifest under spec 1, one delete manifest under spec 0.</para>
    ///
    /// <para>Spark applies the DV on a merge-on-read scan (the two rows it names are gone, and no other), reads the
    /// stage's rows with new row ids, keeps every other row's lineage, and lists the DV under spec 0. It then commits
    /// on top and rewrites the manifests.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_AppliesEwsDvForAFileUnderAnOlderSpec()
    {
        const string scenario = "v3_evolved";
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var fs = new LocationFileSystem(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        Assert.Equal(1, target.Metadata.DefaultSpecId);
        long nextRowId = target.Metadata.NextRowId!.Value;
        var (data, deletes) = await ops.ScanFilesAsync(target.Metadata);
        Assert.Empty(deletes);
        Assert.Contains(data, f => f.SpecId == 1);
        var victim = data.Where(f => f.SpecId == 0 && f.RecordCount >= 3).OrderBy(f => f.FilePath, StringComparer.Ordinal).First();

        // The ids at the positions the DV deletes, from the file itself.
        var ids = new List<long>();
        using (var reader = new ParquetFileReader(await fs.OpenReadAsync(victim.FilePath), ownsFile: true))
        {
            await foreach (var batch in reader.ReadAllAsync())
            {
                var column = (Int64Array)batch.Column(0);
                for (int i = 0; i < batch.Length; i++)
                    ids.Add(column.GetValue(i)!.Value);
            }
        }
        long[] positions = [0, 2];
        var deletedIds = positions.Select(p => ids[(int)p]).ToHashSet();
        string dvPath = victim.FilePath.Substring(0, victim.FilePath.LastIndexOf('/')) + $"/ew-{Guid.NewGuid():N}-deletes.puffin";
        var dv = await TestDeletionVectors.WriteAsync(fs, dvPath, victim, positions);
        Assert.Equal(0, dv.SpecId);

        var (stageFiles, _) = await ops.ScanFilesAsync((await catalog.LoadTableAsync(Stage)).Metadata);
        Assert.All(stageFiles, f => Assert.Equal(1, f.SpecId));
        var delta = new RowDelta(catalog.Resolver).BasedOn(target.Metadata).AddDeletes(dv);
        foreach (var file in stageFiles)
            delta.AddRows(file);
        var committed = await delta.CommitAsync(catalog, Target);
        long ewSnapshot = committed.Metadata.CurrentSnapshotId!.Value;

        var manifests = await ManifestIO.ReadManifestListAsync(fs, committed.Metadata.Snapshots.Single(s => s.SnapshotId == ewSnapshot).ManifestList);
        Assert.Equal(
            [(ManifestContent.Data, 1), (ManifestContent.Deletes, 0)],
            manifests.Where(m => m.AddedSnapshotId == ewSnapshot).Select(m => (m.Content, m.PartitionSpecId)));

        var after = IcebergSpark.Describe(_warehouse, scenario);
        var expected = Items(before, "rows").Where(r => !deletedIds.Contains(r.GetProperty("id").GetInt64()))
            .Concat(Items(created.GetProperty("stage"), "rows"));
        AssertSameRows(expected, Items(after, "rows"));
        AssertPrunesAsItScans(after);

        // Spark lists the DV under spec 0, for the victim, and every data file as before.
        var sparkDv = Assert.Single(Items(after, "files"), f => f.GetProperty("content").GetInt32() == 1);
        Assert.Equal((0, victim.FilePath, 2L), (sparkDv.GetProperty("spec_id").GetInt32(),
            sparkDv.GetProperty("referenced_data_file").GetString(), sparkDv.GetProperty("record_count").GetInt64()));

        // Every surviving row keeps its lineage; the stage's rows take ids from the table's next-row-id on.
        var earlier = Items(before, "lineage").ToDictionary(r => r.GetProperty("id").GetInt64());
        var lineage = Items(after, "lineage");
        AssertSameRows(
            earlier.Values.Where(r => !deletedIds.Contains(r.GetProperty("id").GetInt64())),
            lineage.Where(r => earlier.ContainsKey(r.GetProperty("id").GetInt64())));
        var added = lineage.Where(r => !earlier.ContainsKey(r.GetProperty("id").GetInt64())).ToList();
        long stageRows = stageFiles.Sum(f => f.RecordCount);
        Assert.Equal(stageRows, added.Count);
        Assert.Equal(Enumerable.Range(0, (int)stageRows).Select(i => nextRowId + i),
            added.Select(r => r.GetProperty("_row_id").GetInt64()).OrderBy(x => x));
        Assert.Equal(nextRowId + stageRows, committed.Metadata.NextRowId);

        await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, ewSnapshot, lineage);
    }

    /// <summary>
    /// <para>EW overwrites and deletes by filter on Spark's v3 table (#1065). Spark wrote 60 rows over three identity
    /// partitions and deleted every seventh with deletion vectors, so each partition holds DVs.</para>
    /// <list type="number">
    ///   <item>EW overwrites <c>part = 1</c> with the stage's rows (<see cref="OverwriteFiles.OverwriteByRowFilter"/>,
    ///   serializable, from the snapshot it loaded): the partition's files and their DVs go, and the stage's rows take
    ///   row ids from the table's <c>next-row-id</c>.</item>
    ///   <item>EW deletes <c>part = 2</c> (<see cref="DeleteFiles.DeleteFromRowFilter"/>).</item>
    /// </list>
    /// <para>After each, Spark reads exactly the expected rows, and every row that survives with the <c>_row_id</c>,
    /// <c>_last_updated_sequence_number</c> and <c>_file</c> it read before. Spark then commits on top and rewrites the
    /// manifests.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsEwsOverwriteAndDeleteByFilter_WithRowLineage()
    {
        const string scenario = "v3_overwrite";
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");
        var beforeJson = JsonNode.Parse(File.ReadAllText(before.GetProperty("metadata_location").GetString()!))!;
        long nextRowId = beforeJson["next-row-id"]!.GetValue<long>();
        static int Part(JsonElement row) => row.GetProperty("part").GetInt32();
        var lineageBefore = Items(before, "lineage").ToDictionary(r => r.GetProperty("id").GetInt64());
        var rowsBefore = Items(before, "rows");
        Assert.Contains(rowsBefore, r => Part(r) == 1);
        Assert.Contains(rowsBefore, r => Part(r) == 2);

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        Assert.True((await ops.ListDeleteFilesAsync(target.Metadata)).Count >= 3);
        var stage = await catalog.LoadTableAsync(Stage);
        var stageFile = Assert.Single(await ops.ListDataFilesAsync(stage.Metadata));
        var stageRows = Items(created.GetProperty("stage"), "rows");

        // 1. Overwrite part = 1 with the stage's rows.
        var overwrite = new OverwriteFiles(catalog.Resolver).BasedOn(target.Metadata)
            .OverwriteByRowFilter(Iceberg.Expressions.Expressions.Equal("part", 1)).AddFile(stageFile)
            .ValidateFromSnapshot(target.Metadata.CurrentSnapshotId!.Value).WithIsolation(IsolationLevel.Serializable);
        var overwritten = await overwrite.CommitAsync(catalog, Target);
        long overwriteSequence = overwritten.Metadata.LastSequenceNumber;
        var summary = overwritten.Metadata.Snapshots.Single(s => s.SnapshotId == overwrite.SnapshotId).Summary;
        Assert.Equal("overwrite", summary["operation"]);
        Assert.Equal(rowsBefore.Count(r => Part(r) == 1) + (summary.TryGetValue("removed-position-deletes", out var removedPositions) ? int.Parse(removedPositions) : 0),
            int.Parse(summary["deleted-records"]));

        var afterOverwrite = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(rowsBefore.Where(r => Part(r) != 1).Concat(stageRows), Items(afterOverwrite, "rows"));
        var added = Items(afterOverwrite, "lineage").Where(r => !lineageBefore.ContainsKey(r.GetProperty("id").GetInt64())).ToList();
        Assert.Equal(stageRows.Count, added.Count);
        Assert.All(added, r => Assert.Equal(overwriteSequence, r.GetProperty("_last_updated_sequence_number").GetInt64()));
        var addedIds = added.Select(r => r.GetProperty("_row_id").GetInt64()).ToList();
        Assert.Equal(addedIds.Count, addedIds.Distinct().Count());
        Assert.All(addedIds, r => Assert.True(r >= nextRowId));
        AssertSameRows(
            Items(afterOverwrite, "lineage").Where(r => lineageBefore.ContainsKey(r.GetProperty("id").GetInt64())),
            lineageBefore.Values.Where(r => Items(afterOverwrite, "rows").Any(a => a.GetProperty("id").GetInt64() == r.GetProperty("id").GetInt64())));
        AssertPrunesAsItScans(afterOverwrite);

        // 2. Delete part = 2.
        var delete = new DeleteFiles(catalog.Resolver).BasedOn(overwritten.Metadata)
            .DeleteFromRowFilter(Iceberg.Expressions.Expressions.Equal("part", 2));
        var deleted = await delete.CommitAsync(catalog, Target);
        var deleteSummary = deleted.Metadata.Snapshots.Single(s => s.SnapshotId == delete.SnapshotId).Summary;
        Assert.Equal("delete", deleteSummary["operation"]);
        Assert.True(int.Parse(deleteSummary["removed-dvs"]) >= 1);

        var afterDelete = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(afterOverwrite, "rows").Where(r => Part(r) != 2), Items(afterDelete, "rows"));
        AssertSameRows(Items(afterOverwrite, "lineage").Where(r => Items(afterDelete, "rows").Any(a => a.GetProperty("id").GetInt64() == r.GetProperty("id").GetInt64())),
            Items(afterDelete, "lineage"));
        AssertPrunesAsItScans(afterDelete);

        await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, delete.SnapshotId, Items(afterDelete, "lineage"));
    }

    /// <summary>
    /// <para>A table EW creates as v2, appends to twice, upgrades to v3 by setting <c>format-version</c> (as
    /// <c>ALTER TABLE ... SET TBLPROPERTIES</c> does), and appends to again (#1067). The first v3 commit gives row ids
    /// to the manifests it carries over as well as its own.</para>
    /// <para>Spark reads every row with the <c>_row_id</c> and <c>_last_updated_sequence_number</c> EW's reader gives
    /// it; the row ids are exactly 0 to the row count, each once, and <c>next-row-id</c> is the row count. Spark then
    /// commits on top and rewrites the manifests, and every surviving row keeps its lineage.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsTheLineageOfATableEwUpgradedToV3()
    {
        const string scenario = "ew_upgraded";
        IcebergSpark.Require();
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        await catalog.CreateNamespaceAsync(Target.Namespace);
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "s", IcebergType.String, false),
            new NestedField(3, "part", IcebergType.Int, false),
        ]);
        await catalog.CreateTableAsync(Target, schema, new PartitionSpec(0, [new PartitionField(3, 1000, "part", Transform.Identity)]),
            properties: new Dictionary<string, string>
            {
                [TableMetadata.FormatVersionProperty] = "2",
                // Merge-on-read, as the other v3 scenarios: Spark's DELETE on top then writes a DV, and every row it
                // keeps stays in its file.
                ["write.delete.mode"] = "merge-on-read",
                ["write.update.mode"] = "merge-on-read",
                ["write.merge.mode"] = "merge-on-read",
            });

        var table = new Iceberg.Data.IcebergTable(catalog, Target, catalog.Resolver);
        await table.AppendAsync([Rows(0, 20)]);
        var beforeUpgrade = await table.AppendAsync([Rows(20, 10)]);
        Assert.Equal(2, beforeUpgrade.Table.Metadata.FormatVersion);
        await catalog.CommitTableAsync(beforeUpgrade.Table, TestCatalogs.UpgradedTo(beforeUpgrade.Table.Metadata, 3));
        var upgraded = await table.AppendAsync([Rows(100, 7)]);
        var md = upgraded.Table.Metadata;
        Assert.Equal(3, md.FormatVersion);
        Assert.False(md.Properties.ContainsKey(TableMetadata.FormatVersionProperty));
        Assert.Equal(37, md.NextRowId);
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == upgraded.SnapshotId);
        Assert.Equal((0L, 37L), (snapshot.FirstRowId, snapshot.AddedRows));

        // What EW's reader says each row's lineage is.
        var plan = await new Iceberg.Expressions.TableScan(md, catalog.Resolver).PlanFilesAsync();
        var readSchema = new Schema(plan.Schema.SchemaId, [plan.Schema.Fields[0], MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber]);
        var ours = new List<(long Id, long RowId, long Sequence)>();
        await foreach (var batch in new Iceberg.Data.IcebergTableReader(md, catalog.Resolver).ReadAsync(plan, readSchema))
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                    ours.Add((((Int64Array)batch.Column(0)).GetValue(i)!.Value, ((Int64Array)batch.Column(1)).GetValue(i)!.Value,
                        ((Int64Array)batch.Column(2)).GetValue(i)!.Value));
            }
        }

        var after = IcebergSpark.Describe(_warehouse, scenario);
        var lineage = Items(after, "lineage");
        Assert.Equal(
            ours.OrderBy(r => r.Id),
            lineage.Select(r => (r.GetProperty("id").GetInt64(), r.GetProperty("_row_id").GetInt64(),
                r.GetProperty("_last_updated_sequence_number").GetInt64())).OrderBy(r => r.Item1));
        Assert.Equal(Enumerable.Range(0, 37).Select(i => (long)i), ours.Select(r => r.RowId).OrderBy(x => x));
        Assert.Equal(Enumerable.Range(0, 30).Concat(Enumerable.Range(100, 7)).Select(i => (long)i),
            Items(after, "rows").Select(r => r.GetProperty("id").GetInt64()).OrderBy(x => x));
        AssertPrunesAsItScans(after);

        await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, upgraded.SnapshotId, lineage);

        static RecordBatch Rows(int start, int count)
        {
            var id = new Int64Array.Builder();
            var s = new StringArray.Builder();
            var part = new Int32Array.Builder();
            for (int k = start; k < start + count; k++)
            {
                id.Append(k);
                s.Append("row" + k);
                part.Append(k % 3);
            }

            var arrowSchema = new Apache.Arrow.Schema(
            [
                new Field("id", Apache.Arrow.Types.Int64Type.Default, false),
                new Field("s", Apache.Arrow.Types.StringType.Default, true),
                new Field("part", Apache.Arrow.Types.Int32Type.Default, true),
            ], null);
            return new RecordBatch(arrowSchema, [id.Build(), s.Build(), part.Build()], count);
        }
    }

    /// <summary>
    /// <para>Spark reads a v3 table whose rows rely on field defaults (#1067): rows written before a column existed
    /// read as its <c>initial-default</c>, rows the writer gave no value read as its <c>write-default</c>
    /// (<see cref="IcebergDefaultsInteropTests"/> builds it). Its own pruning keeps every matching row, and it then
    /// deletes on top.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsInitialAndWriteDefaultsOfATableEwWrote()
    {
        const string scenario = "ew_defaults";
        IcebergSpark.Require();
        string location = await IcebergDefaultsInteropTests.BuildAsync(_warehouse);

        var after = IcebergSpark.Describe(_warehouse, scenario);
        var rows = Items(after, "rows");
        Assert.Equal(IcebergDefaultsInteropTests.Expected.Keys.OrderBy(k => k), rows.Select(r => r.GetProperty("id").GetInt64()));
        foreach (var row in rows)
        {
            var (cInt, cString, cLate) = IcebergDefaultsInteropTests.Expected[row.GetProperty("id").GetInt64()];
            Assert.Equal(cInt, row.GetProperty("c_int").GetInt32());
            Assert.Equal(cString, row.GetProperty("c_string").GetString());
            // to_json leaves a null field out.
            Assert.Equal(cLate, row.TryGetProperty("c_late", out var late) ? late.GetInt64() : null);
            Assert.Equal("2017-11-16", row.GetProperty("c_date").GetString());
            Assert.Equal("14.20", row.GetProperty("c_dec").GetString());
            // The driver writes a timestamptz in UTC (spark.sql.session.timeZone), with its offset.
            Assert.Equal("2017-11-16T22:31:08.123456Z", row.GetProperty("c_tstz").GetString());
            Assert.True(row.GetProperty("c_flag").GetBoolean());
        }

        AssertPrunesAsItScans(after);

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var table = await catalog.LoadTableAsync(IcebergDefaultsInteropTests.Target);
        Assert.Equal(location, table.MetadataLocation);
        await AssertSparkCommitsOnTopAsync(scenario, catalog, new TestTableOps(catalog.Resolver),
            table.Metadata.CurrentSnapshotId!.Value, Items(after, "lineage"));
    }

    /// <summary>
    /// Spark reads boolean columns <see cref="Iceberg.Data.IcebergDataFileWriter"/> wrote, a required one and an
    /// optional one with nulls, through Iceberg's vectorized reader (Spark's default), which refuses RLE booleans: the
    /// writer writes them PLAIN, as Iceberg Java does.
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsBooleansEwWrote()
    {
        const string scenario = "ew_booleans";
        IcebergSpark.Require();
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Target.Namespace);
        var schema = new Schema(0, [
            new NestedField(1, "id", IcebergType.Long, true),
            new NestedField(2, "flag", IcebergType.Boolean, true),
            new NestedField(3, "opt", IcebergType.Boolean, false),
        ]);
        await catalog.CreateTableAsync(Target, schema);

        var id = new Int64Array.Builder();
        var flag = new BooleanArray.Builder();
        var opt = new BooleanArray.Builder();
        for (int k = 0; k < 100; k++)
        {
            id.Append(k);
            flag.Append(k % 3 == 0 || k >= 70);
            if (k % 4 == 0) opt.AppendNull(); else opt.Append(k % 2 == 1);
        }

        var arrowSchema = new Apache.Arrow.Schema(
        [
            new Field("id", Apache.Arrow.Types.Int64Type.Default, false),
            new Field("flag", Apache.Arrow.Types.BooleanType.Default, false),
            new Field("opt", Apache.Arrow.Types.BooleanType.Default, true),
        ], null);
        await new Iceberg.Data.IcebergTable(catalog, Target, catalog.Resolver)
            .AppendAsync([new RecordBatch(arrowSchema, [id.Build(), flag.Build(), opt.Build()], 100)]);

        var after = IcebergSpark.Describe(_warehouse, scenario);
        var rows = Items(after, "rows");
        Assert.Equal(Enumerable.Range(0, 100).Select(i => (long)i), rows.Select(r => r.GetProperty("id").GetInt64()));
        foreach (var row in rows)
        {
            long k = row.GetProperty("id").GetInt64();
            Assert.Equal(k % 3 == 0 || k >= 70, row.GetProperty("flag").GetBoolean());
            // to_json leaves a null field out.
            Assert.Equal(k % 4 == 0 ? null : k % 2 == 1, row.TryGetProperty("opt", out var o) ? o.GetBoolean() : (bool?)null);
        }

        AssertPrunesAsItScans(after);
    }

    /// <summary>
    /// <para>Spark commits the scenario's next change (inserts and deletes) on top of EW's commit, then rewrites every
    /// manifest, which reads each entry EW wrote.</para>
    ///
    /// <para>After its commit, main holds exactly the rows the driver derives from EW's snapshot with plain DataFrame
    /// operations, outside Iceberg: EW's rows survive Spark's commit unless Spark deleted them. In v3, every row that
    /// survives keeps the <c>_row_id</c>, <c>_last_updated_sequence_number</c> and <c>_file</c> it had in
    /// <paramref name="lineageBefore"/>. The rewrite then changes no row and no row id, pruning holds after both, and
    /// EW reads the files Spark lists. Returns what Spark reads after the rewrite.</para>
    /// </summary>
    private async Task<JsonElement> AssertSparkCommitsOnTopAsync(
        string scenario, ValidatingFileSystemCatalog catalog, TestTableOps ops, long ewSnapshot, List<JsonElement>? lineageBefore)
    {
        var top = IcebergSpark.CommitOnTop(_warehouse, scenario);
        var afterCommit = top.GetProperty("after_commit");
        var afterRewrite = top.GetProperty("after_rewrite");
        Assert.Equal(ewSnapshot, top.GetProperty("base_snapshot_id").GetInt64());
        AssertSameRows(Items(top, "expected_rows"), Items(afterCommit, "rows"));
        if (lineageBefore is not null)
        {
            var earlier = lineageBefore.ToDictionary(r => r.GetProperty("id").GetInt64());
            int survivors = 0;
            foreach (var row in Items(afterCommit, "lineage"))
            {
                if (!earlier.TryGetValue(row.GetProperty("id").GetInt64(), out var before))
                    continue;
                Assert.Equal(Canonical([before]), Canonical([row]));
                survivors++;
            }

            Assert.True(survivors > 0);
        }

        // to_json leaves a null field out: the first snapshot has no parent_id at all.
        Assert.Contains(Items(afterCommit, "snapshots"),
            s => s.TryGetProperty("parent_id", out var parent) && parent.GetInt64() == ewSnapshot);
        AssertSameRows(Items(afterCommit, "rows"), Items(afterRewrite, "rows"));
        if (lineageBefore is not null)
            AssertSameRows(Items(afterCommit, "lineage"), Items(afterRewrite, "lineage"));
        AssertPrunesAsItScans(afterCommit);
        AssertPrunesAsItScans(afterRewrite);

        var reloaded = await catalog.LoadTableAsync(Target);
        var (data, deletes) = await ops.ScanFilesAsync(reloaded.Metadata);
        Assert.Equal(
            Items(afterRewrite, "files")
                .Select(f => (f.GetProperty("content").GetInt32(), f.GetProperty("file_path").GetString()!, f.GetProperty("record_count").GetInt64()))
                .OrderBy(f => f),
            data.Concat(deletes).Select(f => ((int)f.Content, f.FilePath, f.RecordCount)).OrderBy(f => f));
        return afterRewrite;
    }

    // --- assertions ---

    /// <summary>The same rows, as Spark's to_json writes them, in any order.</summary>
    private static void AssertSameRows(IEnumerable<JsonElement> expected, IEnumerable<JsonElement> actual) =>
        Assert.Equal(Canonical(expected), Canonical(actual));

    /// <summary>Spark returns, for each predicate, the rows that match among all the table's rows: what it prunes by
    /// EW's partition summaries, partition tuples and bounds holds no row it should have read.</summary>
    private static void AssertPrunesAsItScans(JsonElement description)
    {
        foreach (var p in Items(description, "pruned"))
            Assert.True(p.GetProperty("pruned").GetInt64() == p.GetProperty("unpruned").GetInt64(),
                $"'{p.GetProperty("predicate").GetString()}': Spark read {p.GetProperty("pruned").GetInt64()} rows with pruning, " +
                $"{p.GetProperty("unpruned").GetInt64()} without");
    }

    private static void AssertOtherRefsUnchanged(JsonElement before, JsonElement after, long ewSnapshot)
    {
        var refsBefore = Items(before, "refs").Where(r => r.GetProperty("name").GetString() != "main");
        var refsAfter = Items(after, "refs").Where(r => r.GetProperty("name").GetString() != "main");
        Assert.Equal(Canonical(refsBefore), Canonical(refsAfter));
        Assert.Equal(ewSnapshot, Items(after, "refs").Single(r => r.GetProperty("name").GetString() == "main").GetProperty("snapshot_id").GetInt64());
        foreach (var byRef in before.GetProperty("rows_by_ref").EnumerateObject())
            AssertSameRows(byRef.Value.EnumerateArray(), after.GetProperty("rows_by_ref").GetProperty(byRef.Name).EnumerateArray());
    }

    /// <summary>
    /// The metadata EW committed is Spark's except where a commit must change it: the new snapshot, its log
    /// entries, main's ref, the sequence number and the update time. Everything else (schemas, specs, sort orders,
    /// properties, statistics, the other refs, the existing snapshots) is the JSON Spark wrote.
    /// </summary>
    private static void AssertOnlyCommitFieldsChanged(JsonNode before, JsonNode after)
    {
        var b = before.AsObject().DeepClone().AsObject();
        var a = after.AsObject().DeepClone().AsObject();
        Assert.Equal(b["last-sequence-number"]!.GetValue<long>() + 1, a["last-sequence-number"]!.GetValue<long>());

        foreach (string list in new[] { "snapshots", "snapshot-log", "metadata-log" })
        {
            var oldItems = b[list]?.AsArray() ?? [];
            var newItems = a[list]!.AsArray();
            Assert.Equal(oldItems.Count + 1, newItems.Count);
            for (int i = 0; i < oldItems.Count; i++)
                Assert.True(JsonNode.DeepEquals(oldItems[i], newItems[i]), $"{list}[{i}] changed: {oldItems[i]!.ToJsonString()} -> {newItems[i]!.ToJsonString()}");
        }

        b["refs"]!.AsObject().Remove("main");
        a["refs"]!.AsObject().Remove("main");
        foreach (string changed in new[] { "last-sequence-number", "last-updated-ms", "current-snapshot-id", "snapshots", "snapshot-log", "metadata-log" })
        {
            b.Remove(changed);
            a.Remove(changed);
        }

        Assert.Equal(Sorted(b).ToJsonString(), Sorted(a).ToJsonString());
    }

    // --- helpers ---

    private static List<JsonElement> Items(JsonElement e, string name) => [.. e.GetProperty(name).EnumerateArray()];

    private static List<JsonElement> Concat(JsonElement a, JsonElement b, string name) => [.. Items(a, name), .. Items(b, name)];

    /// <summary>Each item's JSON with its keys sorted, in ordinal order.</summary>
    private static List<string> Canonical(IEnumerable<JsonElement> items) =>
        [.. items.Select(i => Sorted(JsonNode.Parse(i.GetRawText())).ToJsonString()).OrderBy(s => s, StringComparer.Ordinal)];

    private static JsonNode? Sorted(JsonNode? node) => node switch
    {
        JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal)
            .Select(p => new KeyValuePair<string, JsonNode?>(p.Key, Sorted(p.Value)))),
        JsonArray arr => new JsonArray([.. arr.Select(Sorted)]),
        null => null,
        _ => node.DeepClone(),
    };
}
