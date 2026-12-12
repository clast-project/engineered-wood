// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>EW rewrites the manifests of Spark's v3 table, data and deletion vectors alike, into one data manifest
    /// (#1154). Spark then reads the same rows, with the same <c>_row_id</c> and <c>_last_updated_sequence_number</c>,
    /// the same files with the same metrics, and prunes as it scans. EW's snapshot is a <c>replace</c> that takes a new
    /// row-id range for the rows its manifest holds, as Iceberg Java's would.</para>
    /// <para>Spark then commits on top and rewrites the manifests itself; EW reads the result as Spark lists it.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsATableAfterEwRewritesItsManifests()
    {
        const string scenario = "v3_dv";
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");
        long nextRowId = JsonNode.Parse(File.ReadAllText(before.GetProperty("metadata_location").GetString()!))!["next-row-id"]!.GetValue<long>();

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var manifestsBefore = await ManifestsOfAsync(catalog, (await catalog.LoadTableAsync(Target)).Metadata);
        Assert.True(manifestsBefore.Count(m => m.Content == ManifestContent.Data) > 1);

        var committed = await new RewriteManifests(catalog.Resolver).ClusterBy(_ => "all").CommitAsync(catalog, Target);

        var manifestsAfter = await ManifestsOfAsync(catalog, committed.Metadata);
        Assert.Single(manifestsAfter, m => m.Content == ManifestContent.Data);
        Assert.Equal(
            manifestsBefore.Where(m => m.Content == ManifestContent.Deletes).Select(m => m.ManifestPath),
            manifestsAfter.Where(m => m.Content == ManifestContent.Deletes).Select(m => m.ManifestPath));

        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows"), Items(after, "rows"));
        AssertSameRows(Items(before, "lineage"), Items(after, "lineage"));
        Assert.Equal(Canonical(Items(before, "files")), Canonical(Items(after, "files")));
        AssertPrunesAsItScans(after);

        var mine = Items(after, "snapshots")[^1];
        Assert.Equal(committed.Metadata.CurrentSnapshotId, mine.GetProperty("snapshot_id").GetInt64());
        Assert.Equal("replace", mine.GetProperty("operation").GetString());
        long liveRows = Items(before, "files").Where(f => f.GetProperty("content").GetInt32() == 0)
            .Sum(f => f.GetProperty("record_count").GetInt64());
        var afterJson = JsonNode.Parse(File.ReadAllText(after.GetProperty("metadata_location").GetString()!))!;
        Assert.Equal(nextRowId + liveRows, afterJson["next-row-id"]!.GetValue<long>());

        await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, committed.Metadata.CurrentSnapshotId!.Value, Items(after, "lineage"));
    }

    /// <summary>
    /// <para>EW appends the stage table's file to Spark's v3 table through a merging append (#1156), with
    /// <c>commit.manifest.min-count-to-merge</c> at 2. So it merges every data manifest into one, as Java's
    /// <c>MergeAppend</c> would, and drops the delete manifest Spark left with only DELETED entries. Spark then reads every earlier row
    /// with the <c>_row_id</c> and <c>_last_updated_sequence_number</c> it read before, the appended rows with ids from
    /// the table's <c>next-row-id</c> on, the same deletes applied, and prunes as it scans. The merged manifest takes a
    /// new range for all its rows, as Java's does.</para>
    /// <para>Spark then commits on top and rewrites the manifests itself; EW reads the result as Spark lists it.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsATableAfterEwMergesItsManifestsOnAppend()
    {
        const string scenario = "v3_dv";
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");
        long nextRowId = JsonNode.Parse(File.ReadAllText(before.GetProperty("metadata_location").GetString()!))!["next-row-id"]!.GetValue<long>();

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        var manifestsBefore = await ManifestsOfAsync(catalog, target.Metadata);
        Assert.True(manifestsBefore.Count(m => m.Content == ManifestContent.Data) > 1);
        var properties = target.Metadata.Properties.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        properties[SnapshotProducer.MinCountToMergeProperty] = "2";
        target = await catalog.CommitTableAsync(target, target.Metadata with { Properties = properties });

        var (stageFiles, _) = await ops.ScanFilesAsync((await catalog.LoadTableAsync(Stage)).Metadata);
        long stageRows = stageFiles.Sum(f => f.RecordCount);
        var committed = await new AppendFiles(catalog.Resolver).MergeManifests().AppendFile(Assert.Single(stageFiles))
            .CommitAsync(catalog, Target);
        long appendSequence = committed.Metadata.LastSequenceNumber;

        var manifestsAfter = await ManifestsOfAsync(catalog, committed.Metadata);
        long snapshotId = committed.Metadata.CurrentSnapshotId!.Value;
        var merged = Assert.Single(manifestsAfter, m => m.Content == ManifestContent.Data);
        Assert.Equal(snapshotId, merged.AddedSnapshotId);
        Assert.Equal(manifestsBefore.Count(m => m.Content == ManifestContent.Data), merged.ExistingDataFilesCount);
        Assert.Equal(1, merged.AddedDataFilesCount);
        // Spark's delete manifest of DELETED entries only is dropped, as by any merging commit. That leaves one delete
        // manifest, which is kept as it is: there is nothing to merge it with.
        var liveDeletes = manifestsBefore.Where(m => m.Content == ManifestContent.Deletes && m.ExistingDataFilesCount + m.AddedDataFilesCount > 0);
        Assert.Equal(
            liveDeletes.Select(m => m.ManifestPath),
            manifestsAfter.Where(m => m.Content == ManifestContent.Deletes).Select(m => m.ManifestPath));

        var after = IcebergSpark.Describe(_warehouse, scenario);
        var earlier = Items(before, "lineage").ToDictionary(r => r.GetProperty("id").GetInt64());
        AssertSameRows(Items(before, "lineage"), Items(after, "lineage").Where(r => earlier.ContainsKey(r.GetProperty("id").GetInt64())).ToList());
        var added = Items(after, "lineage").Where(r => !earlier.ContainsKey(r.GetProperty("id").GetInt64())).ToList();
        Assert.Equal(stageRows, added.Count);
        Assert.Equal(
            Enumerable.Range(0, (int)stageRows).Select(i => nextRowId + i),
            added.Select(r => r.GetProperty("_row_id").GetInt64()).OrderBy(x => x));
        Assert.All(added, r => Assert.Equal(appendSequence, r.GetProperty("_last_updated_sequence_number").GetInt64()));
        AssertPrunesAsItScans(after);

        var mine = Items(after, "snapshots")[^1];
        Assert.Equal(snapshotId, mine.GetProperty("snapshot_id").GetInt64());
        Assert.Equal("append", mine.GetProperty("operation").GetString());
        // The merged manifest's range covers every live row it holds, the EXISTING ones included, as in Java.
        long liveRows = Items(before, "files").Where(f => f.GetProperty("content").GetInt32() == 0)
            .Sum(f => f.GetProperty("record_count").GetInt64()) + stageRows;
        var afterJson = JsonNode.Parse(File.ReadAllText(after.GetProperty("metadata_location").GetString()!))!;
        Assert.Equal(nextRowId + liveRows, afterJson["next-row-id"]!.GetValue<long>());

        await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, snapshotId, Items(after, "lineage"));
    }

    private static async Task<List<ManifestListEntry>> ManifestsOfAsync(ValidatingFileSystemCatalog catalog, TableMetadata md) =>
        await ManifestIO.ReadManifestListAsync(
            new LocationFileSystem(catalog.Resolver), md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId).ManifestList);

    /// <summary>
    /// <para>EW rewrites one of Spark's v3 data files copy-on-write, carrying row lineage (#1106). It reads the file's
    /// live rows with <c>_row_id</c> and <c>_last_updated_sequence_number</c>, with Spark's DV applied. It updates id
    /// 3, drops id 4 and inserts id 600, writes the rest unchanged with <c>rowLineage</c>, and replaces the file and
    /// its DV in one snapshot.</para>
    ///
    /// <para>Spark then reads the following, as its own copy-on-write UPDATE leaves them (Spark 4.1.2 / Iceberg 1.12
    /// probe):</para>
    /// <list type="bullet">
    /// <item>Every other row with the <c>_row_id</c> and sequence number it read before.</item>
    /// <item>Id 3 with its old <c>_row_id</c> under EW's sequence number.</item>
    /// <item>Id 600 with the new file's <c>first_row_id</c> plus its position.</item>
    /// <item>Metrics for both lineage columns.</item>
    /// <item><c>next-row-id</c> past the snapshot's <c>added-rows</c>, which covers the whole new file.</item>
    /// </list>
    /// <para>Spark then deletes a row of EW's file merge-on-read and commits on top.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsTheRowLineageOfEwsCopyOnWriteRewrite()
    {
        const string scenario = "v3_dv";
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");
        long nextRowId = JsonNode.Parse(File.ReadAllText(before.GetProperty("metadata_location").GetString()!))!["next-row-id"]!.GetValue<long>();

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var fs = new LocationFileSystem(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        var metadata = target.Metadata;
        var tableSchema = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId);
        var readSchema = tableSchema with
        {
            Fields = [.. tableSchema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber],
        };

        // The data file that holds id 3, which Spark's DV also deletes from.
        var plan = await new TableScan(metadata, catalog.Resolver).PlanFilesAsync();
        FileScanTask? task = null;
        foreach (var candidate in plan.Tasks)
        {
            if ((await IdsByPositionAsync(fs, candidate.File.FilePath)).Contains(3))
                task = candidate;
        }
        Assert.NotNull(task);
        Assert.NotEmpty(task!.Deletes);

        var rows = new List<RecordBatch>();
        await foreach (var batch in new IcebergTableReader(metadata, catalog.Resolver).ReadAsync(task, readSchema))
            rows.Add(batch);
        int idIndex = tableSchema.Fields.ToList().FindIndex(f => f.Name == "id");
        int sIndex = tableSchema.Fields.ToList().FindIndex(f => f.Name == "s");
        var arrowSchema = rows[0].Schema;
        var id = new Int64Array.Builder();
        var s = new StringArray.Builder();
        var rowId = new Int64Array.Builder();
        var sequence = new Int64Array.Builder();
        foreach (var batch in rows)
        {
            for (int i = 0; i < batch.Length; i++)
            {
                long key = ((Int64Array)batch.Column(idIndex)).GetValue(i)!.Value;
                if (key == 4)
                    continue;
                id.Append(key);
                s.Append(key == 3 ? "ew-updated" : ((StringArray)batch.Column(sIndex)).GetString(i));
                rowId.Append(((Int64Array)batch.Column(2)).GetValue(i)!.Value);
                if (key == 3)
                    sequence.AppendNull();
                else
                    sequence.Append(((Int64Array)batch.Column(3)).GetValue(i)!.Value);
            }
        }
        id.Append(600);
        s.Append("ew-inserted");
        rowId.AppendNull();
        sequence.AppendNull();
        var columns = new IArrowArray[4];
        columns[idIndex] = id.Build();
        columns[sIndex] = s.Build();
        columns[2] = rowId.Build();
        columns[3] = sequence.Build();
        var rewrite = new RecordBatch(arrowSchema, columns, columns[0].Length);

        DataFile written;
        await using (var writer = new IcebergDataFileWriter(metadata, catalog.Resolver, rowLineage: true))
        {
            await writer.WriteAsync(rewrite);
            written = Assert.Single(await writer.CompleteAsync());
        }
        var delta = new RowDelta(catalog.Resolver).BasedOn(metadata).RemoveRows(task.File).AddRows(written);
        foreach (var dv in task.Deletes)
            delta.RemoveDeletes(dv.File);
        var committed = await delta.CommitAsync(catalog, Target);
        long ewSequence = committed.Metadata.LastSequenceNumber;

        var after = IcebergSpark.Describe(_warehouse, scenario);
        var expectedRows = Items(before, "rows").Where(r => r.GetProperty("id").GetInt64() is not (3 or 4))
            .Select(r => r.GetRawText())
            .Append("""{"id":3,"s":"ew-updated"}""").Append("""{"id":600,"s":"ew-inserted"}""")
            .Select(t => JsonDocument.Parse(t).RootElement);
        AssertSameRows(expectedRows, Items(after, "rows"));

        // Spark lists EW's file with its first_row_id, and both lineage columns' metrics.
        var sparkFile = Assert.Single(Items(after, "files"), f => f.GetProperty("file_path").GetString() == written.FilePath);
        long firstRowId = sparkFile.GetProperty("first_row_id").GetInt64();
        Assert.True(firstRowId >= nextRowId);
        foreach (int field in new[] { MetadataColumns.RowIdId, MetadataColumns.LastUpdatedSequenceNumberId })
        {
            string key = field.ToString(CultureInfo.InvariantCulture);
            Assert.Equal(written.RecordCount, sparkFile.GetProperty("value_counts").GetProperty(key).GetInt64());
            Assert.True(sparkFile.GetProperty("lower_bounds").TryGetProperty(key, out _));
            Assert.True(sparkFile.GetProperty("upper_bounds").TryGetProperty(key, out _));
        }
        Assert.Equal(1, sparkFile.GetProperty("null_value_counts").GetProperty(MetadataColumns.RowIdId.ToString(CultureInfo.InvariantCulture)).GetInt64());
        Assert.Equal(2, sparkFile.GetProperty("null_value_counts").GetProperty(MetadataColumns.LastUpdatedSequenceNumberId.ToString(CultureInfo.InvariantCulture)).GetInt64());

        // Every row keeps its lineage but the one EW updated (a new sequence number) and the one it inserted.
        var earlier = Items(before, "lineage").ToDictionary(r => r.GetProperty("id").GetInt64());
        var lineage = Items(after, "lineage").ToDictionary(r => r.GetProperty("id").GetInt64());
        Assert.Equal(earlier.Count, lineage.Count); // one dropped, one inserted
        foreach (var (key, row) in lineage)
        {
            long readRowId = row.GetProperty("_row_id").GetInt64();
            long readSequence = row.GetProperty("_last_updated_sequence_number").GetInt64();
            if (key == 600)
            {
                Assert.Equal((firstRowId + written.RecordCount - 1, ewSequence), (readRowId, readSequence));
                continue;
            }
            var old = earlier[key];
            Assert.Equal(old.GetProperty("_row_id").GetInt64(), readRowId);
            Assert.Equal(key == 3 ? ewSequence : old.GetProperty("_last_updated_sequence_number").GetInt64(), readSequence);
        }
        Assert.Equal(lineage.Count, lineage.Values.Select(r => r.GetProperty("_row_id").GetInt64()).Distinct().Count());

        // The snapshot takes ids for every row of the new file (and any manifest it rewrote), as Java's does.
        var afterJson = JsonNode.Parse(File.ReadAllText(after.GetProperty("metadata_location").GetString()!))!;
        var snapshot = afterJson["snapshots"]!.AsArray().Single(x => x!["snapshot-id"]!.GetValue<long>() == committed.Metadata.CurrentSnapshotId)!;
        Assert.Equal(nextRowId, snapshot["first-row-id"]!.GetValue<long>());
        long addedRows = snapshot["added-rows"]!.GetValue<long>();
        Assert.True(addedRows >= written.RecordCount);
        Assert.Equal(nextRowId + addedRows, afterJson["next-row-id"]!.GetValue<long>());
        AssertPrunesAsItScans(after);

        // Spark's own change on top deletes id 2 from EW's file (a DV on a file with lineage columns), and rewrites
        // every manifest; every surviving row keeps the lineage Spark read above.
        var ops = new TestTableOps(catalog.Resolver);
        var top = await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, committed.Metadata.CurrentSnapshotId!.Value, Items(after, "lineage"));
        Assert.DoesNotContain(Items(top, "rows"), r => r.GetProperty("id").GetInt64() == 2);
        var topIds = Items(top, "lineage").Select(r => r.GetProperty("_row_id").GetInt64()).ToList();
        Assert.Equal(topIds.Count, topIds.Distinct().Count());
    }
}
