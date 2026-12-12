// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>EW compacts every data file of Spark's v3 table (#1163): its rows, with the deletion vectors Spark's
    /// DELETE and UPDATE wrote (several to a Puffin file) applied, go into new files, and the DVs leave with the files
    /// they applied to. Spark then reads the same rows with the same <c>_row_id</c> and
    /// <c>_last_updated_sequence_number</c> (now stored in the new files), lists no delete file, prunes as it scans, and
    /// time-travels to every earlier snapshot to read what it read there before.</para>
    /// <para>Spark then commits on top; EW reads the result as Spark lists it.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsTheSameRowsAndLineage_AfterEwCompactsAV3TableWithDeletionVectors()
    {
        const string scenario = "v3_dv";
        IcebergSpark.Require();
        var before = IcebergSpark.Create(_warehouse, scenario).GetProperty("target");
        Assert.Contains(Items(before, "files"), f => f.GetProperty("content").GetInt32() == 1);

        var (catalog, result, after) = await CompactAsync(scenario, before);

        Assert.DoesNotContain(Items(after, "files"), f => f.GetProperty("content").GetInt32() != 0);
        Assert.Equal(result.AddedDataFilesCount, Items(after, "files").Count);
        Assert.True(result.RemovedDeleteFilesCount > 0);
        AssertSameRows(WithoutFile(Items(before, "lineage")), WithoutFile(Items(after, "lineage")));
        // Every row's lineage is now stored in the files EW wrote.
        var added = Items(after, "files").Select(f => f.GetProperty("file_path").GetString()).ToHashSet(StringComparer.Ordinal);
        Assert.All(Items(after, "lineage"), r => Assert.Contains(r.GetProperty("_file").GetString(), added));

        await AssertSparkCommitsOnTopAsync(scenario, catalog, new TestTableOps(catalog.Resolver),
            result.SnapshotIds.Single(), Items(after, "lineage"));
    }

    /// <summary>
    /// EW compacts Spark's v2 merge-on-read table (#1163), partitioned by part, whose position deletes Spark's DELETE
    /// and UPDATE wrote: each partition's files become one, with the deleted rows dropped. The position-delete files
    /// stay, as Iceberg Java leaves them, applying to no file now. Spark reads the same rows, time-travels to every
    /// earlier snapshot, and commits on top.
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsTheSameRows_AfterEwCompactsAV2TableWithPositionDeletes()
    {
        const string scenario = "v2_posdel";
        IcebergSpark.Require();
        var before = IcebergSpark.Create(_warehouse, scenario).GetProperty("target");

        var (catalog, result, after) = await CompactAsync(scenario, before);

        Assert.Equal(2, result.RewriteResults.Count);
        Assert.Equal(0, result.RemovedDeleteFilesCount);
        static List<string?> DeleteFiles(JsonElement described) => Items(described, "files")
            .Where(f => f.GetProperty("content").GetInt32() == 1)
            .Select(f => f.GetProperty("file_path").GetString()).OrderBy(p => p, StringComparer.Ordinal).ToList();
        Assert.NotEmpty(DeleteFiles(before));
        Assert.Equal(DeleteFiles(before), DeleteFiles(after));

        await AssertSparkCommitsOnTopAsync(scenario, catalog, new TestTableOps(catalog.Resolver),
            result.SnapshotIds.Single(), lineageBefore: null);
    }

    /// <summary>
    /// EW compacts Spark's v3 table whose spec evolved (part, then part and bucket(2, id)) (#1163): files of the older
    /// spec are grouped together, as Java groups them, and written under the current spec. Spark reads the same rows
    /// and lineage, every file under spec 1, and time-travels to every earlier snapshot.
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsTheSameRowsAndLineage_AfterEwCompactsATableWhoseSpecEvolved()
    {
        const string scenario = "v3_evolved";
        IcebergSpark.Require();
        var before = IcebergSpark.Create(_warehouse, scenario).GetProperty("target");
        Assert.Contains(Items(before, "files"), f => f.GetProperty("spec_id").GetInt32() == 0);

        var (catalog, result, after) = await CompactAsync(scenario, before);

        Assert.All(Items(after, "files"), f => Assert.Equal(1, f.GetProperty("spec_id").GetInt32()));
        Assert.Contains(result.RewriteResults, r => r.Info.Partition.Values.All(v => v.Value is null));
        AssertSameRows(WithoutFile(Items(before, "lineage")), WithoutFile(Items(after, "lineage")));

        await AssertSparkCommitsOnTopAsync(scenario, catalog, new TestTableOps(catalog.Resolver),
            result.SnapshotIds.Single(), Items(after, "lineage"));
    }

    /// <summary>
    /// Compacts every file of the scenario's target with EW (rewrite-all), then has Spark describe it: the same rows,
    /// one <c>replace</c> snapshot on top, pruning as it scans, and every earlier snapshot reading as before.
    /// </summary>
    private async Task<(ValidatingFileSystemCatalog Catalog, RewriteDataFilesResult Result, JsonElement After)> CompactAsync(
        string scenario, JsonElement before)
    {
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var all = (await catalog.LoadTableAsync(Target)).Metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        var travelBefore = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");
        long nextRowId = JsonNode.Parse(File.ReadAllText(before.GetProperty("metadata_location").GetString()!))!["next-row-id"]?.GetValue<long>() ?? 0;

        var result = await new RewriteDataFiles(catalog.Resolver).RewriteAll().ExecuteAsync(catalog, Target);

        Assert.Single(result.SnapshotIds);
        Assert.Empty(result.RewriteFailures);
        Assert.Equal(Items(before, "files").Count(f => f.GetProperty("content").GetInt32() == 0), result.RewrittenDataFilesCount);
        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows"), Items(after, "rows"));
        AssertPrunesAsItScans(after);
        AssertEveryListedFileExists(after);

        var mine = Items(after, "snapshots")[^1];
        Assert.Equal(result.SnapshotIds.Single(), mine.GetProperty("snapshot_id").GetInt64());
        Assert.Equal("replace", mine.GetProperty("operation").GetString());
        // In v3 the new files take a fresh row-id range for their rows, as Java's do, though every row keeps the
        // _row_id its file stores.
        var afterJson = JsonNode.Parse(File.ReadAllText(after.GetProperty("metadata_location").GetString()!))!;
        if (afterJson["format-version"]!.GetValue<int>() >= 3)
            Assert.Equal(nextRowId + Items(after, "rows").Count, afterJson["next-row-id"]!.GetValue<long>());

        var travelAfter = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");
        foreach (long id in all)
        {
            string key = id.ToString(CultureInfo.InvariantCulture);
            AssertSameRows(Items(travelBefore.GetProperty(key), "rows"), Items(travelAfter.GetProperty(key), "rows"));
        }
        return (catalog, result, after);
    }

    /// <summary>Lineage rows without <c>_file</c>, which a compaction changes.</summary>
    private static List<JsonElement> WithoutFile(IEnumerable<JsonElement> rows) =>
        [.. rows.Select(r =>
        {
            var o = JsonNode.Parse(r.GetRawText())!.AsObject();
            o.Remove("_file");
            return JsonDocument.Parse(o.ToJsonString()).RootElement.Clone();
        })];
}
