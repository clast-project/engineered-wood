// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>EW compacts Spark's v2 merge-on-read table, whose position deletes Spark's DELETE and UPDATE wrote, with
    /// <see cref="RewriteDataFiles.RemoveDanglingDeletes"/> (#1164). Spark compacts a twin built by the same
    /// statements with its own <c>rewrite_data_files</c> and <c>remove-dangling-deletes</c>. Both remove as many delete
    /// files and leave none, and the same number of data files holding the same rows.</para>
    /// <para>Spark reads EW's table: the same rows as before, a <c>replace</c> snapshot for the rewrite and one for
    /// the dangling deletes, every earlier snapshot reading as before. Spark then commits on top.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_RemovesTheSameDanglingDeletes_AsEwAfterACompaction()
    {
        const string scenario = "v2_posdel";
        IcebergSpark.Require();
        var before = IcebergSpark.Create(_warehouse, scenario).GetProperty("target");
        int deleteFiles = Items(before, "files").Count(f => f.GetProperty("content").GetInt32() != 0);
        Assert.True(deleteFiles > 0);
        IcebergSpark.Build(_warehouse, scenario, "twin");
        string[] columns = ["id", "s", "part"];
        var spark = IcebergSpark.RewriteDataFiles(_warehouse, "twin", "binpack",
            new Dictionary<string, string> { ["rewrite-all"] = "true", ["remove-dangling-deletes"] = "true" }, columns);

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var all = (await catalog.LoadTableAsync(Target)).Metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        var travelBefore = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");
        var result = await new RewriteDataFiles(catalog.Resolver).RewriteAll().RemoveDanglingDeletes()
            .ExecuteAsync(catalog, Target);

        Assert.Null(result.DanglingDeletesError);
        Assert.Equal(2, result.SnapshotIds.Count);
        Assert.Equal(result.SnapshotIds[1], result.DanglingDeletesSnapshotId);
        // The same counts as Spark's procedure: every position-delete file dangles once its data files are rewritten.
        var counts = spark.GetProperty("result");
        Assert.Equal(counts.GetProperty("rewritten_data_files_count").GetInt32(), result.RewrittenDataFilesCount);
        Assert.Equal(counts.GetProperty("added_data_files_count").GetInt32(), result.AddedDataFilesCount);
        Assert.Equal(counts.GetProperty("removed_delete_files_count").GetInt32(), result.RemovedDeleteFilesCount);
        Assert.Equal(deleteFiles, result.RemovedDeleteFilesCount);

        // The files and rows left are Spark's: no delete file, as many data files, the same rows.
        var ew = IcebergSpark.FilesInOrder(_warehouse, "target", columns);
        Assert.Empty(Items(spark, "delete_files"));
        Assert.Empty(Items(ew, "delete_files"));
        Assert.Equal(Items(spark, "files").Count, Items(ew, "files").Count);
        Assert.Equal(RowsOf(spark), RowsOf(ew));

        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows"), Items(after, "rows"));
        AssertEveryListedFileExists(after);
        Assert.DoesNotContain(Items(after, "files"), f => f.GetProperty("content").GetInt32() != 0);
        var snapshots = Items(after, "snapshots");
        var mine = snapshots.Skip(snapshots.Count - 2).ToList();
        Assert.Equal(result.SnapshotIds, mine.Select(s => s.GetProperty("snapshot_id").GetInt64()));
        Assert.All(mine, s => Assert.Equal("replace", s.GetProperty("operation").GetString()));
        var travelAfter = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");
        foreach (long id in all)
        {
            string key = id.ToString(CultureInfo.InvariantCulture);
            AssertSameRows(Items(travelBefore.GetProperty(key), "rows"), Items(travelAfter.GetProperty(key), "rows"));
        }

        await AssertSparkCommitsOnTopAsync(scenario, catalog, new TestTableOps(catalog.Resolver),
            result.SnapshotIds[^1], lineageBefore: null);

        static List<string> RowsOf(JsonElement filesInOrder) => Items(filesInOrder, "rows")
            .Select(r => $"{r.GetProperty("id").GetInt64()}|{r.GetProperty("s").GetString()}|{r.GetProperty("part").GetInt32()}")
            .OrderBy(r => r, StringComparer.Ordinal).ToList();
    }
}
