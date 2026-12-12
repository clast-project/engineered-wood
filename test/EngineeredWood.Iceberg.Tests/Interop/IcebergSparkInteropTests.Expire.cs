// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>EW expires all but the last snapshot of Spark's v3 table (#1158): Spark's DELETE wrote its deletion vectors
    /// several to a Puffin file, and its UPDATE replaced them, so that Puffin file goes with the DELETE. Spark then reads
    /// the same rows with the same lineage, time-travels to the kept snapshot and reads what it read there before, and
    /// refuses each expired one. Every file Spark still lists exists, and every file EW deleted is gone.</para>
    /// <para>Spark then commits on top; EW reads the result as Spark lists it.</para>
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsAndTimeTravels_AfterEwExpiresSnapshots()
    {
        const string scenario = "v3_dv";
        IcebergSpark.Require();
        var before = IcebergSpark.Create(_warehouse, scenario).GetProperty("target");

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        var all = target.Metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        Assert.True(all.Count > 2);
        var travelBefore = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");

        var result = await new ExpireSnapshots(catalog.Resolver).ExpireOlderThan(long.MaxValue).CommitAsync(catalog, Target);

        var kept = result.Table.Metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        Assert.Equal([all[^1]], kept);
        Assert.Equal(all.Take(all.Count - 1), result.ExpiredSnapshotIds);
        Assert.Empty(result.FailedDeletes);
        Assert.Empty(result.FilesOutsideTable);
        Assert.Contains(result.DeletedFiles, f => f.EndsWith(".puffin", StringComparison.Ordinal));

        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows"), Items(after, "rows"));
        AssertSameRows(Items(before, "lineage"), Items(after, "lineage"));
        Assert.Equal(Canonical(Items(before, "files")), Canonical(Items(after, "files")));
        Assert.Equal(kept, Items(after, "snapshots").Select(s => s.GetProperty("snapshot_id").GetInt64()));
        AssertPrunesAsItScans(after);
        AssertEveryListedFileExists(after);
        Assert.All(result.DeletedFiles, f => Assert.False(File.Exists(StorageLocation.Parse(f).LocalPath), f));

        var travelAfter = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");
        foreach (long id in all)
        {
            string key = id.ToString(CultureInfo.InvariantCulture);
            if (kept.Contains(id))
                AssertSameRows(Items(travelBefore.GetProperty(key), "rows"), Items(travelAfter.GetProperty(key), "rows"));
            else
                Assert.Contains("Cannot find snapshot", travelAfter.GetProperty(key).GetProperty("error").GetString(), StringComparison.OrdinalIgnoreCase);
        }

        await AssertSparkCommitsOnTopAsync(scenario, catalog, ops, kept[^1], Items(after, "lineage"));
    }

    /// <summary>
    /// EW appends twice to main of Spark's v2 table with a branch and a tag beside main, then expires it by age alone
    /// (#1158): each branch keeps its head (the table's <c>history.expire.min-snapshots-to-keep</c>, 1), the tag keeps
    /// its snapshot, and the rest expire. Spark reads every ref as it did, and time-travels to each kept snapshot.
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsEveryRef_AfterEwExpiresATableWithBranchesAndTags()
    {
        const string scenario = "v2_branches";
        IcebergSpark.Require();
        var before = IcebergSpark.Create(_warehouse, scenario).GetProperty("target");

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ops = new TestTableOps(catalog.Resolver);
        var (stageFiles, _) = await ops.ScanFilesAsync((await catalog.LoadTableAsync(Stage)).Metadata);
        var staged = Assert.Single(stageFiles);
        await new AppendFiles(catalog.Resolver).AppendFile(staged).CommitAsync(catalog, Target);
        await new AppendFiles(catalog.Resolver).AppendFile(staged).CommitAsync(catalog, Target);
        before = IcebergSpark.Describe(_warehouse, scenario);
        var target = await catalog.LoadTableAsync(Target);
        var all = target.Metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        var heads = target.Metadata.Refs.Values.Select(r => r.SnapshotId).ToHashSet();
        Assert.True(all.Count > heads.Count);
        var travelBefore = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");

        var result = await new ExpireSnapshots(catalog.Resolver).ExpireOlderThan(long.MaxValue).CommitAsync(catalog, Target);

        Assert.Equal(heads.OrderBy(h => h), result.Table.Metadata.Snapshots.Select(s => s.SnapshotId).OrderBy(h => h));
        Assert.Equal(target.Metadata.Refs.Keys.OrderBy(k => k, StringComparer.Ordinal),
            result.Table.Metadata.Refs.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Empty(result.FailedDeletes);

        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows"), Items(after, "rows"));
        foreach (var r in before.GetProperty("rows_by_ref").EnumerateObject())
            AssertSameRows(r.Value.EnumerateArray().ToList(), after.GetProperty("rows_by_ref").GetProperty(r.Name).EnumerateArray().ToList());
        AssertEveryListedFileExists(after);

        var travelAfter = IcebergSpark.TimeTravel(_warehouse, "target", heads).GetProperty("reads");
        foreach (long id in heads)
        {
            string key = id.ToString(CultureInfo.InvariantCulture);
            AssertSameRows(Items(travelBefore.GetProperty(key), "rows"), Items(travelAfter.GetProperty(key), "rows"));
        }
    }

    /// <summary>
    /// EW removes the orphan files of Spark's v3 table (#1159), its deletion vectors several to a Puffin file, after
    /// dropping a stray data file and a stray manifest beside Spark's: only those two go. Spark's own files, its
    /// metadata files and the Hadoop checksum files beside them, stay. Spark then reads the same rows, and every
    /// snapshot as it read it before.
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsEverySnapshot_AfterEwRemovesOrphanFiles()
    {
        const string scenario = "v3_dv";
        IcebergSpark.Require();
        var before = IcebergSpark.Create(_warehouse, scenario).GetProperty("target");

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var target = await catalog.LoadTableAsync(Target);
        var location = StorageLocation.Parse(target.Metadata.Location);
        var all = target.Metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        var travelBefore = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");
        var stray = new[] { location.Combine("data/stray-00000.parquet"), location.Combine("metadata/stray-m0.avro") };
        foreach (var file in stray)
            File.WriteAllBytes(file.LocalPath!, [1, 2, 3]);
        var everyFile = Directory.EnumerateFiles(location.LocalPath!, "*", SearchOption.AllDirectories).ToList();

        OrphanFilesResult result;
        using (OperationClock.Fix(DateTimeOffset.UtcNow.AddDays(10)))
            result = await new DeleteOrphanFiles(catalog.Resolver).ExecuteAsync(catalog, Target);

        Assert.Equal(stray.Select(f => f.ToString()).OrderBy(f => f, StringComparer.Ordinal),
            result.DeletedFiles.OrderBy(f => f, StringComparer.Ordinal));
        Assert.Empty(result.FailedDeletes);
        Assert.Equal(everyFile.Count - stray.Length,
            Directory.EnumerateFiles(location.LocalPath!, "*", SearchOption.AllDirectories).Count());

        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows"), Items(after, "rows"));
        AssertSameRows(Items(before, "lineage"), Items(after, "lineage"));
        AssertEveryListedFileExists(after);
        var travelAfter = IcebergSpark.TimeTravel(_warehouse, "target", all).GetProperty("reads");
        foreach (long id in all)
        {
            string key = id.ToString(CultureInfo.InvariantCulture);
            AssertSameRows(Items(travelBefore.GetProperty(key), "rows"), Items(travelAfter.GetProperty(key), "rows"));
        }
    }

    /// <summary>Every data and delete file, and every manifest, Spark lists exists on disk.</summary>
    private static void AssertEveryListedFileExists(JsonElement described)
    {
        foreach (var f in Items(described, "files"))
            Assert.True(File.Exists(StorageLocation.Parse(f.GetProperty("file_path").GetString()!).LocalPath), f.GetProperty("file_path").GetString());
        foreach (var m in Items(described, "manifests"))
            Assert.True(File.Exists(StorageLocation.Parse(m.GetProperty("path").GetString()!).LocalPath), m.GetProperty("path").GetString());
    }
}
