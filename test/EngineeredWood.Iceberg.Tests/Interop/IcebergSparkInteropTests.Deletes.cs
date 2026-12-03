// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    public static TheoryData<string> DvMergeScenarios => ["v3_dv", "v2_posdel"];

    /// <summary>
    /// <para>EW deletes two more rows from a data file that Spark already deleted from (#1103), with
    /// <see cref="IcebergDeletionVectorWriter"/>:</para>
    /// <list type="bullet">
    ///   <item><c>v3_dv</c>: the file has Spark's DV. EW's DV holds its rows and the two new ones, and the commit
    ///   removes Spark's.</item>
    ///   <item><c>v2_posdel</c>: EW first upgrades Spark's v2 table to v3. The file has Spark's file-scoped position
    ///   deletes; EW's DV takes them in, and the commit removes them.</item>
    /// </list>
    /// <para>Spark reads every row it read before but the two, lists one delete file for the data file, EW's DV, whose
    /// record count is every row Spark's deletes and EW's delete, and commits on top.</para>
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(DvMergeScenarios))]
    public async Task Spark_ReadsEwsDvMergedWithItsOwnDeletes(string scenario)
    {
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var fs = new LocationFileSystem(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        if (target.Metadata.FormatVersion < 3)
            target = await catalog.CommitTableAsync(target, TestCatalogs.UpgradedTo(target.Metadata, 3));

        var plan = await new TableScan(target.Metadata, catalog.Resolver).PlanFilesAsync();
        var task = plan.Tasks.Where(t => t.Deletes.Count > 0).OrderBy(t => t.File.FilePath, StringComparer.Ordinal).First();
        var sparkDeletes = task.Deletes.Select(d => d.File).ToList();
        if (scenario == "v3_dv")
            Assert.True(Assert.Single(sparkDeletes).ReferencedDataFile == task.File.FilePath);
        else
            Assert.All(sparkDeletes, d => Assert.Null(d.ReferencedDataFile));

        // The file's ids by position, and the positions Spark already deleted (an UPDATE leaves a deleted copy of a row
        // whose id is still live elsewhere). EW deletes the first two rows still live in the file.
        var ids = await IdsByPositionAsync(fs, task.File.FilePath);
        var existing = scenario == "v3_dv"
            ? await Deletes.DeletionVectors.ReadAsync(sparkDeletes[0], task.File.FilePath, catalog.Resolver, default)
            : await PositionDeletes.ReadAsync(sparkDeletes, task.File.FilePath, catalog.Resolver, default);
        long alreadyDeleted = existing!.Count;
        Assert.True(alreadyDeleted > 0);
        long[] positions = Enumerable.Range(0, ids.Count).Select(p => (long)p).Where(p => !existing.Contains(p)).Take(2).ToArray();
        var deletedIds = positions.Select(p => ids[(int)p]).ToHashSet();

        var writer = new IcebergDeletionVectorWriter(target.Metadata, catalog.Resolver);
        writer.Delete(task, positions);
        var result = await writer.CompleteAsync();
        var dv = Assert.Single(result.DeleteFiles);
        Assert.Equal(alreadyDeleted + 2, dv.RecordCount);
        Assert.Equal(sparkDeletes.Select(d => d.FilePath).OrderBy(p => p), result.RewrittenDeleteFiles.Select(d => d.FilePath).OrderBy(p => p));

        var delta = new RowDelta(catalog.Resolver).BasedOn(target.Metadata).AddDeletes(dv);
        foreach (var old in result.RewrittenDeleteFiles)
            delta.RemoveDeletes(old);
        await delta.CommitAsync(catalog, Target);

        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows").Where(r => !deletedIds.Contains(r.GetProperty("id").GetInt64())), Items(after, "rows"));
        var forFile = Items(after, "files").Where(f => f.GetProperty("content").GetInt32() == 1
            && f.TryGetProperty("referenced_data_file", out var r) && r.GetString() == task.File.FilePath).ToList();
        var sparkDv = Assert.Single(forFile);
        Assert.Equal((dv.FilePath, dv.RecordCount), (sparkDv.GetProperty("file_path").GetString(), sparkDv.GetProperty("record_count").GetInt64()));
        // Spark's deletes for the file are gone. A Puffin file of Spark's may still hold other files' DVs, so an entry
        // is matched by its offset as well as its path.
        static long? Offset(System.Text.Json.JsonElement f) =>
            f.TryGetProperty("content_offset", out var o) && o.ValueKind == System.Text.Json.JsonValueKind.Number ? o.GetInt64() : null;
        Assert.DoesNotContain(Items(after, "files"), f => sparkDeletes.Any(d =>
            d.FilePath == f.GetProperty("file_path").GetString() && d.ContentOffset == Offset(f)));

        IcebergSpark.CommitOnTop(_warehouse, scenario);
    }

    /// <summary>
    /// EW deletes two more rows from a data file of Spark's v2 table that Spark already deleted from (#1104), with
    /// <see cref="IcebergPositionDeleteWriter"/>. The file has Spark's file-scoped position deletes; EW's one file holds
    /// their rows and the two new ones, in the same partition directory as Spark's, and the commit removes Spark's.
    /// Spark reads every row it read before but the two, lists EW's file as the data file's only delete file, with no
    /// <c>referenced_data_file</c>, and commits on top.
    /// </summary>
    [SkippableFact]
    public async Task Spark_ReadsEwsPositionDeletesMergedWithItsOwn()
    {
        const string scenario = "v2_posdel";
        IcebergSpark.Require();
        var created = IcebergSpark.Create(_warehouse, scenario);
        var before = created.GetProperty("target");

        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var fs = new LocationFileSystem(catalog.Resolver);
        var target = await catalog.LoadTableAsync(Target);
        Assert.Equal(2, target.Metadata.FormatVersion);

        var plan = await new TableScan(target.Metadata, catalog.Resolver).PlanFilesAsync();
        var task = plan.Tasks.Where(t => t.Deletes.Count > 0).OrderBy(t => t.File.FilePath, StringComparer.Ordinal).First();
        string dataPath = task.File.FilePath;
        var sparkDeletes = task.Deletes.Select(d => d.File).ToList();
        // Spark's default granularity is file: each of its delete files names this data file by its file_path bounds.
        Assert.All(sparkDeletes, d => Assert.Null(d.ReferencedDataFile));
        Assert.All(sparkDeletes, d => Assert.Equal(dataPath, Planning.DeleteIndex.ReferencedDataFile(d)));
        // Compared resolved: the table location spells file:///C:/..., while Spark's Hadoop file system records the
        // files it writes as file:/C:/....
        string Directory(string path)
        {
            string resolved = catalog.Resolver.Resolve(path).Path;
            return resolved.Substring(0, resolved.LastIndexOf('/'));
        }
        Assert.Contains("/part=", Directory(dataPath));
        Assert.All(sparkDeletes, d => Assert.Equal(Directory(dataPath), Directory(d.FilePath)));

        var ids = await IdsByPositionAsync(fs, dataPath);
        var existing = await PositionDeletes.ReadAsync(sparkDeletes, dataPath, catalog.Resolver, default);
        long alreadyDeleted = existing!.Count;
        Assert.True(alreadyDeleted > 0);
        long[] positions = Enumerable.Range(0, ids.Count).Select(p => (long)p).Where(p => !existing.Contains(p)).Take(2).ToArray();
        var deletedIds = positions.Select(p => ids[(int)p]).ToHashSet();

        var writer = new IcebergPositionDeleteWriter(target.Metadata, catalog.Resolver);
        writer.Delete(task, positions);
        var result = await writer.CompleteAsync();
        var mine = Assert.Single(result.DeleteFiles);
        Assert.Equal(alreadyDeleted + 2, mine.RecordCount);
        Assert.Equal(Directory(dataPath), Directory(mine.FilePath));
        Assert.Equal(sparkDeletes.Select(d => d.FilePath).OrderBy(p => p), result.RewrittenDeleteFiles.Select(d => d.FilePath).OrderBy(p => p));

        var delta = new RowDelta(catalog.Resolver).BasedOn(target.Metadata).AddDeletes(mine);
        foreach (var old in result.RewrittenDeleteFiles)
            delta.RemoveDeletes(old);
        await delta.CommitAsync(catalog, Target);

        var after = IcebergSpark.Describe(_warehouse, scenario);
        AssertSameRows(Items(before, "rows").Where(r => !deletedIds.Contains(r.GetProperty("id").GetInt64())), Items(after, "rows"));
        var deleteFiles = Items(after, "files").Where(f => f.GetProperty("content").GetInt32() == 1).ToList();
        var sparkSees = Assert.Single(deleteFiles, f => f.GetProperty("file_path").GetString() == mine.FilePath);
        Assert.Equal(mine.RecordCount, sparkSees.GetProperty("record_count").GetInt64());
        Assert.True(!sparkSees.TryGetProperty("referenced_data_file", out var referenced)
            || referenced.ValueKind == System.Text.Json.JsonValueKind.Null);
        Assert.DoesNotContain(deleteFiles, f => sparkDeletes.Any(d => d.FilePath == f.GetProperty("file_path").GetString()));

        IcebergSpark.CommitOnTop(_warehouse, scenario);
    }

    private static async Task<List<long>> IdsByPositionAsync(ITableFileSystem fs, string path)
    {
        var ids = new List<long>();
        using var reader = new ParquetFileReader(await fs.OpenReadAsync(path), ownsFile: true);
        await foreach (var batch in reader.ReadAllAsync())
        {
            using (batch)
            {
                var column = (Int64Array)batch.Column("id");
                for (int i = 0; i < batch.Length; i++)
                    ids.Add(column.GetValue(i)!.Value);
            }
        }
        return ids;
    }
}
