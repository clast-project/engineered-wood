// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Commits;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// Compaction (#1163) end to end, on real files: the rows (and in v3 their lineage) survive, deletes are applied and
/// deletion vectors dropped, earlier snapshots still read as before, a conflicting delete refuses the commit and its
/// files are cleaned up, and partial progress commits what it can. Planning and the commit's rules are checked against
/// Java in <see cref="RewriteDataFilesOracleTests"/>.
/// </summary>
public sealed partial class RewriteDataFilesTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-compaction-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public RewriteDataFilesTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private StorageResolver Resolver => _catalog.Resolver;

    /// <summary>A table of <paramref name="files"/> two-row files (file i holds ids 2i-1 and 2i), partitioned by p
    /// when <paramref name="partitions"/> is above one (file i in partition i % partitions). A file of two rows, one of
    /// them deleted, takes a delete file rather than being removed whole.</summary>
    private async Task<IcebergTable> CreateAsync(int formatVersion, int files, int partitions = 1, SortOrder? sortOrder = null)
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        bool partitioned = partitions > 1;
        var spec = partitioned ? new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]) : PartitionSpec.Unpartitioned;
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: partitioned), spec, sortOrder,
            properties: TestCatalogs.FormatVersion(formatVersion));
        var table = new IcebergTable(_catalog, _id, Resolver);
        for (int i = 1; i <= files; i++)
        {
            int? p = partitioned ? i % partitions : null;
            await table.AppendAsync([RowLevelRows.Batch([(2 * i - 1, $"v{2 * i - 1}", p), (2 * i, $"v{2 * i}", p)])]);
        }
        return table;
    }

    private async Task<TableMetadata> MetadataAsync() => (await _catalog.LoadTableAsync(_id)).Metadata;

    private async Task<List<string>> RowsAsync(TableMetadata metadata) =>
        await RowLevelRows.ReadAsync(metadata, Resolver, lineage: metadata.FormatVersion >= 3);

    private async Task<int> DataFileCountAsync(TableMetadata metadata) =>
        (await new TableScan(metadata, Resolver).PlanFilesAsync()).Tasks.Count;

    /// <summary>Every Parquet file under the table's data directory that no snapshot lists: what a failed rewrite
    /// would leave behind.</summary>
    private async Task<List<string>> UnreferencedDataFilesAsync()
    {
        var md = await MetadataAsync();
        var referenced = new HashSet<string>(StringComparer.Ordinal);
        foreach (var snapshot in md.Snapshots)
        {
            var plan = await new TableScan(md, Resolver).UseSnapshot(snapshot.SnapshotId).PlanFilesAsync();
            foreach (var task in plan.Tasks)
            {
                referenced.Add(Path.GetFileName(task.File.FilePath));
                foreach (var d in task.Deletes)
                    referenced.Add(Path.GetFileName(d.File.FilePath));
            }
        }
        return Directory.EnumerateFiles(_warehouse, "*.parquet", SearchOption.AllDirectories)
            .Select(Path.GetFileName).Where(n => !referenced.Contains(n!)).Select(n => n!).ToList();
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task SmallFilesBecomeOne_WithTheSameRowsAndLineage(int formatVersion)
    {
        await CreateAsync(formatVersion, files: 6);
        var before = await MetadataAsync();
        var rows = await RowsAsync(before);

        var result = await new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(6, result.RewrittenDataFilesCount);
        Assert.Equal(1, result.AddedDataFilesCount);
        Assert.Single(result.SnapshotIds);
        Assert.Equal(1, await DataFileCountAsync(after));
        var snapshot = after.Snapshots.Single(s => s.SnapshotId == after.CurrentSnapshotId);
        Assert.Equal("replace", snapshot.Summary!["operation"]);
        // The rows, and in v3 each row's _row_id and _last_updated_sequence_number, as before.
        Assert.Equal(rows, await RowsAsync(after));
        if (formatVersion >= 3)
            Assert.All(rows, r => Assert.Contains("[", r));

        // The snapshot before still reads its six files.
        Assert.Equal(6, await DataFileCountAsync(after with { CurrentSnapshotId = before.CurrentSnapshotId }));
        Assert.Equal(rows, await RowsAsync(TimeTravelTo(after, before.CurrentSnapshotId!.Value)));
    }

    private static TableMetadata TimeTravelTo(TableMetadata metadata, long snapshotId)
    {
        var refs = metadata.Refs.ToDictionary(r => r.Key, r => r.Value, StringComparer.Ordinal);
        refs[SnapshotRefs.MainBranch] = refs[SnapshotRefs.MainBranch] with { SnapshotId = snapshotId };
        return metadata with { CurrentSnapshotId = snapshotId, Refs = refs };
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task DeletedRowsAreDropped_AndDeletionVectorsGoWithTheirFiles(int formatVersion)
    {
        var table = await CreateAsync(formatVersion, files: 5);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 2L), RowDeleteMode.DeletionVector, retry: Retry);
        var rows = await RowsAsync(await MetadataAsync());
        Assert.Equal(9, rows.Count);

        var result = await new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var plan = await new TableScan(after, Resolver).PlanFilesAsync();
        Assert.Empty(plan.Tasks.Single().Deletes);
        var summary = after.Snapshots.Single(s => s.SnapshotId == after.CurrentSnapshotId).Summary!;
        // v3: the DV is removed with its data file. v2: the position-delete file stays, as in Java, though it applies
        // to no file now.
        Assert.Equal(formatVersion >= 3 ? 1 : 0, result.RemovedDeleteFilesCount);
        Assert.Equal(formatVersion >= 3 ? "0" : "1", summary["total-delete-files"]);
    }

    [Fact]
    public async Task NothingToRewrite_CommitsNothing()
    {
        await CreateAsync(2, files: 3);
        var before = await MetadataAsync();

        var result = await new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id);

        Assert.Empty(result.SnapshotIds);
        Assert.Equal(0, result.RewrittenDataFilesCount);
        Assert.Equal(before.Snapshots.Count, (await MetadataAsync()).Snapshots.Count);
    }

    [Fact]
    public async Task AnEmptyTable_HasNothingToPlan()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned);
        var plan = await new RewriteDataFiles(Resolver).RewriteAll().PlanAsync(_catalog, _id);
        Assert.Null(plan.StartingSnapshotId);
        Assert.Empty(plan.Groups);
    }

    [Fact]
    public async Task AMissingBranch_IsRefused()
    {
        await CreateAsync(2, files: 1);
        var e = await Assert.ThrowsAsync<ArgumentException>(
            () => new RewriteDataFiles(Resolver).ToBranch("nope").PlanAsync(_catalog, _id));
        Assert.Equal("Cannot rewrite data files for branch nope: branch does not exist", e.Message);
    }

    [Fact]
    public async Task ABranch_IsCompactedAlone()
    {
        await CreateAsync(3, files: 5);
        var md = await MetadataAsync();
        long main = md.CurrentSnapshotId!.Value;
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id), SnapshotRefs.SetBranch(md, "b", main));

        var result = await new RewriteDataFiles(Resolver).ToBranch("b").ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(main, after.CurrentSnapshotId);
        Assert.Equal(result.SnapshotIds.Single(), after.Refs["b"].SnapshotId);
        Assert.Equal(5, await DataFileCountAsync(after));
        Assert.Single((await new TableScan(after, Resolver).UseRef("b").PlanFilesAsync()).Tasks);
    }

    /// <summary>
    /// Files written unpartitioned under the default spec (1) are compacted into the older spec 0, partitioned by p:
    /// each new file is committed under spec 0 with the partition of the rows it holds, one per value of p.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AnOlderOutputSpec_PartitionsTheFilesItWrites(int formatVersion)
    {
        var table = await CreateAsync(formatVersion, files: 0, partitions: 3);
        var loaded = await _catalog.LoadTableAsync(_id);
        var md = loaded.Metadata;
        await _catalog.CommitTableAsync(loaded, md with
        {
            PartitionSpecs = [.. md.PartitionSpecs, new PartitionSpec(1, [])],
            DefaultSpecId = 1,
        });
        for (int i = 1; i <= 6; i++)
            await table.AppendAsync([RowLevelRows.Batch([(2 * i - 1, $"v{2 * i - 1}", i % 3), (2 * i, $"v{2 * i}", (i + 1) % 3)])]);
        var before = await MetadataAsync();
        var rows = await RowsAsync(before);
        Assert.All((await new TableScan(before, Resolver).PlanFilesAsync()).Tasks, t => Assert.Equal(1, t.File.SpecId));

        var result = await new RewriteDataFiles(Resolver).OutputSpecId(0).ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var tasks = (await new TableScan(after, Resolver).PlanFilesAsync()).Tasks;
        Assert.Equal(3, tasks.Count);
        Assert.All(tasks, t => Assert.Equal(0, t.File.SpecId));
        Assert.Equal([0, 1, 2], tasks.Select(t => Convert.ToInt32(t.File.Partition!.Values.Single().Value)).OrderBy(p => p));
        // Each file holds only the rows of its partition.
        var reader = new IcebergTableReader(after, Resolver);
        var schema = after.Schemas.Single(x => x.SchemaId == after.CurrentSchemaId);
        foreach (var task in tasks)
        {
            int partition = Convert.ToInt32(task.File.Partition!.Values.Single().Value);
            int count = 0;
            await foreach (var batch in reader.ReadAsync(task, schema, default))
            {
                using (batch)
                {
                    var p = (Apache.Arrow.Int32Array)batch.Column("p");
                    for (int i = 0; i < p.Length; i++)
                        Assert.Equal(partition, p.GetValue(i));
                    count += batch.Length;
                }
            }
            Assert.Equal(task.File.RecordCount, count);
        }
    }

    [Fact]
    public async Task ATag_IsRefusedBeforeAnythingIsWritten()
    {
        await CreateAsync(2, files: 5);
        var md = await MetadataAsync();
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id),
            SnapshotRefs.SetTag(md, "t", md.CurrentSnapshotId!.Value));
        bool wrote = false;
        var rewrite = new RewriteDataFiles(Resolver);
        rewrite.AfterGroupWritten = (_, _) => { wrote = true; return Task.CompletedTask; };

        var e = await Assert.ThrowsAsync<ArgumentException>(() => rewrite.ToBranch("t").ExecuteAsync(_catalog, _id));

        Assert.Equal("Cannot commit to 't': it is a tag, not a branch.", e.Message);
        Assert.False(wrote);
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACommitRefusedAsItIsBuilt_DeletesTheFilesWritten(bool partialProgress)
    {
        await CreateAsync(2, files: 10, partitions: 2);
        var rewrite = new RewriteDataFiles(Resolver).SnapshotProperty("operation", "x");
        if (partialProgress)
            rewrite.PartialProgress(maxCommits: 2, maxFailedCommits: 2);

        if (partialProgress)
            Assert.Equal(2, (await rewrite.ExecuteAsync(_catalog, _id)).RewriteFailures.Count);
        else
            await Assert.ThrowsAnyAsync<ArgumentException>(() => rewrite.ExecuteAsync(_catalog, _id));

        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    /// <summary>
    /// Metadata that understates each file's rows (one where the Parquet holds two): the compaction writes more rows
    /// than the files it replaces claim, which the commit's REPLACE check refuses, as Java's does. The files written
    /// are deleted, and nothing is committed.
    /// </summary>
    [Fact]
    public async Task MoreRowsThanTheReplacedFilesClaim_AreRefused_AndTheFilesWrittenDeleted()
    {
        await CreateAsync(2, files: 5);
        var md = await MetadataAsync();
        var understated = new RewriteFiles(Resolver);
        foreach (var task in (await new TableScan(md, Resolver).PlanFilesAsync()).Tasks)
            understated.DeleteFile(task.File).AddFile(task.File with { RecordCount = 1 });
        await understated.CommitAsync(_catalog, _id);
        long snapshots = (await MetadataAsync()).Snapshots.Count;

        var e = await Assert.ThrowsAsync<InvalidOperationException>(
            () => new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id));

        Assert.Equal("Invalid REPLACE operation: 10 added records > 5 replaced records", e.Message);
        Assert.Equal(snapshots, (await MetadataAsync()).Snapshots.Count);
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Fact]
    public async Task PartialProgress_Canceled_DeletesTheGroupsNotYetCommitted()
    {
        // Four groups, two per commit: the first is written and waits for its batch when the second cancels the run.
        await CreateAsync(3, files: 20, partitions: 4);
        var before = await MetadataAsync();
        using var cts = new CancellationTokenSource();
        int written = 0;
        var rewrite = new RewriteDataFiles(Resolver).PartialProgress(maxCommits: 2);
        rewrite.AfterGroupWritten = (_, _) =>
        {
            if (++written == 2)
                cts.Cancel();
            cts.Token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => rewrite.ExecuteAsync(_catalog, _id, cancellationToken: cts.Token));

        Assert.Equal(before.Snapshots.Count, (await MetadataAsync()).Snapshots.Count);
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ARowDeletedMeanwhileInAnInputFile_RefusesTheCommit_AndItsFilesAreDeleted(int formatVersion)
    {
        await CreateAsync(formatVersion, files: 5);
        var racing = new SnapshotProducerTests.RacingCatalog(_catalog, async inner =>
            await new IcebergTable(inner, _id, Resolver).DeleteAsync(
                IcebergExpressions.Equal("id", 3L), RowDeleteMode.DeletionVector, retry: Retry));

        var e = await Assert.ThrowsAsync<CommitValidationException>(
            () => new RewriteDataFiles(Resolver).ExecuteAsync(racing, _id, Retry));

        Assert.StartsWith("Cannot commit, found new position delete for replaced data file: ", e.Message);
        Assert.Empty(await UnreferencedDataFilesAsync());
        Assert.Equal(5, await DataFileCountAsync(await MetadataAsync()));
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AnAppendMeanwhile_DoesNotConflict(int formatVersion)
    {
        await CreateAsync(formatVersion, files: 5);
        var racing = new SnapshotProducerTests.RacingCatalog(_catalog, async inner =>
            await new IcebergTable(inner, _id, Resolver).AppendAsync([RowLevelRows.Batch([(99, "new", null)])]));

        var result = await new RewriteDataFiles(Resolver).ExecuteAsync(racing, _id, Retry);

        var after = result.Table.Metadata;
        Assert.Equal(2, await DataFileCountAsync(after));
        Assert.Equal(11, (await RowsAsync(after)).Count);
    }

    [Fact]
    public async Task WithoutPartialProgress_AFailedGroupFailsTheRun_AndNothingIsLeft()
    {
        await CreateAsync(2, files: 15, partitions: 3);
        var before = await MetadataAsync();
        var rewrite = new RewriteDataFiles(Resolver).MaxConcurrentFileGroupRewrites(2);
        rewrite.AfterGroupWritten = (group, _) => (int)group.Info.Partition.Values[0].Value! == 1
            ? throw new IOException("boom")
            : Task.CompletedTask;

        var e = await Assert.ThrowsAsync<IOException>(() => rewrite.ExecuteAsync(_catalog, _id));

        Assert.Equal("boom", e.Message);
        Assert.Equal(before.Snapshots.Count, (await MetadataAsync()).Snapshots.Count);
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Fact]
    public async Task PartialProgress_CommitsInBatches_AndReportsAFailedGroup()
    {
        await CreateAsync(3, files: 20, partitions: 4);
        var rows = await RowsAsync(await MetadataAsync());
        var rewrite = new RewriteDataFiles(Resolver).PartialProgress(maxCommits: 2);
        rewrite.AfterGroupWritten = (group, _) => (int)group.Info.Partition.Values[0].Value! == 2
            ? throw new IOException("boom")
            : Task.CompletedTask;

        var result = await rewrite.ExecuteAsync(_catalog, _id);

        // Four groups, two per commit: the first two written are committed together, then the third alone.
        Assert.Equal(3, result.RewriteResults.Count);
        Assert.Equal(2, result.SnapshotIds.Count);
        var failure = Assert.Single(result.RewriteFailures);
        Assert.Equal(5, failure.DataFilesCount);
        Assert.Equal(5, result.FailedDataFilesCount);
        Assert.IsType<IOException>(failure.Error);
        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        Assert.Equal(3 + 5, await DataFileCountAsync(after));
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Fact]
    public async Task PartialProgress_AFailedCommitIsReported_UntilThereAreTooMany()
    {
        await CreateAsync(3, files: 10, partitions: 2);
        // The first commit races a delete of a row of file 1, in partition 1: the batch holding that partition fails,
        // whether it is the one that raced or the one after it (which validates from the planned snapshot).
        var racing = new SnapshotProducerTests.RacingCatalog(_catalog, async inner =>
            await new IcebergTable(inner, _id, Resolver).DeleteAsync(
                IcebergExpressions.Equal("id", 2L), RowDeleteMode.DeletionVector, retry: Retry));

        var result = await new RewriteDataFiles(Resolver).PartialProgress(maxCommits: 2)
            .ExecuteAsync(racing, _id, Retry);

        Assert.Single(result.SnapshotIds);
        Assert.Single(result.RewriteResults);
        var failure = Assert.Single(result.RewriteFailures);
        Assert.IsType<CommitValidationException>(failure.Error);
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Fact]
    public async Task PartialProgress_MoreFailedCommitsThanAllowed_Throws()
    {
        await CreateAsync(3, files: 10, partitions: 2);
        var racing = new SnapshotProducerTests.RacingCatalog(_catalog, async inner =>
            await new IcebergTable(inner, _id, Resolver).DeleteAsync(
                IcebergExpressions.Equal("id", 2L), RowDeleteMode.DeletionVector, retry: Retry));

        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => new RewriteDataFiles(Resolver)
            .PartialProgress(maxCommits: 2, maxFailedCommits: 0).ExecuteAsync(racing, _id, Retry));

        Assert.StartsWith(
            "partial-progress.enabled is true but 1 rewrite commits failed. This is more than the maximum allowed failures of 0.",
            e.Message);
        Assert.IsType<CommitValidationException>(Assert.Single(((AggregateException)e.InnerException!).InnerExceptions));
    }

    [Fact]
    public async Task ConcurrentGroups_AllCommit()
    {
        await CreateAsync(3, files: 25, partitions: 5);
        var rows = await RowsAsync(await MetadataAsync());

        var result = await new RewriteDataFiles(Resolver).MaxConcurrentFileGroupRewrites(3).ExecuteAsync(_catalog, _id);

        Assert.Equal(5, result.RewriteResults.Count);
        Assert.Equal(Enumerable.Range(1, 5), result.RewriteResults.Select(r => r.Info.GlobalIndex));
        Assert.Equal(rows, await RowsAsync(result.Table.Metadata));
        Assert.Equal(5, await DataFileCountAsync(result.Table.Metadata));
    }

    [Fact]
    public async Task OptionsAreCheckedAsJavaChecksThem()
    {
        await CreateAsync(2, files: 1);
        async Task<string> Refused(RewriteDataFiles r) => (await Assert.ThrowsAsync<ArgumentException>(() => r.PlanAsync(_catalog, _id))).Message;

        Assert.Equal("Cannot set max-concurrent-file-group-rewrites to 0, the value must be positive.",
            await Refused(new RewriteDataFiles(Resolver).MaxConcurrentFileGroupRewrites(0)));
        Assert.Equal("Cannot set partial-progress.max-commits to 0, the value must be positive when partial-progress.enabled is true",
            await Refused(new RewriteDataFiles(Resolver).PartialProgress(maxCommits: 0)));
    }

    // ── Sort (#1163 PR 2) ──

    /// <summary>The table's order in these tests: v descending, nulls last. v is "v{id}", so ids come out in string
    /// order of their text, reversed (v9, v8, ..., v10, v1).</summary>
    private static readonly SortOrder ByVDescending =
        new(1, [new SortField(2, Transform.Identity, SortDirection.Desc, NullOrder.NullsLast)]);

    /// <summary>Each live data file's rows in file order, files ordered by their first row's place in
    /// <paramref name="key"/>'s order.</summary>
    private async Task<List<(DataFile File, List<(long Id, string V, int? P)> Rows)>> FilesAsync(TableMetadata md)
    {
        var plan = await new TableScan(md, Resolver).PlanFilesAsync();
        var schema = md.Schemas.Single(s => s.SchemaId == md.CurrentSchemaId);
        bool withP = schema.Fields.Any(f => f.Name == "p");
        var reader = new IcebergTableReader(md, Resolver);
        var files = new List<(DataFile, List<(long, string, int?)>)>();
        foreach (var task in plan.Tasks)
        {
            var rows = new List<(long, string, int?)>();
            await foreach (var batch in reader.ReadAsync(task, schema))
            {
                using (batch)
                {
                    var ids = (Apache.Arrow.Int64Array)batch.Column("id");
                    var vs = (Apache.Arrow.StringArray)batch.Column("v");
                    var ps = withP ? (Apache.Arrow.Int32Array)batch.Column("p") : null;
                    for (int i = 0; i < batch.Length; i++)
                        rows.Add((ids.GetValue(i)!.Value, vs.GetString(i), ps?.GetValue(i)));
                }
            }
            files.Add((task.File, rows));
        }
        return files;
    }

    /// <summary>Rows sorted within each file and across files: ordered by <paramref name="compare"/>, the files fall
    /// one after another, the last row of each no later than the first of the next.</summary>
    private static void AssertSortedAcrossFiles<T>(
        List<(DataFile File, List<T> Rows)> files, Comparison<T> compare)
    {
        foreach (var (_, rows) in files)
        {
            for (int i = 1; i < rows.Count; i++)
                Assert.True(compare(rows[i - 1], rows[i]) <= 0, $"{rows[i - 1]} then {rows[i]}");
        }
        var ordered = files.Where(f => f.Rows.Count > 0).OrderBy(f => f.Rows[0], Comparer<T>.Create(compare)).ToList();
        for (int i = 1; i < ordered.Count; i++)
            Assert.True(compare(ordered[i - 1].Rows[^1], ordered[i].Rows[0]) <= 0,
                $"file {i - 1} ends at {ordered[i - 1].Rows[^1]}, file {i} starts at {ordered[i].Rows[0]}");
    }

    private static int VDescending((long Id, string V, int? P) a, (long Id, string V, int? P) b) =>
        -string.CompareOrdinal(a.V, b.V);

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Sort_WritesTheExpectedFiles_SortedWithinAndAcross_WithTheSameRowsAndLineage(int formatVersion)
    {
        await CreateAsync(formatVersion, files: 12, sortOrder: ByVDescending);
        var before = await MetadataAsync();
        var rows = await RowsAsync(before);
        // A target a third of the input: Java's planner expects three files.
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().Sort().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        var rewrite = new RewriteDataFiles(Resolver).RewriteAll().Sort().TargetFileSizeBytes(input / 3 + 1);
        var plan = await rewrite.PlanAsync(_catalog, _id);
        Assert.Equal(3, plan.Groups.Single().ExpectedOutputFiles);

        var result = await rewrite.ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(12, result.RewrittenDataFilesCount);
        Assert.Equal(3, result.AddedDataFilesCount);
        Assert.Equal("replace", after.Snapshots.Single(s => s.SnapshotId == after.CurrentSnapshotId).Summary!["operation"]);
        // The same rows, and in v3 the same _row_id and _last_updated_sequence_number.
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        // Equal shares of the 24 rows, each file sorted, the files in ascending ranges.
        Assert.All(files, f => Assert.Equal(8, f.Rows.Count));
        AssertSortedAcrossFiles(files, VDescending);
        // Each file records the table's sort order, which the rewrite sorted by.
        Assert.All(files, f => Assert.Equal(after.DefaultSortOrderId, f.File.SortOrderId));
        Assert.Equal(1, after.DefaultSortOrderId);

        // The snapshot before still reads as before.
        Assert.Equal(rows, await RowsAsync(TimeTravelTo(after, before.CurrentSnapshotId!.Value)));
    }

    [Fact]
    public async Task Sort_ByAnOrderTheTableDoesNotHave_RecordsUnsorted()
    {
        await CreateAsync(2, files: 6, sortOrder: ByVDescending);
        var byId = new SortOrder(0, [new SortField(1, Transform.Identity, SortDirection.Desc, NullOrder.NullsFirst)]);

        var result = await new RewriteDataFiles(Resolver).Sort(byId).ExecuteAsync(_catalog, _id);

        var files = await FilesAsync(result.Table.Metadata);
        var file = Assert.Single(files);
        Assert.Equal(Enumerable.Range(1, 12).Reverse().Select(i => (long)i), file.Rows.Select(r => r.Id));
        // Java's findTableSortOrder finds no table order with these fields: the files say unsorted, 0.
        Assert.Equal(0, file.File.SortOrderId);
    }

    [Fact]
    public async Task Sort_ByAnOrderEqualToATableOrder_RecordsItsId()
    {
        await CreateAsync(2, files: 6, sortOrder: ByVDescending);
        // The same fields under another id: the table's order is found by its fields.
        var same = ByVDescending with { OrderId = 42 };

        var result = await new RewriteDataFiles(Resolver).Sort(same).ExecuteAsync(_catalog, _id);

        Assert.All(await FilesAsync(result.Table.Metadata), f => Assert.Equal(1, f.File.SortOrderId));
    }

    [Fact]
    public async Task Sort_IsRefusedAsJavaRefusesIt()
    {
        await CreateAsync(2, files: 6);
        var unsorted = await Assert.ThrowsAsync<ArgumentException>(
            () => new RewriteDataFiles(Resolver).Sort().PlanAsync(_catalog, _id));
        Assert.Equal("Cannot sort data without a valid sort order, table 'db.t' is unsorted and no sort order is provided",
            unsorted.Message);

        Assert.Equal("Cannot sort data without a valid sort order, the provided sort order is null or empty",
            Assert.Throws<ArgumentException>(() => new RewriteDataFiles(Resolver).Sort(SortOrder.Unsorted)).Message);
        Assert.Equal("Cannot sort data without a valid sort order, the provided sort order is null or empty",
            Assert.Throws<ArgumentException>(() => new RewriteDataFiles(Resolver).Sort(null!)).Message);
        Assert.Equal("Cannot set rewrite mode, it has already been set to SORT",
            Assert.Throws<ArgumentException>(() => new RewriteDataFiles(Resolver).Sort().Sort(ByVDescending)).Message);

        // A field this library cannot sort by is refused before anything is written.
        var missing = new SortOrder(0, [new SortField(99, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)]);
        await Assert.ThrowsAsync<ArgumentException>(() => new RewriteDataFiles(Resolver).Sort(missing).ExecuteAsync(_catalog, _id));
        var unknown = new SortOrder(0, [new SortField(1, new UnknownTransform("zorder"), SortDirection.Asc, NullOrder.NullsFirst)]);
        Assert.Equal("Unknown transform zorder is not supported",
            (await Assert.ThrowsAsync<NotSupportedException>(() => new RewriteDataFiles(Resolver).Sort(unknown).PlanAsync(_catalog, _id))).Message);
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Sort_ThatSpills_WritesTheSameFiles_AndLeavesNoSpillBehind(int formatVersion)
    {
        await CreateAsync(formatVersion, files: 12, sortOrder: ByVDescending);
        var rows = await RowsAsync(await MetadataAsync());
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().Sort().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        string spill = Path.Combine(_warehouse, "spill");
        Directory.CreateDirectory(spill);

        // A one-byte buffer: every batch read is sorted and spilled as a run of its own, and the runs merged.
        var result = await new RewriteDataFiles(Resolver).RewriteAll().Sort().TargetFileSizeBytes(input / 3 + 1)
            .SortBufferBytes(1).SpillDirectory(spill).ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        Assert.All(files, f => Assert.Equal(8, f.Rows.Count));
        AssertSortedAcrossFiles(files, VDescending);
        Assert.Empty(Directory.EnumerateFileSystemEntries(spill));
    }

    [Fact]
    public async Task Sort_NeverSplitsAKeyAcrossFiles()
    {
        await CreateAsync(2, files: 12);
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        // truncate(1) of every v is "v": one key, so the three files expected become one, as Spark's range
        // partitioning never splits a key.
        var byFirstLetter = new SortOrder(0, [new SortField(2, new TruncateTransform(1), SortDirection.Asc, NullOrder.NullsFirst)]);

        var result = await new RewriteDataFiles(Resolver).RewriteAll().Sort(byFirstLetter).TargetFileSizeBytes(input / 3 + 1)
            .ExecuteAsync(_catalog, _id);

        var file = Assert.Single(await FilesAsync(result.Table.Metadata));
        // Ties keep the order the rows were read in.
        Assert.Equal(24, file.Rows.Count);
    }

    /// <summary>
    /// The sorted rows are cut into as many files as the group expects, where Spark's range partitioning cuts them
    /// when it samples every row (<c>RangePartitioner.determineBounds</c>): file <c>i</c> ends at row
    /// <c>ceil(i * rows / files)</c>, the target summed in doubles. Equal row counts rounded up would make fewer
    /// files: 24 rows in 10 files of 3 rows make 8.
    /// </summary>
    [Theory]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(10)]
    public async Task Sort_WritesTheFilesExpected_CutAsSparksRangePartitioning(int expected)
    {
        await CreateAsync(2, files: 12);
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        var byId = new SortOrder(0, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)]);
        var rewrite = new RewriteDataFiles(Resolver).RewriteAll().Sort(byId).TargetFileSizeBytes(input / expected + 1);
        Assert.Equal(expected, (await rewrite.PlanAsync(_catalog, _id)).Groups.Single().ExpectedOutputFiles);

        var result = await rewrite.ExecuteAsync(_catalog, _id);

        var sizes = new List<int>();
        double step = 24.0 / expected, target = step;
        int last = 0;
        for (int count = 1; count <= 24 && sizes.Count < expected - 1; count++)
        {
            if (count >= target)
            {
                sizes.Add(count - last);
                last = count;
                target += step;
            }
        }
        sizes.Add(24 - last);
        var files = (await FilesAsync(result.Table.Metadata)).OrderBy(f => f.Rows[0].Id).ToList();
        Assert.Equal(sizes, files.Select(f => f.Rows.Count));
        Assert.Equal(Enumerable.Range(1, 24).Select(i => (long)i), files.SelectMany(f => f.Rows.Select(r => r.Id)));
    }

    /// <summary>
    /// With ties, the cuts are still Spark's: <c>determineBounds</c> counts every row, the rows of a run of equal keys
    /// a cut waited for included, and <c>getPartition</c> puts a key equal to a bound before it. truncate(2) of v
    /// makes runs of 11 ("v1": v1, v10-v19) and 6 ("v2": v2, v20-v24) rows, then single rows ("v3" to "v9").
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task Sort_WithTies_CutsAsSparksRangePartitioning(int expected)
    {
        await CreateAsync(2, files: 12);
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        var byPrefix = new SortOrder(0, [new SortField(2, new TruncateTransform(2), SortDirection.Asc, NullOrder.NullsFirst)]);
        var rewrite = new RewriteDataFiles(Resolver).RewriteAll().Sort(byPrefix).TargetFileSizeBytes(input / expected + 1);
        Assert.Equal(expected, (await rewrite.PlanAsync(_catalog, _id)).Groups.Single().ExpectedOutputFiles);

        var result = await rewrite.ExecuteAsync(_catalog, _id);

        var sizes = SparkCutSizes(Enumerable.Range(1, 24).Select(i => $"v{i}".Substring(0, 2)).ToList(), expected);
        var files = (await FilesAsync(result.Table.Metadata)).OrderBy(f => f.Rows[0].V.Substring(0, 2), StringComparer.Ordinal).ToList();
        Assert.Equal(sizes, files.Select(f => f.Rows.Count));
    }

    /// <summary>
    /// The rows of each file Spark writes when it range-partitions <paramref name="keys"/> into
    /// <paramref name="expected"/> partitions, sampling every row: bounds where the count reaches the target at a key
    /// past the last bound, then each key in the first partition whose bound it does not exceed.
    /// </summary>
    private static List<int> SparkCutSizes(List<string> keys, int expected)
    {
        var sorted = keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
        var bounds = new List<string>();
        double step = (double)sorted.Count / expected, target = step;
        for (int i = 0; i < sorted.Count && bounds.Count < expected - 1; i++)
        {
            if (i + 1 >= target && (bounds.Count == 0 || string.CompareOrdinal(sorted[i], bounds[^1]) > 0))
            {
                bounds.Add(sorted[i]);
                target += step;
            }
        }
        return sorted.GroupBy(k => bounds.FindIndex(b => string.CompareOrdinal(k, b) <= 0) is int j and >= 0 ? j : bounds.Count)
            .OrderBy(g => g.Key).Select(g => g.Count()).ToList();
    }

    /// <summary>
    /// Java refuses to sort an unsorted table without an order as <c>sort()</c> is called, so before it looks for a
    /// snapshot or checks an option. A table with no snapshot sorted by an order given plans nothing.
    /// </summary>
    [Fact]
    public async Task Sort_OfATableWithNoSnapshot_IsRefused_UnlessGivenAnOrder()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: false), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(2));
        const string unsorted = "Cannot sort data without a valid sort order, table 'db.t' is unsorted and no sort order is provided";

        Assert.Equal(unsorted, (await Assert.ThrowsAsync<ArgumentException>(
            () => new RewriteDataFiles(Resolver).Sort().PlanAsync(_catalog, _id))).Message);
        Assert.Equal(unsorted, (await Assert.ThrowsAsync<ArgumentException>(
            () => new RewriteDataFiles(Resolver).Sort().CompressionFactor(0).ExecuteAsync(_catalog, _id))).Message);
        Assert.Empty((await new RewriteDataFiles(Resolver).Sort(ByVDescending).PlanAsync(_catalog, _id)).Groups);
    }

    [Fact]
    public async Task Sort_AppliesDeletes_AndDropsTheDeletionVectors()
    {
        var table = await CreateAsync(3, files: 6, sortOrder: ByVDescending);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 2L), RowDeleteMode.DeletionVector, retry: Retry);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 7L), RowDeleteMode.DeletionVector, retry: Retry);
        var rows = await RowsAsync(await MetadataAsync());
        Assert.Equal(10, rows.Count);

        var result = await new RewriteDataFiles(Resolver).Sort().ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(2, result.RemovedDeleteFilesCount);
        Assert.Equal(rows, await RowsAsync(after));
        var plan = await new TableScan(after, Resolver).PlanFilesAsync();
        Assert.All(plan.Tasks, t => Assert.Empty(t.Deletes));
        AssertSortedAcrossFiles(await FilesAsync(after), VDescending);
    }

    [Fact]
    public async Task Sort_OfAnOlderSpecsFiles_ClustersThemByTheNewPartition()
    {
        // Unpartitioned files with a p column, then a spec partitioned by p: the older files make one group, whose
        // first file's spec is not the output spec, so Java puts p first in the order and the files split by p.
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        var byIdDescending = new SortOrder(1, [new SortField(1, Transform.Identity, SortDirection.Desc, NullOrder.NullsFirst)]);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: true), PartitionSpec.Unpartitioned, byIdDescending,
            properties: TestCatalogs.FormatVersion(2));
        var table = new IcebergTable(_catalog, _id, Resolver);
        for (int i = 1; i <= 6; i++)
            await table.AppendAsync([RowLevelRows.Batch([(2 * i - 1, $"v{2 * i - 1}", i % 3), (2 * i, $"v{2 * i}", (i + 1) % 3)])]);
        var md = await MetadataAsync();
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id), new PartitionSpecUpdate(md).AddField("p").Apply());
        var rows = await RowsAsync(await MetadataAsync());

        var result = await new RewriteDataFiles(Resolver).Sort().ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        foreach (var (file, fileRows) in files)
        {
            Assert.Equal(after.DefaultSpecId, file.SpecId);
            var p = Assert.Single(fileRows.Select(r => r.P).Distinct());
            Assert.Equal(p, (int?)file.Partition!.Values[0].Value);
            Assert.Equal(fileRows.OrderByDescending(r => r.Id), fileRows);
            Assert.Equal(1, file.SortOrderId);
        }
    }

    [Fact]
    public async Task Sort_OfAPartitionedTable_SortsEachPartitionsGroup()
    {
        await CreateAsync(3, files: 15, partitions: 3, sortOrder: ByVDescending);
        var rows = await RowsAsync(await MetadataAsync());

        var result = await new RewriteDataFiles(Resolver).Sort().ExecuteAsync(_catalog, _id);

        Assert.Equal(3, result.RewriteResults.Count);
        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        foreach (var (file, fileRows) in files)
        {
            Assert.Single(fileRows.Select(r => r.P).Distinct());
            Assert.Equal(fileRows.OrderBy(r => r, Comparer<(long, string, int?)>.Create(VDescending)), fileRows);
            Assert.Equal(1, file.SortOrderId);
        }
    }

    [Fact]
    public async Task CompressionFactor_ScalesTheFilesASortExpects()
    {
        await CreateAsync(2, files: 12, sortOrder: ByVDescending);
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().Sort().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;

        var plan = await new RewriteDataFiles(Resolver).RewriteAll().Sort().TargetFileSizeBytes(input / 3 + 1)
            .CompressionFactor(2).PlanAsync(_catalog, _id);

        Assert.Equal(6, plan.Groups.Single().ExpectedOutputFiles);
        var result = await new RewriteDataFiles(Resolver).RewriteAll().Sort().TargetFileSizeBytes(input / 3 + 1)
            .CompressionFactor(2).ExecuteAsync(_catalog, _id);
        var files = await FilesAsync(result.Table.Metadata);
        Assert.Equal(6, files.Count);
        Assert.All(files, f => Assert.Equal(4, f.Rows.Count));
        AssertSortedAcrossFiles(files, VDescending);
    }

    // ── Z-order ──

    /// <summary>A row's z-value over (id, v), as Java's z-order computes it: id's 8 ordered bytes and
    /// <paramref name="varLength"/> bytes of v, interleaved.</summary>
    private static byte[] ZValueOf((long Id, string V, int? P) row, int varLength = ZOrder.DefaultVarLengthContribution)
    {
        var id = new byte[ZOrder.PrimitiveBytes];
        ZOrder.WholeNumber(row.Id, id, 0);
        var v = new byte[varLength];
        ZOrder.Utf8Prefix(System.Text.Encoding.UTF8.GetBytes(row.V), v);
        var z = new byte[id.Length + v.Length];
        ZOrder.Interleave([id, v], z);
        return z;
    }

    private static int ByZValue((long Id, string V, int? P) a, (long Id, string V, int? P) b) =>
        ZValueOf(a).AsSpan().SequenceCompareTo(ZValueOf(b));

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ZOrder_WritesTheExpectedFiles_InZOrderWithinAndAcross_WithTheSameRowsAndLineage(int formatVersion)
    {
        await CreateAsync(formatVersion, files: 12, sortOrder: ByVDescending);
        var before = await MetadataAsync();
        var rows = await RowsAsync(before);
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().ZOrder("id", "v").PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        var rewrite = new RewriteDataFiles(Resolver).RewriteAll().ZOrder("id", "v").TargetFileSizeBytes(input / 3 + 1);
        Assert.Equal(3, (await rewrite.PlanAsync(_catalog, _id)).Groups.Single().ExpectedOutputFiles);

        var result = await rewrite.ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(12, result.RewrittenDataFilesCount);
        Assert.Equal(3, result.AddedDataFilesCount);
        Assert.Equal("replace", after.Snapshots.Single(s => s.SnapshotId == after.CurrentSnapshotId).Summary!["operation"]);
        // The same rows, and in v3 the same _row_id and _last_updated_sequence_number.
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        Assert.All(files, f => Assert.Equal(8, f.Rows.Count));
        AssertSortedAcrossFiles(files, ByZValue);
        // Not the id order: the z-value interleaves v's bits with id's.
        Assert.NotEqual(Enumerable.Range(1, 24).Select(i => (long)i),
            files.OrderBy(f => f.Rows[0], Comparer<(long, string, int?)>.Create(ByZValue)).SelectMany(f => f.Rows.Select(r => r.Id)));
        // Java's z-order sorts by its z-value column, which no table order names: the files record order 0, though
        // the table is sorted by another.
        Assert.All(files, f => Assert.Equal(0, f.File.SortOrderId));
        Assert.Equal(1, after.DefaultSortOrderId);

        Assert.Equal(rows, await RowsAsync(TimeTravelTo(after, before.CurrentSnapshotId!.Value)));
    }

    /// <summary>
    /// Runs of equal z-values that a cut falls in are not split: the cuts are Spark's range partitioning's, as for a
    /// sort. One column's z-value is its ordered bytes, so z-ordering v by two bytes cuts where sorting by
    /// truncate(2) does: runs of 11 ("v1", "v10"-"v19") and 6 ("v2", "v20"-"v24") rows, then single rows. Ties keep the
    /// order the rows were read in.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task ZOrder_RunsOfEqualZValuesThatCrossACut_StayInOneFile(int expected)
    {
        await CreateAsync(2, files: 12);
        var read = await ReadOrderAsync();
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        var rewrite = new RewriteDataFiles(Resolver).RewriteAll().ZOrder("v").VarLengthContribution(2)
            .TargetFileSizeBytes(input / expected + 1);
        Assert.Equal(expected, (await rewrite.PlanAsync(_catalog, _id)).Groups.Single().ExpectedOutputFiles);

        var result = await rewrite.ExecuteAsync(_catalog, _id);

        var files = (await FilesAsync(result.Table.Metadata)).OrderBy(f => f.Rows[0].V.Substring(0, 2), StringComparer.Ordinal).ToList();
        Assert.Equal(SparkCutSizes(Enumerable.Range(1, 24).Select(i => $"v{i}".Substring(0, 2)).ToList(), expected),
            files.Select(f => f.Rows.Count));
        foreach (var (_, fileRows) in files)
        {
            // In z-value order, and within a run of one z-value in the order read.
            Assert.Equal(fileRows.OrderBy(r => r.V.Substring(0, 2), StringComparer.Ordinal).ThenBy(r => read[r.Id]), fileRows);
        }
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ZOrder_ThatSpills_WritesTheSameFiles_AndLeavesNoSpillBehind(int formatVersion)
    {
        await CreateAsync(formatVersion, files: 12);
        var rows = await RowsAsync(await MetadataAsync());
        long input = (await new RewriteDataFiles(Resolver).RewriteAll().PlanAsync(_catalog, _id)).Groups.Single().InputFilesSizeInBytes;
        string spill = Path.Combine(_warehouse, "spill");
        Directory.CreateDirectory(spill);

        var result = await new RewriteDataFiles(Resolver).RewriteAll().ZOrder("id", "v").TargetFileSizeBytes(input / 3 + 1)
            .SortBufferBytes(1).SpillDirectory(spill).ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        Assert.All(files, f => Assert.Equal(8, f.Rows.Count));
        AssertSortedAcrossFiles(files, ByZValue);
        Assert.Empty(Directory.EnumerateFileSystemEntries(spill));
    }

    [Fact]
    public async Task ZOrder_OfAPartitionedTable_SkipsTheIdentityColumn_AndOrdersEachPartitionsGroup()
    {
        await CreateAsync(3, files: 15, partitions: 3);
        var rows = await RowsAsync(await MetadataAsync());

        // p is an identity partition column: skipped, as constant within a partition.
        var result = await new RewriteDataFiles(Resolver).ZOrder("p", "id", "v").ExecuteAsync(_catalog, _id);

        Assert.Equal(3, result.RewriteResults.Count);
        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        foreach (var (file, fileRows) in files)
        {
            Assert.Single(fileRows.Select(r => r.P).Distinct());
            Assert.Equal(fileRows.OrderBy(r => r, Comparer<(long, string, int?)>.Create(ByZValue)), fileRows);
            Assert.Equal(0, file.SortOrderId);
        }
    }

    [Fact]
    public async Task ZOrder_OfAnOlderSpecsFiles_ClustersThemByTheNewPartition()
    {
        // Unpartitioned files with a p column, then a spec partitioned by p: the older files make one group, whose
        // first file's spec is not the output spec, so Java puts p before the z-value and the files split by p.
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: true), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(2));
        var table = new IcebergTable(_catalog, _id, Resolver);
        for (int i = 1; i <= 6; i++)
            await table.AppendAsync([RowLevelRows.Batch([(2 * i - 1, $"v{2 * i - 1}", i % 3), (2 * i, $"v{2 * i}", (i + 1) % 3)])]);
        var md = await MetadataAsync();
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id), new PartitionSpecUpdate(md).AddField("p").Apply());
        var rows = await RowsAsync(await MetadataAsync());

        var result = await new RewriteDataFiles(Resolver).ZOrder("id", "v").ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var files = await FilesAsync(after);
        Assert.Equal(3, files.Count);
        foreach (var (file, fileRows) in files)
        {
            Assert.Equal(after.DefaultSpecId, file.SpecId);
            var p = Assert.Single(fileRows.Select(r => r.P).Distinct());
            Assert.Equal(p, (int?)file.Partition!.Values[0].Value);
            Assert.Equal(fileRows.OrderBy(r => r, Comparer<(long, string, int?)>.Create(ByZValue)), fileRows);
        }
    }

    [Fact]
    public async Task ZOrder_AppliesDeletes_AndDropsTheDeletionVectors()
    {
        var table = await CreateAsync(3, files: 6);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 3L), RowDeleteMode.DeletionVector, retry: Retry);
        var rows = await RowsAsync(await MetadataAsync());

        var result = await new RewriteDataFiles(Resolver).ZOrder("v", "id").ExecuteAsync(_catalog, _id);

        Assert.Equal(1, result.RemovedDeleteFilesCount);
        var after = result.Table.Metadata;
        Assert.Equal(rows, await RowsAsync(after));
        var plan = await new TableScan(after, Resolver).PlanFilesAsync();
        Assert.All(plan.Tasks, t => Assert.Empty(t.Deletes));
        Assert.DoesNotContain((await FilesAsync(after)).SelectMany(f => f.Rows), r => r.Id == 3);
    }

    [Fact]
    public async Task ZOrder_IsRefusedAsJavaRefusesIt_BeforeAnythingIsWritten()
    {
        await CreateAsync(2, files: 6, partitions: 2);
        async Task<string> RefusedAsync(RewriteDataFiles rewrite) =>
            (await Assert.ThrowsAsync<ArgumentException>(() => rewrite.ExecuteAsync(_catalog, _id))).Message;

        Assert.Equal("Cannot ZOrder when no columns are specified",
            Assert.Throws<ArgumentException>(() => new RewriteDataFiles(Resolver).ZOrder()).Message);
        Assert.Equal("Cannot set rewrite mode, it has already been set to Z-ORDER",
            Assert.Throws<ArgumentException>(() => new RewriteDataFiles(Resolver).ZOrder("id").Sort(ByVDescending)).Message);
        Assert.Equal("Cannot set rewrite mode, it has already been set to SORT",
            Assert.Throws<ArgumentException>(() => new RewriteDataFiles(Resolver).Sort(ByVDescending).ZOrder("id")).Message);
        Assert.Equal("Cannot ZOrder, all columns provided were identity partition columns and cannot be used",
            await RefusedAsync(new RewriteDataFiles(Resolver).ZOrder("p")));
        Assert.StartsWith("Cannot find column 'ID' in table schema (case sensitive = true): struct<1: id: optional long",
            await RefusedAsync(new RewriteDataFiles(Resolver).ZOrder(caseSensitive: true, "ID")));
        Assert.Equal("Cannot use less than 1 byte for variable length types with ZOrder, 'var-length-contribution' was set to 0",
            await RefusedAsync(new RewriteDataFiles(Resolver).ZOrder("id").VarLengthContribution(0)));
        Assert.Equal("Cannot have the interleaved ZOrder value use less than 1 byte, 'max-output-size' was set to 0",
            await RefusedAsync(new RewriteDataFiles(Resolver).ZOrder("id").MaxOutputSize(0)));
        Assert.Equal("Cannot use options [max-output-size], they are not supported by the action or the rewriter BIN-PACK",
            await RefusedAsync(new RewriteDataFiles(Resolver).MaxOutputSize(4)));
        Assert.Empty(await UnreferencedDataFilesAsync());
    }

    [Fact]
    public async Task ZOrder_MatchesNamesCaseInsensitively_ByDefault()
    {
        await CreateAsync(2, files: 6);

        var result = await new RewriteDataFiles(Resolver).ZOrder("ID", "V").ExecuteAsync(_catalog, _id);

        var file = Assert.Single(await FilesAsync(result.Table.Metadata));
        Assert.Equal(file.Rows.OrderBy(r => r, Comparer<(long, string, int?)>.Create(ByZValue)), file.Rows);
    }

    [Fact]
    public async Task ZOrder_WithAMaxOutputSize_OrdersByTheZValuesFirstBytes()
    {
        await CreateAsync(2, files: 12);
        var read = await ReadOrderAsync();

        // One byte: the top four bits of id and of v. Every id is under 2^60 and every v starts "v", so every row's
        // z-value is equal; one file, in the order read.
        var result = await new RewriteDataFiles(Resolver).RewriteAll().ZOrder("id", "v").MaxOutputSize(1)
            .ExecuteAsync(_catalog, _id);

        var file = Assert.Single(await FilesAsync(result.Table.Metadata));
        Assert.Equal(read.OrderBy(r => r.Value).Select(r => r.Key), file.Rows.Select(r => r.Id));
    }

    /// <summary>Each row's place, by id, in the order a rewrite of every file reads them: the scan's.</summary>
    private async Task<Dictionary<long, int>> ReadOrderAsync() =>
        (await FilesAsync(await MetadataAsync())).SelectMany(f => f.Rows).Select((r, i) => (r.Id, i))
            .ToDictionary(p => p.Id, p => p.i);
}
