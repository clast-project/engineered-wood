// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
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
public sealed class RewriteDataFilesTests : IDisposable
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
    private async Task<IcebergTable> CreateAsync(int formatVersion, int files, int partitions = 1)
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        bool partitioned = partitions > 1;
        var spec = partitioned ? new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]) : PartitionSpec.Unpartitioned;
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: partitioned), spec,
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
}
