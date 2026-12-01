// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para>How a conflict and a lost race differ (#1065). A rival writer commits just before the change's first commit,
/// so that commit loses the race (<see cref="CommitFailedException"/>) and is retried. The retry then either commits,
/// or fails a conflict check (<see cref="CommitValidationException"/>), which is final: Iceberg Java's
/// <c>SnapshotProducer.commit</c> retries only on <c>CommitFailedException</c>.</para>
/// <para>The table is <see cref="ConflictMatrixTests"/>'s: f1 and f2 in p=1, f3 in p=2.</para>
/// </summary>
public class OverwriteRetryTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-retry-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;

    public OverwriteRetryTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
        _id = new TableIdentifier(_ns, "t");
    }

    public void Dispose()
    {
        if (Directory.Exists(_warehouse))
            Directory.Delete(_warehouse, recursive: true);
    }

    private async Task<(ValidatingFileSystemCatalog Catalog, long S0)> CreateAsync(int formatVersion = 3)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var table = await catalog.CreateTableAsync(_id, TableSchema, Spec);
        if (formatVersion == 3)
            table = await catalog.CommitTableAsync(table, table.Metadata with { FormatVersion = 3, NextRowId = 0 });
        table = await new AppendFiles(_resolver).AppendFile(F1).AppendFile(F2).AppendFile(F3).CommitAsync(catalog, _id);
        return (catalog, table.Metadata.CurrentSnapshotId!.Value);
    }

    /// <summary>Commits <paramref name="change"/> through a catalog where <paramref name="rival"/> commits first,
    /// counting the attempts.</summary>
    private async Task<(Table? Table, Exception? Error, int Attempts)> CommitRacingAsync(
        ICatalog catalog, SnapshotProducer change, Func<ICatalog, Task> rival)
    {
        var racing = new SnapshotProducerTests.RacingCatalog(catalog, rival);
        int attempts = 0;
        try
        {
            var table = await racing.CommitWithRetryAsync(_id, (md, ct) =>
            {
                attempts++;
                return change.ApplyAsync(md, ct);
            }, Retry);
            return (table, null, attempts);
        }
        catch (Exception e)
        {
            return (null, e, attempts);
        }
    }

    private async Task<List<string>> LiveDataAsync(ICatalog catalog)
    {
        var table = await catalog.LoadTableAsync(_id);
        return (await new TestTableOps(_resolver).ListDataFilesAsync(table.Metadata))
            .Select(f => Path.GetFileNameWithoutExtension(f.FilePath)).OrderBy(n => n, StringComparer.Ordinal).ToList();
    }

    [Fact]
    public async Task AConflictFoundOnTheRetry_IsNotRetriedAgain()
    {
        var (catalog, s0) = await CreateAsync();
        var overwrite = new OverwriteFiles(_resolver).OverwriteByRowFilter(IcebergExpressions.Equal("p", 1)).AddFile(R1)
            .ValidateFromSnapshot(s0).WithIsolation(IsolationLevel.Serializable);

        var (_, error, attempts) = await CommitRacingAsync(catalog, overwrite,
            inner => new AppendFiles(_resolver).AppendFile(DataFile("n1", 1, 3, 100, 102)).CommitAsync(inner, _id));

        // The first attempt lost the race; the second found the rival's p=1 file and stopped.
        var conflict = Assert.IsType<CommitValidationException>(error);
        Assert.StartsWith("Found conflicting files that can contain records matching", conflict.Message);
        Assert.Equal(2, attempts);
        Assert.Equal(["f1", "f2", "f3", "n1"], await LiveDataAsync(catalog));
    }

    [Fact]
    public async Task ALostRaceWithNoConflict_IsRetriedAndCommits()
    {
        var (catalog, s0) = await CreateAsync();
        var overwrite = new OverwriteFiles(_resolver).OverwriteByRowFilter(IcebergExpressions.Equal("p", 1)).AddFile(R1)
            .ValidateFromSnapshot(s0).WithIsolation(IsolationLevel.Serializable);

        var (table, error, attempts) = await CommitRacingAsync(catalog, overwrite,
            inner => new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202)).CommitAsync(inner, _id));

        Assert.Null(error);
        Assert.Equal(2, attempts);
        Assert.Equal(overwrite.SnapshotId, table!.Metadata.CurrentSnapshotId);
        Assert.Equal(["f3", "n2", "r1"], await LiveDataAsync(catalog));
    }

    [Fact]
    public async Task ARetriedDeleteByFilter_EvaluatesTheFilterAgain()
    {
        // With no checks (Java's DeleteFiles), the retry deletes what matches then, the rival's file included.
        var (catalog, _) = await CreateAsync();
        var delete = new DeleteFiles(_resolver).DeleteFromRowFilter(IcebergExpressions.Equal("p", 1));

        var (table, error, attempts) = await CommitRacingAsync(catalog, delete,
            inner => new AppendFiles(_resolver).AppendFile(DataFile("n1", 1, 3, 100, 102)).CommitAsync(inner, _id));

        Assert.Null(error);
        Assert.Equal(2, attempts);
        Assert.Equal(["f3"], await LiveDataAsync(catalog));
        var summary = table!.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).Summary;
        Assert.Equal(("delete", "3", "18"), (summary["operation"], summary["deleted-data-files"], summary["deleted-records"]));
    }

    /// <summary>
    /// A retry plans the rewrite of a delete manifest again when it drops other entries than before. The v2 table has
    /// one delete manifest with an equality delete in p=1 and a position delete of f3 (sequence number 2), and a later
    /// append of n3 (3). The first attempt to delete p=1 drops the equality delete (the filter matches all of it) and
    /// keeps the position delete, since f3 (1) is still live. A rival then deletes f3, so on the retry n3 is the oldest
    /// data left, and the position delete is older than it: the same manifest now loses both entries.
    /// </summary>
    [Fact]
    public async Task ARetry_ReplansAManifestRewriteWhoseDropsChanged()
    {
        var (catalog, _) = await CreateAsync(formatVersion: 2);
        var eq1 = new DataFile
        {
            Content = FileContent.EqualityDeletes, FilePath = "s3://bucket/db/t/data/eq1.parquet", RecordCount = 1,
            FileSizeInBytes = 700, Partition = F1.Partition, EqualityIds = [1],
        };
        await new RowDelta(_resolver).AddDeletes(eq1).AddDeletes(PositionDelete(2, "f3", 2)).CommitAsync(catalog, _id);
        await new AppendFiles(_resolver).AppendFile(DataFile("n3", 3, 3, 300, 302)).CommitAsync(catalog, _id);
        var delete = new DeleteFiles(_resolver).DeleteFromRowFilter(IcebergExpressions.Equal("p", 1));
        // The first attempt, as it would run before the rival commits: only the equality delete goes.
        var first = await delete.ApplyAsync((await catalog.LoadTableAsync(_id)).Metadata);
        Assert.Equal(["pos-f3.parquet"],
            (await new TestTableOps(_resolver).ListDeleteFilesAsync(first)).Select(f => Path.GetFileName(f.FilePath)));

        var (table, error, _) = await CommitRacingAsync(catalog, delete,
            inner => new DeleteFiles(_resolver).DeleteFile(F3).CommitAsync(inner, _id));

        Assert.Null(error);
        Assert.Equal(["n3"], await LiveDataAsync(catalog));
        Assert.Empty(await new TestTableOps(_resolver).ListDeleteFilesAsync(table!.Metadata));
        var summary = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).Summary;
        Assert.Equal(("2", "1", "1"), (summary["removed-delete-files"], summary["removed-equality-delete-files"], summary["removed-position-delete-files"]));
    }

    [Fact]
    public async Task ADeleteOfAFileARivalRemoved_IsRefusedWithoutAnotherRetry()
    {
        var (catalog, _) = await CreateAsync();
        var delete = new DeleteFiles(_resolver).DeleteFile(F1);

        var (_, error, attempts) = await CommitRacingAsync(catalog, delete,
            inner => new DeleteFiles(_resolver).DeleteFile(F1).CommitAsync(inner, _id));

        var refused = Assert.IsType<CommitValidationException>(error);
        Assert.StartsWith("Cannot remove files the table does not contain", refused.Message);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task ADeleteByLocation_RemovesTheFileAndItsDeletionVector()
    {
        var (catalog, _) = await CreateAsync();
        await new RowDelta(_resolver).AddDeletes(PositionDelete(3, "f1", 1)).CommitAsync(catalog, _id);

        var table = await new DeleteFiles(_resolver).DeleteFile(F1.FilePath).CommitAsync(catalog, _id);

        var ops = new TestTableOps(_resolver);
        Assert.Empty(await ops.ListDeleteFilesAsync(table.Metadata));
        var summary = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).Summary;
        Assert.Equal(("1", "1", "1"), (summary["deleted-data-files"], summary["removed-dvs"], summary["removed-delete-files"]));
    }

    [Fact]
    public async Task AddedFilesOutsideTheOverwriteFilter_AreRefusedWhenAsked()
    {
        var (catalog, _) = await CreateAsync();

        // r1 is in p=1, which the filter covers; a file in p=2 is not.
        await new OverwriteFiles(_resolver).OverwriteByRowFilter(IcebergExpressions.Equal("p", 1)).AddFile(R1)
            .ValidateAddedFilesMatchOverwriteFilter().CommitAsync(catalog, _id);
        var outside = new OverwriteFiles(_resolver).OverwriteByRowFilter(IcebergExpressions.Equal("p", 1))
            .AddFile(DataFile("x", 2, 3, 1, 3)).ValidateAddedFilesMatchOverwriteFilter();

        var refused = await Assert.ThrowsAsync<CommitValidationException>(() => outside.CommitAsync(catalog, _id));
        Assert.StartsWith("Cannot append file with rows that do not match filter", refused.Message);
    }
}
