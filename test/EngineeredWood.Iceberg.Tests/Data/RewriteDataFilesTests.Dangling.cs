// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// Removing dangling delete files after a compaction (#1164), end to end on real files: Java's
/// <c>remove-dangling-deletes</c>. Which files dangle, and the commit's rules, are checked against Java in
/// <see cref="RewriteDataFilesOracleTests"/>.
/// </summary>
public sealed partial class RewriteDataFilesTests
{
    /// <summary>A v2 table of five two-row files, the second row of the first deleted by a file-scoped position delete.</summary>
    private async Task<IcebergTable> CreateWithPositionDeleteAsync()
    {
        var table = await CreateAsync(2, files: 5);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 2L), RowDeleteMode.DeletionVector, retry: Retry);
        return table;
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    [Fact]
    public async Task RemoveDanglingDeletes_RemovesThePositionDeleteTheRewriteLeft_InASnapshotOfItsOwn()
    {
        await CreateWithPositionDeleteAsync();
        var rows = await RowsAsync(await MetadataAsync());

        var result = await new RewriteDataFiles(Resolver).RemoveDanglingDeletes().SnapshotProperty("k", "v")
            .ExecuteAsync(_catalog, _id);

        Assert.Null(result.DanglingDeletesError);
        var after = result.Table.Metadata;
        Assert.Equal(2, result.SnapshotIds.Count);
        Assert.Equal(result.SnapshotIds[1], result.DanglingDeletesSnapshotId);
        Assert.Equal(after.CurrentSnapshotId, result.DanglingDeletesSnapshotId);
        Assert.Equal(FileContent.PositionDeletes, Assert.Single(result.RemovedDanglingDeleteFiles).Content);
        // As Java: the rewrite's count (no DVs in v2) plus the dangling files.
        Assert.Equal(1, result.RemovedDeleteFilesCount);
        Assert.Equal(rows, await RowsAsync(after));

        var dangling = Current(after);
        Assert.Equal("replace", dangling.Summary!["operation"]);
        Assert.Equal("1", dangling.Summary["removed-position-delete-files"]);
        Assert.Equal("0", dangling.Summary["total-delete-files"]);
        // The rewrite's snapshot properties are its own, as in Java.
        Assert.False(dangling.Summary.ContainsKey("k"));
        Assert.Equal("v", after.Snapshots.Single(s => s.SnapshotId == result.SnapshotIds[0]).Summary!["k"]);
        Assert.Equal(result.SnapshotIds[0], dangling.ParentSnapshotId);
    }

    [Fact]
    public async Task WithoutRemoveDanglingDeletes_ThePositionDeleteStays()
    {
        await CreateWithPositionDeleteAsync();

        var result = await new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id);

        Assert.Single(result.SnapshotIds);
        Assert.Empty(result.RemovedDanglingDeleteFiles);
        Assert.Null(result.DanglingDeletesSnapshotId);
        Assert.Equal("1", Current(result.Table.Metadata).Summary!["total-delete-files"]);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_RunsWhenNothingIsRewritten()
    {
        await CreateWithPositionDeleteAsync();
        await new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id);
        long compacted = (await MetadataAsync()).CurrentSnapshotId!.Value;

        // One file left: nothing to rewrite, but the position delete still dangles.
        var result = await new RewriteDataFiles(Resolver).RemoveDanglingDeletes().ExecuteAsync(_catalog, _id);

        Assert.Empty(result.RewriteResults);
        Assert.Equal(result.DanglingDeletesSnapshotId, Assert.Single(result.SnapshotIds));
        Assert.Single(result.RemovedDanglingDeleteFiles);
        Assert.Equal(1, result.RemovedDeleteFilesCount);
        Assert.Equal(compacted, Current(result.Table.Metadata).ParentSnapshotId);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_CommitsNothingWhenNothingDangles()
    {
        await CreateAsync(3, files: 5);
        await new IcebergTable(_catalog, _id, Resolver).DeleteAsync(
            IcebergExpressions.Equal("id", 2L), RowDeleteMode.DeletionVector, retry: Retry);

        // v3: the rewrite removes the DV with its file, so nothing is left to dangle.
        var result = await new RewriteDataFiles(Resolver).RemoveDanglingDeletes().ExecuteAsync(_catalog, _id);

        Assert.Single(result.SnapshotIds);
        Assert.Null(result.DanglingDeletesSnapshotId);
        Assert.Empty(result.RemovedDanglingDeleteFiles);
        Assert.Equal(1, result.RemovedDeleteFilesCount);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_OnAnEmptyTable_DoesNothing()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: false), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(2));

        var result = await new RewriteDataFiles(Resolver).RemoveDanglingDeletes().ExecuteAsync(_catalog, _id);

        Assert.Empty(result.SnapshotIds);
        Assert.Null(result.DanglingDeletesError);
        Assert.Null((await MetadataAsync()).CurrentSnapshotId);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_AFailureAfterTheRewriteCommitted_IsReturnedWithTheResult()
    {
        await CreateWithPositionDeleteAsync();
        var rows = await RowsAsync(await MetadataAsync());
        // An append lands as the dangling step commits, after the rewrite's commit.
        var racing = new RaceOnCommitCatalog(_catalog, commit: 2, async inner =>
            await new IcebergTable(inner, _id, Resolver).AppendAsync([RowLevelRows.Batch([(99, "new", null)])]));

        var result = await new RewriteDataFiles(Resolver).RemoveDanglingDeletes().ExecuteAsync(racing, _id, Retry);

        var error = Assert.IsType<CommitValidationException>(result.DanglingDeletesError);
        Assert.StartsWith("Cannot remove dangling deletes: current snapshot changed from ", error.Message);
        // The rewrite is committed and reported; the dangling file stays.
        long rewrite = Assert.Single(result.SnapshotIds);
        Assert.Equal(5, result.RewrittenDataFilesCount);
        Assert.Null(result.DanglingDeletesSnapshotId);
        Assert.Empty(result.RemovedDanglingDeleteFiles);
        var md = await MetadataAsync();
        Assert.Equal(rewrite, Current(md).ParentSnapshotId);
        Assert.Equal("1", Current(md).Summary!["total-delete-files"]);
        Assert.Equal(rows.Count + 1, (await RowsAsync(md)).Count);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_ACancellation_IsThrown()
    {
        await CreateWithPositionDeleteAsync();
        using var cts = new CancellationTokenSource();
        var canceling = new RaceOnCommitCatalog(_catalog, commit: 2, _ =>
        {
            cts.Cancel();
            return Task.CompletedTask;
        });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => new RewriteDataFiles(Resolver).RemoveDanglingDeletes().ExecuteAsync(canceling, _id, Retry, cts.Token));
    }

    [Fact]
    public async Task RemoveDanglingDeletes_AFailureWhenNothingWasRewritten_IsThrown()
    {
        await CreateWithPositionDeleteAsync();
        await new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id);
        long compacted = (await MetadataAsync()).CurrentSnapshotId!.Value;
        // Nothing to rewrite, so the dangling step's commit is the first; an append lands as it commits.
        var racing = new RaceOnCommitCatalog(_catalog, commit: 1, async inner =>
            await new IcebergTable(inner, _id, Resolver).AppendAsync([RowLevelRows.Batch([(99, "new", null)])]));

        // No rewrite was committed, so there is no result to keep: thrown, as in Java.
        var e = await Assert.ThrowsAsync<CommitValidationException>(
            () => new RewriteDataFiles(Resolver).RemoveDanglingDeletes().ExecuteAsync(racing, _id, Retry));

        Assert.StartsWith("Cannot remove dangling deletes: current snapshot changed from ", e.Message);
        Assert.Equal(compacted, Current(await MetadataAsync()).ParentSnapshotId);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_ACancellationNotOfTheCallersToken_IsThrown()
    {
        await CreateWithPositionDeleteAsync();
        // The catalog cancels the dangling step's commit on its own, as a timed-out request does.
        var canceling = new RaceOnCommitCatalog(_catalog, commit: 2, _ => throw new OperationCanceledException());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => new RewriteDataFiles(Resolver).RemoveDanglingDeletes().ExecuteAsync(canceling, _id, Retry));
    }

    [Fact]
    public async Task RemoveDanglingDeletes_OnABranch_LeavesMainAlone()
    {
        var table = await CreateAsync(2, files: 5);
        var md = await MetadataAsync();
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id), SnapshotRefs.SetBranch(md, "b", md.CurrentSnapshotId!.Value));
        await table.DeleteAsync(IcebergExpressions.Equal("id", 2L), RowDeleteMode.DeletionVector, retry: Retry);
        md = await MetadataAsync();
        // The same delete on b, by committing main's delete snapshot as b's head.
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id), SnapshotRefs.SetBranch(md, "b", md.CurrentSnapshotId!.Value));
        long main = md.CurrentSnapshotId!.Value;

        var result = await new RewriteDataFiles(Resolver).ToBranch("b").RemoveDanglingDeletes().ExecuteAsync(_catalog, _id);

        var after = result.Table.Metadata;
        Assert.Equal(main, after.CurrentSnapshotId);
        Assert.Equal(result.DanglingDeletesSnapshotId, after.Refs["b"].SnapshotId);
        Assert.Single(result.RemovedDanglingDeleteFiles);
        Assert.Equal("1", Current(after).Summary!["total-delete-files"]);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_ABranchRemovedAfterTheScan_IsNotRecreated()
    {
        await CreateWithPositionDeleteAsync();
        await new RewriteDataFiles(Resolver).ExecuteAsync(_catalog, _id);
        var md = await MetadataAsync();
        long head = md.CurrentSnapshotId!.Value;
        // b and main at the same snapshot, whose position delete dangles; b is dropped after the scan. Java's check sees
        // main's snapshot for the missing branch, passes, and would recreate b.
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id), SnapshotRefs.SetBranch(md, "b", head));
        var table = await _catalog.LoadTableAsync(_id);

        var e = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RemoveDanglingDeletes(Resolver).ToBranch("b").ExecuteAsync(table, async rewrite =>
            {
                var current = await _catalog.LoadTableAsync(_id);
                await _catalog.CommitTableAsync(current, SnapshotRefs.RemoveRef(current.Metadata, "b"));
                return await rewrite.CommitAsync(_catalog, _id, Retry);
            }, CancellationToken.None));

        Assert.Equal($"Cannot remove dangling deletes: current snapshot changed from {head} to null", e.Message);
        var after = await MetadataAsync();
        Assert.False(after.Refs.ContainsKey("b"));
        Assert.Equal(head, after.CurrentSnapshotId);
    }

    [Fact]
    public async Task RemoveDanglingDeletes_Standalone_RefusesATagAndAMissingBranch()
    {
        await CreateWithPositionDeleteAsync();
        var md = await MetadataAsync();
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id), SnapshotRefs.SetTag(md, "t", md.CurrentSnapshotId!.Value));

        var tag = await Assert.ThrowsAsync<ArgumentException>(
            () => new RemoveDanglingDeletes(Resolver).ToBranch("t").ExecuteAsync(_catalog, _id));
        Assert.Equal("Cannot commit to 't': it is a tag, not a branch.", tag.Message);
        var missing = await Assert.ThrowsAsync<ArgumentException>(
            () => new RemoveDanglingDeletes(Resolver).ToBranch("nope").ExecuteAsync(_catalog, _id));
        Assert.Equal("Cannot remove dangling delete files from branch nope: branch does not exist", missing.Message);

        // Before a compaction the position delete applies to its file: nothing dangles.
        var none = await new RemoveDanglingDeletes(Resolver).ExecuteAsync(_catalog, _id);
        Assert.Null(none.SnapshotId);
        Assert.Empty(none.RemovedDeleteFiles);
        Assert.Equal(md.CurrentSnapshotId, (await MetadataAsync()).CurrentSnapshotId);
    }

    /// <summary>Runs <paramref name="rival"/> once, just before the <paramref name="commit"/>th commit.</summary>
    private sealed class RaceOnCommitCatalog(ICatalog inner, int commit, Func<ICatalog, Task> rival)
        : ValidatingCatalog(inner, null)
    {
        private int _commits;

        public override async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        {
            await RaceAsync();
            return await Inner.CommitTableAsync(baseTable, newMetadata, ct);
        }

        public override async Task<Table> CommitTableAsync(
            Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
        {
            await RaceAsync();
            return await Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct);
        }

        private async Task RaceAsync()
        {
            if (++_commits == commit)
                await rival(Inner);
        }
    }
}
