// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Commits;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para>A row-level DELETE or UPDATE that another writer's commit lands under, just before its own first commit: the
/// commit loses the race, is retried, and the retry is checked against the rival's snapshot at the operation's isolation
/// level, as Spark checks it (copy-on-write through <see cref="OverwriteFiles.WithIsolation"/>, merge-on-read through
/// <see cref="RowDelta.WithIsolation"/>, with the filter as the rows read).</para>
/// <para>The table holds file A {1, 2, 3} and file B {10, 11}; the operation changes id 2.</para>
/// </summary>
public sealed class RowLevelConcurrencyTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rowconc-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public RowLevelConcurrencyTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    public enum Rival
    {
        /// <summary>Appends a file holding a row the filter matches (id 2 again).</summary>
        AppendsAMatchingRow,

        /// <summary>Appends a file whose rows the filter cannot match (by its metrics).</summary>
        AppendsAnotherRow,

        /// <summary>Deletes another row of file A with a deletion vector or position delete.</summary>
        DeletesARowOfTheSameFile,

        /// <summary>Removes file A.</summary>
        RemovesTheFile,
    }

    public static TheoryData<int, RowDeleteMode, IsolationLevel, bool, Rival, bool> Cases()
    {
        // Whether the retry commits, by mode, isolation, command and rival, as Spark's validations decide.
        var data = new TheoryData<int, RowDeleteMode, IsolationLevel, bool, Rival, bool>();
        foreach (int v in new[] { 2, 3 })
        {
            foreach (var mode in new[] { RowDeleteMode.CopyOnWrite, RowDeleteMode.DeletionVector })
            {
                foreach (var level in new[] { IsolationLevel.Serializable, IsolationLevel.Snapshot })
                {
                    foreach (bool update in new[] { false, true })
                    {
                        bool serializable = level == IsolationLevel.Serializable;
                        // Serializable refuses new data the filter may match; snapshot does not look at new data.
                        data.Add(v, mode, level, update, Rival.AppendsAMatchingRow, !serializable);
                        data.Add(v, mode, level, update, Rival.AppendsAnotherRow, true);
                        // Copy-on-write removes file A, so a new delete of it conflicts at either level
                        // (validateNoConflictingDeletes). Merge-on-read: an UPDATE checks new deletes of the files it
                        // reads (validateNoConflictingDeleteFiles) and a DELETE does not, but in v3 a second DV for one
                        // data file is always refused (Java's validateAddedDVs). So only a v2 merge-on-read DELETE
                        // commits, beside the rival's position delete.
                        bool deleteCommits = mode == RowDeleteMode.DeletionVector && !update && v == 2;
                        data.Add(v, mode, level, update, Rival.DeletesARowOfTheSameFile, deleteCommits);
                        // A removed file: copy-on-write cannot remove it again. Merge-on-read checks that the files its
                        // deletes name still exist (validateDataFilesExist), but Java looks at a concurrent delete-only
                        // snapshot for that only with validateDeletedFiles, which Spark turns on for an UPDATE and not
                        // for a DELETE: a merge-on-read DELETE commits a delete of a file that is gone, as Spark's does.
                        data.Add(v, mode, level, update, Rival.RemovesTheFile, mode == RowDeleteMode.DeletionVector && !update);
                    }
                }
            }
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task TheRetryIsCheckedAtTheIsolationLevel(
        int formatVersion, RowDeleteMode mode, IsolationLevel level, bool update, Rival rival, bool commits)
    {
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(formatVersion));
        var setup = new IcebergTable(_catalog, _id, _catalog.Resolver);
        var a = (await setup.AppendAsync([RowLevelRows.Batch([(1, "v1", null), (2, "v2", null), (3, "v3", null)])])).AddedFiles.Single();
        await setup.AppendAsync([RowLevelRows.Batch([(10, "v10", null), (11, "v11", null)])]);
        var start = (await _catalog.LoadTableAsync(_id)).Metadata;
        long before = start.CurrentSnapshotId!.Value;
        int snapshotsBefore = start.Snapshots.Count;

        int rivalCommits = 0;
        var racing = new SnapshotProducerTests.RacingCatalog(_catalog, async inner =>
        {
            rivalCommits++;
            var other = new IcebergTable(inner, _id, _catalog.Resolver);
            switch (rival)
            {
                case Rival.AppendsAMatchingRow:
                    await other.AppendAsync([RowLevelRows.Batch([(2, "new", null)])]);
                    break;
                case Rival.AppendsAnotherRow:
                    await other.AppendAsync([RowLevelRows.Batch([(50, "new", null)])]);
                    break;
                case Rival.DeletesARowOfTheSameFile:
                    await other.DeleteAsync(IcebergExpressions.Equal("id", 3L), RowDeleteMode.DeletionVector, retry: Retry);
                    break;
                case Rival.RemovesTheFile:
                    await new DeleteFiles(_catalog.Resolver).DeleteFile(a).CommitAsync(inner, _id);
                    break;
            }
        });
        var table = new IcebergTable(racing, _id, _catalog.Resolver);
        var filter = IcebergExpressions.Equal("id", 2L);

        Exception? error = null;
        IcebergRowLevelResult? result = null;
        try
        {
            result = update
                ? await table.UpdateAsync(filter, [("v", new EngineeredWood.Expressions.LiteralExpression(
                    EngineeredWood.Expressions.LiteralValue.Of("x")))], mode, level, retry: Retry)
                : await table.DeleteAsync(filter, mode, level, retry: Retry);
        }
        catch (Exception e)
        {
            error = e;
        }

        Assert.Equal(1, rivalCommits);
        var after = (await _catalog.LoadTableAsync(_id)).Metadata;
        Assert.NotEqual(before, after.CurrentSnapshotId);
        if (commits)
        {
            Assert.Null(error);
            Assert.Equal(result!.SnapshotId, after.CurrentSnapshotId);
            var rows = await RowLevelRows.ReadAsync(after, _catalog.Resolver, lineage: false);
            Assert.DoesNotContain("2:v2", rows);
            Assert.Equal(snapshotsBefore + 2, after.Snapshots.Count);
            Assert.Equal(update, rows.Contains("2:x"));
        }
        else
        {
            Assert.IsType<CommitValidationException>(error);
            // Only the rival committed.
            Assert.Equal(snapshotsBefore + 1, after.Snapshots.Count);
        }
    }
}
