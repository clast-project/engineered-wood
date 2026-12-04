// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Commits;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para>A MERGE that another writer's commit lands under, just before its own first commit: the commit loses the race, is
/// retried, and the retry is checked against the rival's snapshot at the MERGE's isolation level. The checks are UPDATE's
/// (see <see cref="RowLevelConcurrencyTests"/>), as Spark runs them for a MERGE, over the rows the source keys can match:
/// their range without a not-matched-by-source clause, every row with one (decided on #1108). An insert-only MERGE is an
/// append, which Spark checks against nothing.</para>
/// <para>The table holds file A {1, 2, 3} and file B {10, 11}; the MERGE changes id 2, or only inserts.</para>
/// </summary>
public sealed class MergeConcurrencyTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-mergeconc-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public MergeConcurrencyTests()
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

    public enum Merge
    {
        /// <summary>Source {2}: WHEN MATCHED THEN UPDATE SET v = 'x' WHEN NOT MATCHED THEN INSERT *.</summary>
        Upsert,

        /// <summary>Source {2}: WHEN MATCHED THEN DELETE.</summary>
        MatchedDelete,

        /// <summary>Source {1, 3, 10, 11}: WHEN NOT MATCHED BY SOURCE THEN DELETE (which reads every file).</summary>
        NotMatchedBySourceDelete,

        /// <summary>Source {2, 4}: WHEN NOT MATCHED THEN INSERT * (an append of 4).</summary>
        InsertOnly,
    }

    public static TheoryData<int, RowDeleteMode, IsolationLevel, Merge, Rival, bool> Cases()
    {
        // Whether the retry commits, by mode, isolation, MERGE and rival.
        var data = new TheoryData<int, RowDeleteMode, IsolationLevel, Merge, Rival, bool>();
        foreach (int v in new[] { 2, 3 })
        {
            foreach (var mode in new[] { RowDeleteMode.CopyOnWrite, RowDeleteMode.DeletionVector })
            {
                foreach (var level in new[] { IsolationLevel.Serializable, IsolationLevel.Snapshot })
                {
                    bool serializable = level == IsolationLevel.Serializable;
                    foreach (var merge in new[] { Merge.Upsert, Merge.MatchedDelete, Merge.NotMatchedBySourceDelete })
                    {
                        // Serializable refuses new data the MERGE may match: within the keys' range, or anywhere once a
                        // not-matched-by-source clause reads every row. Snapshot does not look at new data.
                        data.Add(v, mode, level, merge, Rival.AppendsAMatchingRow, !serializable);
                        data.Add(v, mode, level, merge, Rival.AppendsAnotherRow,
                            !serializable || merge != Merge.NotMatchedBySourceDelete);
                        // As an UPDATE's: copy-on-write removes file A, which a new delete of it conflicts with;
                        // merge-on-read checks new deletes of the files it reads (validateNoConflictingDeleteFiles),
                        // and that the files its deletes name were not removed (validateDeletedFiles), whatever the clause.
                        data.Add(v, mode, level, merge, Rival.DeletesARowOfTheSameFile, false);
                        data.Add(v, mode, level, merge, Rival.RemovesTheFile, false);
                    }
                    foreach (var rival in (Rival[])Enum.GetValues(typeof(Rival)))
                        data.Add(v, mode, level, Merge.InsertOnly, rival, true);
                }
            }
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task TheRetryIsCheckedAtTheIsolationLevel(
        int formatVersion, RowDeleteMode mode, IsolationLevel level, Merge merge, Rival rival, bool commits)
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
        var (ids, options) = merge switch
        {
            Merge.Upsert => (new long[] { 2 }, new MergeOptions
            {
                Keys = ["id"],
                WhenMatched = [MergeAction.UpdateSet(("v", new LiteralExpression(LiteralValue.Of("x"))))],
                WhenNotMatched = [MergeAction.Insert],
            }),
            Merge.MatchedDelete => ([2], new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.Delete] }),
            Merge.NotMatchedBySourceDelete => ([1, 3, 10, 11],
                new MergeOptions { Keys = ["id"], WhenNotMatchedBySource = [MergeAction.Delete] }),
            _ => ([2, 4], new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] }),
        };
        var source = RowLevelRows.Batch(ids.Select(i => (i, (string?)("s" + i), (int?)null)));

        Exception? error = null;
        IcebergMergeResult? result = null;
        try
        {
            result = await table.MergeAsync([source], new MergeOptions
            {
                Keys = options.Keys, WhenMatched = options.WhenMatched, WhenNotMatched = options.WhenNotMatched,
                WhenNotMatchedBySource = options.WhenNotMatchedBySource, DeleteMode = mode,
            }, level, retry: Retry);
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
            Assert.Equal(snapshotsBefore + 2, after.Snapshots.Count);
            if (merge == Merge.InsertOnly)
            {
                Assert.Contains("4:s4", rows);
                Assert.Equal(rival != Rival.RemovesTheFile, rows.Contains("2:v2"));
                Assert.Equal("append", after.Snapshots.Single(s => s.SnapshotId == result.SnapshotId).Summary["operation"]);
            }
            else
            {
                Assert.DoesNotContain("2:v2", rows);
                Assert.Equal(merge == Merge.Upsert, rows.Contains("2:x"));
            }
        }
        else
        {
            Assert.IsType<CommitValidationException>(error);
            // Only the rival committed.
            Assert.Equal(snapshotsBefore + 1, after.Snapshots.Count);
        }
    }
}
