// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.ChangeDataFeed;
using EngineeredWood.DeltaLake.DeletionVectors;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Snapshot;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using Fault = EngineeredWood.DeltaLake.Table.Tests.LostCommitReplyFileSystem.Fault;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// A commit whose create-if-absent write does not report what happened (#1178), across every write path.
/// </summary>
/// <remarks>
/// <para>Before the fix, a commit that LANDED and then threw had the files its version names deleted by the
/// failed-write cleanup, and one whose PUT an SDK retried (so "already exists") was taken for a conflict with its own
/// commit: an append committed twice and a deletion-vector DELETE conflicted with itself and deleted its vector.</para>
/// <para>The rule now (decided on #1178): the write reads the version back. Its own bytes mean it committed; another
/// writer's mean a conflict, which is a known failure and collects the files; anything unsettled is
/// <see cref="DeltaCommitStateUnknownException"/> (or the cancellation, rethrown), and the files are kept.</para>
/// </remarks>
public class LostCommitReplyTests : IDisposable
{
    private const int BaseRows = 1000;

    private readonly string _tempDir;

    public LostCommitReplyTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_lostreply_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private static Apache.Arrow.Schema IdSchema { get; } = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Build();

    private static RecordBatch Batch(params long[] ids) =>
        new(IdSchema, [new Int64Array.Builder().AppendRange(ids).Build()], ids.Length);

    private static RecordBatch Range(long fromInclusive, long toInclusive)
    {
        var ids = new List<long>();
        for (long i = fromInclusive; i <= toInclusive; i++)
            ids.Add(i);
        return Batch([.. ids]);
    }

    private static Func<RecordBatch, BooleanArray> IdAtMost(long limit) => batch =>
    {
        var id = (Int64Array)batch.Column("id");
        var mask = new BooleanArray.Builder();
        for (int i = 0; i < id.Length; i++)
            mask.Append(id.GetValue(i) <= limit);
        return mask.Build();
    };

    private static RecordBatch Shift(RecordBatch batch)
    {
        var id = (Int64Array)batch.Column("id");
        var shifted = new Int64Array.Builder();
        for (int i = 0; i < id.Length; i++)
            shifted.Append(id.GetValue(i)!.Value + 10_000);
        return new RecordBatch(batch.Schema, [shifted.Build()], batch.Length);
    }

    private static MergeOptions DeleteMatchedInsertRest => new()
    {
        Keys = ["id"],
        WhenMatched = [MergeAction.Delete],
        WhenNotMatched = [MergeAction.Insert],
    };

    // ---- the write paths ----

    private sealed record Scenario(
        bool DeletionVectors,
        bool ChangeDataFeed,
        Func<DeltaTable, LostCommitReplyFileSystem, CancellationToken, Task> Run,
        Func<IEnumerable<long>, IEnumerable<long>> Expect);

    private static readonly IReadOnlyDictionary<string, Scenario> Scenarios = new Dictionary<string, Scenario>
    {
        ["append"] = new(false, false,
            async (t, _, ct) => await t.WriteAsync([Batch(2001, 2002)], cancellationToken: ct),
            rows => rows.Concat([2001L, 2002L])),
        ["overwrite"] = new(false, false,
            async (t, _, ct) => await t.WriteAsync([Batch(2001, 2002)], DeltaWriteMode.Overwrite, ct),
            _ => [2001L, 2002L]),
        ["replace"] = new(false, false,
            async (_, fs, ct) =>
            {
                await using var replaced = await DeltaTable.CreateOrReplaceAsync(
                    fs, IdSchema, [Batch(2001, 2002)], cancellationToken: ct);
            },
            _ => [2001L, 2002L]),
        ["delete-dv"] = new(true, false,
            async (t, _, ct) => await t.DeleteAsync(IdAtMost(800), ct),
            rows => rows.Where(r => r > 800)),
        ["delete-cow"] = new(false, false,
            async (t, _, ct) => await t.DeleteAsync(IdAtMost(800), ct),
            rows => rows.Where(r => r > 800)),
        ["delete-cow-cdc"] = new(false, true,
            async (t, _, ct) => await t.DeleteAsync(IdAtMost(800), ct),
            rows => rows.Where(r => r > 800)),
        ["update-dv"] = new(true, false,
            async (t, _, ct) => await t.UpdateAsync(IdAtMost(800), Shift, ct, mode: RowDeleteMode.DeletionVector),
            rows => rows.Select(r => r <= 800 ? r + 10_000 : r)),
        ["update-cow-cdc"] = new(false, true,
            async (t, _, ct) => await t.UpdateAsync(IdAtMost(800), Shift, ct, mode: RowDeleteMode.CopyOnWrite),
            rows => rows.Select(r => r <= 800 ? r + 10_000 : r)),
        ["merge-dv"] = new(true, false,
            async (t, _, ct) => await t.MergeAsync([Range(1, 800), Batch(2001)], DeleteMatchedInsertRest, ct),
            rows => rows.Where(r => r > 800).Concat([2001L])),
        ["merge-cow-cdc"] = new(false, true,
            async (t, _, ct) => await t.MergeAsync([Range(1, 800), Batch(2001)], DeleteMatchedInsertRest, ct),
            rows => rows.Where(r => r > 800).Concat([2001L])),
        // A host's own data files, committed with rows born deleted: the vector for them is this commit's.
        ["commit-data-files"] = new(true, false,
            async (t, fs, ct) =>
            {
                fs.Armed = false; // the host's parquet is the host's, not the commit's
                var files = await t.WriteDataFilesAsync([Range(2001, 2100)]);
                fs.Armed = true;
                await t.CommitDataFilesAsync(
                    files, cancellationToken: ct,
                    deletedPositionsByFileIndex: new Dictionary<int, IReadOnlyCollection<long>>
                    {
                        [0] = Enumerable.Range(0, 50).Select(i => 2L * i).ToArray(),
                    });
            },
            rows => rows.Concat(Enumerable.Range(0, 50).Select(i => 2002L + 2 * i))),
        // A host's transaction that aborts when the commit throws.
        ["transaction-abort"] = new(true, false,
            async (t, _, ct) =>
            {
                var txn = t.StartTransaction();
                try
                {
                    await txn.WriteAsync([Batch(2001)]);
                    await txn.DeleteAsync(IdAtMost(800));
                    await txn.CommitAsync(ct);
                }
                catch
                {
                    await txn.AbortAsync();
                    throw;
                }
            },
            rows => rows.Where(r => r > 800).Concat([2001L])),
        // One that is simply disposed.
        ["transaction-dispose-cdc"] = new(false, true,
            async (t, _, ct) =>
            {
                await using var txn = t.StartTransaction();
                await txn.WriteAsync([Batch(2001)]);
                await txn.DeleteAsync(IdAtMost(800));
                await txn.CommitAsync(ct);
            },
            rows => rows.Where(r => r > 800).Concat([2001L])),
    };

    public enum Failure
    {
        LandThenIOException,
        LandThenHttpRequestException,
        LandThenClientTimeout,
        LandThenAlreadyExists,
        LandThenCancel,
        NotLandedIOException,
        NotLandedCancel,
        OtherWriterFirst,
        OtherWriterFirstThenThrow,
        BeforeCommit,
    }

    public static TheoryData<string, Failure> Cases()
    {
        var data = new TheoryData<string, Failure>();
        foreach (string scenario in Scenarios.Keys)
        foreach (Failure failure in Enum.GetValues(typeof(Failure)))
        {
            // A replace reads the log only before it writes its data, so there is no read to fail between the two.
            if (scenario == "replace" && failure == Failure.BeforeCommit)
                continue;
            data.Add(scenario, failure);
        }
        return data;
    }

    private static void Configure(LostCommitReplyFileSystem fs, Failure failure)
    {
        // Typed, so the lambdas have a target on every language version (net472's has no natural lambda type).
        (Fault Mode, Func<Exception> Failure) chosen = failure switch
        {
            Failure.LandThenIOException => (Fault.LandThenThrow, () => new IOException("connection reset")),
            Failure.LandThenHttpRequestException => (Fault.LandThenThrow,
#if NETFRAMEWORK
                () => new System.Net.WebException("reset", new IOException("connection reset"))),
#else
                () => new HttpRequestException("reset", new IOException("connection reset"))),
#endif
            // HttpClient's own timeout: a TaskCanceledException for a token the caller did not cancel.
            Failure.LandThenClientTimeout => (Fault.LandThenThrow,
                () => new TaskCanceledException("timed out", new TimeoutException())),
            Failure.LandThenAlreadyExists => (Fault.LandThenAlreadyExists, fs.Failure),
            Failure.LandThenCancel => (Fault.LandThenCancel, fs.Failure),
            Failure.NotLandedIOException => (Fault.ThrowWithoutLanding, () => new IOException("connection reset")),
            Failure.NotLandedCancel => (Fault.CancelWithoutLanding, fs.Failure),
            Failure.OtherWriterFirst => (Fault.OtherWriterFirst, fs.Failure),
            Failure.OtherWriterFirstThenThrow => (Fault.OtherWriterFirstThenThrow,
                () => new IOException("connection reset")),
            _ => (Fault.FailBeforeCommit, fs.Failure),
        };
        (fs.Mode, fs.Failure) = (chosen.Mode, chosen.Failure);
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task ACommitWhoseReplyIsLost_KeepsWhatItsVersionNames(string name, Failure failure)
    {
        var scenario = Scenarios[name];
        var fs = new LostCommitReplyFileSystem(new LocalTableFileSystem(_tempDir));
        var configuration = scenario.ChangeDataFeed
            ? new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" }
            : null;
        await using var table = await DeltaTable.CreateAsync(
            fs, IdSchema, enableDeletionVectors: scenario.DeletionVectors, configuration: configuration);
        table.DeletionVectorInlineThreshold = 0; // every vector a file of its own
        await table.WriteAsync([Range(1, BaseRows)]);
        long baseVersion = table.CurrentSnapshot.Version;
        var baseRows = Enumerable.Range(1, BaseRows).Select(i => (long)i).ToList();

        Configure(fs, failure);
        fs.Armed = true;
        var thrown = await Record.ExceptionAsync(() => scenario.Run(table, fs, fs.Cancellation.Token));
        Assert.False(fs.Armed && failure != Failure.BeforeCommit, "the commit write was never reached");
        Assert.NotEmpty(fs.Created); // the operation wrote files, so there is something to keep or collect

        await using var reopened = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        var created = fs.Created.Select(p => Path.Combine(_tempDir, p)).ToList();
        var expected = scenario.Expect(baseRows).OrderBy(r => r).ToList();

        switch (failure)
        {
            case Failure.LandThenIOException:
            case Failure.LandThenHttpRequestException:
            case Failure.LandThenClientTimeout:
            case Failure.LandThenAlreadyExists:
                // Settled by the read-back: committed once, at the version it wrote.
                Assert.Null(thrown);
                Assert.Equal(baseVersion + 1, reopened.CurrentSnapshot.Version);
                Assert.Equal(expected, await ReadIds(reopened));
                await AssertEveryNamedFileExists(baseVersion + 1);
                break;

            case Failure.LandThenCancel:
                // The caller cancelled while the PUT was out: rethrown, and the files kept for the version.
                Assert.IsAssignableFrom<OperationCanceledException>(thrown);
                Assert.Equal(baseVersion + 1, reopened.CurrentSnapshot.Version);
                Assert.Equal(expected, await ReadIds(reopened));
                await AssertEveryNamedFileExists(baseVersion + 1);
                break;

            case Failure.NotLandedIOException:
            case Failure.NotLandedCancel:
                // Unsettled: the version is absent, but a request already sent could still land. Kept.
                if (failure == Failure.NotLandedCancel)
                    Assert.IsAssignableFrom<OperationCanceledException>(thrown);
                else
                    Assert.Equal(baseVersion + 1, Assert.IsType<DeltaCommitStateUnknownException>(thrown).Version);
                Assert.Equal(baseVersion, reopened.CurrentSnapshot.Version);
                Assert.Equal(baseRows, await ReadIds(reopened));
                Assert.All(created, path => Assert.True(File.Exists(path), $"{path} was deleted"));
                break;

            case Failure.OtherWriterFirst:
            case Failure.OtherWriterFirstThenThrow:
                // Another writer holds the version: a known refusal. The no-op it committed conflicts with nothing,
                // so the commit loop lands this one after it; the single-attempt overwrite family gives up instead.
                if (name is "overwrite" or "replace")
                {
                    Assert.IsType<DeltaConflictException>(thrown);
                    Assert.Equal(baseVersion + 1, reopened.CurrentSnapshot.Version);
                    Assert.Equal(baseRows, await ReadIds(reopened));
                    Assert.All(created, path => Assert.False(File.Exists(path), $"{path} was left behind"));
                }
                else
                {
                    Assert.Null(thrown);
                    Assert.Equal(baseVersion + 2, reopened.CurrentSnapshot.Version);
                    Assert.Equal(expected, await ReadIds(reopened));
                    await AssertEveryNamedFileExists(baseVersion + 2);
                }
                break;

            default:
                // Before the commit write: nothing can have landed, so everything written is collected.
                Assert.IsType<IOException>(thrown);
                Assert.Null(fs.CommitPath);
                Assert.Equal(baseVersion, reopened.CurrentSnapshot.Version);
                Assert.Equal(baseRows, await ReadIds(reopened));
                Assert.All(created, path => Assert.False(File.Exists(path), $"{path} was left behind"));
                break;
        }
    }

    /// <summary>
    /// The read-back compares the version's bytes with the commit's own. A writer that lands the SAME actions with a
    /// different commit id is another writer, and a write that throws after it is refused rather than claimed.
    /// </summary>
    [Fact]
    public async Task WriteCommitAsync_ClaimsOnlyItsOwnBytes()
    {
        var log = new TransactionLog(new LocalTableFileSystem(_tempDir));
        var fs = new LostCommitReplyFileSystem(new LocalTableFileSystem(_tempDir));
        var ours = new TransactionLog(fs);
        IReadOnlyList<DeltaAction> Actions(string txnId) =>
            InCommitTimestamp.EnsureCommitInfo([], null, 0, nowMs: 1, "WRITE", txnId: txnId); // only the id differs

        // Landed, then lost: ours.
        fs.Mode = Fault.LandThenThrow;
        fs.Armed = true;
        await ours.WriteCommitAsync(0, Actions("a"));

        // Someone else's bytes at the version, and the write throws: refused, not claimed.
        await log.WriteCommitAsync(1, Actions("b"));
        fs.Armed = true;
        var conflict = await Assert.ThrowsAsync<DeltaConflictException>(
            async () => await ours.WriteCommitAsync(1, Actions("c")));
        Assert.Equal(1, conflict.AttemptedVersion);

        // A plain "already exists" with someone else's bytes: the conflict it always was.
        await Assert.ThrowsAsync<DeltaConflictException>(async () => await log.WriteCommitAsync(1, Actions("c")));

        // A write that throws and leaves nothing: unknown, with the write's own failure inside.
        fs.Mode = Fault.ThrowWithoutLanding;
        fs.Armed = true;
        var unknown = await Assert.ThrowsAsync<DeltaCommitStateUnknownException>(
            async () => await ours.WriteCommitAsync(2, Actions("d")));
        Assert.Equal(2, unknown.Version);
        Assert.Equal(DeltaErrorCodes.CommitStateUnknown, unknown.ErrorCode);
        Assert.IsType<IOException>(unknown.InnerException);

        // "Already exists" for a version that is gone: log cleanup removed another writer's commit. A conflict.
        fs.Mode = Fault.AlreadyExistsButGone;
        fs.Armed = true;
        await Assert.ThrowsAsync<DeltaConflictException>(async () => await ours.WriteCommitAsync(3, Actions("e")));

        // "Already exists" for a version that is there and cannot be read: it may be ours. Unknown.
        await log.WriteCommitAsync(4, Actions("f"));
        fs.FailCommitReads = true;
        var unreadable = await Assert.ThrowsAsync<DeltaCommitStateUnknownException>(
            async () => await ours.WriteCommitAsync(4, Actions("f")));
        Assert.Equal(4, unreadable.Version);
        Assert.IsType<IOException>(unreadable.InnerException);
    }

    /// <summary>The committer's callback runs on an unknown outcome and on nothing else.</summary>
    [Fact]
    public async Task LogCommitter_SignalsAnUnknownOutcome_AndOnlyThatOne()
    {
        var fs = new LostCommitReplyFileSystem(new LocalTableFileSystem(_tempDir));
        await using (var created = await DeltaTable.CreateAsync(fs, IdSchema)) { }
        var log = new TransactionLog(fs);
        var committer = new LogCommitter(log);

        async Task<(Exception? Thrown, int Unknown, int Durable)> Commit(Fault fault, int maxAttempts = 100)
        {
            int unknown = 0, durable = 0;
            fs.Mode = fault;
            fs.Armed = true;
            var snapshot = await SnapshotBuilder.BuildAsync(log);
            var thrown = await Record.ExceptionAsync(async () => await committer.CommitAsync(new LogCommitRequest
            {
                BaseSnapshot = snapshot,
                Actions = [new CommitInfo { Values = new Dictionary<string, System.Text.Json.JsonElement>() }],
                Operation = "TEST",
                MaxAttempts = maxAttempts,
                OnCommitOutcomeUnknown = () => unknown++,
                OnCommitDurable = () => durable++,
            }));
            return (thrown, unknown, durable);
        }

        Assert.Equal((null, 0, 1), await Commit(Fault.LandThenThrow));
        Assert.Equal((null, 0, 1), await Commit(Fault.LandThenAlreadyExists));
        Assert.Equal((null, 0, 1), await Commit(Fault.OtherWriterFirstThenThrow)); // rebased past it

        var (thrown, unknownCount, durableCount) = await Commit(Fault.ThrowWithoutLanding);
        Assert.IsType<DeltaCommitStateUnknownException>(thrown);
        Assert.Equal((1, 0), (unknownCount, durableCount));

        (thrown, unknownCount, durableCount) = await Commit(Fault.OtherWriterFirst, maxAttempts: 1);
        Assert.IsType<DeltaConflictException>(thrown);
        Assert.Equal((0, 0), (unknownCount, durableCount));
    }

    /// <summary>
    /// A failure to serialize the actions comes before anything is sent, so it is a known failure: the written files
    /// stay the caller's to delete (#1179 review). Only an unknown outcome (or a cancellation) forgets them.
    /// </summary>
    [Fact]
    public async Task AFailureBeforeAnythingIsSent_LeavesTheFilesToCollect()
    {
        var fs = new LostCommitReplyFileSystem(new LocalTableFileSystem(_tempDir));
        await using (var created = await DeltaTable.CreateAsync(fs, IdSchema)) { }
        var log = new TransactionLog(fs);
        // An undefined JSON value cannot be written: serialization throws before the commit write is attempted.
        IReadOnlyList<DeltaAction> unserializable =
            [new CommitInfo { Values = new Dictionary<string, System.Text.Json.JsonElement> { ["bad"] = default } }];

        // The committer: no callback.
        int unknown = 0;
        var thrown = await Record.ExceptionAsync(async () => await new LogCommitter(log).CommitAsync(new LogCommitRequest
        {
            BaseSnapshot = await SnapshotBuilder.BuildAsync(log),
            Actions = unserializable,
            Operation = "TEST",
            OnCommitOutcomeUnknown = () => unknown++,
        }));
        Assert.NotNull(thrown);
        Assert.False(TransactionLog.LeavesOutcomeUnknown(thrown!), thrown!.ToString());
        Assert.Null(fs.CommitPath);
        Assert.Equal(0, unknown);

        // The commit sites outside the committer: the ledger is kept...
        var ledger = new WrittenFileLedger();
        ledger.Record("part-0.parquet");
        await Assert.ThrowsAnyAsync<Exception>(async () =>
            await DeltaTable.WriteCommitForgettingOnUnknownAsync(log, 1, unserializable, ledger, default));
        Assert.Equal(["part-0.parquet"], ledger.Paths);

        // ...and forgotten only when the outcome is unknown.
        fs.Mode = Fault.ThrowWithoutLanding;
        fs.Armed = true;
        await Assert.ThrowsAsync<DeltaCommitStateUnknownException>(async () =>
            await DeltaTable.WriteCommitForgettingOnUnknownAsync(
                log, 1, InCommitTimestamp.EnsureCommitInfo([], null, 1, nowMs: 1, "TEST"), ledger, default));
        Assert.Empty(ledger.Paths);
    }

    // ---- helpers ----

    private async Task AssertEveryNamedFileExists(long version)
    {
        var log = new TransactionLog(new LocalTableFileSystem(_tempDir));
        var named = new List<string>();
        for (long v = 0; v <= version; v++)
        {
            foreach (var action in await log.ReadCommitAsync(v))
            {
                switch (action)
                {
                    case AddFile add:
                        named.Add(DeltaPath.Decode(add.Path));
                        if (add.DeletionVector is { } dv && DeletionVectorPath.GetRelativePath(dv) is { } dvPath)
                            named.Add(dvPath);
                        break;
                    case CdcFile cdc:
                        named.Add(DeltaPath.Decode(cdc.Path));
                        break;
                }
            }
        }
        Assert.All(named, path => Assert.True(File.Exists(Path.Combine(_tempDir, path)), $"{path} is missing"));
    }

    private static async Task<List<long>> ReadIds(DeltaTable table)
    {
        var ids = new List<long>();
        await foreach (var batch in table.ReadAllAsync())
        {
            var col = (Int64Array)batch.Column("id");
            for (int i = 0; i < batch.Length; i++)
                ids.Add(col.GetValue(i)!.Value);
        }
        ids.Sort();
        return ids;
    }
}
