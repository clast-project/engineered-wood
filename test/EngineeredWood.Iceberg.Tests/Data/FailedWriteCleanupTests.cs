// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Tests.Commits;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;
using TableScan = EngineeredWood.Iceberg.Expressions.TableScan;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para>What a failed Iceberg write leaves behind (#1123). Spark's rule, with its job-level gap closed: a write that
/// fails before its commit, or whose commit is known not to have been written (a failure before the catalog call, or an
/// <see cref="ICleanableFailure"/> from it), deletes every data and delete file it wrote; one whose commit's outcome is
/// unknown deletes nothing; and the table's own files (a deletion vector a new one replaces among them) are never
/// touched.</para>
/// <para>The table is written with a one-byte target file size and row group, so every batch closes a file: a failure
/// part-way through finds files already published.</para>
/// </summary>
public sealed class FailedWriteCleanupTests : IDisposable
{
    private static readonly CommitRetryOptions NoRetry = new(0, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-cleanup-{Guid.NewGuid():N}");
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");
    private readonly RecordingFileSystem _fs;
    private readonly ValidatingFileSystemCatalog _inner;
    private readonly FailingCommitCatalog _catalog;

    public FailedWriteCleanupTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new RecordingFileSystem(new LocalTableFileSystem(_warehouse));
        _inner = TestResolvers.Catalog(_fs, _warehouse);
        _catalog = new FailingCommitCatalog(_inner);
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private StorageResolver Resolver => _inner.Resolver;

    public enum Operation
    {
        Append,
        Overwrite,
        DeleteCopyOnWrite,
        DeleteMergeOnRead,
        UpdateCopyOnWrite,
        UpdateMergeOnRead,
        MergeCopyOnWrite,
        MergeMergeOnRead,
        MergeInsertOnly,
    }

    public enum Failure
    {
        /// <summary>The catalog refuses every attempt: <see cref="CommitFailedException"/> once the retries run out.</summary>
        Refused,

        /// <summary>The catalog throws <see cref="CommitValidationException"/>.</summary>
        Validation,

        /// <summary>The table is gone: <see cref="NoSuchTableException"/>, a REST 404.</summary>
        NoSuchTable,

        /// <summary>A REST 403 for the commit request.</summary>
        RestForbidden,

        /// <summary>The first attempt is refused and the operation cancelled: the retry's wait throws, outside any catalog
        /// call, so nothing was written.</summary>
        CancelledBetweenAttempts,

        /// <summary><see cref="CommitStateUnknownException"/>, the commit not written.</summary>
        Unknown,

        /// <summary><see cref="CommitStateUnknownException"/> after the commit was written.</summary>
        UnknownAfterLanding,

        /// <summary>Cancelled while the commit request was out, after it was written (a REST commit timing out).</summary>
        CancelledInCall,

        /// <summary>An I/O error while the commit request was out.</summary>
        IOErrorInCall,

        /// <summary>A REST error that is not known to be a refusal (a 418, say): Java's plain <c>RESTException</c>.</summary>
        RestOtherError,
    }

    private static bool Deletes(Failure failure) => failure is Failure.Refused or Failure.Validation
        or Failure.NoSuchTable or Failure.RestForbidden or Failure.CancelledBetweenAttempts;

    public static TheoryData<Operation, int, Failure> CommitFailures()
    {
        var data = new TheoryData<Operation, int, Failure>();
        foreach (var operation in Enum.GetValues(typeof(Operation)).Cast<Operation>())
        {
            // Merge-on-read writes position-delete files in v2 and deletion vectors in v3.
            bool mergeOnRead = operation.ToString().EndsWith("MergeOnRead", StringComparison.Ordinal);
            foreach (int v in mergeOnRead ? new[] { 2, 3 } : [3])
                foreach (var failure in Enum.GetValues(typeof(Failure)).Cast<Failure>())
                    data.Add(operation, v, failure);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(CommitFailures))]
    public async Task AFailedCommit_DeletesTheFilesWritten_OnlyWhenNothingWasCommitted(
        Operation operation, int formatVersion, Failure failure)
    {
        var table = await CreateAsync(formatVersion);
        var before = Files();
        var metadataBefore = MetadataFiles();
        var expected = await RowsAsync();
        using var cts = new CancellationTokenSource();
        var retry = NoRetry;
        _catalog.OnCommit = commit => Fail(failure, commit, cts);
        if (failure == Failure.CancelledBetweenAttempts)
            retry = new CommitRetryOptions(3, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1));
        _fs.Published.Clear();

        var thrown = await Record.ExceptionAsync(() => RunAsync(table, operation, retry, cts.Token));

        // The failure is the one thrown: no cleanup error replaces it.
        Assert.IsType(ExpectedException(failure), thrown);
        var written = _fs.Published.ToList();
        Assert.NotEmpty(written);
        // The table's files are never deleted, the deletion vector a new one would replace among them.
        Assert.All(before, path => Assert.True(File.Exists(path), $"'{path}' was the table's and was deleted."));
        _catalog.OnCommit = null;
        if (Deletes(failure))
        {
            Assert.All(written, path => Assert.False(_fs.Exists(path), $"'{path}' was left behind."));
            Assert.Equal(before, Files());
            Assert.Equal(expected, await RowsAsync());
        }
        else
        {
            Assert.All(written, path => Assert.True(_fs.Exists(path), $"'{path}' was deleted after an unknown outcome."));
            if (failure is Failure.UnknownAfterLanding or Failure.CancelledInCall)
            {
                // The commit was written: the table reads, every file it references there.
                Assert.NotEqual(expected, await RowsAsync());
            }
        }
        await AssertMetadataLeftAsync(metadataBefore, Deletes(failure));
    }

    /// <summary>A conflict check that fails for real: a rival removes the file a copy-on-write UPDATE rewrites.</summary>
    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task AConflictTheRetryRefuses_DeletesTheFilesWritten(RowDeleteMode mode)
    {
        await CreateAsync(3);
        var racing = new SnapshotProducerTests.RacingCatalog(_inner, async inner =>
            await new IcebergTable(inner, _id, Resolver).DeleteAsync(IcebergExpressions.Equal("id", 1L), RowDeleteMode.CopyOnWrite));
        var table = new IcebergTable(racing, _id, Resolver);
        _fs.Published.Clear();

        await Assert.ThrowsAsync<CommitValidationException>(() => table.UpdateAsync(
            IcebergExpressions.Equal("id", 2L), [new ColumnAssignment("v", Lit("x"))], mode,
            retry: new CommitRetryOptions(3, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1))));

        // The rival's own files are the table's now; only the UPDATE's are gone.
        var mine = _fs.Published.Where(p => !IsReferenced(p)).ToList();
        Assert.NotEmpty(mine);
        Assert.All(mine, path => Assert.False(_fs.Exists(path), $"'{path}' was left behind."));
    }

    [Fact]
    public async Task ADeleteThatFails_DoesNotReplaceTheFailure()
    {
        var table = await CreateAsync(3);
        _catalog.OnCommit = _ => throw new CommitFailedException("refused");
        _fs.FailDeletes = true;
        _fs.Published.Clear();

        var e = await Assert.ThrowsAsync<CommitFailedException>(() => table.AppendAsync([Rows((7, "g"))], retry: NoRetry));

        Assert.Equal("refused", e.Message);
        Assert.NotEmpty(_fs.Published);
        Assert.All(_fs.Published, path => Assert.True(_fs.Exists(path)));
    }

    // ── Failures before the commit ──

    [Fact]
    public async Task AnAppendWhoseRowsFailPartWay_LeavesNothing()
    {
        var table = await CreateAsync(3);
        var before = Files();
        _fs.Published.Clear();

        var e = await Assert.ThrowsAsync<IOException>(() => table.AppendAsync(Throwing(new IOException("source"))));

        Assert.Equal("source", e.Message);
        AssertNothingLeft(before);
    }

    [Fact]
    public async Task ACancelledAppend_LeavesNothing()
    {
        var table = await CreateAsync(3);
        var before = Files();
        using var cts = new CancellationTokenSource();
        _fs.Published.Clear();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => table.AppendAsync(CancelAfterFirst(cts), cancellationToken: cts.Token));

        AssertNothingLeft(before);
    }

    [Fact]
    public async Task AnOverwriteWhoseRowsFailPartWay_LeavesNothing()
    {
        var table = await CreateAsync(3);
        var before = Files();
        _fs.Published.Clear();

        await Assert.ThrowsAsync<IOException>(
            () => table.OverwriteAsync(IcebergExpressions.AlwaysTrue(), Throwing(new IOException("source"))));

        AssertNothingLeft(before);
    }

    /// <summary>A value that overflows its column in the second file read (the older one: a scan plans the newest
    /// manifest first), after the first file's rows were written.</summary>
    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task AnUpdateThatOverflowsPartWay_LeavesNothing(RowDeleteMode mode)
    {
        var table = await CreateAsync(3, withP: true, firstIds: [5_000_000_000], secondIds: [1, 2]);
        var before = Files();
        _fs.Published.Clear();

        await Assert.ThrowsAsync<OverflowException>(() => table.UpdateAsync(
            IcebergExpressions.GreaterThan("id", 0L), [new ColumnAssignment("p", UnboundReference.FromParts(["id"]))], mode));

        AssertNothingLeft(before);
    }

    /// <summary>The cardinality violation is found in the second file read (the older one: a scan plans the newest
    /// manifest first), after the first file's rows were written.</summary>
    [Theory]
    [InlineData(RowDeleteMode.CopyOnWrite)]
    [InlineData(RowDeleteMode.DeletionVector)]
    public async Task AMergeRefusedForCardinalityPartWay_LeavesNothing(RowDeleteMode mode)
    {
        var table = await CreateAsync(3);
        var before = Files();
        _fs.Published.Clear();

        await Assert.ThrowsAsync<MergeCardinalityException>(() => table.MergeAsync(
            [Rows((5, "x"), (1, "y"), (1, "z"))],
            new MergeOptions { Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))], DeleteMode = mode }));

        AssertNothingLeft(before);
    }

    /// <summary>
    /// A merge-on-read UPDATE whose delete file fails to be written after its new rows' data files were completed: the
    /// failure between the writers and the commit that Spark's job leaves its files behind for.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AMergeOnReadUpdateWhoseDeletesFail_DeletesItsCompletedDataFiles(int formatVersion)
    {
        var table = await CreateAsync(formatVersion);
        var before = Files();
        _fs.FailCreate = path => path.EndsWith("-deletes.parquet", StringComparison.Ordinal)
            || path.EndsWith("-deletes.puffin", StringComparison.Ordinal);
        _fs.Published.Clear();

        await Assert.ThrowsAsync<IOException>(() => table.UpdateAsync(
            IcebergExpressions.Equal("id", 2L), [new ColumnAssignment("v", Lit("x"))], RowDeleteMode.DeletionVector));

        AssertNothingLeft(before);
    }

    // ── The writers ──

    /// <summary>A file is published, then its disposal fails: the write fails before the file is described, and the
    /// published file must still go.</summary>
    [Fact]
    public async Task AFileWhoseDisposalFailsAfterPublishing_IsStillDeleted()
    {
        var table = await CreateAsync(3);
        var before = Files();
        _fs.FailDispose = (path, published) => published && path.EndsWith(".parquet", StringComparison.Ordinal);
        _fs.Published.Clear();

        var e = await Assert.ThrowsAsync<IOException>(() => table.AppendAsync([Rows((7, "g"))]));

        Assert.StartsWith("Injected: disposing", e.Message);
        AssertNothingLeft(before);
    }

    /// <summary>The second file's write fails while it is open, and abandoning it fails too: the first, closed file
    /// must still go, and the write's failure is the one thrown.</summary>
    [Fact]
    public async Task AnOpenFileWhoseAbandonmentFails_StillLetsTheClosedFilesGo()
    {
        var table = await CreateAsync(3);
        var before = Files();
        var seen = new List<string>();
        _fs.FailWrite = (path, _) =>
        {
            if (!path.EndsWith(".parquet", StringComparison.Ordinal))
                return false;
            if (!seen.Contains(path))
                seen.Add(path);
            return seen.IndexOf(path) == 1;
        };
        _fs.FailDispose = (path, published) => !published && path.EndsWith(".parquet", StringComparison.Ordinal);
        _fs.Published.Clear();

        var e = await Assert.ThrowsAsync<IOException>(() => table.AppendAsync([Rows((7, "g")), Rows((8, "h"))]));

        Assert.StartsWith("Injected: cannot write", e.Message);
        AssertNothingLeft(before);
    }

    [Fact]
    public async Task ADataWriterDisposedBeforeCompleting_DeletesTheFilesItClosed()
    {
        await CreateAsync(3);
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        _fs.Published.Clear();

        await using (var writer = new IcebergDataFileWriter(metadata, Resolver))
        {
            await writer.WriteAsync(Rows((7, "g")));
            await writer.WriteAsync(Rows((8, "h")));
            Assert.NotEmpty(_fs.Published);
        }

        Assert.All(_fs.Published, path => Assert.False(_fs.Exists(path)));
    }

    [Fact]
    public async Task ADataWriterDisposedAfterCompleting_KeepsItsFiles()
    {
        await CreateAsync(3);
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        IReadOnlyList<Iceberg.Manifest.DataFile> files;
        await using (var writer = new IcebergDataFileWriter(metadata, Resolver))
        {
            await writer.WriteAsync(Rows((7, "g")));
            await writer.WriteAsync(Rows((8, "h")));
            files = await writer.CompleteAsync();
        }

        Assert.Equal(2, files.Count);
        Assert.All(files, f => Assert.True(File.Exists(LocalPath(f.FilePath))));
    }

    [Fact]
    public async Task APositionDeleteWriterThatFails_DeletesTheFilesItWrote()
    {
        await CreateAsync(2);
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        var tasks = (await new TableScan(metadata, Resolver).PlanFilesAsync()).Tasks;
        Assert.True(tasks.Count >= 2);
        var writer = new IcebergPositionDeleteWriter(metadata, Resolver);
        foreach (var task in tasks)
            writer.Delete(task, 0);
        int created = 0;
        _fs.FailCreate = path => path.EndsWith("-deletes.parquet", StringComparison.Ordinal) && ++created == 2;
        _fs.Published.Clear();

        await Assert.ThrowsAsync<IOException>(async () => await writer.CompleteAsync());

        Assert.Single(_fs.Published);
        Assert.False(_fs.Exists(_fs.Published.Single()));
    }

    [Fact]
    public async Task ADeletionVectorWriterThatFails_LeavesNoPuffinFile()
    {
        await CreateAsync(3);
        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        var tasks = (await new TableScan(metadata, Resolver).PlanFilesAsync()).Tasks;
        var writer = new IcebergDeletionVectorWriter(metadata, Resolver);
        foreach (var task in tasks)
            writer.Delete(task, 0);
        var before = Files();
        _fs.FailComplete = path => path.EndsWith(".puffin", StringComparison.Ordinal);

        await Assert.ThrowsAsync<IOException>(async () => await writer.CompleteAsync());

        Assert.Equal(before, Files());
    }

    // ── Compaction ──

    [Theory]
    [InlineData(Failure.Unknown, false)]
    [InlineData(Failure.CancelledInCall, false)]
    [InlineData(Failure.RestForbidden, true)]
    [InlineData(Failure.NoSuchTable, true)]
    [InlineData(Failure.CancelledBetweenAttempts, true)]
    public async Task ACompactionWhoseCommitFails_DeletesItsFiles_OnlyWhenNothingWasCommitted(Failure failure, bool deletes)
    {
        await CreateAsync(3, withDelete: false);
        var metadataBefore = MetadataFiles();
        using var cts = new CancellationTokenSource();
        _catalog.OnCommit = commit => Fail(failure, commit, cts);
        var retry = failure == Failure.CancelledBetweenAttempts
            ? new CommitRetryOptions(3, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1))
            : NoRetry;
        _fs.Published.Clear();

        var thrown = await Record.ExceptionAsync(
            () => new RewriteDataFiles(Resolver).RewriteAll().TargetFileSizeBytes(1L << 20).ExecuteAsync(_catalog, _id, retry, cts.Token));

        Assert.True(ExpectedException(failure) == thrown?.GetType(), thrown?.ToString());
        Assert.NotEmpty(_fs.Published);
        Assert.All(_fs.Published, path => Assert.Equal(!deletes, _fs.Exists(path)));
        _catalog.OnCommit = null;
        await AssertMetadataLeftAsync(metadataBefore, deletes);
    }

    // ── Helpers ──

    /// <summary>
    /// A table of two files, rows 1..3 and 4..5, with row 3 deleted (by a position delete in v2, a deletion vector in
    /// v3) so that merge-on-read replaces an existing delete. Then the target file and row group sizes drop to a byte,
    /// so the operation under test closes a file at every batch, and a failure part-way finds files published.
    /// </summary>
    private async Task<IcebergTable> CreateAsync(
        int formatVersion, bool withP = false, long[]? firstIds = null, long[]? secondIds = null, bool withDelete = true)
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(formatVersion));
        var table = new IcebergTable(_catalog, _id, Resolver);
        int? p = withP ? 0 : null;
        await table.AppendAsync([RowLevelRows.Batch((firstIds ?? [1, 2, 3]).Select(i => (i, (string?)$"v{i}", p)))]);
        await table.AppendAsync([RowLevelRows.Batch((secondIds ?? [4, 5]).Select(i => (i, (string?)$"v{i}", p)))]);
        if (withDelete && firstIds is null && formatVersion >= 2)
            await table.DeleteAsync(IcebergExpressions.Equal("id", 3L), RowDeleteMode.DeletionVector);

        var loaded = await _inner.LoadTableAsync(_id);
        await _inner.CommitTableAsync(loaded, new PropertiesUpdate(loaded.Metadata)
            .Set("write.target-file-size-bytes", "1")
            .Set("write.parquet.row-group-size-bytes", "1")
            .Apply());
        return table;
    }

    private static Task RunAsync(IcebergTable table, Operation operation, CommitRetryOptions retry, CancellationToken ct)
    {
        MergeOptions Upsert(RowDeleteMode mode) => new()
        {
            Keys = ["id"], WhenMatched = [MergeAction.UpdateSet(("v", S("v")))], WhenNotMatched = [MergeAction.Insert],
            DeleteMode = mode,
        };
        return operation switch
        {
            Operation.Append => table.AppendAsync([Rows((7, "g")), Rows((8, "h"))], retry: retry, cancellationToken: ct),
            Operation.Overwrite => table.OverwriteAsync(
                IcebergExpressions.GreaterThan("id", 3L), [Rows((9, "i"))], retry: retry, cancellationToken: ct),
            Operation.DeleteCopyOnWrite => table.DeleteAsync(
                IcebergExpressions.Equal("id", 1L), RowDeleteMode.CopyOnWrite, retry: retry, cancellationToken: ct),
            Operation.DeleteMergeOnRead => table.DeleteAsync(
                IcebergExpressions.Equal("id", 1L), RowDeleteMode.DeletionVector, retry: retry, cancellationToken: ct),
            Operation.UpdateCopyOnWrite => table.UpdateAsync(
                IcebergExpressions.Equal("id", 1L), [new ColumnAssignment("v", Lit("x"))], RowDeleteMode.CopyOnWrite,
                retry: retry, cancellationToken: ct),
            Operation.UpdateMergeOnRead => table.UpdateAsync(
                IcebergExpressions.Equal("id", 1L), [new ColumnAssignment("v", Lit("x"))], RowDeleteMode.DeletionVector,
                retry: retry, cancellationToken: ct),
            Operation.MergeCopyOnWrite => table.MergeAsync(
                [Rows((1, "x"), (9, "i"))], Upsert(RowDeleteMode.CopyOnWrite), retry: retry,
                cancellationToken: ct),
            Operation.MergeMergeOnRead => table.MergeAsync(
                [Rows((1, "x"), (9, "i"))], Upsert(RowDeleteMode.DeletionVector), retry: retry,
                cancellationToken: ct),
            Operation.MergeInsertOnly => table.MergeAsync(
                [Rows((9, "i"))], new MergeOptions { Keys = ["id"], WhenNotMatched = [MergeAction.Insert] }, retry: retry,
                cancellationToken: ct),
            _ => throw new ArgumentOutOfRangeException(nameof(operation)),
        };
    }

    private Task<Table> Fail(Failure failure, Func<Task<Table>> commit, CancellationTokenSource cts)
    {
        switch (failure)
        {
            case Failure.Refused:
                throw new CommitFailedException(_id, "refused");
            case Failure.Validation:
                throw new CommitValidationException("does not apply");
            case Failure.NoSuchTable:
                throw new NoSuchTableException(_id);
            case Failure.RestForbidden:
                throw new RestForbiddenException(403, "ForbiddenException", "no");
            case Failure.CancelledBetweenAttempts:
                cts.Cancel();
                throw new CommitFailedException(_id, "refused");
            case Failure.Unknown:
                throw new CommitStateUnknownException(_id, "the server failed");
            case Failure.RestOtherError:
                throw new RestCatalogException("Unable to process (code: 418)", 418, null, "teapot");
            default:
                return Landed();
        }

        async Task<Table> Landed()
        {
            await commit();
            switch (failure)
            {
                case Failure.UnknownAfterLanding:
                    throw new CommitStateUnknownException(_id, "the server failed after writing");
                case Failure.CancelledInCall:
                    cts.Cancel();
                    throw new OperationCanceledException(cts.Token);
                default:
                    throw new IOException("the connection dropped");
            }
        }
    }

    private static Type ExpectedException(Failure failure) => failure switch
    {
        Failure.Refused => typeof(CommitFailedException),
        Failure.Validation => typeof(CommitValidationException),
        Failure.NoSuchTable => typeof(NoSuchTableException),
        Failure.RestForbidden => typeof(RestForbiddenException),
        Failure.CancelledBetweenAttempts => typeof(TaskCanceledException),
        Failure.Unknown or Failure.UnknownAfterLanding => typeof(CommitStateUnknownException),
        Failure.CancelledInCall => typeof(OperationCanceledException),
        Failure.IOErrorInCall => typeof(IOException),
        Failure.RestOtherError => typeof(RestCatalogException),
        _ => throw new ArgumentOutOfRangeException(nameof(failure)),
    };

    private async Task<List<string>> RowsAsync() =>
        await RowLevelRows.ReadAsync((await _inner.LoadTableAsync(_id)).Metadata, Resolver, lineage: false);

    /// <summary>The table's data and delete files on disk: every file outside its metadata directory.</summary>
    private List<string> Files() =>
        Directory.EnumerateFiles(_warehouse, "*", SearchOption.AllDirectories)
            .Where(f => !f.Split(Path.DirectorySeparatorChar).Contains("metadata"))
            .OrderBy(f => f, StringComparer.Ordinal)
            .ToList();

    /// <summary>The manifests and manifest lists under the table, as local paths.</summary>
    private List<string> MetadataFiles() =>
        Directory.EnumerateFiles(Path.Combine(_warehouse, "db", "t", "metadata"), "*.avro")
            .Select(Path.GetFullPath).OrderBy(f => f, StringComparer.Ordinal).ToList();

    /// <summary>
    /// What the commit left of its manifests and manifest lists (#1176): nothing the table names is gone; after a known
    /// failure nothing new is left; otherwise at most the one attempt whose outcome is unknown, its list and manifests.
    /// </summary>
    private async Task AssertMetadataLeftAsync(List<string> before, bool knownFailure)
    {
        var metadata = (await _inner.LoadTableAsync(_id)).Metadata;
        var io = new LocationFileSystem(Resolver);
        var referenced = new HashSet<string>(StringComparer.Ordinal);
        foreach (var snapshot in metadata.Snapshots)
        {
            referenced.Add(LocalPath(snapshot.ManifestList));
            foreach (var manifest in await Iceberg.Manifest.ManifestIO.ReadManifestListAsync(io, snapshot.ManifestList))
                referenced.Add(LocalPath(manifest.ManifestPath));
        }
        Assert.All(referenced, path => Assert.True(File.Exists(path), $"'{path}' is named by the table and was deleted."));
        var left = MetadataFiles().Except(before).Where(f => !referenced.Contains(f)).ToList();
        if (knownFailure)
            Assert.Empty(left);
        else
            Assert.True(left.Count(f => Path.GetFileName(f).StartsWith("snap-", StringComparison.Ordinal)) <= 1,
                string.Join(", ", left));
    }

    private void AssertNothingLeft(List<string> before)
    {
        // The failure came after the operation had published a file: there was something to clean up.
        Assert.NotEmpty(_fs.Published);
        Assert.All(_fs.Published, path => Assert.False(_fs.Exists(path), $"'{path}' was left behind."));
        Assert.Equal(before, Files());
    }

    private bool IsReferenced(string path)
    {
        var metadata = _inner.LoadTableAsync(_id).GetAwaiter().GetResult().Metadata;
        var plan = new TableScan(metadata, Resolver).PlanFilesAsync().GetAwaiter().GetResult();
        return plan.Tasks.Any(t => LocalPath(t.File.FilePath) == Path.GetFullPath(Path.Combine(_warehouse, path))
            || t.Deletes.Any(d => LocalPath(d.File.FilePath) == Path.GetFullPath(Path.Combine(_warehouse, path))));
    }

    private static string LocalPath(string location) => Path.GetFullPath(TestResolvers.LocalPath(location));

    private static Expression S(string column) => UnboundReference.FromParts(["source", column]);

    private static Expression Lit(string value) => new LiteralExpression(LiteralValue.Of(value));

    private static RecordBatch Rows(params (long Id, string V)[] rows) =>
        RowLevelRows.Batch(rows.Select(r => (r.Id, (string?)r.V, (int?)null)));

    /// <summary>One batch, then <paramref name="failure"/>.</summary>
    private static async IAsyncEnumerable<RecordBatch> Throwing(Exception failure)
    {
        yield return Rows((7, "g"));
        await Task.Yield();
        throw failure;
    }

    /// <summary>One batch, then a cancellation before the next.</summary>
    private static async IAsyncEnumerable<RecordBatch> CancelAfterFirst(CancellationTokenSource cts)
    {
        yield return Rows((7, "g"));
        await Task.Yield();
        cts.Cancel();
        yield return Rows((8, "h"));
    }

    /// <summary>A catalog whose commits go through <see cref="OnCommit"/>, which may fail them before or after the
    /// commit is written.</summary>
    private sealed class FailingCommitCatalog(ICatalog inner) : ValidatingCatalog(inner, null)
    {
        public Func<Func<Task<Table>>, Task<Table>>? OnCommit { get; set; }

        public override Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
            OnCommit is { } hook
                ? hook(() => Inner.CommitTableAsync(baseTable, newMetadata, ct))
                : Inner.CommitTableAsync(baseTable, newMetadata, ct);

        public override Task<Table> CommitTableAsync(
            Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default) =>
            OnCommit is { } hook
                ? hook(() => Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct))
                : Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct);
    }

    /// <summary>
    /// A local file system that records each data or delete file published (its relative path), and can fail a create,
    /// a completion or every delete.
    /// </summary>
    private sealed class RecordingFileSystem(LocalTableFileSystem inner) : ITableFileSystem
    {
        private readonly object _gate = new();
        private readonly List<string> _published = new();

        public List<string> Published
        {
            get { lock (_gate) return _published; }
        }

        public Func<string, bool>? FailCreate { get; set; }

        public Func<string, bool>? FailComplete { get; set; }

        public bool FailDeletes { get; set; }

        /// <summary>Fails a write to a file, given its path and how many files have been created.</summary>
        public Func<string, int, bool>? FailWrite { get; set; }

        /// <summary>Fails the disposal of a file, given its path and whether it was published.</summary>
        public Func<string, bool, bool>? FailDispose { get; set; }

        private int _createdCount;

        public bool Exists(string path) => inner.ExistsAsync(path).AsTask().GetAwaiter().GetResult();

        public PathNameConstraints PathConstraints => inner.PathConstraints;

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) =>
            inner.ListAsync(prefix, cancellationToken);

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) =>
            inner.OpenReadAsync(path, cancellationToken);

        public async ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default)
        {
            if (FailCreate?.Invoke(path) == true)
                throw new IOException($"Injected: cannot create '{path}'.");
            var file = await inner.CreateAsync(path, overwrite, cancellationToken);
            return IsTableFile(path) ? new Recorded(this, path, file, Interlocked.Increment(ref _createdCount)) : file;
        }

        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) =>
            FailDeletes ? throw new IOException($"Injected: cannot delete '{path}'.") : inner.DeleteAsync(path, cancellationToken);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) =>
            inner.ExistsAsync(path, cancellationToken);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) =>
            inner.ReadAllBytesAsync(path, cancellationToken);

        public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
            inner.TryWriteAllBytesAsync(path, data, cancellationToken);

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
            inner.WriteAllBytesAsync(path, data, cancellationToken);

        private static bool IsTableFile(string path) => !path.Replace('\\', '/').Split('/').Contains("metadata");

        private sealed class Recorded(RecordingFileSystem owner, string path, ISequentialFile file, int number) : ISequentialFile
        {
            private bool _published;

            public long Position => file.Position;

            public ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
                owner.FailWrite?.Invoke(path, number) == true
                    ? throw new IOException($"Injected: cannot write '{path}'.")
                    : file.WriteAsync(data, cancellationToken);

            public ValueTask FlushAsync(CancellationToken cancellationToken = default) => file.FlushAsync(cancellationToken);

            public async ValueTask CompleteAsync(CancellationToken cancellationToken = default)
            {
                if (owner.FailComplete?.Invoke(path) == true)
                    throw new IOException($"Injected: cannot publish '{path}'.");
                await file.CompleteAsync(cancellationToken);
                _published = true;
                lock (owner._gate)
                    owner._published.Add(path);
            }

            public async ValueTask DisposeAsync()
            {
                await file.DisposeAsync();
                if (owner.FailDispose?.Invoke(path, _published) == true)
                    throw new IOException($"Injected: disposing '{path}' failed.");
            }

            public void Dispose()
            {
                file.Dispose();
                if (owner.FailDispose?.Invoke(path, _published) == true)
                    throw new IOException($"Injected: disposing '{path}' failed.");
            }
        }
    }
}
