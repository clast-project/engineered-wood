// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>The bounded-concurrency file operations a drop or purge runs.</summary>
public class TableFilesTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"iceberg-tablefiles-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public TableFilesTests()
    {
        Directory.CreateDirectory(_dir);
        _fs = new LocalTableFileSystem(_dir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    private static DataFile Data(string name) =>
        new() { FilePath = $"s3://bucket/t/data/{name}.parquet", RecordCount = 10, FileSizeInBytes = 100 };

    /// <summary>
    /// A purge's delete pass holds only the manifests it is working through: a worker reads its next manifest only
    /// once it has visited every file of the current one, so with every worker busy no further manifest is read
    /// (#1027).
    /// </summary>
    [Fact]
    public async Task ContentFiles_AreVisitedWithAtMost16ManifestsRead()
    {
        var counting = new CountingFileSystem(_fs);
        var resolver = TestResolvers.For(counting, _dir);
        var ops = new TestTableOps(resolver);
        var md = TableMetadata.Create(_schema, location: Path.Combine(_dir, "t"));
        for (var i = 0; i < 20; i++)
            md = await ops.AppendFilesAsync(md, [Data($"f{i}")]); // a manifest per append
        var fs = new LocationFileSystem(resolver);
        var found = await TableFiles.MetadataFilesAsync(fs, md, strict: true, default);
        Assert.Equal(20, found.Manifests.Count);

        counting.Reads = 0;
        var visiting = 0;
        var visited = 0;
        var allBusy = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var run = TableFiles.ForEachContentFileAsync(fs, md, found.Manifests, skipMissing: false, async (_, _) =>
        {
            if (Interlocked.Increment(ref visiting) == 16)
                allBusy.SetResult(true);
            await release.Task.ConfigureAwait(false);
            Interlocked.Increment(ref visited);
        }, default).AsTask();

        Assert.Same(allBusy.Task, await Task.WhenAny(allBusy.Task, Task.Delay(TimeSpan.FromSeconds(30))));
        await Task.Delay(200);
        Assert.Equal(16, counting.Reads);

        release.SetResult(true);
        await run;
        Assert.Equal(20, counting.Reads);
        Assert.Equal(20, Volatile.Read(ref visited));
    }

    /// <summary>
    /// Deletion vectors share a Puffin file, several of them in one manifest: the file is visited once for that
    /// manifest, not once for each vector.
    /// </summary>
    [Fact]
    public async Task AFileAManifestListsTwice_IsVisitedOnceForIt()
    {
        var resolver = TestResolvers.For(_fs);
        var ops = new TestTableOps(resolver);
        var md = TableMetadata.Create(_schema, location: Path.Combine(_dir, "dv"), formatVersion: 3);
        md = await new TestTableOps(resolver).AppendFilesAsync(md, [Data("a"), Data("b")]);
        DataFile Dv(string target, long offset) => new()
        {
            Content = FileContent.PositionDeletes, FilePath = "s3://bucket/t/data/dvs.puffin", FileFormat = FileFormat.Puffin,
            RecordCount = 1, FileSizeInBytes = 200, ReferencedDataFile = target,
            ContentOffset = offset, ContentSizeInBytes = 30,
        };
        md = await ops.AppendDeleteFilesAsync(md, [Dv(Data("a").FilePath, 4), Dv(Data("b").FilePath, 40)]);
        var fs = new LocationFileSystem(resolver);
        var found = await TableFiles.MetadataFilesAsync(fs, md, strict: true, default);

        var visits = new System.Collections.Concurrent.ConcurrentBag<string>();
        await TableFiles.ForEachContentFileAsync(fs, md, found.Manifests, skipMissing: false, (file, _) =>
        {
            visits.Add(file);
            return default;
        }, default);

        Assert.Single(visits, f => f.EndsWith("dvs.puffin", StringComparison.Ordinal));
        Assert.Equal(3, visits.Count);
    }

    /// <summary>
    /// A manifest that disappears while it is being read, which a backend such as S3 reports in its own way rather
    /// than as <see cref="FileNotFoundException"/>, is skipped when missing manifests are; a read that fails while
    /// the manifest is still there is not.
    /// </summary>
    [Fact]
    public async Task AManifestThatDisappearsDuringItsRead_IsSkippedWhenAsked()
    {
        var failing = new CountingFileSystem(_fs) { VanishOnRead = true };
        var resolver = TestResolvers.For(failing, _dir);
        var ops = new TestTableOps(resolver);
        var md = TableMetadata.Create(_schema, location: Path.Combine(_dir, "t"));
        md = await ops.AppendFilesAsync(md, [Data("a")]);
        md = await ops.AppendFilesAsync(md, [Data("b")]);
        var fs = new LocationFileSystem(resolver);
        var found = await TableFiles.MetadataFilesAsync(fs, md, strict: true, default);

        // The first manifest still fails while it is present.
        failing.FailOn = found.Manifests[0].Entry.ManifestPath;
        failing.VanishOnRead = false;
        await Assert.ThrowsAsync<IOException>(() => TableFiles.ForEachContentFileAsync(
            fs, md, found.Manifests, skipMissing: true, (_, _) => default, default).AsTask());

        // It vanishes as it is read: skipped, and the other manifest is still visited.
        failing.VanishOnRead = true;
        var visits = new System.Collections.Concurrent.ConcurrentBag<string>();
        await TableFiles.ForEachContentFileAsync(fs, md, found.Manifests, skipMissing: true, (file, _) =>
        {
            visits.Add(file);
            return default;
        }, default);
        Assert.Single(visits);
    }

    /// <summary>
    /// Counts reads. A read of <see cref="FailOn"/> fails with an exception that is not
    /// <see cref="FileNotFoundException"/>, as S3's does; with <see cref="VanishOnRead"/> the file is deleted first,
    /// as if a concurrent expiry had removed it during the read.
    /// </summary>
    private sealed class CountingFileSystem(LocalTableFileSystem fs) : ITableFileSystem
    {
        private int _reads;

        public int Reads { get => Volatile.Read(ref _reads); set => Volatile.Write(ref _reads, value); }
        public string? FailOn { get; set; }
        public bool VanishOnRead { get; set; }

        public async ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _reads);
            if (FailOn is not null && FailOn.EndsWith(path.Replace('\\', '/'), StringComparison.Ordinal))
            {
                if (VanishOnRead)
                    await fs.DeleteAsync(path, cancellationToken).ConfigureAwait(false);
                throw new IOException($"The backend could not read {path}.");
            }
            return await fs.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
        }

        public PathNameConstraints PathConstraints => fs.PathConstraints;
        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) => fs.ListAsync(prefix, cancellationToken);
        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) => fs.OpenReadAsync(path, cancellationToken);
        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) => fs.CreateAsync(path, overwrite, cancellationToken);
        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) => fs.DeleteAsync(path, cancellationToken);
        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => fs.ExistsAsync(path, cancellationToken);
        public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => fs.TryWriteAllBytesAsync(path, data, cancellationToken);
        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => fs.WriteAllBytesAsync(path, data, cancellationToken);
    }

    [Fact]
    public async Task Cancellation_WaitsForTheDeletesAlreadyStarted()
    {
        var fs = new BlockingFileSystem(blockFirst: 16);
        using var cts = new CancellationTokenSource();
        var files = Enumerable.Range(0, 40).Select(i => $"f{i}").ToList();

        var run = TableFiles.DeleteAsync(fs, files, cts.Token).AsTask();
        Assert.Same(fs.AllBlocked.Task, await Task.WhenAny(fs.AllBlocked.Task, Task.Delay(TimeSpan.FromSeconds(30))));
        cts.Cancel();

        // Every slot is taken by a delete that has not finished, so the call must not return yet.
        await Task.Delay(200);
        Assert.False(run.IsCompleted);

        fs.Release.SetResult(true);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
        Assert.Equal(16, fs.Started);
        Assert.Equal(fs.Started, fs.Finished);
    }

    /// <summary>
    /// The first 15 deletes block and the 16th fails, all while the call is starting its workers on this thread, so
    /// the failure is recorded before any worker can take another file. A failure further into the list cannot be
    /// asserted on this way: the worker that claimed it can be descheduled before starting it while the others
    /// work through every other file, which the contract allows.
    /// </summary>
    [Fact]
    public async Task AFailure_StopsNewDeletes_AndIsWhatIsThrown()
    {
        var fs = new BlockingFileSystem(blockFirst: 15) { FailOn = "f15" };
        var files = Enumerable.Range(0, 200).Select(i => $"f{i}").ToList();

        var run = TableFiles.DeleteAsync(fs, files, default).AsTask();
        fs.Release.SetResult(true);
        var ex = await Assert.ThrowsAsync<IOException>(() => run);

        Assert.Contains("f15", ex.Message);
        Assert.Equal(16, fs.Started);
        Assert.Equal(fs.Started, fs.Finished);
    }

    /// <summary>
    /// Blocks the first <c>blockFirst</c> deletes until <see cref="Release"/> is set, ignoring cancellation as a
    /// slow backend would; fails the delete of <see cref="FailOn"/>.
    /// </summary>
    private sealed class BlockingFileSystem(int blockFirst) : ITableFileSystem
    {
        private int _started;
        private int _finished;

        public TaskCompletionSource<bool> AllBlocked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public string? FailOn { get; init; }
        public int Started => Volatile.Read(ref _started);
        public int Finished => Volatile.Read(ref _finished);

        public async ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default)
        {
            var n = Interlocked.Increment(ref _started);
            try
            {
                if (path == FailOn)
                    throw new IOException($"Cannot delete {path}.");
                if (n <= blockFirst)
                {
                    if (n == blockFirst)
                        AllBlocked.SetResult(true);
                    await Release.Task.ConfigureAwait(false);
                }
                else
                {
                    await Task.Yield();
                }
            }
            finally
            {
                Interlocked.Increment(ref _finished);
            }
        }

        public PathNameConstraints PathConstraints => throw new NotSupportedException();
        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }
}
