// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>The bounded-concurrency file operations a drop or purge runs.</summary>
public class TableFilesTests
{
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

    [Fact]
    public async Task AFailure_StopsNewDeletes_AndIsWhatIsThrown()
    {
        var fs = new BlockingFileSystem(blockFirst: 0) { FailOn = "f3" };
        var files = Enumerable.Range(0, 200).Select(i => $"f{i}").ToList();

        var ex = await Assert.ThrowsAsync<IOException>(() => TableFiles.DeleteAsync(fs, files, default).AsTask());

        Assert.Contains("f3", ex.Message);
        Assert.True(fs.Started < files.Count);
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
