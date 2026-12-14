// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// A Hadoop-layout commit whose create-if-absent write of <c>v&lt;N+1&gt;.metadata.json</c> does not say what happened
/// (#1181). It lands and then throws, as a dropped connection does; or it lands and then reports "already exists", as
/// S3's and Azure's SDKs do when they retry a PUT whose reply was lost (#1178). The store reads the version back:
/// this commit's bytes are a commit, another writer's a lost race, and anything else an unknown outcome.
/// </summary>
public sealed class HadoopLostReplyTests : IDisposable
{
    private static readonly CommitRetryOptions Retry = new(3, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-lost-reply-{Guid.NewGuid():N}");
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");
    private readonly FlakyFileSystem _fs;
    private readonly ValidatingFileSystemCatalog _catalog;

    public HadoopLostReplyTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new FlakyFileSystem(new LocalTableFileSystem(_warehouse));
        _catalog = TestResolvers.Catalog(_fs, _warehouse);
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    public enum Reply
    {
        /// <summary>The version is written; the write then throws an I/O error (the reply was lost).</summary>
        LandedThenThrew,

        /// <summary>The version is written; the write then reports it already exists (an SDK retried the PUT).</summary>
        LandedThenAlreadyExists,

        /// <summary>Nothing is written, and the write throws.</summary>
        NotLandedThenThrew,

        /// <summary>Another writer's version is there, and the write throws.</summary>
        RivalThenThrew,

        /// <summary>Another writer's version is there, and the write reports it already exists: a real lost race.</summary>
        RivalThenAlreadyExists,

        /// <summary>The write reports "already exists", and the version is gone by the time it is read back.</summary>
        AlreadyExistsThenGone,

        /// <summary>The version is written and reported as existing, and reading it back fails.</summary>
        LandedThenUnreadable,

        /// <summary>The version is written, and the caller's cancellation ends the write.</summary>
        LandedThenCancelled,
    }

    /// <summary>What a direct commit to the catalog ends as, for each reply, and whether the table then holds it.</summary>
    [Theory]
    [InlineData(Reply.LandedThenThrew, null, true)]
    [InlineData(Reply.LandedThenAlreadyExists, null, true)]
    [InlineData(Reply.NotLandedThenThrew, typeof(CommitStateUnknownException), false)]
    [InlineData(Reply.RivalThenThrew, typeof(CommitFailedException), false)]
    [InlineData(Reply.RivalThenAlreadyExists, typeof(CommitFailedException), false)]
    [InlineData(Reply.AlreadyExistsThenGone, typeof(CommitFailedException), false)]
    [InlineData(Reply.LandedThenUnreadable, typeof(CommitStateUnknownException), true)]
    [InlineData(Reply.LandedThenCancelled, typeof(OperationCanceledException), true)]
    public async Task ACommitWhoseReplyIsUnclear_IsSettledByReadingTheVersionBack(Reply reply, Type? expected, bool landed)
    {
        var table = await CreateAsync();
        var change = new PropertiesUpdate(table.Metadata).Set("marker", "mine").Apply();
        using var cts = new CancellationTokenSource();
        _fs.Arm(reply, cts);

        var thrown = await Record.ExceptionAsync(() => _catalog.CommitTableAsync(table, change, cts.Token));

        if (expected is null)
            Assert.Null(thrown);
        else
            Assert.IsType(expected, thrown);
        if (thrown is CommitStateUnknownException unknown)
            Assert.NotNull(unknown.InnerException);
        // A cancellation is the write's own, rethrown without a read-back.
        if (reply == Reply.LandedThenCancelled)
            Assert.Same(_fs.Cancellation, thrown);
        var loaded = await _catalog.LoadTableAsync(_id);
        Assert.Equal(landed, loaded.Metadata.Properties.TryGetValue("marker", out var marker) && marker == "mine");
    }

    /// <summary>
    /// The issue's case end to end: an append whose commit lands and is reported as "already exists". Before the fix
    /// the retry found its own snapshot, failed validation, and its cleanup deleted the committed data file.
    /// </summary>
    [Theory]
    [InlineData(Reply.LandedThenAlreadyExists)]
    [InlineData(Reply.LandedThenThrew)]
    public async Task AnAppendWhoseCommitLandedUnclearly_IsCommittedOnce(Reply reply)
    {
        await CreateAsync();
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);
        await table.AppendAsync([RowLevelRows.Batch([(1L, (string?)"a", (int?)null)])]);
        _fs.Arm(reply, null);

        await table.AppendAsync([RowLevelRows.Batch([(2L, (string?)"b", (int?)null)])], retry: Retry);

        var metadata = (await _catalog.LoadTableAsync(_id)).Metadata;
        Assert.Equal(2, metadata.Snapshots.Count);
        Assert.Equal(2, (await RowLevelRows.ReadAsync(metadata, _catalog.Resolver, lineage: false)).Count);
    }

    /// <summary>The same through <see cref="FileSystemTables"/>, which commits through the same store.</summary>
    [Fact]
    public async Task AFileSystemTablesCommitThatLandedUnclearly_IsCommittedOnce()
    {
        var tables = new FileSystemTables(_catalog.Resolver);
        string location = new Uri(Path.Combine(_warehouse, "loose")).AbsoluteUri;
        await tables.CreateTableAsync(location, RowLevelRows.Schema(false), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(2));
        _fs.Arm(Reply.LandedThenAlreadyExists, null);

        var committed = await tables.CommitWithRetryAsync(location,
            (metadata, _) => new ValueTask<TableMetadata>(new PropertiesUpdate(metadata).Set("marker", "mine").Apply()),
            Retry);

        Assert.Equal("mine", committed.Metadata.Properties["marker"]);
        Assert.Equal("mine", (await tables.LoadTableAsync(location)).Metadata.Properties["marker"]);
    }

    /// <summary>A create of version 1 that lands and is reported as "already exists" is the table it created.</summary>
    [Fact]
    public async Task ACreateThatLandedButWasReportedAsExisting_IsCreated()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        _fs.Arm(Reply.LandedThenAlreadyExists, null);

        var created = await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(false), PartitionSpec.Unpartitioned);

        Assert.Equal(created.Metadata.TableUuid, (await _catalog.LoadTableAsync(_id)).Metadata.TableUuid);
    }

    /// <summary>A create of version 1 refused because another table's is there is still refused.</summary>
    [Fact]
    public async Task ACreateRefusedForAnotherTablesVersion_IsStillRefused()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        _fs.Arm(Reply.RivalThenAlreadyExists, null);

        await Assert.ThrowsAsync<TableAlreadyExistsException>(
            () => _catalog.CreateTableAsync(_id, RowLevelRows.Schema(false), PartitionSpec.Unpartitioned));
    }

    private async Task<Table> CreateAsync()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        return await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(false), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(3));
    }

    /// <summary>A local file system whose next create of a version file answers as <see cref="Reply"/> says.</summary>
    private sealed class FlakyFileSystem(LocalTableFileSystem inner) : ITableFileSystem
    {
        private Reply? _reply;
        private CancellationTokenSource? _cts;
        private string? _unreadable;

        /// <summary>The cancellation the armed write threw.</summary>
        public OperationCanceledException? Cancellation { get; private set; }

        public void Arm(Reply reply, CancellationTokenSource? cts) => (_reply, _cts) = (reply, cts);

        public PathNameConstraints PathConstraints => inner.PathConstraints;

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken ct = default) => inner.ListAsync(prefix, ct);

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken ct = default) => inner.OpenReadAsync(path, ct);

        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken ct = default) =>
            inner.CreateAsync(path, overwrite, ct);

        public ValueTask DeleteAsync(string path, CancellationToken ct = default) => inner.DeleteAsync(path, ct);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken ct = default) => inner.ExistsAsync(path, ct);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken ct = default)
        {
            if (path == _unreadable)
            {
                _unreadable = null;
                throw new IOException($"Injected: cannot read '{path}'.");
            }
            return inner.ReadAllBytesAsync(path, ct);
        }

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken ct = default) =>
            inner.WriteAllBytesAsync(path, data, ct);

        public async ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken ct = default)
        {
            if (_reply is not { } reply || !path.EndsWith(".metadata.json", StringComparison.Ordinal))
                return await inner.TryWriteAllBytesAsync(path, data, ct);
            _reply = null;

            switch (reply)
            {
                case Reply.LandedThenThrew:
                    await inner.TryWriteAllBytesAsync(path, data, ct);
                    throw new IOException("Injected: the connection dropped.");
                case Reply.LandedThenAlreadyExists:
                    await inner.TryWriteAllBytesAsync(path, data, ct);
                    return false;
                case Reply.NotLandedThenThrew:
                    throw new IOException("Injected: the connection dropped.");
                case Reply.RivalThenThrew:
                    await inner.TryWriteAllBytesAsync(path, Rival(data), ct);
                    throw new IOException("Injected: the connection dropped.");
                case Reply.RivalThenAlreadyExists:
                    await inner.TryWriteAllBytesAsync(path, Rival(data), ct);
                    return false;
                case Reply.AlreadyExistsThenGone:
                    return false;
                case Reply.LandedThenUnreadable:
                    await inner.TryWriteAllBytesAsync(path, data, ct);
                    _unreadable = path;
                    return false;
                case Reply.LandedThenCancelled:
                    await inner.TryWriteAllBytesAsync(path, data, ct);
                    _cts!.Cancel();
                    throw Cancellation = new OperationCanceledException(_cts.Token);
                default:
                    throw new ArgumentOutOfRangeException(nameof(reply));
            }
        }

        /// <summary>Another writer's version: the same metadata, but not the same bytes.</summary>
        private static byte[] Rival(ReadOnlyMemory<byte> data)
        {
            var text = System.Text.Encoding.UTF8.GetString(data.ToArray());
            return System.Text.Encoding.UTF8.GetBytes(text.Replace("\"mine\"", "\"theirs\"") + " ");
        }
    }
}
