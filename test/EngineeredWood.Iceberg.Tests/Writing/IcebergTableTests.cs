// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary><see cref="IcebergTable.AppendAsync(IEnumerable{RecordBatch}, string?, CommitRetryOptions?, CancellationToken)"/>:
/// rows written with <see cref="IcebergDataFileWriter"/> and committed by a fast append, through a lineage-validating
/// catalog.</summary>
public sealed class IcebergTableTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_icetable_" + Guid.NewGuid().ToString("N"));
    private readonly LocalTableFileSystem _fs;
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public IcebergTableTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _catalog = TestCatalogs.FileSystem(_fs);
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    private async Task<IcebergTable> CreateAsync(int formatVersion)
    {
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var created = await _catalog.CreateTableAsync(_id, WriterRows.Schema());
        if (formatVersion == 3)
            await _catalog.CommitTableAsync(created, created.Metadata with { FormatVersion = 3, NextRowId = 0 });
        return new IcebergTable(_catalog, _id, _catalog.Resolver);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AppendAsync_CommitsTheRowsAsOneAppend(int formatVersion)
    {
        var table = await CreateAsync(formatVersion);

        var first = await table.AppendAsync([WriterRows.Batch(0, 30), WriterRows.Batch(30, 20)]);
        var second = await table.AppendAsync([WriterRows.Batch(50, 5)]);

        var metadata = second.Table.Metadata;
        Assert.Equal(second.SnapshotId, metadata.CurrentSnapshotId);
        Assert.Equal(first.SnapshotId, metadata.Snapshots.Single(s => s.SnapshotId == second.SnapshotId).ParentSnapshotId);
        var snapshot = metadata.Snapshots.Single(s => s.SnapshotId == second.SnapshotId);
        Assert.Equal("append", snapshot.Summary["operation"]);
        Assert.Equal("55", snapshot.Summary["total-records"]);
        Assert.Equal(formatVersion == 3 ? 55 : null, metadata.NextRowId);
        Assert.Equal(formatVersion == 3 ? (50, 5) : (null, null), (snapshot.FirstRowId, snapshot.AddedRows));

        var live = await new TestTableOps(_catalog.Resolver).ListDataFilesAsync(metadata);
        Assert.Equal(first.AddedFiles.Concat(second.AddedFiles).Select(f => f.FilePath).OrderBy(p => p),
            live.Select(f => f.FilePath).OrderBy(p => p));
    }

    [Fact]
    public async Task AppendAsync_ToABranch_LeavesMainAlone()
    {
        var table = await CreateAsync(3);
        var main = await table.AppendAsync([WriterRows.Batch(0, 10)]);

        var audit = await table.AppendAsync([WriterRows.Batch(10, 4)], branch: "audit");

        Assert.Equal(main.SnapshotId, audit.Table.Metadata.CurrentSnapshotId);
        Assert.Equal(audit.SnapshotId, audit.Table.Metadata.Refs["audit"].SnapshotId);
        Assert.Equal(14, audit.Table.Metadata.NextRowId);
    }

    /// <summary>Yields <paramref name="first"/>, lets <paramref name="meanwhile"/> change the table, then yields
    /// <paramref name="second"/>: another writer acting while the rows are being written.</summary>
    private static async IAsyncEnumerable<RecordBatch> WithChangeBetween(RecordBatch first, Func<Task> meanwhile, RecordBatch second)
    {
        yield return first;
        await meanwhile();
        yield return second;
    }

    /// <summary>The files are written for the spec the table had when the append began; a partition field another
    /// writer adds meanwhile does not apply to them (Copilot on #1073).</summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AppendAsync_KeepsTheSpecItsFilesWereWrittenFor(int formatVersion)
    {
        var table = await CreateAsync(formatVersion);

        var result = await table.AppendAsync(WithChangeBetween(WriterRows.Batch(0, 10), async () =>
        {
            var loaded = await _catalog.LoadTableAsync(_id);
            await _catalog.CommitTableAsync(loaded, new PartitionSpecUpdate(loaded.Metadata).AddField("id", Transform.Bucket(4)).Apply());
        }, WriterRows.Batch(10, 5)));

        var metadata = result.Table.Metadata;
        Assert.NotEqual(0, metadata.DefaultSpecId);
        var manifest = Assert.Single(await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), Current(metadata).ManifestList));
        Assert.Equal(0, manifest.PartitionSpecId);
        Assert.Equal("15", Current(metadata).Summary["total-records"]);
    }

    /// <summary>A table dropped and re-created while the rows are written is another table: it does not get them
    /// (Copilot on #1073).</summary>
    [Fact]
    public async Task AppendAsync_ToATableReCreatedMeanwhile_IsRefused()
    {
        var table = await CreateAsync(2);

        await Assert.ThrowsAsync<CommitValidationException>(() => table.AppendAsync(WithChangeBetween(WriterRows.Batch(0, 10), async () =>
        {
            await _catalog.DropTableAsync(_id);
            await _catalog.CreateTableAsync(_id, WriterRows.Schema());
        }, WriterRows.Batch(10, 5))));

        Assert.Null((await table.LoadAsync()).Metadata.CurrentSnapshotId);
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    [Fact]
    public async Task AppendAsync_OfNoRows_CommitsNothing()
    {
        var table = await CreateAsync(3);
        await Assert.ThrowsAsync<ArgumentException>(() => table.AppendAsync(System.Array.Empty<RecordBatch>()));
        Assert.Null((await table.LoadAsync()).Metadata.CurrentSnapshotId);
    }
}
