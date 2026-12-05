// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// A snapshot id and sequence number the caller chooses (<c>UseSnapshotId</c>, <c>UseSequenceNumber</c>, #1128), as a
/// converter from another format needs to keep Iceberg's snapshots in step with that format's versions. Every commit
/// goes through the validating catalog, so the metadata is also checked against Iceberg Java's builder rules.
/// </summary>
public class CallerChosenSnapshotTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-chosen-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public CallerChosenSnapshotTests()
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

    private static DataFile File(string name, long rows = 10) => new()
    {
        FilePath = $"s3://bucket/db/t/data/{name}.parquet",
        RecordCount = rows,
        FileSizeInBytes = 1000,
    };

    private async Task<(ValidatingFileSystemCatalog Catalog, Table Table)> CreateAsync(int formatVersion = 2)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var table = await catalog.CreateTableAsync(_id, _schema, properties: TestCatalogs.FormatVersion(formatVersion));
        return (catalog, table);
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    [Fact]
    public async Task AChosenSnapshotId_IsTheCommittedSnapshotsId()
    {
        var (catalog, _) = await CreateAsync();

        var append = new AppendFiles(_resolver).AppendFile(File("a")).UseSnapshotId(4242);
        Assert.Equal(4242, append.SnapshotId);
        var table = await append.CommitAsync(catalog, _id);

        Assert.Equal(4242, table.Metadata.CurrentSnapshotId);
        Assert.Matches(@"/snap-4242-0-[0-9a-f]{32}\.avro$", Current(table.Metadata).ManifestList);
        var manifests = await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), Current(table.Metadata).ManifestList);
        Assert.Equal(4242, Assert.Single(manifests).AddedSnapshotId);
    }

    [Fact]
    public async Task AChosenSnapshotId_TheTableAlreadyHolds_IsRefusedAndNotRetried()
    {
        var (catalog, _) = await CreateAsync();
        await new AppendFiles(_resolver).AppendFile(File("a")).UseSnapshotId(7).CommitAsync(catalog, _id);

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new AppendFiles(_resolver).AppendFile(File("b")).UseSnapshotId(7).CommitAsync(catalog, _id));
        Assert.Contains("already holds a snapshot with that id", ex.Message);
        Assert.Single((await catalog.LoadTableAsync(_id)).Metadata.Snapshots);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-3L)]
    public void ASnapshotIdThatIsNotPositive_IsRefused(long id)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new AppendFiles(_resolver).UseSnapshotId(id));
    }

    [Fact]
    public async Task AChosenSequenceNumber_NumbersTheSnapshotItsManifestsAndItsFiles()
    {
        var (catalog, _) = await CreateAsync();

        var table = await new AppendFiles(_resolver).AppendFile(File("a")).UseSequenceNumber(5).CommitAsync(catalog, _id);

        var snapshot = Current(table.Metadata);
        Assert.Equal(5, snapshot.SequenceNumber);
        Assert.Equal(5, table.Metadata.LastSequenceNumber);
        var io = TestResolvers.Io(_fs);
        var manifest = Assert.Single(await ManifestIO.ReadManifestListAsync(io, snapshot.ManifestList));
        Assert.Equal((5L, 5L), (manifest.SequenceNumber, manifest.MinSequenceNumber));
        var entries = await ManifestIO.ReadSnapshotManifestAsync(io, table.Metadata, snapshot, manifest, default);
        Assert.Equal(5, Assert.Single(entries).SequenceNumber);

        // A commit that chooses none goes on from there.
        table = await new AppendFiles(_resolver).AppendFile(File("b")).CommitAsync(catalog, _id);
        Assert.Equal(6, Current(table.Metadata).SequenceNumber);
    }

    [Fact]
    public async Task SequenceNumberZero_MayNumberTheFirstSnapshotOfATableAtZero()
    {
        var (catalog, _) = await CreateAsync();

        var table = await new AppendFiles(_resolver).AppendFile(File("a")).UseSequenceNumber(0).CommitAsync(catalog, _id);
        Assert.Equal(0, Current(table.Metadata).SequenceNumber);
        Assert.Equal(0, table.Metadata.LastSequenceNumber);

        // But not a later one.
        await Assert.ThrowsAsync<CommitValidationException>(() =>
            new AppendFiles(_resolver).AppendFile(File("b")).UseSequenceNumber(0).CommitAsync(catalog, _id));
        table = await new AppendFiles(_resolver).AppendFile(File("b")).UseSequenceNumber(1).CommitAsync(catalog, _id);
        Assert.Equal(1, Current(table.Metadata).SequenceNumber);
    }

    [Fact]
    public async Task SequenceNumberZero_IsRefusedForASnapshotThatAddsDeleteFiles()
    {
        // Conflict checks over the whole history read only sequence numbers above 0 (a v1 file's), as Iceberg Java's
        // do, so a delete numbered 0 would escape a later overwrite's ValidateNoConflictingDeletes.
        var (catalog, _) = await CreateAsync();
        var data = File("a");
        var delete = new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = "s3://bucket/db/t/data/pos-a.parquet",
            FileFormat = FileFormat.Parquet,
            RecordCount = 2,
            FileSizeInBytes = 600,
            ReferencedDataFile = data.FilePath,
        };

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RowDelta(_resolver).AddRows(data).AddDeletes(delete).UseSequenceNumber(0).CommitAsync(catalog, _id));
        Assert.Contains("delete files at sequence number 0", ex.Message);
        Assert.Empty((await catalog.LoadTableAsync(_id)).Metadata.Snapshots);

        // Numbered 1, it commits.
        var table = await new RowDelta(_resolver).AddRows(data).AddDeletes(delete).UseSequenceNumber(1).CommitAsync(catalog, _id);
        Assert.Equal(1, Current(table.Metadata).SequenceNumber);
    }

    [Fact]
    public async Task AfterSequenceNumberMaxValue_NoSnapshotCanBeAdded_RatherThanOverflowing()
    {
        var (catalog, _) = await CreateAsync();
        var table = await new AppendFiles(_resolver).AppendFile(File("a")).UseSequenceNumber(long.MaxValue).CommitAsync(catalog, _id);
        Assert.Equal(long.MaxValue, table.Metadata.LastSequenceNumber);

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new AppendFiles(_resolver).AppendFile(File("b")).CommitAsync(catalog, _id));
        Assert.Contains("no sequence number is left", ex.Message);
        Assert.Throws<CommitValidationException>(() =>
            TimeTravel.CherryPick(table.Metadata, table.Metadata.CurrentSnapshotId!.Value));
        Assert.Single((await catalog.LoadTableAsync(_id)).Metadata.Snapshots);
    }

    [Theory]
    [InlineData(3L)]
    [InlineData(2L)]
    public async Task ASequenceNumberNotAboveTheLast_IsRefusedAndNotRetried(long chosen)
    {
        var (catalog, _) = await CreateAsync();
        await new AppendFiles(_resolver).AppendFile(File("a")).UseSequenceNumber(3).CommitAsync(catalog, _id);

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new AppendFiles(_resolver).AppendFile(File("b")).UseSequenceNumber(chosen).CommitAsync(catalog, _id));
        Assert.Contains("last sequence number is 3", ex.Message);
        Assert.Single((await catalog.LoadTableAsync(_id)).Metadata.Snapshots);
    }

    [Fact]
    public async Task ARetry_KeepsTheChosenNumbers_AndIsRefusedOnceAnotherWriterPassesTheSequenceNumber()
    {
        var (catalog, table) = await CreateAsync();

        var append = new AppendFiles(_resolver).AppendFile(File("a")).UseSnapshotId(100).UseSequenceNumber(3);
        var first = await append.ApplyAsync(table.Metadata);

        // Another writer commits first, at sequence number 1: the retry still commits at 3, as snapshot 100.
        var other = await new AppendFiles(_resolver).AppendFile(File("b")).CommitAsync(catalog, _id);
        var second = await append.ApplyAsync(other.Metadata);
        Assert.Equal((100L, 3L), (Current(first).SnapshotId, Current(first).SequenceNumber));
        Assert.Equal((100L, 3L), (Current(second).SnapshotId, Current(second).SequenceNumber));
        Assert.Equal(other.Metadata.CurrentSnapshotId, Current(second).ParentSnapshotId);

        // A writer that reaches 3 first leaves no room for it.
        var late = new AppendFiles(_resolver).AppendFile(File("c")).UseSequenceNumber(3);
        await new AppendFiles(_resolver).AppendFile(File("d")).UseSequenceNumber(3).CommitAsync(catalog, _id);
        var reloaded = await catalog.LoadTableAsync(_id);
        await Assert.ThrowsAsync<CommitValidationException>(() => late.ApplyAsync(reloaded.Metadata).AsTask());
    }

    [Fact]
    public async Task AChosenSequenceNumber_IsRefusedOnAFormatVersion1Table()
    {
        var (catalog, _) = await CreateAsync(formatVersion: 1);

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new AppendFiles(_resolver).AppendFile(File("a")).UseSequenceNumber(4).CommitAsync(catalog, _id));
        Assert.Contains("format version 1", ex.Message);
    }

    [Fact]
    public async Task EveryProducer_TakesTheChosenNumbers()
    {
        var (catalog, _) = await CreateAsync();
        var a = File("a");
        var table = await new AppendFiles(_resolver).AppendFile(a).UseSnapshotId(11).UseSequenceNumber(10).CommitAsync(catalog, _id);
        var b = File("b");
        table = await new OverwriteFiles(_resolver).DeleteFile(a).AddFile(b)
            .UseSnapshotId(21).UseSequenceNumber(20).CommitAsync(catalog, _id);
        Assert.Equal((21L, 20L), (Current(table.Metadata).SnapshotId, Current(table.Metadata).SequenceNumber));
        table = await new RowDelta(_resolver).AddRows(File("c"))
            .UseSnapshotId(31).UseSequenceNumber(30).CommitAsync(catalog, _id);
        Assert.Equal((31L, 30L), (Current(table.Metadata).SnapshotId, Current(table.Metadata).SequenceNumber));
        table = await new DeleteFiles(_resolver).DeleteFile(b.FilePath)
            .UseSnapshotId(41).UseSequenceNumber(40).CommitAsync(catalog, _id);
        Assert.Equal((41L, 40L), (Current(table.Metadata).SnapshotId, Current(table.Metadata).SequenceNumber));
    }

    [Fact]
    public async Task TheChosenNumbers_CannotChangeOnceApplied()
    {
        var (_, table) = await CreateAsync();
        var append = new AppendFiles(_resolver).AppendFile(File("a"));
        await append.ApplyAsync(table.Metadata);

        Assert.Throws<InvalidOperationException>(() => append.UseSnapshotId(5));
        Assert.Throws<InvalidOperationException>(() => append.UseSequenceNumber(5));
    }
}
