// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <see cref="RewriteFiles"/>: a <c>replace</c> snapshot, as Iceberg Java's <c>RewriteFiles</c> commits one (#1129).
/// Every commit goes through the validating catalog, so the metadata is also checked against Java's builder rules.
/// </summary>
public class RewriteFilesTests : IDisposable
{
    private const string Data = "s3://bucket/db/t/data/";
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rewrite-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public RewriteFilesTests()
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

    private static DataFile File(string name, long rows = 10, long size = 1000) => new()
    {
        FilePath = Data + name + ".parquet",
        RecordCount = rows,
        FileSizeInBytes = size,
    };

    private async Task<ValidatingFileSystemCatalog> CreateAsync(params string[] files)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        await catalog.CreateTableAsync(_id, _schema, properties: TestCatalogs.FormatVersion(2));
        if (files.Length > 0)
        {
            var append = new AppendFiles(_resolver);
            foreach (string name in files)
                append.AppendFile(File(name));
            await append.CommitAsync(catalog, _id);
        }
        return catalog;
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    /// <summary>The live data files of the current snapshot, by location.</summary>
    private async Task<Dictionary<string, ManifestEntry>> LiveDataFilesAsync(TableMetadata md)
    {
        var io = TestResolvers.Io(_fs);
        var snapshot = Current(md);
        var live = new Dictionary<string, ManifestEntry>(StringComparer.Ordinal);
        foreach (var manifest in await ManifestIO.ReadManifestListAsync(io, snapshot.ManifestList))
        {
            if (manifest.Content != ManifestContent.Data)
                continue;
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(io, md, snapshot, manifest, default))
            {
                if (entry.Status != ManifestEntryStatus.Deleted)
                    live.Add(entry.DataFile.FilePath, entry);
            }
        }
        return live;
    }

    [Fact]
    public async Task ARewrite_ReplacesFiles_InAReplaceSnapshot()
    {
        var catalog = await CreateAsync("a", "b", "c");

        var table = await new RewriteFiles(_resolver)
            .DeleteFile(File("a")).DeleteFile(File("b")).AddFile(File("ab", rows: 20, size: 1800))
            .CommitAsync(catalog, _id);

        var summary = Current(table.Metadata).Summary;
        Assert.Equal("replace", summary["operation"]);
        Assert.Equal("1", summary["added-data-files"]);
        Assert.Equal("2", summary["deleted-data-files"]);
        Assert.Equal("20", summary["added-records"]);
        Assert.Equal("20", summary["deleted-records"]);
        Assert.Equal("30", summary["total-records"]);
        var live = await LiveDataFilesAsync(table.Metadata);
        Assert.Equal([Data + "ab.parquet", Data + "c.parquet"], live.Keys.OrderBy(k => k, StringComparer.Ordinal));
    }

    [Fact]
    public async Task AFileDeletedAndAddedAgain_KeepsItsLocation_WithTheNewEntry()
    {
        var catalog = await CreateAsync("a");
        var refreshed = File("a") with
        {
            ValueCounts = new Dictionary<int, long> { [1] = 10 },
            NullValueCounts = new Dictionary<int, long> { [1] = 0 },
        };

        var table = await new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(refreshed)
            .UseSequenceNumber(7).CommitAsync(catalog, _id);

        var entry = Assert.Single(await LiveDataFilesAsync(table.Metadata)).Value;
        Assert.Equal(ManifestEntryStatus.Added, entry.Status);
        Assert.Equal(7, entry.SequenceNumber);
        Assert.Equal(10, entry.DataFile.ValueCounts![1]);
        Assert.Equal("10", Current(table.Metadata).Summary["total-records"]);
    }

    [Fact]
    public async Task ARewriteThatDeletesNothing_IsRefused_AsJavaRefusesIt()
    {
        var catalog = await CreateAsync("a");

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new RewriteFiles(_resolver).AddFile(File("b")).CommitAsync(catalog, _id));
        Assert.Contains("Files to delete cannot be empty", ex.Message);
    }

    [Fact]
    public async Task DeletingAFileTheTableDoesNotHold_IsRefused()
    {
        var catalog = await CreateAsync("a");

        await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(File("gone")).AddFile(File("b")).CommitAsync(catalog, _id));
        Assert.Single((await catalog.LoadTableAsync(_id)).Metadata.Snapshots);
    }

    [Fact]
    public void DeleteFiles_CannotBeRewrittenYet()
    {
        var delete = File("pos-a") with { Content = FileContent.PositionDeletes, ReferencedDataFile = Data + "a.parquet" };
        var rewrite = new RewriteFiles(_resolver);
        Assert.Throws<ArgumentException>(() => rewrite.DeleteFile(delete));
        Assert.Throws<ArgumentException>(() => rewrite.AddFile(delete));
    }

    [Fact]
    public async Task ANewDeleteForAReplacedFile_FailsTheRewrite_UnlessItCameBeforeTheStart()
    {
        var catalog = await CreateAsync("a", "b");
        var delete = new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = Data + "pos-a.parquet",
            RecordCount = 1,
            FileSizeInBytes = 100,
            ReferencedDataFile = Data + "a.parquet",
        };
        long before = (await catalog.LoadTableAsync(_id)).Metadata.CurrentSnapshotId!.Value;
        await new RowDelta(_resolver).AddDeletes(delete).CommitAsync(catalog, _id);

        // Read before the delete: the rows it deletes would come back in the replacement.
        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2")).ValidateFromSnapshot(before)
                .CommitAsync(catalog, _id));
        Assert.Contains("found new delete for replaced data file", ex.Message);

        // Without a starting snapshot every delete in the history counts, as in Java.
        await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2")).CommitAsync(catalog, _id));

        // A rewrite of another file, or one that read the table after the delete, goes ahead.
        long after = (await catalog.LoadTableAsync(_id)).Metadata.CurrentSnapshotId!.Value;
        await new RewriteFiles(_resolver).DeleteFile(File("b")).AddFile(File("b2")).ValidateFromSnapshot(before)
            .CommitAsync(catalog, _id);
        var table = await new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2"))
            .ValidateFromSnapshot(after).CommitAsync(catalog, _id);
        Assert.Equal("replace", Current(table.Metadata).Summary["operation"]);
    }

    [Fact]
    public async Task AChosenSnapshotIdAndSequenceNumber_NumberTheRewrite()
    {
        var catalog = await CreateAsync("a");

        var table = await new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("b"))
            .UseSnapshotId(4242).UseSequenceNumber(9).CommitAsync(catalog, _id);

        var snapshot = Current(table.Metadata);
        Assert.Equal((4242L, 9L), (snapshot.SnapshotId, snapshot.SequenceNumber));
    }

    [Fact]
    public async Task ARetry_AppliesTheRewriteToTheNewerTable()
    {
        var catalog = await CreateAsync("a");
        var rewrite = new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2"));
        var stale = (await catalog.LoadTableAsync(_id)).Metadata;
        await rewrite.ApplyAsync(stale);

        // Another writer appends; the rewrite's retry keeps that file.
        await new AppendFiles(_resolver).AppendFile(File("c")).CommitAsync(catalog, _id);
        var table = await rewrite.CommitAsync(catalog, _id);

        var live = await LiveDataFilesAsync(table.Metadata);
        Assert.Equal([Data + "a2.parquet", Data + "c.parquet"], live.Keys.OrderBy(k => k, StringComparer.Ordinal));
    }
}
