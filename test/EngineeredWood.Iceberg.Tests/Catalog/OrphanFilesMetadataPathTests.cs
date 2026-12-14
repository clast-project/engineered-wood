// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.IO.Compression;
using System.Text;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// Orphan-file removal over a <c>write.metadata.path</c> outside the table (#1173). Java 1.12 lists such a directory
/// only when it is passed as the location, and accepts any location. EW accepts the directory the property names, or
/// once named (from the metadata files the log reaches), and refuses one another table's metadata files are in too.
/// <c>InMemoryCatalog</c> writes no metadata file, so a test that needs one (another table's, or an earlier version of
/// this one's) writes it, as a metastore catalog would.
/// </summary>
public sealed class OrphanFilesMetadataPathTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"iceberg-orphans-mdpath-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");
    private readonly TableIdentifier _other = new(Namespace.Of("db"), "u");

    public OrphanFilesMetadataPathTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
        _resolver = TestResolvers.For(_fs);
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
    }

    private static IDisposable Later() => OperationClock.Fix(DateTimeOffset.UtcNow.AddDays(10));

    private string Uri(params string[] parts) => new Uri(Path.Combine([_root, .. parts])).AbsoluteUri;

    private string Local(params string[] parts) => Path.GetFullPath(Path.Combine([_root, .. parts]));

    private static string LocalOf(string location) => TestResolvers.LocalPath(location);

    private static Dictionary<string, string> MetadataPath(string value) => new() { ["write.metadata.path"] = value };

    private string Write(params string[] parts)
    {
        string path = Local(parts);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllBytes(path, [1, 2, 3]);
        return Uri(parts);
    }

    /// <summary>A catalog with table <c>db.t</c>, its <c>write.metadata.path</c> set to <paramref name="metadataPath"/>,
    /// and one appended file.</summary>
    private async Task<ValidatingCatalog> CatalogAsync(string metadataPath)
    {
        var catalog = TestCatalogs.InMemory(Uri("wh"), _resolver);
        await catalog.CreateNamespaceAsync(_id.Namespace);
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: MetadataPath(metadataPath));
        await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);
        return catalog;
    }

    /// <summary>Writes <paramref name="metadata"/> as a metadata file <c>&lt;directory&gt;/&lt;name&gt;</c>, gzip-compressed
    /// when asked.</summary>
    private static void WriteMetadataFile(string path, TableMetadata metadata, bool gzip = false)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        var json = Encoding.UTF8.GetBytes(IcebergJsonSerializer.Serialize(metadata));
        if (!gzip)
        {
            File.WriteAllBytes(path, json);
            return;
        }
        using var file = File.Create(path);
        using var stream = new GZipStream(file, CompressionLevel.Fastest);
        stream.Write(json, 0, json.Length);
    }

    private static List<string> Names(IEnumerable<string> files) =>
        files.Select(f => Path.GetFileName(LocalOf(f))!).OrderBy(n => n, StringComparer.Ordinal).ToList();

    [Fact]
    public async Task TheConfiguredDirectory_OutsideTheTable_IsSwept_WhenItIsTheLocation()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        string stray = Write("meta", "stray-m0.avro");
        string strayList = Write("meta", "snap-1-1-abandoned.avro");
        Write("meta", "_tmp", "hidden.avro");
        var table = await catalog.LoadTableAsync(_id);
        var snapshot = table.Metadata.Snapshots.Single();

        OrphanFilesResult result;
        using (Later())
            result = await new DeleteOrphanFiles(_resolver).Location(Uri("meta")).ExecuteAsync(catalog, _id);

        Assert.Equal(["snap-1-1-abandoned.avro", "stray-m0.avro"], Names(result.DeletedFiles));
        Assert.Empty(result.FailedDeletes);
        Assert.False(File.Exists(LocalOf(stray)));
        Assert.False(File.Exists(LocalOf(strayList)));
        Assert.True(File.Exists(LocalOf(snapshot.ManifestList)));
        var manifests = await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), snapshot.ManifestList);
        Assert.All(manifests, m => Assert.True(File.Exists(LocalOf(m.ManifestPath)), m.ManifestPath));
    }

    [Fact]
    public async Task ByDefault_OnlyTheTablesLocationIsListed_AsInJava()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        Write("meta", "stray-m0.avro");
        string orphan = Write("wh", "db", "t", "data", "orphan.parquet");

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(_resolver).PlanAsync(catalog, _id);

        Assert.Equal([orphan], plan.OrphanFiles);
    }

    [Theory]
    [InlineData("meta")]
    [InlineData("meta", "sub")]
    public async Task OutsideTheTable_TheStoreIsListedOnce(params string[] location)
    {
        var catalog = await CatalogAsync(Uri("meta"));
        Write("meta", "stray-m0.avro");
        string nested = Write("meta", "sub", "stray-m1.avro");
        var counting = new CountingFileSystem(_fs);

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(TestResolvers.For(counting, _root)).Location(Uri(location))
                .PlanAsync(catalog, _id);

        Assert.Contains(nested, plan.OrphanFiles);
        Assert.Equal(1, counting.Listings);
    }

    [Fact]
    public async Task ASubdirectoryOfTheConfiguredDirectory_IsAccepted_AndListsOnlyThere()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        Write("meta", "stray-m0.avro");
        string nested = Write("meta", "sub", "stray-m1.avro");

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(_resolver).Location(Uri("meta", "sub")).PlanAsync(catalog, _id);

        Assert.Equal([nested], plan.OrphanFiles);
    }

    [Fact]
    public async Task ALocationOutsideBothTheTableAndThePath_IsRefused()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        Write("elsewhere", "stray-m0.avro");

        var ex = await Assert.ThrowsAsync<ArgumentException>(() =>
            new DeleteOrphanFiles(_resolver).Location(Uri("elsewhere")).PlanAsync(catalog, _id));
        Assert.Contains("write.metadata.path", ex.Message);
        // A sibling whose name only starts like the directory's is not under it.
        await Assert.ThrowsAsync<ArgumentException>(() =>
            new DeleteOrphanFiles(_resolver).Location(Uri("meta-other")).PlanAsync(catalog, _id));
    }

    [Fact]
    public async Task ADirectoryAnotherTablesMetadataFileIsIn_IsRefused_AndNothingIsDeleted()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        await catalog.CreateTableAsync(_other, TableSchema, Spec, properties: MetadataPath(Uri("meta")));
        var other = await new AppendFiles(_resolver).AppendFile(F3).CommitAsync(catalog, _other);
        // A metastore catalog writes each version's metadata file under the directory too.
        WriteMetadataFile(Local("meta", $"00001-{Guid.NewGuid()}.metadata.json"), other.Metadata);
        string otherList = other.Metadata.Snapshots.Single().ManifestList;
        string stray = Write("meta", "stray-m0.avro");

        InvalidOperationException ex;
        using (Later())
            ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta")).ExecuteAsync(catalog, _id));

        Assert.Contains(other.Metadata.TableUuid, ex.Message);
        Assert.True(File.Exists(LocalOf(otherList)));
        Assert.True(File.Exists(LocalOf(stray)));
    }

    [Fact]
    public async Task AnotherTablesMetadataFile_RefusesTheRemoval_WhateverItsAge_AndFromASubdirectory()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        await catalog.CreateTableAsync(_other, TableSchema, Spec, properties: MetadataPath(Uri("meta")));
        var other = await catalog.LoadTableAsync(_other);
        string file = Local("meta", $"00000-{Guid.NewGuid()}.metadata.json");
        WriteMetadataFile(file, other.Metadata);
        // Newer than the cutoff, so never a candidate itself.
        File.SetLastWriteTimeUtc(file, DateTime.UtcNow.AddDays(30));
        Write("meta", "sub", "stray-m0.avro");

        using (Later())
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta")).PlanAsync(catalog, _id));
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta", "sub")).PlanAsync(catalog, _id));
        }
    }

    [Fact]
    public async Task AGzippedMetadataFile_IsRead()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        var table = await catalog.LoadTableAsync(_id);
        await catalog.CreateTableAsync(_other, TableSchema, Spec, properties: MetadataPath(Uri("other-meta")));
        var other = await catalog.LoadTableAsync(_other);
        // This table's own earlier version, trimmed from its log: kept by the check, and an orphan.
        string own = Local("meta", $"00000-{Guid.NewGuid()}.gz.metadata.json");
        WriteMetadataFile(own, table.Metadata, gzip: true);

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(_resolver).Location(Uri("meta")).PlanAsync(catalog, _id);
        Assert.Equal([Path.GetFileName(own)], Names(plan.OrphanFiles));

        WriteMetadataFile(Local("meta", "00001-x.metadata.json.gz"), other.Metadata, gzip: true);
        using (Later())
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta")).PlanAsync(catalog, _id));
    }

    [Fact]
    public async Task AMetadataFileThatCannotBeRead_RefusesTheRemoval()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        File.WriteAllText(Local("meta", "00001-broken.metadata.json"), "{ not json");

        using (Later())
        {
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta")).PlanAsync(catalog, _id));
            Assert.Contains("00001-broken.metadata.json", ex.Message);
        }
    }

    [Fact]
    public async Task AHiddenMetadataFile_IsNotChecked()
    {
        var catalog = await CatalogAsync(Uri("meta"));
        await catalog.CreateTableAsync(_other, TableSchema, Spec, properties: MetadataPath(Uri("meta")));
        WriteMetadataFile(Local("meta", "_staging", "00001-x.metadata.json"), (await catalog.LoadTableAsync(_other)).Metadata);
        string stray = Write("meta", "stray-m0.avro");

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(_resolver).Location(Uri("meta")).PlanAsync(catalog, _id);

        Assert.Equal([stray], plan.OrphanFiles);
    }

    [Fact]
    public async Task AHiddenDirectoryGivenAsTheLocation_IsCheckedForAnotherTable()
    {
        // Hidden relative to the configured directory, but listed as the location itself, so its files could be
        // deleted: the check must see them as the listing does.
        var catalog = await CatalogAsync(Uri("meta"));
        await catalog.CreateTableAsync(_other, TableSchema, Spec, properties: MetadataPath(Uri("meta")));
        var other = await catalog.LoadTableAsync(_other);
        WriteMetadataFile(Local("meta", "_other", "00000-x.metadata.json"), other.Metadata);
        string stray = Write("meta", "_other", "stray-m0.avro");

        InvalidOperationException ex;
        using (Later())
            ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta", "_other")).ExecuteAsync(catalog, _id));

        Assert.Contains(other.Metadata.TableUuid, ex.Message);
        Assert.True(File.Exists(LocalOf(stray)));
    }

    /// <summary>
    /// The property moved from <c>meta1</c> to <c>meta2</c> after the first append. The current metadata's log names the
    /// version written before the move, which sets <c>meta1</c>, so <c>meta1</c> may be swept.
    /// </summary>
    private async Task<(ValidatingCatalog Catalog, Snapshot First)> MovedAsync(bool gzip = false, string[]? to = null)
    {
        var catalog = await CatalogAsync(Uri("meta1"));
        var before = await catalog.LoadTableAsync(_id);
        // Java's spelling of a gzip-compressed metadata file.
        string logged = gzip ? Uri("meta1", $"00000-{Guid.NewGuid()}.gz.metadata.json") : before.MetadataLocation!;
        WriteMetadataFile(LocalOf(logged), before.Metadata, gzip);
        await catalog.CommitWithRetryAsync(_id, (md, _) => new ValueTask<TableMetadata>(
            new PropertiesUpdate(md).Set("write.metadata.path", Uri(to ?? ["meta2"])).Apply() with
            {
                MetadataLog = [new MetadataLogEntry(before.Metadata.LastUpdatedMs, logged)],
            }));
        await new AppendFiles(_resolver).AppendFile(F3).CommitAsync(catalog, _id);
        return (catalog, before.Metadata.Snapshots.Single());
    }

    [Fact]
    public async Task ADirectoryThePropertyNamedBefore_IsSwept_AndItsReferencedFilesKept()
    {
        var (catalog, first) = await MovedAsync();
        string stray = Write("meta1", "stray-m0.avro");

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(_resolver).Location(Uri("meta1")).PlanAsync(catalog, _id);

        Assert.Equal([stray], plan.OrphanFiles);
        Assert.True(File.Exists(LocalOf(first.ManifestList)));
    }

    [Fact]
    public async Task AGzippedLoggedMetadataFile_IsFollowed_AndTheDirectoryItNamesSwept()
    {
        var (catalog, first) = await MovedAsync(gzip: true);
        string stray = Write("meta1", "stray-m0.avro");

        OrphanFilesPlan plan;
        using (Later())
            plan = await new DeleteOrphanFiles(_resolver).Location(Uri("meta1")).PlanAsync(catalog, _id);

        Assert.Equal([stray], plan.OrphanFiles);
        Assert.True(File.Exists(LocalOf(first.ManifestList)));
    }

    [Fact]
    public async Task AFileExpiryLeftInTheFormerDirectory_IsCollected()
    {
        var (catalog, first) = await MovedAsync();
        await new DeleteFiles(_resolver).DeleteFile(F1.FilePath).CommitAsync(catalog, _id);

        // Expiry keeps the first snapshot's list, as it is outside both the table and the current directory.
        var expired = await new ExpireSnapshots(_resolver).ExpireSnapshotId(first.SnapshotId).CommitAsync(catalog, _id);
        Assert.Contains(first.ManifestList, expired.FilesOutsideTable);
        Assert.True(File.Exists(LocalOf(first.ManifestList)));

        OrphanFilesResult result;
        using (Later())
            result = await new DeleteOrphanFiles(_resolver).Location(Uri("meta1")).ExecuteAsync(catalog, _id);

        Assert.Contains(first.ManifestList, result.DeletedFiles);
        Assert.False(File.Exists(LocalOf(first.ManifestList)));
        // The version file the log names is kept.
        var table = await catalog.LoadTableAsync(_id);
        Assert.All(table.Metadata.MetadataLog, e => Assert.True(File.Exists(LocalOf(e.MetadataFile)), e.MetadataFile));
    }

    [Fact]
    public async Task ADirectoryNamedOnlyInMetadataTheLogNoLongerReaches_IsRefused()
    {
        var catalog = await CatalogAsync(Uri("meta1"));
        await catalog.CommitWithRetryAsync(_id, (md, _) =>
            new ValueTask<TableMetadata>(new PropertiesUpdate(md).Set("write.metadata.path", Uri("meta2")).Apply()));
        Write("meta1", "stray-m0.avro");

        await Assert.ThrowsAsync<ArgumentException>(() =>
            new DeleteOrphanFiles(_resolver).Location(Uri("meta1")).PlanAsync(catalog, _id));
    }

    [Fact]
    public async Task TheFormerDirectory_IsCheckedForAnotherTable_Too()
    {
        var (catalog, _) = await MovedAsync();
        await catalog.CreateTableAsync(_other, TableSchema, Spec, properties: MetadataPath(Uri("meta1")));
        WriteMetadataFile(Local("meta1", "00000-u.metadata.json"), (await catalog.LoadTableAsync(_other)).Metadata);

        using (Later())
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta1")).PlanAsync(catalog, _id));
    }

    [Fact]
    public async Task NestedDirectories_AFileIsJudgedHiddenFromTheInnermostItLiesIn()
    {
        // meta1 then meta1/_cur: a file in _cur is hidden from meta1 but not from _cur, which owns it too.
        var (catalog, _) = await MovedAsync(to: ["meta1", "_cur"]);
        await catalog.CreateTableAsync(_other, TableSchema, Spec, properties: MetadataPath(Uri("meta1", "_cur")));
        WriteMetadataFile(Local("meta1", "_cur", "00000-u.metadata.json"), (await catalog.LoadTableAsync(_other)).Metadata);
        Write("meta1", "_cur", "sub", "stray-m0.avro");

        using (Later())
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                new DeleteOrphanFiles(_resolver).Location(Uri("meta1", "_cur", "sub")).PlanAsync(catalog, _id));
    }

    /// <summary>Counts the listings it is asked for.</summary>
    private sealed class CountingFileSystem(LocalTableFileSystem fs) : ITableFileSystem
    {
        private int _listings;

        public int Listings => _listings;

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _listings);
            return fs.ListAsync(prefix, cancellationToken);
        }

        public PathNameConstraints PathConstraints => fs.PathConstraints;
        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) => fs.DeleteAsync(path, cancellationToken);
        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) => fs.OpenReadAsync(path, cancellationToken);
        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) => fs.CreateAsync(path, overwrite, cancellationToken);
        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => fs.ExistsAsync(path, cancellationToken);
        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) => fs.ReadAllBytesAsync(path, cancellationToken);
        public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => fs.TryWriteAllBytesAsync(path, data, cancellationToken);
        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => fs.WriteAllBytesAsync(path, data, cancellationToken);
    }

    [Theory]
    [InlineData("v1.metadata.json", true)]
    [InlineData("00001-abc.metadata.json", true)]
    [InlineData("00001-abc.gz.metadata.json", true)]
    [InlineData("00001-abc.metadata.json.gz", true)]
    [InlineData("snap-1-1-abc.avro", false)]
    [InlineData("abc-m0.avro", false)]
    [InlineData("version-hint.text", false)]
    public void MetadataFileNames(string name, bool expected) =>
        Assert.Equal(expected, DeleteOrphanFiles.IsMetadataFileName(name));
}
