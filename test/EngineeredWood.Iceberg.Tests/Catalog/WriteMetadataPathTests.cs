// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// <c>write.metadata.path</c> per catalog kind (#1172). Iceberg Java 1.12's metastore catalogs (<c>InMemoryCatalog</c>,
/// Hive, JDBC, REST) write manifests, manifest lists and partition statistics files under it; its Hadoop catalog refuses
/// metadata that sets it. The REST catalog is covered against Java's own server in <c>RestInteropTests</c>, and the
/// location rule itself against Java in <see cref="MetadataPathOracleTests"/>.
/// </summary>
public sealed class WriteMetadataPathTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"iceberg-metadata-path-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public WriteMetadataPathTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
        _resolver = TestResolvers.For(_fs);
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
    }

    private string Uri(params string[] parts) => new Uri(Path.Combine([_root, .. parts])).AbsoluteUri;

    private string Local(params string[] parts) => Path.GetFullPath(Path.Combine([_root, .. parts]));

    private static string LocalOf(string location) => TestResolvers.LocalPath(location);

    /// <summary>The names of the files directly in <paramref name="directory"/>, or none when it does not exist.</summary>
    private static List<string> FilesIn(string directory) =>
        Directory.Exists(directory)
            ? Directory.GetFiles(directory).Select(f => Path.GetFileName(f)!).OrderBy(n => n, StringComparer.Ordinal).ToList()
            : [];

    private async Task<ValidatingCatalog> InMemoryAsync(IReadOnlyDictionary<string, string>? properties = null, int formatVersion = 2)
    {
        var catalog = TestCatalogs.InMemory(Uri("wh"), _resolver);
        await catalog.CreateNamespaceAsync(_id.Namespace);
        var all = TestCatalogs.FormatVersion(formatVersion).ToDictionary(p => p.Key, p => p.Value);
        foreach (var pair in properties ?? new Dictionary<string, string>())
            all[pair.Key] = pair.Value;
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: all);
        return catalog;
    }

    private static Dictionary<string, string> MetadataPath(string value) => new() { ["write.metadata.path"] = value };

    private async Task<List<ManifestListEntry>> ManifestsAsync(TableMetadata md) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId).ManifestList);

    [Fact]
    public async Task InAMetastoreCatalog_ManifestsAndManifestListsGoUnderTheProperty()
    {
        // Trailing slashes are stripped, as Java's LocationUtil.stripTrailingSlash strips them.
        var catalog = await InMemoryAsync(MetadataPath(Uri("elsewhere", "meta") + "//"));

        var table = await new AppendFiles(_resolver).AppendFile(F1).AppendFile(F3).CommitAsync(catalog, _id);

        var snapshot = table.Metadata.Snapshots.Single();
        Assert.Equal(Local("elsewhere", "meta"), Path.GetDirectoryName(LocalOf(snapshot.ManifestList)));
        Assert.StartsWith(Uri("elsewhere", "meta") + "/snap-", snapshot.ManifestList, StringComparison.Ordinal);
        var manifests = await ManifestsAsync(table.Metadata);
        Assert.All(manifests, m => Assert.StartsWith(Uri("elsewhere", "meta") + "/", m.ManifestPath, StringComparison.Ordinal));
        Assert.Empty(FilesIn(Local("wh", "db", "t", "metadata")));
        Assert.Equal(1 + manifests.Count, FilesIn(Local("elsewhere", "meta")).Count);
        // The catalog's own metadata location follows it too, as Java's metastore catalogs write the metadata JSON there.
        Assert.StartsWith(Uri("elsewhere", "meta") + "/", table.MetadataLocation, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WithoutTheProperty_MetadataFilesGoUnderTheTablesMetadataDirectory()
    {
        var catalog = await InMemoryAsync();

        var table = await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);

        Assert.Equal(Local("wh", "db", "t", "metadata"), Path.GetDirectoryName(LocalOf(table.Metadata.Snapshots.Single().ManifestList)));
        Assert.Equal(2, FilesIn(Local("wh", "db", "t", "metadata")).Count);
    }

    [Fact]
    public async Task RewrittenMergedAndReplacedManifests_AllGoUnderTheProperty()
    {
        var props = MetadataPath(Uri("meta"));
        props[SnapshotProducer.MinCountToMergeProperty] = "2";
        var catalog = await InMemoryAsync(props);
        var meta = Uri("meta") + "/";

        // Merge at commit.
        await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);
        var merged = await new AppendFiles(_resolver).MergeManifests().AppendFile(F2).CommitAsync(catalog, _id);
        var afterMerge = await ManifestsAsync(merged.Metadata);
        Assert.Single(afterMerge);
        Assert.StartsWith(meta, afterMerge[0].ManifestPath, StringComparison.Ordinal);

        // A manifest rewritten because a file left it.
        var deleted = await new DeleteFiles(_resolver).DeleteFile(F1.FilePath).CommitAsync(catalog, _id);
        Assert.All(await ManifestsAsync(deleted.Metadata), m => Assert.StartsWith(meta, m.ManifestPath, StringComparison.Ordinal));

        // RewriteManifests.
        await new AppendFiles(_resolver).AppendFile(F3).CommitAsync(catalog, _id);
        var rewritten = await new RewriteManifests(_resolver).ClusterBy(_ => 0).CommitAsync(catalog, _id);
        Assert.Equal("replace", rewritten.Metadata.Snapshots.Single(s => s.SnapshotId == rewritten.Metadata.CurrentSnapshotId).Summary["operation"]);
        Assert.All(await ManifestsAsync(rewritten.Metadata), m => Assert.StartsWith(meta, m.ManifestPath, StringComparison.Ordinal));
        Assert.Empty(FilesIn(Local("wh", "db", "t", "metadata")));
    }

    [Fact]
    public async Task EachCommit_ReadsThePropertyFromItsOwnBase()
    {
        var catalog = await InMemoryAsync(MetadataPath(Uri("a")));
        await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);

        // Moved between commits: the next commit writes under the new value, and the old manifest stays where it was.
        await catalog.CommitWithRetryAsync(_id, (md, _) =>
            new ValueTask<TableMetadata>(new PropertiesUpdate(md).Set("write.metadata.path", Uri("b")).Apply()));
        var table = await new AppendFiles(_resolver).AppendFile(F3).CommitAsync(catalog, _id);
        var manifests = (await ManifestsAsync(table.Metadata)).Select(m => m.ManifestPath).ToList();
        Assert.StartsWith(Uri("b") + "/snap-", table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).ManifestList, StringComparison.Ordinal);
        Assert.Contains(manifests, p => p.StartsWith(Uri("a") + "/", StringComparison.Ordinal));
        Assert.Contains(manifests, p => p.StartsWith(Uri("b") + "/", StringComparison.Ordinal));

        // Removed: back under <location>/metadata.
        await catalog.CommitWithRetryAsync(_id, (md, _) =>
            new ValueTask<TableMetadata>(new PropertiesUpdate(md).Remove("write.metadata.path").Apply()));
        table = await new AppendFiles(_resolver).AppendFile(F2).CommitAsync(catalog, _id);
        Assert.Equal(Local("wh", "db", "t", "metadata"),
            Path.GetDirectoryName(LocalOf(table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).ManifestList)));
    }

    [Fact]
    public async Task ARetry_PlacesItsManifestListByItsNewBase_AndKeepsTheManifestsItWrote()
    {
        // As Java: a manifest is named once, on the first attempt; each attempt names its manifest list from the
        // refreshed table.
        var catalog = await InMemoryAsync(MetadataPath(Uri("a")));
        var first = (await catalog.LoadTableAsync(_id)).Metadata;
        var moved = new PropertiesUpdate(first).Set("write.metadata.path", Uri("b")).Apply();
        var append = new AppendFiles(_resolver).AppendFile(F1);

        var attempt1 = await append.ApplyAsync(first);
        var attempt2 = await append.ApplyAsync(moved);

        string Manifest(TableMetadata md) => ManifestsAsync(md).Result.Single().ManifestPath;
        Assert.StartsWith(Uri("a") + "/snap-", attempt1.Snapshots.Single().ManifestList, StringComparison.Ordinal);
        Assert.StartsWith(Uri("b") + "/snap-", attempt2.Snapshots.Single().ManifestList, StringComparison.Ordinal);
        Assert.StartsWith(Uri("a") + "/", Manifest(attempt2), StringComparison.Ordinal);
        Assert.Equal(Manifest(attempt1), Manifest(attempt2));
    }

    [Fact]
    public async Task AnEmptyValue_IsRefused_AsJavaRefusesIt()
    {
        var catalog = TestCatalogs.InMemory(Uri("wh"), _resolver);
        await catalog.CreateNamespaceAsync(_id.Namespace);
        var e = await Assert.ThrowsAsync<ArgumentException>(() =>
            catalog.CreateTableAsync(_id, TableSchema, Spec, properties: MetadataPath("")));
        Assert.Contains("path must not be null or empty", e.Message, StringComparison.Ordinal);

        // A table that carries it (from elsewhere) can commit nothing that writes a manifest.
        var md = TableMetadata.Create(TableSchema, Spec, null, Uri("wh", "db", "t"), MetadataPath(""));
        e = await Assert.ThrowsAsync<ArgumentException>(async () => await new AppendFiles(_resolver).AppendFile(F1).ApplyAsync(md));
        Assert.Contains("path must not be null or empty", e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("relative/meta")]
    [InlineData("s3://")]
    public async Task AValueThatIsNoAbsoluteLocation_IsRefused(string value)
    {
        var md = TableMetadata.Create(TableSchema, Spec, null, Uri("wh", "db", "t"), MetadataPath(value));
        var e = await Assert.ThrowsAsync<ArgumentException>(async () => await new AppendFiles(_resolver).AppendFile(F1).ApplyAsync(md));
        Assert.Contains("not an absolute location", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void StripTrailingSlash_IsJavas()
    {
        Assert.Equal("s3://b/m", MetadataFileLocations.StripTrailingSlash("s3://b/m///"));
        Assert.Equal("s3://", MetadataFileLocations.StripTrailingSlash("s3://"));
        Assert.Equal("s3://", MetadataFileLocations.StripTrailingSlash("s3:////"));
        Assert.Equal("", MetadataFileLocations.StripTrailingSlash("/"));
    }

    [Fact]
    public async Task Expiry_DeletesTheExpiredFilesUnderThePath()
    {
        var catalog = await InMemoryAsync(MetadataPath(Uri("meta")));
        await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);
        var first = (await catalog.LoadTableAsync(_id)).Metadata.Snapshots.Single();
        await new DeleteFiles(_resolver).DeleteFile(F1.FilePath).CommitAsync(catalog, _id);
        await new AppendFiles(_resolver).AppendFile(F3).CommitAsync(catalog, _id);
        Assert.True(File.Exists(LocalOf(first.ManifestList)));

        var result = await new ExpireSnapshots(_resolver).ExpireSnapshotId(first.SnapshotId).CommitAsync(catalog, _id);

        Assert.Contains(first.ManifestList, result.DeletedFiles);
        Assert.False(File.Exists(LocalOf(first.ManifestList)));
        // Only the synthetic data file (s3://...) is outside both.
        Assert.Equal([F1.FilePath], result.FilesOutsideTable);
    }

    [Fact]
    public async Task Expiry_StillKeepsFilesOutsideBothTheTableAndThePath()
    {
        var catalog = await InMemoryAsync(MetadataPath(Uri("meta")));
        await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);
        var first = (await catalog.LoadTableAsync(_id)).Metadata.Snapshots.Single();
        await new AppendFiles(_resolver).AppendFile(F3).CommitAsync(catalog, _id);
        // Moved since: the first snapshot's list is now under neither.
        await catalog.CommitWithRetryAsync(_id, (md, _) =>
            new ValueTask<TableMetadata>(new PropertiesUpdate(md).Set("write.metadata.path", Uri("other")).Apply()));

        var result = await new ExpireSnapshots(_resolver).ExpireSnapshotId(first.SnapshotId).CommitAsync(catalog, _id);

        Assert.Contains(first.ManifestList, result.FilesOutsideTable);
        Assert.True(File.Exists(LocalOf(first.ManifestList)));
    }

    [Fact]
    public async Task FileSystemCatalog_RefusesTheProperty_AsJavasHadoopCatalog()
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_id.Namespace);
        var e = await Assert.ThrowsAsync<ArgumentException>(() =>
            catalog.CreateTableAsync(_id, TableSchema, Spec, properties: MetadataPath(Uri("meta"))));
        Assert.StartsWith("Hadoop path-based tables cannot relocate metadata", e.Message, StringComparison.Ordinal);
        Assert.False(await catalog.TableExistsAsync(_id));

        await catalog.CreateTableAsync(_id, TableSchema, Spec);
        e = await Assert.ThrowsAsync<ArgumentException>(() => catalog.CommitWithRetryAsync(_id, (md, _) =>
            new ValueTask<TableMetadata>(new PropertiesUpdate(md).Set("write.metadata.path", Uri("meta")).Apply())));
        Assert.StartsWith("Hadoop path-based tables cannot relocate metadata", e.Message, StringComparison.Ordinal);

        // Its metadata files stay under <location>/metadata.
        var table = await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);
        Assert.EndsWith("/db/t/metadata", Path.GetDirectoryName(LocalOf(table.Metadata.Snapshots.Single().ManifestList))!.Replace('\\', '/'), StringComparison.Ordinal);
    }

    [Fact]
    public async Task FileSystemTables_RefusesTheProperty_ButLoadsATableThatHasIt_AndLetsACommitRemoveIt()
    {
        var tables = new FileSystemTables(_resolver);
        string location = Uri("t");
        var e = await Assert.ThrowsAsync<ArgumentException>(() =>
            tables.CreateTableAsync(location, TableSchema, Spec, properties: MetadataPath(Uri("meta"))));
        Assert.StartsWith("Hadoop path-based tables cannot relocate metadata", e.Message, StringComparison.Ordinal);

        // Written with the property by a writer that allows it (as the UniForm converter does).
        await new FileSystemTables(_resolver, allowsWriteMetadataPath: true)
            .CreateTableAsync(location, TableSchema, Spec, properties: MetadataPath(Uri("meta")));
        var loaded = await tables.LoadTableAsync(location);
        Assert.Equal(Uri("meta"), loaded.Metadata.Properties["write.metadata.path"]);

        // Nothing can be committed while it is set, as in Java; removing it can.
        var append = new AppendFiles(_resolver).AppendFile(F1);
        await Assert.ThrowsAsync<ArgumentException>(() => append.CommitAsync(tables, location));
        var removed = await tables.CommitWithRetryAsync(location, (md, _) =>
            new ValueTask<TableMetadata>(new PropertiesUpdate(md).Remove("write.metadata.path").Apply()));
        Assert.False(removed.Metadata.Properties.ContainsKey("write.metadata.path"));
        var committed = await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(tables, location);
        Assert.Equal(Local("t", "metadata"), Path.GetDirectoryName(LocalOf(committed.Metadata.Snapshots.Single().ManifestList)));
    }

    [Fact]
    public async Task AProducerThatIgnoresTheProperty_WritesUnderTheTablesMetadataDirectory()
    {
        // The UniForm converter's path: the Hadoop layout, whatever Delta sets.
        var tables = new FileSystemTables(_resolver, allowsWriteMetadataPath: true);
        string location = Uri("t");
        await tables.CreateTableAsync(location, TableSchema, Spec, properties: MetadataPath(Uri("meta")));

        var append = new AppendFiles(_resolver) { IgnoresWriteMetadataPath = true }.AppendFile(F1);
        var table = await append.CommitAsync(tables, location);

        Assert.Equal(Local("t", "metadata"), Path.GetDirectoryName(LocalOf(table.Metadata.Snapshots.Single().ManifestList)));
        Assert.Empty(FilesIn(Local("meta")));
    }
}
