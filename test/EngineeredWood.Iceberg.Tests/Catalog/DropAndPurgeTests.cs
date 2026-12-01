// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// A drop or purge deletes what the table's metadata references, not what a listing of its directory finds, as
/// Iceberg Java's purge does (#983).
/// </summary>
public class DropAndPurgeTests : IDisposable
{
    private readonly string _warehouse;
    private readonly LocalTableFileSystem _fs;
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TestTableOps _ops;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _t;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public DropAndPurgeTests()
    {
        _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-purge-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _catalog = TestCatalogs.FileSystem(_fs);
        _ops = new TestTableOps(TestResolvers.For(_fs));
        _t = new TableIdentifier(_ns, "t");
    }

    public void Dispose()
    {
        if (Directory.Exists(_warehouse))
            Directory.Delete(_warehouse, recursive: true);
    }

    /// <summary>A data file written under <paramref name="location"/>'s <c>data/</c> directory.</summary>
    private static DataFile WriteDataFile(string location, string name)
    {
        var path = $"{location}/data/{name}.parquet";
        var local = TestResolvers.LocalPath(path);
        Directory.CreateDirectory(Path.GetDirectoryName(local)!);
        File.WriteAllText(local, "data");
        return new DataFile { FilePath = path, RecordCount = 1, FileSizeInBytes = 4 };
    }

    private static bool Exists(string location) => File.Exists(TestResolvers.LocalPath(location));

    /// <summary>Creates the namespace and a table <paramref name="id"/> holding one data file.</summary>
    private async Task<(Table Table, DataFile Data)> CreateWithDataAsync(TableIdentifier id, string name = "a")
    {
        if (!await _catalog.NamespaceExistsAsync(_ns))
            await _catalog.CreateNamespaceAsync(_ns);
        var created = await _catalog.CreateTableAsync(id, _schema);
        var data = WriteDataFile(created.Location, name);
        var table = await _catalog.CommitTableAsync(created, await _ops.AppendFilesAsync(created.Metadata, [data]));
        return (table, data);
    }

    private static string ManifestList(Table table) => table.Metadata.Snapshots.Single().ManifestList;

    private async Task<string> ManifestAsync(Table table) =>
        (await ManifestIO.ReadManifestListAsync(new LocationFileSystem(TestResolvers.For(_fs)),
            ManifestList(table))).Single().ManifestPath;

    [Fact]
    public async Task Purge_DeletesWhatTheMetadataReferences_AndNoUnreferencedFile()
    {
        var (table, data) = await CreateWithDataAsync(_t);
        var manifestList = ManifestList(table);
        var manifest = await ManifestAsync(table);
        var stray = WriteDataFile(table.Location, "stray"); // under the directory, referenced by nothing

        var result = await _catalog.PurgeTableAsync(_t);

        Assert.False(await _catalog.TableExistsAsync(_t));
        Assert.False(Exists(data.FilePath));
        Assert.False(Exists(manifestList));
        Assert.False(Exists(manifest));
        Assert.True(Exists(stray.FilePath));
        Assert.Equal(3, result.DeletedFileCount);
        Assert.Empty(result.FilesOutsideTable);
    }

    [Fact]
    public async Task Drop_KeepsDataFiles_AndDeletesTheManifests()
    {
        var (table, data) = await CreateWithDataAsync(_t);
        var manifestList = ManifestList(table);
        var manifest = await ManifestAsync(table);

        await _catalog.DropTableAsync(_t);

        Assert.False(await _catalog.TableExistsAsync(_t));
        Assert.True(Exists(data.FilePath));
        Assert.False(Exists(manifestList));
        Assert.False(Exists(manifest));
    }

    /// <summary>
    /// Rewrites <paramref name="file"/>'s reference to <paramref name="location"/> in place, ending it with a
    /// separator (the same length, so the Avro stays well-formed): it then names a prefix, not a file (#984).
    /// </summary>
    private static void EndWithSeparator(string file, string location)
    {
        var bytes = File.ReadAllBytes(TestResolvers.LocalPath(file));
        var from = System.Text.Encoding.UTF8.GetBytes(location);
        var at = -1;
        for (var i = 0; i + from.Length <= bytes.Length && at < 0; i++)
            if (bytes.AsSpan(i, from.Length).SequenceEqual(from))
                at = i;
        Assert.True(at >= 0, $"'{location}' is not in '{file}' as plain bytes.");
        bytes[at + from.Length - 1] = (byte)'/';
        File.WriteAllBytes(TestResolvers.LocalPath(file), bytes);
    }

    [Fact]
    public async Task Purge_OfAReferenceThatNamesNoFile_ThrowsBeforeDeletingAnything()
    {
        var (table, data) = await CreateWithDataAsync(_t);
        EndWithSeparator(await ManifestAsync(table), data.FilePath);

        var ex = await Assert.ThrowsAsync<FormatException>(() => _catalog.PurgeTableAsync(_t));

        Assert.Contains("not the location of a file", ex.Message);
        Assert.True(await _catalog.TableExistsAsync(_t));
        Assert.True(Exists(data.FilePath));
        Assert.True(Exists(ManifestList(table)));
    }

    [Fact]
    public async Task Drop_SkipsAReferenceThatNamesNoFile()
    {
        var (table, _) = await CreateWithDataAsync(_t);
        var manifest = await ManifestAsync(table);
        EndWithSeparator(ManifestList(table), manifest);

        await _catalog.DropTableAsync(_t);

        Assert.False(await _catalog.TableExistsAsync(_t));
        Assert.False(Exists(ManifestList(table)));
        Assert.True(Exists(manifest)); // named only by a reference that is not its location
    }

    [Fact]
    public async Task Purge_LeavesAFileOutsideTheTable_AndReportsIt()
    {
        if (!await _catalog.NamespaceExistsAsync(_ns))
            await _catalog.CreateNamespaceAsync(_ns);
        var created = await _catalog.CreateTableAsync(_t, _schema);
        var elsewhere = WriteDataFile(_catalog.Warehouse.Combine("db/other").ToString(), "shared");
        await _catalog.CommitTableAsync(created, await _ops.AppendFilesAsync(created.Metadata, [elsewhere]));

        var result = await _catalog.PurgeTableAsync(_t);

        Assert.True(Exists(elsewhere.FilePath));
        Assert.Equal([elsewhere.FilePath], result.FilesOutsideTable);
    }

    [Fact]
    public async Task Purge_WithAMissingManifest_ThrowsAndLeavesTheTable_ButADropStillWorks()
    {
        var (table, data) = await CreateWithDataAsync(_t);
        File.Delete(TestResolvers.LocalPath(await ManifestAsync(table)));

        await Assert.ThrowsAsync<FileNotFoundException>(() => _catalog.PurgeTableAsync(_t));
        Assert.True(await _catalog.TableExistsAsync(_t));
        Assert.True(Exists(data.FilePath));
        Assert.True(Exists(ManifestList(table)));

        await _catalog.DropTableAsync(_t);
        Assert.False(await _catalog.TableExistsAsync(_t));
        Assert.False(Exists(ManifestList(table)));
    }

    [Fact]
    public async Task Purge_DeletesTheFilesOfEveryManifest_AcrossSnapshots()
    {
        var (table, a) = await CreateWithDataAsync(_t);
        var b = WriteDataFile(table.Location, "b");
        var md = await _ops.OverwriteFilesAsync(table.Metadata, [a], [b]); // a is now also a DELETED entry
        table = await _catalog.CommitTableAsync(table, md);
        var c = WriteDataFile(table.Location, "c");
        table = await _catalog.CommitTableAsync(table, await _ops.AppendFilesAsync(table.Metadata, [c]));
        var fs = new LocationFileSystem(TestResolvers.For(_fs));
        var manifests = new HashSet<string>();
        foreach (var snapshot in table.Metadata.Snapshots)
            foreach (var m in await ManifestIO.ReadManifestListAsync(fs, snapshot.ManifestList))
                manifests.Add(m.ManifestPath);

        var result = await _catalog.PurgeTableAsync(_t);

        Assert.False(await _catalog.TableExistsAsync(_t));
        Assert.All(new[] { a, b, c }, f => Assert.False(Exists(f.FilePath)));
        Assert.All(manifests, m => Assert.False(Exists(m)));
        Assert.All(table.Metadata.Snapshots, s => Assert.False(Exists(s.ManifestList)));
        // a twice (its ADDED entry and the overwrite's DELETED one are in two manifests), b and c once, plus every
        // manifest list and manifest.
        Assert.Equal(4 + manifests.Count + table.Metadata.Snapshots.Count, result.DeletedFileCount);
    }

    /// <summary>
    /// A manifest deleted after the purge has checked it (by a concurrent snapshot expiry, say) is skipped when the
    /// purge comes back to delete what it lists; the rest of the table is still deleted (#1027).
    /// </summary>
    [Fact]
    public async Task Purge_SkipsAManifestThatDisappearsBetweenThePasses()
    {
        var (table, a) = await CreateWithDataAsync(_t);
        var first = await ManifestAsync(table);
        var b = WriteDataFile(table.Location, "b");
        table = await _catalog.CommitTableAsync(table, await _ops.AppendFilesAsync(table.Metadata, [b]));
        var catalog = TestResolvers.Catalog(new DeleteFirstOnVersionDelete(_fs, first), _warehouse);

        await catalog.PurgeTableAsync(_t);

        Assert.False(await _catalog.TableExistsAsync(_t));
        Assert.False(Exists(first));
        Assert.True(Exists(a.FilePath)); // listed only by the manifest that disappeared
        Assert.False(Exists(b.FilePath));
        Assert.False(Exists(table.Metadata.Snapshots.Last().ManifestList));
    }

    /// <summary>Deletes <c>victim</c> when the catalog first deletes a version file, which a purge does between its
    /// two passes over the manifests.</summary>
    private sealed class DeleteFirstOnVersionDelete(LocalTableFileSystem fs, string victim) : ITableFileSystem
    {
        private int _done;

        public async ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default)
        {
            if (path.EndsWith(".metadata.json", StringComparison.Ordinal) && Interlocked.Exchange(ref _done, 1) == 0)
                File.Delete(TestResolvers.LocalPath(victim));
            await fs.DeleteAsync(path, cancellationToken).ConfigureAwait(false);
        }

        public PathNameConstraints PathConstraints => fs.PathConstraints;
        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) => fs.ListAsync(prefix, cancellationToken);
        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) => fs.OpenReadAsync(path, cancellationToken);
        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) => fs.CreateAsync(path, overwrite, cancellationToken);
        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => fs.ExistsAsync(path, cancellationToken);
        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) => fs.ReadAllBytesAsync(path, cancellationToken);
        public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => fs.TryWriteAllBytesAsync(path, data, cancellationToken);
        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => fs.WriteAllBytesAsync(path, data, cancellationToken);
    }
}
