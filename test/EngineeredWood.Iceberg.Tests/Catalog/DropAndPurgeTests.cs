// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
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
    private readonly FileSystemCatalog _catalog;
    private readonly TableOperations _ops;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _t;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public DropAndPurgeTests()
    {
        _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-purge-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _catalog = new FileSystemCatalog(_fs);
        _ops = new TableOperations(TestResolvers.For(_fs));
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
        Assert.Equal(3, result.DeletedFiles.Count);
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

}
