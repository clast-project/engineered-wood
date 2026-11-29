// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// A drop or purge deletes what the table's metadata references, not what a listing of its directory finds (#983):
/// after a rename the directory a table was created in can hold files another table still reads, and the renamed
/// table's own files are still under it.
/// </summary>
public class DropAndPurgeTests : IDisposable
{
    private readonly string _warehouse;
    private readonly LocalTableFileSystem _fs;
    private readonly FileSystemCatalog _catalog;
    private readonly TableOperations _ops;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _t;
    private readonly TableIdentifier _renamed;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public DropAndPurgeTests()
    {
        _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-purge-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _catalog = new FileSystemCatalog(_fs);
        _ops = new TableOperations(TestResolvers.For(_fs));
        _t = new TableIdentifier(_ns, "t");
        _renamed = new TableIdentifier(_ns, "renamed");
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

    private async Task<int> PlannedFilesAsync(TableIdentifier id) =>
        (await new TableScan((await _catalog.LoadTableAsync(id)).Metadata, TestResolvers.For(_fs)).PlanFilesAsync())
        .DataFiles.Count;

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

    [Fact]
    public async Task Purge_OfARenamedTable_DeletesTheFilesUnderItsOldLocation()
    {
        var (table, data) = await CreateWithDataAsync(_t);
        var manifestList = ManifestList(table);
        await _catalog.RenameTableAsync(_t, _renamed);

        var result = await _catalog.PurgeTableAsync(_renamed);

        Assert.False(Exists(data.FilePath));
        Assert.False(Exists(manifestList));
        Assert.Empty(result.FilesOutsideTable);
        Assert.Empty(Directory.EnumerateFiles(Path.Combine(_warehouse, "db"), "*", SearchOption.AllDirectories)
            .Where(f => !f.EndsWith(".namespace-properties.json", StringComparison.Ordinal)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Drop_OfATableRecreatedUnderTheOldName_LeavesTheRenamedTableReadable(bool purge)
    {
        var (_, data) = await CreateWithDataAsync(_t);
        await _catalog.RenameTableAsync(_t, _renamed);
        var (_, newData) = await CreateWithDataAsync(_t, "b");

        await _catalog.DropTableAsync(_t, purge);

        Assert.Equal(1, await PlannedFilesAsync(_renamed));
        Assert.True(Exists(data.FilePath));
        Assert.Equal(!purge, Exists(newData.FilePath));
    }

    [Fact]
    public async Task Rename_RecordsTheOldLocation_AndARenameBackForgetsIt()
    {
        var (table, _) = await CreateWithDataAsync(_t);
        await _catalog.RenameTableAsync(_t, _renamed);

        var renamed = await _catalog.LoadTableAsync(_renamed);
        Assert.Equal($"[\"{table.Location}\"]", renamed.Metadata.Properties[TableFiles.PreviousLocationsProperty]);

        await _catalog.RenameTableAsync(_renamed, _t);
        var back = await _catalog.LoadTableAsync(_t);
        Assert.Equal($"[\"{renamed.Location}\"]", back.Metadata.Properties[TableFiles.PreviousLocationsProperty]);
    }

    [Fact]
    public async Task Commit_CannotChangeThePreviousLocations()
    {
        await CreateWithDataAsync(_t);
        await _catalog.RenameTableAsync(_t, _renamed);
        var loaded = await _catalog.LoadTableAsync(_renamed);
        var recorded = loaded.Metadata.Properties[TableFiles.PreviousLocationsProperty];

        var dropped = await _catalog.CommitTableAsync(loaded,
            loaded.Metadata with { Properties = new Dictionary<string, string> { ["k"] = "v" } });
        Assert.Equal(recorded, dropped.Metadata.Properties[TableFiles.PreviousLocationsProperty]);

        var widened = await _catalog.CommitTableAsync(dropped, dropped.Metadata with
        {
            Properties = new Dictionary<string, string> { [TableFiles.PreviousLocationsProperty] = $"[\"{_catalog.Warehouse}\"]" },
        });
        Assert.Equal(recorded, (await _catalog.LoadTableAsync(_renamed)).Metadata.Properties[TableFiles.PreviousLocationsProperty]);
        Assert.False(widened.Metadata.Properties.ContainsKey("k"));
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
    public async Task Expire_OfARenamedTable_DeletesManifestListsUnderItsOldLocation()
    {
        var (table, _) = await CreateWithDataAsync(_t);
        var firstList = ManifestList(table);
        var firstId = table.Metadata.Snapshots.Single().SnapshotId;
        await _catalog.RenameTableAsync(_t, _renamed);
        var renamed = await _catalog.LoadTableAsync(_renamed);
        var second = await _catalog.CommitTableAsync(renamed,
            await _ops.AppendFilesAsync(renamed.Metadata, [WriteDataFile(renamed.Location, "b")]));

        var result = await new ExpireSnapshots().ExpireSnapshotId(firstId)
            .ApplyAsync(second.Metadata, TestResolvers.For(_fs));

        Assert.Contains(firstList, result.DeletedFiles);
        Assert.Empty(result.FilesOutsideTable);
        Assert.False(Exists(firstList));
    }
}
