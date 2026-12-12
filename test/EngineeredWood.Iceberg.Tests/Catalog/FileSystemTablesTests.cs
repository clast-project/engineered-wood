// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// Tables named by their location (<see cref="FileSystemTables"/>, #1128): Iceberg Java's <c>HadoopTables</c>, in the
/// layout and with the commit point of <see cref="FileSystemCatalog"/>, which shares its code.
/// </summary>
public class FileSystemTablesTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"iceberg-pathtables-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly FileSystemTables _tables;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public FileSystemTablesTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
        _resolver = TestResolvers.For(_fs);
        _tables = new FileSystemTables(_resolver);
    }

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    /// <summary>The location of <paramref name="relative"/> under the test root, as a <c>file:</c> URI.</summary>
    private string Location(string relative) => _fs.Location.Combine(relative).ToString();

    private string LocalFile(string relative) => Path.Combine(_root, relative.Replace('/', Path.DirectorySeparatorChar));

    private DataFile File(string table, string name, long rows = 10) => new()
    {
        FilePath = Location($"{table}/data/{name}.parquet"),
        RecordCount = rows,
        FileSizeInBytes = 1000,
    };

    [Fact]
    public async Task ATable_IsCreatedLoadedAndCommittedAtItsLocation_InTheHadoopLayout()
    {
        var location = Location("delta/events");
        Assert.False(await _tables.TableExistsAsync(location));

        var created = await _tables.CreateTableAsync(location, _schema, properties: TestCatalogs.FormatVersion(2));
        Assert.True(await _tables.TableExistsAsync(location));
        Assert.Equal(location, created.Metadata.Location);
        Assert.Equal(location, created.Identifier.Name);
        Assert.True(created.Identifier.Namespace.IsEmpty);
        Assert.Equal(Location("delta/events/metadata/v1.metadata.json"), created.MetadataLocation);

        var committed = await new AppendFiles(_resolver).AppendFile(File("delta/events", "a")).CommitAsync(_tables, location);
        Assert.Equal(Location("delta/events/metadata/v2.metadata.json"), committed.MetadataLocation);
        Assert.True(System.IO.File.Exists(LocalFile("delta/events/metadata/v2.metadata.json")));
        Assert.Equal("2", System.IO.File.ReadAllText(LocalFile("delta/events/metadata/version-hint.text")));
        Assert.Equal(created.MetadataLocation, Assert.Single(committed.Metadata.MetadataLog).MetadataFile);

        var loaded = await _tables.LoadTableAsync(location);
        Assert.Equal(committed.MetadataLocation, loaded.MetadataLocation);
        Assert.Equal(committed.Metadata.CurrentSnapshotId, loaded.Metadata.CurrentSnapshotId);
        CommitRoundTrip.Check(created.Metadata, loaded.Metadata);
    }

    [Fact]
    public async Task ATableFromMetadata_KeepsItsUuidAndIds()
    {
        var location = Location("t");
        var metadata = new TableCommit(
            [new TableRequirement.AssertCreate()],
            [
                new TableUpdate.AssignUuid("0b9c8a2e-1d3f-4e5a-8b7c-6d5e4f3a2b1c"),
                new TableUpdate.UpgradeFormatVersion(2),
                new TableUpdate.AddSchema(new Schema(0, [new NestedField(7, "id", IcebergType.Long, true)])),
                new TableUpdate.SetCurrentSchema(-1),
                new TableUpdate.AddPartitionSpec(PartitionSpec.Unpartitioned),
                new TableUpdate.SetDefaultSpec(-1),
                new TableUpdate.AddSortOrder(SortOrder.Unsorted),
                new TableUpdate.SetDefaultSortOrder(-1),
                new TableUpdate.SetLocation(location),
                new TableUpdate.SetProperties(new Dictionary<string, string> { ["delta-version"] = "4" }),
            ]).Apply(null);

        var table = await _tables.CreateTableAsync(metadata);

        Assert.Equal("0b9c8a2e-1d3f-4e5a-8b7c-6d5e4f3a2b1c", table.Metadata.TableUuid);
        Assert.Equal(7, table.Metadata.LastColumnId);
        Assert.Equal("4", (await _tables.LoadTableAsync(location)).Metadata.Properties["delta-version"]);
        await Assert.ThrowsAsync<TableAlreadyExistsException>(() => _tables.CreateTableAsync(metadata));
    }

    [Fact]
    public async Task ARelativeLocation_IsRefused()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => _tables.CreateTableAsync("db/t", _schema));
        await Assert.ThrowsAsync<ArgumentException>(() => _tables.LoadTableAsync("db/t"));
    }

    [Fact]
    public async Task NoTable_IsNoSuchTable()
    {
        await Assert.ThrowsAsync<NoSuchTableException>(() => _tables.LoadTableAsync(Location("missing")));
    }

    [Fact]
    public async Task OfTwoWritersOnOneVersion_OneCommits_AndARetryCommitsTheOther()
    {
        var location = Location("t");
        var created = await _tables.CreateTableAsync(location, _schema, properties: TestCatalogs.FormatVersion(2));

        var first = await new AppendFiles(_resolver).AppendFile(File("t", "a")).ApplyAsync(created.Metadata);
        var second = await new AppendFiles(_resolver).AppendFile(File("t", "b")).ApplyAsync(created.Metadata);
        await _tables.CommitTableAsync(created, first);
        await Assert.ThrowsAsync<CommitFailedException>(() => _tables.CommitTableAsync(created, second));

        var table = await new AppendFiles(_resolver).AppendFile(File("t", "b")).CommitAsync(_tables, location);
        Assert.Equal(2, table.Metadata.Snapshots.Count);
        Assert.Equal("20", table.Metadata.Snapshots[^1].Summary["total-records"]);
    }

    [Fact]
    public async Task ACatalogsTable_IsThePathTableAtItsLocation()
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        var ns = Namespace.Of("db");
        await catalog.CreateNamespaceAsync(ns);
        var id = new TableIdentifier(ns, "t");
        var created = await catalog.CreateTableAsync(id, _schema);

        // Committed by path, loaded by name, and the other way round.
        await new AppendFiles(_resolver).AppendFile(File("db/t", "a")).CommitAsync(_tables, created.Metadata.Location);
        var byName = await catalog.LoadTableAsync(id);
        Assert.Single(byName.Metadata.Snapshots);
        await new AppendFiles(_resolver).AppendFile(File("db/t", "b")).CommitAsync(catalog, id);
        var byPath = await _tables.LoadTableAsync(created.Metadata.Location);
        Assert.Equal(2, byPath.Metadata.Snapshots.Count);
        Assert.Equal(Location("db/t/metadata/v3.metadata.json"), byPath.MetadataLocation);
    }

    [Fact]
    public async Task ATableWhoseMetadataNamesAnotherLocation_IsNotLoaded()
    {
        await _tables.CreateTableAsync(Location("a"), _schema);
        Directory.CreateDirectory(LocalFile("b"));
        CopyDirectory(LocalFile("a/metadata"), LocalFile("b/metadata"));

        var ex = await Assert.ThrowsAsync<FormatException>(() => _tables.LoadTableAsync(Location("b")));
        Assert.Contains("lives where its metadata is", ex.Message);
    }

    [Fact]
    public async Task ACommitCannotMoveTheTable()
    {
        var created = await _tables.CreateTableAsync(Location("a"), _schema);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            _tables.CommitTableAsync(created, created.Metadata with { Location = Location("b") }));
    }

    /// <summary>An expiration commits here through the path that carries its ref requirements (#1161), which hold for
    /// the version it was planned from.</summary>
    [Fact]
    public async Task AnExpiration_CommitsAtTheLocation()
    {
        var location = Location("t");
        await _tables.CreateTableAsync(location, _schema, properties: TestCatalogs.FormatVersion(2));
        foreach (var name in new[] { "a", "b" })
        {
            var file = File("t", name);
            Directory.CreateDirectory(Path.GetDirectoryName(LocalFile($"t/data/{name}.parquet"))!);
            System.IO.File.WriteAllBytes(LocalFile($"t/data/{name}.parquet"), [1]);
            await new AppendFiles(_resolver).AppendFile(file).CommitAsync(_tables, location);
        }
        var before = (await _tables.LoadTableAsync(location)).Metadata;

        var result = await new ExpireSnapshots(_resolver).ExpireOlderThan(long.MaxValue).CommitAsync(_tables, location);

        Assert.Equal([before.Snapshots[0].SnapshotId], result.ExpiredSnapshotIds);
        var after = (await _tables.LoadTableAsync(location)).Metadata;
        Assert.Equal([before.CurrentSnapshotId!.Value], after.Snapshots.Select(s => s.SnapshotId));
        Assert.Equal(before.CurrentSnapshotId, after.Refs[SnapshotRefs.MainBranch].SnapshotId);
    }

    private static void CopyDirectory(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.GetFiles(from))
            System.IO.File.Copy(file, Path.Combine(to, Path.GetFileName(file)));
    }
}
