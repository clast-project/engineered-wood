// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// No other test runs while one here does: the environment is process-wide, and the oracle tests compare whole
/// summaries, which a host property would change.
/// </summary>
[CollectionDefinition(nameof(IcebergEnvironmentCollection), DisableParallelization = true)]
public sealed class IcebergEnvironmentCollection;

/// <summary>
/// #1260: every snapshot EW commits names EW in <c>iceberg-version</c>, as Java's and iceberg-go's do, and carries the
/// <c>engine-name</c> and <c>engine-version</c> the host sets in <see cref="IcebergEnvironment"/>, as Java's
/// <c>EnvironmentContext</c> carries Spark's.
/// </summary>
[Collection(nameof(IcebergEnvironmentCollection))]
public sealed class IcebergEnvironmentTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-environment-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public IcebergEnvironmentTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
    }

    public void Dispose()
    {
        IcebergEnvironment.Remove(IcebergEnvironment.EngineNameKey);
        IcebergEnvironment.Remove(IcebergEnvironment.EngineVersionKey);
        IcebergEnvironment.Remove("app-id");
        if (Directory.Exists(_warehouse))
            Directory.Delete(_warehouse, recursive: true);
    }

    private static DataFile File(string name, long rows = 10) => new()
    {
        FilePath = $"s3://bucket/db/t/data/{name}.parquet",
        RecordCount = rows,
        FileSizeInBytes = 1000,
    };

    private async Task<ValidatingFileSystemCatalog> CreateAsync()
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_id.Namespace);
        await catalog.CreateTableAsync(_id, new Schema(0, [new NestedField(1, "id", IcebergType.Long, true)]),
            properties: TestCatalogs.FormatVersion(3));
        return catalog;
    }

    private static IReadOnlyDictionary<string, string> Summary(Table table) =>
        table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).Summary;

    [Theory]
    [InlineData("0.4.0+57b4d5650205de15cceff7edb72d7b4567a098eb",
        "EngineeredWood 0.4.0 (commit 57b4d5650205de15cceff7edb72d7b4567a098eb)")]
    [InlineData("0.5.0-preview.1+abc", "EngineeredWood 0.5.0-preview.1 (commit abc)")]
    [InlineData("0.5.0", "EngineeredWood 0.5.0")]
    [InlineData("0.5.0+", "EngineeredWood 0.5.0")]
    [InlineData(null, "EngineeredWood unknown")]
    public void TheVersion_IsShapedAsJavas(string? informational, string expected) =>
        Assert.Equal(expected, IcebergEnvironment.FormatVersion(informational));

    [Fact]
    public void TheVersion_NamesThisLibrary()
    {
        Assert.StartsWith(IcebergEnvironment.IcebergVersionPrefix, IcebergEnvironment.IcebergVersion, StringComparison.Ordinal);
        Assert.Equal(IcebergEnvironment.IcebergVersion, IcebergEnvironment.Properties[IcebergEnvironment.IcebergVersionKey]);
    }

    [Fact]
    public async Task EveryOperation_RecordsTheVersion_AndNoEngineUnlessTheHostSetsOne()
    {
        var catalog = await CreateAsync();
        var summaries = new List<IReadOnlyDictionary<string, string>>();
        async Task Commit(Func<Task<Table>> commit) => summaries.Add(Summary(await commit()));

        await Commit(() => new AppendFiles(_resolver).AppendFile(File("a")).AppendFile(File("b")).CommitAsync(catalog, _id));
        await Commit(() => new OverwriteFiles(_resolver).DeleteFile(File("b")).AddFile(File("c")).CommitAsync(catalog, _id));
        await Commit(() => new DeleteFiles(_resolver).DeleteFile(File("c")).CommitAsync(catalog, _id));
        await Commit(() => new RowDelta(_resolver).AddRows(File("d")).CommitAsync(catalog, _id));
        await Commit(() => new RewriteFiles(_resolver).DeleteFile(File("d")).AddFile(File("e")).CommitAsync(catalog, _id));
        await Commit(() => new RewriteManifests(_resolver).ClusterBy(_ => 0).CommitAsync(catalog, _id));

        Assert.Equal(["append", "overwrite", "delete", "append", "replace", "replace"], summaries.Select(s => s["operation"]));
        Assert.All(summaries, s =>
        {
            Assert.Equal(IcebergEnvironment.IcebergVersion, s[IcebergEnvironment.IcebergVersionKey]);
            Assert.False(s.ContainsKey(IcebergEnvironment.EngineNameKey));
            Assert.False(s.ContainsKey(IcebergEnvironment.EngineVersionKey));
        });
    }

    [Fact]
    public async Task TheHostsProperties_AreRecorded_UntilRemoved_AndAChangesOwnWin()
    {
        var catalog = await CreateAsync();
        IcebergEnvironment.Set(IcebergEnvironment.EngineNameKey, "host");
        IcebergEnvironment.Set(IcebergEnvironment.EngineVersionKey, "1.2.3");
        IcebergEnvironment.Set("app-id", "app-1");

        var first = Summary(await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id));
        Assert.Equal(("host", "1.2.3", "app-1"),
            (first[IcebergEnvironment.EngineNameKey], first[IcebergEnvironment.EngineVersionKey], first["app-id"]));
        Assert.Equal(IcebergEnvironment.IcebergVersion, first[IcebergEnvironment.IcebergVersionKey]);

        var second = Summary(await new AppendFiles(_resolver).AppendFile(File("b")).Set("app-id", "app-2")
            .CommitAsync(catalog, _id));
        Assert.Equal(("host", "app-2"), (second[IcebergEnvironment.EngineNameKey], second["app-id"]));

        Assert.True(IcebergEnvironment.Remove(IcebergEnvironment.EngineNameKey));
        Assert.False(IcebergEnvironment.Remove(IcebergEnvironment.EngineNameKey));
        var third = Summary(await new AppendFiles(_resolver).AppendFile(File("c")).CommitAsync(catalog, _id));
        Assert.False(third.ContainsKey(IcebergEnvironment.EngineNameKey));
        Assert.Equal("1.2.3", third[IcebergEnvironment.EngineVersionKey]);
    }

    [Fact]
    public void TheVersion_AndComputedKeys_CannotBeReplaced()
    {
        Assert.Throws<ArgumentException>(() => IcebergEnvironment.Set(IcebergEnvironment.IcebergVersionKey, "Apache Iceberg 1.12.0"));
        Assert.Throws<ArgumentException>(() => IcebergEnvironment.Set("total-records", "1"));
        Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).Set(IcebergEnvironment.IcebergVersionKey, "x"));
        Assert.Throws<ArgumentException>(() => new RowDelta(_resolver).Set(IcebergEnvironment.IcebergVersionKey, "x"));
        Assert.Equal(IcebergEnvironment.IcebergVersion, IcebergEnvironment.Properties[IcebergEnvironment.IcebergVersionKey]);
    }

    /// <summary>
    /// A cherry-picked snapshot is EW's, so it names EW and the host, and nothing from the picked snapshot's summary:
    /// not its engine, nor a key only its writer knew (Spark's <c>app-id</c>), as Java's <c>CherryPickOperation</c>
    /// copies nothing from it (#1265).
    /// </summary>
    [Fact]
    public async Task ACherryPick_RecordsThisLibraryAndTheHost_AndNothingOfThePickedSnapshot()
    {
        var catalog = await CreateAsync();
        var first = await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);
        await new AppendFiles(_resolver).AppendFile(File("b")).CommitAsync(catalog, _id);
        var third = await new AppendFiles(_resolver).AppendFile(File("c"))
            .Set(IcebergEnvironment.EngineNameKey, "other").Set(IcebergEnvironment.EngineVersionKey, "9.9")
            .Set("app-id", "local-1").CommitAsync(catalog, _id);
        long source = third.Metadata.CurrentSnapshotId!.Value;
        var rolledBack = TimeTravel.Rollback(third.Metadata, first.Metadata.CurrentSnapshotId!.Value);
        async Task<IReadOnlyDictionary<string, string>> PickedAsync()
        {
            var picked = await new CherryPick(_resolver, source).ApplyAsync(rolledBack);
            return picked.Snapshots.Single(s => s.SnapshotId == picked.CurrentSnapshotId).Summary;
        }

        // With no host engine, the source's engine does not carry over.
        var bare = await PickedAsync();
        Assert.Equal(IcebergEnvironment.IcebergVersion, bare[IcebergEnvironment.IcebergVersionKey]);
        Assert.False(bare.ContainsKey(IcebergEnvironment.EngineNameKey));
        Assert.False(bare.ContainsKey(IcebergEnvironment.EngineVersionKey));
        Assert.False(bare.ContainsKey("app-id"));

        // A host engine name is not paired with the source's engine version.
        IcebergEnvironment.Set(IcebergEnvironment.EngineNameKey, "host");
        var hosted = await PickedAsync();
        Assert.Equal("host", hosted[IcebergEnvironment.EngineNameKey]);
        Assert.False(hosted.ContainsKey(IcebergEnvironment.EngineVersionKey));
    }
}
