// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// Merging manifests at commit (#1156), beyond what <see cref="MergeManifestsOracleTests"/> compares with Java: the bin
/// packing itself, what is written, and retries.
/// </summary>
public class MergeManifestsTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-merge-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;

    public MergeManifestsTests()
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

    private static DataFile Data(string name, int p, long rows) => DataFile(name, p, rows, 1, (int)rows);

    /// <summary>
    /// <see cref="SnapshotProducer.PackEnd"/> packs as Java's <c>BinPacking.ListPacker(target, 1, false).packEnd</c> does:
    /// <c>TestData/merge-manifests/pack-end-vectors.json</c>, from <c>MergeManifestsOracle.java pack</c>.
    /// </summary>
    [Fact]
    public void PackEnd_PacksAsJavaDoes()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "merge-manifests", "pack-end-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        Assert.Equal(15, doc.RootElement.GetArrayLength());
        foreach (var c in doc.RootElement.EnumerateArray())
        {
            var weights = c.GetProperty("weights").EnumerateArray().Select(w => w.GetInt64()).ToList();
            var java = c.GetProperty("bins").EnumerateArray().Select(b => b.EnumerateArray().Select(i => i.GetInt32()).ToList()).ToList();
            var ours = SnapshotProducer.PackEnd(weights, c.GetProperty("target").GetInt64());
            Assert.Equal(java, ours);
        }
    }

    private async Task<ValidatingFileSystemCatalog> CreateAsync(int formatVersion, int appends, string? minCount = "2")
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var props = TestCatalogs.FormatVersion(formatVersion).ToDictionary(p => p.Key, p => p.Value);
        if (minCount is not null)
            props[SnapshotProducer.MinCountToMergeProperty] = minCount;
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: props);
        for (int i = 1; i <= appends; i++)
            await new AppendFiles(_resolver).AppendFile(Data($"f{i}", 1 + i % 2, 10 + i)).CommitAsync(catalog, _id);
        return catalog;
    }

    private async Task<List<ManifestListEntry>> ManifestsAsync(TableMetadata md, long? snapshotId = null) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs),
            md.Snapshots.Single(s => s.SnapshotId == (snapshotId ?? md.CurrentSnapshotId)).ManifestList);

    /// <summary>The row id of each live data file of a snapshot, by file name.</summary>
    private async Task<Dictionary<string, long?>> RowIdsAsync(TableMetadata md, long snapshotId)
    {
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == snapshotId);
        var result = new Dictionary<string, long?>(StringComparer.Ordinal);
        foreach (var manifest in (await ManifestsAsync(md, snapshotId)).Where(m => m.Content == ManifestContent.Data))
        {
            foreach (var e in await ManifestIO.ReadSnapshotManifestAsync(TestResolvers.Io(_fs), md, snapshot, manifest, default))
            {
                if (e.Status != ManifestEntryStatus.Deleted)
                    result[Path.GetFileName(e.DataFile.FilePath)] = e.DataFile.FirstRowId;
            }
        }
        return result;
    }

    /// <summary>Every manifest file in the table's metadata directory (manifest lists aside).</summary>
    private IEnumerable<string> ManifestFilesOnDisk() =>
        Directory.EnumerateFiles(_warehouse, "*.avro", SearchOption.AllDirectories)
            .Select(Path.GetFileName)
            .Where(n => !n!.StartsWith("snap-", StringComparison.Ordinal))!;

    /// <summary>
    /// A new manifest folded into a merged one is never written, and neither is a rewritten one: the table holds no
    /// manifest its snapshots do not list. (A failed attempt can still leave files behind, as before.)
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AMergedCommit_WritesOnlyTheManifestsItLists(int formatVersion)
    {
        var catalog = await CreateAsync(formatVersion, appends: 3);
        await new AppendFiles(_resolver).MergeManifests().AppendFile(Data("f4", 1, 3)).CommitAsync(catalog, _id);
        await new OverwriteFiles(_resolver).DeleteFile(Data("f2", 1, 12)).AddFile(Data("f5", 2, 4)).CommitAsync(catalog, _id);

        var md = (await catalog.LoadTableAsync(_id)).Metadata;
        Assert.Single(await ManifestsAsync(md));
        var listed = new HashSet<string>(StringComparer.Ordinal);
        foreach (var snapshot in md.Snapshots)
        {
            foreach (var m in await ManifestsAsync(md, snapshot.SnapshotId))
                listed.Add(Path.GetFileName(m.ManifestPath));
        }
        Assert.Equal(listed.OrderBy(n => n, StringComparer.Ordinal), ManifestFilesOnDisk().OrderBy(n => n, StringComparer.Ordinal));
    }

    /// <summary>
    /// A merge is planned against the base each attempt finds: after losing a race to an append, the retry merges the
    /// rival's manifest too, and every row keeps its id.
    /// </summary>
    [Fact]
    public async Task ARetry_MergesWhatTheRivalAdded()
    {
        var catalog = await CreateAsync(3, appends: 3);
        var change = new AppendFiles(_resolver).MergeManifests().AppendFile(Data("f4", 1, 3));
        long rivalSnapshot = 0;
        var racing = new SnapshotProducerTests.RacingCatalog(catalog, async inner =>
            rivalSnapshot = (await new AppendFiles(_resolver).AppendFile(Data("r1", 2, 9)).CommitAsync(inner, _id)).Metadata.CurrentSnapshotId!.Value);
        int attempts = 0;
        var table = await racing.CommitWithRetryAsync(_id, (md, ct) =>
        {
            attempts++;
            return change.ApplyAsync(md, ct);
        }, Retry);

        Assert.Equal(2, attempts);
        var md = table.Metadata;
        var merged = Assert.Single(await ManifestsAsync(md));
        Assert.Equal((1, 4), (merged.AddedDataFilesCount, merged.ExistingDataFilesCount));
        var before = await RowIdsAsync(md, rivalSnapshot);
        var after = await RowIdsAsync(md, md.CurrentSnapshotId!.Value);
        foreach (var (file, id) in before)
            Assert.Equal(id, after[file]);
        Assert.Equal(md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId).FirstRowId, after["f4.parquet"]);
    }

    /// <summary>
    /// The #1155 lesson, for merges: a merge is keyed by its manifests' paths AND first_row_ids. After an upgrade to v3,
    /// a rival's commit gives the manifests written before it a first_row_id under the same paths, and their files row
    /// ids. A merge of the same manifests planned before that holds none, so the retry must merge again, or the files'
    /// rows would take new ids. The bin under test is the old spec's, which merges at once whatever the min count;
    /// the rival (a row delta adding only a deletion vector) merges nothing at the default min count.
    /// </summary>
    [Fact]
    public async Task ARetry_AfterARivalGivesUpgradedManifestsRowIds_KeepsThoseIds()
    {
        var catalog = await CreateAsync(2, appends: 2, minCount: null);
        var table = await catalog.LoadTableAsync(_id);
        table = await catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id").Apply());
        table = await catalog.CommitTableAsync(table, table.Metadata.UpgradeFormatVersion(3));
        Assert.All(await ManifestsAsync(table.Metadata), m => Assert.Null(m.FirstRowId));

        var f3 = Data("f3", 1, 3) with
        {
            SpecId = 1,
            Partition = new([new PartitionValue(1000, "p", IcebergType.Int, 1), new PartitionValue(1001, "id", IcebergType.Int, 3)]),
        };
        var change = new AppendFiles(_resolver).MergeManifests().AppendFile(f3);
        // The first attempt merges the old spec's manifests, which have no row ids yet; its commit then loses the race.
        long rivalSnapshot = 0;
        var racing = new SnapshotProducerTests.RacingCatalog(catalog, async inner =>
            rivalSnapshot = (await new RowDelta(_resolver).AddDeletes(PositionDelete(3, "f1", 2) with { SpecId = 0 }).CommitAsync(inner, _id))
                .Metadata.CurrentSnapshotId!.Value);
        int attempts = 0;
        table = await racing.CommitWithRetryAsync(_id, (md, ct) =>
        {
            attempts++;
            return change.ApplyAsync(md, ct);
        }, Retry);

        Assert.Equal(2, attempts);
        var md = table.Metadata;
        var rival = await RowIdsAsync(md, rivalSnapshot);
        Assert.All(rival.Values, id => Assert.NotNull(id));
        var after = await RowIdsAsync(md, md.CurrentSnapshotId!.Value);
        Assert.Equal(rival["f1.parquet"], after["f1.parquet"]);
        Assert.Equal(rival["f2.parquet"], after["f2.parquet"]);
        var data = (await ManifestsAsync(md)).Where(m => m.Content == ManifestContent.Data).ToList();
        Assert.Equal([1, 0], data.Select(m => m.PartitionSpecId));
        Assert.Equal(md.CurrentSnapshotId, data[1].AddedSnapshotId);
    }

    /// <summary>With no merge enabled, a merging append keeps every manifest, as a fast append does.</summary>
    [Fact]
    public async Task MergingDisabled_KeepsEveryManifest()
    {
        var catalog = await CreateAsync(2, appends: 3);
        var table = await catalog.LoadTableAsync(_id);
        var props = table.Metadata.Properties.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        props["commit.manifest-merge.enabled"] = "false";
        await catalog.CommitTableAsync(table, table.Metadata with { Properties = props });
        var md = (await new AppendFiles(_resolver).MergeManifests().AppendFile(Data("f4", 1, 3)).CommitAsync(catalog, _id)).Metadata;
        Assert.Equal(4, (await ManifestsAsync(md)).Count);
    }

    [Fact]
    public async Task MergeManifests_AfterTheChangeIsApplied_IsRefused()
    {
        var catalog = await CreateAsync(2, appends: 1);
        var change = new AppendFiles(_resolver).AppendFile(Data("f4", 1, 3));
        await change.CommitAsync(catalog, _id);
        Assert.Throws<InvalidOperationException>(() => change.MergeManifests());
    }
}
