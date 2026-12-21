// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// Merging manifests at commit (#1156) against Iceberg Java 1.12 itself. <c>TestData/merge-manifests/MergeManifestsOracle.java</c>
/// ran each scenario through Java's merging commits (its <c>ManifestMergeManager</c>); EW replays it and must commit the
/// same snapshot summary, the same manifests in the same order, each with the same entries in the same order, and the
/// same row lineage. Bins are packed by manifest length, which differs between the two writers, so the scenarios that
/// test bin boundaries set the target from each side's own manifests.
/// </summary>
public class MergeManifestsOracleTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-mm-oracle-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;

    public MergeManifestsOracleTests()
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

    private static readonly Lazy<List<JsonElement>> Vectors = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "merge-manifests", "merge-manifests-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.EnumerateArray().Select(e => e.Clone()).ToList();
    });

    public static TheoryData<int, string> Scenarios()
    {
        var data = new TheoryData<int, string>();
        for (int i = 0; i < Vectors.Value.Count; i++)
        {
            var v = Vectors.Value[i];
            data.Add(i, $"v{v.GetProperty("formatVersion").GetInt32()} {v.GetProperty("scenario").GetString()}");
        }
        return data;
    }

    [Fact]
    public void TheVectorsCoverEveryScenario()
    {
        // 9 scenarios in every version, delete-manifests in v2 and v3, upgraded in v2: regenerate with
        // MergeManifestsOracle.java if this changes.
        Assert.Equal(9 * 3 + 2 + 1, Vectors.Value.Count);
    }

    private static DataFile Data(string name, int p, long rows) => DataFile(name, p, rows, 1, (int)rows);

    [Theory]
    [MemberData(nameof(Scenarios))]
    public async Task MatchesJava(int index, string scenario)
    {
        var v = Vectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();
        string name = v.GetProperty("scenario").GetString()!;

        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var props = new Dictionary<string, string>();
        foreach (var p in TestCatalogs.FormatVersion(version))
            props[p.Key] = p.Value;
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: props);

        // The base.
        if (name == "old-deleted")
        {
            await new AppendFiles(_resolver).AppendFile(Data("f1", 1, 10)).AppendFile(Data("f2", 1, 5)).CommitAsync(catalog, _id);
            await new DeleteFiles(_resolver).DeleteFile(Data("f2", 1, 5)).CommitAsync(catalog, _id);
            await new AppendFiles(_resolver).AppendFile(Data("f3", 2, 7)).CommitAsync(catalog, _id);
        }
        else
        {
            await new AppendFiles(_resolver).AppendFile(Data("f1", 1, 10)).CommitAsync(catalog, _id);
            await new AppendFiles(_resolver).AppendFile(Data("f2", 1, 5)).CommitAsync(catalog, _id);
            await new AppendFiles(_resolver).AppendFile(Data("f3", 2, 7)).CommitAsync(catalog, _id);
            if (name.StartsWith("bin-boundary", StringComparison.Ordinal))
            {
                await new AppendFiles(_resolver).AppendFile(Data("f5", 2, 4)).CommitAsync(catalog, _id);
                await new AppendFiles(_resolver).AppendFile(Data("f6", 1, 6)).CommitAsync(catalog, _id);
            }
        }
        switch (name)
        {
            case "delete-manifests":
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id);
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f2", 1)).CommitAsync(catalog, _id);
                break;
            case "other-spec":
                var evolving = await catalog.LoadTableAsync(_id);
                await catalog.CommitTableAsync(evolving, new PartitionSpecUpdate(evolving.Metadata).AddField("id").Apply());
                break;
            case "upgraded":
                var upgrading = await catalog.LoadTableAsync(_id);
                await catalog.CommitTableAsync(upgrading, upgrading.Metadata.UpgradeFormatVersion(3));
                break;
        }

        // The properties of the commit under test.
        var table = await catalog.LoadTableAsync(_id);
        var properties = table.Metadata.Properties.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
        switch (name)
        {
            case "append-below-min":
            case "other-spec":
                break;
            case "append-min-count":
                properties[SnapshotProducer.MinCountToMergeProperty] = "4";
                break;
            case "bin-boundary":
            case "bin-boundary-min":
                long largest = (await ManifestsAsync(table.Metadata)).Max(m => m.ManifestLength);
                properties[RewriteManifests.TargetSizeProperty] = (2 * largest + largest / 2).ToString(CultureInfo.InvariantCulture);
                if (name == "bin-boundary-min")
                    properties[SnapshotProducer.MinCountToMergeProperty] = "2";
                break;
            case "disabled":
                properties[SnapshotProducer.MinCountToMergeProperty] = "2";
                properties["commit.manifest-merge.enabled"] = "false";
                break;
            default:
                properties[SnapshotProducer.MinCountToMergeProperty] = "2";
                break;
        }
        await catalog.CommitTableAsync(table, table.Metadata with { Properties = properties });

        // The commit under test.
        switch (name)
        {
            case "fast-append":
                await new AppendFiles(_resolver).AppendFile(Data("f4", 1, 3)).CommitAsync(catalog, _id);
                break;
            case "other-spec":
                var f4 = Data("f4", 1, 3) with
                {
                    SpecId = 1,
                    Partition = new([
                        new PartitionValue(1000, "p", IcebergType.Int, 1),
                        new PartitionValue(1001, "id", IcebergType.Int, 3),
                    ]),
                };
                await new AppendFiles(_resolver).MergeManifests().AppendFile(f4).CommitAsync(catalog, _id);
                break;
            case "overwrite":
                await new OverwriteFiles(_resolver).DeleteFile(Data("f2", 1, 5)).AddFile(Data("f4", 1, 3)).CommitAsync(catalog, _id);
                break;
            case "delete-manifests":
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f3", 2)).CommitAsync(catalog, _id);
                break;
            default:
                await new AppendFiles(_resolver).MergeManifests().AppendFile(Data("f4", 1, 3)).CommitAsync(catalog, _id);
                break;
        }

        var md = (await catalog.LoadTableAsync(_id)).Metadata;
        var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var javaSummary = v.GetProperty("summary").EnumerateObject()
            .Where(p => p.Name != "iceberg-version")
            .ToDictionary(p => p.Name, p => p.Value.GetString()!);
        // Java's Snapshot.summary() holds the operation apart; the metadata JSON writes it into the summary, as EW does.
        javaSummary["operation"] = v.GetProperty("operation").GetString()!;
        // Each names its own library in iceberg-version.
        Assert.Equal(IcebergEnvironment.IcebergVersion, current.Summary[IcebergEnvironment.IcebergVersionKey]);
        Assert.Equal(javaSummary.OrderBy(p => p.Key, StringComparer.Ordinal),
            current.Summary.Where(p => p.Key != IcebergEnvironment.IcebergVersionKey).OrderBy(p => p.Key, StringComparer.Ordinal));

        Assert.Equal(LongOrNull(v, "nextRowId"), md.FormatVersion >= 3 ? md.NextRowId : null);
        Assert.Equal(LongOrNull(v, "firstRowId"), current.FirstRowId);
        Assert.Equal(LongOrNull(v, "addedRows"), current.AddedRows);

        var ordinals = md.Snapshots.Select((s, i) => (s.SnapshotId, i)).ToDictionary(p => p.SnapshotId, p => p.i);
        var ours = new List<string>();
        foreach (var manifest in await ManifestsAsync(md))
        {
            var entries = new List<string>();
            foreach (var e in await ManifestIO.ReadSnapshotManifestAsync(TestResolvers.Io(_fs), md, current, manifest, default))
                entries.Add(Json(e, Path.GetFileName(e.DataFile.FilePath), ordinals));
            ours.Add(Json(manifest, current.SnapshotId, entries));
        }
        Assert.Equal(v.GetProperty("manifests").EnumerateArray().Select(m => m.GetRawText().Replace(" ", "")), ours);
    }

    private static long? LongOrNull(JsonElement v, string property) =>
        v.GetProperty(property).ValueKind == JsonValueKind.Null ? null : v.GetProperty(property).GetInt64();

    private async Task<List<ManifestListEntry>> ManifestsAsync(TableMetadata md) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs),
            md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId).ManifestList);

    private static string Null(long? value) => value is { } v ? v.ToString(CultureInfo.InvariantCulture) : "null";

    /// <summary>A manifest as the oracle writes one (without spaces).</summary>
    private static string Json(ManifestListEntry m, long snapshotId, List<string> entries) =>
        $"{{\"content\":\"{(m.Content == ManifestContent.Data ? "data" : "deletes")}\",\"written\":{(m.AddedSnapshotId == snapshotId ? "true" : "false")}," +
        $"\"specId\":{m.PartitionSpecId},\"added\":{m.AddedDataFilesCount},\"existing\":{m.ExistingDataFilesCount}," +
        $"\"deleted\":{m.DeletedDataFilesCount},\"addedRows\":{m.AddedRowsCount},\"existingRows\":{m.ExistingRowsCount}," +
        $"\"deletedRows\":{m.DeletedRowsCount},\"minSequenceNumber\":{m.MinSequenceNumber},\"firstRowId\":{Null(m.FirstRowId)}," +
        $"\"entries\":[{string.Join(",", entries)}]}}";

    /// <summary>An entry as the oracle writes one (without spaces).</summary>
    private static string Json(ManifestEntry e, string file, Dictionary<long, int> ordinals) =>
        $"{{\"file\":\"{file}\",\"status\":\"{e.Status.ToString().ToLowerInvariant()}\",\"snapshot\":{ordinals[e.SnapshotId!.Value]}," +
        $"\"sequenceNumber\":{e.SequenceNumber},\"fileSequenceNumber\":{e.FileSequenceNumber}," +
        $"\"firstRowId\":{Null(e.DataFile.FirstRowId)}}}";
}
