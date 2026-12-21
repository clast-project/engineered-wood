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
/// <see cref="RewriteManifests"/> (#1154) against Iceberg Java 1.12 itself. <c>TestData/rewrite-manifests/RewriteManifestsOracle.java</c>
/// ran each scenario through Java's <c>RewriteManifests</c>; EW replays it and must commit or refuse as Java did, with
/// the same snapshot summary, the same manifests (in any order within the ones written: Java writes its groups from a
/// hash map, on a worker pool), the same entries, and the same row lineage.
/// </summary>
public class RewriteManifestsOracleTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rm-oracle-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;

    public RewriteManifestsOracleTests()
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
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "rewrite-manifests", "rewrite-manifests-vectors.json");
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
        // 7 scenarios in every version, with-deletes in v2 and v3, upgraded in v2: regenerate with
        // RewriteManifestsOracle.java if this changes.
        Assert.Equal(7 * 3 + 2 + 1, Vectors.Value.Count);
    }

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
        if (name == "rolling")
            props[RewriteManifests.TargetSizeProperty] = "1";
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: props);
        await new AppendFiles(_resolver).AppendFile(F1).CommitAsync(catalog, _id);
        await new AppendFiles(_resolver).AppendFile(F2).CommitAsync(catalog, _id);
        var third = (await new AppendFiles(_resolver).AppendFile(F3).CommitAsync(catalog, _id)).Metadata.CurrentSnapshotId!.Value;

        switch (name)
        {
            case "after-delete":
                await new AppendFiles(_resolver).AppendFile(DataFile("f4", 1, 3, 1, 3)).CommitAsync(catalog, _id);
                await new DeleteFiles(_resolver).DeleteFile(F2).CommitAsync(catalog, _id);
                break;
            case "with-deletes":
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id);
                break;
            case "upgraded":
                var loaded = await catalog.LoadTableAsync(_id);
                await catalog.CommitTableAsync(loaded, loaded.Metadata.UpgradeFormatVersion(3));
                break;
        }
        var before = (await catalog.LoadTableAsync(_id)).Metadata;

        var rewrite = new RewriteManifests(_resolver);
        switch (name)
        {
            case "cluster-partition":
                rewrite.ClusterBy(f => f.Partition!.Values[0].Value);
                break;
            case "rewrite-if":
                rewrite.ClusterBy(_ => "all").RewriteIf(m => m.AddedSnapshotId != third);
                break;
            case "no-cluster":
                break;
            case "delete-only":
                rewrite.DeleteManifest((await ManifestsAsync(before))[0]);
                break;
            default:
                rewrite.ClusterBy(_ => "all");
                break;
        }

        Exception? error = null;
        try
        {
            await rewrite.CommitAsync(catalog, _id);
        }
        catch (CommitValidationException e)
        {
            error = e;
        }

        var md = (await catalog.LoadTableAsync(_id)).Metadata;
        if (v.GetProperty("outcome").GetString() == "refused")
        {
            Assert.NotNull(error);
            // Java's ValidationException message, after its class name.
            string java = v.GetProperty("exception").GetString()!;
            Assert.Equal(java.Substring(java.IndexOf(": ", StringComparison.Ordinal) + 2), error!.Message);
            Assert.Equal(v.GetProperty("snapshots").GetInt32(), md.Snapshots.Count);
            return;
        }
        Assert.Null(error);

        var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var javaSummary = v.GetProperty("summary").EnumerateObject()
            .Where(p => p.Name != "iceberg-version")
            .ToDictionary(p => p.Name, p => p.Value.GetString()!);
        // Java's Snapshot.summary() holds the operation apart; the metadata JSON writes it into the summary, as EW does.
        javaSummary["operation"] = "replace";
        // Each names its own library in iceberg-version.
        Assert.Equal(IcebergEnvironment.IcebergVersion, current.Summary[IcebergEnvironment.IcebergVersionKey]);
        Assert.Equal(javaSummary.OrderBy(p => p.Key, StringComparer.Ordinal),
            current.Summary.Where(p => p.Key != IcebergEnvironment.IcebergVersionKey).OrderBy(p => p.Key, StringComparer.Ordinal));

        Assert.Equal(LongOrNull(v, "nextRowId"), md.FormatVersion >= 3 ? md.NextRowId : null);
        Assert.Equal(LongOrNull(v, "firstRowId"), current.FirstRowId);
        Assert.Equal(LongOrNull(v, "addedRows"), current.AddedRows);

        var manifests = await ManifestsAsync(md);
        Assert.Equal(
            v.GetProperty("manifestOrder").EnumerateArray().Select(e => e.GetString()!),
            manifests.Select(m => $"{(m.Content == ManifestContent.Data ? "data" : "deletes")}-{(m.AddedSnapshotId == current.SnapshotId ? "written" : "kept")}"));
        Assert.Equal(
            v.GetProperty("manifests").EnumerateArray().Select(m => m.GetRawText().Replace(" ", "")).OrderBy(s => s, StringComparer.Ordinal),
            manifests.Select(m => Json(m, current.SnapshotId)).OrderBy(s => s, StringComparer.Ordinal));

        var ordinals = md.Snapshots.Select((s, i) => (s.SnapshotId, i)).ToDictionary(p => p.SnapshotId, p => p.i);
        var entries = new List<(string File, string Json, long? FirstRowId, long Rows)>();
        foreach (var manifest in manifests)
        {
            foreach (var e in await ManifestIO.ReadSnapshotManifestAsync(TestResolvers.Io(_fs), md, current, manifest, default))
            {
                string file = Path.GetFileName(e.DataFile.FilePath);
                entries.Add((file, Json(e, file, ordinals), e.DataFile.FirstRowId, e.DataFile.RecordCount));
            }
        }
        var javaEntries = v.GetProperty("entries").EnumerateArray().ToList();
        if (name != "upgraded")
        {
            Assert.Equal(
                javaEntries.Select(e => e.GetRawText().Replace(" ", "")).OrderBy(s => s, StringComparer.Ordinal),
                entries.Select(e => e.Json).OrderBy(s => s, StringComparer.Ordinal));
            return;
        }

        // Files that had no row id take theirs from the new manifest's range in the order its entries are written, which
        // in Java depends on its worker pool: require the same entries otherwise, and ids that cover the range once.
        static string WithoutRowId(string json) => json.Substring(0, json.IndexOf(",\"firstRowId\"", StringComparison.Ordinal));
        Assert.Equal(
            javaEntries.Select(e => WithoutRowId(e.GetRawText().Replace(" ", ""))).OrderBy(s => s, StringComparer.Ordinal),
            entries.Select(e => WithoutRowId(e.Json)).OrderBy(s => s, StringComparer.Ordinal));
        long next = current.FirstRowId!.Value;
        foreach (var (_, _, firstRowId, rows) in entries.OrderBy(e => e.FirstRowId))
        {
            Assert.Equal(next, firstRowId);
            next += rows;
        }
        Assert.Equal(md.NextRowId, next);
    }

    private static long? LongOrNull(JsonElement v, string property) =>
        v.GetProperty(property).ValueKind == JsonValueKind.Null ? null : v.GetProperty(property).GetInt64();

    private async Task<List<ManifestListEntry>> ManifestsAsync(TableMetadata md) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs),
            md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId).ManifestList);

    /// <summary>A manifest as the oracle writes one (without spaces).</summary>
    private static string Json(ManifestListEntry m, long snapshotId) =>
        $"{{\"content\":\"{(m.Content == ManifestContent.Data ? "data" : "deletes")}\",\"written\":{(m.AddedSnapshotId == snapshotId ? "true" : "false")}," +
        $"\"specId\":{m.PartitionSpecId},\"added\":{m.AddedDataFilesCount},\"existing\":{m.ExistingDataFilesCount}," +
        $"\"deleted\":{m.DeletedDataFilesCount},\"addedRows\":{m.AddedRowsCount},\"existingRows\":{m.ExistingRowsCount}," +
        $"\"deletedRows\":{m.DeletedRowsCount},\"minSequenceNumber\":{m.MinSequenceNumber}}}";

    /// <summary>An entry as the oracle writes one (without spaces).</summary>
    private static string Json(ManifestEntry e, string file, Dictionary<long, int> ordinals) =>
        $"{{\"file\":\"{file}\",\"status\":\"{e.Status.ToString().ToLowerInvariant()}\",\"snapshot\":{ordinals[e.SnapshotId!.Value]}," +
        $"\"sequenceNumber\":{e.SequenceNumber},\"fileSequenceNumber\":{e.FileSequenceNumber}," +
        $"\"firstRowId\":{(e.DataFile.FirstRowId is { } id ? id.ToString() : "null")}}}";
}
