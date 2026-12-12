// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// Snapshot expiration (#1158) against Iceberg Java 1.12 itself. <c>TestData/expire-snapshots/ExpireSnapshotsOracle.java</c>
/// ran each scenario's steps through Java, gave its snapshots ages in days, and expired them with
/// <c>table.expireSnapshots()</c>. EW replays the steps, gives its snapshots the same timestamps, plans the same
/// expiration at the same instant, and must keep the same snapshots, refs, schemas and specs, delete the same files
/// (described by what they are, since the writers name manifests differently), and refuse what Java refuses.
/// </summary>
/// <remarks>
/// One divergence is deliberate: Java's incremental cleanup (an expiration by age alone, on a table whose only branch
/// is main) deletes the path of every file an expired snapshot removed. A deletion vector shares its Puffin file with
/// others, so that deletes a file a kept snapshot still reads (the vector's <c>deletedButLive</c>). EW keeps it.
/// </remarks>
public class ExpireSnapshotsOracleTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-expire-oracle-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;
    private string _data = "";
    private string _metadataDir = "";

    public ExpireSnapshotsOracleTests()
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
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "expire-snapshots", "expire-snapshots-vectors.json");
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
        // 17 scenarios in v2 and v3, and 3 in v3 only: regenerate with ExpireSnapshotsOracle.java if this changes.
        Assert.Equal(17 * 2 + 3, Vectors.Value.Count);

        // Java's one known breakage: its incremental cleanup deleting a Puffin file a kept DV still lives in.
        Assert.Equal(
            ["v3 shared-puffin-kept"],
            Vectors.Value.Where(v => v.GetProperty("deletedButLive").GetArrayLength() > 0)
                .Select(v => $"v{v.GetProperty("formatVersion").GetInt32()} {v.GetProperty("scenario").GetString()}"));
    }

    [Theory]
    [MemberData(nameof(Scenarios))]
    public async Task MatchesJava(int index, string scenario)
    {
        _ = scenario;
        var v = Vectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();

        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var created = await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: TestCatalogs.FormatVersion(version));
        var location = StorageLocation.Parse(created.Location);
        _data = location.Combine("data").ToString() + "/";
        _metadataDir = location.Combine("metadata").ToString() + "/";

        var ids = new List<long>();
        foreach (var step in v.GetProperty("steps").EnumerateArray())
        {
            await ApplyAsync(catalog, version, step, ids);
            foreach (var s in (await catalog.LoadTableAsync(_id)).Metadata.Snapshots)
            {
                if (!ids.Contains(s.SnapshotId))
                    ids.Add(s.SnapshotId);
            }
        }

        // Java's timestamps, and the same refs as Java's before the expiration.
        var timestamps = v.GetProperty("timestamps").EnumerateArray().Select(t => t.GetInt64()).ToList();
        Assert.Equal(timestamps.Count, ids.Count);
        var md = (await catalog.LoadTableAsync(_id)).Metadata;
        md = md with { Snapshots = md.Snapshots.Select(s => s with { TimestampMs = timestamps[ids.IndexOf(s.SnapshotId)] }).ToList() };
        Assert.Equal(Refs(v.GetProperty("refsBefore")), Refs(md, ids));

        // What each file is; each snapshot's manifests, with their specs, as Java's.
        var describe = await DescribeAsync(md, ids);
        var fs = new LocationFileSystem(_resolver);
        var javaManifests = v.GetProperty("manifests").EnumerateArray()
            .Select(l => string.Join(" ", l.EnumerateArray().Select(m => m.GetString()))).ToList();
        var ewManifests = new List<string>();
        foreach (long id in ids)
        {
            var list = await ManifestIO.ReadManifestListAsync(fs, md.Snapshots.Single(s => s.SnapshotId == id).ManifestList);
            ewManifests.Add(string.Join(" ", list.Select(m => m.PartitionSpecId + "|" + describe[m.ManifestPath]).OrderBy(m => m, StringComparer.Ordinal)));
        }
        Assert.Equal(javaManifests, ewManifests);

        // The expiration, at Java's instant.
        long now = v.GetProperty("now").GetInt64();
        var e = v.GetProperty("expire");
        var expire = new ExpireSnapshots(_resolver);
        if (e.GetProperty("olderThanDays").ValueKind == JsonValueKind.Number)
            expire.ExpireOlderThan(now - (long)(e.GetProperty("olderThanDays").GetDouble() * 86_400_000));
        if (e.GetProperty("retainLast").ValueKind == JsonValueKind.Number)
            expire.RetainLast(e.GetProperty("retainLast").GetInt32());
        foreach (var id in e.GetProperty("ids").EnumerateArray())
            expire.ExpireSnapshotId(ids[id.GetInt32()]);
        if (e.GetProperty("cleanupLevel").GetString() is { } level)
            expire.CleanupLevel(level == "METADATA_ONLY" ? ExpireCleanupLevel.MetadataOnly
                : level == "NONE" ? ExpireCleanupLevel.None : ExpireCleanupLevel.All);
        if (e.GetProperty("cleanExpiredMetadata").GetBoolean())
            expire.CleanExpiredMetadata();

        ExpirePlan? plan = null;
        string? error = null;
        using (OperationClock.Fix(DateTimeOffset.FromUnixTimeMilliseconds(now)))
        {
            try
            {
                plan = await expire.PlanAsync(md);
            }
            catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
            {
                error = ex.Message;
            }
        }

        string? javaError = v.GetProperty("error").GetString();
        if (javaError is not null || error is not null)
        {
            // Java names its own snapshot ids: compare the messages with the ids as ordinals.
            Assert.Equal(Normalize(javaError, v), Normalize(error, v));
            return;
        }

        var after = plan!.Metadata;
        Assert.Equal(
            v.GetProperty("kept").EnumerateArray().Select(k => k.GetInt32()),
            after.Snapshots.Select(s => ids.IndexOf(s.SnapshotId)).OrderBy(k => k));
        Assert.Equal(
            v.GetProperty("refs").EnumerateObject().Select(r => $"{r.Name}@{r.Value.GetProperty("snapshot").GetInt32()}"),
            after.Refs.OrderBy(r => r.Key, StringComparer.Ordinal).Select(r => $"{r.Key}@{ids.IndexOf(r.Value.SnapshotId)}"));
        Assert.Equal(v.GetProperty("schemas").EnumerateArray().Select(s => s.GetInt32()), after.Schemas.Select(s => s.SchemaId).OrderBy(s => s));
        Assert.Equal(v.GetProperty("specs").EnumerateArray().Select(s => s.GetInt32()), after.PartitionSpecs.Select(s => s.SpecId).OrderBy(s => s));

        // Java's deletions, but for the files it broke the table by deleting.
        var broken = v.GetProperty("deletedButLive").EnumerateArray().Select(f => "file:" + f.GetString()).ToHashSet();
        var expected = v.GetProperty("deleted").EnumerateArray().Select(d => d.GetString()!).Where(d => !broken.Contains(d)).ToList();
        Assert.Empty(plan.FilesOutsideTable);
        Assert.Equal(expected, plan.Files.Select(f => describe.TryGetValue(f, out var d) ? d : "file:" + Name(f)).OrderBy(d => d, StringComparer.Ordinal));
    }

    /// <summary>"Cannot expire &lt;id&gt;. ...": the id is the snapshot the expiration named, which each side names by its
    /// own id; compare by its ordinal.</summary>
    private static string? Normalize(string? message, JsonElement v)
    {
        if (message is null || !message.StartsWith("Cannot expire ", StringComparison.Ordinal) || message.Contains("GC is disabled"))
            return message;
        int ordinal = v.GetProperty("expire").GetProperty("ids")[0].GetInt32();
        return $"Cannot expire <{ordinal}>" + message.Substring(message.IndexOf('.', StringComparison.Ordinal));
    }

    private static List<string> Refs(JsonElement refs) =>
        refs.EnumerateObject().Select(r =>
        {
            var x = r.Value;
            return $"{r.Name}@{x.GetProperty("snapshot").GetInt32()} {x.GetProperty("type").GetString()} " +
                $"{Num(x.GetProperty("minSnapshotsToKeep"))} {Num(x.GetProperty("maxSnapshotAgeMs"))} {Num(x.GetProperty("maxRefAgeMs"))}";
        }).ToList();

    private static List<string> Refs(TableMetadata md, List<long> ids) =>
        md.Refs.OrderBy(r => r.Key, StringComparer.Ordinal).Select(r =>
            $"{r.Key}@{ids.IndexOf(r.Value.SnapshotId)} {(r.Value.Type == SnapshotRefType.Branch ? "branch" : "tag")} " +
            $"{Num(r.Value.MinSnapshotsToKeep)} {Num(r.Value.MaxSnapshotAgeMs)} {Num(r.Value.MaxRefAgeMs)}").ToList();

    private static string Num(JsonElement e) => e.ValueKind == JsonValueKind.Null ? "-" : e.GetInt64().ToString(CultureInfo.InvariantCulture);

    private static string Num(long? n) => n is null ? "-" : n.Value.ToString(CultureInfo.InvariantCulture);

    private async Task<Dictionary<string, string>> DescribeAsync(TableMetadata md, List<long> ids)
    {
        var fs = new LocationFileSystem(_resolver);
        var describe = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var s in md.Snapshots)
        {
            describe[s.ManifestList] = "manifest-list:" + ids.IndexOf(s.SnapshotId);
            foreach (var m in await ManifestIO.ReadManifestListAsync(fs, s.ManifestList))
            {
                var names = (await ManifestIO.ReadManifestAsync(fs, m.ManifestPath))
                    .Select(entry => Name(entry.DataFile.FilePath)
                        + (entry.DataFile.ContentOffset is { } o && entry.DataFile.Content != FileContent.Data ? "#" + o : "")
                        + "/" + entry.Status.ToString()[0])
                    .OrderBy(n => n, StringComparer.Ordinal);
                describe[m.ManifestPath] = $"manifest:{(m.Content == ManifestContent.Data ? "data" : "deletes")}:{string.Join(",", names)}";
            }
        }
        foreach (var f in md.Statistics ?? [])
            describe[f.StatisticsPath] = "stats:" + Name(f.StatisticsPath);
        foreach (var f in md.PartitionStatistics ?? [])
            describe[f.StatisticsPath] = "stats:" + Name(f.StatisticsPath);
        return describe;
    }

    private static string Name(string location) => location.Substring(location.LastIndexOf('/') + 1);

    private async Task ApplyAsync(ValidatingFileSystemCatalog catalog, int version, JsonElement step, List<long> ids)
    {
        string op = step.GetProperty("op").GetString()!;
        List<string> Strings(string name) => step.GetProperty(name).EnumerateArray().Select(x => x.GetString()!).ToList();
        async Task CommitAsync(Func<TableMetadata, TableMetadata> change)
        {
            var table = await catalog.LoadTableAsync(_id);
            await catalog.CommitTableAsync(table, change(table.Metadata));
        }

        switch (op)
        {
            case "append":
            {
                var append = new AppendFiles(_resolver);
                foreach (var f in Strings("files"))
                    append.AppendFile(Data(f, await SpecAsync(catalog)));
                string branch = step.GetProperty("branch").GetString()!;
                if (branch != SnapshotRefs.MainBranch)
                    append.ToBranch(branch);
                await append.CommitAsync(catalog, _id);
                break;
            }
            case "overwrite":
            {
                var overwrite = new OverwriteFiles(_resolver);
                foreach (var f in Strings("delete"))
                    overwrite.DeleteFile(Data(f, await SpecAsync(catalog)));
                foreach (var f in Strings("add"))
                    overwrite.AddFile(Data(f, await SpecAsync(catalog)));
                await overwrite.CommitAsync(catalog, _id);
                break;
            }
            case "delete":
            {
                var delete = new DeleteFiles(_resolver);
                foreach (var f in Strings("files"))
                    delete.DeleteFile(_data + f + ".parquet"); // by path, as the oracle
                await delete.CommitAsync(catalog, _id);
                break;
            }
            case "rowDelta":
            {
                var delta = new RowDelta(_resolver);
                foreach (var d in Strings("add"))
                    delta.AddDeletes(PositionDelete(version, d));
                foreach (var d in Strings("remove"))
                    delta.RemoveDeletes(PositionDelete(version, d));
                await delta.CommitAsync(catalog, _id);
                break;
            }
            case "branch":
                await CommitAsync(md => SnapshotRefs.SetBranch(md, step.GetProperty("name").GetString()!, ids[step.GetProperty("at").GetInt32()]));
                break;
            case "tag":
                await CommitAsync(md => SnapshotRefs.SetTag(md, step.GetProperty("name").GetString()!, ids[step.GetProperty("at").GetInt32()]));
                break;
            case "rollback":
                await CommitAsync(md => TimeTravel.Rollback(md, ids[step.GetProperty("to").GetInt32()]));
                break;
            case "retention":
            {
                string name = step.GetProperty("ref").GetString()!;
                long value = step.GetProperty("value").GetInt64();
                string setting = step.GetProperty("setting").GetString()!;
                await CommitAsync(md =>
                {
                    var r = md.Refs[name];
                    r = setting switch
                    {
                        "min-snapshots-to-keep" => r with { MinSnapshotsToKeep = (int)value },
                        "max-snapshot-age-ms" => r with { MaxSnapshotAgeMs = value },
                        "max-ref-age-ms" => r with { MaxRefAgeMs = value },
                        _ => throw new ArgumentException(setting),
                    };
                    var refs = md.Refs.ToDictionary(x => x.Key, x => x.Value, StringComparer.Ordinal);
                    refs[name] = r;
                    // Setting main logs its snapshot again, as Java's TableMetadata.Builder.setRef does.
                    long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                    return name == SnapshotRefs.MainBranch
                        ? md with { Refs = refs, LastUpdatedMs = now, SnapshotLog = [.. md.SnapshotLog, new SnapshotLogEntry(now, r.SnapshotId)] }
                        : md with { Refs = refs };
                });
                break;
            }
            case "property":
                await CommitAsync(md =>
                {
                    var properties = md.Properties.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
                    properties[step.GetProperty("key").GetString()!] = step.GetProperty("value").GetString()!;
                    return md with { Properties = properties };
                });
                break;
            case "stats":
                await CommitAsync(md => md with
                {
                    Statistics = [.. md.Statistics ?? [], new StatisticsFile(
                        ids[step.GetProperty("snapshot").GetInt32()], _metadataDir + step.GetProperty("name").GetString(), 100, 20, [])],
                });
                break;
            case "partitionStats":
                await CommitAsync(md => md with
                {
                    PartitionStatistics = [.. md.PartitionStatistics ?? [], new PartitionStatisticsFile(
                        ids[step.GetProperty("snapshot").GetInt32()], _metadataDir + step.GetProperty("name").GetString(), 50)],
                });
                break;
            case "addColumn":
                await CommitAsync(md => new SchemaUpdate(md).AddColumn(step.GetProperty("name").GetString()!, IcebergType.Int).Apply());
                break;
            case "addPartitionField":
                await CommitAsync(md => new PartitionSpecUpdate(md).AddField(step.GetProperty("name").GetString()!).Apply());
                break;
            default:
                throw new ArgumentException(op);
        }
    }

    private static PartitionData P1 => new([new PartitionValue(1000, "p", IcebergType.Int, 1)]);

    private async Task<PartitionSpec> SpecAsync(ValidatingFileSystemCatalog catalog) =>
        (await catalog.LoadTableAsync(_id)).CurrentSpec;

    /// <summary>A data file with 10 rows, every partition field of <paramref name="spec"/> 1, as the oracle's.</summary>
    private DataFile Data(string name, PartitionSpec spec) => new()
    {
        FilePath = _data + name + ".parquet",
        FileFormat = FileFormat.Parquet,
        RecordCount = 10,
        FileSizeInBytes = 1010,
        Partition = new PartitionData(spec.Fields.Select(f => new PartitionValue(f.FieldId, f.Name, IcebergType.Int, 1)).ToList()),
        SpecId = spec.SpecId,
        ValueCounts = new Dictionary<int, long> { [1] = 10, [2] = 10 },
        NullValueCounts = new Dictionary<int, long> { [1] = 0, [2] = 0 },
        LowerBounds = new Dictionary<int, byte[]> { [1] = BitConverter.GetBytes(1), [2] = BitConverter.GetBytes(1) },
        UpperBounds = new Dictionary<int, byte[]> { [1] = BitConverter.GetBytes(10), [2] = BitConverter.GetBytes(1) },
    };

    /// <summary>"name&gt;data@file:offset", as the oracle's: a DV in file.puffin in v3, pos-name.parquet in v2.</summary>
    private DataFile PositionDelete(int version, string spec)
    {
        string name = spec[..spec.IndexOf('>')];
        string dataFile = spec[(spec.IndexOf('>') + 1)..spec.IndexOf('@')];
        string file = spec[(spec.IndexOf('@') + 1)..spec.IndexOf(':')];
        long offset = long.Parse(spec[(spec.IndexOf(':') + 1)..], CultureInfo.InvariantCulture);
        return version >= 3
            ? new()
            {
                Content = FileContent.PositionDeletes,
                FilePath = _data + file + ".puffin",
                FileFormat = FileFormat.Puffin,
                RecordCount = 2,
                FileSizeInBytes = 500,
                Partition = P1,
                ReferencedDataFile = _data + dataFile + ".parquet",
                ContentOffset = offset,
                ContentSizeInBytes = 44,
            }
            : new()
            {
                Content = FileContent.PositionDeletes,
                FilePath = _data + "pos-" + name + ".parquet",
                FileFormat = FileFormat.Parquet,
                RecordCount = 2,
                FileSizeInBytes = 600,
                Partition = P1,
                ReferencedDataFile = _data + dataFile + ".parquet",
            };
    }
}
