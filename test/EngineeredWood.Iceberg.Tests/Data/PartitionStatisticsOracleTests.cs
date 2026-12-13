// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para>Partition statistics (#1170) against Iceberg Java 1.12 itself.
/// <c>TestData/partition-stats/PartitionStatsOracle.java</c> ran each scenario's steps on Java's core classes, computed
/// and registered statistics files with <c>PartitionStatsHandler</c> and <c>UpdatePartitionStatistics</c>, and read
/// them back with <c>PartitionStatisticsScan</c>. Here the same steps run on EngineeredWood, and
/// <see cref="ComputePartitionStatistics"/> must compute the same way (in full, incrementally, or returning the
/// snapshot's file), refuse what Java refuses, write the same format, and read back the same rows in the same
/// order.</para>
/// <para>Files are synthetic: only their manifest entries exist. The statistics files are real.</para>
/// </summary>
public sealed class PartitionStatisticsOracleTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-partition-stats-oracle-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");
    private readonly List<long> _labels = [];
    private readonly Dictionary<long, long> _timestamps = [];
    private ValidatingFileSystemCatalog _catalog = null!;
    private int _deleteCount;

    private const string Data = "file:/data/";

    private static readonly Schema TableSchema = new(0,
    [
        new NestedField(1, "id", IcebergType.Int, true),
        new NestedField(2, "p", IcebergType.Int, true),
    ]);

    public PartitionStatisticsOracleTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private static readonly Lazy<List<JsonElement>> Vectors = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "partition-stats", "partition-stats-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.EnumerateArray().Select(e => e.Clone()).ToList();
    });

    public static TheoryData<int, string> Scenarios()
    {
        var data = new TheoryData<int, string>();
        for (int i = 0; i < Vectors.Value.Count; i++)
            data.Add(i, $"v{Vectors.Value[i].GetProperty("formatVersion").GetInt32()} {Vectors.Value[i].GetProperty("scenario").GetString()}");
        return data;
    }

    [Fact]
    public void TheVectorsCoverEveryScenario()
    {
        // Regenerate with PartitionStatsOracle.java if this changes.
        Assert.Equal(52, Vectors.Value.Count);
    }

    [Theory]
    [MemberData(nameof(Scenarios))]
    public async Task ComputesAsJavaDoes(int index, string scenario)
    {
        _ = scenario;
        var v = Vectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();
        var properties = TestCatalogs.FormatVersion(version).ToDictionary(p => p.Key, p => p.Value);
        foreach (var p in v.GetProperty("properties").EnumerateObject())
            properties[p.Name] = p.Value.GetString()!;
        await CreateAsync(v.GetProperty("partitioned").GetBoolean(), properties);

        var expected = v.GetProperty("results").EnumerateArray().ToList();
        int result = 0;
        foreach (var step in v.GetProperty("steps").EnumerateArray())
        {
            var items = step.GetProperty("items").EnumerateArray().Select(i => i.GetString()!).ToList();
            if (step.GetProperty("op").GetString() == "stats")
                await CheckStatsAsync(expected[result++], items.Count == 0 ? null : items[0]);
            else
                await ApplyAsync(step.GetProperty("op").GetString()!, items);

            var md = (await _catalog.LoadTableAsync(_id)).Metadata;
            if (md.CurrentSnapshotId is { } current and not -1 && !_labels.Contains(current))
            {
                _labels.Add(current);
                _timestamps[current] = md.Snapshots.Single(s => s.SnapshotId == current).TimestampMs;
            }
        }
        Assert.Equal(expected.Count, result);
    }

    private async Task CheckStatsAsync(JsonElement java, string? at)
    {
        string? javaError = java.GetProperty("error").GetString();
        var action = new ComputePartitionStatistics(_resolver);
        if (at is not null)
            action.Snapshot(SnapshotOf(at));

        if (javaError is not null)
        {
            var e = await Assert.ThrowsAnyAsync<Exception>(() => action.ExecuteAsync(_catalog, _id));
            Assert.True(e is ArgumentException or InvalidOperationException or NotSupportedException, e.ToString());
            Assert.Equal(javaError, e.Message);
            return;
        }

        var result = await action.ExecuteAsync(_catalog, _id);
        Assert.Equal(java.GetProperty("computation").GetString(), result.Computation.ToString().ToLowerInvariant());
        Assert.Equal(java.GetProperty("format").GetString(), result.StatisticsFile is { } file
            ? file.StatisticsPath[(file.StatisticsPath.LastIndexOf('.') + 1)..]
            : null);

        var md = result.Table.Metadata;
        var rows = result.StatisticsFile is { } f
            ? await PartitionStatisticsFiles.ReadAsync(md, _resolver, f.SnapshotId)
            : [];
        Assert.Equal(
            java.GetProperty("rows").EnumerateArray().Select(r => r.GetString()!).ToList(),
            rows.Select(r => Row(md, r)).ToList());
        if (result.StatisticsFile is { } registered)
            Assert.Equal(registered, md.PartitionStatistics!.Single(s => s.SnapshotId == registered.SnapshotId));
    }

    /// <summary>A row as the oracle prints it.</summary>
    private string Row(TableMetadata md, PartitionStatistics r)
    {
        string at = r.LastUpdatedAt is not { } ts ? "null"
            : r.LastUpdatedSnapshotId is { } s && _timestamps.TryGetValue(s, out var expected) && expected == ts ? "ok"
            : ts.ToString(CultureInfo.InvariantCulture);
        string partition = "(" + string.Join(",", r.Partition.Values.Select(p => p.Value?.ToString() ?? "null")) + ")";
        return string.Join("|",
            r.SpecId, partition, r.DataRecordCount, r.DataFileCount, r.TotalDataFileSizeInBytes,
            r.PositionDeleteRecordCount, r.PositionDeleteFileCount, r.EqualityDeleteRecordCount, r.EqualityDeleteFileCount,
            r.TotalRecordCount?.ToString(CultureInfo.InvariantCulture) ?? "null",
            r.LastUpdatedSnapshotId is { } id ? Label(id) : "null", at,
            md.FormatVersion >= 3 ? r.DvCount.ToString(CultureInfo.InvariantCulture) : "-");
    }

    private string Label(long id) => _labels.IndexOf(id) is var i and >= 0 ? "s" + i.ToString(CultureInfo.InvariantCulture) : "?";

    private long SnapshotOf(string label)
    {
        int i = int.Parse(label[1..], CultureInfo.InvariantCulture);
        return i < _labels.Count ? _labels[i] : 123456789L;
    }

    // ── Replay ──

    private async Task CreateAsync(bool partitioned, IReadOnlyDictionary<string, string> properties)
    {
        _catalog = TestCatalogs.FileSystem(_fs);
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        var spec = partitioned ? new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity)]) : PartitionSpec.Unpartitioned;
        await _catalog.CreateTableAsync(_id, TableSchema, spec, properties: properties);
    }

    private async Task ApplyAsync(string op, List<string> items)
    {
        var table = await _catalog.LoadTableAsync(_id);
        switch (op)
        {
            case "append":
            {
                var append = new AppendFiles(_resolver);
                foreach (var f in items)
                    append.AppendFile(DataFile(f, table.CurrentSpec));
                await append.CommitAsync(_catalog, _id);
                break;
            }
            case "deletes":
            {
                var delta = new RowDelta(_resolver);
                foreach (var d in items)
                    delta.AddDeletes(await DeleteAsync(table, d));
                await delta.CommitAsync(_catalog, _id);
                break;
            }
            case "deleteData":
            {
                var delete = new DeleteFiles(_resolver);
                foreach (var f in items)
                    delete.DeleteFile(Data + f + ".parquet");
                await delete.CommitAsync(_catalog, _id);
                break;
            }
            case "evolveSpec":
                await _catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id").Apply());
                break;
            case "upgrade":
                await _catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(table.Metadata, 3));
                break;
            case "replace":
            {
                string change = items[0];
                var rewrite = new RewriteFiles(_resolver).ValidateFromSnapshot(table.Metadata.CurrentSnapshotId!.Value);
                foreach (var f in change[..change.IndexOf('>')].Split(','))
                    rewrite.DeleteFile((await TaskAsync(table, f)).File);
                rewrite.AddFile(DataFile(change[(change.IndexOf('>') + 1)..], table.CurrentSpec));
                await rewrite.CommitAsync(_catalog, _id);
                break;
            }
            case "unregister":
            {
                var update = new UpdatePartitionStatistics(table.Metadata);
                foreach (var f in table.Metadata.PartitionStatistics ?? [])
                    update.Remove(f.SnapshotId);
                await _catalog.CommitTableAsync(table, update.Apply());
                break;
            }
            case "corrupt":
            {
                var fs = new LocationFileSystem(_resolver);
                foreach (var f in table.Metadata.PartitionStatistics ?? [])
                    await fs.WriteAllBytesAsync(f.StatisticsPath, System.Text.Encoding.UTF8.GetBytes("not a partition statistics file"));
                break;
            }
            case "expire":
                await new ExpireSnapshots(_resolver).ExpireSnapshotId(SnapshotOf(items[0]))
                    .CleanupLevel(ExpireCleanupLevel.None).CommitAsync(_catalog, _id);
                break;
            case "rollback":
                await _catalog.CommitTableAsync(table, TimeTravel.Rollback(table.Metadata, SnapshotOf(items[0])));
                break;
            case "replaceDv":
            {
                var parts = items[0].Split(':');
                var task = await TaskAsync(table, parts[0]);
                var old = task.Deletes.Select(d => d.File).Single(d => d.FileFormat == FileFormat.Puffin);
                await new RowDelta(_resolver).RemoveDeletes(old)
                    .AddDeletes(await DeleteAsync(table, $"dv>{parts[0]}:{parts[1]}"))
                    .ValidateFromSnapshot(table.Metadata.CurrentSnapshotId!.Value)
                    .CommitAsync(_catalog, _id);
                break;
            }
            default:
                throw new ArgumentException(op);
        }
    }

    /// <summary>"name:p:size:rows[:id]" under <paramref name="spec"/> (an id field, if any, is 0 or id, "null" for
    /// none), as the oracle's.</summary>
    private static DataFile DataFile(string description, PartitionSpec spec)
    {
        var parts = description.Split(':');
        return new DataFile
        {
            FilePath = Data + parts[0] + ".parquet",
            FileFormat = FileFormat.Parquet,
            FileSizeInBytes = long.Parse(parts[2], CultureInfo.InvariantCulture),
            RecordCount = long.Parse(parts[3], CultureInfo.InvariantCulture),
            SpecId = spec.SpecId,
            Partition = Partition(spec, parts[1], parts.Length > 4 ? parts[4] : "0"),
        };
    }

    private static PartitionData Partition(PartitionSpec spec, string p, string id = "0") =>
        new(spec.Fields.Select(f => new PartitionValue(
            f.FieldId, f.Name, IcebergType.Int, f.Name == "p" ? Int(p) : Int(id))).ToList());

    private static int? Int(string value) => value == "null" ? null : int.Parse(value, CultureInfo.InvariantCulture);

    private async Task<EngineeredWood.Iceberg.Expressions.FileScanTask> TaskAsync(Table table, string name)
    {
        var plan = await new EngineeredWood.Iceberg.Expressions.TableScan(table.Metadata, _resolver).PlanFilesAsync();
        return plan.Tasks.Single(t => t.File.FilePath == Data + name + ".parquet");
    }

    /// <summary>A delete file, as the oracle's <c>delete</c> builds it.</summary>
    private async Task<DataFile> DeleteAsync(Table table, string description)
    {
        bool scoped = description.Contains('>');
        int split = description.IndexOf(scoped ? '>' : '@');
        string kind = description[..split];
        string target = description[(split + 1)..description.IndexOf(':')];
        long rows = long.Parse(description.Split(':')[1], CultureInfo.InvariantCulture);
        string name = $"{kind}-{target}-{_deleteCount++}";
        if (scoped)
        {
            var of = await TaskAsync(table, target);
            return kind == "dv"
                ? new DataFile
                {
                    Content = FileContent.PositionDeletes, FilePath = Data + name + ".puffin", FileFormat = FileFormat.Puffin,
                    FileSizeInBytes = 500, RecordCount = rows, SpecId = of.SpecId, Partition = of.File.Partition,
                    ReferencedDataFile = of.File.FilePath, ContentOffset = 4, ContentSizeInBytes = 40,
                }
                : new DataFile
                {
                    Content = FileContent.PositionDeletes, FilePath = Data + name + ".parquet", FileFormat = FileFormat.Parquet,
                    FileSizeInBytes = 600, RecordCount = rows, SpecId = of.SpecId, Partition = of.File.Partition,
                    ReferencedDataFile = of.File.FilePath,
                };
        }
        return new DataFile
        {
            Content = kind == "eq" ? FileContent.EqualityDeletes : FileContent.PositionDeletes,
            FilePath = Data + name + ".parquet", FileFormat = FileFormat.Parquet, FileSizeInBytes = 700, RecordCount = rows,
            SpecId = table.CurrentSpec.SpecId, Partition = Partition(table.CurrentSpec, target),
            EqualityIds = kind == "eq" ? [1] : null,
        };
    }
}
