// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <para>Compaction (#1163) against Iceberg Java 1.12 itself. <c>TestData/rewrite-data-files/RewriteDataFilesOracle.java</c>
/// built each scenario's table from synthetic files (manifest entries only) and ran the classes behind Spark's
/// <c>RewriteDataFiles</c> action:</para>
/// <list type="bullet">
/// <item><c>plan-vectors.json</c>: <c>BinPackRewriteFilePlanner</c> with the scenario's options. EW plans the same
/// table with the same options (<see cref="RewriteDataFiles.PlanAsync"/>) and must make the same groups, sizes and
/// expected outputs, or refuse with the same message.</item>
/// <item><c>commit-vectors.json</c>: a compaction of every file (rewrite-all), a rival commit, then
/// <c>RewriteDataFilesCommitManager.commitFileGroups</c>. EW commits the same groups, with the same output files, after
/// the same rival, and must refuse what Java refuses or leave the same live files at the same sequence numbers and row
/// ids, with the same snapshot summary.</item>
/// </list>
/// <para>Java orders a table's partitions as a hash map does; EW orders them as its scan meets them. So for a
/// partitioned table under the default job order, groups are compared as a set, and global indexes are compared only
/// for an unpartitioned table. Java's scan of several manifests may also list a group's files in another order: files
/// are compared as a set.</para>
/// </summary>
public sealed partial class RewriteDataFilesOracleTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rewrite-oracle-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");
    private ValidatingFileSystemCatalog _catalog = null!;
    private string _data = "";
    private int _deleteCount;

    private static readonly Schema TableSchema = new(0,
    [
        new NestedField(1, "id", IcebergType.Int, true),
        new NestedField(2, "p", IcebergType.Int, true),
    ]);

    public RewriteDataFilesOracleTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private static List<JsonElement> Load(string name)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "rewrite-data-files", name);
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.EnumerateArray().Select(e => e.Clone()).ToList();
    }

    private static readonly Lazy<List<JsonElement>> PlanVectors = new(() => Load("plan-vectors.json"));
    private static readonly Lazy<List<JsonElement>> CommitVectors = new(() => Load("commit-vectors.json"));
    private static readonly Lazy<List<JsonElement>> SortOrderVectors = new(() => Load("sort-order-vectors.json"));

    private static TheoryData<int, string> Names(List<JsonElement> vectors)
    {
        var data = new TheoryData<int, string>();
        for (int i = 0; i < vectors.Count; i++)
            data.Add(i, $"v{vectors[i].GetProperty("formatVersion").GetInt32()} {vectors[i].GetProperty("scenario").GetString()}");
        return data;
    }

    public static TheoryData<int, string> PlanScenarios() => Names(PlanVectors.Value);

    public static TheoryData<int, string> CommitScenarios() => Names(CommitVectors.Value);

    [Fact]
    public void TheVectorsCoverEveryScenario()
    {
        // Regenerate with RewriteDataFilesOracle.java if these change.
        Assert.Equal(102, PlanVectors.Value.Count);
        Assert.Equal(31, SortOrderVectors.Value.Count);
        Assert.Equal(21, CommitVectors.Value.Count);
        // Java's scan task length is the file's size, which EW plans with.
        Assert.All(PlanVectors.Value.Where(v => v.GetProperty("error").ValueKind == JsonValueKind.Null),
            v => Assert.True(v.GetProperty("lengthsAreSizes").GetBoolean()));
    }

    [Theory]
    [MemberData(nameof(PlanScenarios))]
    public async Task PlansAsJavaDoes(int index, string scenario)
    {
        _ = scenario;
        var v = PlanVectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();
        bool partitioned = v.GetProperty("partitioned").GetBoolean();
        await CreateAsync(version, partitioned);
        foreach (var step in v.GetProperty("steps").EnumerateArray())
            await ApplyAsync(version, step);

        var rewrite = new RewriteDataFiles(_resolver);
        var options = v.GetProperty("options");
        foreach (var option in options.EnumerateObject())
            Set(rewrite, option.Name, option.Value.GetString()!);
        if (v.GetProperty("filterP").ValueKind == JsonValueKind.Number)
            rewrite.Filter(IcebergExpressions.Equal("p", v.GetProperty("filterP").GetInt32()));

        string? javaError = v.GetProperty("error").GetString();
        if (javaError is not null)
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() => rewrite.PlanAsync(_catalog, _id));
            Assert.Equal(javaError, e.Message);
            return;
        }

        var plan = await rewrite.PlanAsync(_catalog, _id);
        var java = v.GetProperty("groups").EnumerateArray().Select(g => Describe(
            g.GetProperty("partition").GetString()!,
            g.GetProperty("partitionIndex").GetInt32(),
            g.GetProperty("files").EnumerateArray().Select(f => f.GetString()!),
            g.GetProperty("inputSize").GetInt64(),
            g.GetProperty("expectedOutputFiles").GetInt32(),
            g.GetProperty("maxOutputFileSize").GetInt64(),
            g.GetProperty("inputSplitSize").GetInt64(),
            g.GetProperty("outputSpecId").GetInt32(),
            g.GetProperty("danglingDVs").GetInt32())).ToList();
        var ew = plan.Groups.Select(g => Describe(
            Show(g.Info.Partition), g.Info.PartitionIndex, g.Tasks.Select(t => Name(t.File.FilePath)), g.InputFilesSizeInBytes,
            g.ExpectedOutputFiles, g.MaxOutputFileSize, g.InputSplitSize, g.OutputSpecId, g.DeletionVectors.Count)).ToList();

        bool ordered = !partitioned || (options.TryGetProperty("rewrite-job-order", out var order) && order.GetString() != "none");
        if (ordered)
            Assert.Equal(java, ew);
        else
            Assert.Equal(java.OrderBy(s => s, StringComparer.Ordinal), ew.OrderBy(s => s, StringComparer.Ordinal));

        if (!partitioned)
            Assert.Equal(
                v.GetProperty("groups").EnumerateArray().Select(g => g.GetProperty("globalIndex").GetInt32()),
                plan.Groups.Select(g => g.Info.GlobalIndex));
        else
            Assert.Equal(Enumerable.Range(1, plan.Groups.Count), plan.Groups.Select(g => g.Info.GlobalIndex).OrderBy(i => i));
    }

    [Theory]
    [MemberData(nameof(CommitScenarios))]
    public async Task CommitsAsJavaDoes(int index, string scenario)
    {
        _ = scenario;
        var v = CommitVectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();
        await CreateAsync(version, partitioned: true);
        foreach (var step in v.GetProperty("setup").EnumerateArray())
            await ApplyAsync(version, step);

        var plan = await new RewriteDataFiles(_resolver).RewriteAll().PlanAsync(_catalog, _id);
        long start = plan.StartingSnapshotId!.Value;
        // Java's groups, by partition: the same files, and the output file Java wrote for each.
        var javaGroups = v.GetProperty("groups").EnumerateArray()
            .ToDictionary(g => g.GetProperty("partition").GetString()!, g => g);
        Assert.Equal(javaGroups.Keys.OrderBy(k => k, StringComparer.Ordinal),
            plan.Groups.Select(g => Show(g.Info.Partition)).OrderBy(k => k, StringComparer.Ordinal));
        var spec = plan.Table.CurrentSpec;
        var groups = new List<(RewriteFileGroup, IReadOnlyList<DataFile>)>();
        foreach (var group in plan.Groups)
        {
            var java = javaGroups[Show(group.Info.Partition)];
            Assert.Equal(
                java.GetProperty("files").EnumerateArray().Select(f => f.GetString()!).OrderBy(f => f, StringComparer.Ordinal),
                group.Tasks.Select(t => Name(t.File.FilePath)).OrderBy(f => f, StringComparer.Ordinal));
            Assert.Equal(java.GetProperty("danglingDVs").GetInt32(), group.DeletionVectors.Count);
            string added = java.GetProperty("added")[0].GetString()!;  // "c1.parquet:20"
            string name = added[..added.IndexOf('.')];
            long rows = long.Parse(added[(added.IndexOf(':') + 1)..], CultureInfo.InvariantCulture);
            int p = (int)group.Info.Partition.Values[0].Value!;
            groups.Add((group, [Data($"{name}:{p}:100:{rows}", spec)]));
        }

        foreach (var step in v.GetProperty("rival").EnumerateArray())
            await ApplyAsync(version, step);

        var commit = RewriteDataFiles.NewCommit(
            _resolver, plan.Table.Metadata, start, v.GetProperty("useStartingSequenceNumber").GetBoolean(), branch: null,
            new Dictionary<string, string>(), groups);
        string? javaError = v.GetProperty("error").GetString();
        if (javaError is not null)
        {
            var e = await Assert.ThrowsAnyAsync<Exception>(() => commit.CommitAsync(_catalog, _id));
            if (javaError.StartsWith("Missing required files to delete: ", StringComparison.Ordinal))
            {
                // EW refuses a removal of a file the table no longer holds in its own words (#1065).
                Assert.IsType<CommitValidationException>(e);
                Assert.StartsWith("Cannot remove files the table does not contain", e.Message);
                Assert.Contains(Name(javaError["Missing required files to delete: ".Length..]), e.Message);
                return;
            }
            Assert.Equal(Normalize(javaError), Normalize(e.Message));
            return;
        }

        var table = await commit.CommitAsync(_catalog, _id);
        var md = table.Metadata;
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        Assert.Equal(v.GetProperty("operation").GetString(), snapshot.Summary!["operation"]);
        // The vectors leave out Java's iceberg-version; EW's names EW.
        Assert.Equal(IcebergEnvironment.IcebergVersion, snapshot.Summary![IcebergEnvironment.IcebergVersionKey]);
        var summary = snapshot.Summary!.Where(kv => kv.Key is not ("operation" or IcebergEnvironment.IcebergVersionKey))
            .OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}");
        Assert.Equal(
            v.GetProperty("summary").EnumerateObject().Select(p => $"{p.Name}={p.Value.GetString()}"), summary);
        Assert.Equal(v.GetProperty("sequenceNumber").GetInt64(), snapshot.SequenceNumber);
        Assert.Equal(Nullable(v.GetProperty("firstRowId")), snapshot.FirstRowId);
        Assert.Equal(Nullable(v.GetProperty("addedRows")), snapshot.AddedRows);
        Assert.Equal(Nullable(v.GetProperty("nextRowId")), md.NextRowId);
        // Java orders the new files by a hash set's iteration, so which takes which ids differs: compare the files
        // without their first row ids, and check EW's ids are a contiguous, disjoint run from the snapshot's.
        static string WithoutRowId(string f) => f.Contains('#') ? f[..f.IndexOf('#')] : f;
        var live = await LiveAsync(md);
        Assert.Equal(v.GetProperty("live").EnumerateArray().Select(f => WithoutRowId(f.GetString()!)), live.Select(WithoutRowId));
        if (snapshot.FirstRowId is { } first)
        {
            var added = groups.SelectMany(g => g.Item2).Select(f => Name(f.FilePath)).ToHashSet();
            var scanned = await new EngineeredWood.Iceberg.Expressions.TableScan(md, _resolver).PlanFilesAsync();
            long next = first;
            foreach (var t in scanned.Tasks.Where(t => added.Contains(Name(t.File.FilePath))).OrderBy(t => t.FirstRowId))
            {
                Assert.Equal(next, t.FirstRowId);
                next += t.File.RecordCount;
            }
            Assert.Equal(first + snapshot.AddedRows, next);
        }
    }

    public static TheoryData<int, string> SortOrderScenarios()
    {
        var data = new TheoryData<int, string>();
        for (int i = 0; i < SortOrderVectors.Value.Count; i++)
        {
            var v = SortOrderVectors.Value[i];
            data.Add(i, $"{v.GetProperty("kind").GetString()} {v.GetProperty("scenario").GetString()}");
        }
        return data;
    }

    /// <summary>
    /// <c>sort-order-vectors.json</c>: Java's <c>SortOrderUtil.buildSortOrder</c> (the partition fields a sorted
    /// rewrite puts first) and <c>findTableSortOrder</c> (the sort order id its files record).
    /// </summary>
    [Theory]
    [MemberData(nameof(SortOrderScenarios))]
    public void SortOrdersAsJavaDoes(int index, string scenario)
    {
        _ = scenario;
        var v = SortOrderVectors.Value[index];
        if (v.GetProperty("kind").GetString() == "build")
        {
            var spec = new PartitionSpec(0, v.GetProperty("spec").EnumerateArray()
                .Select((f, i) =>
                {
                    var (transform, source) = Term(f.GetString()!);
                    return new PartitionField(source, 1000 + i, $"f{i}", transform);
                }).ToList());
            var built = SortOrderUtil.BuildSortOrder(spec, Fields(v.GetProperty("order")));
            Assert.Equal(v.GetProperty("result").EnumerateArray().Select(f => f.GetString()!), built.Select(ShowField));
            return;
        }

        var orders = v.GetProperty("tableOrders").EnumerateArray()
            .Select(o => new SortOrder(o.GetProperty("id").GetInt32(), Fields(o.GetProperty("fields")))).ToList();
        Assert.Equal(v.GetProperty("orderId").GetInt32(),
            SortOrderUtil.FindTableSortOrder(orders, Fields(v.GetProperty("requested"))).OrderId);
    }

    /// <summary>"bucket[16](1)": a transform and its source.</summary>
    private static (Transform Transform, int Source) Term(string term)
    {
        int open = term.LastIndexOf('(');
        return (EngineeredWood.Iceberg.Serialization.TransformConverter.Parse(term[..open]),
            int.Parse(term[(open + 1)..^1], CultureInfo.InvariantCulture));
    }

    /// <summary>Java's sort fields, each "transform(source) ASC NULLS FIRST".</summary>
    private static List<SortField> Fields(JsonElement fields) => fields.EnumerateArray().Select(f =>
    {
        var parts = f.GetString()!.Split(' ');
        var (transform, source) = Term(parts[0]);
        return new SortField(source, transform, parts[1] == "ASC" ? SortDirection.Asc : SortDirection.Desc,
            parts[3] == "FIRST" ? NullOrder.NullsFirst : NullOrder.NullsLast);
    }).ToList();

    private static string ShowField(SortField f) =>
        $"{EngineeredWood.Iceberg.Serialization.TransformConverter.Format(f.Transform)}({f.SourceId}) " +
        $"{(f.Direction == SortDirection.Asc ? "ASC" : "DESC")} NULLS {(f.NullOrder == NullOrder.NullsFirst ? "FIRST" : "LAST")}";

    [Fact]
    public async Task CompressionFactorIsRefusedForBinPack()
    {
        // Java's action refuses an option that neither it nor the bin-pack rewriter takes.
        await CreateAsync(2, partitioned: false);
        await ApplyAsync(2, JsonDocument.Parse("""{"op": "append", "items": ["a:0:100:10"]}""").RootElement);
        var e = await Assert.ThrowsAsync<ArgumentException>(
            () => new RewriteDataFiles(_resolver).CompressionFactor(2).PlanAsync(_catalog, _id));
        Assert.Equal("Cannot use options [compression-factor], they are not supported by the action or the rewriter BIN-PACK", e.Message);
    }

    // ── Replay ──

    private async Task CreateAsync(int version, bool partitioned)
    {
        _catalog = TestCatalogs.FileSystem(_fs);
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        var spec = partitioned ? new PartitionSpec(0, [new PartitionField(2, 1000, "p", Transform.Identity)]) : PartitionSpec.Unpartitioned;
        var created = await _catalog.CreateTableAsync(_id, TableSchema, spec, properties: TestCatalogs.FormatVersion(version));
        _data = StorageLocation.Parse(created.Location).Combine("data").ToString() + "/";
    }

    private async Task ApplyAsync(int version, JsonElement step)
    {
        var items = step.GetProperty("items").EnumerateArray().Select(i => i.GetString()!).ToList();
        var table = await _catalog.LoadTableAsync(_id);
        switch (step.GetProperty("op").GetString())
        {
            case "append":
            {
                var append = new AppendFiles(_resolver);
                foreach (var f in items)
                    append.AppendFile(Data(f, table.CurrentSpec));
                await append.CommitAsync(_catalog, _id);
                break;
            }
            case "deletes":
            {
                var delta = new RowDelta(_resolver);
                foreach (var d in items)
                    delta.AddDeletes(await DeleteAsync(table, version, d));
                await delta.CommitAsync(_catalog, _id);
                break;
            }
            case "deleteData":
            {
                var delete = new DeleteFiles(_resolver);
                foreach (var f in items)
                    delete.DeleteFile(_data + f + ".parquet");
                await delete.CommitAsync(_catalog, _id);
                break;
            }
            case "evolveSpec":
                await _catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id").Apply());
                break;
            case "upgrade":
                await _catalog.CommitTableAsync(table, new PropertiesUpdate(table.Metadata).Set("format-version", "3").Apply());
                break;
            case "replace":
            {
                // "f1,f2>name:p:size:rows": validated from the current snapshot, as the oracle's newRewrite.
                string change = items[0];
                var plan = await new EngineeredWood.Iceberg.Expressions.TableScan(table.Metadata, _resolver).PlanFilesAsync();
                var rewrite = new RewriteFiles(_resolver).ValidateFromSnapshot(table.Metadata.CurrentSnapshotId!.Value);
                foreach (var f in change[..change.IndexOf('>')].Split(','))
                    rewrite.DeleteFile(plan.Tasks.Single(t => Name(t.File.FilePath) == f + ".parquet").File);
                rewrite.AddFile(Data(change[(change.IndexOf('>') + 1)..], table.CurrentSpec));
                await rewrite.CommitAsync(_catalog, _id);
                break;
            }
            case "property":
            {
                string kv = items[0];
                var properties = table.Metadata.Properties.ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal);
                properties[kv[..kv.IndexOf('=')]] = kv[(kv.IndexOf('=') + 1)..];
                await _catalog.CommitTableAsync(table, table.Metadata with { Properties = properties });
                break;
            }
            default:
                throw new ArgumentException(step.GetProperty("op").GetString());
        }
    }

    /// <summary>"name:p:size:rows[:lo-hi]" under <paramref name="spec"/> (an id field, if any, is 0), as the oracle's.</summary>
    private DataFile Data(string description, PartitionSpec spec)
    {
        var parts = description.Split(':');
        int p = int.Parse(parts[1], CultureInfo.InvariantCulture);
        var file = new DataFile
        {
            FilePath = _data + parts[0] + ".parquet",
            FileFormat = FileFormat.Parquet,
            FileSizeInBytes = long.Parse(parts[2], CultureInfo.InvariantCulture),
            RecordCount = long.Parse(parts[3], CultureInfo.InvariantCulture),
            SpecId = spec.SpecId,
            Partition = Partition(spec, p),
        };
        return parts.Length > 4 ? WithIdMetrics(file, parts[4]) : file;
    }

    /// <summary>The oracle's <c>idMetrics</c>: id runs from lo to hi ("lo-hi") over every row, none null.</summary>
    private static DataFile WithIdMetrics(DataFile file, string range)
    {
        int dash = range.IndexOf('-');
        int lo = int.Parse(range[..dash], CultureInfo.InvariantCulture);
        int hi = int.Parse(range[(dash + 1)..], CultureInfo.InvariantCulture);
        return file with
        {
            ValueCounts = new Dictionary<int, long> { [1] = file.RecordCount },
            NullValueCounts = new Dictionary<int, long> { [1] = 0 },
            LowerBounds = new Dictionary<int, byte[]> { [1] = IntBound(lo) },
            UpperBounds = new Dictionary<int, byte[]> { [1] = IntBound(hi) },
        };

        static byte[] IntBound(int value) =>
            [(byte)value, (byte)(value >> 8), (byte)(value >> 16), (byte)(value >> 24)];
    }

    private static PartitionData Partition(PartitionSpec spec, int p) =>
        new(spec.Fields.Select(f => new PartitionValue(f.FieldId, f.Name, IcebergType.Int, f.Name == "p" ? p : 0)).ToList());

    /// <summary>A delete file, as the oracle's <c>delete</c> builds it.</summary>
    private async Task<DataFile> DeleteAsync(Table table, int version, string description)
    {
        _ = version;
        bool scoped = description.Contains('>');
        int split = scoped ? description.IndexOf('>') : description.IndexOf('@');
        string kind = description[..split];
        string target = description[(split + 1)..description.IndexOf(':')];
        var fields = description.Split(':');
        long rows = long.Parse(fields[1], CultureInfo.InvariantCulture);
        string name = $"{kind}-{(target == "*" ? "all" : target)}-{_deleteCount++}";
        if (scoped)
        {
            var plan = await new EngineeredWood.Iceberg.Expressions.TableScan(table.Metadata, _resolver).PlanFilesAsync();
            var of = plan.Tasks.Single(t => Name(t.File.FilePath) == target + ".parquet");
            return kind == "dv"
                ? new DataFile
                {
                    Content = FileContent.PositionDeletes, FilePath = _data + name + ".puffin", FileFormat = FileFormat.Puffin,
                    FileSizeInBytes = 500, RecordCount = rows, SpecId = of.SpecId, Partition = of.File.Partition,
                    ReferencedDataFile = of.File.FilePath, ContentOffset = 4, ContentSizeInBytes = 40,
                }
                : new DataFile
                {
                    Content = FileContent.PositionDeletes, FilePath = _data + name + ".parquet", FileFormat = FileFormat.Parquet,
                    FileSizeInBytes = 600, RecordCount = rows, SpecId = of.SpecId, Partition = of.File.Partition,
                    ReferencedDataFile = of.File.FilePath,
                };
        }
        int p = target == "*" ? 0 : int.Parse(target, CultureInfo.InvariantCulture);
        var delete = new DataFile
        {
            Content = kind == "eq" ? FileContent.EqualityDeletes : FileContent.PositionDeletes,
            FilePath = _data + name + ".parquet", FileFormat = FileFormat.Parquet, FileSizeInBytes = 700, RecordCount = rows,
            SpecId = table.CurrentSpec.SpecId, Partition = Partition(table.CurrentSpec, p),
            EqualityIds = kind == "eq" ? [1] : null,
        };
        return fields.Length > 2 ? WithIdMetrics(delete, fields[2]) : delete;
    }

    private static void Set(RewriteDataFiles rewrite, string option, string value)
    {
        long Long() => long.Parse(value, CultureInfo.InvariantCulture);
        int Int() => int.Parse(value, CultureInfo.InvariantCulture);
        switch (option)
        {
            case "target-file-size-bytes": rewrite.TargetFileSizeBytes(Long()); break;
            case "min-file-size-bytes": rewrite.MinFileSizeBytes(Long()); break;
            case "max-file-size-bytes": rewrite.MaxFileSizeBytes(Long()); break;
            case "min-input-files": rewrite.MinInputFiles(Int()); break;
            case "rewrite-all": rewrite.RewriteAll(bool.Parse(value)); break;
            case "max-file-group-size-bytes": rewrite.MaxFileGroupSizeBytes(Long()); break;
            case "max-file-group-input-files": rewrite.MaxFileGroupInputFiles(Long()); break;
            case "delete-file-threshold": rewrite.DeleteFileThreshold(Int()); break;
            case "delete-ratio-threshold": rewrite.DeleteRatioThreshold(double.Parse(value, CultureInfo.InvariantCulture)); break;
            case "max-files-to-rewrite": rewrite.MaxFilesToRewrite(Int()); break;
            case "output-spec-id": rewrite.OutputSpecId(Int()); break;
            // Java's sort planner, SparkShufflingDataRewritePlanner: any order will do, as it plans as bin-pack does.
            case "strategy" when value == "sort":
                rewrite.Sort(new SortOrder(1, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)]));
                break;
            case "strategy" when value == "zorder": rewrite.ZOrder("id"); break;
            case "compression-factor": rewrite.CompressionFactor(double.Parse(value, CultureInfo.InvariantCulture)); break;
            case "var-length-contribution": rewrite.VarLengthContribution(Int()); break;
            case "max-output-size": rewrite.MaxOutputSize(Int()); break;
            case "rewrite-job-order":
                rewrite.JobOrder(value switch
                {
                    "none" => RewriteJobOrder.None,
                    "bytes-asc" => RewriteJobOrder.BytesAscending,
                    "bytes-desc" => RewriteJobOrder.BytesDescending,
                    "files-asc" => RewriteJobOrder.FilesAscending,
                    "files-desc" => RewriteJobOrder.FilesDescending,
                    _ => throw new ArgumentException(value),
                });
                break;
            default:
                throw new ArgumentException(option);
        }
    }

    // ── Comparison ──

    private static string Describe(
        string partition, int partitionIndex, IEnumerable<string> files, long inputSize, int expected, long maxOutput,
        long split, int spec, int dvs) =>
        $"{partition}#{partitionIndex} [{string.Join(",", files.OrderBy(f => f, StringComparer.Ordinal))}] size={inputSize} " +
        $"expected={expected} maxOutput={maxOutput} split={split} spec={spec} dvs={dvs}";

    /// <summary>A tuple as the oracle writes it: "(1)", "(null,null)", "()".</summary>
    private static string Show(PartitionData partition) =>
        "(" + string.Join(",", partition.Values.Select(v => v.Value is null ? "null" : Convert.ToString(v.Value, CultureInfo.InvariantCulture))) + ")";

    private static string Name(string location) => location[(location.LastIndexOf('/') + 1)..];

    private static long? Nullable(JsonElement e) => e.ValueKind == JsonValueKind.Null ? null : e.GetInt64();

    /// <summary>Java names a data file by its whole <c>toString</c>, EW by its location: both by the file's name.</summary>
    private static string Normalize(string message) =>
        Regex.Replace(Regex.Replace(message, @"GenericDataFile\{.*?file_path=([^,]+),.*\}", "$1"), @"file:[^ ,]*/", "");

    /// <summary>The live data files ("data name@seq#firstRowId") and delete files ("delete name@seq"), sorted, as
    /// the oracle lists them.</summary>
    private async Task<List<string>> LiveAsync(TableMetadata md)
    {
        var fs = new LocationFileSystem(_resolver);
        var files = new List<string>();
        var plan = await new EngineeredWood.Iceberg.Expressions.TableScan(md, _resolver).PlanFilesAsync();
        foreach (var t in plan.Tasks)
            files.Add($"data {Name(t.File.FilePath)}@{t.DataSequenceNumber}" + (t.FirstRowId is { } id ? $"#{id}" : ""));
        foreach (var m in await ManifestIO.ReadManifestListAsync(fs, md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId).ManifestList))
        {
            if (m.Content != ManifestContent.Deletes)
                continue;
            foreach (var e in await ManifestIO.ReadManifestAsync(fs, m.ManifestPath))
            {
                if (e.Status != ManifestEntryStatus.Deleted)
                    files.Add($"delete {Name(e.DataFile.FilePath)}@{e.SequenceNumber ?? m.SequenceNumber}");
            }
        }
        return files.Distinct().OrderBy(f => f, StringComparer.Ordinal).ToList();
    }
}
