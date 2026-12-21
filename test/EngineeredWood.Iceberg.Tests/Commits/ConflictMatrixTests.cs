// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para>Conflict validation (#1065) against Iceberg Java 1.12 itself. <c>TestData/conflicts/ConflictOracle.java</c>
/// plays each scenario through Java's <c>OverwriteFiles</c> and <c>DeleteFiles</c> and records what Java did in
/// <c>conflict-vectors.json</c>: another writer commits after the snapshot a change read, then the change commits under
/// an isolation level. This replays every scenario through <see cref="OverwriteFiles"/> and <see cref="DeleteFiles"/>,
/// committing through <see cref="TestCatalogs"/> so the lineage validator checks each commit, and requires Java's
/// outcome: the same refusal, or the same snapshot summary and the same live data and delete files.</para>
/// <para>One divergence is intended: EW refuses to remove a named file the table no longer holds at every level, where
/// Java with no validation ignores it (and commits, say, a rewrite of a file a concurrent delete removed).</para>
/// </summary>
public partial class ConflictMatrixTests : IDisposable
{
    private const string Data = "s3://bucket/db/t/data/";
    internal static readonly Schema TableSchema = new(0, [
        new NestedField(1, "id", IcebergType.Int, true),
        new NestedField(2, "p", IcebergType.Int, true),
    ]);
    internal static readonly PartitionSpec Spec = new(0, [new PartitionField(2, 1000, "p", Transform.Identity)]);

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-conflicts-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TestTableOps _ops;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;

    public ConflictMatrixTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
        _ops = new TestTableOps(_resolver);
        _id = new TableIdentifier(_ns, "t");
    }

    public void Dispose()
    {
        if (Directory.Exists(_warehouse))
            Directory.Delete(_warehouse, recursive: true);
    }

    // ── The vectors ──

    private static readonly Lazy<List<JsonElement>> Vectors = new(() => Load("conflict-vectors.json"));

    private static List<JsonElement> Load(string name)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "conflicts", name);
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.EnumerateArray().Select(e => e.Clone()).ToList();
    }

    public static TheoryData<int, string> Scenarios() => ScenariosOf(Vectors.Value);

    private static TheoryData<int, string> ScenariosOf(List<JsonElement> vectors)
    {
        var data = new TheoryData<int, string>();
        for (int i = 0; i < vectors.Count; i++)
        {
            var v = vectors[i];
            data.Add(i, $"v{v.GetProperty("formatVersion").GetInt32()} {v.GetProperty("concurrent").GetString()} then " +
                $"{v.GetProperty("operation").GetString()} ({v.GetProperty("isolation").GetString()})");
        }
        return data;
    }

    [Fact]
    public void TheVectorsCoverEveryPairAndLevel()
    {
        // 12 concurrent commits x (3 overwrites x 3 levels + 2 deletes x 4 levels) x 2 versions, and 17 special cases
        // x 3 levels x 2 versions: regenerate with ConflictOracle.java if this changes.
        Assert.Equal(12 * (3 * 3 + 2 * 4) * 2 + 17 * 3 * 2, Vectors.Value.Count);
        Assert.Contains(Vectors.Value, v => v.GetProperty("outcome").GetString() == "refused");
        Assert.Contains(Vectors.Value, v => v.GetProperty("outcome").GetString() == "committed");
    }

    [Theory]
    [MemberData(nameof(Scenarios))]
    public async Task MatchesJava(int index, string scenario)
    {
        var v = Vectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();
        string concurrent = v.GetProperty("concurrent").GetString()!;
        string operation = v.GetProperty("operation").GetString()!;
        string isolation = v.GetProperty("isolation").GetString()!;

        var (catalog, s0) = await CreateTableAsync(version);

        long? start = s0;
        Exception? error = null;
        try
        {
            if (concurrent == "special")
                start = await SpecialAsync(catalog, operation, version, s0);
            else
                await ConcurrentAsync(catalog, concurrent, version);
            await OperationAsync(catalog, concurrent == "special" ? SpecialOperation(operation) : operation, isolation, start);
        }
        catch (CommitValidationException e)
        {
            error = e;
        }

        await AssertLikeJavaAsync(catalog, v, scenario, error,
            IntendedDivergence(concurrent, operation, isolation) ? "missing" : null);
    }

    private async Task<(ValidatingFileSystemCatalog Catalog, long S0)> CreateTableAsync(int version)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: TestCatalogs.FormatVersion(version));
        var table = await new AppendFiles(_resolver).AppendFile(F1).AppendFile(F2).AppendFile(F3).CommitAsync(catalog, _id);
        return (catalog, table.Metadata.CurrentSnapshotId!.Value);
    }

    /// <summary>
    /// Requires Java's outcome: the same kind of refusal, or the same summary and live files. Where EW diverges on
    /// purpose, <paramref name="divergence"/> names what EW does instead: the kind of its refusal where Java committed,
    /// or "committed" where Java refused.
    /// </summary>
    private async Task AssertLikeJavaAsync(ICatalog catalog, JsonElement v, string scenario, Exception? error, string? divergence)
    {
        string javaOutcome = v.GetProperty("outcome").GetString()!;
        var table = await catalog.LoadTableAsync(_id);
        if (divergence == "committed")
        {
            Assert.Equal("refused", javaOutcome);
            Assert.True(error is null, $"{scenario}: expected EW to commit where Java refused: {error?.Message}");
            return;
        }
        if (divergence is not null)
        {
            Assert.Equal("committed", javaOutcome);
            Assert.True(error is not null, $"{scenario}: expected EW to refuse ({divergence}) where Java committed.");
            Assert.Equal(divergence, Kind(error!.Message));
            return;
        }

        if (javaOutcome == "refused")
        {
            Assert.True(error is not null, $"{scenario}: Java refused ({v.GetProperty("message").GetString()}), EW committed.");
            Assert.Equal(Kind(v.GetProperty("message").GetString()!), Kind(error!.Message));
            return;
        }

        Assert.True(error is null, $"{scenario}: Java committed, EW refused: {error?.Message}");
        var summary = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).Summary;
        var expected = v.GetProperty("summary").EnumerateObject()
            .Where(p => p.Name != "iceberg-version")
            .ToDictionary(p => p.Name, p => p.Value.GetString()!);
        // Each names its own library in iceberg-version.
        Assert.Equal(IcebergEnvironment.IcebergVersion, summary[IcebergEnvironment.IcebergVersionKey]);
        Assert.Equal(
            expected.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToList(),
            summary.Where(kv => kv.Key != IcebergEnvironment.IcebergVersionKey).OrderBy(kv => kv.Key, StringComparer.Ordinal).ToList());
        Assert.Equal(Names(v.GetProperty("liveDataFiles")), await LiveAsync(_ops.ListDataFilesAsync(table.Metadata)));
        Assert.Equal(Names(v.GetProperty("liveDeleteFiles")), await LiveAsync(_ops.ListDeleteFilesAsync(table.Metadata)));
    }

    /// <summary>
    /// The cells where EW refuses and Java commits: with no validation, Java skips a named file a concurrent commit
    /// already removed.
    /// </summary>
    private static bool IntendedDivergence(string concurrent, string operation, string isolation) =>
        isolation == "none"
        && concurrent is "delete-f1" or "overwrite-f1"
        && operation is "overwrite-files" or "overwrite-files-filtered" or "delete-files";

    /// <summary>What a refusal was about, from Java's message or EW's (EW keeps Java's wording but for a missing file).</summary>
    private static string Kind(string message) =>
        message.StartsWith("Found conflicting files", StringComparison.Ordinal) ? "added-data"
        : message.StartsWith("Found conflicting deleted files", StringComparison.Ordinal) ? "deleted-data"
        : message.StartsWith("Found new conflicting delete files", StringComparison.Ordinal) ? "new-delete-files"
        : message.StartsWith("Cannot commit, found new", StringComparison.Ordinal) ? "new-deletes-for-file"
        : message.StartsWith("Missing required files to delete", StringComparison.Ordinal)
          || message.StartsWith("Cannot remove files the table does not contain", StringComparison.Ordinal) ? "missing"
        : message.StartsWith("Cannot delete file where some, but not all, rows match", StringComparison.Ordinal) ? "partial"
        : message.StartsWith("Cannot determine history", StringComparison.Ordinal) ? "history"
        : message.StartsWith("Cannot commit, missing data files", StringComparison.Ordinal) ? "missing-data"
        : message.StartsWith("Found concurrently added DV", StringComparison.Ordinal)
          || message.StartsWith("Cannot add a deletion vector for", StringComparison.Ordinal) ? "dv"
        : message.StartsWith("Cannot delete data files", StringComparison.Ordinal) ? "referenced-removed"
        : message.StartsWith("Snapshot ", StringComparison.Ordinal) && message.Contains(" is not an ancestor of ") ? "not-ancestor"
        : "other: " + message;

    private static List<string> Names(JsonElement array) => array.EnumerateArray().Select(e => e.GetString()!).ToList();

    private static async Task<List<string>> LiveAsync(ValueTask<IReadOnlyList<DataFile>> files) =>
        (await files).Select(f => f.FilePath[(f.FilePath.LastIndexOf('/') + 1)..]).OrderBy(n => n, StringComparer.Ordinal).ToList();

    // ── The scenarios, as ConflictOracle.java plays them ──

    private async Task ConcurrentAsync(ICatalog catalog, string name, int version)
    {
        switch (name)
        {
            case "none": break;
            case "append-p1": await new AppendFiles(_resolver).AppendFile(DataFile("n1", 1, 3, 100, 102)).CommitAsync(catalog, _id); break;
            case "append-p2": await new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202)).CommitAsync(catalog, _id); break;
            case "delete-f1": await new DeleteFiles(_resolver).DeleteFile(F1).CommitAsync(catalog, _id); break;
            case "delete-f2": await new DeleteFiles(_resolver).DeleteFile(F2).CommitAsync(catalog, _id); break;
            case "delete-f3": await new DeleteFiles(_resolver).DeleteFile(F3).CommitAsync(catalog, _id); break;
            case "posdel-f1": await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id); break;
            case "posdel-f2": await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f2", 1)).CommitAsync(catalog, _id); break;
            case "posdel-f3": await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f3", 2)).CommitAsync(catalog, _id); break;
            case "eqdel-p1": await new RowDelta(_resolver).AddDeletes(EqualityDelete("eq1", 1)).CommitAsync(catalog, _id); break;
            case "eqdel-p2": await new RowDelta(_resolver).AddDeletes(EqualityDelete("eq2", 2)).CommitAsync(catalog, _id); break;
            case "overwrite-f1":
                await new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(DataFile("f1b", 1, 10, 1, 10)).CommitAsync(catalog, _id);
                break;
            default: throw new ArgumentException(name);
        }
    }

    private async Task OperationAsync(ICatalog catalog, string name, string isolation, long? start)
    {
        var p1 = IcebergExpressions.Equal("p", 1);
        switch (name)
        {
            case "overwrite-files": await Overwrite(new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1), isolation, start).CommitAsync(catalog, _id); break;
            case "overwrite-files-filtered":
                await Overwrite(new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1).ConflictDetectionFilter(p1), isolation, start)
                    .CommitAsync(catalog, _id);
                break;
            case "overwrite-filter": await Overwrite(new OverwriteFiles(_resolver).OverwriteByRowFilter(p1).AddFile(R1), isolation, start).CommitAsync(catalog, _id); break;
            case "overwrite-filter-id-lt-5":
                await Overwrite(new OverwriteFiles(_resolver).OverwriteByRowFilter(IcebergExpressions.LessThan("id", 5)).AddFile(R1), isolation, start)
                    .CommitAsync(catalog, _id);
                break;
            case "overwrite-filter-id-ge-21":
                await Overwrite(new OverwriteFiles(_resolver).OverwriteByRowFilter(IcebergExpressions.GreaterThanOrEqual("id", 21))
                    .AddFile(DataFile("r3", 2, 4, 21, 24)), isolation, start).CommitAsync(catalog, _id);
                break;
            case "delete-files": await Delete(new DeleteFiles(_resolver).DeleteFile(F1), isolation, start).CommitAsync(catalog, _id); break;
            case "delete-filter": await Delete(new DeleteFiles(_resolver).DeleteFromRowFilter(p1), isolation, start).CommitAsync(catalog, _id); break;
            // The special deletes run as Java's DeleteFiles at every level: files-exist, which EW always checks.
            case "delete-filter-id-lt-5": await new DeleteFiles(_resolver).DeleteFromRowFilter(IcebergExpressions.LessThan("id", 5)).CommitAsync(catalog, _id); break;
            case "delete-filter-id-le-15": await new DeleteFiles(_resolver).DeleteFromRowFilter(IcebergExpressions.LessThanOrEqual("id", 15)).CommitAsync(catalog, _id); break;
            case "overwrite-filter-p2-and-f1":
                await Overwrite(new OverwriteFiles(_resolver).DeleteFile(F1).OverwriteByRowFilter(IcebergExpressions.Equal("p", 2)).AddFile(R1),
                    isolation, start).CommitAsync(catalog, _id);
                break;
            case "overwrite-filter-false":
                await Overwrite(new OverwriteFiles(_resolver).OverwriteByRowFilter(IcebergExpressions.AlwaysFalse()).AddFile(R1), isolation, start)
                    .CommitAsync(catalog, _id);
                break;
            case "overwrite-files-cdf-p2":
                await Overwrite(new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(R1).ConflictDetectionFilter(IcebergExpressions.Equal("p", 2)),
                    isolation, start).CommitAsync(catalog, _id);
                break;
            case "delete-f1-f2-f3": await new DeleteFiles(_resolver).DeleteFile(F1).DeleteFile(F2).DeleteFile(F3).CommitAsync(catalog, _id); break;
            default: throw new ArgumentException(name);
        }
    }

    private static OverwriteFiles Overwrite(OverwriteFiles op, string isolation, long? start)
    {
        if (isolation == "none")
            return op;
        if (start is { } s)
            op.ValidateFromSnapshot(s);
        return op.WithIsolation(isolation == "serializable" ? IsolationLevel.Serializable : IsolationLevel.Snapshot);
    }

    private static DeleteFiles Delete(DeleteFiles op, string isolation, long? start)
    {
        // "files-exist" is Java's validateFilesExist, which EW's DeleteFiles always does.
        if (isolation is "none" or "files-exist")
            return op;
        if (start is { } s)
            op.ValidateFromSnapshot(s);
        return op.WithIsolation(isolation == "serializable" ? IsolationLevel.Serializable : IsolationLevel.Snapshot);
    }

    private async Task<long?> SpecialAsync(ValidatingFileSystemCatalog catalog, string name, int version, long s0)
    {
        switch (name)
        {
            case "start-expired":
            {
                await new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202)).CommitAsync(catalog, _id);
                await ExpireAsync(catalog, s0);
                return s0;
            }
            case "intermediate-expired":
            {
                var t = await new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202)).CommitAsync(catalog, _id);
                long middle = t.Metadata.CurrentSnapshotId!.Value;
                await new AppendFiles(_resolver).AppendFile(DataFile("n3", 2, 3, 300, 302)).CommitAsync(catalog, _id);
                await ExpireAsync(catalog, middle);
                return s0;
            }
            case "start-not-ancestor":
            {
                var t = await new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202)).CommitAsync(catalog, _id);
                long s1 = t.Metadata.CurrentSnapshotId!.Value;
                await catalog.CommitTableAsync(t, SnapshotRefs.SetBranch(t.Metadata, SnapshotRefs.MainBranch, s0));
                await new AppendFiles(_resolver).AppendFile(DataFile("n3", 2, 3, 300, 302)).CommitAsync(catalog, _id);
                return s1;
            }
            case "no-start-snapshot":
                return null;
            case "dangling-delete":
            {
                var t = await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id);
                return t.Metadata.CurrentSnapshotId;
            }
            case "aged-out-deletes":
            {
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f3", 2)).AddDeletes(EqualityDelete("eq1", 1))
                    .CommitAsync(catalog, _id);
                var t = await new AppendFiles(_resolver).AppendFile(DataFile("n3", 3, 3, 300, 302)).CommitAsync(catalog, _id);
                return t.Metadata.CurrentSnapshotId;
            }
            case "concurrent-replace":
            {
                // EW has no compaction producer: the same files change as Java's RewriteFiles changes them, and the
                // snapshot is labelled "replace", as Java labels it, before it is committed.
                var before = await catalog.LoadTableAsync(_id);
                var md = await new OverwriteFiles(_resolver).DeleteFile(F2).AddFile(DataFile("f2c", 1, 5, 11, 15)).ApplyAsync(before.Metadata);
                var snapshots = md.Snapshots.Select(s => s.SnapshotId != md.CurrentSnapshotId ? s : s with
                {
                    Summary = s.Summary.Where(kv => kv.Key != "operation").Append(new KeyValuePair<string, string>("operation", "replace")).ToDictionary(kv => kv.Key, kv => kv.Value),
                }).ToList();
                await catalog.CommitTableAsync(before, md with { Snapshots = snapshots });
                return s0;
            }
            case "rewritten-delete-manifest":
            {
                var t = await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).AddDeletes(PositionDelete(version, "f2", 1))
                    .CommitAsync(catalog, _id);
                await new RowDelta(_resolver).RemoveDeletes(PositionDelete(version, "f2", 1)).CommitAsync(catalog, _id);
                return t.Metadata.CurrentSnapshotId;
            }
            case "eqdel-outside-filter":
                await new RowDelta(_resolver).AddDeletes(EqualityDelete("eq2x", 2, keyId: 5)).CommitAsync(catalog, _id);
                return s0;
            case "append-mixed-partitions":
                await new AppendFiles(_resolver).AppendFile(NoMetrics("m0", 0)).AppendFile(NoMetrics("m2", 2)).CommitAsync(catalog, _id);
                return s0;
            case "overwrite-filter-and-file":
                await new AppendFiles(_resolver).AppendFile(DataFile("n1", 1, 3, 100, 102)).CommitAsync(catalog, _id);
                return s0;
            case "named-file-outside-conflict-filter":
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id);
                return s0;
            case "overwrite-filter-always-false":
                await new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202)).CommitAsync(catalog, _id);
                return s0;
            default:
                return s0;
        }
    }

    private async Task ExpireAsync(ValidatingFileSystemCatalog catalog, long snapshotId)
    {
        var table = await catalog.LoadTableAsync(_id);
        var expired = await new ExpireSnapshots().ExpireSnapshotId(snapshotId).PlanAsync(table.Metadata);
        await catalog.CommitTableAsync(table, expired.Metadata);
    }

    private static string SpecialOperation(string name) => name switch
    {
        "start-expired" or "intermediate-expired" or "start-not-ancestor" or "no-start-snapshot" => "overwrite-filter",
        "overwrite-partial-match" => "overwrite-filter-id-lt-5",
        "delete-partial-match" => "delete-filter-id-lt-5",
        "delete-by-metrics" => "delete-filter-id-le-15",
        "overwrite-by-metrics" => "overwrite-filter-id-ge-21",
        "dangling-delete" => "overwrite-files",
        "aged-out-deletes" => "delete-f1-f2-f3",
        "concurrent-replace" or "rewritten-delete-manifest" => "overwrite-files",
        "eqdel-outside-filter" => "overwrite-filter-id-ge-21",
        "append-mixed-partitions" => "overwrite-filter",
        "overwrite-filter-and-file" => "overwrite-filter-p2-and-f1",
        "named-file-outside-conflict-filter" => "overwrite-files-cdf-p2",
        "overwrite-filter-always-false" => "overwrite-filter-false",
        _ => throw new ArgumentException(name),
    };

    // ── Files, as ConflictOracle.java builds them ──

    internal static DataFile F1 => DataFile("f1", 1, 10, 1, 10);
    internal static DataFile F2 => DataFile("f2", 1, 5, 11, 15);
    internal static DataFile F3 => DataFile("f3", 2, 7, 21, 27);
    internal static DataFile R1 => DataFile("r1", 1, 9, 2, 10);

    private static PartitionData Partition(int p) => new([new PartitionValue(1000, "p", IcebergType.Int, p)]);

    private static byte[] Bound(int value) => BitConverter.GetBytes(value); // little-endian on every supported platform

    /// <summary>A data file with exact id bounds, in partition p. Its size is 1000 + its row count.</summary>
    internal static DataFile DataFile(string name, int p, long rows, int minId, int maxId) => new()
    {
        FilePath = Data + name + ".parquet",
        FileFormat = FileFormat.Parquet,
        RecordCount = rows,
        FileSizeInBytes = 1000 + rows,
        Partition = Partition(p),
        ValueCounts = new Dictionary<int, long> { [1] = rows, [2] = rows },
        NullValueCounts = new Dictionary<int, long> { [1] = 0, [2] = 0 },
        LowerBounds = new Dictionary<int, byte[]> { [1] = Bound(minId), [2] = Bound(p) },
        UpperBounds = new Dictionary<int, byte[]> { [1] = Bound(maxId), [2] = Bound(p) },
    };

    /// <summary>Two deleted positions of the named data file: a deletion vector in v3, a Parquet position delete in v2.</summary>
    internal static DataFile PositionDelete(int version, string dataFile, int p) => PositionDelete(version, "", dataFile, p);

    /// <summary>As above, named dv{prefix}-{dataFile}.puffin or pos{prefix}-{dataFile}.parquet.</summary>
    internal static DataFile PositionDelete(int version, string prefix, string dataFile, int p) => version >= 3
        ? new()
        {
            Content = FileContent.PositionDeletes,
            FilePath = Data + "dv" + prefix + "-" + dataFile + ".puffin",
            FileFormat = FileFormat.Puffin,
            RecordCount = 2,
            FileSizeInBytes = 500,
            Partition = Partition(p),
            ReferencedDataFile = Data + dataFile + ".parquet",
            ContentOffset = 4,
            ContentSizeInBytes = 44,
        }
        : new()
        {
            Content = FileContent.PositionDeletes,
            FilePath = Data + "pos" + prefix + "-" + dataFile + ".parquet",
            FileFormat = FileFormat.Parquet,
            RecordCount = 2,
            FileSizeInBytes = 600,
            Partition = Partition(p),
            ReferencedDataFile = Data + dataFile + ".parquet",
        };

    /// <summary>A data file in partition p with no column metrics.</summary>
    private static DataFile NoMetrics(string name, int p) => new()
    {
        FilePath = Data + name + ".parquet",
        FileFormat = FileFormat.Parquet,
        RecordCount = 3,
        FileSizeInBytes = 1003,
        Partition = Partition(p),
    };

    /// <summary>An equality delete on id, in partition p, of one row; with <paramref name="keyId"/>, the bounds of its
    /// key column.</summary>
    private static DataFile EqualityDelete(string name, int p, int? keyId = null) => new()
    {
        ValueCounts = keyId is null ? null : new Dictionary<int, long> { [1] = 1 },
        NullValueCounts = keyId is null ? null : new Dictionary<int, long> { [1] = 0 },
        LowerBounds = keyId is { } k ? new Dictionary<int, byte[]> { [1] = Bound(k) } : null,
        UpperBounds = keyId is { } k2 ? new Dictionary<int, byte[]> { [1] = Bound(k2) } : null,
        Content = FileContent.EqualityDeletes,
        FilePath = Data + name + ".parquet",
        FileFormat = FileFormat.Parquet,
        RecordCount = 1,
        FileSizeInBytes = 700,
        Partition = Partition(p),
        EqualityIds = [1],
    };
}
