// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Expressions;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using A = Apache.Arrow.Types;
using X = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// #1261: a file's UUID bounds are used only when the snapshot that added it was written by a library known to merge
/// them as unsigned bytes. The corpus tests check iceberg-go's and Java's own tables (<c>UuidBoundsCorpusTests</c>).
/// </summary>
public sealed class UuidBoundWritersTests : IDisposable
{
    private const string Go = "Apache Iceberg Go v0.8.0", Java = "Apache Iceberg 1.12.0 (commit abc)", Ew = "EngineeredWood 0.6.0 (commit abc)";
    private const int Key = 2;

    // In unsigned order. Java's signed order puts the last two first.
    private const string U1 = "10000000-0000-0000-0000-000000000000", U2 = "20000000-0000-0000-0000-000000000000",
        U3 = "80000000-0000-0000-0000-000000000000", U4 = "f0000000-0000-0000-0000-000000000000";

    private static readonly Schema TableSchema = new(0,
        [new NestedField(1, "id", IcebergType.Long, false), new NestedField(Key, "u", IcebergType.Uuid, false)]);

    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"iceberg-uuid-writers-{Guid.NewGuid():N}");
    private readonly StorageResolver _resolver;
    private readonly TestTableOps _ops;

    public UuidBoundWritersTests()
    {
        Directory.CreateDirectory(_dir);
        _resolver = TestResolvers.For(new LocalTableFileSystem(_dir));
        _ops = new TestTableOps(_resolver);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    [Theory]
    [InlineData("Apache Iceberg Go v0.7.0", true)]
    [InlineData(Go, true)]
    [InlineData("Apache Iceberg Go (unknown version)", true)] // every version that writes the key merges alike
    [InlineData(Java, false)]
    [InlineData("Apache Iceberg unspecified (commit unknown)", false)]
    [InlineData("EngineeredWood 0.5.0 (commit abc)", false)] // merged as Java does
    [InlineData("EngineeredWood 0.5.0", false)]
    [InlineData("EngineeredWood unknown", false)]
    [InlineData("EngineeredWood unknown (commit 1.9)", false)]
    [InlineData(Ew, true)]
    [InlineData("EngineeredWood 0.6.0-preview.1", true)]
    [InlineData("EngineeredWood 0.10.2", true)]
    [InlineData("EngineeredWood 1.0.0", true)]
    [InlineData("", false)]
    public void AVersion_NamesAWriterOfUnsignedBounds(string version, bool unsigned) =>
        Assert.Equal(unsigned, UuidBoundWriters.IsUnsignedVersion(version));

    // ── Which files' bounds prune ──

    [Theory]
    [InlineData(Go, true)]
    [InlineData(Ew, true)]
    [InlineData(Java, false)]
    [InlineData(null, false)]
    public async Task BoundsPruneByTheirWriter(string? version, bool prunes)
    {
        var md = WrittenBy(await AppendAsync(NewTable(), File("low", U1, U2), File("high", U3, U4)), version);
        string[] all = ["high", "low"];
        Assert.Equal(prunes ? ["high"] : all, await PlanAsync(md, $"u >= '{U3}'"));
        Assert.Equal(prunes ? ["low"] : all, await PlanAsync(md, $"u = '{U1}'"));
        Assert.Equal(prunes ? ["low"] : all, await PlanAsync(md, $"u < '{U3}'"));
        // Spark compares the text and Java parses it: other spellings are not converted, so prune nothing.
        Assert.Equal(all, await PlanAsync(md, $"u >= '{U4.ToUpperInvariant()}'"));
    }

    [Fact]
    public async Task EachFileIsJudgedByTheSnapshotThatAddedIt()
    {
        var md = WrittenBy(await AppendAsync(NewTable(), File("java", U1, U2)), Java);
        md = WrittenBy(await AppendAsync(md, File("go", U1, U2)), Go);
        md = WrittenBy(await AppendAsync(md, File("expired", U1, U2)), Go);
        long expired = md.CurrentSnapshotId!.Value;
        // One manifest for all of them, written by a known writer, whose entries keep the ids of their own snapshots.
        md = WrittenBy(await _ops.ApplyAsync(new RewriteManifests(_resolver).ClusterBy(_ => ""), md), Ew);
        Assert.Equal(["expired", "go", "java"], await PlanAsync(md, "true"));
        Assert.Equal(["java"], await PlanAsync(md, $"u = '{U4}'"));

        md = md with { Snapshots = md.Snapshots.Where(s => s.SnapshotId != expired).ToList() };
        Assert.Equal(["expired", "java"], await PlanAsync(md, $"u = '{U4}'"));
    }

    [Theory]
    [InlineData(Go, true)]
    [InlineData(Java, false)]
    [InlineData(null, false)] // the source has expired
    public async Task ACherryPickedFileIsJudgedByItsSourceToo(string? source, bool prunes)
    {
        var md = await AppendAsync(NewTable(), File("base", U1, U2));
        long root = md.CurrentSnapshotId!.Value;
        md = WrittenBy(await AppendAsync(md, File("picked", U1, U2)), source ?? Go);
        long picked = md.CurrentSnapshotId!.Value;
        md = await AppendAsync(TimeTravel.Rollback(md, root), File("other", U1, U2));
        md = WrittenBy(await _ops.ApplyAsync(new CherryPick(_resolver, picked), md), Ew);
        Assert.NotEqual(picked, md.CurrentSnapshotId);
        if (source is null)
            md = md with { Snapshots = md.Snapshots.Where(s => s.SnapshotId != picked).ToList() };

        Assert.Equal(!prunes, (await PlanAsync(md, $"u = '{U4}'")).Contains("picked"));
    }

    /// <summary>Every manifest of a read shares the verdicts, and changed metadata gets its own.</summary>
    [Fact]
    public async Task TheVerdictsAreMadeOncePerMetadata()
    {
        var go = WrittenBy(await AppendAsync(NewTable(), File("low", U1, U2)), Go);
        var writers = UuidBoundWriters.For(go);
        Assert.Same(writers, UuidBoundWriters.For(go));
        Assert.False(writers.IsEmpty);
        Assert.True(UuidBoundWriters.For(WrittenBy(go, Java)).IsEmpty);
    }

    [Fact]
    public async Task CherryPicksThatNameEachOtherAreUnknown()
    {
        var md = WrittenBy(await AppendAsync(NewTable(), File("a", U1, U2)), Go);
        md = WrittenBy(await AppendAsync(md, File("b", U1, U2)), Go);
        Assert.Empty(await PlanAsync(md, $"u = '{U4}'"));
        long a = md.Snapshots[0].SnapshotId, b = md.Snapshots[1].SnapshotId;
        md = md with
        {
            Snapshots = md.Snapshots.Select(s => s with
            {
                Summary = new Dictionary<string, string>(s.Summary.ToDictionary(p => p.Key, p => p.Value))
                {
                    [CherryPick.SourceSnapshotIdKey] = (s.SnapshotId == a ? b : a).ToString(System.Globalization.CultureInfo.InvariantCulture),
                },
            }).ToList(),
        };
        Assert.Equal(["a", "b"], await PlanAsync(md, $"u = '{U4}'"));
    }

    [Fact]
    public async Task ADeletedEntrysSnapshotDoesNotVouchForItsBounds()
    {
        var file = File("java", U1, U2);
        var md = WrittenBy(await AppendAsync(NewTable(), file, File("kept", U1, U2)), Java);
        md = WrittenBy(await _ops.OverwriteFilesAsync(md, [file], []), Go);

        var deleted = Assert.Single(await EntriesAsync(md), e => e.Status == ManifestEntryStatus.Deleted);
        Assert.Equal(md.CurrentSnapshotId, deleted.SnapshotId);
        Assert.Null(deleted.DataFile.ColumnLowerBounds);
    }

    [Theory]
    [InlineData(Go, Go, false)]
    [InlineData(Go, Java, true)]
    [InlineData(Java, Go, true)]
    public async Task AnEqualityDeleteIsRuledOutOnlyWhenBothRangesAreKnown(string data, string delete, bool attached)
    {
        var md = WrittenBy(await AppendAsync(NewTable(), File("data", U1, U2)), data);
        md = WrittenBy(await _ops.AppendDeleteFilesAsync(
            md, [File("delete", U3, U4) with { Content = FileContent.EqualityDeletes, EqualityIds = [Key] }]), delete);
        var plan = await new TableScan(md, _resolver).PlanFilesAsync();
        Assert.Equal(attached ? 1 : 0, Assert.Single(plan.Tasks).Deletes.Count);
    }

    // ── EngineeredWood's own files ──

    // RFC 9562 version 7, in time order.
    private const string V7 = "01890000-0000-7000-8000-000000000001,01890000-0000-7000-bfff-000000000002,01890000-0001-7000-8000-000000000000";

    /// <summary>
    /// A file of several row groups has the UUID bounds that hold in both orders implementations compare UUIDs in, or
    /// none: Iceberg Java skips a file by bounds inverted in its own.
    /// </summary>
    [Theory]
    [InlineData(V7, true)]
    [InlineData(U3 + "," + U4, true)]
    [InlineData(U4, true)]
    [InlineData(U1 + "," + U3, false)]
    [InlineData(U3 + "," + U1, false)]
    [InlineData(U2 + "," + U4 + "," + U1, false)]
    [InlineData("10000000-0000-0000-8000-000000000000,10000000-0000-0000-0000-000000000000", false)] // the low halves
    [InlineData("10000000-0000-0000-0000-000000000000,18000000-0000-0000-8000-000000000000,20000000-0000-0000-0000-000000000000", true)]
    public async Task AWrittenFilesBoundsHoldInBothOrders_AndPrune(string list, bool bounded)
    {
        var values = list.Split(',').ToList();
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_dir));
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        await catalog.CreateNamespaceAsync(id.Namespace);
        var table = await catalog.CreateTableAsync(id, TableSchema, properties: new Dictionary<string, string>
        {
            ["format-version"] = "3", ["write.parquet.row-group-size-bytes"] = "1",
        });

        DataFile file;
        await using (var writer = new IcebergDataFileWriter(table.Metadata, catalog.Resolver))
        {
            for (int i = 0; i < values.Count; i++)
                await writer.WriteAsync(Rows(i, [values[i]]));
            file = Assert.Single(await writer.CompleteAsync());
        }
        Assert.Equal(values.Count, file.SplitOffsets!.Count);
        Assert.Equal(values.Count, file.ValueCounts![Key]);
        Assert.Equal(bounded, file.LowerBounds!.ContainsKey(Key));
        Assert.Equal(bounded, file.UpperBounds!.ContainsKey(Key));
        var sorted = values.OrderBy(v => v, StringComparer.Ordinal).ToList();
        if (bounded)
        {
            Assert.Equal(IcebergAvroTypes.GuidToBigEndian(Guid.Parse(sorted[0])), file.LowerBounds[Key]);
            Assert.Equal(IcebergAvroTypes.GuidToBigEndian(Guid.Parse(sorted[^1])), file.UpperBounds[Key]);
        }

        table = await new AppendFiles(catalog.Resolver).AppendFile(file).CommitAsync(catalog, id);
        var md = WrittenBy(table.Metadata, Ew);
        foreach (string v in values)
            Assert.Single((await new TableScan(md, catalog.Resolver).Filter(SparkSqlParser.ParsePredicate($"u = '{v}'")).PlanFilesAsync()).Tasks);
        Assert.Equal(bounded ? 0 : 1, (await new TableScan(md, catalog.Resolver)
            .Filter(SparkSqlParser.ParsePredicate($"u < '{sorted[0]}'")).PlanFilesAsync()).Tasks.Count);
    }

    /// <summary>A file no EngineeredWood writer vouches for (one an older EngineeredWood.Iceberg.Table wrote, say) is
    /// committed without its UUID bounds, and with its others.</summary>
    [Theory]
    [InlineData(FileContent.Data)]
    [InlineData(FileContent.EqualityDeletes)]
    public async Task ACommitDropsUuidBoundsFromElsewhere(FileContent content)
    {
        byte[] one = [1, 0, 0, 0, 0, 0, 0, 0];
        DataFile WithId(DataFile f) => f with
        {
            LowerBounds = new Dictionary<int, byte[]>(f.LowerBounds!.ToDictionary(p => p.Key, p => p.Value)) { [1] = one },
            UpperBounds = new Dictionary<int, byte[]>(f.UpperBounds!.ToDictionary(p => p.Key, p => p.Value)) { [1] = one },
            Content = content, EqualityIds = content == FileContent.EqualityDeletes ? [Key] : null,
        };
        var vouched = WithId(File("vouched", U1, U2));
        var unknown = WithId(File("unknown", U1, U2)) with { HasUnsignedUuidBounds = false };
        var md = await AppendAsync(NewTable(), File("base", U1, U2));
        md = content == FileContent.Data
            ? await AppendAsync(md, vouched, unknown)
            : await _ops.AppendDeleteFilesAsync(md, [vouched, unknown]);

        var entries = await EntriesAsync(md);
        DataFile Committed(string name) => entries.Single(e => e.DataFile.FilePath == ScanTestTables.DataDirectory + name).DataFile;
        Assert.Equal([1, Key], Committed("vouched").LowerBounds!.Keys.OrderBy(k => k));
        Assert.Equal([1, Key], Committed("vouched").UpperBounds!.Keys.OrderBy(k => k));
        Assert.Equal([1], Committed("unknown").LowerBounds!.Keys);
        Assert.Equal([1], Committed("unknown").UpperBounds!.Keys);
        Assert.Equal(one, Committed("unknown").LowerBounds![1]);
    }

    /// <summary>A snapshot's summary is optional in v1.</summary>
    [Fact]
    public async Task ASnapshotWithNoSummaryIsAnUnknownWriter()
    {
        var md = WrittenBy(await AppendAsync(NewTable(), File("none", U1, U2)), Go);
        long none = md.CurrentSnapshotId!.Value;
        md = WrittenBy(await AppendAsync(md, File("go", U1, U2)), Go);
        var json = System.Text.Json.Nodes.JsonNode.Parse(EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Serialize(md))!;
        var snapshot = json["snapshots"]!.AsArray().Single(s => s!["snapshot-id"]!.GetValue<long>() == none)!;
        Assert.True(snapshot.AsObject().Remove("summary"));
        md = EngineeredWood.Iceberg.Serialization.IcebergJsonSerializer.Deserialize<TableMetadata>(json.ToJsonString());
        Assert.Null(md.Snapshots.Single(s => s.SnapshotId == none).Summary);
        Assert.Equal(["none"], await PlanAsync(md, $"u = '{U4}'"));
    }

    /// <summary>A filter that a file's bounds prove for every row drops the file; one they do not is refused.</summary>
    [Theory]
    [InlineData(Go, false, true)]
    [InlineData(Java, false, false)]
    [InlineData(Go, true, false)] // the proof compares the literal as written, and text is not a UUID
    public async Task ADeleteByFilterDropsAFileItsBoundsProve(string version, bool text, bool proved)
    {
        var md = WrittenBy(await AppendAsync(NewTable(), File("low", U1, U2)), version);
        var delete = new DeleteFiles(_resolver).DeleteFromRowFilter(
            X.LessThan("u", text ? LiteralValue.Of(U3) : LiteralValue.Of(Guid.Parse(U3))));
        if (proved)
            Assert.Empty(await PlanAsync(await _ops.ApplyAsync(delete, md), "true"));
        else
            await Assert.ThrowsAsync<CommitValidationException>(async () => await _ops.ApplyAsync(delete, md));
    }

    // ── Helpers ──

    private TableMetadata NewTable() =>
        TableMetadata.Create(TableSchema, location: Path.Combine(_dir, "t"), formatVersion: 2);

    private async Task<List<ManifestEntry>> EntriesAsync(TableMetadata md)
    {
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var fs = TestResolvers.Io(new LocalTableFileSystem(_dir));
        var entries = new List<ManifestEntry>();
        foreach (var manifest in await ManifestIO.ReadSnapshotManifestListAsync(fs, md, snapshot, default))
            entries.AddRange(await ManifestIO.ReadSnapshotManifestAsync(fs, md, snapshot, manifest, default));
        return entries;
    }

    /// <summary>A file whose UUID bounds a commit keeps, whoever the test then says wrote the snapshot.</summary>
    private static DataFile File(string name, string lower, string upper) => new()
    {
        FilePath = ScanTestTables.DataDirectory + name, RecordCount = 2, FileSizeInBytes = 100, HasUnsignedUuidBounds = true,
        ValueCounts = new Dictionary<int, long> { [Key] = 2 },
        NullValueCounts = new Dictionary<int, long> { [Key] = 0 },
        LowerBounds = new Dictionary<int, byte[]> { [Key] = IcebergAvroTypes.GuidToBigEndian(Guid.Parse(lower)) },
        UpperBounds = new Dictionary<int, byte[]> { [Key] = IcebergAvroTypes.GuidToBigEndian(Guid.Parse(upper)) },
    };

    private async Task<TableMetadata> AppendAsync(TableMetadata md, params DataFile[] files) =>
        await _ops.AppendFilesAsync(md, files);

    /// <summary>The table with its current snapshot's <c>iceberg-version</c> replaced (removed, for null).</summary>
    private static TableMetadata WrittenBy(TableMetadata md, string? version) => md with
    {
        Snapshots = md.Snapshots.Select(s =>
        {
            if (s.SnapshotId != md.CurrentSnapshotId)
                return s;
            var summary = s.Summary.Where(p => p.Key != IcebergEnvironment.IcebergVersionKey).ToDictionary(p => p.Key, p => p.Value);
            if (version is not null)
                summary[IcebergEnvironment.IcebergVersionKey] = version;
            return s with { Summary = summary };
        }).ToList(),
    };

    private async Task<string[]> PlanAsync(TableMetadata md, string filter)
    {
        var plan = await new TableScan(md, _resolver).Filter(SparkSqlParser.ParsePredicate(filter)).PlanFilesAsync();
        return [.. plan.Tasks.Select(t => t.File.FilePath.Substring(ScanTestTables.DataDirectory.Length)).OrderBy(n => n, StringComparer.Ordinal)];
    }

    private static RecordBatch Rows(long firstId, IEnumerable<string> uuids)
    {
        var bytes = uuids.SelectMany(u => IcebergAvroTypes.GuidToBigEndian(Guid.Parse(u))).ToArray();
        int count = bytes.Length / 16;
        var type = new A.FixedSizeBinaryType(16);
        return new RecordBatch(
            new Apache.Arrow.Schema([new Field("id", A.Int64Type.Default, true), new Field("u", type, true)], null),
            [
                new Int64Array.Builder().AppendRange(Enumerable.Range(0, count).Select(i => firstId + i)).Build(),
                new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(type, count, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)])),
            ],
            count);
    }
}
