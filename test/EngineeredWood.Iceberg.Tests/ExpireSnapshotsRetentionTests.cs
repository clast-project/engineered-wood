// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// Which snapshots and refs an expiration keeps, by Iceberg Java 1.12's <c>RemoveSnapshots</c> rules (#1158): per-ref
/// retention, the table's <c>history.expire.*</c> defaults, ref ageing, unreferenced snapshots and explicit ids. These run
/// on metadata alone, with timestamps chosen against a fixed now; ExpireSnapshotsOracleTests checks the same rules
/// against Java itself.
/// </summary>
public class ExpireSnapshotsRetentionTests : IDisposable
{
    private const long Day = 86_400_000;
    private static readonly DateTimeOffset Now = DateTimeOffset.FromUnixTimeMilliseconds(100 * Day);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-expire-ret-{Guid.NewGuid():N}");
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public ExpireSnapshotsRetentionTests() => Directory.CreateDirectory(_tempDir);

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    /// <summary>A snapshot <paramref name="ageDays"/> days before <see cref="Now"/>.</summary>
    private static Snapshot Snap(long id, long? parent, double ageDays) => new(
        id, parent, id, Now.ToUnixTimeMilliseconds() - (long)(ageDays * Day), $"memory://t/metadata/snap-{id}.avro",
        new Dictionary<string, string> { ["operation"] = "append" });

    /// <summary>A table holding <paramref name="snapshots"/>, main at the last one unless refs say otherwise.</summary>
    private TableMetadata Table(
        IReadOnlyList<Snapshot> snapshots, Dictionary<string, SnapshotRef>? refs = null,
        Dictionary<string, string>? properties = null)
    {
        long current = snapshots[^1].SnapshotId;
        refs ??= [];
        if (!refs.ContainsKey(SnapshotRefs.MainBranch))
            refs[SnapshotRefs.MainBranch] = SnapshotRef.Branch(current);
        current = refs[SnapshotRefs.MainBranch].SnapshotId;
        return TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "t")) with
        {
            Snapshots = snapshots,
            CurrentSnapshotId = current,
            LastSequenceNumber = snapshots.Max(s => s.SequenceNumber),
            Refs = refs,
            SnapshotLog = snapshots.Select(s => new SnapshotLogEntry(s.TimestampMs, s.SnapshotId)).ToList(),
            Properties = properties ?? new Dictionary<string, string>(),
        };
    }

    private static async Task<IEnumerable<long>> KeptAsync(ExpireSnapshots expire, TableMetadata metadata)
    {
        using (OperationClock.Fix(Now))
            return (await expire.PlanAsync(metadata)).Metadata.Snapshots.Select(s => s.SnapshotId);
    }

    [Fact]
    public async Task WithNoCalls_TheTablesDefaultsApply_FiveDaysAndOne()
    {
        var md = Table([Snap(1, null, 10), Snap(2, 1, 6), Snap(3, 2, 4), Snap(4, 3, 1)]);
        Assert.Equal([3L, 4L], await KeptAsync(new ExpireSnapshots(), md));
    }

    [Fact]
    public async Task TheTablesProperties_ReplaceJavasDefaults()
    {
        var md = Table(
            [Snap(1, null, 10), Snap(2, 1, 6), Snap(3, 2, 4), Snap(4, 3, 1)],
            properties: new()
            {
                [ExpireSnapshots.MaxSnapshotAgeMsProperty] = (2 * Day).ToString(System.Globalization.CultureInfo.InvariantCulture),
                [ExpireSnapshots.MinSnapshotsToKeepProperty] = "3",
            });
        Assert.Equal([2L, 3L, 4L], await KeptAsync(new ExpireSnapshots(), md));
    }

    /// <summary>The walk down a branch stops at the first snapshot past both its count and its cutoff: an older
    /// ancestor that is younger (a clock that went back) expires anyway.</summary>
    [Fact]
    public async Task TheBranchWalk_StopsAtTheFirstSnapshotPastBothLimits()
    {
        var md = Table([Snap(1, null, 1), Snap(2, 1, 9), Snap(3, 2, 0)]);
        Assert.Equal([3L], await KeptAsync(new ExpireSnapshots(), md));
    }

    [Fact]
    public async Task RetainLast_CountsAlongEachBranch_NotAcrossTheTable()
    {
        // main: 1 <- 2 <- 3 <- 5; branch b: 1 <- 2 <- 4. All old.
        var md = Table(
            [Snap(1, null, 20), Snap(2, 1, 19), Snap(3, 2, 18), Snap(4, 2, 17), Snap(5, 3, 16)],
            new() { ["b"] = SnapshotRef.Branch(4) });
        // The two newest of each: across the table it would be 4 and 5 alone.
        Assert.Equal([2L, 3L, 4L, 5L], await KeptAsync(new ExpireSnapshots().RetainLast(2), md));
    }

    [Fact]
    public async Task ABranchsOwnSettings_WinOverTheBuilders()
    {
        // main: 1 <- 2 <- 3; branch b at 5: 1 <- 4 <- 5, keeping 3 of its own, and main's age window covering 2 days.
        var md = Table(
            [Snap(1, null, 30), Snap(2, 1, 20), Snap(3, 2, 10), Snap(4, 1, 25), Snap(5, 4, 15)],
            new()
            {
                ["b"] = SnapshotRef.Branch(5, minSnapshotsToKeep: 3),
                [SnapshotRefs.MainBranch] = SnapshotRef.Branch(3, maxSnapshotAgeMs: 21 * Day),
            });
        Assert.Equal([1L, 2L, 3L, 4L, 5L],
            await KeptAsync(new ExpireSnapshots().RetainLast(1).ExpireOlderThan(long.MaxValue), md));
    }

    [Fact]
    public async Task ARefPastItsMaxAge_IsRemoved_ButMainNeverIs()
    {
        var md = Table(
            [Snap(1, null, 10), Snap(2, 1, 9), Snap(3, 2, 8)],
            new()
            {
                ["old-tag"] = SnapshotRef.Tag(1, maxRefAgeMs: 5 * Day),
                ["young-tag"] = SnapshotRef.Tag(2, maxRefAgeMs: 50 * Day),
                [SnapshotRefs.MainBranch] = new SnapshotRef { SnapshotId = 3, Type = SnapshotRefType.Branch, MaxRefAgeMs = 1 },
                ["gone"] = SnapshotRef.Branch(99),
            });
        PlanResult plan;
        using (OperationClock.Fix(Now))
            plan = new(await new ExpireSnapshots().PlanAsync(md));
        Assert.Equal([2L, 3L], plan.Kept);
        Assert.Equal(["main", "young-tag"], plan.Refs);
    }

    [Fact]
    public async Task TheTablesMaxRefAge_AppliesToRefsWithoutTheirOwn()
    {
        var md = Table(
            [Snap(1, null, 10), Snap(2, 1, 1)],
            new() { ["tag"] = SnapshotRef.Tag(1) },
            new() { [ExpireSnapshots.MaxRefAgeMsProperty] = (3 * Day).ToString(System.Globalization.CultureInfo.InvariantCulture) });
        using (OperationClock.Fix(Now))
        {
            var plan = await new ExpireSnapshots().PlanAsync(md);
            Assert.Equal([SnapshotRefs.MainBranch], plan.Metadata.Refs.Keys);
            Assert.Equal([2L], plan.Metadata.Snapshots.Select(s => s.SnapshotId));
        }
    }

    [Fact]
    public async Task AnUnreferencedSnapshot_IsKeptByTheDefaultCutoffAlone()
    {
        // 3 and 4 are on no branch (a rolled-back history): 3 is young, 4 old; RetainLast does not reach them.
        var md = Table(
            [Snap(1, null, 10), Snap(2, 1, 9), Snap(3, 1, 1), Snap(4, 1, 8)],
            new() { [SnapshotRefs.MainBranch] = SnapshotRef.Branch(2) });
        Assert.Equal([1L, 2L, 3L], await KeptAsync(new ExpireSnapshots().RetainLast(10), md));
    }

    [Fact]
    public async Task AnExplicitId_ExpiresInsideTheRetentionWindow()
    {
        var md = Table([Snap(1, null, 1), Snap(2, 1, 1), Snap(3, 2, 0)]);
        Assert.Equal([1L, 3L], await KeptAsync(new ExpireSnapshots().ExpireSnapshotId(2), md));
    }

    [Fact]
    public async Task AnExplicitId_AtAKeptRef_IsRefused_ButAtAnAgedOutOneIsNot()
    {
        var md = Table(
            [Snap(1, null, 10), Snap(2, 1, 9), Snap(3, 2, 0)],
            new() { ["kept"] = SnapshotRef.Tag(2), ["aged"] = SnapshotRef.Tag(1, maxRefAgeMs: Day) });
        using (OperationClock.Fix(Now))
        {
            var ex = await Assert.ThrowsAsync<ArgumentException>(async () => await new ExpireSnapshots().ExpireSnapshotId(2).PlanAsync(md));
            Assert.Equal("Cannot expire 2. Still referenced by refs: [kept]", ex.Message);
            var plan = await new ExpireSnapshots().ExpireSnapshotId(1).PlanAsync(md);
            Assert.Equal([2L, 3L], plan.Metadata.Snapshots.Select(s => s.SnapshotId));
            Assert.DoesNotContain("aged", plan.Metadata.Refs.Keys);
        }
    }

    [Fact]
    public void RetainLast_BelowOne_IsRefused()
    {
        var ex = Assert.Throws<ArgumentOutOfRangeException>(() => new ExpireSnapshots().RetainLast(0));
        Assert.StartsWith("Number of snapshots to retain must be at least 1, cannot be: 0", ex.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// gc.enabled is read as Java's Boolean.parseBoolean: only "true", in any case and untrimmed, enables GC. Any other
    /// value refuses the expiration.
    /// </summary>
    [Theory]
    [InlineData("false")]
    [InlineData("FALSE")]
    [InlineData("no")]
    [InlineData(" true ")]
    [InlineData("")]
    public async Task ATableWithGcDisabled_IsRefused_EvenWithoutCleanup(string value)
    {
        var md = Table([Snap(1, null, 10), Snap(2, 1, 0)], properties: new() { ["gc.enabled"] = value });
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await new ExpireSnapshots().CleanupLevel(ExpireCleanupLevel.None).PlanAsync(md));
        Assert.Equal("Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)", ex.Message);
    }

    [Theory]
    [InlineData("true")]
    [InlineData("TRUE")]
    public async Task ATableWithGcEnabled_Expires(string value)
    {
        var md = Table([Snap(1, null, 10), Snap(2, 1, 0)], properties: new() { ["gc.enabled"] = value });
        var plan = await new ExpireSnapshots().ExpireSnapshotId(1).CleanupLevel(ExpireCleanupLevel.None).PlanAsync(md);
        Assert.Equal([1L], plan.ExpiredSnapshotIds);
    }

    [Fact]
    public async Task CleanExpiredMetadata_RemovesTheSchemasNoKeptSnapshotUses()
    {
        var md = Table([Snap(1, null, 10) with { SchemaId = 0 }, Snap(2, 1, 0) with { SchemaId = 1 }]);
        var evolved = new Schema(1, [.. _schema.Fields, new NestedField(2, "x", IcebergType.Int, false)]);
        md = md with { Schemas = [md.Schemas[0], evolved], CurrentSchemaId = 1 };
        using (OperationClock.Fix(Now))
        {
            Assert.Equal([0, 1], (await new ExpireSnapshots().PlanAsync(md)).Metadata.Schemas.Select(s => s.SchemaId));
            Assert.Equal([1], (await new ExpireSnapshots().CleanExpiredMetadata().PlanAsync(md)).Metadata.Schemas.Select(s => s.SchemaId));
        }
    }

    [Fact]
    public async Task NothingToExpire_IsUnchanged()
    {
        var md = Table([Snap(1, null, 1), Snap(2, 1, 0)]);
        using (OperationClock.Fix(Now))
        {
            var plan = await new ExpireSnapshots().PlanAsync(md);
            Assert.False(plan.Changed);
            Assert.Same(md, plan.Metadata);
        }
    }

    // ── CommitAsync, on a real table ──

    [Fact]
    public async Task CommitAsync_CommitsThenDeletesTheFilesNoKeptSnapshotReaches()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = TestResolvers.For(fs);
        var catalog = TestCatalogs.FileSystem(fs);
        var ns = Namespace.Of("db");
        var id = new TableIdentifier(ns, "t");
        await catalog.CreateNamespaceAsync(ns);
        var created = await catalog.CreateTableAsync(id, _schema);
        var data = StorageLocation.Parse(created.Location).Combine("data");

        DataFile File(string name)
        {
            var path = data.Combine(name);
            Directory.CreateDirectory(Path.GetDirectoryName(path.LocalPath)!);
            System.IO.File.WriteAllBytes(path.LocalPath!, [1, 2, 3]);
            return new DataFile { FilePath = path.ToString(), RecordCount = 1, FileSizeInBytes = 3 };
        }

        var a = File("a.parquet");
        var b = File("b.parquet");
        await new AppendFiles(resolver).AppendFile(a).CommitAsync(catalog, id);
        var first = (await catalog.LoadTableAsync(id)).Metadata.Snapshots[^1];
        await new OverwriteFiles(resolver).DeleteFile(a).AddFile(b).CommitAsync(catalog, id);

        var result = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitAsync(catalog, id);

        Assert.Equal([first.SnapshotId], result.ExpiredSnapshotIds);
        Assert.Single((await catalog.LoadTableAsync(id)).Metadata.Snapshots);
        Assert.Empty(result.FailedDeletes);
        Assert.Contains(a.FilePath, result.DeletedFiles);
        Assert.Contains(first.ManifestList, result.DeletedFiles);
        Assert.False(System.IO.File.Exists(StorageLocation.Parse(a.FilePath).LocalPath));
        Assert.False(System.IO.File.Exists(StorageLocation.Parse(first.ManifestList).LocalPath));
        Assert.True(System.IO.File.Exists(StorageLocation.Parse(b.FilePath).LocalPath));

        // Nothing left to expire: nothing is committed.
        string? before = (await catalog.LoadTableAsync(id)).MetadataLocation;
        var again = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitAsync(catalog, id);
        Assert.Empty(again.ExpiredSnapshotIds);
        Assert.Equal(before, (await catalog.LoadTableAsync(id)).MetadataLocation);
    }

    [Fact]
    public async Task CommitAsync_AtMetadataOnly_KeepsTheDataFiles()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = TestResolvers.For(fs);
        var catalog = TestCatalogs.FileSystem(fs);
        var ns = Namespace.Of("db");
        var id = new TableIdentifier(ns, "t");
        await catalog.CreateNamespaceAsync(ns);
        var created = await catalog.CreateTableAsync(id, _schema);
        var path = StorageLocation.Parse(created.Location).Combine("data").Combine("a.parquet");
        Directory.CreateDirectory(Path.GetDirectoryName(path.LocalPath)!);
        System.IO.File.WriteAllBytes(path.LocalPath!, [1]);
        var a = new DataFile { FilePath = path.ToString(), RecordCount = 1, FileSizeInBytes = 1 };
        await new AppendFiles(resolver).AppendFile(a).CommitAsync(catalog, id);
        await new DeleteFiles(resolver).DeleteFile(a).CommitAsync(catalog, id);

        var result = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue)
            .CleanupLevel(ExpireCleanupLevel.MetadataOnly).CommitAsync(catalog, id);

        Assert.Single(result.ExpiredSnapshotIds);
        Assert.DoesNotContain(a.FilePath, result.DeletedFiles);
        Assert.True(System.IO.File.Exists(path.LocalPath));
    }

    /// <summary>
    /// A catalog that applies the removal as updates (REST) checks only the table's UUID, so another writer's commit can
    /// land with it. When that commit adds back a file an expired snapshot held, the file stays: the cleanup drops what
    /// any snapshot the plan never saw reaches.
    /// </summary>
    [Fact]
    public async Task CommitAsync_KeepsAFileASnapshotThePlanNeverSawReaches()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = TestResolvers.For(fs);
        var catalog = TestCatalogs.FileSystem(fs);
        var ns = Namespace.Of("db");
        var id = new TableIdentifier(ns, "t");
        await catalog.CreateNamespaceAsync(ns);
        var created = await catalog.CreateTableAsync(id, _schema);
        var data = StorageLocation.Parse(created.Location).Combine("data");

        DataFile File(string name)
        {
            var path = data.Combine(name);
            Directory.CreateDirectory(Path.GetDirectoryName(path.LocalPath)!);
            System.IO.File.WriteAllBytes(path.LocalPath!, [1, 2, 3]);
            return new DataFile { FilePath = path.ToString(), RecordCount = 1, FileSizeInBytes = 3 };
        }

        var a = File("a.parquet");
        await new AppendFiles(resolver).AppendFile(a).CommitAsync(catalog, id);
        var first = (await catalog.LoadTableAsync(id)).Metadata.Snapshots[^1];
        await new OverwriteFiles(resolver).DeleteFile(a).AddFile(File("b.parquet")).CommitAsync(catalog, id);

        var result = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitCoreAsync(
            resolver,
            token => catalog.LoadTableAsync(id, token),
            async (update, token) =>
            {
                await catalog.CommitWithRequirementsRetryAsync(id, update, null, token);
                // Another writer's commit lands with the removal, adding back the file the expired snapshot held.
                await new AppendFiles(resolver).AppendFile(a).CommitAsync(catalog, id, ct: token);
                return await catalog.LoadTableAsync(id, token);
            },
            CancellationToken.None);

        Assert.Equal([first.SnapshotId], result.ExpiredSnapshotIds);
        Assert.DoesNotContain(a.FilePath, result.DeletedFiles);
        Assert.True(System.IO.File.Exists(StorageLocation.Parse(a.FilePath).LocalPath));
        Assert.Contains(first.ManifestList, result.DeletedFiles);
        Assert.Empty(result.FailedDeletes);
    }

    /// <summary>
    /// When another expiration removes the same snapshots between the first look and the commit, the attempt plans no
    /// change and commits nothing, as Java's commit of unchanged metadata is none: no new metadata version is written.
    /// </summary>
    [Fact]
    public async Task CommitAsync_CommitsNothing_WhenAnotherExpirationGotThereFirst()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = TestResolvers.For(fs);
        var catalog = TestCatalogs.FileSystem(fs);
        var ns = Namespace.Of("db");
        var id = new TableIdentifier(ns, "t");
        await catalog.CreateNamespaceAsync(ns);
        await catalog.CreateTableAsync(id, _schema);
        var location = StorageLocation.Parse((await catalog.LoadTableAsync(id)).Location);
        DataFile File(string name) => new()
        {
            FilePath = location.Combine("data").Combine(name).ToString(), RecordCount = 1, FileSizeInBytes = 3,
        };
        await new AppendFiles(resolver).AppendFile(File("a.parquet")).CommitAsync(catalog, id);
        await new AppendFiles(resolver).AppendFile(File("b.parquet")).CommitAsync(catalog, id);

        string? before = null;
        var result = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitCoreAsync(
            resolver,
            token => catalog.LoadTableAsync(id, token),
            async (update, token) =>
            {
                // Another expiration removes the same snapshot first.
                await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitAsync(catalog, id, ct: token);
                before = (await catalog.LoadTableAsync(id, token)).MetadataLocation;
                return await catalog.CommitWithRequirementsRetryAsync(id, update, null, token);
            },
            CancellationToken.None);

        Assert.Empty(result.ExpiredSnapshotIds);
        Assert.Empty(result.DeletedFiles);
        Assert.Equal(before, (await catalog.LoadTableAsync(id)).MetadataLocation);
        Assert.Equal(before, result.Table.MetadataLocation);
    }

    /// <summary>
    /// A commit that changes only metadata can land with the removal and give a kept snapshot the expired snapshot's
    /// statistics file. No new snapshot shows it, so the cleanup keeps every statistics file the committed table names.
    /// </summary>
    [Fact]
    public async Task CommitAsync_KeepsAStatisticsFileTheCommittedTableNames()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = TestResolvers.For(fs);
        var catalog = TestCatalogs.FileSystem(fs);
        var ns = Namespace.Of("db");
        var id = new TableIdentifier(ns, "t");
        await catalog.CreateNamespaceAsync(ns);
        await catalog.CreateTableAsync(id, _schema);
        var location = StorageLocation.Parse((await catalog.LoadTableAsync(id)).Location);
        DataFile File(string name) => new()
        {
            FilePath = location.Combine("data").Combine(name).ToString(), RecordCount = 1, FileSizeInBytes = 3,
        };
        await new AppendFiles(resolver).AppendFile(File("a.parquet")).CommitAsync(catalog, id);
        var s0 = (await catalog.LoadTableAsync(id)).Metadata.Snapshots[^1];
        await new AppendFiles(resolver).AppendFile(File("b.parquet")).CommitAsync(catalog, id);
        var s1 = (await catalog.LoadTableAsync(id)).Metadata.Snapshots[^1];

        var puffin = location.Combine("metadata").Combine("stats.puffin");
        System.IO.File.WriteAllBytes(puffin.LocalPath!, [1, 2, 3]);
        await catalog.CommitWithRetryAsync(id, (m, _) => new ValueTask<TableMetadata>(m with
        {
            Statistics = [new StatisticsFile(s0.SnapshotId, puffin.ToString(), 3, 1, [])],
        }));

        var result = await new ExpireSnapshots(resolver).ExpireSnapshotId(s0.SnapshotId).CommitCoreAsync(
            resolver,
            token => catalog.LoadTableAsync(id, token),
            async (update, token) =>
            {
                await catalog.CommitWithRequirementsRetryAsync(id, update, null, token);
                // Another writer's metadata-only commit gives the kept snapshot the same statistics file.
                return await catalog.CommitWithRetryAsync(id, (m, _) => new ValueTask<TableMetadata>(m with
                {
                    Statistics = [new StatisticsFile(s1.SnapshotId, puffin.ToString(), 3, 1, [])],
                }), ct: token);
            },
            CancellationToken.None);

        Assert.Equal([s0.SnapshotId], result.ExpiredSnapshotIds);
        Assert.DoesNotContain(puffin.ToString(), result.DeletedFiles);
        Assert.True(System.IO.File.Exists(puffin.LocalPath));
        Assert.Contains(s0.ManifestList, result.DeletedFiles);
    }

    /// <summary>
    /// A retention property that is not a number of its type refuses the expiration, as Java's propertyAsInt and
    /// propertyAsLong throw, even when ExpireOlderThan or RetainLast would override it. An out-of-range count does not
    /// wrap to a negative one.
    /// </summary>
    [Theory]
    [InlineData(ExpireSnapshots.MinSnapshotsToKeepProperty, "2147483648", "int")]
    [InlineData(ExpireSnapshots.MinSnapshotsToKeepProperty, "three", "int")]
    [InlineData(ExpireSnapshots.MaxSnapshotAgeMsProperty, "5d", "long")]
    [InlineData(ExpireSnapshots.MaxRefAgeMsProperty, "9223372036854775808", "long")]
    public async Task AnInvalidRetentionProperty_RefusesTheExpiration(string property, string value, string type)
    {
        var metadata = TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));
        var ops = new TestTableOps(TestResolvers.For(new LocalTableFileSystem(_tempDir)));
        for (int i = 0; i < 3; i++)
            metadata = await ops.AppendFilesAsync(metadata, [
                new DataFile { FilePath = $"s3://bucket/t/data/f{i}.parquet", RecordCount = 1, FileSizeInBytes = 3 }]);
        metadata = metadata with
        {
            Properties = metadata.Properties.Where(p => p.Key != property).Append(new(property, value))
                .ToDictionary(p => p.Key, p => p.Value),
        };

        // Refused with or without the overrides for the same rule, as Java reads every property up front.
        foreach (var expire in new[]
        {
            new ExpireSnapshots(),
            new ExpireSnapshots().ExpireOlderThan(long.MaxValue).RetainLast(1),
        })
        {
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await expire.PlanAsync(metadata, resolver: null));
            Assert.Equal(
                $"Cannot expire snapshots: table property '{property}' is '{value}', which is not a valid {type}.",
                ex.Message);
        }
    }

    /// <summary>
    /// An expiration's commit asserts every ref it was planned from, those it drops included, so a REST server refuses
    /// it when another writer moved, re-created or removed one since (#1161). <c>main</c> is always asserted, as absent
    /// when the metadata lists none: a server holds a v1 table that lists no refs without <c>main</c>.
    /// </summary>
    [Fact]
    public void TheCommitAssertsEveryRefItWasPlannedFrom()
    {
        var metadata = Table(
            [Snap(1, null, 30), Snap(2, 1, 20), Snap(3, 2, 1)],
            new Dictionary<string, SnapshotRef>
            {
                ["old"] = SnapshotRef.Tag(1, maxRefAgeMs: Day),
                ["b"] = SnapshotRef.Branch(2),
            });
        Assert.Equal(
            [
                new TableRequirement.AssertRefSnapshotId("b", 2),
                new TableRequirement.AssertRefSnapshotId("main", 3),
                new TableRequirement.AssertRefSnapshotId("old", 1),
            ],
            ExpireSnapshots.RefsDecidedFrom(metadata));

        Assert.Equal(
            [new TableRequirement.AssertRefSnapshotId("main", null)],
            ExpireSnapshots.RefsDecidedFrom(metadata with { Refs = new Dictionary<string, SnapshotRef>() }));
        Assert.Equal(
            [new TableRequirement.AssertRefSnapshotId("main", null), new TableRequirement.AssertRefSnapshotId("b", 2)],
            ExpireSnapshots.RefsDecidedFrom(metadata with
            {
                CurrentSnapshotId = null,
                Refs = new Dictionary<string, SnapshotRef> { ["b"] = SnapshotRef.Branch(2) },
            }));
    }

    /// <summary>
    /// A catalog that replaces the whole metadata refuses an expiration's commit when a rollback landed after its plan,
    /// as it refuses any concurrent commit; the expiration replans from the rolled-back table and expires the snapshot
    /// <c>main</c> left. Its requirements hold for the base it was planned from, so the catalog accepts them.
    /// </summary>
    [Fact]
    public async Task CommitAsync_Replans_WhenARollbackLandsAfterThePlan()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var resolver = TestResolvers.For(fs);
        var catalog = TestCatalogs.FileSystem(fs);
        var ns = Namespace.Of("db");
        var id = new TableIdentifier(ns, "t");
        await catalog.CreateNamespaceAsync(ns);
        await catalog.CreateTableAsync(id, _schema);
        var location = StorageLocation.Parse((await catalog.LoadTableAsync(id)).Location);
        DataFile File(string name) => new()
        {
            FilePath = location.Combine("data").Combine(name).ToString(), RecordCount = 1, FileSizeInBytes = 3,
        };
        await new AppendFiles(resolver).AppendFile(File("a.parquet")).CommitAsync(catalog, id);
        long s0 = (await catalog.LoadTableAsync(id)).Metadata.CurrentSnapshotId!.Value;
        await new AppendFiles(resolver).AppendFile(File("b.parquet")).CommitAsync(catalog, id);
        long s1 = (await catalog.LoadTableAsync(id)).Metadata.CurrentSnapshotId!.Value;

        var racing = new Commits.SnapshotProducerTests.RacingCatalog(catalog, async inner =>
        {
            var current = await inner.LoadTableAsync(id);
            await inner.CommitTableAsync(current, TimeTravel.Rollback(current.Metadata, s0));
        });
        var result = await new ExpireSnapshots(resolver).ExpireOlderThan(long.MaxValue).CommitAsync(racing, id);

        Assert.Equal([s1], result.ExpiredSnapshotIds);
        var loaded = (await catalog.LoadTableAsync(id)).Metadata;
        Assert.Equal(s0, loaded.Refs[SnapshotRefs.MainBranch].SnapshotId);
        Assert.Equal([s0], loaded.Snapshots.Select(s => s.SnapshotId));
    }

    /// <summary>A requirement that does not hold for the base was not decided from it: the catalogs that replace the
    /// whole metadata refuse it as a misuse, before anything is written.</summary>
    [Fact]
    public async Task ARequirementTheBaseDoesNotMeet_IsRefusedByTheWholeMetadataCatalogs()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        foreach (var catalog in new ICatalog[] { TestCatalogs.InMemory(), TestCatalogs.FileSystem(fs) })
        {
            var ns = Namespace.Of("db");
            var id = new TableIdentifier(ns, "t");
            await catalog.CreateNamespaceAsync(ns);
            var table = await catalog.CreateTableAsync(id, _schema);
            var changed = table.Metadata with
            {
                Properties = new Dictionary<string, string> { ["k"] = "v" },
            };

            await Assert.ThrowsAsync<ArgumentException>(() => catalog.CommitTableAsync(table, changed,
                [new TableRequirement.AssertRefSnapshotId(SnapshotRefs.MainBranch, 5)]));
            Assert.Equal(table.MetadataLocation, (await catalog.LoadTableAsync(id)).MetadataLocation);

            var committed = await catalog.CommitTableAsync(table, changed,
                [new TableRequirement.AssertRefSnapshotId(SnapshotRefs.MainBranch, null)]);
            Assert.Equal("v", committed.Metadata.Properties["k"]);
        }
    }

    private sealed record PlanResult(IReadOnlyList<long> Kept, IReadOnlyList<string> Refs)
    {
        public PlanResult(ExpirePlan plan)
            : this(plan.Metadata.Snapshots.Select(s => s.SnapshotId).ToList(),
                plan.Metadata.Refs.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList())
        {
        }
    }
}
