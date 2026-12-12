// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests;

public class ExpireSnapshotsTests : IDisposable
{
    private readonly string _tempDir;
    private readonly LocalTableFileSystem _fs;
    private readonly TestTableOps _ops;
    private readonly Schema _schema = new(0, [
        new NestedField(1, "id", IcebergType.Long, true),
    ]);

    public ExpireSnapshotsTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"iceberg-expire-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _fs = new LocalTableFileSystem(_tempDir);
        _ops = new TestTableOps(TestResolvers.For(_fs));
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private async Task<TableMetadata> CreateTableWithSnapshotsAsync(int count)
    {
        var metadata = TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));

        for (int i = 0; i < count; i++)
        {
            metadata = await _ops.AppendFilesAsync(metadata, [
                new DataFile
                {
                    FilePath = $"s3://bucket/t/data/file{i}.parquet",
                    RecordCount = (i + 1) * 100,
                    FileSizeInBytes = (i + 1) * 5000,
                }
            ]);
        }

        return metadata;
    }

    [Fact]
    public async Task ExpireOlderThan_RemovesOldSnapshots()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);
        var cutoff = metadata.Snapshots[1].TimestampMs + 1;

        var result = await new ExpireSnapshots()
            .ExpireOlderThan(cutoff)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        // Should keep snap 2 (latest/current) and snap 1 (at cutoff boundary)
        // snap 0 should be expired (its timestamp < cutoff)
        Assert.True(result.Metadata.Snapshots.Count < metadata.Snapshots.Count);
        Assert.Equal(metadata.CurrentSnapshotId, result.Metadata.CurrentSnapshotId);
    }

    [Fact]
    public async Task ExpireSnapshotId_RemovesSpecificSnapshot()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);
        var firstSnapshotId = metadata.Snapshots[0].SnapshotId;

        var result = await new ExpireSnapshots()
            .ExpireSnapshotId(firstSnapshotId)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.Equal(2, result.Metadata.Snapshots.Count);
        Assert.DoesNotContain(result.Metadata.Snapshots,
            s => s.SnapshotId == firstSnapshotId);
    }

    [Fact]
    public async Task NeverExpireCurrentSnapshot()
    {
        var metadata = await CreateTableWithSnapshotsAsync(1);

        // Not by age, and not by id: main holds it, so Java refuses.
        var result = await new ExpireSnapshots()
            .ExpireOlderThan(long.MaxValue)
            .PlanAsync(metadata, TestResolvers.For(_fs));
        Assert.Single(result.Metadata.Snapshots);
        Assert.Equal(metadata.CurrentSnapshotId, result.Metadata.CurrentSnapshotId);

        var ex = await Assert.ThrowsAsync<ArgumentException>(async () => await new ExpireSnapshots()
            .ExpireSnapshotId(metadata.CurrentSnapshotId!.Value)
            .PlanAsync(metadata, TestResolvers.For(_fs)));
        Assert.Equal($"Cannot expire {metadata.CurrentSnapshotId}. Still referenced by refs: [main]", ex.Message);
    }

    [Fact]
    public async Task RetainLast_KeepsNNewestSnapshots()
    {
        var metadata = await CreateTableWithSnapshotsAsync(5);
        var newest = metadata.Snapshots.Skip(3).Select(s => s.SnapshotId).ToArray();

        var result = await new ExpireSnapshots()
            .ExpireOlderThan(long.MaxValue) // Expire everything...
            .RetainLast(2) // ...but keep the last 2
            .PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.Equal(2, result.Metadata.Snapshots.Count);
        Assert.Equal(newest, result.Metadata.Snapshots.Select(s => s.SnapshotId));
        Assert.Equal(metadata.CurrentSnapshotId, result.Metadata.CurrentSnapshotId);
    }

    [Fact]
    public async Task RetainLast_SnapshotsSharingATimestamp_KeepsTheNewest()
    {
        var metadata = await CreateTableWithSnapshotsAsync(5);

        // Five appends can outrun the clock, so pin them all to one millisecond:
        // retention must then fall back to commit order, not list order.
        var ts = metadata.Snapshots[0].TimestampMs;
        metadata = metadata with
        {
            Snapshots = metadata.Snapshots.Select(s => s with { TimestampMs = ts }).ToList(),
        };
        var newest = metadata.Snapshots.Skip(3).Select(s => s.SnapshotId).ToArray();

        var result = await new ExpireSnapshots()
            .ExpireOlderThan(long.MaxValue)
            .RetainLast(2)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.Equal(2, result.Metadata.Snapshots.Count);
        Assert.Equal(newest, result.Metadata.Snapshots.Select(s => s.SnapshotId));
    }

    [Fact]
    public async Task ExpireSnapshots_PlansTheManifestListForDeletion()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);
        var expiredSnap = metadata.Snapshots[0];

        // Verify manifest files exist before expiry
        Assert.True(await TestResolvers.Io(_fs).ExistsAsync(expiredSnap.ManifestList));
        var manifestList = await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), expiredSnap.ManifestList);
        Assert.True(await TestResolvers.Io(_fs).ExistsAsync(manifestList[0].ManifestPath));

        var plan = await new ExpireSnapshots()
            .ExpireSnapshotId(expiredSnap.SnapshotId)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        // The expired snapshot's manifest list is planned for deletion, but a plan deletes nothing.
        Assert.Contains(expiredSnap.ManifestList, plan.Files);
        Assert.True(await TestResolvers.Io(_fs).ExistsAsync(expiredSnap.ManifestList));
    }

    /// <summary>
    /// A plan deletes nothing, and lists what no kept snapshot reaches: the expired snapshots' manifest lists and
    /// manifests, and the data and delete files only their manifests list as live, under the table's location; one
    /// outside it apart. A file a kept snapshot's manifest lists only as deleted is not reached.
    /// </summary>
    [Fact]
    public async Task PlanAsync_DeletesNothing_AndListsTheFilesNoKeptSnapshotReaches()
    {
        var metadata = TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));
        var data = StorageLocation.Parse(metadata.Location).Combine("data");
        DataFile File(string name, FileContent content = FileContent.Data) => new()
        {
            Content = content,
            FilePath = data.Combine(name).ToString(),
            RecordCount = 1,
            FileSizeInBytes = 10,
            ReferencedDataFile = content == FileContent.PositionDeletes ? data.Combine("kept.parquet").ToString() : null,
        };
        var gone = File("gone.parquet");
        var kept = File("kept.parquet");
        var outside = new DataFile { FilePath = "s3://elsewhere/t/data/x.parquet", RecordCount = 1, FileSizeInBytes = 10 };
        var deletes = File("deletes.parquet", FileContent.PositionDeletes);

        metadata = await _ops.AppendFilesAsync(metadata, [gone, kept, outside]);  // s0
        var s0 = metadata.Snapshots[^1];
        metadata = await _ops.AppendDeleteFilesAsync(metadata, [deletes]);        // s1
        var s1 = metadata.Snapshots[^1];
        metadata = await _ops.OverwriteFilesAsync(metadata, [gone, outside], []);  // s2: still lists deletes as live
        var s2 = metadata.Snapshots[^1];
        metadata = await _ops.OverwriteFilesAsync(metadata, [deletes], []);        // s3

        var plan = await new ExpireSnapshots()
            .ExpireSnapshotId(s0.SnapshotId)
            .ExpireSnapshotId(s1.SnapshotId)
            .ExpireSnapshotId(s2.SnapshotId)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.Single(plan.Metadata.Snapshots);
        var io = TestResolvers.Io(_fs);
        Assert.Contains(s0.ManifestList, plan.Files);
        Assert.Contains(s1.ManifestList, plan.Files);
        Assert.All(plan.Files.Where(f => f.EndsWith(".avro", StringComparison.Ordinal)),
            f => Assert.True(io.ExistsAsync(f).AsTask().Result, f));
        Assert.Contains(gone.FilePath, plan.Files);
        Assert.Contains(deletes.FilePath, plan.Files);
        Assert.DoesNotContain(kept.FilePath, plan.Files);
        Assert.Equal([outside.FilePath], plan.FilesOutsideTable);
        Assert.DoesNotContain(outside.FilePath, plan.Files);
    }

    /// <summary>
    /// One Puffin file can hold an expired snapshot's statistics and a kept snapshot's deletion vectors, or the other
    /// way round: a file a kept snapshot reaches either way is not planned for deletion, at either level that deletes
    /// (statistics files go at <see cref="ExpireCleanupLevel.MetadataOnly"/> too).
    /// </summary>
    [Theory]
    [InlineData(true, ExpireCleanupLevel.All)]            // the expired snapshot's statistics file is a kept snapshot's delete file
    [InlineData(true, ExpireCleanupLevel.MetadataOnly)]
    [InlineData(false, ExpireCleanupLevel.All)]           // an expired snapshot's delete file is a kept snapshot's statistics file
    [InlineData(false, ExpireCleanupLevel.MetadataOnly)]
    public async Task PlanAsync_KeepsAPuffinFileAKeptSnapshotReachesEitherWay(bool statisticsExpire, ExpireCleanupLevel level)
    {
        var metadata = TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));
        var location = StorageLocation.Parse(metadata.Location);
        string puffin = location.Combine("metadata").Combine("shared.puffin").ToString();
        var data = new DataFile { FilePath = location.Combine("data").Combine("d.parquet").ToString(), RecordCount = 1, FileSizeInBytes = 10 };
        var vector = new DataFile
        {
            Content = FileContent.PositionDeletes, FilePath = puffin, RecordCount = 1, FileSizeInBytes = 10,
            ReferencedDataFile = data.FilePath,
        };

        metadata = await _ops.AppendFilesAsync(metadata, [data]);                       // s0
        var s0 = metadata.Snapshots[^1];
        metadata = await _ops.AppendDeleteFilesAsync(metadata, [vector]);               // s1: lists the vector
        var s1 = metadata.Snapshots[^1];
        if (!statisticsExpire)
            metadata = await _ops.OverwriteFilesAsync(metadata, [vector], []);          // s2: the vector is gone
        long statisticsSnapshot = statisticsExpire ? s0.SnapshotId : metadata.Snapshots[^1].SnapshotId;
        metadata = metadata with
        {
            Statistics = [new StatisticsFile(statisticsSnapshot, puffin, 10, 4, [])],
        };

        var expire = new ExpireSnapshots().ExpireSnapshotId(s0.SnapshotId).CleanupLevel(level);
        if (!statisticsExpire)
            expire.ExpireSnapshotId(s1.SnapshotId);
        var plan = await expire.PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.DoesNotContain(puffin, plan.Files);
    }

    /// <summary>
    /// An expired snapshot's manifest list or manifest that cannot be read does not fail the expiration, as Java's
    /// cleanup suppresses the failure: the file itself is still planned, the files it names are not, and it is
    /// reported in <see cref="ExpirePlan.UnreadFiles"/>.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PlanAsync_SkipsAnExpiredManifestThatCannotBeRead(bool manifestList)
    {
        var metadata = TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));
        var data = StorageLocation.Parse(metadata.Location).Combine("data");
        var gone = new DataFile { FilePath = data.Combine("gone.parquet").ToString(), RecordCount = 1, FileSizeInBytes = 10 };
        var kept = new DataFile { FilePath = data.Combine("kept.parquet").ToString(), RecordCount = 1, FileSizeInBytes = 10 };
        metadata = await _ops.AppendFilesAsync(metadata, [gone]);                 // s0
        var s0 = metadata.Snapshots[^1];
        metadata = await _ops.OverwriteFilesAsync(metadata, [gone], [kept]);      // s1

        var io = TestResolvers.Io(_fs);
        var keptManifests = (await ManifestIO.ReadManifestListAsync(io, metadata.Snapshots[^1].ManifestList))
            .Select(m => m.ManifestPath).ToHashSet(StringComparer.Ordinal);
        string expiredManifest = (await ManifestIO.ReadManifestListAsync(io, s0.ManifestList))
            .Select(m => m.ManifestPath).Single(m => !keptManifests.Contains(m));
        string unreadable = manifestList ? s0.ManifestList : expiredManifest;
        File.WriteAllBytes(StorageLocation.Parse(unreadable).LocalPath!, [1, 2, 3]);

        var plan = await new ExpireSnapshots().ExpireSnapshotId(s0.SnapshotId).CleanupLevel(ExpireCleanupLevel.All)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.Equal([s0.SnapshotId], plan.ExpiredSnapshotIds);
        Assert.Equal([unreadable], plan.UnreadFiles.Select(f => f.Path));
        Assert.Contains(unreadable, plan.Files);
        Assert.DoesNotContain(gone.FilePath, plan.Files);
        Assert.DoesNotContain(kept.FilePath, plan.Files);
        Assert.Equal(manifestList, !plan.Files.Contains(expiredManifest));
    }

    /// <summary>
    /// An expired manifest listing an encrypted data file is a deliberate refusal, not a failed read: the expiration
    /// still refuses rather than skipping it.
    /// </summary>
    [Fact]
    public async Task PlanAsync_AnEncryptedFileInAnExpiredManifest_StillRefuses()
    {
        var metadata = TableMetadata.Create(_schema, location: Path.Combine(_tempDir, "table"));
        var data = StorageLocation.Parse(metadata.Location).Combine("data");
        var gone = new DataFile { FilePath = data.Combine("gone.parquet").ToString(), RecordCount = 1, FileSizeInBytes = 10 };
        var kept = new DataFile { FilePath = data.Combine("kept.parquet").ToString(), RecordCount = 1, FileSizeInBytes = 10 };
        metadata = await _ops.AppendFilesAsync(metadata, [gone]);                 // s0
        var s0 = metadata.Snapshots[^1];
        metadata = await _ops.OverwriteFilesAsync(metadata, [gone], [kept]);      // s1

        var io = TestResolvers.Io(_fs);
        var keptManifests = (await ManifestIO.ReadManifestListAsync(io, metadata.Snapshots[^1].ManifestList))
            .Select(m => m.ManifestPath).ToHashSet(StringComparer.Ordinal);
        string expiredManifest = (await ManifestIO.ReadManifestListAsync(io, s0.ManifestList))
            .Select(m => m.ManifestPath).Single(m => !keptManifests.Contains(m));
        var entries = (await ManifestIO.ReadManifestAsync(io, expiredManifest))
            .Select(e => e with { DataFile = e.DataFile with { KeyMetadata = [1] } }).ToList();
        File.Delete(StorageLocation.Parse(expiredManifest).LocalPath!);
        await ManifestIO.WriteManifestAsync(io, expiredManifest, entries);

        await Assert.ThrowsAsync<UnsupportedTableFeatureException>(async () =>
            await new ExpireSnapshots().ExpireSnapshotId(s0.SnapshotId).CleanupLevel(ExpireCleanupLevel.All)
                .PlanAsync(metadata, TestResolvers.For(_fs)));
    }

    [Fact]
    public async Task ExpireSnapshots_PreservesSharedManifests()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);

        // The current snapshot's manifest list references manifests from earlier snapshots
        var currentSnap = metadata.Snapshots.Last();
        var currentManifests = await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), currentSnap.ManifestList);

        // Expire the first snapshot
        var result = await new ExpireSnapshots()
            .ExpireSnapshotId(metadata.Snapshots[0].SnapshotId)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        // Manifests referenced by current snapshot should still exist
        foreach (var m in currentManifests)
            Assert.True(await TestResolvers.Io(_fs).ExistsAsync(m.ManifestPath));
    }

    /// <summary>
    /// A kept snapshot keeps the id of an expired parent, as Iceberg Java keeps it (ConflictOracle.java's
    /// "start-expired" commits only because it does): a commit validated from the expired snapshot can still tell that
    /// no snapshot since then is missing.
    /// </summary>
    [Fact]
    public async Task ExpireSnapshots_KeepsParentReferencesAsJavaDoes()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);
        var firstId = metadata.Snapshots[0].SnapshotId;
        var secondSnap = metadata.Snapshots[1];

        Assert.Equal(firstId, secondSnap.ParentSnapshotId);

        var result = await new ExpireSnapshots()
            .ExpireSnapshotId(firstId)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        var updatedSecond = result.Metadata.Snapshots
            .First(s => s.SnapshotId == secondSnap.SnapshotId);
        Assert.DoesNotContain(result.Metadata.Snapshots, s => s.SnapshotId == firstId);
        Assert.Equal(firstId, updatedSecond.ParentSnapshotId);
    }

    [Fact]
    public async Task ExpireSnapshots_UpdatesSnapshotLog()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);
        var firstId = metadata.Snapshots[0].SnapshotId;

        var result = await new ExpireSnapshots()
            .ExpireSnapshotId(firstId)
            .PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.DoesNotContain(result.Metadata.SnapshotLog,
            e => e.SnapshotId == firstId);
    }

    [Fact]
    public async Task ExpireSnapshots_NoOp_ReturnsUnchanged()
    {
        var metadata = await CreateTableWithSnapshotsAsync(1);

        var result = await new ExpireSnapshots()
            .ExpireOlderThan(0) // Nothing older than epoch 0
            .PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.Single(result.Metadata.Snapshots);
        Assert.Empty(result.Files);
    }

    [Fact]
    public async Task PlanAsync_WithoutAResolver_ListsOnlyManifestLists()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);
        var expiredSnap = metadata.Snapshots[0];

        var result = await new ExpireSnapshots()
            .ExpireSnapshotId(expiredSnap.SnapshotId)
            .PlanAsync(metadata, resolver: null);

        // Metadata is updated
        Assert.Equal(2, result.Metadata.Snapshots.Count);

        // But files still exist
        Assert.True(await TestResolvers.Io(_fs).ExistsAsync(expiredSnap.ManifestList));
    }

    [Fact]
    public async Task ExpiredSnapshotsStatistics_AreDroppedFromTheMetadata()
    {
        var metadata = await CreateTableWithSnapshotsAsync(3);
        var ids = metadata.Snapshots.Select(s => s.SnapshotId).ToList();
        metadata = metadata with
        {
            Statistics = ids.Select(id => new StatisticsFile(id, $"stats-{id}.puffin", 100, 20, [])).ToList(),
            PartitionStatistics = ids.Select(id => new PartitionStatisticsFile(id, $"pstats-{id}.parquet", 50)).ToList(),
        };

        var result = await new ExpireSnapshots().ExpireSnapshotId(ids[0]).PlanAsync(metadata, TestResolvers.For(_fs));

        Assert.Equal(ids.Skip(1), result.Metadata.Statistics!.Select(s => s.SnapshotId));
        Assert.Equal(ids.Skip(1), result.Metadata.PartitionStatistics!.Select(s => s.SnapshotId));
        // And so do their files, those no kept snapshot names (#1158).
        Assert.Contains($"stats-{ids[0]}.puffin", result.Files);
        Assert.Contains($"pstats-{ids[0]}.parquet", result.Files);
        Assert.DoesNotContain(result.Files, f => f.Contains($"stats-{ids[1]}") || f.Contains($"stats-{ids[2]}"));
    }

    [Fact]
    public async Task TableWithoutStatistics_StillHasNone()
    {
        var metadata = await CreateTableWithSnapshotsAsync(2);
        var result = await new ExpireSnapshots().ExpireSnapshotId(metadata.Snapshots[0].SnapshotId).PlanAsync(metadata, TestResolvers.For(_fs));
        Assert.Null(result.Metadata.Statistics);
        Assert.Null(result.Metadata.PartitionStatistics);
    }
}
