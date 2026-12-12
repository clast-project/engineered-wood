// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <see cref="RewriteManifests"/> (#1154): a <c>replace</c> snapshot that regroups the data manifests, as Iceberg Java's
/// <c>RewriteManifests</c> does. Every commit goes through the validating catalog, which also checks row lineage: a
/// file live before and after keeps its row ids.
/// </summary>
public class RewriteManifestsTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rewrite-manifests-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;

    public RewriteManifestsTests()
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

    /// <summary>A table with one append per file: f1 and f2 in p=1, f3 in p=2, so three data manifests.</summary>
    private async Task<ValidatingFileSystemCatalog> CreateAsync(int formatVersion, IReadOnlyDictionary<string, string>? properties = null)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var props = new Dictionary<string, string>();
        foreach (var p in TestCatalogs.FormatVersion(formatVersion).Concat(properties ?? new Dictionary<string, string>()))
            props[p.Key] = p.Value;
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: props);
        foreach (var file in new[] { F1, F2, F3 })
            await new AppendFiles(_resolver).AppendFile(file).CommitAsync(catalog, _id);
        return catalog;
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    private async Task<List<ManifestListEntry>> ManifestsAsync(TableMetadata md) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), Current(md).ManifestList);

    /// <summary>The live entries of the current snapshot, keyed by file name, after inheritance.</summary>
    private async Task<Dictionary<string, ManifestEntry>> LiveAsync(TableMetadata md, ManifestContent content = ManifestContent.Data)
    {
        var io = TestResolvers.Io(_fs);
        var live = new Dictionary<string, ManifestEntry>(StringComparer.Ordinal);
        foreach (var manifest in await ManifestsAsync(md))
        {
            if (manifest.Content != content)
                continue;
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(io, md, Current(md), manifest, default))
            {
                if (entry.Status != ManifestEntryStatus.Deleted)
                    live.Add(Path.GetFileNameWithoutExtension(entry.DataFile.FilePath), entry);
            }
        }
        return live;
    }

    private static int PartitionOf(DataFile file) => (int)file.Partition!.Values[0].Value!;

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ClusterBy_RegroupsTheDataManifests_KeepingEveryEntry(int formatVersion)
    {
        var catalog = await CreateAsync(formatVersion);
        var before = (await catalog.LoadTableAsync(_id)).Metadata;
        var liveBefore = await LiveAsync(before);

        var table = await new RewriteManifests(_resolver).ClusterBy(f => PartitionOf(f)).CommitAsync(catalog, _id);

        var md = table.Metadata;
        var manifests = await ManifestsAsync(md);
        Assert.Equal(2, manifests.Count);
        Assert.All(manifests, m => Assert.Equal(Current(md).SnapshotId, m.AddedSnapshotId));
        Assert.Equal([2, 1], manifests.Select(m => (int)m.ExistingDataFilesCount!).OrderByDescending(n => n));

        var liveAfter = await LiveAsync(md);
        Assert.Equal(liveBefore.Keys.OrderBy(k => k), liveAfter.Keys.OrderBy(k => k));
        foreach (var (name, entry) in liveAfter)
        {
            var old = liveBefore[name];
            Assert.Equal(ManifestEntryStatus.Existing, entry.Status);
            Assert.Equal(old.SnapshotId, entry.SnapshotId);
            Assert.Equal(old.SequenceNumber, entry.SequenceNumber);
            Assert.Equal(old.FileSequenceNumber, entry.FileSequenceNumber);
            Assert.Equal(old.DataFile.FirstRowId, entry.DataFile.FirstRowId);
        }

        var summary = Current(md).Summary;
        Assert.Equal("replace", summary["operation"]);
        Assert.Equal("2", summary["manifests-created"]);
        Assert.Equal("0", summary["manifests-kept"]);
        Assert.Equal("3", summary["manifests-replaced"]);
        Assert.Equal("3", summary["entries-processed"]);
        Assert.Equal("22", summary["total-records"]);
        Assert.Equal("3", summary["total-data-files"]);
        Assert.False(summary.ContainsKey("added-data-files"));
    }

    [Fact]
    public async Task InAV3Table_RewrittenManifestsTakeANewRange_AndRowsKeepTheirIds()
    {
        var catalog = await CreateAsync(3);
        var before = (await catalog.LoadTableAsync(_id)).Metadata;

        var table = await new RewriteManifests(_resolver).ClusterBy(_ => "all").CommitAsync(catalog, _id);

        // Java gives every manifest it writes a new range, so the 22 rows spend 22 more ids; the files keep theirs.
        var md = table.Metadata;
        Assert.Equal(before.NextRowId + 22, md.NextRowId);
        Assert.Equal(before.NextRowId, Current(md).FirstRowId);
        Assert.Equal(22, Current(md).AddedRows);
        var manifest = Assert.Single(await ManifestsAsync(md));
        Assert.Equal(before.NextRowId, manifest.FirstRowId);
    }

    [Fact]
    public async Task AManifestWrittenBeforeAnUpgradeToV3_GivesItsFilesRowIds()
    {
        var catalog = await CreateAsync(2);
        var v2 = await catalog.LoadTableAsync(_id);
        await catalog.CommitTableAsync(v2, v2.Metadata.UpgradeFormatVersion(3));

        var table = await new RewriteManifests(_resolver).ClusterBy(_ => "all").CommitAsync(catalog, _id);

        // The upgrade's first commit gives the manifests their ranges; their files carried none, so they take ids from it.
        var live = await LiveAsync(table.Metadata);
        Assert.All(live.Values, e => Assert.NotNull(e.DataFile.FirstRowId));
        var ranges = live.Values.Select(e => (Start: e.DataFile.FirstRowId!.Value, End: e.DataFile.FirstRowId!.Value + e.DataFile.RecordCount))
            .OrderBy(r => r.Start).ToList();
        for (int i = 1; i < ranges.Count; i++)
            Assert.True(ranges[i].Start >= ranges[i - 1].End);
    }

    [Fact]
    public async Task DeleteManifests_AreKept()
    {
        var catalog = await CreateAsync(3);
        await new RowDelta(_resolver).AddDeletes(PositionDelete(3, "f1", 1)).CommitAsync(catalog, _id);
        var before = await ManifestsAsync((await catalog.LoadTableAsync(_id)).Metadata);
        var deletes = Assert.Single(before, m => m.Content == ManifestContent.Deletes);

        var table = await new RewriteManifests(_resolver).ClusterBy(_ => "all").CommitAsync(catalog, _id);

        var after = await ManifestsAsync(table.Metadata);
        Assert.Equal(deletes.ManifestPath, Assert.Single(after, m => m.Content == ManifestContent.Deletes).ManifestPath);
        Assert.Single(after, m => m.Content == ManifestContent.Data);
        Assert.Equal("1", Current(table.Metadata).Summary["manifests-kept"]);
        // Java lists the manifests it wrote first.
        Assert.Equal(ManifestContent.Data, after[0].Content);
    }

    [Fact]
    public async Task RewriteIf_KeepsTheManifestsItRejects()
    {
        var catalog = await CreateAsync(2);
        var before = await ManifestsAsync((await catalog.LoadTableAsync(_id)).Metadata);
        var f3Manifest = before.Single(m => m.AddedRowsCount == 7);

        var table = await new RewriteManifests(_resolver)
            .ClusterBy(_ => "all").RewriteIf(m => m.ManifestPath != f3Manifest.ManifestPath)
            .CommitAsync(catalog, _id);

        var after = await ManifestsAsync(table.Metadata);
        Assert.Equal(2, after.Count);
        Assert.Equal(f3Manifest.ManifestPath, after[1].ManifestPath);
        Assert.Equal(2, after[0].ExistingDataFilesCount);
        Assert.Equal("2", Current(table.Metadata).Summary["manifests-replaced"]);
    }

    [Fact]
    public async Task DeletedEntries_AreNotCarried()
    {
        var catalog = await CreateAsync(2);
        await new AppendFiles(_resolver).AppendFile(DataFile("f4", 1, 3, 31, 33)).CommitAsync(catalog, _id);
        // f2 leaves, leaving a DELETED entry in a rewritten manifest.
        await new DeleteFiles(_resolver).DeleteFile(F2).CommitAsync(catalog, _id);

        var table = await new RewriteManifests(_resolver).ClusterBy(_ => "all").CommitAsync(catalog, _id);

        var manifest = Assert.Single(await ManifestsAsync(table.Metadata));
        Assert.Equal(3, manifest.ExistingDataFilesCount);
        Assert.Equal(0, manifest.DeletedDataFilesCount);
        Assert.Equal(["f1", "f3", "f4"], (await LiveAsync(table.Metadata)).Keys.OrderBy(k => k));
    }

    [Fact]
    public async Task AGroupRolls_AtTheTargetSize()
    {
        var catalog = await CreateAsync(2, new Dictionary<string, string> { [RewriteManifests.TargetSizeProperty] = "1" });

        var table = await new RewriteManifests(_resolver).ClusterBy(_ => "all").CommitAsync(catalog, _id);

        var manifests = await ManifestsAsync(table.Metadata);
        Assert.Equal(3, manifests.Count);
        Assert.All(manifests, m => Assert.Equal(1, m.ExistingDataFilesCount));
    }

    [Fact]
    public async Task ALargeGroup_IsSplitEvenly_NearTheTargetSize()
    {
        const long target = 4096;
        var catalog = await CreateAsync(2, new Dictionary<string, string> { [RewriteManifests.TargetSizeProperty] = target.ToString() });
        var append = new AppendFiles(_resolver);
        for (int i = 0; i < 60; i++)
            append.AppendFile(DataFile($"g{i:D2}", 1 + i % 2, 4, 1, 4));
        await append.CommitAsync(catalog, _id);

        var table = await new RewriteManifests(_resolver).ClusterBy(_ => "all").CommitAsync(catalog, _id);

        var manifests = await ManifestsAsync(table.Metadata);
        Assert.True(manifests.Count > 1, $"one manifest of {manifests[0].ManifestLength} bytes");
        // Near the target: the size is estimated, and compression makes it not quite linear in the entries.
        Assert.All(manifests, m => Assert.True(m.ManifestLength <= target * 1.1, $"{m.ManifestLength} bytes"));
        Assert.True(manifests.Sum(m => m.ManifestLength) > (manifests.Count - 1) * target * 0.8, "split into more manifests than needed");
        var sizes = manifests.Select(m => m.ExistingDataFilesCount!.Value).ToList();
        Assert.Equal(63, sizes.Sum());
        Assert.True(sizes.Max() - sizes.Min() <= 1, string.Join(", ", sizes));
        Assert.Equal(63, (await LiveAsync(table.Metadata)).Count);
    }

    [Fact]
    public async Task AddManifest_WithAnEntryMissingItsFileSequenceNumber_IsRefused()
    {
        var catalog = await CreateAsync(2);
        var md = (await catalog.LoadTableAsync(_id)).Metadata;
        var source = (await ManifestsAsync(md)).Single(m => m.AddedRowsCount == 10);
        var entries = await ManifestIO.ReadSnapshotManifestAsync(TestResolvers.Io(_fs), md, Current(md), source, default);
        string path = $"{md.Location}/staging/external.avro";
        long length = await ManifestIO.WriteManifestAsync(TestResolvers.Io(_fs), path,
            entries.Select(e => e with { Status = ManifestEntryStatus.Existing, FileSequenceNumber = null }).ToList(),
            ManifestWriteOptions.For(md, 0, ManifestContent.Data));
        var external = source with
        {
            ManifestPath = path, ManifestLength = length, AddedDataFilesCount = 0, ExistingDataFilesCount = 1,
            AddedRowsCount = 0, ExistingRowsCount = 10,
            AddedSnapshotId = ManifestListEntry.Unassigned, SequenceNumber = ManifestListEntry.Unassigned,
        };

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteManifests(_resolver).DeleteManifest(source).AddManifest(external).CommitAsync(catalog, _id));
        Assert.Contains("file sequence number", ex.Message);
    }

    [Fact]
    public async Task WithoutClusterBy_NothingIsRewritten()
    {
        var catalog = await CreateAsync(2);
        var before = await ManifestsAsync((await catalog.LoadTableAsync(_id)).Metadata);

        var table = await new RewriteManifests(_resolver).CommitAsync(catalog, _id);

        Assert.Equal(before.Select(m => m.ManifestPath), (await ManifestsAsync(table.Metadata)).Select(m => m.ManifestPath));
        Assert.Equal("0", Current(table.Metadata).Summary["manifests-created"]);
        Assert.Equal("3", Current(table.Metadata).Summary["manifests-kept"]);
    }

    [Fact]
    public async Task ANullClusterKey_IsRefused()
    {
        var catalog = await CreateAsync(2);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new RewriteManifests(_resolver).ClusterBy(_ => null).CommitAsync(catalog, _id));
        Assert.Equal(3, (await catalog.LoadTableAsync(_id)).Metadata.Snapshots.Count);
    }

    [Fact]
    public async Task DeleteManifest_WithoutAddingItsFilesBack_IsRefused()
    {
        var catalog = await CreateAsync(2);
        var manifest = (await ManifestsAsync((await catalog.LoadTableAsync(_id)).Metadata))[0];

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteManifests(_resolver).DeleteManifest(manifest).CommitAsync(catalog, _id));
        Assert.Contains("Replaced and created manifests must have the same number of active files: 0 (new), 1 (old)", ex.Message);
    }

    [Fact]
    public async Task DeleteManifest_NotInTheTable_IsRefused()
    {
        var catalog = await CreateAsync(2);
        var manifest = (await ManifestsAsync((await catalog.LoadTableAsync(_id)).Metadata))[0] with { ManifestPath = "s3://bucket/gone.avro" };

        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteManifests(_resolver).DeleteManifest(manifest).CommitAsync(catalog, _id));
        Assert.Contains("Deleted manifest s3://bucket/gone.avro could not be found in the latest snapshot", ex.Message);
    }

    [Fact]
    public async Task DeleteManifest_AndAddManifest_ReplaceAManifestWithACopy()
    {
        var catalog = await CreateAsync(3);
        var md = (await catalog.LoadTableAsync(_id)).Metadata;
        var liveBefore = await LiveAsync(md);
        // A manifest of EXISTING entries, as an external writer (Spark's rewrite action, say) would hand over.
        var source = (await ManifestsAsync(md)).Single(m => m.AddedRowsCount == 10);
        var entries = await ManifestIO.ReadSnapshotManifestAsync(TestResolvers.Io(_fs), md, Current(md), source, default);
        string path = $"{md.Location}/staging/external.avro";
        long length = await ManifestIO.WriteManifestAsync(TestResolvers.Io(_fs), path,
            entries.Select(e => e with { Status = ManifestEntryStatus.Existing }).ToList(),
            ManifestWriteOptions.For(md, 0, ManifestContent.Data));
        var external = source with
        {
            ManifestPath = path, ManifestLength = length, AddedDataFilesCount = 0, ExistingDataFilesCount = 1,
            AddedRowsCount = 0, ExistingRowsCount = 10, FirstRowId = null,
            AddedSnapshotId = ManifestListEntry.Unassigned, SequenceNumber = ManifestListEntry.Unassigned,
        };

        var table = await new RewriteManifests(_resolver).DeleteManifest(source).AddManifest(external).CommitAsync(catalog, _id);

        var manifests = await ManifestsAsync(table.Metadata);
        Assert.Equal(3, manifests.Count);
        Assert.DoesNotContain(manifests, m => m.ManifestPath == path || m.ManifestPath == source.ManifestPath);
        var liveAfter = await LiveAsync(table.Metadata);
        Assert.Equal(liveBefore["f1"].DataFile.FirstRowId, liveAfter["f1"].DataFile.FirstRowId);
        Assert.Equal(liveBefore["f1"].SequenceNumber, liveAfter["f1"].SequenceNumber);
    }

    [Fact]
    public void AddManifest_WithAddedOrDeletedFiles_IsRefused()
    {
        var manifest = new ManifestListEntry
        {
            ManifestPath = "s3://bucket/m.avro", ManifestLength = 1, AddedSnapshotId = 1,
            AddedDataFilesCount = 1, ExistingDataFilesCount = 0, DeletedDataFilesCount = 0,
        };
        var rewrite = new RewriteManifests(_resolver);
        Assert.Contains("added files", Assert.Throws<ArgumentException>(() => rewrite.AddManifest(manifest)).Message);
        Assert.Contains("deleted files", Assert.Throws<ArgumentException>(() =>
            rewrite.AddManifest(manifest with { AddedDataFilesCount = 0, DeletedDataFilesCount = 1 })).Message);
        Assert.Contains("Missing file counts", Assert.Throws<ArgumentException>(() =>
            rewrite.AddManifest(manifest with { AddedDataFilesCount = null })).Message);
    }

    [Fact]
    public void AddManifest_AlreadyInASnapshot_IsRefused_AsJavaRefusesIt()
    {
        var manifest = new ManifestListEntry
        {
            ManifestPath = "s3://bucket/m.avro", ManifestLength = 1,
            AddedDataFilesCount = 0, ExistingDataFilesCount = 1, DeletedDataFilesCount = 0,
            AddedSnapshotId = ManifestListEntry.Unassigned, SequenceNumber = ManifestListEntry.Unassigned,
        };
        var rewrite = new RewriteManifests(_resolver);
        Assert.StartsWith("Snapshot id must be assigned during commit", Assert.Throws<ArgumentException>(() =>
            rewrite.AddManifest(manifest with { AddedSnapshotId = 42 })).Message);
        Assert.StartsWith("Sequence must be assigned during commit", Assert.Throws<ArgumentException>(() =>
            rewrite.AddManifest(manifest with { SequenceNumber = 0 })).Message);
        rewrite.AddManifest(manifest);
    }

    [Fact]
    public async Task ARetryAfterAConcurrentAppend_ReusesItsManifests_AndKeepsTheNewOne()
    {
        var catalog = await CreateAsync(3);
        var rewrite = new RewriteManifests(_resolver).ClusterBy(_ => "all");
        var racing = new SnapshotProducerTests.RacingCatalog(catalog, rival =>
            new AppendFiles(_resolver).AppendFile(DataFile("f4", 1, 3, 31, 33)).CommitAsync(rival, _id));
        var written = new List<string>();

        var table = await racing.CommitWithRetryAsync(_id, async (md, ct) =>
        {
            var applied = await rewrite.ApplyAsync(md, ct);
            written.Add((await ManifestsAsync(applied))[0].ManifestPath);
            return applied;
        }, Retry);

        Assert.Equal(2, written.Count);
        Assert.Equal(written[0], written[1]);
        var manifests = await ManifestsAsync(table.Metadata);
        Assert.Equal(2, manifests.Count);
        Assert.Equal(written[0], manifests[0].ManifestPath);
        Assert.Equal(["f1", "f2", "f3", "f4"], (await LiveAsync(table.Metadata)).Keys.OrderBy(k => k));
        Assert.Equal("1", Current(table.Metadata).Summary["manifests-kept"]);
    }

    [Fact]
    public async Task ARetryAfterAnUpgrade_PlansAgain_WhenAConcurrentCommitGaveTheManifestsRowIds()
    {
        // Manifests written before the upgrade to v3 have no first_row_id; the rival's append gives them one, under the
        // same paths. A rewrite planned before that holds files without row ids, which would take new ones on retry.
        var catalog = await CreateAsync(2);
        var v2 = await catalog.LoadTableAsync(_id);
        await catalog.CommitTableAsync(v2, v2.Metadata.UpgradeFormatVersion(3));
        var rewrite = new RewriteManifests(_resolver).ClusterBy(_ => "all");
        var racing = new SnapshotProducerTests.RacingCatalog(catalog, rival =>
            new AppendFiles(_resolver).AppendFile(DataFile("f4", 1, 3, 31, 33)).CommitAsync(rival, _id));
        int attempts = 0;

        // The validating catalog refuses a commit that changes a live file's row ids.
        var table = await racing.CommitWithRetryAsync(_id, (md, ct) =>
        {
            attempts++;
            return rewrite.ApplyAsync(md, ct);
        }, Retry);

        Assert.Equal(2, attempts);
        var rival = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.Snapshots[^1].ParentSnapshotId);
        var before = await LiveAsync(table.Metadata with { CurrentSnapshotId = rival.SnapshotId });
        var after = await LiveAsync(table.Metadata);
        Assert.Equal(["f1", "f2", "f3", "f4"], after.Keys.OrderBy(k => k));
        foreach (var (name, entry) in after)
            Assert.Equal(before[name].DataFile.FirstRowId, entry.DataFile.FirstRowId);
    }

    [Fact]
    public async Task ARetryAfterAConcurrentRewrite_PlansAgain()
    {
        var catalog = await CreateAsync(3);
        var rewrite = new RewriteManifests(_resolver).ClusterBy(f => PartitionOf(f));
        // The rival replaces f2's manifest, which the first attempt rewrote.
        var racing = new SnapshotProducerTests.RacingCatalog(catalog, rival =>
            new RewriteFiles(_resolver).DeleteFile(F2).AddFile(DataFile("f2b", 1, 5, 11, 15)).CommitAsync(rival, _id));

        var table = await racing.CommitWithRetryAsync(_id, rewrite.ApplyAsync, Retry);

        var manifests = await ManifestsAsync(table.Metadata);
        Assert.Equal(2, manifests.Count);
        Assert.All(manifests, m => Assert.Equal(Current(table.Metadata).SnapshotId, m.AddedSnapshotId));
        Assert.Equal(["f1", "f2b", "f3"], (await LiveAsync(table.Metadata)).Keys.OrderBy(k => k));
    }
}
