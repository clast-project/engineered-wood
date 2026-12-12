// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// The snapshot producers' API and retry behavior (#1064): what an attempt reuses (the snapshot id, the new-files
/// manifest, a rewrite whose source is still in the table) and what it recomputes (sequence number, row lineage,
/// manifest list), as Iceberg Java's <c>SnapshotProducer</c> does.
/// </summary>
public class SnapshotProducerTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-producer-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public SnapshotProducerTests()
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

    private static DataFile File(string name, long rows = 10) => new()
    {
        FilePath = $"s3://bucket/db/t/data/{name}.parquet",
        RecordCount = rows,
        FileSizeInBytes = 1000,
    };

    private async Task<(ValidatingFileSystemCatalog Catalog, Table Table)> CreateAsync(int formatVersion = 3)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var table = await catalog.CreateTableAsync(_id, _schema, properties: TestCatalogs.FormatVersion(formatVersion));
        return (catalog, table);
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    private async Task<List<ManifestListEntry>> ManifestsAsync(Snapshot snapshot) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), snapshot.ManifestList);

    [Fact]
    public async Task ARetry_KeepsTheSnapshotIdAndNewManifest_AndRecomputesTheRest()
    {
        var (catalog, table) = await CreateAsync();
        table = await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);

        var append = new AppendFiles(_resolver).AppendFile(File("b", 4));
        var first = await append.ApplyAsync(table.Metadata);

        // Another writer commits first.
        var other = await new AppendFiles(_resolver).AppendFile(File("c", 7)).CommitAsync(catalog, _id);
        var second = await append.ApplyAsync(other.Metadata);

        var (s1, s2) = (Current(first), Current(second));
        Assert.Equal(s1.SnapshotId, s2.SnapshotId);
        Assert.Equal(append.SnapshotId, s2.SnapshotId);
        Assert.Equal(other.Metadata.CurrentSnapshotId, s2.ParentSnapshotId);
        Assert.Equal(s1.SequenceNumber + 1, s2.SequenceNumber);
        Assert.Equal((10, 4), (s1.FirstRowId, s1.AddedRows));
        Assert.Equal((17, 4), (s2.FirstRowId, s2.AddedRows));

        // The same new-files manifest, in a new manifest list per attempt.
        var (m1, m2) = (await ManifestsAsync(s1), await ManifestsAsync(s2));
        Assert.Equal(m1[0].ManifestPath, m2[0].ManifestPath);
        Assert.Equal(17, m2[0].FirstRowId);
        Assert.Matches($@"/snap-{s1.SnapshotId}-0-[0-9a-f]{{32}}\.avro$", s1.ManifestList);
        Assert.Matches($@"/snap-{s1.SnapshotId}-1-[0-9a-f]{{32}}\.avro$", s2.ManifestList);

        var committed = await catalog.CommitTableAsync(other, second);
        Assert.Equal(21, committed.Metadata.NextRowId);
    }

    [Fact]
    public async Task ARetry_ReusesARewrite_OnlyWhileItsSourceIsInTheTable()
    {
        var (catalog, table) = await CreateAsync();
        table = await new AppendFiles(_resolver).AppendFile(File("a")).AppendFile(File("b")).AppendFile(File("c")).CommitAsync(catalog, _id);
        var overwrite = new OverwriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("d"));

        var first = await overwrite.ApplyAsync(table.Metadata);
        // A writer that touches another manifest leaves a, b and c's manifest in place: the rewrite is reused.
        var unrelated = await new AppendFiles(_resolver).AppendFile(File("e")).CommitAsync(catalog, _id);
        var second = await overwrite.ApplyAsync(unrelated.Metadata);
        string Rewritten(List<ManifestListEntry> list) => list.Single(m => m.ExistingDataFilesCount == 2).ManifestPath;
        Assert.Equal(Rewritten(await ManifestsAsync(Current(first))), Rewritten(await ManifestsAsync(Current(second))));

        // A writer that rewrites that manifest (removing b) replaces it: the next attempt rewrites the new one.
        var rewriter = await new OverwriteFiles(_resolver).DeleteFile(File("b")).CommitAsync(catalog, _id);
        var third = await overwrite.ApplyAsync(rewriter.Metadata);
        var thirdRewrite = (await ManifestsAsync(Current(third))).Single(m => m.DeletedDataFilesCount == 1 && m.ExistingDataFilesCount == 1);
        Assert.NotEqual(Rewritten(await ManifestsAsync(Current(second))), thirdRewrite.ManifestPath);
        Assert.Equal(["c", "d", "e"], (await new TestTableOps(_resolver).ListDataFilesAsync(third))
            .Select(f => Path.GetFileNameWithoutExtension(f.FilePath)).OrderBy(n => n, StringComparer.Ordinal));

        await catalog.CommitTableAsync(rewriter, third);
    }

    [Fact]
    public async Task CommitAsync_RetriesAfterLosingARace()
    {
        var (catalog, _) = await CreateAsync();
        var racing = new RacingCatalog(catalog, async inner =>
            await new AppendFiles(_resolver).AppendFile(File("rival", 3)).CommitAsync(inner, _id));

        var append = new AppendFiles(_resolver).AppendFile(File("mine", 5));
        var committed = await append.CommitAsync(racing, _id,
            new CommitRetryOptions(3, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1)));

        var mine = Current(committed.Metadata);
        Assert.Equal(append.SnapshotId, mine.SnapshotId);
        Assert.Equal((3, 5), (mine.FirstRowId, mine.AddedRows));
        Assert.Equal(8, committed.Metadata.NextRowId);
        Assert.Equal(2, committed.Metadata.Snapshots.Count);
    }

    [Fact]
    public async Task AFastAppendCarriesEveryManifest_WhileAMergingCommitDropsThoseWithoutLiveFiles()
    {
        var (catalog, table) = await CreateAsync();
        await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);
        await new AppendFiles(_resolver).AppendFile(File("b")).CommitAsync(catalog, _id);
        // Removing a leaves its manifest with only a DELETED entry: kept, as this snapshot's own.
        table = await new OverwriteFiles(_resolver).DeleteFile(File("a")).CommitAsync(catalog, _id);
        Assert.Equal(2, (await ManifestsAsync(Current(table.Metadata))).Count);

        var emptied = (await ManifestsAsync(Current(table.Metadata))).Single(m => m.AddedDataFilesCount == 0 && m.ExistingDataFilesCount == 0);

        var appended = await new AppendFiles(_resolver).AppendFile(File("c")).CommitAsync(catalog, _id);
        var fast = await ManifestsAsync(Current(appended.Metadata));
        Assert.Contains(fast, m => m.ManifestPath == emptied.ManifestPath);
        Assert.Equal("2", Current(appended.Metadata).Summary["manifests-kept"]);

        var merged = await new RowDelta(_resolver).AddRows(File("d")).CommitAsync(catalog, _id);
        var kept = await ManifestsAsync(Current(merged.Metadata));
        Assert.DoesNotContain(kept, m => m.ManifestPath == emptied.ManifestPath);
        Assert.Equal(3, kept.Count);
        Assert.Equal("2", Current(merged.Metadata).Summary["manifests-kept"]);
    }

    [Theory]
    [InlineData(true, false, "append")]
    [InlineData(false, true, "delete")]
    [InlineData(true, true, "overwrite")]
    public async Task AnOverwritesOperation_FollowsWhatItAddsAndRemoves(bool adds, bool removes, string operation)
    {
        var (catalog, _) = await CreateAsync();
        await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);
        var overwrite = new OverwriteFiles(_resolver);
        if (adds) overwrite.AddFile(File("b"));
        if (removes) overwrite.DeleteFile(File("a"));

        var table = await overwrite.CommitAsync(catalog, _id);
        Assert.Equal(operation, Current(table.Metadata).Summary["operation"]);
    }

    [Fact]
    public async Task SummaryProperties_AreAdded_ButComputedOnesCannotBeSet()
    {
        var (catalog, _) = await CreateAsync();
        var table = await new AppendFiles(_resolver).AppendFile(File("a")).Set("engine-name", "ew").CommitAsync(catalog, _id);
        Assert.Equal("ew", Current(table.Metadata).Summary["engine-name"]);
        Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).Set("total-records", "1"));
        Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).Set("operation", "replace"));
    }

    [Fact]
    public async Task InputsAreChecked()
    {
        var dv = File("dv") with { Content = FileContent.PositionDeletes, FileFormat = FileFormat.Puffin, ReferencedDataFile = File("a").FilePath };
        Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).AppendFile(dv));
        Assert.Throws<ArgumentException>(() => new OverwriteFiles(_resolver).AddFile(dv));
        Assert.Throws<ArgumentException>(() => new OverwriteFiles(_resolver).DeleteFile(dv));
        Assert.Throws<ArgumentException>(() => new RowDelta(_resolver).AddDeletes(File("a")));
        Assert.Throws<ArgumentException>(() => new RowDelta(_resolver).AddRows(dv));
        Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).AppendFile(File("a") with { FilePath = "data/a.parquet" }));
        Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).ToBranch(""));

        var (_, table) = await CreateAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await new AppendFiles(_resolver).ApplyAsync(table.Metadata));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await new OverwriteFiles(_resolver).ApplyAsync(table.Metadata));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await new RowDelta(_resolver).ApplyAsync(table.Metadata));
    }

    /// <summary>Once applied, a change holds still: an attempt's new-files manifest is reused by the next, so a file
    /// added afterwards would be counted in the summary but left out of the snapshot (Copilot on #1072).</summary>
    [Fact]
    public async Task ChangingAChangeAfterItWasApplied_IsRefused()
    {
        var (catalog, table) = await CreateAsync();
        await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);
        table = await catalog.LoadTableAsync(_id);

        var append = new AppendFiles(_resolver).AppendFile(File("b"));
        await append.ApplyAsync(table.Metadata);
        Assert.Throws<InvalidOperationException>(() => append.AppendFile(File("c")));
        Assert.Throws<InvalidOperationException>(() => append.ToBranch("x"));
        Assert.Throws<InvalidOperationException>(() => append.Set("k", "v"));

        var overwrite = new OverwriteFiles(_resolver).DeleteFile(File("a"));
        await overwrite.ApplyAsync(table.Metadata);
        Assert.Throws<InvalidOperationException>(() => overwrite.AddFile(File("d")));
        Assert.Throws<InvalidOperationException>(() => overwrite.DeleteFile(File("a")));

        var delta = new RowDelta(_resolver).AddRows(File("e"));
        await delta.ApplyAsync(table.Metadata);
        Assert.Throws<InvalidOperationException>(() => delta.AddRows(File("f")));
        Assert.Throws<InvalidOperationException>(() => delta.RemoveRows(File("a")));
    }

    /// <summary>
    /// After an upgrade to v3, a concurrent commit can give a carried manifest row ids without changing its path. A
    /// rewrite planned before that holds files without ids; reusing it would give the surviving rows new
    /// <c>_row_id</c>s (Copilot on #1072). The retry plans the rewrite again from the manifest as the table now lists it.
    /// </summary>
    [Fact]
    public async Task ARetry_ReplansARewrite_WhenAConcurrentCommitGaveItsManifestRowIds()
    {
        var (catalog, table) = await CreateAsync(formatVersion: 2);
        table = await new AppendFiles(_resolver).AppendFile(File("a")).AppendFile(File("b")).CommitAsync(catalog, _id);
        table = await catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(table.Metadata, 3));

        var overwrite = new OverwriteFiles(_resolver).DeleteFile(File("a"));
        await overwrite.ApplyAsync(table.Metadata);

        // The rival's append gives c ids 0-9 and the carried manifest (a, b) ids 10-29.
        var rival = await new AppendFiles(_resolver).AppendFile(File("c")).CommitAsync(catalog, _id);
        var ops = new TestTableOps(_resolver);
        long? IdOf(IReadOnlyList<DataFile> files, string name) => files.Single(f => f.FilePath == File(name).FilePath).FirstRowId;
        Assert.Equal(20, IdOf(await ops.ListDataFilesAsync(rival.Metadata), "b"));

        var retried = await ops.ApplyAsync(overwrite, rival.Metadata);
        Assert.Equal(20, IdOf(await ops.ListDataFilesAsync(retried), "b"));
        await catalog.CommitTableAsync(rival, retried);
    }

    [Fact]
    public async Task ARetry_KeepsTheSpecTheFilesWereWrittenFor()
    {
        var (catalog, table) = await CreateAsync(formatVersion: 2);
        var append = new AppendFiles(_resolver).AppendFile(File("a"));
        var first = await append.ApplyAsync(table.Metadata);
        var firstManifest = (await ManifestsAsync(Current(first)))[0];
        Assert.Equal(0, firstManifest.PartitionSpecId);

        // Before the retry, the default spec changes and the table is upgraded to v3, so the new-files manifest must
        // be written again (in the v3 schema): still under the spec its files were written for.
        var evolved = new PartitionSpecUpdate(table.Metadata).AddField("id", Transform.Bucket(4)).Apply();
        table = await catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(evolved, 3));
        var second = await append.ApplyAsync(table.Metadata);
        Assert.NotEqual(0, table.Metadata.DefaultSpecId);
        var secondManifest = (await ManifestsAsync(Current(second)))[0];
        Assert.NotEqual(firstManifest.ManifestPath, secondManifest.ManifestPath);
        Assert.Equal(0, secondManifest.PartitionSpecId);
        Assert.Equal((0, 10), (Current(second).FirstRowId, Current(second).AddedRows));
    }

    /// <summary>
    /// A rewrite written while the table was v2 is in the v2 manifest format; after a concurrent upgrade to v3, the
    /// retry writes it again in the v3 format, as it does the new-files manifest (Copilot on #1072).
    /// </summary>
    [Fact]
    public async Task ARetry_WritesARewriteAgain_WhenTheTableWasUpgraded()
    {
        var (catalog, table) = await CreateAsync(formatVersion: 2);
        table = await new AppendFiles(_resolver).AppendFile(File("a")).AppendFile(File("b")).CommitAsync(catalog, _id);

        var overwrite = new OverwriteFiles(_resolver).DeleteFile(File("a"));
        var first = await overwrite.ApplyAsync(table.Metadata);
        var firstRewrite = Assert.Single(await ManifestsAsync(Current(first)));

        table = await catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(table.Metadata, 3));
        var ops = new TestTableOps(_resolver);
        var second = await ops.ApplyAsync(overwrite, table.Metadata);
        var secondRewrite = Assert.Single(await ManifestsAsync(Current(second)));

        Assert.NotEqual(firstRewrite.ManifestPath, secondRewrite.ManifestPath);
        Assert.Equal((0, 10), (Current(second).FirstRowId, Current(second).AddedRows));
        Assert.Equal(0, (await ops.ListDataFilesAsync(second)).Single().FirstRowId);
        await catalog.CommitTableAsync(table, second);
    }

    /// <summary>
    /// <c>BasedOn</c> binds a change to the table its files were written for: they take that table's default spec,
    /// although the first attempt finds another, and a table of another UUID (dropped and re-created) is refused
    /// (Copilot on #1073).
    /// </summary>
    [Fact]
    public async Task BasedOn_PinsTheSpecAndTheTable()
    {
        var (catalog, table) = await CreateAsync();
        var append = new AppendFiles(_resolver).AppendFile(File("a")).BasedOn(table.Metadata);

        var evolved = await catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id", Transform.Bucket(4)).Apply());
        var applied = await new TestTableOps(_resolver).ApplyAsync(append, evolved.Metadata);
        Assert.Equal(0, (await ManifestsAsync(Current(applied)))[0].PartitionSpecId);

        var other = table.Metadata with { TableUuid = Guid.NewGuid().ToString() };
        var e = await Assert.ThrowsAsync<CommitValidationException>(
            () => new AppendFiles(_resolver).AppendFile(File("b")).BasedOn(table.Metadata).ApplyAsync(other).AsTask());
        Assert.Contains("dropped and re-created", e.Message);

        // Without BasedOn, the table is the one the first attempt found.
        var unbound = new AppendFiles(_resolver).AppendFile(File("c"));
        await unbound.ApplyAsync(table.Metadata);
        await Assert.ThrowsAsync<CommitValidationException>(() => unbound.ApplyAsync(other).AsTask());
    }

    /// <summary>A catalog that lets a rival writer commit just before the first commit it is asked for.</summary>
    internal sealed class RacingCatalog(ICatalog inner, Func<ICatalog, Task> rival) : ValidatingCatalog(inner, null)
    {
        private bool _raced;

        public override async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        {
            await RaceOnceAsync();
            return await Inner.CommitTableAsync(baseTable, newMetadata, ct);
        }

        public override async Task<Table> CommitTableAsync(
            Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
        {
            await RaceOnceAsync();
            return await Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct);
        }

        private async Task RaceOnceAsync()
        {
            if (!_raced)
            {
                _raced = true;
                await rival(Inner);
            }
        }
    }
}
