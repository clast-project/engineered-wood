// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// #1265: <see cref="CherryPick"/> follows Iceberg Java 1.12's <c>CherryPickOperation</c>. It fast-forwards
/// <c>main</c> when it can, and otherwise commits the picked snapshot's own changes on top of <c>main</c>, never the
/// whole table the picked snapshot saw. Until #1265, EW reused the picked snapshot's manifest list, which dropped what
/// <c>main</c> had gained since the picked snapshot's parent, or brought back what a rollback had removed.
/// </summary>
public sealed class CherryPickTests : IDisposable
{
    private const string Data = "s3://bucket/db/t/data/";
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-cherry-pick-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public CherryPickTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
    }

    public void Dispose()
    {
        if (Directory.Exists(_warehouse))
            Directory.Delete(_warehouse, recursive: true);
    }

    private static DataFile File(string name, long rows = 10, PartitionData? partition = null) => new()
    {
        FilePath = Data + name + ".parquet",
        RecordCount = rows,
        FileSizeInBytes = 1000,
        Partition = partition,
    };

    private async Task<(ValidatingFileSystemCatalog Catalog, Table Table)> CreateAsync(bool partitioned = false)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_id.Namespace);
        var table = await catalog.CreateTableAsync(_id, _schema, properties: TestCatalogs.FormatVersion(3));
        if (partitioned)
            table = await catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id", Transform.Bucket(4)).Apply());
        return (catalog, table);
    }

    private static PartitionData Bucket(TableMetadata md, int value)
    {
        var field = md.PartitionSpecs.Single(s => s.SpecId == md.DefaultSpecId).Fields.Single();
        return new PartitionData([new PartitionValue(field.FieldId, field.Name, IcebergType.Int, value)]);
    }

    private Task<Table> AppendAsync(ValidatingFileSystemCatalog catalog, params DataFile[] files)
    {
        var append = new AppendFiles(_resolver);
        foreach (var file in files)
            append.AppendFile(file);
        return append.CommitAsync(catalog, _id);
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    private static long Head(Table table, string branch) => table.Metadata.Refs[branch].SnapshotId;

    private async Task<List<string>> LiveFilesAsync(TableMetadata md) =>
        (await new TableScan(md, _resolver).PlanFilesAsync()).Tasks
            .Select(t => t.File.FilePath.Substring(Data.Length)).OrderBy(p => p, StringComparer.Ordinal).ToList();

    private async Task<Table> RollbackAsync(ValidatingFileSystemCatalog catalog, long snapshotId)
    {
        var table = await catalog.LoadTableAsync(_id);
        return await catalog.CommitTableAsync(table, TimeTravel.Rollback(table.Metadata, snapshotId));
    }

    [Fact]
    public async Task AfterARollback_OnlyThePickedSnapshotsFilesComeBack()
    {
        var (catalog, _) = await CreateAsync();
        var s1 = Current((await AppendAsync(catalog, File("a", 100))).Metadata).SnapshotId;
        await AppendAsync(catalog, File("b", 200));
        var s3 = Current((await AppendAsync(catalog, File("c", 300))).Metadata).SnapshotId;
        await RollbackAsync(catalog, s1);

        var table = await new CherryPick(_resolver, s3).CommitAsync(catalog, _id);

        // Java applies s3's change to s1: b, which the rollback removed, stays out.
        Assert.Equal(["a.parquet", "c.parquet"], await LiveFilesAsync(table.Metadata));
        var picked = Current(table.Metadata);
        Assert.NotEqual(s3, picked.SnapshotId);
        Assert.Equal(s1, picked.ParentSnapshotId);
        Assert.Equal("append", picked.Summary["operation"]);
        Assert.Equal(s3.ToString(), picked.Summary["source-snapshot-id"]);
        Assert.False(picked.Summary.ContainsKey("cherry-pick-snapshot-id"));
        Assert.False(picked.Summary.ContainsKey("published-wap-id"));
        // Totals continue from s1, not from the picked snapshot's own.
        Assert.Equal(("1", "300", "400", "2"),
            (picked.Summary["added-data-files"], picked.Summary["added-records"], picked.Summary["total-records"],
             picked.Summary["total-data-files"]));
        Assert.Equal(table.Metadata.Refs["main"].SnapshotId, picked.SnapshotId);
    }

    [Fact]
    public async Task AStagedSnapshot_IsPublishedOnTopOfWhatMainGainedSinceItWasStaged()
    {
        var (catalog, _) = await CreateAsync();
        await AppendAsync(catalog, File("a"));
        // Write-audit-publish: stage b off main, then another writer appends c to main.
        var staged = await new AppendFiles(_resolver).AppendFile(File("b")).ToBranch("audit").Set("wap.id", "w1")
            .CommitAsync(catalog, _id);
        long stagedId = Head(staged, "audit");
        await AppendAsync(catalog, File("c"));

        var table = await new CherryPick(_resolver, stagedId).CommitAsync(catalog, _id);

        // The old cherry-pick reused the staged snapshot's manifest list, and so lost c.
        Assert.Equal(["a.parquet", "b.parquet", "c.parquet"], await LiveFilesAsync(table.Metadata));
        var picked = Current(table.Metadata);
        Assert.Equal("w1", picked.Summary["published-wap-id"]);
        Assert.Equal(stagedId.ToString(), picked.Summary["source-snapshot-id"]);
        Assert.False(picked.Summary.ContainsKey("wap.id"));
    }

    [Fact]
    public async Task ASnapshotWhoseParentIsMainsHead_IsFastForwarded()
    {
        var (catalog, _) = await CreateAsync();
        await AppendAsync(catalog, File("a"));
        var staged = await new AppendFiles(_resolver).AppendFile(File("b")).ToBranch("audit").CommitAsync(catalog, _id);
        long stagedId = Head(staged, "audit");
        int snapshots = staged.Metadata.Snapshots.Count;
        var metadataFiles = Directory.GetFiles(_warehouse, "*", SearchOption.AllDirectories).Length;

        var table = await new CherryPick(_resolver, stagedId).CommitAsync(catalog, _id);

        Assert.Equal(stagedId, table.Metadata.CurrentSnapshotId);
        Assert.Equal(stagedId, table.Metadata.Refs["main"].SnapshotId);
        Assert.Equal(stagedId, table.Metadata.SnapshotLog[^1].SnapshotId);
        Assert.Equal(snapshots, table.Metadata.Snapshots.Count);
        Assert.Equal(["a.parquet", "b.parquet"], await LiveFilesAsync(table.Metadata));
        // No manifest or manifest list was written: only the new metadata version (and the hint it rewrites).
        Assert.Equal(metadataFiles + 1, Directory.GetFiles(_warehouse, "*", SearchOption.AllDirectories).Length);
    }

    [Fact]
    public async Task ASnapshotThatIsNeitherAnAppendNorADynamicOverwrite_IsOnlyFastForwarded()
    {
        var (catalog, _) = await CreateAsync();
        await AppendAsync(catalog, File("a"), File("b"));
        var staged = await new DeleteFiles(_resolver).DeleteFile(Data + "a.parquet").ToBranch("audit").CommitAsync(catalog, _id);
        long deleteId = Head(staged, "audit");

        // main moves on, so the delete can no longer be fast-forwarded.
        var moved = await AppendAsync(catalog, File("c"));
        var refused = await Assert.ThrowsAsync<CommitValidationException>(
            () => new CherryPick(_resolver, deleteId).CommitAsync(catalog, _id));
        Assert.Equal($"Cannot cherry-pick snapshot {deleteId}: not append, dynamic overwrite, or fast-forward", refused.Message);

        // Back at the delete's parent, it is fast-forwarded.
        await RollbackAsync(catalog, Current(moved.Metadata).ParentSnapshotId!.Value);
        var table = await new CherryPick(_resolver, deleteId).CommitAsync(catalog, _id);
        Assert.Equal(deleteId, table.Metadata.CurrentSnapshotId);
        Assert.Equal(["b.parquet"], await LiveFilesAsync(table.Metadata));
    }

    [Fact]
    public async Task WhatMainAlreadyHolds_IsRefused()
    {
        var (catalog, _) = await CreateAsync();
        var s1 = Current((await AppendAsync(catalog, File("a"))).Metadata).SnapshotId;
        var s2 = Current((await AppendAsync(catalog, File("b"))).Metadata).SnapshotId;
        var s3 = Current((await AppendAsync(catalog, File("c"))).Metadata).SnapshotId;

        var ancestor = await Assert.ThrowsAsync<CommitValidationException>(
            () => new CherryPick(_resolver, s2).CommitAsync(catalog, _id));
        Assert.Equal($"Cannot cherrypick snapshot {s2}: already an ancestor", ancestor.Message);

        // Picked once onto s1, it cannot be picked again.
        await RollbackAsync(catalog, s1);
        var picked = await new CherryPick(_resolver, s3).CommitAsync(catalog, _id);
        var again = await Assert.ThrowsAsync<CommitValidationException>(
            () => new CherryPick(_resolver, s3).CommitAsync(catalog, _id));
        Assert.Equal($"Cannot cherrypick snapshot {s3}: already picked to create ancestor {picked.Metadata.CurrentSnapshotId}",
            again.Message);

        var unknown = await Assert.ThrowsAsync<CommitValidationException>(
            () => new CherryPick(_resolver, 42).CommitAsync(catalog, _id));
        Assert.Equal("Cannot cherry-pick unknown snapshot ID: 42", unknown.Message);
    }

    [Fact]
    public async Task AWapIdAlreadyPublished_IsRefused()
    {
        var (catalog, _) = await CreateAsync();
        await AppendAsync(catalog, File("a"));
        long first = Head(await new AppendFiles(_resolver).AppendFile(File("b")).ToBranch("audit1").Set("wap.id", "w1")
            .CommitAsync(catalog, _id), "audit1");
        long second = Head(await new AppendFiles(_resolver).AppendFile(File("c")).ToBranch("audit2").Set("wap.id", "w1")
            .CommitAsync(catalog, _id), "audit2");
        await new CherryPick(_resolver, first).CommitAsync(catalog, _id);

        var ex = await Assert.ThrowsAsync<CommitValidationException>(
            () => new CherryPick(_resolver, second).CommitAsync(catalog, _id));
        Assert.Equal("Duplicate request to cherry pick wap id that was published already: w1", ex.Message);
    }

    [Fact]
    public async Task ADynamicOverwrite_ReplacesItsPartitions_OnTopOfMain()
    {
        var (catalog, created) = await CreateAsync(partitioned: true);
        var md = created.Metadata;
        await AppendAsync(catalog, File("p0", partition: Bucket(md, 0)), File("p1", partition: Bucket(md, 1)));
        var staged = await new OverwriteFiles(_resolver).DeleteFile(File("p0", partition: Bucket(md, 0)))
            .AddFile(File("p0-new", 20, Bucket(md, 0))).Set("replace-partitions", "true").ToBranch("audit")
            .CommitAsync(catalog, _id);
        long stagedId = Head(staged, "audit");
        // Another writer adds to partition 1, which the overwrite does not replace.
        await AppendAsync(catalog, File("p1-more", partition: Bucket(md, 1)));

        var table = await new CherryPick(_resolver, stagedId).CommitAsync(catalog, _id);

        Assert.Equal(["p0-new.parquet", "p1-more.parquet", "p1.parquet"], await LiveFilesAsync(table.Metadata));
        var picked = Current(table.Metadata);
        Assert.Equal("overwrite", picked.Summary["operation"]);
        Assert.Equal(("1", "1"), (picked.Summary["added-data-files"], picked.Summary["deleted-data-files"]));
        Assert.False(picked.Summary.ContainsKey("replace-partitions"));
    }

    [Fact]
    public async Task ADynamicOverwrite_IsRefused_WhenMainChangedAPartitionItReplaces()
    {
        var (catalog, created) = await CreateAsync(partitioned: true);
        var md = created.Metadata;
        await AppendAsync(catalog, File("p0", partition: Bucket(md, 0)));
        long stagedId = Head(await new OverwriteFiles(_resolver).DeleteFile(File("p0", partition: Bucket(md, 0)))
            .AddFile(File("p0-new", partition: Bucket(md, 0))).Set("replace-partitions", "true").ToBranch("audit")
            .CommitAsync(catalog, _id), "audit");
        await AppendAsync(catalog, File("p0-more", partition: Bucket(md, 0)));

        var ex = await Assert.ThrowsAsync<CommitValidationException>(
            () => new CherryPick(_resolver, stagedId).CommitAsync(catalog, _id));
        Assert.StartsWith("Cannot cherry-pick replace partitions with changed partition: ", ex.Message);
        Assert.Equal(["p0-more.parquet", "p0.parquet"], await LiveFilesAsync((await catalog.LoadTableAsync(_id)).Metadata));
    }

    [Fact]
    public async Task ADynamicOverwrite_NotBasedOnAnAncestorOfMain_IsRefused()
    {
        var (catalog, created) = await CreateAsync(partitioned: true);
        var md = created.Metadata;
        var s1 = Current((await AppendAsync(catalog, File("p0", partition: Bucket(md, 0)))).Metadata).SnapshotId;
        await AppendAsync(catalog, File("p1", partition: Bucket(md, 1)));
        long stagedId = Head(await new OverwriteFiles(_resolver).AddFile(File("p1-new", partition: Bucket(md, 1)))
            .DeleteFile(File("p1", partition: Bucket(md, 1))).Set("replace-partitions", "true").ToBranch("audit")
            .CommitAsync(catalog, _id), "audit");
        await RollbackAsync(catalog, s1);
        await AppendAsync(catalog, File("p2", partition: Bucket(md, 2)));

        var ex = await Assert.ThrowsAsync<CommitValidationException>(
            () => new CherryPick(_resolver, stagedId).CommitAsync(catalog, _id));
        Assert.Equal($"Cannot cherry-pick overwrite not based on an ancestor of the current state: {stagedId}", ex.Message);
    }

    [Fact]
    public async Task PickedRows_TakeNewRowIds()
    {
        var (catalog, _) = await CreateAsync();
        await AppendAsync(catalog, File("a"));
        var staged = await new AppendFiles(_resolver).AppendFile(File("b")).ToBranch("audit").CommitAsync(catalog, _id);
        var moved = await AppendAsync(catalog, File("c"));
        long next = moved.Metadata.NextRowId!.Value;

        var table = await new CherryPick(_resolver, Head(staged, "audit")).CommitAsync(catalog, _id);

        // As Java's MergingSnapshotProducer.add suppresses a picked file's first_row_id: the rows get the table's next ids.
        var picked = Current(table.Metadata);
        Assert.Equal((next, 10L), (picked.FirstRowId!.Value, picked.AddedRows!.Value));
        Assert.Equal(next + 10, table.Metadata.NextRowId);
        var plan = await new TableScan(table.Metadata, _resolver).PlanFilesAsync();
        Assert.Equal(next, plan.Tasks.Single(t => t.File.FilePath == Data + "b.parquet").File.FirstRowId);
    }

    [Fact]
    public async Task AFailedPick_LeavesNoManifestBehind()
    {
        var (catalog, created) = await CreateAsync(partitioned: true);
        var md = created.Metadata;
        await AppendAsync(catalog, File("p0", partition: Bucket(md, 0)));
        long stagedId = Head(await new OverwriteFiles(_resolver).DeleteFile(File("p0", partition: Bucket(md, 0)))
            .AddFile(File("p0-new", partition: Bucket(md, 0))).Set("replace-partitions", "true").ToBranch("audit")
            .CommitAsync(catalog, _id), "audit");
        await AppendAsync(catalog, File("p0-more", partition: Bucket(md, 0)));
        var before = Directory.GetFiles(_warehouse, "*", SearchOption.AllDirectories).Length;

        var pick = new CherryPick(_resolver, stagedId);
        await Assert.ThrowsAsync<CommitValidationException>(() => pick.CommitAsync(catalog, _id));

        Assert.Empty(pick.WrittenMetadata);
        Assert.Equal(before, Directory.GetFiles(_warehouse, "*", SearchOption.AllDirectories).Length);
    }

    [Fact]
    public async Task APickedManifestWithFieldsItCannotHold_IsRefused()
    {
        var (catalog, _) = await CreateAsync();
        var s1 = Current((await AppendAsync(catalog, File("a"))).Metadata).SnapshotId;
        await AppendAsync(catalog, File("b"));
        var s2 = Current((await AppendAsync(catalog, File("c"))).Metadata);
        await RollbackAsync(catalog, s1);

        // Give the picked snapshot's own manifest a populated field this library does not model: copying c out of it,
        // as a pick that cannot fast-forward does, would drop it.
        var io = TestResolvers.Io(_fs);
        var manifest = (await ManifestIO.ReadManifestListAsync(io, s2.ManifestList)).Single(m => m.AddedSnapshotId == s2.SnapshotId);
        await io.WriteAllBytesAsync(manifest.ManifestPath,
            Manifest.ManifestRewriteTests.WithExtraDataFileField(await io.ReadAllBytesAsync(manifest.ManifestPath)));

        var ex = await Assert.ThrowsAsync<NotSupportedException>(() => new CherryPick(_resolver, s2.SnapshotId).CommitAsync(catalog, _id));
        Assert.Contains("future_field", ex.Message);
        Assert.Equal(s1, Head(await catalog.LoadTableAsync(_id), "main"));
    }

    [Fact]
    public async Task AnAttemptThatFailsPartwayThroughReading_DoesNotPickFilesTwice()
    {
        var (catalog, created) = await CreateAsync(partitioned: true);
        var md = created.Metadata;
        await AppendAsync(catalog, File("p0", partition: Bucket(md, 0)), File("p1", partition: Bucket(md, 1)));
        var staged = await new OverwriteFiles(_resolver).DeleteFile(File("p0", partition: Bucket(md, 0)))
            .AddFile(File("p0-new", rows: 5, partition: Bucket(md, 0))).Set("replace-partitions", "true").ToBranch("audit")
            .CommitAsync(catalog, _id);
        long stagedId = Head(staged, "audit");
        var main = (await AppendAsync(catalog, File("p2", partition: Bucket(md, 2)))).Metadata;

        // The overwrite wrote two data manifests of its own: hide the second, so the first is read before the read fails.
        var io = TestResolvers.Io(_fs);
        var source = staged.Metadata.Snapshots.Single(s => s.SnapshotId == stagedId);
        var own = (await ManifestIO.ReadManifestListAsync(io, source.ManifestList))
            .Where(m => m.Content == ManifestContent.Data && m.AddedSnapshotId == stagedId).ToList();
        Assert.Equal(2, own.Count);
        var hidden = Path.Combine(_warehouse, "hidden.avro");
        var local = TestResolvers.LocalPath(own[1].ManifestPath);
        System.IO.File.Move(local, hidden);

        var pick = new CherryPick(_resolver, stagedId);
        await Assert.ThrowsAsync<FileNotFoundException>(async () => await pick.ApplyAsync(main));
        System.IO.File.Move(hidden, local);
        var picked = Current(await pick.ApplyAsync(main));

        Assert.Equal(("1", "1", "5", "25"),
            (picked.Summary["added-data-files"], picked.Summary["deleted-data-files"], picked.Summary["added-records"],
             picked.Summary["total-records"]));
    }

    [Fact]
    public async Task ASnapshotAnEarlierReleasePicked_IsNotPickedAgain()
    {
        var (catalog, _) = await CreateAsync();
        var s1 = Current((await AppendAsync(catalog, File("a"))).Metadata).SnapshotId;
        await AppendAsync(catalog, File("b"));
        var s3 = Current((await AppendAsync(catalog, File("c"))).Metadata).SnapshotId;
        await RollbackAsync(catalog, s1);
        // A pick made before 0.5.0 recorded its source under cherry-pick-snapshot-id.
        var table = await new AppendFiles(_resolver).AppendFile(File("c"))
            .Set(CherryPick.LegacyCherryPickSnapshotIdKey, s3.ToString()).CommitAsync(catalog, _id);

        var ex = await Assert.ThrowsAsync<CommitValidationException>(async () => await new CherryPick(_resolver, s3).ApplyAsync(table.Metadata));
        Assert.Contains("already picked to create ancestor", ex.Message);
    }

    [Fact]
    public async Task ASnapshotMainMayReachBehindExpiredHistory_IsRefused()
    {
        var (catalog, _) = await CreateAsync();
        var s1 = Current((await AppendAsync(catalog, File("a"))).Metadata).SnapshotId;
        var s2 = Current((await AppendAsync(catalog, File("b"))).Metadata).SnapshotId;
        var md = (await AppendAsync(catalog, File("c"))).Metadata;

        // s2 is expired while s1 is kept (by a tag, say): main no longer reaches s1, which it already holds.
        var expired = md with { Snapshots = md.Snapshots.Where(s => s.SnapshotId != s2).ToList() };
        var ex = await Assert.ThrowsAsync<CommitValidationException>(async () => await new CherryPick(_resolver, s1).ApplyAsync(expired));
        Assert.Contains("has been expired", ex.Message);
    }

    [Fact]
    public async Task AParentlessDynamicOverwrite_IsRefused_WhenMainsHistoryIsIncomplete()
    {
        var (catalog, created) = await CreateAsync(partitioned: true);
        var md = created.Metadata;
        long stagedId = Head(await new OverwriteFiles(_resolver).AddFile(File("p0-new", partition: Bucket(md, 0)))
            .Set("replace-partitions", "true").ToBranch("audit").CommitAsync(catalog, _id), "audit");
        await AppendAsync(catalog, File("p1", partition: Bucket(md, 1)));
        var s2 = Current((await AppendAsync(catalog, File("p2", partition: Bucket(md, 2)))).Metadata).SnapshotId;
        md = (await AppendAsync(catalog, File("p3", partition: Bucket(md, 3)))).Metadata;
        var expired = md with { Snapshots = md.Snapshots.Where(s => s.SnapshotId != s2).ToList() };

        // Staged before main's appends, the overwrite is refused as one main may already reach behind the gap.
        var ex = await Assert.ThrowsAsync<CommitValidationException>(async () => await new CherryPick(_resolver, stagedId).ApplyAsync(expired));
        Assert.Contains("has been expired", ex.Message);

        // Made after them, as Java's ReplacePartitions (which always records an overwrite) makes one on a branch of
        // its own (by hand: this library records an add-only overwrite as an append, and stages on main's head), it
        // cannot be an ancestor, but with no parent it is checked against the whole history, which the gap leaves
        // incomplete.
        var newer = expired with
        {
            Snapshots = expired.Snapshots.Select(s => s.SnapshotId != stagedId ? s : s with
            {
                SequenceNumber = md.LastSequenceNumber + 1,
                Summary = s.Summary.Where(e => e.Key != "operation").Append(new("operation", "overwrite")).ToDictionary(e => e.Key, e => e.Value),
            }).ToList(),
        };
        ex = await Assert.ThrowsAsync<CommitValidationException>(async () => await new CherryPick(_resolver, stagedId).ApplyAsync(newer));
        Assert.Contains("has no parent", ex.Message);
    }

    [Fact]
    public async Task AnAttemptThatLosesToARollback_AndThenFastForwards_DeletesWhatItWrote()
    {
        var (inner, _) = await CreateAsync();
        var s1 = Current((await AppendAsync(inner, File("a"))).Metadata).SnapshotId;
        var s2 = Current((await AppendAsync(inner, File("b"))).Metadata).SnapshotId;
        var s3 = Current((await AppendAsync(inner, File("c"))).Metadata).SnapshotId;
        await RollbackAsync(inner, s1);

        // The first attempt applies s3's change to s1 and writes a manifest and a list; before it commits, main is
        // rolled back to s2, s3's parent, so the retry fast-forwards instead.
        var pick = new CherryPick(_resolver, s3);
        List<string>? abandoned = null;
        var catalog = new RacingCatalog(inner)
        {
            BeforeFirstCommit = async () =>
            {
                abandoned = pick.WrittenMetadata.ToList();
                await RollbackAsync(inner, s2);
            },
        };
        var table = await pick.CommitAsync(catalog, _id);

        Assert.Equal(s3, Head(table, "main"));
        Assert.NotNull(abandoned);
        Assert.NotEmpty(abandoned!);
        Assert.All(abandoned!, path => Assert.False(System.IO.File.Exists(TestResolvers.LocalPath(path)), path));
        Assert.Equal(["a.parquet", "b.parquet", "c.parquet"], await LiveFilesAsync(table.Metadata));
        foreach (var snapshot in table.Metadata.Snapshots)
            await new TableScan(table.Metadata, _resolver).UseSnapshot(snapshot.SnapshotId).PlanFilesAsync();
    }

    [Fact]
    public async Task ARetryAfterAPartitionColumnIsPromoted_PicksFilesTypedForTheNewSchema()
    {
        var inner = TestCatalogs.FileSystem(_fs);
        await inner.CreateNamespaceAsync(_id.Namespace);
        var created = await inner.CreateTableAsync(_id, new Schema(0, [new NestedField(1, "x", IcebergType.Int, true)]),
            properties: TestCatalogs.FormatVersion(3));
        var md = (await inner.CommitTableAsync(created, new PartitionSpecUpdate(created.Metadata).AddField("x", Transform.Identity).Apply())).Metadata;
        var field = md.PartitionSpecs.Single(s => s.SpecId == md.DefaultSpecId).Fields.Single();
        DataFile At(string name, int x) => File(name, partition: new PartitionData([new PartitionValue(field.FieldId, field.Name, IcebergType.Int, x)]));
        var s1 = Current((await AppendAsync(inner, At("a", 1))).Metadata).SnapshotId;
        await AppendAsync(inner, At("b", 2));
        var s3 = Current((await AppendAsync(inner, At("c", 1))).Metadata).SnapshotId;
        await RollbackAsync(inner, s1);

        // The first attempt reads c typed int; before it commits, x is promoted to long.
        var catalog = new RacingCatalog(inner)
        {
            BeforeFirstCommit = async () =>
            {
                var t = await inner.LoadTableAsync(_id);
                await inner.CommitTableAsync(t, new SchemaUpdate(t.Metadata).UpdateColumnType("x", IcebergType.Long).Apply());
            },
        };
        var table = await new CherryPick(_resolver, s3).CommitAsync(catalog, _id);

        Assert.Equal(["a.parquet", "c.parquet"], await LiveFilesAsync(table.Metadata));
        var plan = await new TableScan(table.Metadata, _resolver).Filter(EngineeredWood.Iceberg.Expressions.Expressions.Equal("x", 1L)).PlanFilesAsync();
        Assert.All(plan.Tasks, t => Assert.Equal(IcebergType.Long, t.File.Partition!.Values.Single().Type));
        Assert.Equal(2, plan.Tasks.Count);
    }

    /// <summary>A catalog that runs <see cref="BeforeFirstCommit"/> before forwarding its first commit.</summary>
    private sealed class RacingCatalog(ICatalog inner) : ValidatingCatalog(inner, null)
    {
        public Func<Task>? BeforeFirstCommit { get; set; }

        private async Task RaceAsync()
        {
            if (BeforeFirstCommit is { } race)
            {
                BeforeFirstCommit = null;
                await race();
            }
        }

        public override async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        {
            await RaceAsync();
            return await Inner.CommitTableAsync(baseTable, newMetadata, ct);
        }

        public override async Task<Table> CommitTableAsync(
            Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
        {
            await RaceAsync();
            return await Inner.CommitTableAsync(baseTable, newMetadata, requirements, ct);
        }
    }
}
