// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Manifest;

/// <summary>
/// <para>Row lineage as the snapshot producers assign it (#1064), following the spec and Iceberg Java 1.12. A v3
/// snapshot's <c>first-row-id</c> is the table's <c>next-row-id</c>; each data manifest without a <c>first_row_id</c>
/// takes one in list order, using up an id per ADDED and EXISTING row; <c>next-row-id</c> moves past them.</para>
/// <para>A rewritten manifest gets a new <c>first_row_id</c>, so its EXISTING rows use up ids, while its entries keep
/// the ids they had. Spark 4.1.2 + Iceberg 1.12 does exactly this (the <c>rewrite_lineage</c> corpus table).</para>
/// </summary>
public class RowLineageCommitTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"iceberg-lineage-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly TestTableOps _ops;

    public RowLineageCommitTests()
    {
        Directory.CreateDirectory(_dir);
        _fs = new LocalTableFileSystem(_dir);
        _ops = new TestTableOps(TestResolvers.For(_fs));
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    private static readonly Schema IdSchema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    private static DataFile File(string name, long rows = 10) =>
        new() { FilePath = $"s3://bucket/t/data/{name}.parquet", RecordCount = rows, FileSizeInBytes = 100 };

    private static DataFile Dv(string target, long offset) => new()
    {
        Content = FileContent.PositionDeletes, FilePath = "s3://bucket/t/data/dvs.puffin", FileFormat = FileFormat.Puffin,
        RecordCount = 1, FileSizeInBytes = 200, ReferencedDataFile = File(target).FilePath,
        ContentOffset = offset, ContentSizeInBytes = 30,
    };

    private TableMetadata NewTable(int formatVersion) =>
        TableMetadata.Create(IdSchema, location: Path.Combine(_dir, "t"), formatVersion: formatVersion);

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    private async Task<List<ManifestListEntry>> ManifestsAsync(Snapshot snapshot) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), snapshot.ManifestList);

    /// <summary>Each live data file's row id, as a reader resolves it.</summary>
    private async Task<Dictionary<string, long?>> RowIdsAsync(TableMetadata md) =>
        (await _ops.ListDataFilesAsync(md)).ToDictionary(f => Path.GetFileNameWithoutExtension(f.FilePath), f => f.FirstRowId);

    /// <summary>A v3 table whose two data files (20 rows) took row ids 37 to 56, so its <c>next-row-id</c> is 57.</summary>
    private async Task<TableMetadata> V3TableWithFilesAsync() =>
        await _ops.AppendFilesAsync(NewTable(3) with { NextRowId = 37 }, [File("a"), File("b")]);

    [Fact]
    public async Task AnAppend_TakesIdsFromTheTablesNextRowId()
    {
        var md = await V3TableWithFilesAsync();

        Assert.Equal(57, md.NextRowId);
        var snapshot = Current(md);
        Assert.Equal(37, snapshot.FirstRowId);
        Assert.Equal(20, snapshot.AddedRows);
        Assert.Equal(37, Assert.Single(await ManifestsAsync(snapshot)).FirstRowId);
        Assert.Equal(new Dictionary<string, long?> { ["a"] = 37, ["b"] = 47 }, await RowIdsAsync(md));

        // The manifest list's header carries the snapshot's first row id, as Java's v3 writer does.
        var decoded = ManifestCodec.DecodeManifestList(
            System.IO.File.ReadAllBytes(TestResolvers.LocalPath(snapshot.ManifestList)), snapshot.ManifestList);
        Assert.Equal("37", Encoding.UTF8.GetString(decoded.Metadata["first-row-id"]));

        // The new manifest's ADDED entries carry no row id: they inherit it from the list.
        var manifest = Assert.Single(await ManifestsAsync(snapshot));
        Assert.All(await ManifestIO.ReadManifestAsync(TestResolvers.Io(_fs), manifest.ManifestPath), e => Assert.Null(e.DataFile.FirstRowId));
    }

    [Fact]
    public async Task AppendsKeepEarlierManifestsRanges_AndPutTheNewManifestFirst()
    {
        var md = await V3TableWithFilesAsync();
        md = await _ops.AppendFilesAsync(md, [File("c", 5)]);

        var snapshot = Current(md);
        Assert.Equal((57, 5), (snapshot.FirstRowId, snapshot.AddedRows));
        Assert.Equal([57L, 37L], (await ManifestsAsync(snapshot)).Select(m => m.FirstRowId!.Value));
        Assert.Equal(62, md.NextRowId);
        Assert.Equal(new Dictionary<string, long?> { ["a"] = 37, ["b"] = 47, ["c"] = 57 }, await RowIdsAsync(md));
    }

    /// <summary>A file record read from another table carries that table's row ids; appended here, it takes new ones.
    /// (Spark interop: appending Spark's stage-table files to its target collided before this.)</summary>
    [Fact]
    public async Task AnAppendedFile_TakesNewRowIds_WhateverItCarries()
    {
        var md = await _ops.AppendFilesAsync(await V3TableWithFilesAsync(), [File("c") with { FirstRowId = 0 }]);

        Assert.Equal((57, 10), (Current(md).FirstRowId, Current(md).AddedRows));
        Assert.Equal(57, (await RowIdsAsync(md))["c"]);
    }

    [Fact]
    public async Task AddingDeleteFiles_TakesNoRowIds()
    {
        var md = await _ops.AppendDeleteFilesAsync(await V3TableWithFilesAsync(), [Dv("a", 4)]);

        Assert.Equal(57, md.NextRowId);
        Assert.Equal((57, 0), (Current(md).FirstRowId, Current(md).AddedRows));
        Assert.All((await ManifestsAsync(Current(md))).Where(m => m.Content == ManifestContent.Deletes), m => Assert.Null(m.FirstRowId));
    }

    /// <summary>
    /// Spark 4.1.2 + Iceberg 1.12, deleting one file of a two-file manifest: the rewritten manifest took a new
    /// first_row_id, its EXISTING rows used up ids (added-rows 3 for a DELETE), and the entries kept explicit ids.
    /// </summary>
    [Fact]
    public async Task ARewrittenManifest_GetsANewRange_WhileItsEntriesKeepTheirIds()
    {
        var md = await _ops.OverwriteFilesAsync(await V3TableWithFilesAsync(), [File("a")], []);

        var snapshot = Current(md);
        Assert.Equal("delete", snapshot.Summary["operation"]);
        Assert.Equal((57, 10), (snapshot.FirstRowId, snapshot.AddedRows));
        Assert.Equal(67, md.NextRowId);
        var rewritten = Assert.Single(await ManifestsAsync(snapshot));
        Assert.Equal(57, rewritten.FirstRowId);

        var entries = await ManifestIO.ReadManifestAsync(TestResolvers.Io(_fs), rewritten.ManifestPath);
        Assert.Equal(47, entries.Single(e => e.Status == ManifestEntryStatus.Existing).DataFile.FirstRowId);
        Assert.Equal(37, entries.Single(e => e.Status == ManifestEntryStatus.Deleted).DataFile.FirstRowId);
        Assert.Equal(new Dictionary<string, long?> { ["b"] = 47 }, await RowIdsAsync(md));
    }

    [Fact]
    public async Task RemovingEveryFileOfAManifest_TakesNoRowIds()
    {
        var md = await _ops.OverwriteFilesAsync(await V3TableWithFilesAsync(), [File("a"), File("b")], []);

        Assert.Equal(57, md.NextRowId);
        Assert.Equal((57, 0), (Current(md).FirstRowId, Current(md).AddedRows));
    }

    [Fact]
    public async Task AnOverwrite_AssignsTheNewManifestFirst_ThenTheRewrittenOne()
    {
        var md = await _ops.OverwriteFilesAsync(await V3TableWithFilesAsync(), [File("a")], [File("c", 4)]);

        var snapshot = Current(md);
        Assert.Equal("overwrite", snapshot.Summary["operation"]);
        Assert.Equal((57, 14), (snapshot.FirstRowId, snapshot.AddedRows));
        Assert.Equal([57L, 61L], (await ManifestsAsync(snapshot)).Select(m => m.FirstRowId!.Value));
        Assert.Equal(new Dictionary<string, long?> { ["b"] = 47, ["c"] = 57 }, await RowIdsAsync(md));
    }

    /// <summary>
    /// "Snapshots that are created after upgrading to v3 must ... assign row IDs to existing and added files": the first
    /// commit after an upgrade gives every carried-over data manifest a range, in list order, after the new one.
    /// </summary>
    [Fact]
    public async Task TheFirstCommitAfterAnUpgrade_AssignsIdsToEveryCarriedManifest()
    {
        var v2 = await _ops.AppendFilesAsync(NewTable(2), [File("a"), File("b")]);
        v2 = await _ops.AppendFilesAsync(v2, [File("c", 7)]);
        var upgraded = v2 with { FormatVersion = 3, NextRowId = 0 };

        var md = await _ops.AppendFilesAsync(upgraded, [File("d", 3)]);

        var snapshot = Current(md);
        Assert.Equal((0, 30), (snapshot.FirstRowId, snapshot.AddedRows));
        Assert.Equal(30, md.NextRowId);
        // New manifest (d), then the base list in order: c's manifest (newest first), then a and b's.
        Assert.Equal([0L, 3L, 10L], (await ManifestsAsync(snapshot)).Select(m => m.FirstRowId!.Value));
        Assert.Equal(new Dictionary<string, long?> { ["a"] = 10, ["b"] = 20, ["c"] = 3, ["d"] = 0 }, await RowIdsAsync(md));

        // The next commit assigns nothing more to them.
        var next = await _ops.AppendDeleteFilesAsync(md, [Dv("a", 4)]);
        Assert.Equal((30, 0), (Current(next).FirstRowId, Current(next).AddedRows));
    }

    /// <summary>
    /// A manifest written before the upgrade and rewritten by the first commit after it: its surviving entries have no
    /// row id to keep, so they are written without one, and inherit from the rewritten manifest's new range. Iceberg
    /// Java 1.12 does the same: <c>ManifestFilterManager</c> copies each entry through <c>ManifestWriter.existing</c>,
    /// and <c>ManifestReader</c> gives an id to every live entry without one (Copilot on #1072).
    /// </summary>
    [Fact]
    public async Task AManifestRewrittenByTheFirstCommitAfterAnUpgrade_GivesItsRowsIdsFromItsNewRange()
    {
        var v2 = await _ops.AppendFilesAsync(NewTable(2), [File("a"), File("b")]);
        v2 = await _ops.AppendFilesAsync(v2, [File("c", 7)]);

        var md = await _ops.OverwriteFilesAsync(v2 with { FormatVersion = 3, NextRowId = 0 }, [File("a")], []);

        Assert.Equal((0, 17), (Current(md).FirstRowId, Current(md).AddedRows));
        var manifests = await ManifestsAsync(Current(md));
        Assert.Equal([0L, 7L], manifests.Select(m => m.FirstRowId!.Value));
        var entries = await ManifestIO.ReadManifestAsync(TestResolvers.Io(_fs), manifests[1].ManifestPath);
        Assert.Null(entries.Single(e => e.Status == ManifestEntryStatus.Existing).DataFile.FirstRowId);
        Assert.Equal(new Dictionary<string, long?> { ["b"] = 7, ["c"] = 0 }, await RowIdsAsync(md));

        // The ids hold from then on.
        var next = await _ops.AppendFilesAsync(md, [File("d", 3)]);
        Assert.Equal(new Dictionary<string, long?> { ["b"] = 7, ["c"] = 0, ["d"] = 17 }, await RowIdsAsync(next));
    }

    [Fact]
    public async Task ARowlessCommitAfterAnUpgrade_StillAssignsIdsToCarriedRows()
    {
        var v2 = await _ops.AppendFilesAsync(NewTable(2), [File("a"), File("b")]);
        var md = await _ops.AppendDeleteFilesAsync(v2 with { FormatVersion = 3, NextRowId = 0 }, [Dv("a", 4)]);

        Assert.Equal((0, 20), (Current(md).FirstRowId, Current(md).AddedRows));
        Assert.Equal(20, md.NextRowId);
        Assert.Equal(new Dictionary<string, long?> { ["a"] = 0, ["b"] = 10 }, await RowIdsAsync(md));
    }

    /// <summary>
    /// A v1 manifest list may leave its counts out; a v2 or v3 list requires them, and a v3 commit sizes each range by
    /// them. A commit after an upgrade counts the manifest's own entries, as Iceberg Java's <c>addMetadata</c> does
    /// (Copilot on #1072).
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AV1ManifestListWithoutCounts_IsCountedAfterAnUpgrade(int upgradeTo)
    {
        var v1 = await _ops.AppendFilesAsync(NewTable(1), [File("a"), File("b", 5)]);
        var io = TestResolvers.Io(_fs);
        var snapshot = Current(v1);
        var counted = await ManifestsAsync(snapshot);
        var uncounted = counted.Select(m => m with
        {
            AddedDataFilesCount = null, ExistingDataFilesCount = null, DeletedDataFilesCount = null,
            AddedRowsCount = null, ExistingRowsCount = null, DeletedRowsCount = null,
        }).ToList();
        string list = snapshot.ManifestList.Replace(".avro", "-uncounted.avro");
        await ManifestIO.WriteManifestListAsync(io, list, uncounted, new ManifestListWriteOptions { FormatVersion = 1 });
        Assert.All(await ManifestIO.ReadManifestListAsync(io, list), m => Assert.Null(m.AddedRowsCount));
        v1 = v1 with { Snapshots = [snapshot with { ManifestList = list }] };

        var upgraded = v1 with { FormatVersion = upgradeTo, NextRowId = upgradeTo >= 3 ? 0 : null };
        var md = await _ops.AppendFilesAsync(upgraded, [File("c", 3)]);

        var carried = (await ManifestsAsync(Current(md))).Single(m => m.ManifestPath == counted[0].ManifestPath);
        Assert.Equal((2, 0, 0, 15L, 0L, 0L), (carried.AddedDataFilesCount, carried.ExistingDataFilesCount, carried.DeletedDataFilesCount,
            carried.AddedRowsCount, carried.ExistingRowsCount, carried.DeletedRowsCount));
        if (upgradeTo >= 3)
        {
            Assert.Equal((0, 18), (Current(md).FirstRowId, Current(md).AddedRows));
            Assert.Equal(new Dictionary<string, long?> { ["a"] = 3, ["b"] = 13, ["c"] = 0 }, await RowIdsAsync(md));
        }
    }

    [Fact]
    public async Task ACommitToABranch_AdvancesTheTablesNextRowId()
    {
        var md = await V3TableWithFilesAsync();
        var main = Current(md);

        md = await _ops.ApplyAsync(new AppendFiles(_ops.Resolver).AppendFile(File("c", 5)).ToBranch("audit"), md);

        Assert.Equal(main.SnapshotId, md.CurrentSnapshotId);
        var branchHead = md.Snapshots.Single(s => s.SnapshotId == md.Refs["audit"].SnapshotId);
        Assert.Equal(main.SnapshotId, branchHead.ParentSnapshotId);
        Assert.Equal((57, 5), (branchHead.FirstRowId, branchHead.AddedRows));
        Assert.Equal(62, md.NextRowId);
        Assert.DoesNotContain(md.SnapshotLog, l => l.SnapshotId == branchHead.SnapshotId);

        // main then takes ids after the branch's.
        md = await _ops.AppendFilesAsync(md, [File("d", 1)]);
        Assert.Equal((62, 1), (Current(md).FirstRowId, Current(md).AddedRows));
        Assert.Equal(main.SnapshotId, Current(md).ParentSnapshotId);
    }

    [Fact]
    public async Task CommittingToATag_IsRefused()
    {
        var md = await V3TableWithFilesAsync();
        md = SnapshotRefs.SetTag(md, "v1", md.CurrentSnapshotId!.Value);

        var e = await Assert.ThrowsAsync<ArgumentException>(
            async () => await new AppendFiles(_ops.Resolver).AppendFile(File("c")).ToBranch("v1").ApplyAsync(md));
        Assert.Contains("tag", e.Message);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task CommitsBeforeV3_CarryNoLineage_AndNoV3ManifestFields(int formatVersion)
    {
        var md = await _ops.AppendFilesAsync(NewTable(formatVersion), [File("a"), File("b")]);
        md = await _ops.OverwriteFilesAsync(md, [File("a")], [File("c")]);

        Assert.Null(md.NextRowId);
        Assert.All(md.Snapshots, s => Assert.Null(s.FirstRowId));
        Assert.All(md.Snapshots, s => Assert.Null(s.AddedRows));

        // The manifest list and manifests use the table's own schema: no first_row_id field at all (iceberg-rust
        // #3399 wrote v3-only fields into v2 manifests).
        foreach (var snapshot in md.Snapshots)
        {
            var listBytes = System.IO.File.ReadAllBytes(TestResolvers.LocalPath(snapshot.ManifestList));
            var list = ManifestCodec.DecodeManifestList(listBytes, snapshot.ManifestList);
            Assert.DoesNotContain("first_row_id", Encoding.UTF8.GetString(list.Metadata["avro.schema"]));
            Assert.False(list.Metadata.ContainsKey("first-row-id"));
            foreach (var manifest in list.Entries)
            {
                var bytes = System.IO.File.ReadAllBytes(TestResolvers.LocalPath(manifest.ManifestPath));
                var decoded = ManifestCodec.DecodeManifest(bytes, manifest.ManifestPath, null);
                Assert.DoesNotContain("first_row_id", Encoding.UTF8.GetString(decoded.Metadata["avro.schema"]));
                Assert.Equal(formatVersion.ToString(), Encoding.UTF8.GetString(decoded.Metadata["format-version"]));
            }
        }
    }

    [Fact]
    public async Task AV3TableWithoutANextRowId_IsRefused()
    {
        var md = (await V3TableWithFilesAsync()) with { NextRowId = null };
        await Assert.ThrowsAsync<InvalidDataException>(
            async () => await _ops.OverwriteFilesAsync(md, [File("a")], []));
    }
}
