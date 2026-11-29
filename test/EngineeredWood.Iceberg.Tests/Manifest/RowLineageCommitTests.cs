// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.IO.Local;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Manifest;

/// <summary>
/// <para>Row lineage is mandatory in v3, and EW does not assign it yet (#955). So a commit that adds rows to a v3
/// table is refused before it writes anything (#1034). A commit that adds no rows needs no row ids: it carries the
/// <c>first-row-id</c> and <c>added-rows</c> every v3 snapshot must have, and leaves <c>next-row-id</c> where it
/// was.</para>
/// </summary>
public class RowLineageCommitTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"iceberg-lineage-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly TableOperations _ops;

    public RowLineageCommitTests()
    {
        Directory.CreateDirectory(_dir);
        _fs = new LocalTableFileSystem(_dir);
        _ops = new TableOperations(TestResolvers.For(_fs));
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    private static readonly Schema IdSchema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    private static DataFile File(string name) =>
        new() { FilePath = $"s3://bucket/t/data/{name}.parquet", RecordCount = 10, FileSizeInBytes = 100 };

    private static DataFile Dv(string target, long offset) => new()
    {
        Content = FileContent.PositionDeletes, FilePath = "s3://bucket/t/data/dvs.puffin", FileFormat = FileFormat.Puffin,
        RecordCount = 1, FileSizeInBytes = 200, ReferencedDataFile = File(target).FilePath,
        ContentOffset = offset, ContentSizeInBytes = 30,
    };

    private TableMetadata NewTable(int formatVersion) =>
        TableMetadata.Create(IdSchema, location: Path.Combine(_dir, "t"), formatVersion: formatVersion);

    private List<string> FilesUnder(string dir) =>
        Directory.Exists(dir) ? Directory.GetFiles(dir, "*", SearchOption.AllDirectories).OrderBy(p => p).ToList() : [];

    /// <summary>A v3 table whose two data files (20 rows) took row ids 37 to 56, so its <c>next-row-id</c> is 57.</summary>
    private async Task<TableMetadata> V3TableWithFilesAsync() =>
        await V3TestWriter.AppendAsync(TestResolvers.For(_fs), NewTable(3) with { NextRowId = 37 }, [File("a"), File("b")]);

    [Fact]
    public async Task AppendingDataToAV3Table_IsRefused_AndWritesNothing()
    {
        var md = NewTable(3);
        var e = await Assert.ThrowsAsync<UnsupportedTableFeatureException>(
            async () => await _ops.AppendFilesAsync(md, [File("a")]));
        Assert.Contains("#955", e.Message);
        Assert.Empty(FilesUnder(Path.Combine(_dir, "t")));
    }

    [Fact]
    public async Task OverwriteAddingDataToAV3Table_IsRefused_AndWritesNothing()
    {
        var md = await V3TableWithFilesAsync();
        var before = FilesUnder(Path.Combine(_dir, "t"));

        await Assert.ThrowsAsync<UnsupportedTableFeatureException>(
            async () => await _ops.OverwriteFilesAsync(md, [File("a")], [File("c")]));
        await Assert.ThrowsAsync<UnsupportedTableFeatureException>(
            async () => await _ops.OverwriteFilesAsync(md, [], [File("c")]));
        Assert.Equal(before, FilesUnder(Path.Combine(_dir, "t")));
    }

    [Fact]
    public async Task AppendingDeleteFilesToAV3Table_RecordsLineageWithoutConsumingRowIds()
    {
        var md = await _ops.AppendDeleteFilesAsync(await V3TableWithFilesAsync(), [Dv("a", 4)]);
        AssertRowlessV3Snapshot(md);
    }

    [Fact]
    public async Task RemovingFilesFromAV3Table_RecordsLineageWithoutConsumingRowIds()
    {
        var md = await _ops.OverwriteFilesAsync(await V3TableWithFilesAsync(), [File("a")], []);
        AssertRowlessV3Snapshot(md);
    }

    private static void AssertRowlessV3Snapshot(TableMetadata md)
    {
        Assert.Equal(57, md.NextRowId);
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        Assert.Equal(57, snapshot.FirstRowId);
        Assert.Equal(0, snapshot.AddedRows);

        // The manifest list's header carries the snapshot's first row id, as Java's v3 writer does.
        byte[] list = System.IO.File.ReadAllBytes(TestResolvers.LocalPath(snapshot.ManifestList));
        var decoded = ManifestCodec.DecodeManifestList(list, snapshot.ManifestList);
        Assert.Equal("57", Encoding.UTF8.GetString(decoded.Metadata["first-row-id"]));
    }

    /// <summary>
    /// A table upgraded from v2 holds data manifests without a <c>first_row_id</c>. The first commit after the upgrade
    /// must assign row ids to their rows, which EW cannot do yet, so even a commit that adds no rows is refused, before
    /// it writes anything. A manifest whose files are all being removed keeps no rows, so it needs no ids.
    /// </summary>
    [Fact]
    public async Task RowlessCommitsToAnUpgradedTable_AreRefused_UntilEveryLiveRowHasARowId()
    {
        var v2 = await _ops.AppendFilesAsync(NewTable(2), [File("a"), File("b")]);
        var upgraded = v2 with { FormatVersion = 3, NextRowId = 0 };
        var before = FilesUnder(Path.Combine(_dir, "t"));

        var e = await Assert.ThrowsAsync<UnsupportedTableFeatureException>(
            async () => await _ops.AppendDeleteFilesAsync(upgraded, [Dv("a", 4)]));
        Assert.Contains("#955", e.Message);
        await Assert.ThrowsAsync<UnsupportedTableFeatureException>(
            async () => await _ops.OverwriteFilesAsync(upgraded, [File("a")], []));
        Assert.Equal(before, FilesUnder(Path.Combine(_dir, "t")));

        var emptied = await _ops.OverwriteFilesAsync(upgraded, [File("a"), File("b")], []);
        Assert.Equal(0, emptied.NextRowId);
        Assert.Equal(0, emptied.Snapshots.Single(s => s.SnapshotId == emptied.CurrentSnapshotId).FirstRowId);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task CommitsBeforeV3_CarryNoLineage(int formatVersion)
    {
        var md = await _ops.AppendFilesAsync(NewTable(formatVersion), [File("a"), File("b")]);
        md = await _ops.OverwriteFilesAsync(md, [File("a")], [File("c")]);

        Assert.Null(md.NextRowId);
        Assert.All(md.Snapshots, s => Assert.Null(s.FirstRowId));
        Assert.All(md.Snapshots, s => Assert.Null(s.AddedRows));
    }

    [Fact]
    public async Task AV3TableWithoutANextRowId_IsRefused()
    {
        var md = (await V3TableWithFilesAsync()) with { NextRowId = null };
        await Assert.ThrowsAsync<InvalidDataException>(
            async () => await _ops.OverwriteFilesAsync(md, [File("a")], []));
    }
}
