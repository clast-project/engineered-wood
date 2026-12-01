// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using Xunit.Sdk;

namespace EngineeredWood.Iceberg.Tests.Lineage;

/// <summary>
/// The validator catches each kind of broken lineage: every test forges one breakage into an otherwise valid
/// commit, and expects the matching complaint.
/// </summary>
public class LineageValidatorTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"iceberg-validator-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TestTableOps _ops;

    public LineageValidatorTests()
    {
        Directory.CreateDirectory(_dir);
        _fs = new LocalTableFileSystem(_dir);
        _resolver = TestResolvers.For(_fs);
        _ops = new TestTableOps(_resolver);
    }

    public void Dispose()
    {
        if (Directory.Exists(_dir))
            Directory.Delete(_dir, recursive: true);
    }

    private static readonly Schema IdSchema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    private static DataFile File(string name, long rows = 10) =>
        new() { FilePath = $"s3://bucket/t/data/{name}.parquet", RecordCount = rows, FileSizeInBytes = 100 };

    private TableMetadata NewTable(int formatVersion = 3) =>
        TableMetadata.Create(IdSchema, location: Path.Combine(_dir, "t"), formatVersion: formatVersion);

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    private static TableMetadata WithCurrent(TableMetadata md, Func<Snapshot, Snapshot> change)
    {
        var current = Current(md);
        return md with { Snapshots = [.. md.Snapshots.Where(s => s != current), change(current)] };
    }

    /// <summary><paramref name="md"/> with its current snapshot's manifest list rewritten by <paramref name="change"/>.</summary>
    private async Task<TableMetadata> WithManifestsAsync(TableMetadata md, Func<List<ManifestListEntry>, List<ManifestListEntry>> change)
    {
        var current = Current(md);
        var io = TestResolvers.Io(_fs);
        var manifests = change(await ManifestIO.ReadManifestListAsync(io, current.ManifestList));
        var path = current.ManifestList.Replace(".avro", "-forged.avro");
        await ManifestIO.WriteManifestListAsync(io, path, manifests, new ManifestListWriteOptions { FormatVersion = md.FormatVersion });
        return WithCurrent(md, s => s with { ManifestList = path });
    }

    private async Task AssertBrokenAsync(TableMetadata before, TableMetadata after, string complaint)
    {
        var e = await Assert.ThrowsAsync<XunitException>(() => LineageValidator.ValidateAsync(_resolver, before, after));
        Assert.Contains(complaint, e.Message);
    }

    [Fact]
    public async Task AValidCommitPasses()
    {
        var base1 = await _ops.AppendFilesAsync(NewTable(), [File("a"), File("b")]);
        var md = await _ops.OverwriteFilesAsync(base1, [File("a")], [File("c")]);
        await LineageValidator.ValidateAsync(_resolver, base1, md);
    }

    [Fact]
    public async Task NextRowIdGoingBack_IsCaught()
    {
        var md = await _ops.AppendFilesAsync(NewTable(), [File("a")]);
        await AssertBrokenAsync(md, md with { NextRowId = 5 }, "next-row-id decreased from 10 to 5");
    }

    [Fact]
    public async Task ASnapshotNotStartingAtNextRowId_IsCaught()
    {
        var before = await _ops.AppendFilesAsync(NewTable(), [File("a")]);
        var after = await new AppendFiles(_resolver).AppendFile(File("b")).ApplyAsync(before);
        await AssertBrokenAsync(before, WithCurrent(after, s => s with { FirstRowId = 11 }), "first-row-id 11, expected the table's next-row-id 10");
    }

    [Fact]
    public async Task NextRowIdNotAdvancedByAddedRows_IsCaught()
    {
        var before = NewTable();
        var after = await new AppendFiles(_resolver).AppendFile(File("a")).ApplyAsync(before);
        await AssertBrokenAsync(before, after with { NextRowId = 9 }, "next-row-id is 9, but the new snapshots end at 10");
    }

    [Fact]
    public async Task LineageInAV2Snapshot_IsCaught()
    {
        var before = NewTable(2);
        var after = await new AppendFiles(_resolver).AppendFile(File("a")).ApplyAsync(before);
        await AssertBrokenAsync(before, WithCurrent(after, s => s with { FirstRowId = 0, AddedRows = 10 }), "has first-row-id/added-rows");
        // A v2 table cannot hold a next-row-id at all: TableMetadata reads it as null below v3, as Java's parser does.
        Assert.Null((after with { NextRowId = 10 }).NextRowId);
    }

    [Fact]
    public async Task AV3DataManifestWithoutFirstRowId_IsCaught()
    {
        var before = NewTable();
        var after = await new AppendFiles(_resolver).AppendFile(File("a")).ApplyAsync(before);
        after = await WithManifestsAsync(after, list => list.Select(m => m with { FirstRowId = null }).ToList());
        await AssertBrokenAsync(before, after, "has no first_row_id");
        await AssertBrokenAsync(before, after, "resolves no row id");
    }

    [Fact]
    public async Task OverlappingRowIds_AreCaught()
    {
        var before = await _ops.AppendFilesAsync(NewTable(), [File("a")]);
        var after = await new AppendFiles(_resolver).AppendFile(File("b")).ApplyAsync(before);
        // The new manifest reuses ids the earlier one holds.
        after = await WithManifestsAsync(after, list => list.Select(m => m.AddedSnapshotId == after.CurrentSnapshotId ? m with { FirstRowId = 5 } : m).ToList());
        await AssertBrokenAsync(before, after, "overlap");
    }

    [Fact]
    public async Task AManifestRangeOutsideItsSnapshot_IsCaught()
    {
        var before = NewTable();
        var after = await new AppendFiles(_resolver).AppendFile(File("a")).ApplyAsync(before);
        after = await WithManifestsAsync(after, list => list.Select(m => m with { FirstRowId = 3 }).ToList());
        await AssertBrokenAsync(before, after, "is outside the snapshot's [0, 10)");
    }

    /// <summary>A new range below the snapshot's first-row-id reuses retired ids: replacing the only live file leaves no
    /// live file to overlap, so only the range check can see it (Copilot on #1072).</summary>
    [Fact]
    public async Task ARangeReusingRetiredRowIds_IsCaught()
    {
        var before = await _ops.AppendFilesAsync(NewTable(), [File("a")]);
        var after = await new OverwriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("b")).ApplyAsync(before);
        after = await WithManifestsAsync(after, list =>
            list.Select(m => m.AddedSnapshotId == after.CurrentSnapshotId && m.AddedDataFilesCount > 0 ? m with { FirstRowId = 0 } : m).ToList());
        await AssertBrokenAsync(before, after, "range [0, 10) is outside the snapshot's [10, 20)");
    }

    [Fact]
    public async Task ACarriedManifestChangingItsFirstRowId_IsCaught()
    {
        var before = await _ops.AppendFilesAsync(NewTable(), [File("a")]);
        var after = await new AppendFiles(_resolver).AppendFile(File("b")).ApplyAsync(before);
        after = await WithManifestsAsync(after, list =>
            list.Select(m => m.AddedSnapshotId != after.CurrentSnapshotId ? m with { FirstRowId = 30 } : m).ToList());
        await AssertBrokenAsync(before, after, "changed its first_row_id from 0 to 30");
    }

    [Fact]
    public async Task ACarriedOverFileChangingItsRowId_IsCaught()
    {
        var before = await _ops.AppendFilesAsync(NewTable(), [File("a")]);
        var after = await new AppendFiles(_resolver).AppendFile(File("b")).ApplyAsync(before);
        // The carried manifest (a's) is renumbered: a's rows would get new _row_ids.
        after = await WithManifestsAsync(after, list =>
            list.Select(m => m.AddedSnapshotId != after.CurrentSnapshotId ? m with { FirstRowId = 20 } : m).ToList());
        await AssertBrokenAsync(before, after, "changed row id from 0 to 20");
    }

    [Fact]
    public async Task TheTestCatalogs_RefuseABrokenCommit_AndWriteNothing()
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        await catalog.CreateTableAsync(id, IdSchema, properties: TestCatalogs.FormatVersion(3));
        var table = await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, id);

        await Assert.ThrowsAsync<XunitException>(() => catalog.CommitTableAsync(table, table.Metadata with { NextRowId = 3 }));
        Assert.Equal(10, (await catalog.LoadTableAsync(id)).Metadata.NextRowId);
    }

    [Fact]
    public async Task AFormatVersionGoingDown_IsCaught()
    {
        var v2 = NewTable(2);
        await AssertBrokenAsync(v2.UpgradeFormatVersion(3), v2, "format-version went down from 3 to 2");
        await LineageValidator.ValidateAsync(_resolver, v2, v2.UpgradeFormatVersion(3));
    }

    [Fact]
    public async Task ACommitStoringAReservedProperty_IsCaught()
    {
        var md = NewTable(2);
        var stored = md.Properties.ToDictionary(p => p.Key, p => p.Value);
        stored["format-version"] = "2";
        await AssertBrokenAsync(md, md with { Properties = stored }, "stores the reserved property 'format-version'");
        await AssertBrokenAsync(md, md with { Properties = new Dictionary<string, string> { ["uuid"] = "u" } },
            "stores the reserved property 'uuid'");
    }

    [Fact]
    public async Task AManifestOfTheWrongFormatVersion_IsCaught()
    {
        // A v3 manifest committed into a v2 table: iceberg-rust #3399's mistake, the other way round.
        var v3 = NewTable(3);
        var after = await new AppendFiles(_resolver).AppendFile(File("a")).ApplyAsync(v3);
        var asV2 = WithCurrent(after with { FormatVersion = 2, NextRowId = null }, s => s with { FirstRowId = null, AddedRows = null });
        await AssertBrokenAsync(v3 with { FormatVersion = 2, NextRowId = null }, asV2, "is format-version 3 in a v2 table");
    }
}
