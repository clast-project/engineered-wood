// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <see cref="RewriteFiles"/>: a <c>replace</c> snapshot, as Iceberg Java's <c>RewriteFiles</c> commits one (#1129).
/// Every commit goes through the validating catalog, so the metadata is also checked against Java's builder rules.
/// </summary>
public class RewriteFilesTests : IDisposable
{
    private const string Data = "s3://bucket/db/t/data/";
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rewrite-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public RewriteFilesTests()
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

    private static DataFile File(string name, long rows = 10, long size = 1000) => new()
    {
        FilePath = Data + name + ".parquet",
        RecordCount = rows,
        FileSizeInBytes = size,
    };

    private async Task<ValidatingFileSystemCatalog> CreateAsync(params string[] files)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        await catalog.CreateTableAsync(_id, _schema, properties: TestCatalogs.FormatVersion(2));
        if (files.Length > 0)
        {
            var append = new AppendFiles(_resolver);
            foreach (string name in files)
                append.AppendFile(File(name));
            await append.CommitAsync(catalog, _id);
        }
        return catalog;
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    /// <summary>The live data files of the current snapshot, by location.</summary>
    private async Task<Dictionary<string, ManifestEntry>> LiveDataFilesAsync(TableMetadata md)
    {
        var io = TestResolvers.Io(_fs);
        var snapshot = Current(md);
        var live = new Dictionary<string, ManifestEntry>(StringComparer.Ordinal);
        foreach (var manifest in await ManifestIO.ReadManifestListAsync(io, snapshot.ManifestList))
        {
            if (manifest.Content != ManifestContent.Data)
                continue;
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(io, md, snapshot, manifest, default))
            {
                if (entry.Status != ManifestEntryStatus.Deleted)
                    live.Add(entry.DataFile.FilePath, entry);
            }
        }
        return live;
    }

    [Fact]
    public async Task ARewrite_ReplacesFiles_InAReplaceSnapshot()
    {
        var catalog = await CreateAsync("a", "b", "c");

        var table = await new RewriteFiles(_resolver)
            .DeleteFile(File("a")).DeleteFile(File("b")).AddFile(File("ab", rows: 20, size: 1800))
            .CommitAsync(catalog, _id);

        var summary = Current(table.Metadata).Summary;
        Assert.Equal("replace", summary["operation"]);
        Assert.Equal("1", summary["added-data-files"]);
        Assert.Equal("2", summary["deleted-data-files"]);
        Assert.Equal("20", summary["added-records"]);
        Assert.Equal("20", summary["deleted-records"]);
        Assert.Equal("30", summary["total-records"]);
        var live = await LiveDataFilesAsync(table.Metadata);
        Assert.Equal([Data + "ab.parquet", Data + "c.parquet"], live.Keys.OrderBy(k => k, StringComparer.Ordinal));
    }

    [Fact]
    public async Task AFileDeletedAndAddedAgain_KeepsItsLocation_WithTheNewEntry()
    {
        var catalog = await CreateAsync("a");
        var refreshed = File("a") with
        {
            ValueCounts = new Dictionary<int, long> { [1] = 10 },
            NullValueCounts = new Dictionary<int, long> { [1] = 0 },
        };

        var table = await new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(refreshed)
            .UseSequenceNumber(7).CommitAsync(catalog, _id);

        var entry = Assert.Single(await LiveDataFilesAsync(table.Metadata)).Value;
        Assert.Equal(ManifestEntryStatus.Added, entry.Status);
        Assert.Equal(7, entry.SequenceNumber);
        Assert.Equal(10, entry.DataFile.ValueCounts![1]);
        Assert.Equal("10", Current(table.Metadata).Summary["total-records"]);
    }

    [Fact]
    public async Task ARewriteThatDeletesNothing_IsRefused_AsJavaRefusesIt()
    {
        var catalog = await CreateAsync("a");

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new RewriteFiles(_resolver).AddFile(File("b")).CommitAsync(catalog, _id));
        Assert.Contains("Files to delete cannot be empty", ex.Message);
    }

    [Fact]
    public async Task DeletingAFileTheTableDoesNotHold_IsRefused()
    {
        var catalog = await CreateAsync("a");

        await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(File("gone")).AddFile(File("b")).CommitAsync(catalog, _id));
        Assert.Single((await catalog.LoadTableAsync(_id)).Metadata.Snapshots);
    }

    private static DataFile Dv(string dataFile, long rows = 2, long offset = 4) => new()
    {
        Content = FileContent.PositionDeletes,
        FilePath = Data + "dv-" + dataFile + "-" + offset + ".puffin",
        FileFormat = FileFormat.Puffin,
        RecordCount = rows,
        FileSizeInBytes = 500,
        ReferencedDataFile = Data + dataFile + ".parquet",
        ContentOffset = offset,
        ContentSizeInBytes = 44,
    };

    private async Task<ValidatingFileSystemCatalog> CreateV3Async()
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        await catalog.CreateTableAsync(_id, _schema, properties: TestCatalogs.FormatVersion(3));
        return catalog;
    }

    /// <summary>The live delete files of the current snapshot, with their entries.</summary>
    private async Task<List<ManifestEntry>> LiveDeleteFilesAsync(TableMetadata md)
    {
        var io = TestResolvers.Io(_fs);
        var snapshot = Current(md);
        var live = new List<ManifestEntry>();
        foreach (var manifest in await ManifestIO.ReadManifestListAsync(io, snapshot.ManifestList))
        {
            if (manifest.Content != ManifestContent.Deletes)
                continue;
            live.AddRange((await ManifestIO.ReadSnapshotManifestAsync(io, md, snapshot, manifest, default))
                .Where(e => e.Status != ManifestEntryStatus.Deleted));
        }
        return live;
    }

    [Fact]
    public async Task AddedFilesOfAKind_NeedAFileOfThatKindDeleted_AsJavaRequires()
    {
        var catalog = await CreateAsync("a");
        var pos = File("pos-a") with { Content = FileContent.PositionDeletes, ReferencedDataFile = Data + "a.parquet" };
        await new RowDelta(_resolver).AddDeletes(pos).CommitAsync(catalog, _id);

        var data = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(pos).AddFile(File("b")).CommitAsync(catalog, _id));
        Assert.Contains("Data files to add must be empty because there's no data file to be rewritten", data.Message);
        var deletes = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2")).AddFile(pos with { FilePath = Data + "pos2.parquet" })
                .CommitAsync(catalog, _id));
        Assert.Contains("Delete files to add must be empty because there's no delete file to be rewritten", deletes.Message);
    }

    [Fact]
    public async Task PositionDeletes_RewrittenAsADeletionVector_LeaveOnlyTheVector()
    {
        var catalog = await CreateV3Async();
        await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);
        var pos = File("pos-a", rows: 2) with { Content = FileContent.PositionDeletes, ReferencedDataFile = Data + "a.parquet" };
        await new RowDelta(_resolver).AddDeletes(pos).CommitAsync(catalog, _id);

        var table = await new RewriteFiles(_resolver).DeleteFile(pos).AddFile(Dv("a")).CommitAsync(catalog, _id);

        var summary = Current(table.Metadata).Summary;
        Assert.Equal(("replace", "1", "1"), (summary["operation"], summary["added-dvs"], summary["removed-position-delete-files"]));
        Assert.Equal(Dv("a").FilePath, Assert.Single(await LiveDeleteFilesAsync(table.Metadata)).DataFile.FilePath);
    }

    [Fact]
    public async Task AFileListedAgainWithItsVector_KeepsItsRowIdsSequenceNumberAndVector()
    {
        // As UniForm lists a Delta file again (#1130): same location, new metrics, the row ids and data sequence number
        // it had, and its deletion vector, which would otherwise leave with the file it applies to.
        var catalog = await CreateV3Async();
        await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);
        await new RowDelta(_resolver).AddDeletes(Dv("a")).CommitAsync(catalog, _id);
        var before = await catalog.LoadTableAsync(_id);
        var listed = Assert.Single(await LiveDataFilesAsync(before.Metadata)).Value;
        Assert.Equal((1L, 0L), (listed.SequenceNumber, listed.DataFile.FirstRowId));

        var refreshed = File("a") with { FirstRowId = 0, NullValueCounts = new Dictionary<int, long> { [1] = 0 } };
        var table = await new RewriteFiles(_resolver).KeepRowIds().ValidateFromSnapshot(before.Metadata.CurrentSnapshotId!.Value)
            .DeleteFile(File("a")).AddFile(refreshed, dataSequenceNumber: 1)
            .DeleteFile(Dv("a")).AddFile(Dv("a"))
            .CommitAsync(catalog, _id);

        var entry = Assert.Single(await LiveDataFilesAsync(table.Metadata)).Value;
        Assert.Equal((ManifestEntryStatus.Added, 1L, 0L), (entry.Status, entry.SequenceNumber, entry.DataFile.FirstRowId));
        Assert.Equal(0, entry.DataFile.NullValueCounts![1]);
        var dv = Assert.Single(await LiveDeleteFilesAsync(table.Metadata));
        Assert.Equal((Dv("a").FilePath, 3L), (dv.DataFile.FilePath, dv.SequenceNumber));
        // The kept ids are below the table's next-row-id, which does not move back.
        Assert.True(table.Metadata.NextRowId >= before.Metadata.NextRowId);
    }

    [Fact]
    public async Task WithoutKeepRowIds_AFileListedAgainTakesNewRowIds()
    {
        var catalog = await CreateV3Async();
        await new AppendFiles(_resolver).AppendFile(File("a")).CommitAsync(catalog, _id);

        var table = await new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a") with { FirstRowId = 0 })
            .CommitAsync(catalog, _id);

        Assert.Equal(10, Assert.Single(await LiveDataFilesAsync(table.Metadata)).Value.DataFile.FirstRowId);
    }

    [Fact]
    public async Task KeptRowIds_MoveTheNextRowIdPastThem()
    {
        var catalog = await CreateV3Async();

        var table = await new AppendFiles(_resolver).KeepRowIds()
            .AppendFile(File("a") with { FirstRowId = 100 }).AppendFile(File("b"))
            .CommitAsync(catalog, _id);

        var live = await LiveDataFilesAsync(table.Metadata);
        Assert.Equal(100, live[Data + "a.parquet"].DataFile.FirstRowId);
        // b takes ids from its manifest, whose range starts past a's kept ids; the manifest counts a's rows too.
        Assert.Equal(110, live[Data + "b.parquet"].DataFile.FirstRowId);
        Assert.Equal(130, table.Metadata.NextRowId);
        // The snapshot's range starts at the table's next-row-id (0), as Java requires, and covers everything after.
        var snapshot = Current(table.Metadata);
        Assert.Equal((0L, 130L), (snapshot.FirstRowId!.Value, snapshot.AddedRows!.Value));
    }

    /// <summary>A refused data sequence number adds nothing: the producer goes on without the file.</summary>
    [Fact]
    public async Task ARefusedDataSequenceNumber_LeavesTheFileOut()
    {
        var catalog = await CreateAsync("a");

        var append = new AppendFiles(_resolver);
        Assert.Throws<ArgumentOutOfRangeException>(() => append.AppendFile(File("b"), -1));
        var table = await append.AppendFile(File("c")).CommitAsync(catalog, _id);

        Assert.Equal([Data + "a.parquet", Data + "c.parquet"],
            (await LiveDataFilesAsync(table.Metadata)).Keys.OrderBy(k => k, StringComparer.Ordinal));
    }

    /// <summary>Row ids are never negative: a file carrying a negative first row id is refused as it is added.</summary>
    [Fact]
    public void ANegativeFirstRowId_IsRefused()
    {
        var append = new AppendFiles(_resolver).KeepRowIds();
        var ex = Assert.Throws<ArgumentException>(() => append.AppendFile(File("a") with { FirstRowId = -5 }));
        Assert.Contains("negative", ex.Message);
    }

    /// <summary>A file added without ids never inherits ids a kept file holds in the same snapshot.</summary>
    [Fact]
    public async Task AFileWithoutIds_DoesNotInheritTheIdsAKeptFileHolds()
    {
        var catalog = await CreateV3Async();

        var table = await new AppendFiles(_resolver).KeepRowIds()
            .AppendFile(File("a") with { FirstRowId = 0 }).AppendFile(File("b"))
            .CommitAsync(catalog, _id);

        var live = await LiveDataFilesAsync(table.Metadata);
        Assert.Equal(0, live[Data + "a.parquet"].DataFile.FirstRowId);
        Assert.True(live[Data + "b.parquet"].DataFile.FirstRowId >= 10,
            $"b inherited row id {live[Data + "b.parquet"].DataFile.FirstRowId}, inside a's [0, 10)");
        Assert.True(table.Metadata.NextRowId >= live[Data + "b.parquet"].DataFile.FirstRowId + 10);
    }

    [Fact]
    public async Task KeptRowIds_AreDropped_BeforeFormatVersion3()
    {
        var catalog = await CreateAsync();

        var table = await new AppendFiles(_resolver).KeepRowIds().AppendFile(File("a") with { FirstRowId = 100 })
            .CommitAsync(catalog, _id);

        Assert.Null(Assert.Single(await LiveDataFilesAsync(table.Metadata)).Value.DataFile.FirstRowId);
        Assert.Null(table.Metadata.NextRowId);
    }

    [Fact]
    public async Task ADataSequenceNumber_AboveTheSnapshots_OrInFormatVersion1_IsRefused()
    {
        var catalog = await CreateAsync("a");
        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new AppendFiles(_resolver).AppendFile(File("b"), dataSequenceNumber: 5).UseSequenceNumber(4).CommitAsync(catalog, _id));
        Assert.Contains("data sequence number 5", ex.Message);

        var v1 = new TableIdentifier(_ns, "v1");
        await catalog.CreateTableAsync(v1, _schema, properties: TestCatalogs.FormatVersion(1));
        await Assert.ThrowsAsync<CommitValidationException>(() =>
            new AppendFiles(_resolver).AppendFile(File("b"), dataSequenceNumber: 0).CommitAsync(catalog, v1));

        // A delete file takes one too (Java's addFile(DeleteFile, long)), under the same rule.
        var eq = File("eq") with { Content = FileContent.EqualityDeletes, EqualityIds = [1] };
        await new RowDelta(_resolver).AddDeletes(eq).CommitAsync(catalog, _id);
        ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(eq).AddFile(eq with { FilePath = Data + "eq2.parquet" }, dataSequenceNumber: 9)
                .CommitAsync(catalog, _id));
        Assert.Contains("data sequence number 9", ex.Message);
        // But never 0, which conflict checks over the history do not read.
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RewriteFiles(_resolver).DeleteFile(eq).AddFile(eq with { FilePath = Data + "eq3.parquet" }, dataSequenceNumber: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new OverwriteFiles(_resolver).AddFile(File("b"), -1));
    }

    /// <summary>
    /// <c>DataSequenceNumber</c> called twice: the last value numbers every data file without one of its own, whether
    /// added before or after, as Java 1.12 keeps one value for them all. A file given its own keeps it.
    /// </summary>
    [Fact]
    public async Task DataSequenceNumber_CalledAgain_RenumbersEveryFileWithoutItsOwn()
    {
        var catalog = await CreateAsync("a", "b", "c");
        await new AppendFiles(_resolver).AppendFile(File("d")).CommitAsync(catalog, _id);

        var table = await new RewriteFiles(_resolver)
            .DeleteFile(File("a")).DeleteFile(File("b")).DeleteFile(File("c"))
            .DataSequenceNumber(2).AddFile(File("x"))
            .AddFile(File("y"), dataSequenceNumber: 2)
            .DataSequenceNumber(1).AddFile(File("z"))
            .CommitAsync(catalog, _id);

        var live = await LiveDataFilesAsync(table.Metadata);
        Assert.Equal(1, live[Data + "x.parquet"].SequenceNumber);
        Assert.Equal(2, live[Data + "y.parquet"].SequenceNumber);
        Assert.Equal(1, live[Data + "z.parquet"].SequenceNumber);
    }

    /// <summary>A rewrite that adds more records than it replaces is refused with Java's message, before it writes a
    /// manifest or manifest list.</summary>
    [Fact]
    public async Task ARewriteAddingRecords_IsRefused_AndWritesNoMetadata()
    {
        var catalog = await CreateAsync("a", "b");
        int before = Directory.EnumerateFiles(_warehouse, "*.avro", SearchOption.AllDirectories).Count();

        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => new RewriteFiles(_resolver)
            .DeleteFile(File("a")).AddFile(File("a2", rows: 11)).CommitAsync(catalog, _id));

        Assert.Equal("Invalid REPLACE operation: 11 added records > 10 replaced records", e.Message);
        Assert.Equal(before, Directory.EnumerateFiles(_warehouse, "*.avro", SearchOption.AllDirectories).Count());
    }

    [Fact]
    public async Task AnOlderDataSequenceNumber_KeepsTheDeletesThatApplyToIt()
    {
        // a at 1, an equality delete at 2, c at 3. Replacing a and c with b at data sequence number 1 leaves no data
        // file of the base at or below 2, but b is, so the delete still applies and must stay.
        var catalog = await CreateAsync("a");
        var eq = File("eq") with { Content = FileContent.EqualityDeletes, EqualityIds = [1] };
        await new RowDelta(_resolver).AddDeletes(eq).CommitAsync(catalog, _id);
        await new AppendFiles(_resolver).AppendFile(File("c")).CommitAsync(catalog, _id);

        var table = await new OverwriteFiles(_resolver).DeleteFile(File("a")).DeleteFile(File("c"))
            .AddFile(File("b", rows: 20), dataSequenceNumber: 1).CommitAsync(catalog, _id);

        var entry = Assert.Single(await LiveDataFilesAsync(table.Metadata)).Value;
        Assert.Equal(1, entry.SequenceNumber);
        Assert.Equal(eq.FilePath, Assert.Single(await LiveDeleteFilesAsync(table.Metadata)).DataFile.FilePath);
    }

    /// <summary>
    /// a at 1, an equality delete at 2, c at 3. Written again at the rewrite's sequence number (4), the delete would
    /// apply to c too, which it never did; at its own (2) it applies to a alone, as before.
    /// </summary>
    [Fact]
    public async Task AnEqualityDeleteWrittenAgain_KeepsItsDataSequenceNumber_SoItDeletesNoNewerRows()
    {
        var catalog = await CreateAsync("a");
        var eq = File("eq") with { Content = FileContent.EqualityDeletes, EqualityIds = [1] };
        await new RowDelta(_resolver).AddDeletes(eq).CommitAsync(catalog, _id);
        await new AppendFiles(_resolver).AppendFile(File("c")).CommitAsync(catalog, _id);

        var eq2 = File("eq2") with { Content = FileContent.EqualityDeletes, EqualityIds = [1] };
        var table = await new RewriteFiles(_resolver).DeleteFile(eq).AddFile(eq2, dataSequenceNumber: 2)
            .CommitAsync(catalog, _id);

        Assert.Equal(4, Current(table.Metadata).SequenceNumber);
        var delete = Assert.Single(await LiveDeleteFilesAsync(table.Metadata));
        Assert.Equal((eq2.FilePath, 2L), (delete.DataFile.FilePath, delete.SequenceNumber!.Value));
        var plan = await new TableScan(table.Metadata, _resolver).PlanFilesAsync();
        Assert.Equal([eq2.FilePath], plan.Tasks.Single(t => t.File.FilePath == Data + "a.parquet").Deletes.Select(d => d.File.FilePath));
        Assert.Empty(plan.Tasks.Single(t => t.File.FilePath == Data + "c.parquet").Deletes);
    }

    [Fact]
    public async Task ANewDeleteForAReplacedFile_FailsTheRewrite_UnlessItCameBeforeTheStart()
    {
        var catalog = await CreateAsync("a", "b");
        var delete = new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = Data + "pos-a.parquet",
            RecordCount = 1,
            FileSizeInBytes = 100,
            ReferencedDataFile = Data + "a.parquet",
        };
        long before = (await catalog.LoadTableAsync(_id)).Metadata.CurrentSnapshotId!.Value;
        await new RowDelta(_resolver).AddDeletes(delete).CommitAsync(catalog, _id);

        // Read before the delete: the rows it deletes would come back in the replacement.
        var ex = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2")).ValidateFromSnapshot(before)
                .CommitAsync(catalog, _id));
        Assert.Contains("found new delete for replaced data file", ex.Message);

        // Without a starting snapshot every delete in the history counts, as in Java.
        await Assert.ThrowsAsync<CommitValidationException>(() =>
            new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2")).CommitAsync(catalog, _id));

        // A rewrite of another file, or one that read the table after the delete, goes ahead.
        long after = (await catalog.LoadTableAsync(_id)).Metadata.CurrentSnapshotId!.Value;
        await new RewriteFiles(_resolver).DeleteFile(File("b")).AddFile(File("b2")).ValidateFromSnapshot(before)
            .CommitAsync(catalog, _id);
        var table = await new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2"))
            .ValidateFromSnapshot(after).CommitAsync(catalog, _id);
        Assert.Equal("replace", Current(table.Metadata).Summary["operation"]);
    }

    [Fact]
    public async Task AChosenSnapshotIdAndSequenceNumber_NumberTheRewrite()
    {
        var catalog = await CreateAsync("a");

        var table = await new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("b"))
            .UseSnapshotId(4242).UseSequenceNumber(9).CommitAsync(catalog, _id);

        var snapshot = Current(table.Metadata);
        Assert.Equal((4242L, 9L), (snapshot.SnapshotId, snapshot.SequenceNumber));
    }

    [Fact]
    public async Task ARetry_AppliesTheRewriteToTheNewerTable()
    {
        var catalog = await CreateAsync("a");
        var rewrite = new RewriteFiles(_resolver).DeleteFile(File("a")).AddFile(File("a2"));
        var stale = (await catalog.LoadTableAsync(_id)).Metadata;
        await rewrite.ApplyAsync(stale);

        // Another writer appends; the rewrite's retry keeps that file.
        await new AppendFiles(_resolver).AppendFile(File("c")).CommitAsync(catalog, _id);
        var table = await rewrite.CommitAsync(catalog, _id);

        var live = await LiveDataFilesAsync(table.Metadata);
        Assert.Equal([Data + "a2.parquet", Data + "c.parquet"], live.Keys.OrderBy(k => k, StringComparer.Ordinal));
    }
}
