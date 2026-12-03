// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para>Each of <see cref="RowDelta"/>'s conflict checks (#1105) against a rival that commits just before the change's
/// first commit: that commit loses the race and is retried, and the retry finds the rival's commit and fails the
/// check, which is final; or, where nothing conflicts, commits. The table is <see cref="ConflictMatrixTests"/>'s: f1 and
/// f2 in p=1, f3 in p=2, at snapshot s0. The change's own deletes are named dvx-*/posx-*, a rival's dv-*/pos-*.</para>
/// </summary>
public class RowDeltaRetryTests : IDisposable
{
    private const string F1Path = "s3://bucket/db/t/data/f1.parquet";
    private const string F3Path = "s3://bucket/db/t/data/f3.parquet";

    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-rowdelta-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;

    public RowDeltaRetryTests()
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

    private async Task<(ValidatingFileSystemCatalog Catalog, long S0)> CreateAsync(int formatVersion = 3)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        await catalog.CreateTableAsync(_id, TableSchema, Spec, properties: TestCatalogs.FormatVersion(formatVersion));
        var table = await new AppendFiles(_resolver).AppendFile(F1).AppendFile(F2).AppendFile(F3).CommitAsync(catalog, _id);
        return (catalog, table.Metadata.CurrentSnapshotId!.Value);
    }

    /// <summary>Commits <paramref name="change"/> through a catalog where <paramref name="rival"/> commits first.</summary>
    private async Task<(Table? Table, Exception? Error, int Attempts)> CommitRacingAsync(
        ICatalog catalog, SnapshotProducer change, Func<ICatalog, Task> rival)
    {
        var racing = new SnapshotProducerTests.RacingCatalog(catalog, rival);
        int attempts = 0;
        try
        {
            var table = await racing.CommitWithRetryAsync(_id, (md, ct) =>
            {
                attempts++;
                return change.ApplyAsync(md, ct);
            }, Retry);
            return (table, null, attempts);
        }
        catch (Exception e)
        {
            return (null, e, attempts);
        }
    }

    /// <summary>Requires the retry to have failed <paramref name="change"/>'s check with a message starting
    /// <paramref name="prefix"/>, leaving the rival's commit the table's current snapshot.</summary>
    private async Task AssertRefusedOnRetryAsync(
        ICatalog catalog, SnapshotProducer change, Func<ICatalog, Task> rival, string prefix)
    {
        long before = (await catalog.LoadTableAsync(_id)).Metadata.CurrentSnapshotId!.Value;
        var (_, error, attempts) = await CommitRacingAsync(catalog, change, rival);
        var conflict = Assert.IsType<CommitValidationException>(error);
        Assert.StartsWith(prefix, conflict.Message);
        Assert.Equal(2, attempts);
        var after = (await catalog.LoadTableAsync(_id)).Metadata;
        Assert.NotEqual(before, after.CurrentSnapshotId);
        Assert.DoesNotContain(after.Snapshots, s => s.SnapshotId == change.SnapshotId);
    }

    private async Task<Table> AssertCommitsOnRetryAsync(ICatalog catalog, SnapshotProducer change, Func<ICatalog, Task> rival)
    {
        var (table, error, attempts) = await CommitRacingAsync(catalog, change, rival);
        Assert.Null(error);
        Assert.Equal(2, attempts);
        Assert.Equal(change.SnapshotId, table!.Metadata.CurrentSnapshotId);
        return table;
    }

    private async Task<List<string>> LiveDeletesAsync(ICatalog catalog)
    {
        var table = await catalog.LoadTableAsync(_id);
        return (await new TestTableOps(_resolver).ListDeleteFilesAsync(table.Metadata))
            .Select(f => Path.GetFileName(f.FilePath)).OrderBy(n => n, StringComparer.Ordinal).ToList();
    }

    private Func<ICatalog, Task> Rival(Func<SnapshotProducer> change) =>
        inner => change() switch
        {
            AppendFiles a => a.CommitAsync(inner, _id),
            DeleteFiles d => d.CommitAsync(inner, _id),
            OverwriteFiles o => o.CommitAsync(inner, _id),
            RowDelta r => r.CommitAsync(inner, _id),
            var other => throw new ArgumentException(other.GetType().Name),
        };

    private static DataFile Dv(string prefix, string dataFile, int p) => PositionDelete(3, prefix, dataFile, p);

    // ── The starting snapshot ──

    [Fact]
    public async Task AnExpiredStartingSnapshot_IsRefused()
    {
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1)).ValidateFromSnapshot(s0);

        await AssertRefusedOnRetryAsync(catalog, delta, async inner =>
        {
            var t = await new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202)).CommitAsync(inner, _id);
            var expired = await new ExpireSnapshots().ExpireSnapshotId(s0).ApplyAsync(t.Metadata);
            await inner.CommitTableAsync(t, expired.Metadata);
        }, $"Snapshot {s0} is not an ancestor of ");
    }

    // ── validateDataFilesExist and validateDeletedFiles ──

    [Fact]
    public async Task AReferencedDataFileARivalRewrote_IsRefused()
    {
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1))
            .ValidateFromSnapshot(s0).ValidateDataFilesExist([F1Path]);

        await AssertRefusedOnRetryAsync(catalog, delta,
            Rival(() => new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(DataFile("f1b", 1, 10, 1, 10))),
            "Cannot commit, missing data files: [" + F1Path);
    }

    [Theory]
    [InlineData(RowLevelCommand.Delete, false)]
    [InlineData(RowLevelCommand.Update, true)]
    [InlineData(RowLevelCommand.Merge, true)]
    public async Task AReferencedDataFileARivalDeleted_IsRefusedOnlyForAnUpdateOrMerge(RowLevelCommand command, bool refused)
    {
        // A DELETE whose rows another DELETE removed with the whole file commits a deletion vector for a file the table
        // no longer holds, which applies to nothing (as Java does); an UPDATE would bring rewritten rows back.
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1)).ValidateFromSnapshot(s0)
            .ValidateDataFilesExist([F1Path]).WithIsolation(IsolationLevel.Snapshot, command);
        var rival = Rival(() => new DeleteFiles(_resolver).DeleteFile(F1));

        if (refused)
        {
            await AssertRefusedOnRetryAsync(catalog, delta, rival, "Cannot commit, missing data files: [" + F1Path);
        }
        else
        {
            await AssertCommitsOnRetryAsync(catalog, delta, rival);
            Assert.Equal(["dvx-f1.puffin"], await LiveDeletesAsync(catalog));
        }
    }

    [Fact]
    public async Task ARemovedDataFileOutsideTheConflictFilter_DoesNotCount()
    {
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1)).ValidateFromSnapshot(s0)
            .ConflictDetectionFilter(IcebergExpressions.Equal("p", 2)).ValidateDataFilesExist([F1Path]);

        await AssertCommitsOnRetryAsync(catalog, delta,
            Rival(() => new OverwriteFiles(_resolver).DeleteFile(F1).AddFile(DataFile("f1b", 1, 10, 1, 10))));
    }

    [Fact]
    public async Task ARemovedReferencedDataFile_IsRefused()
    {
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).RemoveRows(F1).AddRows(R1).AddDeletes(Dv("x", "f1", 1))
            .ValidateFromSnapshot(s0).ValidateDataFilesExist([F1Path]);

        // Refused on the first attempt: no rival is needed for a change to contradict itself.
        var error = await Assert.ThrowsAsync<CommitValidationException>(() => delta.CommitAsync(catalog, _id));
        Assert.Equal($"Cannot delete data files [{F1Path}] that are referenced by new delete files", error.Message);
        Assert.Equal(s0, (await catalog.LoadTableAsync(_id)).Metadata.CurrentSnapshotId);
    }

    // ── validateNoConflictingDataFiles ──

    [Theory]
    [InlineData(IsolationLevel.Serializable, true)]
    [InlineData(IsolationLevel.Snapshot, false)]
    public async Task AnAppendTheFilterMatches_IsRefusedOnlyWhenSerializable(IsolationLevel level, bool refused)
    {
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1)).ValidateFromSnapshot(s0)
            .ConflictDetectionFilter(IcebergExpressions.Equal("p", 1)).WithIsolation(level, RowLevelCommand.Delete);
        var rival = Rival(() => new AppendFiles(_resolver).AppendFile(DataFile("n1", 1, 3, 100, 102)));

        if (refused)
            await AssertRefusedOnRetryAsync(catalog, delta, rival, "Found conflicting files that can contain records matching");
        else
            await AssertCommitsOnRetryAsync(catalog, delta, rival);
    }

    [Fact]
    public async Task AnAppendOutsideTheFilter_Commits()
    {
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1)).ValidateFromSnapshot(s0)
            .ConflictDetectionFilter(IcebergExpressions.Equal("p", 1)).WithIsolation(IsolationLevel.Serializable, RowLevelCommand.Update);

        await AssertCommitsOnRetryAsync(catalog, delta,
            Rival(() => new AppendFiles(_resolver).AppendFile(DataFile("n2", 2, 3, 200, 202))));
    }

    // ── validateNoConflictingDeleteFiles ──

    [Theory]
    [InlineData(RowLevelCommand.Update, true)]
    [InlineData(RowLevelCommand.Merge, true)]
    [InlineData(RowLevelCommand.Delete, false)]
    public async Task ANewDeleteFileTheFilterMatches_IsRefusedForAnUpdateOrMerge(RowLevelCommand command, bool refused)
    {
        var (catalog, s0) = await CreateAsync(formatVersion: 2);
        var delta = new RowDelta(_resolver).AddDeletes(PositionDelete(2, "x", "f1", 1)).ValidateFromSnapshot(s0)
            .ConflictDetectionFilter(IcebergExpressions.Equal("p", 1)).WithIsolation(IsolationLevel.Snapshot, command);
        var rival = Rival(() => new RowDelta(_resolver).AddDeletes(PositionDelete(2, "f2", 1)));

        if (refused)
            await AssertRefusedOnRetryAsync(catalog, delta, rival, "Found new conflicting delete files that can apply to records matching");
        else
            await AssertCommitsOnRetryAsync(catalog, delta, rival);
    }

    [Fact]
    public async Task ANewDeleteForARemovedDataFile_IsRefused()
    {
        var (catalog, s0) = await CreateAsync(formatVersion: 2);
        var delta = new RowDelta(_resolver).RemoveRows(F1).AddRows(R1).ValidateFromSnapshot(s0)
            .ValidateNoConflictingDeleteFiles();

        await AssertRefusedOnRetryAsync(catalog, delta, Rival(() => new RowDelta(_resolver).AddDeletes(PositionDelete(2, "f1", 1))),
            "Cannot commit, found new delete for replaced data file: " + F1Path);
    }

    // ── One deletion vector per data file ──

    [Fact]
    public async Task ADeletionVectorARivalAdded_IsRefusedWithNoValidationAskedFor()
    {
        // The table check: no starting snapshot, no option.
        var (catalog, _) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1));

        await AssertRefusedOnRetryAsync(catalog, delta, Rival(() => new RowDelta(_resolver).AddDeletes(Dv("", "f1", 1))),
            $"Cannot add a deletion vector for {F1Path}: the table already holds one, DV{{location=s3://bucket/db/t/data/dv-f1.puffin");
        Assert.Equal(["dv-f1.puffin"], await LiveDeletesAsync(catalog));
    }

    [Fact]
    public async Task ADeletionVectorOutsideTheConflictFilter_IsRefused()
    {
        // apache/iceberg#15966: Java 1.12 prunes this check by the conflict filter and commits a second DV for f3.
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1)).AddDeletes(Dv("x", "f3", 2))
            .ValidateFromSnapshot(s0).ConflictDetectionFilter(IcebergExpressions.Equal("p", 1))
            .ValidateDataFilesExist([F1Path, F3Path]).WithIsolation(IsolationLevel.Serializable, RowLevelCommand.Update);

        await AssertRefusedOnRetryAsync(catalog, delta, Rival(() => new RowDelta(_resolver).AddDeletes(Dv("", "f3", 2))),
            "Found concurrently added DV for " + F3Path);
    }

    [Fact]
    public async Task ADeletionVectorARivalAddedSinceTheStart_IsRefusedAfterItsDataFileWent()
    {
        // The history check: the rival's DV went with f1, so the table holds none, but it was added since the start.
        var (catalog, s0) = await CreateAsync();
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1)).ValidateFromSnapshot(s0)
            .ValidateDataFilesExist([F1Path]).WithIsolation(IsolationLevel.Snapshot, RowLevelCommand.Delete);

        await AssertRefusedOnRetryAsync(catalog, delta, async inner =>
        {
            await new RowDelta(_resolver).AddDeletes(Dv("", "f1", 1)).CommitAsync(inner, _id);
            await new DeleteFiles(_resolver).DeleteFile(F1).CommitAsync(inner, _id);
        }, "Found concurrently added DV for " + F1Path);
    }

    [Fact]
    public async Task ReplacingADeletionVector_CommitsWithoutAStartingSnapshot()
    {
        // Java refuses this (it finds the old DV in the whole history); the table check sees it removed.
        var (catalog, _) = await CreateAsync();
        await new RowDelta(_resolver).AddDeletes(Dv("", "f1", 1)).CommitAsync(catalog, _id);
        var delta = new RowDelta(_resolver).AddDeletes(Dv("y", "f1", 1)).RemoveDeletes(Dv("", "f1", 1));

        await AssertCommitsOnRetryAsync(catalog, delta, Rival(() => new RowDelta(_resolver).AddDeletes(Dv("", "f2", 1))));
        Assert.Equal(["dv-f2.puffin", "dvy-f1.puffin"], await LiveDeletesAsync(catalog));
    }

    [Fact]
    public async Task ADeletionVectorARivalReplaced_IsRefused()
    {
        var (catalog, _) = await CreateAsync();
        var t = await new RowDelta(_resolver).AddDeletes(Dv("", "f1", 1)).CommitAsync(catalog, _id);
        long start = t.Metadata.CurrentSnapshotId!.Value;
        var delta = new RowDelta(_resolver).AddDeletes(Dv("y", "f1", 1)).RemoveDeletes(Dv("", "f1", 1)).ValidateFromSnapshot(start);

        await AssertRefusedOnRetryAsync(catalog, delta,
            Rival(() => new RowDelta(_resolver).AddDeletes(Dv("c", "f1", 1)).RemoveDeletes(Dv("", "f1", 1)).ValidateFromSnapshot(start)),
            "Found concurrently added DV for " + F1Path);
    }

    [Fact]
    public async Task AnOlderDeletionVectorARivalMergedIntoItsManifest_IsNoConflict()
    {
        // The rival adds f2's DV in a manifest that also carries f1's, from before the start, as an EXISTING entry, as
        // Java's manifest merging writes one. Only entries a snapshot since the start added conflict, so the change,
        // which replaces f1's DV, commits.
        var (catalog, _) = await CreateAsync();
        var t = await new RowDelta(_resolver).AddDeletes(Dv("", "f1", 1)).CommitAsync(catalog, _id);
        long start = t.Metadata.CurrentSnapshotId!.Value;
        var delta = new RowDelta(_resolver).AddDeletes(Dv("y", "f1", 1)).RemoveDeletes(Dv("", "f1", 1))
            .ValidateFromSnapshot(start).ValidateDataFilesExist([F1Path]).WithIsolation(IsolationLevel.Snapshot, RowLevelCommand.Delete);

        await AssertCommitsOnRetryAsync(catalog, delta, inner => CommitMergedDeleteManifestAsync(inner, Dv("", "f2", 1)));
        Assert.Equal(["dv-f2.puffin", "dvy-f1.puffin"], await LiveDeletesAsync(catalog));
    }

    /// <summary>
    /// Commits <paramref name="dv"/> as Java does with manifest merging on: in one delete manifest with the table's
    /// existing delete files, as EXISTING entries. EW never merges manifests, so the snapshot a <see cref="RowDelta"/>
    /// writes is rewritten into that shape before it is committed.
    /// </summary>
    private async Task CommitMergedDeleteManifestAsync(ICatalog catalog, DataFile dv)
    {
        var before = await catalog.LoadTableAsync(_id);
        var md = await new RowDelta(_resolver).AddDeletes(dv).ApplyAsync(before.Metadata);
        var snapshot = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var fs = new LocationFileSystem(_resolver);
        var list = await ManifestIO.ReadSnapshotManifestListAsync(fs, md, snapshot, default);
        var deletes = list.Where(m => m.Content == ManifestContent.Deletes).ToList();

        var entries = new List<ManifestEntry>();
        foreach (var manifest in deletes)
        {
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, md, snapshot, manifest, null, default))
            {
                entries.Add(entry.SnapshotId == snapshot.SnapshotId
                    ? entry with { SequenceNumber = null, FileSequenceNumber = null }
                    : entry with { Status = ManifestEntryStatus.Existing });
            }
        }
        string path = $"{md.Location}/metadata/merged-{Guid.NewGuid():N}.avro";
        long length = await ManifestIO.WriteManifestAsync(
            fs, path, entries, ManifestWriteOptions.For(md, deletes[0].PartitionSpecId, ManifestContent.Deletes));
        var merged = deletes[0] with
        {
            ManifestPath = path,
            ManifestLength = length,
            AddedSnapshotId = snapshot.SnapshotId,
            SequenceNumber = snapshot.SequenceNumber,
            MinSequenceNumber = entries.Min(e => e.SequenceNumber ?? snapshot.SequenceNumber),
            AddedDataFilesCount = entries.Count(e => e.Status == ManifestEntryStatus.Added),
            ExistingDataFilesCount = entries.Count(e => e.Status == ManifestEntryStatus.Existing),
            DeletedDataFilesCount = 0,
            AddedRowsCount = entries.Where(e => e.Status == ManifestEntryStatus.Added).Sum(e => e.DataFile.RecordCount),
            ExistingRowsCount = entries.Where(e => e.Status == ManifestEntryStatus.Existing).Sum(e => e.DataFile.RecordCount),
            DeletedRowsCount = 0,
            Partitions = null,
        };
        string listPath = $"{md.Location}/metadata/snap-merged-{Guid.NewGuid():N}.avro";
        await ManifestIO.WriteManifestListAsync(fs, listPath, [.. list.Where(m => m.Content == ManifestContent.Data), merged],
            new ManifestListWriteOptions
            {
                FormatVersion = md.FormatVersion,
                SnapshotId = snapshot.SnapshotId,
                ParentSnapshotId = snapshot.ParentSnapshotId,
                SequenceNumber = snapshot.SequenceNumber,
                FirstRowId = snapshot.FirstRowId,
            });
        var snapshots = md.Snapshots.Select(s => s.SnapshotId == snapshot.SnapshotId ? s with { ManifestList = listPath } : s).ToList();
        await catalog.CommitTableAsync(before, md with { Snapshots = snapshots });
    }

    [Fact]
    public void TwoDeletionVectorsForOneDataFile_AreRefusedWhenAdded()
    {
        var delta = new RowDelta(_resolver).AddDeletes(Dv("x", "f1", 1));
        var error = Assert.Throws<ArgumentException>(() => delta.AddDeletes(Dv("y", "f1", 1)));
        Assert.StartsWith("Cannot add two deletion vectors for " + F1Path, error.Message);

        // A position delete file alongside is no deletion vector: v2 allows several per data file.
        new RowDelta(_resolver).AddDeletes(PositionDelete(2, "x", "f1", 1)).AddDeletes(PositionDelete(2, "y", "f1", 1));
    }

    // ── Spark's mapping ──

    [Fact]
    public void WithIsolation_RefusesUnknownValues()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new RowDelta(_resolver).WithIsolation((IsolationLevel)7, RowLevelCommand.Delete));
        Assert.Throws<ArgumentOutOfRangeException>(() => new RowDelta(_resolver).WithIsolation(IsolationLevel.Snapshot, (RowLevelCommand)7));
    }
}
