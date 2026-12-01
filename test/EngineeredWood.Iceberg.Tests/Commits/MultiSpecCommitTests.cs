// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para>Files under several partition specs (#1074). A <see cref="DataFile"/> carries the spec it was written for
/// (<see cref="DataFile.SpecId"/>), and a producer lists it in a manifest of that spec, one per spec and content, as
/// Iceberg Java's <c>FastAppend</c> and <c>MergingSnapshotProducer</c> group <c>newDataFilesBySpec</c>. The list order
/// and so the row ids follow Java 1.12's bytecode: a fast append lists its new manifests by ascending spec; a merging
/// commit groups data manifests, then delete manifests, by descending spec (<c>ManifestMergeManager.groupBySpec</c>).</para>
/// <para>Every commit goes through <see cref="TestCatalogs"/> or <see cref="TestTableOps"/>, so its lineage is checked.</para>
/// </summary>
public class MultiSpecCommitTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-multispec-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly TestTableOps _ops;
    private readonly Namespace _ns = Namespace.Of("db");
    private readonly TableIdentifier _id;
    private readonly Schema _schema = new(0, [new NestedField(1, "id", IcebergType.Long, true)]);

    public MultiSpecCommitTests()
    {
        Directory.CreateDirectory(_warehouse);
        _fs = new LocalTableFileSystem(_warehouse);
        _resolver = TestResolvers.For(_fs);
        _ops = new TestTableOps(_resolver);
        _id = new TableIdentifier(_ns, "t");
    }

    public void Dispose()
    {
        if (Directory.Exists(_warehouse))
            Directory.Delete(_warehouse, recursive: true);
    }

    private static DataFile File(string name, long rows = 10, int? specId = null, PartitionData? partition = null) => new()
    {
        FilePath = $"s3://bucket/db/t/data/{name}.parquet",
        RecordCount = rows,
        FileSizeInBytes = 1000,
        SpecId = specId,
        Partition = partition,
    };

    private static DataFile Dv(DataFile target, int? specId) => new()
    {
        Content = FileContent.PositionDeletes,
        FilePath = "s3://bucket/db/t/data/dvs.puffin",
        FileFormat = FileFormat.Puffin,
        RecordCount = 2,
        FileSizeInBytes = 200,
        ReferencedDataFile = target.FilePath,
        ContentOffset = 4,
        ContentSizeInBytes = 40,
        SpecId = specId,
        Partition = target.Partition,
    };

    /// <summary>The bucket(4, id) value of spec 1, the spec <see cref="EvolvedAsync"/> adds.</summary>
    private static PartitionData Bucket(TableMetadata md, int value)
    {
        var field = md.PartitionSpecs.Single(s => s.SpecId == 1).Fields.Single();
        return new PartitionData([new PartitionValue(field.FieldId, field.Name, IcebergType.Int, value)]);
    }

    /// <summary>A v3 table (or v2) whose spec 0 is unpartitioned, with spec 1 = bucket(4, id) as its default.</summary>
    private async Task<(ValidatingFileSystemCatalog Catalog, Table Table)> EvolvedAsync(int formatVersion = 3, bool appendFirst = false)
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var table = await catalog.CreateTableAsync(_id, _schema);
        if (formatVersion == 3)
            table = await catalog.CommitTableAsync(table, table.Metadata with { FormatVersion = 3, NextRowId = 0 });
        if (appendFirst)
            table = await new AppendFiles(_resolver).AppendFile(File("old")).BasedOn(table.Metadata).CommitAsync(catalog, _id);
        table = await catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id", Transform.Bucket(4)).Apply());
        Assert.Equal(1, table.Metadata.DefaultSpecId);
        return (catalog, table);
    }

    private static Snapshot Current(TableMetadata md) => md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);

    private async Task<List<ManifestListEntry>> ManifestsAsync(TableMetadata md) =>
        await ManifestIO.ReadManifestListAsync(TestResolvers.Io(_fs), Current(md).ManifestList);

    /// <summary>
    /// The case that motivated #1074. A Spark 4.1.2 / Iceberg 1.12 MoR DELETE that hits a spec-0 file after the table
    /// moved to spec 1 writes its DV under spec 0, with the spec-0 partition (probed). EW used to list it under the
    /// default spec and refuse it at manifest encoding: "has no partition values, but the manifest's partition spec
    /// has 1 field(s)".
    /// </summary>
    [Fact]
    public async Task ADvForAnOlderSpecFile_CommitsUnderThatSpec()
    {
        var (catalog, table) = await EvolvedAsync(appendFirst: true);
        var old = (await _ops.ListDataFilesAsync(table.Metadata)).Single();
        Assert.Equal(0, old.SpecId);

        table = await new RowDelta(_resolver).AddDeletes(Dv(old, old.SpecId)).BasedOn(table.Metadata).CommitAsync(catalog, _id);

        var manifests = await ManifestsAsync(table.Metadata);
        var deletes = manifests.Single(m => m.Content == ManifestContent.Deletes);
        Assert.Equal(0, deletes.PartitionSpecId);
        var dv = (await _ops.ListDeleteFilesAsync(table.Metadata)).Single();
        Assert.Equal((0, old.FilePath), (dv.SpecId, dv.ReferencedDataFile));
        var summary = Current(table.Metadata).Summary;
        Assert.Equal(("delete", "1", "1"), (summary["operation"], summary["added-dvs"], summary["changed-partition-count"]));
    }

    /// <summary>
    /// One fast append of files under specs 0 and 1 writes a manifest for each, listed by ascending spec as Java's
    /// <c>FastAppend.writeNewManifests</c> iterates its <c>HashMap</c>, so spec 0 takes the first row ids.
    /// </summary>
    [Fact]
    public async Task AFastAppendUnderTwoSpecs_WritesAManifestPerSpec_AscendingSpecFirst()
    {
        var (catalog, table) = await EvolvedAsync();
        var md = table.Metadata;
        table = await new AppendFiles(_resolver)
            .AppendFile(File("b1", rows: 7, specId: 1, partition: Bucket(md, 2)))
            .AppendFile(File("a0", rows: 10, specId: 0))
            .AppendFile(File("c1", rows: 3, specId: 1, partition: Bucket(md, 3)))
            .CommitAsync(catalog, _id);

        var manifests = await ManifestsAsync(table.Metadata);
        Assert.Equal([0, 1], manifests.Select(m => m.PartitionSpecId));
        Assert.Equal([1, 2], manifests.Select(m => m.AddedDataFilesCount!.Value));
        Assert.Equal([0L, 10L], manifests.Select(m => m.FirstRowId!.Value));
        var snapshot = Current(table.Metadata);
        Assert.Equal((0L, 20L), (snapshot.FirstRowId!.Value, snapshot.AddedRows!.Value));
        Assert.Equal(20, table.Metadata.NextRowId);

        var summary = snapshot.Summary;
        Assert.Equal("3", summary["added-data-files"]);
        Assert.Equal("20", summary["added-records"]);
        Assert.Equal("2", summary["manifests-created"]);
        // (spec 0, unpartitioned), (spec 1, bucket 2) and (spec 1, bucket 3).
        Assert.Equal("3", summary["changed-partition-count"]);

        var files = await _ops.ListDataFilesAsync(table.Metadata);
        Assert.Equal(
            [("a0", 0, 0L), ("b1", 1, 10L), ("c1", 1, 17L)],
            files.Select(f => (Path.GetFileNameWithoutExtension(f.FilePath), f.SpecId!.Value, f.FirstRowId!.Value)).OrderBy(t => t.Item1));
    }

    /// <summary>
    /// A merging commit groups by descending spec (Java's <c>ManifestMergeManager.groupBySpec</c> is a
    /// <c>TreeMap(reverseOrder())</c>), new manifests ahead of base ones within a spec, and data ahead of deletes. With
    /// <c>commit.manifest-merge.enabled=false</c> the merge manager keeps the order it is given: new ones by ascending
    /// spec, then the base.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("false")]
    public async Task AMergingCommitUnderTwoSpecs_ListsManifestsAsJavaDoes(string? mergeEnabled)
    {
        var (catalog, table) = await EvolvedAsync(appendFirst: true);
        if (mergeEnabled is not null)
        {
            var properties = table.Metadata.Properties.ToDictionary(p => p.Key, p => p.Value);
            properties["commit.manifest-merge.enabled"] = mergeEnabled;
            table = await catalog.CommitTableAsync(table, table.Metadata with { Properties = properties });
        }
        var md = table.Metadata;
        var old = (await _ops.ListDataFilesAsync(md)).Single();

        // A row delta under both specs: rows for spec 1 and spec 0, and a DV for the spec-0 file.
        table = await new RowDelta(_resolver)
            .AddRows(File("a0", rows: 5, specId: 0))
            .AddRows(File("b1", rows: 7, specId: 1, partition: Bucket(md, 1)))
            .AddDeletes(Dv(old, old.SpecId))
            .CommitAsync(catalog, _id);

        var manifests = await ManifestsAsync(table.Metadata);
        var newOnes = manifests.Where(m => m.AddedSnapshotId == Current(table.Metadata).SnapshotId).Select(m => m.ManifestPath).ToHashSet();
        var listed = manifests.Select(m => (m.Content, m.PartitionSpecId, New: newOnes.Contains(m.ManifestPath))).ToList();
        if (mergeEnabled is null)
        {
            Assert.Equal(
                [(ManifestContent.Data, 1, true), (ManifestContent.Data, 0, true), (ManifestContent.Data, 0, false), (ManifestContent.Deletes, 0, true)],
                listed);
            // Spec 1's manifest comes first, so it takes the snapshot's first row ids.
            Assert.Equal([10L, 17L, 0L], manifests.Where(m => m.Content == ManifestContent.Data).Select(m => m.FirstRowId!.Value));
        }
        else
        {
            Assert.Equal(
                [(ManifestContent.Data, 0, true), (ManifestContent.Data, 1, true), (ManifestContent.Data, 0, false), (ManifestContent.Deletes, 0, true)],
                listed);
            Assert.Equal([10L, 15L, 0L], manifests.Where(m => m.Content == ManifestContent.Data).Select(m => m.FirstRowId!.Value));
        }
        // (spec 0, unpartitioned) for a0 and the DV, and (spec 1, bucket 1) for b1.
        Assert.Equal("2", Current(table.Metadata).Summary["changed-partition-count"]);
    }

    /// <summary>
    /// A file read through a manifest list takes that manifest's spec, by scan and by listing, the way Java's
    /// <c>InheritableMetadataFactory</c> calls <c>setSpecId</c>; the manifest entry itself does not store it.
    /// </summary>
    [Fact]
    public async Task FilesReadBack_CarryTheirManifestsSpec()
    {
        var (catalog, table) = await EvolvedAsync(appendFirst: true);
        table = await new AppendFiles(_resolver).AppendFile(File("new", partition: Bucket(table.Metadata, 0))).BasedOn(table.Metadata).CommitAsync(catalog, _id);
        var old = (await _ops.ListDataFilesAsync(table.Metadata)).Single(f => f.FilePath.EndsWith("old.parquet", StringComparison.Ordinal));
        table = await new RowDelta(_resolver).AddDeletes(Dv(old, old.SpecId)).CommitAsync(catalog, _id);

        var expected = new Dictionary<string, int> { ["old.parquet"] = 0, ["new.parquet"] = 1, ["dvs.puffin"] = 0 };
        var (data, deletes) = await _ops.ScanFilesAsync(table.Metadata);
        foreach (var file in data.Concat(deletes))
            Assert.Equal(expected[Path.GetFileName(file.FilePath)], file.SpecId);
        var listed = await _ops.ListDataFilesAsync(table.Metadata);
        Assert.Equal([0, 1], listed.Select(f => f.SpecId!.Value).OrderBy(x => x));

        // Each manifest holds the files of its own spec, and nothing in an entry records it.
        foreach (var manifest in await ManifestsAsync(table.Metadata))
        {
            foreach (var entry in await ManifestIO.ReadManifestAsync(TestResolvers.Io(_fs), manifest.ManifestPath))
            {
                Assert.Null(entry.DataFile.SpecId);
                Assert.Equal(expected[Path.GetFileName(entry.DataFile.FilePath)], manifest.PartitionSpecId);
            }
        }
    }

    /// <summary>
    /// A file whose partition does not fit its spec is refused as it is added to a change bound to the table (Java's
    /// file builders are bound to a spec, and its producers look a file's spec up when it is added), or by
    /// <c>BasedOn</c> for files added before it. An unbound change refuses it at its first attempt, before writing.
    /// </summary>
    [Fact]
    public async Task AFileThatDoesNotFitItsSpec_IsRefusedWhenAdded()
    {
        var (_, table) = await EvolvedAsync();
        var md = table.Metadata;
        var noValues = File("x", specId: 1);
        var valuesForUnpartitioned = File("y", specId: 0, partition: Bucket(md, 1));
        var bucket = md.PartitionSpecs.Single(s => s.SpecId == 1).Fields.Single();
        var wrongType = File("z", specId: 1, partition: new PartitionData([new PartitionValue(bucket.FieldId, bucket.Name, IcebergType.Long, 1L)]));
        // Typed int, as the spec types it, but holding a long: the manifest encoder cannot write it (Copilot on #1075).
        var wrongPhysical = File("u", specId: 1, partition: new PartitionData([new PartitionValue(bucket.FieldId, bucket.Name, IcebergType.Int, 1L)]));
        var unknownSpec = File("w", specId: 7);
        // No spec id: the bound table's default, spec 1, which has a field.
        var unpartitionedDefault = File("v");

        foreach (var file in new[] { noValues, valuesForUnpartitioned, wrongType, wrongPhysical, unknownSpec, unpartitionedDefault })
        {
            Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).BasedOn(md).AppendFile(file));
            Assert.Throws<ArgumentException>(() => new OverwriteFiles(_resolver).BasedOn(md).AddFile(file));
            Assert.Throws<ArgumentException>(() => new RowDelta(_resolver).BasedOn(md).AddRows(file));
            Assert.Throws<ArgumentException>(() => new AppendFiles(_resolver).AppendFile(file).BasedOn(md));
        }
        var badDv = Dv(File("old", specId: 0), specId: 1);
        Assert.Throws<ArgumentException>(() => new RowDelta(_resolver).BasedOn(md).AddDeletes(badDv));

        // Unbound: refused by the first attempt, before it writes a manifest.
        string metadataDir = Path.Combine(_warehouse, "db", "t", "metadata");
        var before = Directory.GetFiles(metadataDir).Length;
        var e = await Assert.ThrowsAsync<ArgumentException>(() => new AppendFiles(_resolver).AppendFile(File("ok", specId: 0)).AppendFile(noValues).ApplyAsync(md).AsTask());
        Assert.Contains("has no partition values, but partition spec 1 has 1 field(s)", e.Message);
        Assert.Equal(before, Directory.GetFiles(metadataDir).Length);
        // A value the encoder cannot write is refused before the spec-0 manifest, listed first, is written.
        e = await Assert.ThrowsAsync<ArgumentException>(() => new AppendFiles(_resolver).AppendFile(File("ok", specId: 0)).AppendFile(wrongPhysical).ApplyAsync(md).AsTask());
        Assert.Contains("cannot hold", e.Message);
        Assert.Equal(before, Directory.GetFiles(metadataDir).Length);

        // A file that fits its spec is taken, bound or not.
        new AppendFiles(_resolver).BasedOn(md).AppendFile(File("ok", specId: 0)).AppendFile(File("ok1", specId: 1, partition: Bucket(md, 1)));
    }

    /// <summary>
    /// <see cref="IcebergDataFileWriter"/> stamps its files with the spec it wrote them for, so files written before a
    /// spec change commit under that spec without <c>BasedOn</c>: the default at the commit is another.
    /// </summary>
    [Fact]
    public async Task FilesWrittenBeforeASpecChange_CommitUnderTheSpecTheyWereWrittenFor()
    {
        var catalog = TestCatalogs.FileSystem(_fs);
        await catalog.CreateNamespaceAsync(_ns);
        var table = await catalog.CreateTableAsync(_id, WriterRows.Schema());
        table = await catalog.CommitTableAsync(table, table.Metadata with { FormatVersion = 3, NextRowId = 0 });

        IReadOnlyList<DataFile> written;
        await using (var writer = new IcebergDataFileWriter(table.Metadata, _resolver))
        {
            await writer.WriteAsync(WriterRows.Batch(0, 10));
            written = await writer.CompleteAsync();
        }
        Assert.All(written, f => Assert.Equal(0, f.SpecId));

        table = await catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id", Transform.Bucket(4)).Apply());
        var append = new AppendFiles(_resolver);
        foreach (var file in written)
            append.AppendFile(file);
        table = await append.CommitAsync(catalog, _id);
        Assert.Equal(0, Assert.Single(await ManifestsAsync(table.Metadata)).PartitionSpecId);
    }

    /// <summary>
    /// A spec the table had when the files were written, but no longer has at the commit, refuses the commit for
    /// good: <see cref="CommitValidationException"/>, which a retry loop does not retry.
    /// </summary>
    [Fact]
    public async Task ASpecTheTableNoLongerHas_FailsTheCommit()
    {
        var (_, table) = await EvolvedAsync();
        var md = table.Metadata;
        var append = new AppendFiles(_resolver).BasedOn(md).AppendFile(File("a", specId: 0));
        var withoutSpec0 = md with { PartitionSpecs = md.PartitionSpecs.Where(s => s.SpecId != 0).ToList() };
        var e = await Assert.ThrowsAsync<CommitValidationException>(() => append.ApplyAsync(withoutSpec0).AsTask());
        Assert.Contains("partition spec 0, which the table no longer has", e.Message);
    }

    /// <summary>
    /// A retry reuses each spec's new-files manifest, and a v2 table gets no lineage but the same grouping.
    /// </summary>
    [Fact]
    public async Task ARetry_ReusesEachSpecsManifest()
    {
        var (catalog, table) = await EvolvedAsync(formatVersion: 2);
        var md = table.Metadata;
        var append = new AppendFiles(_resolver)
            .AppendFile(File("a0", specId: 0))
            .AppendFile(File("b1", specId: 1, partition: Bucket(md, 1)));
        var first = await append.ApplyAsync(md);
        var firstPaths = (await ManifestsAsync(first)).Select(m => m.ManifestPath).ToList();

        // A rival append lands first; the retry lists the same two new manifests ahead of the rival's.
        table = await new AppendFiles(_resolver).AppendFile(File("rival", specId: 1, partition: Bucket(md, 2))).CommitAsync(catalog, _id);
        var second = await _ops.ApplyAsync(append, table.Metadata);
        var secondManifests = await ManifestsAsync(second);
        Assert.Equal(firstPaths, secondManifests.Take(2).Select(m => m.ManifestPath));
        Assert.Equal([0, 1, 1], secondManifests.Select(m => m.PartitionSpecId));
        Assert.All(secondManifests, m => Assert.Null(m.FirstRowId));
        await catalog.CommitTableAsync(table, second);
    }
}
