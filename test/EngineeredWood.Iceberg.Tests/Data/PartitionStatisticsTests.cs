// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// Partition statistics (#1170) end to end, on real files: computed from a table's manifests, written in Parquet or
/// Avro, registered, read back; recomputed incrementally or in full; registered through a rival commit, refused for an
/// expired snapshot, and the file cleaned up when the registration fails. How Java computes is checked in
/// <see cref="PartitionStatisticsOracleTests"/>.
/// </summary>
public sealed class PartitionStatisticsTests : IDisposable
{
    private static readonly CommitRetryOptions Retry =
        new(5, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(5), TimeSpan.FromMinutes(1));

    private static readonly CommitRetryOptions NoRetry =
        new(0, TimeSpan.FromMilliseconds(1), TimeSpan.FromMilliseconds(1), TimeSpan.FromMinutes(1));

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-partition-stats-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public PartitionStatisticsTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    private StorageResolver Resolver => _catalog.Resolver;

    /// <summary>A table (id, v, p) partitioned by p, with <paramref name="files"/> two-row files, file i in partition
    /// i % 2.</summary>
    private async Task<IcebergTable> CreateAsync(int formatVersion, int files = 4, IReadOnlyDictionary<string, string>? properties = null)
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        var spec = new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]);
        var all = TestCatalogs.FormatVersion(formatVersion).ToDictionary(p => p.Key, p => p.Value);
        foreach (var pair in properties ?? new Dictionary<string, string>())
            all[pair.Key] = pair.Value;
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: true), spec, properties: all);
        var table = new IcebergTable(_catalog, _id, Resolver);
        for (int i = 1; i <= files; i++)
            await table.AppendAsync([RowLevelRows.Batch([(2 * i - 1, $"v{2 * i - 1}", i % 2), (2 * i, $"v{2 * i}", i % 2)])]);
        return table;
    }

    private async Task<TableMetadata> MetadataAsync() => (await _catalog.LoadTableAsync(_id)).Metadata;

    private string MetadataDirectory(TableMetadata md) =>
        new Uri(StorageLocation.Parse(md.Location).Combine("metadata").ToString()).LocalPath;

    private List<string> StatisticsFilesOnDisk(TableMetadata md) =>
        Directory.GetFiles(MetadataDirectory(md), "partition-stats-*").Select(Path.GetFileName).OrderBy(n => n, StringComparer.Ordinal).ToList()!;

    private static string Show(PartitionStatistics r) =>
        $"p={r.Partition.Values[0].Value} spec={r.SpecId} data={r.DataRecordCount}/{r.DataFileCount} " +
        $"pos={r.PositionDeleteRecordCount}/{r.PositionDeleteFileCount} eq={r.EqualityDeleteRecordCount}/{r.EqualityDeleteFileCount} " +
        $"dv={r.DvCount} total={r.TotalRecordCount?.ToString() ?? "null"}";

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ComputesRegistersAndReadsBack_TheTablesCounts(int formatVersion)
    {
        var table = await CreateAsync(formatVersion);

        var result = await table.ComputePartitionStatisticsAsync(retry: Retry);

        Assert.Equal(PartitionStatisticsComputation.Full, result.Computation);
        var file = Assert.IsType<PartitionStatisticsFile>(result.StatisticsFile);
        var md = result.Table.Metadata;
        Assert.Equal(md.CurrentSnapshotId, file.SnapshotId);
        Assert.Equal(file, Assert.Single(md.PartitionStatistics!));
        Assert.EndsWith(".parquet", file.StatisticsPath);
        Assert.StartsWith($"partition-stats-{file.SnapshotId}-", Path.GetFileName(file.StatisticsPath));
        Assert.Equal(new FileInfo(new Uri(file.StatisticsPath).LocalPath).Length, file.FileSizeInBytes);

        var rows = await table.ReadPartitionStatisticsAsync();
        Assert.Equal(
            ["p=0 spec=0 data=4/2 pos=0/0 eq=0/0 dv=0 total=null", "p=1 spec=0 data=4/2 pos=0/0 eq=0/0 dv=0 total=null"],
            rows.Select(Show));
        // Each partition dates from the latest snapshot that added one of its files.
        var snapshots = md.Snapshots.OrderBy(s => s.SequenceNumber).ToList();
        Assert.Equal([snapshots[3].SnapshotId, snapshots[2].SnapshotId], rows.Select(r => r.LastUpdatedSnapshotId!.Value));
        Assert.Equal([snapshots[3].TimestampMs, snapshots[2].TimestampMs], rows.Select(r => r.LastUpdatedAt!.Value));
    }

    [Fact]
    public async Task DeletionVectors_CountAsDvsAndPositionDeleteRecords_NotAsPositionDeleteFiles()
    {
        var table = await CreateAsync(3);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 1L), RowDeleteMode.DeletionVector, retry: Retry);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 5L), RowDeleteMode.DeletionVector, retry: Retry);

        await table.ComputePartitionStatisticsAsync(retry: Retry);

        Assert.Equal(
            ["p=0 spec=0 data=4/2 pos=0/0 eq=0/0 dv=0 total=null", "p=1 spec=0 data=4/2 pos=2/0 eq=0/0 dv=2 total=null"],
            (await table.ReadPartitionStatisticsAsync()).Select(Show));
    }

    [Theory]
    [InlineData(2, "parquet")]
    [InlineData(3, "parquet")]
    [InlineData(2, "avro")]
    [InlineData(3, "avro")]
    public async Task AnIncrementalCompute_MatchesAFullOne(int formatVersion, string format)
    {
        var table = await CreateAsync(formatVersion, properties: new Dictionary<string, string> { ["write.format.default"] = format });
        var first = await table.ComputePartitionStatisticsAsync(retry: Retry);
        Assert.EndsWith("." + format, first.StatisticsFile!.StatisticsPath);
        await table.AppendAsync([RowLevelRows.Batch([(100, "x", 2)])]);
        await table.DeleteAsync(IcebergExpressions.Equal("id", 3L),
            formatVersion >= 3 ? RowDeleteMode.DeletionVector : RowDeleteMode.CopyOnWrite, retry: Retry);

        var incremental = await table.ComputePartitionStatisticsAsync(retry: Retry);
        var incrementalRows = (await table.ReadPartitionStatisticsAsync()).ToList();
        var full = await table.ComputePartitionStatisticsAsync(fullCompute: true, retry: Retry);
        var fullRows = (await table.ReadPartitionStatisticsAsync()).ToList();

        Assert.Equal(PartitionStatisticsComputation.Incremental, incremental.Computation);
        Assert.Equal(PartitionStatisticsComputation.Full, full.Computation);
        Assert.Equal(incremental.StatisticsFile!.SnapshotId, full.StatisticsFile!.SnapshotId);
        Assert.NotEqual(incremental.StatisticsFile.StatisticsPath, full.StatisticsFile.StatisticsPath);
        Assert.Equal(fullRows, incrementalRows);
        Assert.Equal(3, fullRows.Count);
    }

    /// <summary>
    /// After the identity-partition source <c>p</c> is promoted from int to long, the manifests written before hold
    /// int partition values and so does the base statistics file. Each is read as the current type (as Java's Avro
    /// and Parquet readers resolve them), so the old and new files land in the same long-typed rows.
    /// </summary>
    [Theory]
    [InlineData("parquet")]
    [InlineData("avro")]
    public async Task APromotedPartitionSource_ReadsOldManifestsAndTheBaseFileAsTheNewType(string format)
    {
        var table = await CreateAsync(2, properties: new Dictionary<string, string> { ["write.format.default"] = format });
        await table.ComputePartitionStatisticsAsync(retry: Retry);
        var loaded = await _catalog.LoadTableAsync(_id);
        await _catalog.CommitTableAsync(loaded, new SchemaUpdate(loaded.Metadata).UpdateColumnType("p", IcebergType.Long).Apply());
        await table.AppendAsync([new Apache.Arrow.RecordBatch(
            new Apache.Arrow.Schema(
            [
                new("id", Apache.Arrow.Types.Int64Type.Default, true),
                new("v", Apache.Arrow.Types.StringType.Default, true),
                new("p", Apache.Arrow.Types.Int64Type.Default, true),
            ], null),
            [
                new Apache.Arrow.Int64Array.Builder().Append(100).Append(101).Build(),
                new Apache.Arrow.StringArray.Builder().Append("x").Append("y").Build(),
                new Apache.Arrow.Int64Array.Builder().Append(1).Append(5_000_000_000).Build(),
            ], 2)]);

        var incremental = await table.ComputePartitionStatisticsAsync(retry: Retry);
        var incrementalRows = (await table.ReadPartitionStatisticsAsync()).ToList();
        await table.ComputePartitionStatisticsAsync(fullCompute: true, retry: Retry);
        var fullRows = (await table.ReadPartitionStatisticsAsync()).ToList();

        Assert.Equal(PartitionStatisticsComputation.Incremental, incremental.Computation);
        Assert.Equal(
            ["p=0 spec=0 data=4/2 pos=0/0 eq=0/0 dv=0 total=null", "p=1 spec=0 data=5/3 pos=0/0 eq=0/0 dv=0 total=null",
             "p=5000000000 spec=0 data=1/1 pos=0/0 eq=0/0 dv=0 total=null"],
            fullRows.Select(Show));
        Assert.All(fullRows, r => Assert.IsType<long>(r.Partition.Values[0].Value));
        Assert.Equal(fullRows, incrementalRows);
    }

    [Fact]
    public async Task TheSnapshotsOwnFile_IsReturnedWithoutWritingOrCommitting()
    {
        var table = await CreateAsync(3);
        var first = await table.ComputePartitionStatisticsAsync(retry: Retry);
        var location = (await _catalog.LoadTableAsync(_id)).MetadataLocation;

        var again = await table.ComputePartitionStatisticsAsync(retry: Retry);

        Assert.Equal(PartitionStatisticsComputation.Existing, again.Computation);
        Assert.Equal(first.StatisticsFile, again.StatisticsFile);
        Assert.Equal(location, (await _catalog.LoadTableAsync(_id)).MetadataLocation);
        Assert.Single(StatisticsFilesOnDisk(again.Table.Metadata));
    }

    [Fact]
    public async Task FullCompute_ReplacesTheSnapshotsFile_AndLeavesTheOldOneOnDisk()
    {
        var table = await CreateAsync(3);
        var first = await table.ComputePartitionStatisticsAsync(retry: Retry);

        var full = await table.ComputePartitionStatisticsAsync(fullCompute: true, retry: Retry);

        Assert.Equal(PartitionStatisticsComputation.Full, full.Computation);
        Assert.Equal(full.StatisticsFile, Assert.Single(full.Table.Metadata.PartitionStatistics!));
        Assert.Equal(2, StatisticsFilesOnDisk(full.Table.Metadata).Count);
        Assert.Contains(Path.GetFileName(first.StatisticsFile!.StatisticsPath), StatisticsFilesOnDisk(full.Table.Metadata));
    }

    [Fact]
    public async Task ACorruptBaseFile_MeansAFullCompute()
    {
        var table = await CreateAsync(3);
        var first = await table.ComputePartitionStatisticsAsync(retry: Retry);
        File.WriteAllText(new Uri(first.StatisticsFile!.StatisticsPath).LocalPath, "not a statistics file");
        await table.AppendAsync([RowLevelRows.Batch([(100, "x", 0)])]);

        var result = await table.ComputePartitionStatisticsAsync(retry: Retry);

        Assert.Equal(PartitionStatisticsComputation.Full, result.Computation);
        Assert.Equal(
            ["p=0 spec=0 data=5/3 pos=0/0 eq=0/0 dv=0 total=null", "p=1 spec=0 data=4/2 pos=0/0 eq=0/0 dv=0 total=null"],
            (await table.ReadPartitionStatisticsAsync()).Select(Show));
    }

    [Fact]
    public async Task ARivalCommit_IsRetriedPast()
    {
        await CreateAsync(3);
        long snapshot = (await MetadataAsync()).CurrentSnapshotId!.Value;
        var racing = new RaceOnCommitCatalog(_catalog, commit: 1, async inner =>
            await new IcebergTable(inner, _id, Resolver).AppendAsync([RowLevelRows.Batch([(100, "x", 0)])]));

        var result = await new ComputePartitionStatistics(Resolver).ExecuteAsync(racing, _id, Retry);

        var md = await MetadataAsync();
        Assert.NotEqual(snapshot, md.CurrentSnapshotId);
        Assert.Equal(snapshot, result.StatisticsFile!.SnapshotId);
        Assert.Equal(result.StatisticsFile, Assert.Single(md.PartitionStatistics!));
        Assert.Equal(2, (await PartitionStatisticsFiles.ReadAsync(md, Resolver, snapshot)).Count);
    }

    [Fact]
    public async Task ASnapshotExpiredBeforeItsFileIsRegistered_IsRefused_AndTheFileDeleted()
    {
        await CreateAsync(3);
        var md = await MetadataAsync();
        long oldest = md.Snapshots.OrderBy(s => s.SequenceNumber).First().SnapshotId;
        var racing = new RaceOnCommitCatalog(_catalog, commit: 1, async inner =>
            await new ExpireSnapshots(Resolver).ExpireSnapshotId(oldest).CommitAsync(inner, _id));

        var e = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new ComputePartitionStatistics(Resolver).Snapshot(oldest).ExecuteAsync(racing, _id, Retry));

        Assert.Contains($"snapshot {oldest}", e.Message);
        var after = await MetadataAsync();
        Assert.Null(after.PartitionStatistics);
        Assert.Empty(StatisticsFilesOnDisk(after));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailedRegistration_DeletesTheFile(bool dropped)
    {
        await CreateAsync(3);
        var failing = new FailingCatalog(_catalog, dropped
            ? new NoSuchTableException(_id)
            : new CommitFailedException("the commit lost a race"));

        await Assert.ThrowsAsync(dropped ? typeof(NoSuchTableException) : typeof(CommitFailedException), () =>
            new ComputePartitionStatistics(Resolver).ExecuteAsync(failing, _id, NoRetry));

        var md = await MetadataAsync();
        Assert.Null(md.PartitionStatistics);
        Assert.Empty(StatisticsFilesOnDisk(md));
    }

    [Fact]
    public async Task ATableReCreatedWhileItsStatisticsWereComputed_IsRefused_AndTheFileDeleted()
    {
        await CreateAsync(3, files: 1);
        long snapshot = (await MetadataAsync()).CurrentSnapshotId!.Value;
        // Before the registration's first load, the name comes to hold another table, with a snapshot of the same id.
        var racing = new RaceOnLoadCatalog(_catalog, load: 2, async inner =>
        {
            await inner.DropTableAsync(_id);
            var created = await inner.CreateTableAsync(_id, RowLevelRows.Schema(withP: true),
                new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]), properties: TestCatalogs.FormatVersion(3));
            IReadOnlyList<DataFile> files;
            await using (var writer = new IcebergDataFileWriter(created.Metadata, Resolver))
            {
                await writer.WriteAsync(RowLevelRows.Batch([(7, "x", 1)]));
                files = await writer.CompleteAsync();
            }
            var append = new AppendFiles(Resolver).BasedOn(created.Metadata).UseSnapshotId(snapshot);
            foreach (var f in files)
                append.AppendFile(f);
            await append.CommitAsync(inner, _id);
        });

        var e = await Assert.ThrowsAsync<CommitValidationException>(() =>
            new ComputePartitionStatistics(Resolver).ExecuteAsync(racing, _id, Retry));

        Assert.Contains("dropped and re-created", e.Message);
        var after = await MetadataAsync();
        Assert.Null(after.PartitionStatistics);
        Assert.Empty(StatisticsFilesOnDisk(after));
    }

    [Fact]
    public async Task ACancellationBeforeTheCommitCall_DeletesTheFile()
    {
        await CreateAsync(3);
        var cancelling = new RaceOnLoadCatalog(_catalog, load: 2, _ => throw new OperationCanceledException());

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            new ComputePartitionStatistics(Resolver).ExecuteAsync(cancelling, _id, Retry));

        var md = await MetadataAsync();
        Assert.Null(md.PartitionStatistics);
        Assert.Empty(StatisticsFilesOnDisk(md));
    }

    [Fact]
    public async Task ExpiringASnapshot_DeletesItsStatisticsFile()
    {
        var table = await CreateAsync(3);
        var md = await MetadataAsync();
        long oldest = md.Snapshots.OrderBy(s => s.SequenceNumber).First().SnapshotId;
        var old = await new ComputePartitionStatistics(Resolver).Snapshot(oldest).ExecuteAsync(_catalog, _id, Retry);
        var current = await table.ComputePartitionStatisticsAsync(retry: Retry);
        Assert.Equal(PartitionStatisticsComputation.Incremental, current.Computation);

        await new ExpireSnapshots(Resolver).ExpireSnapshotId(oldest).CommitAsync(_catalog, _id);

        var after = await MetadataAsync();
        Assert.Equal(current.StatisticsFile, Assert.Single(after.PartitionStatistics!));
        Assert.Equal([Path.GetFileName(current.StatisticsFile!.StatisticsPath)], StatisticsFilesOnDisk(after));
        Assert.False(File.Exists(new Uri(old.StatisticsFile!.StatisticsPath).LocalPath));
    }

    [Fact]
    public async Task TheFileSystemTablesOverload_ComputesAndRegisters()
    {
        var tables = new FileSystemTables(Resolver);
        string location = StorageLocation.Parse(new Uri(_warehouse).AbsoluteUri).Combine("fs-table").ToString();
        var spec = new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]);
        await tables.CreateTableAsync(location, RowLevelRows.Schema(withP: true), spec, properties: TestCatalogs.FormatVersion(3));
        var loaded = await tables.LoadTableAsync(location);
        await new AppendFiles(Resolver).AppendFile(new DataFile
        {
            FilePath = location + "/data/a.parquet", FileSizeInBytes = 10, RecordCount = 3, SpecId = 0,
            Partition = new PartitionData([new PartitionValue(1000, "p", IcebergType.Int, 7)]),
        }).CommitAsync(tables, location);

        var result = await new ComputePartitionStatistics(Resolver).ExecuteAsync(tables, location, Retry);

        var md = (await tables.LoadTableAsync(location)).Metadata;
        Assert.NotEqual(loaded.Metadata.CurrentSnapshotId, md.CurrentSnapshotId);
        Assert.Equal(result.StatisticsFile, Assert.Single(md.PartitionStatistics!));
        var row = Assert.Single(await PartitionStatisticsFiles.ReadAsync(md, Resolver));
        Assert.Equal((7, 3L, 1), ((int)row.Partition.Values[0].Value!, row.DataRecordCount, row.DataFileCount));
    }

    [Fact]
    public async Task NothingIsComputed_ForATableWithoutSnapshots_AndAnUnpartitionedTableIsRefused()
    {
        await _catalog.CreateNamespaceAsync(_id.Namespace);
        await _catalog.CreateTableAsync(_id, RowLevelRows.Schema(withP: true),
            new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]), properties: TestCatalogs.FormatVersion(3));
        var none = await new ComputePartitionStatistics(Resolver).ExecuteAsync(_catalog, _id);
        Assert.Equal((PartitionStatisticsComputation.None, (PartitionStatisticsFile?)null), (none.Computation, none.StatisticsFile));
        Assert.Empty(await PartitionStatisticsFiles.ReadAsync(none.Table.Metadata, Resolver));

        var other = new TableIdentifier(_id.Namespace, "u");
        await _catalog.CreateTableAsync(other, RowLevelRows.Schema(), PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(3));
        await new IcebergTable(_catalog, other, Resolver).AppendAsync([RowLevelRows.Batch([(1, "a", null)])]);
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new ComputePartitionStatistics(Resolver).ExecuteAsync(_catalog, other));
        Assert.Equal("Table must be partitioned", e.Message);
    }

    [Fact]
    public async Task ReadingAnUnknownSnapshot_IsRefused_AndASnapshotWithoutAFile_ReadsAsNone()
    {
        var table = await CreateAsync(3);
        var md = await MetadataAsync();

        await Assert.ThrowsAsync<ArgumentException>(() => PartitionStatisticsFiles.ReadAsync(md, Resolver, 42));
        Assert.Empty(await table.ReadPartitionStatisticsAsync());
        await table.ComputePartitionStatisticsAsync(retry: Retry);
        Assert.Empty(await table.ReadPartitionStatisticsAsync(md.Snapshots.OrderBy(s => s.SequenceNumber).First().SnapshotId));
    }

    // ── UpdatePartitionStatistics ──

    [Fact]
    public async Task UpdatePartitionStatistics_ReplacesInPlace_AppliesSetsBeforeRemovals_AndLeavesAnUnchangedTableAlone()
    {
        await CreateAsync(3, files: 3);
        var md = await MetadataAsync();
        var ids = md.Snapshots.OrderBy(s => s.SequenceNumber).Select(s => s.SnapshotId).ToList();
        PartitionStatisticsFile File(int i, string name) => new(ids[i], $"file:/stats/{name}", 10);

        var two = new UpdatePartitionStatistics(md).Set(File(0, "a")).Set(File(1, "b")).Apply();
        Assert.Equal(["a", "b"], two.PartitionStatistics!.Select(f => f.StatisticsPath[^1..]));

        var replaced = new UpdatePartitionStatistics(two).Set(File(0, "c")).Apply();
        Assert.Equal(["c", "b"], replaced.PartitionStatistics!.Select(f => f.StatisticsPath[^1..]));

        var removed = new UpdatePartitionStatistics(replaced).Remove(ids[0]).Set(File(0, "d")).Set(File(2, "e")).Apply();
        Assert.Equal(["b", "e"], removed.PartitionStatistics!.Select(f => f.StatisticsPath[^1..]));

        Assert.Same(removed, new UpdatePartitionStatistics(removed).Remove(ids[0]).Apply());
        Assert.Null(new UpdatePartitionStatistics(removed).Remove(ids[1]).Remove(ids[2]).Apply().PartitionStatistics);
    }

    [Fact]
    public async Task TheSnapshotsOwnFile_IsReturned_EvenWhenTheWriteFormatIsNoLongerOneAFileCanBeWrittenIn()
    {
        var table = await CreateAsync(3);
        var first = await table.ComputePartitionStatisticsAsync(retry: Retry);
        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id),
            new PropertiesUpdate(await MetadataAsync()).Set("write.format.default", "orc").Apply());

        var again = await table.ComputePartitionStatisticsAsync(retry: Retry);

        Assert.Equal(PartitionStatisticsComputation.Existing, again.Computation);
        Assert.Equal(first.StatisticsFile, again.StatisticsFile);
        // A new file is refused, as Java refuses it.
        await table.AppendAsync([RowLevelRows.Batch([(100, "x", 0)])]);
        var e = await Assert.ThrowsAsync<NotSupportedException>(() => table.ComputePartitionStatisticsAsync(retry: Retry));
        Assert.Equal("Cannot write using unregistered internal data format: ORC", e.Message);
    }

    [Fact]
    public async Task TheFileGoesUnderWriteMetadataPath_InAMetastoreCatalog()
    {
        // As Java's metastore catalogs place it (#1172). FileSystemCatalog, as Java's Hadoop catalog, refuses the
        // property: WriteMetadataPathTests.
        string elsewhere = Path.Combine(_warehouse, "elsewhere", "meta");
        string location = new Uri(elsewhere).AbsoluteUri + "/";
        var resolver = TestResolvers.For(new LocalTableFileSystem(_warehouse));
        var catalog = TestCatalogs.InMemory(new Uri(Path.Combine(_warehouse, "wh")).AbsoluteUri, resolver);
        await catalog.CreateNamespaceAsync(_id.Namespace);
        var properties = TestCatalogs.FormatVersion(3).ToDictionary(p => p.Key, p => p.Value);
        properties["write.metadata.path"] = location;
        await catalog.CreateTableAsync(
            _id, RowLevelRows.Schema(withP: true), new PartitionSpec(0, [new PartitionField(3, 1000, "p", Transform.Identity)]),
            properties: properties);
        var table = new IcebergTable(catalog, _id, resolver);
        for (int i = 1; i <= 2; i++)
            await table.AppendAsync([RowLevelRows.Batch([(i, $"v{i}", i % 2)])]);

        var result = await table.ComputePartitionStatisticsAsync(retry: Retry);

        string written = new Uri(result.StatisticsFile!.StatisticsPath).LocalPath;
        Assert.Equal(Path.GetFullPath(elsewhere), Path.GetDirectoryName(written));
        Assert.True(File.Exists(written));
        Assert.Equal(2, (await table.ReadPartitionStatisticsAsync()).Count);
        Assert.False(Directory.Exists(Path.Combine(_warehouse, "wh", "db", "t", "metadata")));
    }

    [Fact]
    public async Task UpdatePartitionStatistics_ReplacesEveryFileASnapshotHad()
    {
        await CreateAsync(3, files: 2);
        var md = await MetadataAsync();
        var ids = md.Snapshots.OrderBy(s => s.SequenceNumber).Select(s => s.SnapshotId).ToList();
        PartitionStatisticsFile File(int i, string name) => new(ids[i], $"file:/stats/{name}", 10);
        // Metadata from elsewhere may list several files for one snapshot.
        var several = md with { PartitionStatistics = [File(1, "a"), File(0, "b"), File(1, "c")] };

        var set = new UpdatePartitionStatistics(several).Set(File(1, "d")).Apply();

        Assert.Equal(["d", "b"], set.PartitionStatistics!.Select(f => f.StatisticsPath[^1..]));
        // So the change is one a REST server can be sent.
        Assert.Contains(TableCommit.Diff(several, set).Updates, u => u is TableUpdate.SetPartitionStatistics);
    }

    // ── The file codecs ──

    public static TheoryData<FileFormat, int> Codecs() => new()
    {
        { FileFormat.Parquet, 2 }, { FileFormat.Parquet, 3 }, { FileFormat.Avro, 2 }, { FileFormat.Avro, 3 },
    };

    private static readonly StructType EveryType = new(
    [
        new NestedField(1000, "b", IcebergType.Boolean, false),
        new NestedField(1001, "i", IcebergType.Int, false),
        new NestedField(1002, "l", IcebergType.Long, false),
        new NestedField(1003, "f", IcebergType.Float, false),
        new NestedField(1004, "d", IcebergType.Double, false),
        new NestedField(1005, "dec", new DecimalType(9, 2), false),
        new NestedField(1006, "dec38", new DecimalType(38, 10), false),
        new NestedField(1007, "date", IcebergType.Date, false),
        new NestedField(1008, "time", IcebergType.Time, false),
        new NestedField(1009, "ts", IcebergType.Timestamp, false),
        new NestedField(1010, "tstz", IcebergType.Timestamptz, false),
        new NestedField(1011, "tsns", IcebergType.TimestampNs, false),
        new NestedField(1012, "s", IcebergType.String, false),
        new NestedField(1013, "u", IcebergType.Uuid, false),
        new NestedField(1014, "fx", new FixedType(3), false),
        new NestedField(1015, "bin", IcebergType.Binary, false),
    ]);

    private static PartitionData Tuple(params object?[] values) =>
        new(EveryType.Fields.Select((f, i) => new PartitionValue(f.Id, f.Name, f.Type, values[i])).ToList());

    [Theory]
    [MemberData(nameof(Codecs))]
    public async Task EveryPartitionType_RoundTrips(FileFormat format, int formatVersion)
    {
        var rows = new List<PartitionStatistics>
        {
            new(Tuple(true, 1, 2L, 1.5f, -2.25, new BigInteger(12345), BigInteger.Parse("-123456789012345678901234567890"),
                    19000, 3_600_000_000L, 1_700_000_000_000_000L, -5L, 1_700_000_000_000_000_123L, "héllo",
                    Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"), new byte[] { 1, 2, 3 }, new byte[] { 0, 255 }),
                3, 10, 2, 100, 4, 1, 5, 2, 7, 1_700_000_000_000, 99, formatVersion >= 3 ? 3 : 0),
            new(Tuple(new object?[EveryType.Fields.Count]), 0, 0, 0, 0, 0, 0, 0, 0, null, null, null, 0),
        };
        var schema = PartitionStatisticsSchema.For(EveryType, formatVersion);
        var fs = new LocationFileSystem(Resolver);
        string path = StorageLocation.Parse(new Uri(_warehouse).AbsoluteUri).Combine("stats." + format.ToString().ToLowerInvariant()).ToString();

        long size = await PartitionStatisticsFiles.WriteFileAsync(fs, path, format, schema, rows, default);
        var read = await PartitionStatisticsFiles.ReadFileAsync(fs, path, schema, default);

        Assert.Equal(new FileInfo(new Uri(path).LocalPath).Length, size);
        Assert.Equal(rows.Count, read.Count);
        for (int i = 0; i < rows.Count; i++)
        {
            Assert.Equal(rows[i].Partition, read[i].Partition);
            Assert.Equal(rows[i] with { Partition = read[i].Partition }, read[i]);
        }
    }

    [Theory]
    [InlineData(FileFormat.Parquet)]
    [InlineData(FileFormat.Avro)]
    public async Task AFileWrittenBeforeAnUpgrade_ReadsWithNoDeletionVectors(FileFormat format)
    {
        var type = new StructType([new NestedField(1000, "p", IcebergType.Int, false)]);
        var row = new PartitionStatistics(new PartitionData([new PartitionValue(1000, "p", IcebergType.Int, 1)]),
            0, 10, 1, 100, 2, 1, 0, 0, null, 5, 6, 0);
        var fs = new LocationFileSystem(Resolver);
        string path = StorageLocation.Parse(new Uri(_warehouse).AbsoluteUri).Combine("old." + format.ToString().ToLowerInvariant()).ToString();
        await PartitionStatisticsFiles.WriteFileAsync(fs, path, format, PartitionStatisticsSchema.For(type, 2), [row], default);

        var read = Assert.Single(await PartitionStatisticsFiles.ReadFileAsync(fs, path, PartitionStatisticsSchema.For(type, 3), default));

        Assert.Equal(row, read);
        Assert.Equal(0, read.DvCount);
    }

    /// <summary>A file without the data counts every format version requires is refused, not read as zeros; as the
    /// base of an incremental compute, it means a full compute.</summary>
    [Theory]
    [InlineData(FileFormat.Parquet)]
    [InlineData(FileFormat.Avro)]
    public async Task AFileWithoutTheRequiredDataCounts_IsRefused_AndAsABaseMeansAFullCompute(FileFormat format)
    {
        var table = await CreateAsync(3);
        var md = await MetadataAsync();
        var full = PartitionStatisticsSchema.For(md);
        var partial = new Schema(full.SchemaId, full.Fields.Where(f =>
            f.Id is not (PartitionStatisticsSchema.DataRecordCountId or PartitionStatisticsSchema.DataFileCountId)).ToList());
        var oldest = md.Snapshots.OrderBy(s => s.SequenceNumber).First();
        var row = new PartitionStatistics(new PartitionData([new PartitionValue(1000, "p", IcebergType.Int, 1)]),
            0, 2, 1, 100, 0, 0, 0, 0, null, oldest.TimestampMs, oldest.SnapshotId, 0);
        var fs = new LocationFileSystem(Resolver);
        string path = StorageLocation.Parse(new Uri(_warehouse).AbsoluteUri)
            .Combine("partial." + format.ToString().ToLowerInvariant()).ToString();
        long size = await PartitionStatisticsFiles.WriteFileAsync(fs, path, format, partial, [row], default);

        await Assert.ThrowsAsync<InvalidDataException>(() => PartitionStatisticsFiles.ReadFileAsync(fs, path, full, default));

        await _catalog.CommitTableAsync(await _catalog.LoadTableAsync(_id),
            new UpdatePartitionStatistics(md).Set(new PartitionStatisticsFile(oldest.SnapshotId, path, size)).Apply());
        var result = await table.ComputePartitionStatisticsAsync(retry: Retry);
        Assert.Equal(PartitionStatisticsComputation.Full, result.Computation);
        Assert.Equal(
            ["p=0 spec=0 data=4/2 pos=0/0 eq=0/0 dv=0 total=null", "p=1 spec=0 data=4/2 pos=0/0 eq=0/0 dv=0 total=null"],
            (await table.ReadPartitionStatisticsAsync()).Select(Show));
    }

    private sealed class RaceOnCommitCatalog(ICatalog inner, int commit, Func<ICatalog, Task> rival)
        : ValidatingCatalog(inner, null)
    {
        private int _commits;

        public override async Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        {
            if (++_commits == commit)
                await rival(Inner);
            return await Inner.CommitTableAsync(baseTable, newMetadata, ct);
        }
    }

    /// <summary>Runs <paramref name="rival"/> (which may throw) before the <paramref name="load"/>th load of the table.</summary>
    private sealed class RaceOnLoadCatalog(ICatalog inner, int load, Func<ICatalog, Task> rival) : ValidatingCatalog(inner, null)
    {
        private int _loads;

        public override async Task<Table> LoadTableAsync(TableIdentifier identifier, CancellationToken ct = default)
        {
            if (++_loads == load)
                await rival(Inner);
            return await Inner.LoadTableAsync(identifier, ct);
        }
    }

    private sealed class FailingCatalog(ICatalog inner, Exception failure) : ValidatingCatalog(inner, null)
    {
        public override Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default) =>
            throw failure;
    }
}
