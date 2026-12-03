// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Deletes;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Puffin;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="IcebergDeletionVectorWriter"/> over tables committed here, read back through EW's planner and reader. The
/// merge and supersede rules are the ones Spark 4.1 / Iceberg 1.12 was seen to follow (#1103).
/// </summary>
public sealed class IcebergDeletionVectorWriterTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-dvw-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly ITableFileSystem _fs;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    // The data files in the order they were appended: the first holds the lowest ids.
    private readonly List<string> _appended = new();

    public IcebergDeletionVectorWriterTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        _fs = new LocationFileSystem(_catalog.Resolver);
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    [Fact]
    public async Task EveryDataFilesDvGoesInOnePuffinFile()
    {
        var table = await CreateAsync(3, 20, 20);
        var tasks = await TasksAsync(table);
        Assert.Equal(2, tasks.Count);

        var writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(tasks[0], [3, 1, 3]);
        writer.Delete(tasks[1], 19);
        writer.Delete(tasks[0], 0);
        var result = await writer.CompleteAsync();

        Assert.Empty(result.RewrittenDeleteFiles);
        Assert.Equal(tasks.Select(t => t.File.FilePath), result.ReferencedDataFiles);
        Assert.Equal(2, result.DeleteFiles.Count);
        Assert.Single(result.DeleteFiles.Select(d => d.FilePath).Distinct());
        string puffinPath = result.DeleteFiles[0].FilePath;
        Assert.EndsWith("-deletes.puffin", puffinPath);
        Assert.StartsWith(table.Metadata.Location.TrimEnd('/') + "/data/", puffinPath);

        for (int i = 0; i < 2; i++)
        {
            var dv = result.DeleteFiles[i];
            Assert.Equal((FileContent.PositionDeletes, FileFormat.Puffin), (dv.Content, dv.FileFormat));
            Assert.Equal(tasks[i].File.FilePath, dv.ReferencedDataFile);
            Assert.Equal((tasks[i].SpecId, tasks[i].File.Partition), (dv.SpecId, dv.Partition));
            Assert.Null(dv.LowerBounds);
        }
        Assert.Equal([3L, 1L], result.DeleteFiles.Select(d => d.RecordCount));
        Assert.Equal(new FileInfo(LocalPath(puffinPath)).Length, result.DeleteFiles[0].FileSizeInBytes);

        await using (var puffin = new PuffinReader(await _fs.OpenReadAsync(puffinPath)))
        {
            var footer = await puffin.ReadFileMetadataAsync();
            Assert.StartsWith("EngineeredWood", footer.Properties["created-by"]);
            Assert.Equal(2, footer.Blobs.Count);
            for (int i = 0; i < 2; i++)
            {
                var blob = footer.Blobs[i];
                Assert.Equal(("deletion-vector-v1", -1L, -1L, (string?)null), (blob.Type, blob.SnapshotId, blob.SequenceNumber, blob.CompressionCodec));
                Assert.Equal([int.MaxValue - 2], blob.Fields);
                Assert.Equal((result.DeleteFiles[i].ContentOffset, result.DeleteFiles[i].ContentSizeInBytes), ((long?)blob.Offset, (long?)blob.Length));
                Assert.Equal(tasks[i].File.FilePath, blob.Properties["referenced-data-file"]);
                Assert.Equal(result.DeleteFiles[i].RecordCount.ToString(System.Globalization.CultureInfo.InvariantCulture), blob.Properties["cardinality"]);
            }
        }

        var first = await DeletionVectors.ReadAsync(result.DeleteFiles[0], tasks[0].File.FilePath, _catalog.Resolver, default);
        Assert.Equal([0L, 1L, 3L], first.ToArray());

        table = await CommitAsync(table, result);
        var ids = await IdsAsync(table);
        Assert.Equal(Enumerable.Range(0, 40).Select(i => (long)i).Except([0L, 1, 3, 39]), ids);
    }

    [Fact]
    public async Task ASecondDeleteMergesTheDvAndSupersedesIt()
    {
        var table = await CreateAsync(3, 20);
        var writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        writer.Delete((await TasksAsync(table)).Single(), [2, 5]);
        var firstResult = await writer.CompleteAsync();
        table = await CommitAsync(table, firstResult);

        var task = (await TasksAsync(table)).Single();
        Assert.Single(task.Deletes);
        writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(task, [5, 7]);
        var second = await writer.CompleteAsync();

        var dv = Assert.Single(second.DeleteFiles);
        Assert.Equal(3, dv.RecordCount);
        var old = Assert.Single(second.RewrittenDeleteFiles);
        Assert.Equal((firstResult.DeleteFiles[0].FilePath, firstResult.DeleteFiles[0].ContentOffset), (old.FilePath, old.ContentOffset));

        table = await CommitAsync(table, second);
        var after = (await TasksAsync(table)).Single();
        Assert.Equal(dv.FilePath, Assert.Single(after.Deletes).File.FilePath);
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i).Except([2L, 5, 7]), await IdsAsync(table));
    }

    /// <summary>
    /// After a v2 table is upgraded, a data file's first DV takes in its v2 position deletes. Its file-scoped delete file
    /// is superseded; the partition-scoped one, which also deletes from another file, stays, and the DV takes
    /// precedence over it for this file only.
    /// </summary>
    [Fact]
    public async Task AFirstDvAfterAnUpgradeTakesInV2PositionDeletes()
    {
        var table = await CreateAsync(2, 10, 10);
        var files = (await TasksAsync(table)).Select(t => t.File).ToList();
        string a = files[0].FilePath, b = files[1].FilePath;
        var fileScoped = await WritePositionDeletesAsync("file-scoped", files[0], [(a, 1), (a, 2)], fileScoped: true);
        var partitionScoped = await WritePositionDeletesAsync("partition-scoped", files[0], [(a, 0), (b, 4)], fileScoped: false);
        table = await new RowDelta(_catalog.Resolver).BasedOn(table.Metadata)
            .AddDeletes(fileScoped).AddDeletes(partitionScoped).CommitAsync(_catalog, _id);
        table = await _catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(table.Metadata, 3));

        var tasks = await TasksAsync(table);
        Assert.Equal(2, tasks.Single(t => t.File.FilePath == a).Deletes.Count);
        var writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(tasks.Single(t => t.File.FilePath == a), [2, 9]);
        var result = await writer.CompleteAsync();

        var dv = Assert.Single(result.DeleteFiles);
        var merged = await DeletionVectors.ReadAsync(dv, a, _catalog.Resolver, default);
        Assert.Equal([0L, 1L, 2L, 9L], merged.ToArray());
        Assert.Equal(fileScoped.FilePath, Assert.Single(result.RewrittenDeleteFiles).FilePath);

        table = await CommitAsync(table, result);
        var after = await TasksAsync(table);
        Assert.Equal(dv.FilePath, Assert.Single(after.Single(t => t.File.FilePath == a).Deletes).File.FilePath);
        Assert.Equal(partitionScoped.FilePath, Assert.Single(after.Single(t => t.File.FilePath == b).Deletes).File.FilePath);
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i).Except([0L, 1, 2, 9, 14]), await IdsAsync(table));
    }

    /// <summary>
    /// A filtered plan may leave off a position-delete file whose stored rows' metrics rule the filter out (#1112
    /// review). The writer still takes that file's rows in, and supersedes it, so they stay deleted.
    /// </summary>
    [Fact]
    public async Task DeletesAFilteredPlanLeftOffAreStillTakenIn()
    {
        var table = await CreateAsync(2, 10);
        var data = (await TasksAsync(table)).Single().File;
        // Deletes the row with id 1 (position 1), and carries that row's id bounds, as a file storing the deleted
        // rows does.
        var deletes = await WritePositionDeletesAsync("with-rows", data, [(data.FilePath, 1)], fileScoped: true);
        deletes = deletes with
        {
            LowerBounds = WithIdBound(deletes.LowerBounds!),
            UpperBounds = WithIdBound(deletes.UpperBounds!),
        };
        table = await new RowDelta(_catalog.Resolver).BasedOn(table.Metadata).AddDeletes(deletes).CommitAsync(_catalog, _id);
        table = await _catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(table.Metadata, 3));

        var filtered = await new TableScan(table.Metadata, _catalog.Resolver)
            .Filter(EngineeredWood.Expressions.Expressions.Equal("id", 5L)).PlanFilesAsync();
        var task = Assert.Single(filtered.Tasks);
        Assert.Empty(task.Deletes); // the planner pruned the delete file by its id bounds

        var writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(task, 5);
        // A plan of the same snapshot that lists the delete file is accepted beside the one that left it off.
        var unfiltered = (await TasksAsync(table)).Single();
        Assert.Single(unfiltered.Deletes);
        writer.Delete(unfiltered, 6);
        var result = await writer.CompleteAsync();

        var dv = Assert.Single(result.DeleteFiles);
        var merged = await DeletionVectors.ReadAsync(dv, data.FilePath, _catalog.Resolver, default);
        Assert.Equal([1L, 5L, 6L], merged.ToArray());
        Assert.Equal(deletes.FilePath, Assert.Single(result.RewrittenDeleteFiles).FilePath);
        table = await CommitAsync(table, result);
        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i).Except([1L, 5, 6]), await IdsAsync(table));
    }

    /// <summary>A writer of an older snapshot merges that snapshot's deletes, not the current one's.</summary>
    [Fact]
    public async Task TheWritersSnapshotIsTheOneWhoseDeletesItMerges()
    {
        var table = await CreateAsync(3, 10);
        long before = table.Metadata.CurrentSnapshotId!.Value;
        var first = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        first.Delete((await TasksAsync(table)).Single(), 2);
        table = await CommitAsync(table, await first.CompleteAsync());

        var older = (await new TableScan(table.Metadata, _catalog.Resolver).UseSnapshot(before).PlanFilesAsync()).Tasks.Single();
        var writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver, snapshotId: before);
        writer.Delete(older, 3);
        var result = await writer.CompleteAsync();

        Assert.Equal(1, Assert.Single(result.DeleteFiles).RecordCount);
        Assert.Empty(result.RewrittenDeleteFiles);
    }

    [Fact]
    public async Task NothingDeletedWritesNothing()
    {
        var table = await CreateAsync(3, 5);
        var writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        writer.Delete((await TasksAsync(table)).Single(), []);
        var result = await writer.CompleteAsync();

        Assert.Equal((0, 0, 0), (result.DeleteFiles.Count, result.RewrittenDeleteFiles.Count, result.ReferencedDataFiles.Count));
        Assert.Empty(Directory.EnumerateFiles(_warehouse, "*.puffin", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task WhatTheWriterRefuses()
    {
        var v2 = await CreateAsync(2, 5);
        Assert.Throws<NotSupportedException>(() => new IcebergDeletionVectorWriter(v2.Metadata, _catalog.Resolver));

        var table = await _catalog.CommitTableAsync(v2, TestCatalogs.UpgradedTo(v2.Metadata, 3));
        var task = (await TasksAsync(table)).Single();
        var writer = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Delete(task, 5));
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Delete(task, -1));
        Assert.Throws<ArgumentException>(() => writer.Delete(task with { File = task.File with { Content = FileContent.PositionDeletes } }, 0));

        Assert.Throws<ArgumentException>(() => new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver, snapshotId: 12345));

        writer.Delete(task, 0);
        // A later task for the file with another spec or data sequence number was planned on another snapshot.
        Assert.Throws<ArgumentException>(() => writer.Delete(task with { SpecId = task.SpecId + 1 }, 1));
        Assert.Throws<ArgumentException>(() => writer.Delete(task with { DataSequenceNumber = task.DataSequenceNumber + 1 }, 1));
        await writer.CompleteAsync();
        int puffins = Directory.EnumerateFiles(_warehouse, "*.puffin", SearchOption.AllDirectories).Count();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await writer.CompleteAsync());
        Assert.Throws<InvalidOperationException>(() => writer.Delete(task, 1));

        // A task listing a delete file the writer's snapshot does not have was planned on another snapshot.
        var dv = new DataFile { Content = FileContent.PositionDeletes, FilePath = "x.puffin", FileFormat = FileFormat.Puffin, RecordCount = 1, FileSizeInBytes = 1, ReferencedDataFile = task.File.FilePath, ContentOffset = 4, ContentSizeInBytes = 20 };
        var other = new IcebergDeletionVectorWriter(table.Metadata, _catalog.Resolver);
        other.Delete(task with { Deletes = [new ScanDeleteFile(dv, 0, 9)] }, 1);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await other.CompleteAsync());
        Assert.Equal(puffins, Directory.EnumerateFiles(_warehouse, "*.puffin", SearchOption.AllDirectories).Count());
    }

    private async Task<Table> CreateAsync(int formatVersion, params int[] fileSizes)
    {
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, WriterRows.Schema(), PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(formatVersion));
        var facade = new IcebergTable(_catalog, _id, _catalog.Resolver);
        Table? table = null;
        int start = 0;
        foreach (int size in fileSizes)
        {
            var appended = await facade.AppendAsync([WriterRows.Batch(start, size)]);
            _appended.AddRange(appended.AddedFiles.Select(f => f.FilePath));
            table = appended.Table;
            start += size;
        }
        return table!;
    }

    private async Task<List<FileScanTask>> TasksAsync(Table table) =>
        (await new TableScan(table.Metadata, _catalog.Resolver).PlanFilesAsync()).Tasks
            .OrderBy(t => _appended.IndexOf(t.File.FilePath)).ToList();

    private Task<Table> CommitAsync(Table table, DeleteWriteResult result)
    {
        var delta = new RowDelta(_catalog.Resolver).BasedOn(table.Metadata);
        foreach (var dv in result.DeleteFiles)
            delta.AddDeletes(dv);
        foreach (var old in result.RewrittenDeleteFiles)
            delta.RemoveDeletes(old);
        return delta.CommitAsync(_catalog, _id);
    }

    private async Task<List<long>> IdsAsync(Table table)
    {
        var plan = await new TableScan(table.Metadata, _catalog.Resolver).PlanFilesAsync();
        var ids = new List<long>();
        await foreach (var batch in new IcebergTableReader(table.Metadata, _catalog.Resolver).ReadAsync(plan))
        {
            using (batch)
            {
                var column = (Int64Array)batch.Column("id");
                for (int i = 0; i < batch.Length; i++)
                    ids.Add(column.GetValue(i)!.Value);
            }
        }
        ids.Sort();
        return ids;
    }

    /// <summary>
    /// A v2 position-delete file, as Spark writes one: file-scoped ones name their data file by equal <c>file_path</c>
    /// bounds and carry no <c>referenced_data_file</c>.
    /// </summary>
    private async Task<DataFile> WritePositionDeletesAsync(
        string name, DataFile dataFile, (string Path, long Position)[] rows, bool fileScoped)
    {
        string location = dataFile.FilePath.Substring(0, dataFile.FilePath.LastIndexOf('/')) + $"/{name}-deletes.parquet";
        var paths = new StringArray.Builder();
        var positions = new Int64Array.Builder();
        foreach (var (path, position) in rows)
        {
            paths.Append(path);
            positions.Append(position);
        }
        var batch = new RecordBatch(
            new Apache.Arrow.Schema([Field("file_path", A.StringType.Default, 2147483546), Field("pos", A.Int64Type.Default, 2147483545)], null),
            [paths.Build(), positions.Build()], rows.Length);
        await using (var writer = new ParquetFileWriter(await _fs.CreateAsync(location)))
        {
            await writer.WriteBatchAsync(batch);
            await writer.CloseAsync();
        }

        byte[] pathBytes = System.Text.Encoding.UTF8.GetBytes(dataFile.FilePath);
        return new DataFile
        {
            Content = FileContent.PositionDeletes,
            FilePath = location,
            FileFormat = FileFormat.Parquet,
            RecordCount = rows.Length,
            FileSizeInBytes = new FileInfo(LocalPath(location)).Length,
            SpecId = dataFile.SpecId,
            Partition = dataFile.Partition,
            LowerBounds = fileScoped ? new Dictionary<int, byte[]> { [2147483546] = pathBytes } : null,
            UpperBounds = fileScoped ? new Dictionary<int, byte[]> { [2147483546] = pathBytes } : null,
        };
    }

    private static Dictionary<int, byte[]> WithIdBound(IReadOnlyDictionary<int, byte[]> bounds)
    {
        var result = bounds.ToDictionary(kv => kv.Key, kv => kv.Value);
        result[1] = BitConverter.GetBytes(1L);
        return result;
    }

    private string LocalPath(string location) =>
        Path.Combine(_warehouse, location.Substring(location.IndexOf("/db/", StringComparison.Ordinal) + 1));

    private static Field Field(string name, A.IArrowType type, int id) =>
        new(name, type, false, [new KeyValuePair<string, string>("PARQUET:field_id", id.ToString(System.Globalization.CultureInfo.InvariantCulture))]);
}
