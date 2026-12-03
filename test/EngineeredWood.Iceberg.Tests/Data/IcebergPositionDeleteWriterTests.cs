// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// <see cref="IcebergPositionDeleteWriter"/> over v2 tables committed here, read back through EW's planner and reader.
/// The file layout, metrics and merge rules are the ones Spark 4.1 / Iceberg 1.12 was seen to follow (#1104).
/// </summary>
public sealed class IcebergPositionDeleteWriterTests : IDisposable
{
    private const int FilePathId = 2147483546;
    private const int PosId = 2147483545;

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-pdw-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly ITableFileSystem _fs;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    // The data files in the order they were appended: the first holds the lowest ids.
    private readonly List<string> _appended = new();

    public IcebergPositionDeleteWriterTests()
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
    public async Task EachDataFileGetsOneFileScopedDeleteFile()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 20, 20);
        var tasks = await TasksAsync(table);
        Assert.Equal(2, tasks.Count);

        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(tasks[0], [3, 1, 3]);
        writer.Delete(tasks[1], 19);
        writer.Delete(tasks[0], 0);
        var result = await writer.CompleteAsync();

        Assert.Empty(result.RewrittenDeleteFiles);
        Assert.Equal(tasks.Select(t => t.File.FilePath), result.ReferencedDataFiles);
        Assert.Equal(2, result.DeleteFiles.Count);
        Assert.Equal(2, result.DeleteFiles.Select(d => d.FilePath).Distinct().Count());

        long[][] expected = [[0, 1, 3], [19]];
        for (int i = 0; i < 2; i++)
        {
            var d = result.DeleteFiles[i];
            string dataPath = tasks[i].File.FilePath;
            Assert.Equal((FileContent.PositionDeletes, FileFormat.Parquet), (d.Content, d.FileFormat));
            Assert.EndsWith("-deletes.parquet", d.FilePath);
            Assert.StartsWith(table.Metadata.Location.TrimEnd('/') + "/data/", d.FilePath);
            Assert.Equal((tasks[i].SpecId, tasks[i].File.Partition), (d.SpecId, d.Partition));
            Assert.Equal(expected[i].Length, d.RecordCount);
            Assert.Equal(new FileInfo(LocalPath(d.FilePath)).Length, d.FileSizeInBytes);

            // Java's PositionDeleteWriter: no referenced_data_file on v2; the file is scoped by equal file_path bounds.
            Assert.Null(d.ReferencedDataFile);
            Assert.Equal(dataPath, DeleteIndex.ReferencedDataFile(d));
            Assert.Equal(System.Text.Encoding.UTF8.GetBytes(dataPath), d.LowerBounds![FilePathId]);
            Assert.Equal(expected[i][0], BinaryPrimitives.ReadInt64LittleEndian(d.LowerBounds[PosId]));
            Assert.Equal(expected[i][^1], BinaryPrimitives.ReadInt64LittleEndian(d.UpperBounds![PosId]));
            // MetricsUtil.copyWithoutFieldCounts: sizes and bounds, no counts.
            Assert.Equal([FilePathId, PosId], d.ColumnSizes!.Keys.OrderByDescending(k => k));
            Assert.True(d.ValueCounts is null || d.ValueCounts.Count == 0);
            Assert.True(d.NullValueCounts is null || d.NullValueCounts.Count == 0);

            Assert.Equal(expected[i].Select(p => (dataPath, p)), await RowsAsync(d.FilePath));
        }

        table = await CommitAsync(table, result);
        Assert.Equal(Enumerable.Range(0, 40).Select(i => (long)i).Except([0L, 1, 3, 39]), await IdsAsync(table));
    }

    [Fact]
    public async Task TheFileHasTheReservedColumnsRequiredAndNoRowColumn()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 5);
        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        writer.Delete((await TasksAsync(table)).Single(), 2);
        var d = Assert.Single((await writer.CompleteAsync()).DeleteFiles);

        using var reader = new ParquetFileReader(await _fs.OpenReadAsync(d.FilePath), ownsFile: true);
        var columns = (await reader.GetSchemaAsync()).Root.Children;
        Assert.Equal([("file_path", (int?)FilePathId), ("pos", PosId)], columns.Select(c => (c.Name, c.FieldId)));
        Assert.All(columns, c => Assert.Equal(FieldRepetitionType.Required, c.Element.RepetitionType));
    }

    /// <summary>
    /// A <c>write.delete.parquet.*</c> property overrides its <c>write.parquet.*</c> one for delete files, and an invalid
    /// one is reported under its own name, not the data property's (#1113 review).
    /// </summary>
    [Fact]
    public async Task DeleteParquetPropertiesOverrideAndAreReportedByTheirOwnName()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 5);
        var properties = table.Metadata.Properties.ToDictionary(kv => kv.Key, kv => kv.Value);
        properties["write.parquet.compression-codec"] = "zstd";
        properties["write.delete.parquet.compression-codec"] = "snappy";
        var writer = new IcebergPositionDeleteWriter(table.Metadata with { Properties = properties }, _catalog.Resolver);
        writer.Delete((await TasksAsync(table)).Single(), 2);
        var d = Assert.Single((await writer.CompleteAsync()).DeleteFiles);
        using (var reader = new ParquetFileReader(await _fs.OpenReadAsync(d.FilePath), ownsFile: true))
        {
            var footer = await reader.ReadMetadataAsync();
            Assert.All(footer.RowGroups.SelectMany(g => g.Columns), c => Assert.Equal(EngineeredWood.Compression.CompressionCodec.Snappy, c.MetaData!.Codec));
        }

        properties["write.delete.parquet.compression-codec"] = "bad";
        var codec = Assert.Throws<NotSupportedException>(() =>
            new IcebergPositionDeleteWriter(table.Metadata with { Properties = properties }, _catalog.Resolver));
        Assert.StartsWith("write.delete.parquet.compression-codec is 'bad'", codec.Message);

        properties["write.delete.parquet.compression-codec"] = "snappy";
        properties["write.delete.parquet.page-size-bytes"] = "-1";
        var size = Assert.Throws<ArgumentException>(() =>
            new IcebergPositionDeleteWriter(table.Metadata with { Properties = properties }, _catalog.Resolver));
        Assert.StartsWith("write.delete.parquet.page-size-bytes is '-1'", size.Message);
    }

    /// <summary>
    /// Spark puts a delete file in its data file's partition directory (Java's
    /// <c>OutputFileFactory.newOutputFile(spec, partition)</c>), and records the data file's partition.
    /// </summary>
    [Fact]
    public async Task APartitionedFilesDeletesGoInItsPartitionDirectory()
    {
        var spec = new PartitionSpec(0, [new PartitionField(1, 1000, "id_trunc", Transform.Truncate(10))]);
        var table = await CreateAsync(2, spec, 20);
        var tasks = await TasksAsync(table);
        Assert.Equal(2, tasks.Count);

        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        foreach (var task in tasks)
            writer.Delete(task, 0);
        var result = await writer.CompleteAsync();

        Assert.Equal(2, result.DeleteFiles.Count);
        foreach (var (task, d) in tasks.Zip(result.DeleteFiles, (t, d) => (t, d)))
        {
            string directory = task.File.FilePath.Substring(0, task.File.FilePath.LastIndexOf('/'));
            Assert.Matches("/data/id_trunc=(0|10)$", directory);
            Assert.Equal(directory, d.FilePath.Substring(0, d.FilePath.LastIndexOf('/')));
            Assert.Equal(task.File.Partition, d.Partition);
        }

        table = await CommitAsync(table, result);
        Assert.Equal(18, (await IdsAsync(table)).Count);
    }

    /// <summary>
    /// A second delete on the same data file writes one file with both deletes' rows and supersedes the first, as
    /// Spark was seen to (<c>removed-position-delete-files 1</c>).
    /// </summary>
    [Fact]
    public async Task ASecondDeleteMergesTheFileScopedFileAndSupersedesIt()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 20);
        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        writer.Delete((await TasksAsync(table)).Single(), [2, 5]);
        var firstResult = await writer.CompleteAsync();
        table = await CommitAsync(table, firstResult);

        var task = (await TasksAsync(table)).Single();
        Assert.Single(task.Deletes);
        writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(task, [5, 7]);
        var second = await writer.CompleteAsync();

        var d = Assert.Single(second.DeleteFiles);
        Assert.Equal(3, d.RecordCount);
        Assert.Equal([2L, 5, 7], (await RowsAsync(d.FilePath)).Select(r => r.Position));
        Assert.Equal(firstResult.DeleteFiles[0].FilePath, Assert.Single(second.RewrittenDeleteFiles).FilePath);

        table = await CommitAsync(table, second);
        var after = (await TasksAsync(table)).Single();
        Assert.Equal(d.FilePath, Assert.Single(after.Deletes).File.FilePath);
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i).Except([2L, 5, 7]), await IdsAsync(table));
    }

    /// <summary>
    /// A partition-scoped delete file may delete rows of other files: it stays, and its rows are not copied into the
    /// new file. A file-scoped one with a <c>referenced_data_file</c> is merged as one scoped by bounds is.
    /// </summary>
    [Fact]
    public async Task APartitionScopedFileStaysAndIsNotCopied()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 10, 10);
        var files = (await TasksAsync(table)).Select(t => t.File).ToList();
        string a = files[0].FilePath, b = files[1].FilePath;
        var fileScoped = (await WritePositionDeletesAsync("file-scoped", files[0], [(a, 1), (a, 2)], fileScoped: false))
            with { ReferencedDataFile = a };
        var partitionScoped = await WritePositionDeletesAsync("partition-scoped", files[0], [(a, 0), (b, 4)], fileScoped: false);
        table = await new RowDelta(_catalog.Resolver).BasedOn(table.Metadata)
            .AddDeletes(fileScoped).AddDeletes(partitionScoped).CommitAsync(_catalog, _id);

        var tasks = await TasksAsync(table);
        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(tasks.Single(t => t.File.FilePath == a), [2, 9]);
        var result = await writer.CompleteAsync();

        var d = Assert.Single(result.DeleteFiles);
        Assert.Equal([1L, 2, 9], (await RowsAsync(d.FilePath)).Select(r => r.Position));
        Assert.Equal(fileScoped.FilePath, Assert.Single(result.RewrittenDeleteFiles).FilePath);

        table = await CommitAsync(table, result);
        var after = await TasksAsync(table);
        Assert.Equal(
            new[] { d.FilePath, partitionScoped.FilePath }.OrderBy(p => p),
            after.Single(t => t.File.FilePath == a).Deletes.Select(x => x.File.FilePath).OrderBy(p => p));
        Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i).Except([0L, 1, 2, 9, 14]), await IdsAsync(table));
    }

    /// <summary>
    /// A filtered plan may leave off a position-delete file whose stored rows' metrics rule the filter out. The writer
    /// still takes that file's rows in, and supersedes it, so they stay deleted.
    /// </summary>
    [Fact]
    public async Task DeletesAFilteredPlanLeftOffAreStillTakenIn()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 10);
        var data = (await TasksAsync(table)).Single().File;
        var deletes = await WritePositionDeletesAsync("with-rows", data, [(data.FilePath, 1)], fileScoped: true);
        deletes = deletes with
        {
            LowerBounds = WithIdBound(deletes.LowerBounds!),
            UpperBounds = WithIdBound(deletes.UpperBounds!),
        };
        table = await new RowDelta(_catalog.Resolver).BasedOn(table.Metadata).AddDeletes(deletes).CommitAsync(_catalog, _id);

        var filtered = await new TableScan(table.Metadata, _catalog.Resolver)
            .Filter(EngineeredWood.Expressions.Expressions.Equal("id", 5L)).PlanFilesAsync();
        var task = Assert.Single(filtered.Tasks);
        Assert.Empty(task.Deletes); // the planner pruned the delete file by its id bounds

        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        writer.Delete(task, 5);
        var result = await writer.CompleteAsync();

        var d = Assert.Single(result.DeleteFiles);
        Assert.Equal([1L, 5], (await RowsAsync(d.FilePath)).Select(r => r.Position));
        Assert.Equal(deletes.FilePath, Assert.Single(result.RewrittenDeleteFiles).FilePath);
        table = await CommitAsync(table, result);
        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i).Except([1L, 5]), await IdsAsync(table));
    }

    /// <summary>A writer of an older snapshot merges that snapshot's deletes, not the current one's.</summary>
    [Fact]
    public async Task TheWritersSnapshotIsTheOneWhoseDeletesItMerges()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 10);
        long before = table.Metadata.CurrentSnapshotId!.Value;
        var first = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        first.Delete((await TasksAsync(table)).Single(), 2);
        table = await CommitAsync(table, await first.CompleteAsync());

        var older = (await new TableScan(table.Metadata, _catalog.Resolver).UseSnapshot(before).PlanFilesAsync()).Tasks.Single();
        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver, snapshotId: before);
        writer.Delete(older, 3);
        var result = await writer.CompleteAsync();

        Assert.Equal(1, Assert.Single(result.DeleteFiles).RecordCount);
        Assert.Empty(result.RewrittenDeleteFiles);
    }

    [Fact]
    public async Task NothingDeletedWritesNothing()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 5);
        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        writer.Delete((await TasksAsync(table)).Single(), []);
        var result = await writer.CompleteAsync();

        Assert.Equal((0, 0, 0), (result.DeleteFiles.Count, result.RewrittenDeleteFiles.Count, result.ReferencedDataFiles.Count));
        Assert.Empty(Directory.EnumerateFiles(_warehouse, "*-deletes.parquet", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task WhatTheWriterRefuses()
    {
        var table = await CreateAsync(2, PartitionSpec.Unpartitioned, 5);
        var v3 = await _catalog.CommitTableAsync(table, TestCatalogs.UpgradedTo(table.Metadata, 3));
        var e = Assert.Throws<NotSupportedException>(() => new IcebergPositionDeleteWriter(v3.Metadata, _catalog.Resolver));
        Assert.Contains(nameof(IcebergDeletionVectorWriter), e.Message);
        Assert.Throws<NotSupportedException>(() =>
            new IcebergPositionDeleteWriter(table.Metadata with { FormatVersion = 1 }, _catalog.Resolver));

        var task = (await TasksAsync(table)).Single();
        var writer = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Delete(task, 5));
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Delete(task, -1));
        Assert.Throws<ArgumentException>(() => writer.Delete(task with { File = task.File with { Content = FileContent.PositionDeletes } }, 0));
        Assert.Throws<ArgumentException>(() => new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver, snapshotId: 12345));

        writer.Delete(task, 0);
        Assert.Throws<ArgumentException>(() => writer.Delete(task with { SpecId = task.SpecId + 1 }, 1));
        Assert.Throws<ArgumentException>(() => writer.Delete(task with { DataSequenceNumber = task.DataSequenceNumber + 1 }, 1));
        await writer.CompleteAsync();
        int written = Directory.EnumerateFiles(_warehouse, "*-deletes.parquet", SearchOption.AllDirectories).Count();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await writer.CompleteAsync());
        Assert.Throws<InvalidOperationException>(() => writer.Delete(task, 1));

        // A task listing a delete file the writer's snapshot does not have was planned on another snapshot.
        var stranger = new DataFile { Content = FileContent.PositionDeletes, FilePath = "x-deletes.parquet", FileFormat = FileFormat.Parquet, RecordCount = 1, FileSizeInBytes = 1 };
        var other = new IcebergPositionDeleteWriter(table.Metadata, _catalog.Resolver);
        other.Delete(task with { Deletes = [new ScanDeleteFile(stranger, 0, 9)] }, 1);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await other.CompleteAsync());
        Assert.Equal(written, Directory.EnumerateFiles(_warehouse, "*-deletes.parquet", SearchOption.AllDirectories).Count());
    }

    private async Task<Table> CreateAsync(int formatVersion, PartitionSpec spec, params int[] fileSizes)
    {
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, WriterRows.Schema(), spec, properties: TestCatalogs.FormatVersion(formatVersion));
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
        foreach (var d in result.DeleteFiles)
            delta.AddDeletes(d);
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

    /// <summary>A delete file's rows, in file order.</summary>
    private async Task<List<(string Path, long Position)>> RowsAsync(string location)
    {
        var rows = new List<(string, long)>();
        using var reader = new ParquetFileReader(await _fs.OpenReadAsync(location), ownsFile: true);
        await foreach (var batch in reader.ReadAllAsync())
        {
            using (batch)
            {
                var paths = (StringArray)batch.Column("file_path");
                var positions = (Int64Array)batch.Column("pos");
                for (int i = 0; i < batch.Length; i++)
                    rows.Add((paths.GetString(i), positions.GetValue(i)!.Value));
            }
        }
        return rows;
    }

    /// <summary>
    /// A v2 position-delete file written here: a file-scoped one names its data file by equal <c>file_path</c> bounds.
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
            new Apache.Arrow.Schema([Field("file_path", A.StringType.Default, FilePathId), Field("pos", A.Int64Type.Default, PosId)], null),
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
            LowerBounds = fileScoped ? new Dictionary<int, byte[]> { [FilePathId] = pathBytes } : null,
            UpperBounds = fileScoped ? new Dictionary<int, byte[]> { [FilePathId] = pathBytes } : null,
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
