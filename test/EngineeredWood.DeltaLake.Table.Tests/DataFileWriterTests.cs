// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// <see cref="DeltaTransaction.OpenDataFileWriter"/> (#1232): an append streamed into a transaction one batch at a time,
/// into target-sized files the transaction owns, reporting each batch's rows' file and position.
/// </summary>
public class DataFileWriterTests : IDisposable
{
    private readonly string _tempDir;

    public DataFileWriterTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_dfw_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private static Apache.Arrow.Schema IdSchema { get; } = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Build();

    private static RecordBatch Ids(long from, int count)
    {
        var builder = new Int64Array.Builder();
        for (int i = 0; i < count; i++)
            builder.Append(from + i);
        return new RecordBatch(IdSchema, [builder.Build()], count);
    }

    // Files of one 100-row row group each: a file is closed after every row group.
    private static DeltaTableOptions SmallFiles => new()
    {
        ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = 100 },
        TargetFileSize = 1,
    };

    private string[] DataFiles() =>
        [.. Directory.GetFiles(_tempDir, "*.parquet", SearchOption.AllDirectories)
            .Where(p => !p.Contains("_delta_log", StringComparison.Ordinal))
            .OrderBy(p => p, StringComparer.Ordinal)];

    private static async Task<List<long>> ReadIds(DeltaTable table)
    {
        var ids = new List<long>();
        await foreach (var batch in table.ReadAllAsync())
        {
            var col = (Int64Array)batch.Column("id");
            for (int i = 0; i < batch.Length; i++)
                ids.Add(col.GetValue(i)!.Value);
        }
        ids.Sort();
        return ids;
    }

    private static async Task<List<long>> FileIds(ITableFileSystem fs, string relativePath)
    {
        var ids = new List<long>();
        await using var file = await fs.OpenReadAsync(relativePath);
        using var reader = new ParquetFileReader(file, ownsFile: false);
        await foreach (var batch in reader.ReadAllAsync())
        {
            var col = (Int64Array)batch.Column(0);
            for (int i = 0; i < batch.Length; i++)
                ids.Add(col.GetValue(i)!.Value);
        }
        return ids;
    }

    /// <summary>Every row is where its placement says, and the runs of a batch cover it in order, across files.</summary>
    [Fact]
    public async Task Placements_NameEachRowsFileAndPosition()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema, SmallFiles);

        var placed = new List<(long FirstId, IReadOnlyList<DataFilePlacement> Runs)>();
        await using var txn = table.StartTransaction();
        await using (var writer = txn.OpenDataFileWriter())
        {
            for (int b = 0; b < 4; b++)
                placed.Add((b * 250L, await writer.AddAsync(Ids(b * 250L, 250))));
            Assert.Equal(1000, writer.RowsWritten);
            var files = await writer.CompleteAsync();
            Assert.Equal(10, files.Count);
            Assert.All(files, f => Assert.Equal(100, f.NumRecords));
        }
        await txn.CommitAsync();

        // A 250-row batch straddles 100-row files: the second starts 50 rows into the third file.
        Assert.Equal([50, 100, 100], placed[1].Runs.Select(r => r.RowCount));
        Assert.Equal(50, placed[1].Runs[0].FirstRowPosition);

        var byFile = new Dictionary<string, List<long>>(StringComparer.Ordinal);
        foreach (var (firstId, runs) in placed)
        {
            Assert.Equal(250, runs.Sum(r => r.RowCount));
            long id = firstId;
            foreach (var run in runs)
            {
                if (!byFile.TryGetValue(run.RelativePath, out var fileIds))
                    byFile[run.RelativePath] = fileIds = await FileIds(fs, run.RelativePath);
                for (int i = 0; i < run.RowCount; i++)
                    Assert.Equal(id++, fileIds[(int)run.FirstRowPosition + i]);
            }
        }
        Assert.Equal(10, byFile.Count);
        Assert.Equal(Enumerable.Range(0, 1000).Select(i => (long)i), await ReadIds(table));
    }

    /// <summary>A batch spanning several row groups of one file is one run, not one per row group (#1234 review).</summary>
    [Fact]
    public async Task Placements_AreOneRunPerFile_AcrossRowGroups()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema, new DeltaTableOptions
        {
            ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = 100 },
        });

        await using var txn = table.StartTransaction();
        await using var writer = txn.OpenDataFileWriter();
        var first = Assert.Single(await writer.AddAsync(Ids(0, 250)));
        Assert.Equal((0L, 250), (first.FirstRowPosition, first.RowCount));
        var second = Assert.Single(await writer.AddAsync(Ids(250, 250)));
        Assert.Equal((first.RelativePath, 250L, 250), (second.RelativePath, second.FirstRowPosition, second.RowCount));
        Assert.Single(await writer.CompleteAsync());
        await txn.CommitAsync();

        Assert.Equal(Enumerable.Range(0, 500).Select(i => (long)i), await FileIds(fs, first.RelativePath));
    }

    /// <summary>The use the writer exists for: a later transaction deletes rows by the positions it reported.</summary>
    [Fact]
    public async Task Placements_AddressRowsForADeletionVectorDelete()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema, SmallFiles, enableDeletionVectors: true);

        var where = new Dictionary<long, (string Path, long Position)>();
        await using (var txn = table.StartTransaction())
        {
            await using var writer = txn.OpenDataFileWriter();
            for (int b = 0; b < 3; b++)
            {
                long id = b * 70L;
                foreach (var run in await writer.AddAsync(Ids(id, 70)))
                {
                    for (int i = 0; i < run.RowCount; i++)
                        where[id++] = (run.RelativePath, run.FirstRowPosition + i);
                }
            }
            await writer.CompleteAsync();
            await txn.CommitAsync();
        }

        long[] doomed = [0, 99, 100, 150, 209];
        var positions = doomed
            .GroupBy(id => where[id].Path)
            .ToDictionary(g => g.Key, g => (IReadOnlyCollection<long>)g.Select(id => where[id].Position).ToList(),
                StringComparer.Ordinal);
        await using (var txn = table.StartTransaction())
        {
            Assert.Equal(doomed.Length, await txn.StageRowDeletesAsync(RowSelection.ByPath(positions)));
            await txn.CommitAsync();
        }

        Assert.Equal(Enumerable.Range(0, 210).Select(i => (long)i).Except(doomed), await ReadIds(table));
    }

    /// <summary>Small batches share a file and its row groups: the batching does not cut the files.</summary>
    [Fact]
    public async Task SmallBatches_ShareOneFile()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema);

        await using var txn = table.StartTransaction();
        await using var writer = txn.OpenDataFileWriter();
        for (int b = 0; b < 20; b++)
        {
            var run = Assert.Single(await writer.AddAsync(Ids(b * 10L, 10)));
            Assert.Equal(b * 10L, run.FirstRowPosition);
        }
        var file = Assert.Single(await writer.CompleteAsync());
        Assert.Equal(200, file.NumRecords);
        await txn.CommitAsync();

        Assert.Single(table.CurrentSnapshot.ActiveFiles);
        Assert.Equal(200, (await ReadIds(table)).Count);
    }

    /// <summary>The issue's shape: replace a table's contents in one commit, the new rows streamed.</summary>
    [Fact]
    public async Task DeleteThenStream_CommitsAsOneVersion()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema);
        await table.WriteAsync([Ids(1000, 5)]);
        long before = table.CurrentSnapshot.Version;

        await using var txn = table.StartTransaction();
        await txn.DeleteAsync(EngineeredWood.Expressions.Expressions.True);
        await using (var writer = txn.OpenDataFileWriter())
        {
            await writer.AddAsync(Ids(0, 3));
            await writer.AddAsync(Ids(3, 3));
            await writer.CompleteAsync();
        }
        long version = await txn.CommitAsync();

        Assert.Equal(before + 1, version);
        Assert.Equal([0L, 1, 2, 3, 4, 5], await ReadIds(table));
    }

    /// <summary>The files are the transaction's: an abort after the writer completed deletes them.</summary>
    [Fact]
    public async Task Abort_DeletesCompletedWritersFiles()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema, SmallFiles);

        var txn = table.StartTransaction();
        await using (var writer = txn.OpenDataFileWriter())
        {
            await writer.AddAsync(Ids(0, 250));
            await writer.CompleteAsync();
        }
        Assert.Equal(3, DataFiles().Length);

        await txn.AbortAsync();
        Assert.Empty(DataFiles());
        Assert.Empty(await ReadIds(table));
    }

    /// <summary>Disposing the transaction with the writer still open deletes its files, the open one included.</summary>
    [Fact]
    public async Task DisposingTransaction_WithWriterOpen_DeletesItsFiles()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema, SmallFiles);

        var txn = table.StartTransaction();
        var writer = txn.OpenDataFileWriter();
        await writer.AddAsync(Ids(0, 250)); // two files closed, one open
        Assert.NotEmpty(DataFiles());

        await txn.DisposeAsync();
        Assert.Empty(DataFiles());
        // The abort disposed it.
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await writer.AddAsync(Ids(250, 1)));
        await writer.DisposeAsync();
    }

    /// <summary>Disposing an uncompleted writer takes its files back and stages nothing; the transaction goes on.</summary>
    [Fact]
    public async Task DisposingWriter_Uncompleted_DeletesItsFilesAndFreesTheTransaction()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema, SmallFiles);

        await using var txn = table.StartTransaction();
        await using (var writer = txn.OpenDataFileWriter())
            await writer.AddAsync(Ids(0, 250));
        Assert.Empty(DataFiles());

        await txn.WriteAsync([Ids(7, 1)]);
        await txn.CommitAsync();
        Assert.Equal([7L], await ReadIds(table));
    }

    /// <summary>While a writer is open its files are unstaged, so the transaction neither commits nor stages more.</summary>
    [Fact]
    public async Task OpenWriter_BlocksCommitAndOtherStaging()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema);

        await using var txn = table.StartTransaction();
        await using var writer = txn.OpenDataFileWriter();
        await writer.AddAsync(Ids(0, 3));

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await txn.CommitAsync());
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await txn.WriteAsync([Ids(9, 1)]));
        Assert.Throws<InvalidOperationException>(() => txn.OpenDataFileWriter());

        // The refusals left the transaction usable.
        await writer.CompleteAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await writer.AddAsync(Ids(3, 1)));
        await txn.CommitAsync();
        Assert.Equal([0L, 1, 2], await ReadIds(table));
    }

    /// <summary>A batch is checked before any of it is written; one refused leaves the writer usable.</summary>
    [Fact]
    public async Task ConstraintViolation_RefusesTheBatchOnly()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, IdSchema);
        await table.AddConstraintAsync("nonneg", "id >= 0");

        await using var txn = table.StartTransaction();
        await using (var writer = txn.OpenDataFileWriter())
        {
            await writer.AddAsync(Ids(0, 2));
            await Assert.ThrowsAnyAsync<Exception>(async () => await writer.AddAsync(Ids(-1, 1)));
            var run = Assert.Single(await writer.AddAsync(Ids(2, 2)));
            Assert.Equal(2, run.FirstRowPosition);
            await writer.CompleteAsync();
        }
        await txn.CommitAsync();
        Assert.Equal([0L, 1, 2, 3], await ReadIds(table));
    }

    /// <summary>A partitioned table is refused when the writer is opened, before anything is written.</summary>
    [Fact]
    public async Task PartitionedTable_IsRefused()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("part", StringType.Default, true))
            .Build();
        var fs = new LocalTableFileSystem(_tempDir);
        await using var table = await DeltaTable.CreateAsync(fs, schema, partitionColumns: ["part"]);

        await using var txn = table.StartTransaction();
        Assert.Throws<NotSupportedException>(() => txn.OpenDataFileWriter());
        await txn.CommitAsync(); // the refusal opened nothing
    }

    /// <summary>Under a host writer a file's path is chosen by its first batch, so placement is reported as for the
    /// built-in writer.</summary>
    [Fact]
    public async Task HostWriter_ReportsPlacements()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var host = new HostWriter(fs);
        await using var table = await DeltaTable.CreateAsync(
            fs, IdSchema, new DeltaTableOptions { DataFileWriter = host, TargetFileSize = 1 });

        await using var txn = table.StartTransaction();
        await using (var writer = txn.OpenDataFileWriter())
        {
            // A host's file is cut by Arrow bytes, here after every batch.
            var first = Assert.Single(await writer.AddAsync(Ids(0, 5)));
            var second = Assert.Single(await writer.AddAsync(Ids(5, 5)));
            Assert.NotEqual(first.RelativePath, second.RelativePath);
            Assert.Equal(0, second.FirstRowPosition);
            Assert.Equal(await FileIds(fs, second.RelativePath), [5L, 6, 7, 8, 9]);
            await writer.CompleteAsync();
        }
        await txn.CommitAsync();
        Assert.Equal(2, host.Paths.Count);
        Assert.Equal(
            host.Paths.OrderBy(p => p, StringComparer.Ordinal),
            table.CurrentSnapshot.ActiveFiles.Values.Select(a => a.Path).OrderBy(p => p, StringComparer.Ordinal));
        Assert.Equal(Enumerable.Range(0, 10).Select(i => (long)i), await ReadIds(table));
    }

    private sealed class HostWriter(ITableFileSystem fs) : IDataFileWriter
    {
        public List<string> Paths { get; } = [];

        public async ValueTask<long> WriteAsync(
            IAsyncEnumerable<RecordBatch> batches, string relativePath, CancellationToken cancellationToken)
        {
            Paths.Add(relativePath);
            await using var file = await fs.CreateAsync(relativePath, cancellationToken: cancellationToken);
            await using var writer = new ParquetFileWriter(file, ownsFile: false);
            await foreach (var b in batches.WithCancellation(cancellationToken))
                await writer.WriteRowGroupAsync(b, cancellationToken);
            await writer.CloseAsync();
            return file.Position;
        }
    }
}
