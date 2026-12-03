// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// A data file re-added under a deletion vector carries its physical row count even when its statistics lacked one
/// (#705): the protocol requires "correct <c>numRecords</c>" on any logical file with a deletion vector. Each
/// deletion-vector writer is driven over a file whose statistics were taken away. (MERGE's own case is
/// <see cref="MergeDeletionVectorTests"/>.)
/// </summary>
public class DeletionVectorRowCountTests : IDisposable
{
    private readonly string _tempDir;

    public DeletionVectorRowCountTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_dv_count_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private static readonly Apache.Arrow.Schema TableSchema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, true))
        .Build();

    private static RecordBatch Ids(params long[] ids) =>
        new(TableSchema, [new Int64Array.Builder().AppendRange(ids).Build()], ids.Length);

    /// <summary>A deletion-vector table of one file holding ids 1..5, whose statistics are then
    /// <paramref name="stats"/>; with <paramref name="existingVector"/>, id 5 is already deleted first. With
    /// <paramref name="sizeChange"/>, the re-added action records the file's size that much off.</summary>
    private async Task<DeltaTable> CreateAsync(
        string? stats, bool existingVector = false, DeltaTableOptions? options = null, ITableFileSystem? fs = null,
        long sizeChange = 0)
    {
        fs ??= new LocalTableFileSystem(_tempDir);
        var table = options is null
            ? await DeltaTable.CreateAsync(fs, TableSchema, enableDeletionVectors: true)
            : await DeltaTable.CreateAsync(fs, TableSchema, options, enableDeletionVectors: true);
        await table.WriteAsync([Ids(1, 2, 3, 4, 5)]);
        if (existingVector)
            await table.DeleteAsync(Ex.Equal("id", LiteralValue.Of(5L)));

        var file = Only(table);
        await using var transaction = table.StartTransaction();
        transaction.StageActions(
        [
            new RemoveFile
            {
                Path = file.Path,
                DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                DataChange = false,
            },
            file with { Stats = stats, TypedStats = null, DataChange = false, Size = file.Size + sizeChange },
        ]);
        await transaction.CommitAsync();
        Assert.Null(Only(table).GetNumRecords());
        return table;
    }

    private static AddFile Only(DeltaTable table) => table.CurrentSnapshot.ActiveFiles.Values.Single();

    private static RowSelection Rows(DeltaTable table, params long[] positions) => RowSelection.ByPath(
        new Dictionary<string, IReadOnlyCollection<long>> { [Only(table).Path] = positions });

    private static void AssertCounted(AddFile file, string? originalStats)
    {
        Assert.NotNull(file.DeletionVector);
        Assert.Equal(5, file.GetNumRecords());
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(file.Stats!, "\"numRecords\""));
        Assert.Contains("\"tightBounds\":false", file.Stats);
        if (originalStats is not null)
            Assert.Contains("\"minValues\":{\"id\":1}", file.Stats);
    }

    public static TheoryData<string?, bool> Cases => new()
    {
        { null, false },
        { "{\"minValues\":{\"id\":1}}", false },
        { null, true },
        // Not an integer, so no count the log can read: replaced, not written back beside the new one.
        { "{\"numRecords\":2.5,\"minValues\":{\"id\":1}}", false },
        // Negative: no count either since #820, so replaced too (#825 review).
        { "{\"numRecords\":-1,\"minValues\":{\"id\":1}}", false },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task APredicateDelete(string? stats, bool existingVector)
    {
        await using var table = await CreateAsync(stats, existingVector);

        await table.DeleteAsync(Ex.Equal("id", LiteralValue.Of(2L)));

        AssertCounted(Only(table), stats);
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task ARowLevelDelete(string? stats, bool existingVector)
    {
        await using var table = await CreateAsync(stats, existingVector);

        await table.DeleteRowsAsync(Rows(table, 1), RowDeleteMode.DeletionVector);

        AssertCounted(Only(table), stats);
    }

    /// <summary>The count is read with the size the action records: no length is asked of the store (#722).</summary>
    [Fact]
    public async Task TheCountRead_AsksNoLength()
    {
        var fs = new DataFileCountingFileSystem(new LocalTableFileSystem(_tempDir));
        await using var table = await CreateAsync(stats: null, fs: fs);
        fs.Reset();

        await table.DeleteRowsAsync(Rows(table, 1), RowDeleteMode.DeletionVector);

        AssertCounted(Only(table), null);
        Assert.Equal(0, fs.DataLengthRequests);
    }

    /// <summary>A size the action records wrongly fails the count read naming both sizes (#722).</summary>
    [Fact]
    public async Task AWrongRecordedSize_FailsTheCountReadNamingBothSizes()
    {
        await using var table = await CreateAsync(stats: null, sizeChange: -5);
        long version = table.CurrentSnapshot.Version;

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(
            async () => await table.DeleteRowsAsync(Rows(table, 1), RowDeleteMode.DeletionVector));

        Assert.Equal(DeltaTableErrorCodes.DataFileSizeMismatch, ex.ErrorCode);
        Assert.Equal(version, table.CurrentSnapshot.Version);
    }

    [Fact]
    public async Task AStagedRowLevelDelete()
    {
        await using var table = await CreateAsync(stats: null);

        await using (var transaction = table.StartTransaction())
        {
            await transaction.StageRowDeletesAsync(Rows(table, 1), RowDeleteMode.DeletionVector);
            await transaction.CommitAsync();
        }

        AssertCounted(Only(table), originalStats: null);
    }

    [Fact]
    public async Task TheActionsOfAnUncommittedVectorDelete()
    {
        await using var table = await CreateAsync(stats: null);

        var (actions, _) = await table.ComputeDeletionVectorActionsAsync(
            new Dictionary<int, IReadOnlyCollection<long>> { [0] = [1L] });

        AssertCounted(actions.OfType<AddFile>().Single(), originalStats: null);
    }

    [Fact]
    public async Task AFileWithACount_KeepsIt()
    {
        // A count already there is kept, and through the codec seam the file is not read to find one.
        var reader = new CountingReader(new LocalTableFileSystem(_tempDir));
        await using var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), TableSchema,
            new DeltaTableOptions { CheckpointInterval = 0, DataFileReader = reader }, enableDeletionVectors: true);
        await table.WriteAsync([Ids(1, 2, 3, 4, 5)]);
        reader.Reads = 0;

        await table.DeleteRowsAsync(Rows(table, 1), RowDeleteMode.DeletionVector);

        Assert.Equal(5, Only(table).GetNumRecords());
        Assert.Equal(0, reader.Reads);
    }

    [Fact]
    public async Task ThroughTheCodecSeam_TheFileIsCountedByReadingIt()
    {
        // The seam hides the footer, so the count comes from reading the file through it.
        var fs = new LocalTableFileSystem(_tempDir);
        var reader = new CountingReader(fs);
        await using var table = await CreateAsync(
            stats: null, options: new DeltaTableOptions { CheckpointInterval = 0, DataFileReader = reader });
        reader.Reads = 0;

        await table.DeleteRowsAsync(Rows(table, 1), RowDeleteMode.DeletionVector);

        AssertCounted(Only(table), originalStats: null);
        Assert.Equal(1, reader.Reads);
    }

    /// <summary>The count is resolved before the vector is written, so a read that fails leaves no vector file behind,
    /// even through the host-driven API that keeps no ledger of what it wrote.</summary>
    [Fact]
    public async Task AFailedCountRead_LeavesNoVectorBehind()
    {
        var reader = new CountingReader(new LocalTableFileSystem(_tempDir));
        await using var table = await CreateAsync(
            stats: null, options: new DeltaTableOptions { CheckpointInterval = 0, DataFileReader = reader });
        table.DeletionVectorInlineThreshold = 0; // a vector file of its own
        reader.Fail = true;

        await Assert.ThrowsAsync<IOException>(() => table.ComputeDeletionVectorActionsAsync(
            new Dictionary<int, IReadOnlyCollection<long>> { [0] = [1L] }).AsTask());

        Assert.Empty(Directory.GetFiles(_tempDir, "*.bin", SearchOption.AllDirectories));
    }

    /// <summary>Across files: a later file's count read failing takes back the vector an earlier file already
    /// wrote, since the caller never receives the actions naming it.</summary>
    [Fact]
    public async Task AFailedCountReadOfALaterFile_TakesBackTheEarlierVector()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var reader = new CountingReader(fs);
        await using var table = await DeltaTable.CreateAsync(
            fs, TableSchema, new DeltaTableOptions { CheckpointInterval = 0, DataFileReader = reader },
            enableDeletionVectors: true);
        table.DeletionVectorInlineThreshold = 0; // vector files of their own
        await table.WriteAsync([Ids(1, 2, 3, 4, 5)]);
        await table.WriteAsync([Ids(6, 7, 8, 9, 10)]);
        var files = table.CurrentSnapshot.ActiveFiles.Values.ToList();
        await using (var transaction = table.StartTransaction())
        {
            foreach (var file in files)
            {
                transaction.StageActions(
                [
                    new RemoveFile
                    {
                        Path = file.Path,
                        DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                        DataChange = false,
                    },
                    file with { Stats = null, TypedStats = null, DataChange = false },
                ]);
            }
            await transaction.CommitAsync();
        }
        reader.Reads = 0;
        reader.FailAfter = 1; // the first file is counted and its vector written; the second fails

        await Assert.ThrowsAsync<IOException>(() => table.ComputeDeletionVectorActionsAsync(
            new Dictionary<int, IReadOnlyCollection<long>> { [0] = [1L], [1] = [1L] }).AsTask());

        Assert.Equal(2, reader.Reads);
        Assert.Empty(Directory.GetFiles(_tempDir, "*.bin", SearchOption.AllDirectories));
    }

    /// <summary>A count only the checkpoint's typed statistics carry (another writer's <c>stats_parsed</c> with one,
    /// its <c>stats</c> string without) reaches the JSON that is committed, and costs no read of the file.</summary>
    [Fact]
    public async Task ACountOnlyTheTypedStatisticsCarry_ReachesTheJson()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var reader = new CountingReader(fs);
        await using var table = await DeltaTable.CreateAsync(
            fs, TableSchema, new DeltaTableOptions { CheckpointInterval = 0, DataFileReader = reader },
            enableDeletionVectors: true,
            configuration: new Dictionary<string, string> { ["delta.checkpoint.writeStatsAsStruct"] = "true" });
        await table.WriteAsync([Ids(1, 2, 3, 4, 5)]);
        await table.CheckpointAsync();
        var checkpoints = new Checkpoint.CheckpointReader(fs);
        var typed = (await checkpoints.ReadCheckpointAsync((await checkpoints.ReadLastCheckpointAsync())!))
            .OfType<AddFile>().Single();
        Assert.NotNull(typed.TypedStats);
        var file = typed with { Stats = "{\"minValues\":{\"id\":1}}" };
        Assert.Equal(5, file.GetNumRecords());
        reader.Reads = 0;

        var (hidesEveryRow, stats) = await table.VectorReAddAsync(
            file, EngineeredWood.Encodings.RoaringPositionBitmap.FromPositions([1L]), CancellationToken.None);

        Assert.False(hidesEveryRow);
        Assert.Equal(5, (file with { Stats = stats, TypedStats = null }).GetNumRecords());
        Assert.Contains("\"tightBounds\":false", stats);
        Assert.Equal(0, reader.Reads);
    }

    /// <summary>
    /// Whether a vector hides every row of a file decides whether the file is removed (#737), so it is never taken
    /// on the statistics' word. A count they UNDERSTATE (2 for a file of 5) makes a vector over rows 0 and 1 look
    /// like it covers the file; the footer is read and the file is re-added, its three live rows kept.
    /// </summary>
    [Fact]
    public async Task AnUnderstatedCount_IsCheckedAgainstTheFile_AndTheFileIsKept()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var reader = new CountingReader(fs);
        await using var table = await DeltaTable.CreateAsync(
            fs, TableSchema, new DeltaTableOptions { DataFileReader = reader }, enableDeletionVectors: true);
        await table.WriteAsync([Ids(1, 2, 3, 4, 5)]);
        var file = Only(table) with { Stats = "{\"numRecords\":2}", TypedStats = null };
        reader.Reads = 0;

        var (hidesEveryRow, stats) = await table.VectorReAddAsync(
            file, EngineeredWood.Encodings.RoaringPositionBitmap.FromPositions([0L, 1L]), CancellationToken.None);

        Assert.False(hidesEveryRow);
        Assert.NotNull(stats);
        Assert.Equal(1, reader.Reads);
    }

    /// <summary>
    /// The footer is read only for a file the statistics cannot rule out: a vector that leaves a counted row live
    /// costs nothing, and one that covers the count is confirmed by one read before the file goes.
    /// </summary>
    [Theory]
    [InlineData(new long[] { 0, 1, 2, 3 }, false, 0)]
    [InlineData(new long[] { 0, 1, 2, 3, 4 }, true, 1)]
    public async Task TheFooterIsReadOnlyToConfirmAWholeFile(long[] hidden, bool expectWhole, int expectedReads)
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var reader = new CountingReader(fs);
        await using var table = await DeltaTable.CreateAsync(
            fs, TableSchema, new DeltaTableOptions { DataFileReader = reader }, enableDeletionVectors: true);
        await table.WriteAsync([Ids(1, 2, 3, 4, 5)]);
        var file = Only(table);
        Assert.Equal(5, file.GetNumRecords());
        reader.Reads = 0;

        var (hidesEveryRow, stats) = await table.VectorReAddAsync(
            file, EngineeredWood.Encodings.RoaringPositionBitmap.FromPositions(hidden), CancellationToken.None);

        Assert.Equal(expectWhole, hidesEveryRow);
        Assert.Equal(expectWhole, stats is null);
        Assert.Equal(expectedReads, reader.Reads);
    }

    /// <summary>A codec-seam reader that counts the files it decodes, delegating to the built-in codec.</summary>
    private sealed class CountingReader(ITableFileSystem fs) : IDataFileReader
    {
        public int Reads { get; set; }

        public bool Fail { get; set; }

        /// <summary>Fails every read after this many.</summary>
        public int FailAfter { get; set; } = int.MaxValue;

        public async IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Reads++;
            if (Fail || Reads > FailAfter)
                throw new IOException("The codec failed.");
            await using var file = await fs.OpenReadAsync(relativePath, cancellationToken);
            using var reader = new ParquetFileReader(file, ownsFile: false);
            await foreach (var b in reader.ReadAllAsync(columnNames: physicalColumns, cancellationToken: cancellationToken))
                yield return b;
        }
    }
}
