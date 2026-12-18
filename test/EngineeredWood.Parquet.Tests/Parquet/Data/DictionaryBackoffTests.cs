// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Data;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Tests.Parquet.Data;

/// <summary>
/// A column whose dictionary is refused in one row group skips the trial in the next ones, for a window that doubles
/// with each refusal in a row, up to <see cref="DictionaryBackoff.MaxSkip"/> (#1222). A skipped chunk is written as a
/// refused one is, so the files here change their data partway, from distinct values to a few: a chunk that still
/// has no dictionary after the change is one the backoff skipped.
/// </summary>
public class DictionaryBackoffTests : IDisposable
{
    private const int Rows = 4_096;

    private readonly string _dir = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "ew-dict-backoff-" + Guid.NewGuid().ToString("N"))).FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    // ───── The window ─────

    [Fact]
    public void RefusalsInARow_SkipOneTwoFourThenEightChunks()
    {
        var backoff = new DictionaryBackoff();
        var tried = new List<int>();
        for (int chunk = 0; chunk < 40; chunk++)
        {
            if (backoff.TryNextChunk())
            {
                tried.Add(chunk);
                backoff.Record(kept: false);
            }
        }

        // Tried, then 1, 2, 4, 8, 8 skipped between tries.
        Assert.Equal([0, 2, 5, 10, 19, 28, 37], tried);
    }

    [Fact]
    public void AKeptDictionary_ResetsTheWindow()
    {
        var backoff = new DictionaryBackoff();
        Assert.True(backoff.TryNextChunk());
        backoff.Record(kept: false);
        Assert.False(backoff.TryNextChunk());
        Assert.True(backoff.TryNextChunk());
        backoff.Record(kept: false);
        Assert.False(backoff.TryNextChunk());
        Assert.False(backoff.TryNextChunk());
        Assert.True(backoff.TryNextChunk());
        backoff.Record(kept: true);

        // Back to the start: tried every chunk while kept, and one refusal skips one chunk.
        Assert.True(backoff.TryNextChunk());
        backoff.Record(kept: true);
        Assert.True(backoff.TryNextChunk());
        backoff.Record(kept: false);
        Assert.False(backoff.TryNextChunk());
        Assert.True(backoff.TryNextChunk());
    }

    // ───── Through the file writer ─────

    /// <summary>
    /// Values of row group <paramref name="group"/>: distinct (refused) before <paramref name="lowFrom"/>, ten
    /// values (kept) from it. Null where <paramref name="nullGroup"/> says.
    /// </summary>
    private static long? Value(int group, int row, int lowFrom, int nullGroup = -1) =>
        group == nullGroup ? null
        : group < lowFrom ? ((long)group << 32) | (uint)(row * 2_654_435_761u)
        : row % 10;

    private static Int64Array Column(int group, int lowFrom, int nullGroup = -1)
    {
        var builder = new Int64Array.Builder();
        for (int row = 0; row < Rows; row++)
        {
            if (Value(group, row, lowFrom, nullGroup) is long v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static readonly Apache.Arrow.Schema OneColumn = new Apache.Arrow.Schema.Builder()
        .Field(f => f.Name("v").DataType(Int64Type.Default).Nullable(true))
        .Build();

    public enum WritePath { RowGroupPerCall, OneBatchSplit, Streamed }

    private async Task<string> WriteAsync(int groups, Func<int, IArrowArray> column, Apache.Arrow.Schema schema, WritePath how,
        ParquetWriteOptions? options = null)
    {
        options ??= ParquetWriteOptions.Default;
        options = options with { RowGroupMaxRows = Rows };
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var writer = new ParquetFileWriter(new LocalSequentialFile(path), ownsFile: true, options);
        var batches = Enumerable.Range(0, groups).Select(g => new RecordBatch(schema, [column(g)], Rows)).ToList();
        switch (how)
        {
            case WritePath.RowGroupPerCall:
                foreach (var batch in batches)
                    await writer.WriteRowGroupAsync(batch);
                break;

            case WritePath.OneBatchSplit:
                await writer.WriteRowGroupAsync(Concatenate(schema, batches));
                break;

            default:
                // Half a row group a batch: each row group is opened by one batch and filled by the next.
                foreach (var batch in batches)
                {
                    await writer.WriteBatchAsync(batch.Slice(0, Rows / 2));
                    await writer.WriteBatchAsync(batch.Slice(Rows / 2, Rows / 2));
                }
                break;
        }
        await writer.CloseAsync();
        return path;
    }

    private static RecordBatch Concatenate(Apache.Arrow.Schema schema, List<RecordBatch> batches)
    {
        var columns = new IArrowArray[schema.FieldsList.Count];
        for (int c = 0; c < columns.Length; c++)
            columns[c] = ArrowArrayConcatenator.Concatenate(batches.Select(b => b.Column(c)).ToList());
        return new RecordBatch(schema, columns, batches.Sum(b => b.Length));
    }

    private static async Task<FileMetaData> ReadMetadataAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new EngineeredWood.Parquet.ParquetFileReader(file, ownsFile: false);
        return await reader.ReadMetadataAsync();
    }

    private static async Task<List<RecordBatch>> ReadAllAsync(string path)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new EngineeredWood.Parquet.ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var batches = new List<RecordBatch>();
        for (int g = 0; g < metadata.RowGroups.Count; g++)
            batches.Add(await reader.ReadRowGroupAsync(g));
        return batches;
    }

    /// <summary>Whether each row group's chunk of leaf <paramref name="leaf"/> has a dictionary page.</summary>
    private static async Task<bool[]> DictionariesAsync(string path, int leaf = 0)
    {
        var metadata = await ReadMetadataAsync(path);
        return metadata.RowGroups.Select(g =>
        {
            var chunk = g.Columns[leaf].MetaData!;
            bool dictionary = chunk.DictionaryPageOffset is not null;
            Assert.Equal(dictionary, chunk.Encodings.Contains(Encoding.RleDictionary));
            return dictionary;
        }).ToArray();
    }

    [Theory]
    [InlineData(WritePath.RowGroupPerCall)]
    [InlineData(WritePath.OneBatchSplit)]
    [InlineData(WritePath.Streamed)]
    public async Task ARefusedColumn_SkipsTheTrialInTheGroupsThatFollow(WritePath how)
    {
        // Refused in 0, 2 and 5 (tried there, skipped 1, 3-4 and 6-9); its values turn to ten distinct at 6, and the
        // next trial, at 10, keeps the dictionary.
        string path = await WriteAsync(13, g => Column(g, lowFrom: 6), OneColumn, how);

        Assert.Equal(
            new[] { false, false, false, false, false, false, false, false, false, false, true, true, true },
            await DictionariesAsync(path));

        var read = await ReadAllAsync(path);
        for (int g = 0; g < read.Count; g++)
        {
            var values = (Int64Array)read[g].Column(0);
            for (int row = 0; row < Rows; row++)
                Assert.Equal(Value(g, row, lowFrom: 6), values.GetValue(row));
        }
    }

    [Fact]
    public async Task OneRefusal_SkipsOnlyTheNextGroup()
    {
        string path = await WriteAsync(4, g => Column(g, lowFrom: 1), OneColumn, WritePath.RowGroupPerCall);
        Assert.Equal(new[] { false, false, true, true }, await DictionariesAsync(path));
    }

    [Fact]
    public async Task AColumnThatKeepsItsDictionary_TriesEveryGroup()
    {
        string path = await WriteAsync(6, g => Column(g, lowFrom: 0), OneColumn, WritePath.RowGroupPerCall);
        Assert.All(await DictionariesAsync(path), Assert.True);
    }

    [Fact]
    public async Task AGroupOfNulls_LeavesTheWindowAsItWas()
    {
        // Refused in 0, so 1 is skipped. 2 is all null: tried, with nothing to judge, so the window stays at one and
        // 3 is tried and keeps it. Counted as a refusal, 2 would have skipped 3 and 4.
        string path = await WriteAsync(5, g => Column(g, lowFrom: 1, nullGroup: 2), OneColumn, WritePath.RowGroupPerCall);
        Assert.Equal(new[] { false, false, false, true, true }, await DictionariesAsync(path));
    }

    [Fact]
    public async Task EachLeafOfANestedColumn_BacksOffOnItsOwn()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("s").Nullable(true).DataType(new StructType(
            [
                new Field("refused", Int64Type.Default, nullable: true),
                new Field("kept", Int64Type.Default, nullable: true),
            ])))
            .Build();
        var type = (StructType)schema.FieldsList[0].DataType;

        string path = await WriteAsync(
            4,
            g => new StructArray(type, Rows, [Column(g, lowFrom: 1), Column(g, lowFrom: 0)], ArrowBuffer.Empty, nullCount: 0),
            schema,
            WritePath.RowGroupPerCall);

        Assert.Equal(new[] { false, false, true, true }, await DictionariesAsync(path, leaf: 0));
        Assert.Equal(new[] { true, true, true, true }, await DictionariesAsync(path, leaf: 1));
    }

    [Fact]
    public async Task AColumnWithItsDictionaryOff_IsNeverTried()
    {
        var options = ParquetWriteOptions.Default with
        {
            ColumnDictionaryEnabled = new Dictionary<string, bool> { ["v"] = false },
        };
        string path = await WriteAsync(3, g => Column(g, lowFrom: 0), OneColumn, WritePath.RowGroupPerCall, options);
        Assert.All(await DictionariesAsync(path), Assert.False);
    }

    [Fact]
    public async Task EachFile_StartsWithNoMemory()
    {
        // A second writer, after the first refused: its first group is tried.
        await WriteAsync(1, g => Column(g, lowFrom: 1), OneColumn, WritePath.RowGroupPerCall);
        string path = await WriteAsync(2, g => Column(g, lowFrom: 0), OneColumn, WritePath.RowGroupPerCall);
        Assert.Equal(new[] { true, true }, await DictionariesAsync(path));
    }
}
