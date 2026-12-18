// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// <see cref="BufferedParquetWriter"/> remembers a column's dictionary refusals across row groups as
/// <see cref="ParquetFileWriter"/> does (#1222, #1224): after a refusal the next 1, 2, 4, then at most 8 row groups skip
/// the trial. A skipped row group is written as a refused one is, so the files here change their data partway, from
/// distinct values to a few: a chunk that still has no dictionary after the change is one the backoff skipped.
/// </summary>
public class BufferedDictionaryBackoffTests : IDisposable
{
    private const int Rows = 4_096;

    private readonly string _dir = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "ew-buffered-backoff-" + Guid.NewGuid().ToString("N"))).FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    /// <summary>
    /// Values of row group <paramref name="group"/>: distinct (refused) before <paramref name="lowFrom"/>, ten
    /// values (kept) from it. Null where <paramref name="nullGroup"/> says.
    /// </summary>
    private static long? Value(int group, int row, int lowFrom, int nullGroup = -1) =>
        group == nullGroup ? null
        : group < lowFrom ? ((long)group << 32) | (uint)(row * 2_654_435_761u)
        : row % 10;

    private static Int64Array Column(int group, int lowFrom, int nullGroup = -1, int rows = Rows)
    {
        var builder = new Int64Array.Builder();
        for (int row = 0; row < rows; row++)
        {
            if (Value(group, row, lowFrom, nullGroup) is long v) builder.Append(v); else builder.AppendNull();
        }
        return builder.Build();
    }

    private static readonly Apache.Arrow.Schema OneColumn = new Apache.Arrow.Schema.Builder()
        .Field(f => f.Name("v").DataType(Int64Type.Default).Nullable(true))
        .Build();

    public enum FlushBy { RowGroupMaxRows, FlushRowGroupAsync }

    /// <summary>
    /// Writes <paramref name="groups"/> row groups of <paramref name="rows"/> rows, each appended as two batches,
    /// and cut by <paramref name="how"/>.
    /// </summary>
    private async Task<string> WriteAsync(int groups, Func<int, IArrowArray> column, Apache.Arrow.Schema schema,
        FlushBy how = FlushBy.RowGroupMaxRows, ParquetWriteOptions? options = null, bool remember = true, int rows = Rows)
    {
        options ??= ParquetWriteOptions.Default;
        options = options with { RowGroupMaxRows = how == FlushBy.RowGroupMaxRows ? rows : int.MaxValue };
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var writer = new BufferedParquetWriter(new LocalSequentialFile(path), ownsFile: true, options)
        {
            RemembersDictionaryRefusals = remember,
        };
        for (int g = 0; g < groups; g++)
        {
            var batch = new RecordBatch(schema, [column(g)], rows);
            await writer.AppendAsync(batch.Slice(0, rows / 2));
            await writer.AppendAsync(batch.Slice(rows / 2, rows - rows / 2));
            if (how == FlushBy.FlushRowGroupAsync)
                await writer.FlushRowGroupAsync();
        }
        await writer.CloseAsync();
        return path;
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
    [InlineData(FlushBy.RowGroupMaxRows)]
    [InlineData(FlushBy.FlushRowGroupAsync)]
    public async Task ARefusedColumn_SkipsTheTrialInTheGroupsThatFollow(FlushBy how)
    {
        // Refused in 0, 2 and 5 (tried there, skipped 1, 3-4 and 6-9); its values turn to ten distinct at 6, and the
        // next trial, at 10, keeps the dictionary.
        string path = await WriteAsync(13, g => Column(g, lowFrom: 6), OneColumn, how);

        Assert.Equal(
            new[] { false, false, false, false, false, false, false, false, false, false, true, true, true },
            await DictionariesAsync(path));

        var read = await ReadAllAsync(path);
        Assert.Equal(13, read.Count);
        for (int g = 0; g < read.Count; g++)
        {
            var values = (Int64Array)read[g].Column(0);
            for (int row = 0; row < Rows; row++)
                Assert.Equal(Value(g, row, lowFrom: 6), values.GetValue(row));
        }
    }

    [Fact]
    public async Task WithRefusalsForgotten_EveryGroupIsTried()
    {
        string path = await WriteAsync(8, g => Column(g, lowFrom: 6), OneColumn, remember: false);
        Assert.Equal(new[] { false, false, false, false, false, false, true, true }, await DictionariesAsync(path));
    }

    [Fact]
    public async Task ARefusalTakenAsTheValuesArrive_IsRemembered()
    {
        // 140,000 eight-byte values, appended as two batches, pass the first-page test's 1 MiB with the second, so the
        // refusal is taken as it is appended (DeclineToPlain) rather than at the flush.
        const int big = 140_000;
        string path = await WriteAsync(4, g => Column(g, lowFrom: 1, rows: big), OneColumn, rows: big);
        Assert.Equal(new[] { false, false, true, true }, await DictionariesAsync(path));

        var read = await ReadAllAsync(path);
        for (int g = 0; g < read.Count; g++)
        {
            var values = (Int64Array)read[g].Column(0);
            for (int row = 0; row < big; row += 997)
                Assert.Equal(Value(g, row, lowFrom: 1), values.GetValue(row));
        }
    }

    [Fact]
    public async Task AColumnThatKeepsItsDictionary_TriesEveryGroup()
    {
        string path = await WriteAsync(6, g => Column(g, lowFrom: 0), OneColumn);
        Assert.All(await DictionariesAsync(path), Assert.True);
    }

    [Fact]
    public async Task AGroupOfNulls_LeavesTheWindowAsItWas()
    {
        // Refused in 0, so 1 is skipped. 2 is all null: tried, with nothing to judge, so the window stays at one and
        // 3 is tried and keeps it. Counted as a refusal, 2 would have skipped 3 and 4.
        string path = await WriteAsync(5, g => Column(g, lowFrom: 1, nullGroup: 2), OneColumn);
        Assert.Equal(new[] { false, false, false, true, true }, await DictionariesAsync(path));

        var read = await ReadAllAsync(path);
        var nulls = read[2].Column(0);
        Assert.Equal(Rows, nulls.NullCount);
    }

    [Fact]
    public async Task EachLeafOfAStruct_BacksOffOnItsOwn()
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
            schema);

        Assert.Equal(new[] { false, false, true, true }, await DictionariesAsync(path, leaf: 0));
        Assert.Equal(new[] { true, true, true, true }, await DictionariesAsync(path, leaf: 1));

        var read = await ReadAllAsync(path);
        for (int g = 0; g < read.Count; g++)
        {
            var s = (StructArray)read[g].Column(0);
            var refused = (Int64Array)s.Fields[0];
            var kept = (Int64Array)s.Fields[1];
            for (int row = 0; row < Rows; row++)
            {
                Assert.Equal(Value(g, row, lowFrom: 1), refused.GetValue(row));
                Assert.Equal(Value(g, row, lowFrom: 0), kept.GetValue(row));
            }
        }
    }

    [Fact]
    public async Task AWideFixedLenByteArray_KeepsTrying()
    {
        // At LargeValueBytes (64) or more a FIXED_LEN_BYTE_ARRAY is buffered as deduplicated entries, never plain, so
        // it is not backed off: refused in 0, it is tried again in 1, where its values turn to a few.
        const int width = 64;
        var type = new FixedSizeBinaryType(width);
        var schema = new Apache.Arrow.Schema.Builder().Field(f => f.Name("w").DataType(type).Nullable(false)).Build();

        byte[] Bytes(int group, int row)
        {
            var bytes = new byte[width];
            long v = Value(group, row, lowFrom: 1)!.Value;
            for (int i = 0; i < width; i += 8)
                System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(i), v + i);
            return bytes;
        }

        IArrowArray Wide(int group)
        {
            var data = new byte[Rows * width];
            for (int row = 0; row < Rows; row++)
                Bytes(group, row).CopyTo(data, row * width);
            return new Apache.Arrow.Arrays.FixedSizeBinaryArray(new ArrayData(
                type, Rows, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(data)]));
        }

        string path = await WriteAsync(3, Wide, schema);
        Assert.Equal(new[] { false, true, true }, await DictionariesAsync(path));

        var read = await ReadAllAsync(path);
        for (int g = 0; g < read.Count; g++)
        {
            var values = (Apache.Arrow.Arrays.FixedSizeBinaryArray)read[g].Column(0);
            for (int row = 0; row < Rows; row++)
                Assert.Equal(Bytes(g, row), values.GetBytes(row).ToArray());
        }
    }

    [Fact]
    public async Task AColumnWithItsDictionaryOff_IsNeverTried()
    {
        var options = ParquetWriteOptions.Default with
        {
            ColumnDictionaryEnabled = new Dictionary<string, bool> { ["v"] = false },
        };
        string path = await WriteAsync(3, g => Column(g, lowFrom: 0), OneColumn, options: options);
        Assert.All(await DictionariesAsync(path), Assert.False);
    }

    [Fact]
    public async Task TheBufferedWriter_DecidesAsTheFileWriterDoes()
    {
        // The same row groups through both writers: each chunk has a dictionary in one file where it has one in the
        // other.
        Func<int, IArrowArray> column = g => Column(g, lowFrom: 3, nullGroup: 7);
        string buffered = await WriteAsync(16, column, OneColumn);

        string unbuffered = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".parquet");
        await using (var writer = new ParquetFileWriter(new LocalSequentialFile(unbuffered), ownsFile: true,
            ParquetWriteOptions.Default with { RowGroupMaxRows = Rows }))
        {
            for (int g = 0; g < 16; g++)
                await writer.WriteRowGroupAsync(new RecordBatch(OneColumn, [column(g)], Rows));
            await writer.CloseAsync();
        }

        Assert.Equal(await DictionariesAsync(unbuffered), await DictionariesAsync(buffered));
    }
}
