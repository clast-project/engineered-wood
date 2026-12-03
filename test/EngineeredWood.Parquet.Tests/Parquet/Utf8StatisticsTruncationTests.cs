// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Compression;
using EngineeredWood.Expressions;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Data;
using EngineeredWood.Parquet.Metadata;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Tests.Parquet;

/// <summary>
/// Chunk statistics shorten a long BYTE_ARRAY bound the way the page index does: on code points for UTF-8. They used
/// to cut at a raw 64 bytes, which could split a character, and the reader decoded the dangling lead byte as U+FFFD,
/// which sorts above the character it replaced: the minimum rose above the value it bounded and a filter for that
/// value pruned its row group. The reader now also copes with such bounds in files already written.
/// Sibling-divergence audit finding #5.
/// </summary>
public class Utf8StatisticsTruncationTests : IDisposable
{
    private const int Limit = 64;

    private readonly string _tempDir;

    public Utf8StatisticsTruncationTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ew-utf8-stats-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    public enum Writer { RowGroup, Batch, Buffered }

    public enum Op { Eq, LtEq, Lt, GtEq }

    // 63 ASCII bytes, then the two-byte 'é' straddling byte 64.
    private static readonly string Target = new string('a', 63) + "\u00E9" + "zzz";

    public static TheoryData<Writer, bool, bool> WriterMatrix()
    {
        var data = new TheoryData<Writer, bool, bool>();
        foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
            foreach (bool pageIndex in new[] { true, false })
                foreach (bool dictionary in new[] { true, false })
                    data.Add(writer, pageIndex, dictionary);
        return data;
    }

    private static ParquetWriteOptions Options(bool pageIndex, bool dictionary) => new()
    {
        Compression = CompressionCodec.Uncompressed,
        WritePageIndex = pageIndex,
        DictionaryEnabled = dictionary,
    };

    private static RecordBatch Batch(IArrowArray column) => new(
        new Apache.Arrow.Schema.Builder().Field(new Field("s", column.Data.DataType, nullable: true)).Build(),
        [column], column.Length);

    private static StringArray Strings(params string[] values) => new StringArray.Builder().AppendRange(values).Build();

    private async Task<string> WriteAsync(Writer writer, ParquetWriteOptions options, RecordBatch batch)
    {
        string path = Path.Combine(_tempDir, Guid.NewGuid().ToString("N") + ".parquet");
        await using var file = new LocalSequentialFile(path);
        switch (writer)
        {
            case Writer.RowGroup:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                await w.WriteRowGroupAsync(batch);
                await w.CloseAsync();
                break;
            }
            case Writer.Batch:
            {
                await using var w = new ParquetFileWriter(file, ownsFile: false, options);
                await w.WriteBatchAsync(batch);
                await w.CloseAsync();
                break;
            }
            default:
            {
                await using var w = new BufferedParquetWriter(file, ownsFile: false, options);
                await w.AppendAsync(batch);
                await w.CloseAsync();
                break;
            }
        }

        return path;
    }

    private static async Task<List<string?>> ReadAsync(string path, Predicate? filter)
    {
        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false, new ParquetReadOptions { Filter = filter });
        var rows = new List<string?>();
        await foreach (var batch in reader.ReadAllAsync())
        {
            var column = (StringArray)batch.Column(0);
            for (int i = 0; i < column.Length; i++)
                rows.Add(column.GetString(i));
        }

        return rows;
    }

    private static Predicate Filter(Op op, string value) => op switch
    {
        Op.Eq => Ex.Equal("s", value),
        Op.LtEq => Ex.LessThanOrEqual("s", value),
        Op.Lt => Ex.LessThan("s", value),
        _ => Ex.GreaterThanOrEqual("s", value),
    };

    private static (byte[] Bytes, FileMetaData Metadata) ReadFile(string path)
    {
        byte[] bytes = File.ReadAllBytes(path);
        int footerLength = BitConverter.ToInt32(bytes, bytes.Length - 8);
        var metadata = MetadataDecoder.DecodeFileMetaData(bytes.AsSpan(bytes.Length - 8 - footerLength, footerLength));
        return (bytes, metadata);
    }

    private static Statistics ChunkStatistics(string path) =>
        Assert.Single(ReadFile(path).Metadata.RowGroups).Columns[0].MetaData!.Statistics!;

    private static ColumnIndex? PageColumnIndex(string path)
    {
        var (bytes, metadata) = ReadFile(path);
        var chunk = Assert.Single(metadata.RowGroups).Columns[0];
        return chunk.ColumnIndexOffset is { } offset
            ? MetadataDecoder.DecodeColumnIndex(bytes.AsSpan(checked((int)offset), chunk.ColumnIndexLength!.Value))
            : null;
    }

    private static readonly System.Text.UTF8Encoding StrictUtf8 = new(false, throwOnInvalidBytes: true);

    private static void AssertValidUtf8(byte[] bytes) => StrictUtf8.GetString(bytes);

    // ── Writer: the probe ──

    [Theory]
    [MemberData(nameof(WriterMatrix))]
    public async Task ASplitCharacterMinimum_KeepsTheMatchingRow(Writer writer, bool pageIndex, bool dictionary)
    {
        string path = await WriteAsync(writer, Options(pageIndex, dictionary), Batch(Strings(Target, "b", "c")));

        var stats = ChunkStatistics(path);
        AssertValidUtf8(stats.MinValue!);
        Assert.Equal(System.Text.Encoding.UTF8.GetBytes(new string('a', 63)), stats.MinValue);
        Assert.False(stats.IsMinValueExact);

        foreach (var op in new[] { Op.Eq, Op.LtEq, Op.GtEq })
            Assert.Contains(Target, await ReadAsync(path, Filter(op, Target)));
        Assert.Contains(Target, await ReadAsync(path, Filter(Op.Lt, Target + "z")));
    }

    // The same value as the maximum: an upper bound that still covers it, valid UTF-8, shorter than the limit.
    [Theory]
    [MemberData(nameof(WriterMatrix))]
    public async Task ASplitCharacterMaximum_KeepsTheMatchingRow(Writer writer, bool pageIndex, bool dictionary)
    {
        string path = await WriteAsync(writer, Options(pageIndex, dictionary), Batch(Strings("0", Target, "1")));

        var stats = ChunkStatistics(path);
        AssertValidUtf8(stats.MaxValue!);
        Assert.Equal(System.Text.Encoding.UTF8.GetBytes(new string('a', 62) + "b"), stats.MaxValue);
        Assert.False(stats.IsMaxValueExact);

        foreach (var op in new[] { Op.Eq, Op.LtEq, Op.GtEq })
            Assert.Contains(Target, await ReadAsync(path, Filter(op, Target)));
        Assert.Contains(Target, await ReadAsync(path, Filter(Op.Lt, Target + "z")));
    }

    // ── Writer: the footer bytes agree with the page index's truncation ──

    public static TheoryData<string, string> Utf8Cases() => new()
    {
        // Two-, three- and four-byte characters straddling byte 64, as the minimum and as the maximum.
        { "2-byte at 63", new string('a', 63) + "\u00E9" + "tail" },
        { "3-byte at 62", new string('a', 62) + "\u20AC" + "tail" },
        { "3-byte at 63", new string('a', 63) + "\u20AC" + "tail" },
        { "4-byte at 61", new string('a', 61) + "\U0001F600" + "tail" },
        { "4-byte at 62", new string('a', 62) + "\U0001F600" + "tail" },
        { "4-byte at 63", new string('a', 63) + "\U0001F600" + "tail" },
        // The last code point that fits cannot be incremented; the maximum increments the one before it.
        { "U+10FFFF ends at 64", new string('a', 60) + "\U0010FFFF" + "tail" },
        { "U+10FFFF straddles", new string('a', 62) + "\U0010FFFF" + "\U0010FFFF" },
        // Nothing can be incremented: the maximum is kept in full.
        { "all U+10FFFF", string.Concat(Enumerable.Repeat("\U0010FFFF", 17)) },
        // U+D7FF increments to U+E000, skipping the surrogates.
        { "U+D7FF", new string('a', 30) + string.Concat(Enumerable.Repeat("\uD7FF", 12)) },
        { "short", "abc" },
    };

    // Above every case, all-U+10FFFF included.
    private static readonly string Highest = string.Concat(Enumerable.Repeat("\U0010FFFF", 20));

    [Theory]
    [MemberData(nameof(Utf8Cases))]
    public async Task AStringColumn_ChunkBounds_AreThePageIndexTruncation(string name, string value)
    {
        _ = name;
        byte[] utf8 = System.Text.Encoding.UTF8.GetBytes(value);
        byte[] expectedMin = PageIndexTruncation.TruncateMin(utf8, Limit, utf8: true);
        byte[] expectedMax = PageIndexTruncation.TruncateMax(utf8, Limit, utf8: true);

        foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
        {
            foreach (bool dictionary in new[] { true, false })
            {
                // The value is the minimum of one column and the maximum of another.
                foreach (var (column, isMin) in new[] { (Strings(value, Highest), true), (Strings("", value), false) })
                {
                    string path = await WriteAsync(writer, Options(pageIndex: true, dictionary), Batch(column));
                    var stats = ChunkStatistics(path);
                    var index = PageColumnIndex(path)!;
                    byte[] actual = isMin ? stats.MinValue! : stats.MaxValue!;
                    byte[] expected = isMin ? expectedMin : expectedMax;

                    AssertValidUtf8(actual);
                    Assert.Equal(expected, actual);
                    Assert.Equal(isMin ? index.MinValues[0] : index.MaxValues[0], actual);
                    Assert.Equal(expected.Length == utf8.Length, isMin ? stats.IsMinValueExact : stats.IsMaxValueExact);

                    Assert.Contains(value, await ReadAsync(path, Ex.Equal("s", value)));
                }
            }
        }
    }

    // A column that is not UTF-8 is still cut at the raw byte limit.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ABinaryColumn_IsStillCutAtRawBytes(bool dictionary)
    {
        byte[] low = [.. Enumerable.Repeat((byte)'a', 63), 0xC3, 0xA9, (byte)'z'];
        byte[] high = [.. Enumerable.Repeat((byte)'b', 63), 0xC3, 0xA9, (byte)'z'];
        var column = new BinaryArray.Builder().Append(low.AsSpan()).Append(high.AsSpan()).Build();

        foreach (var writer in (Writer[])Enum.GetValues(typeof(Writer)))
        {
            string path = await WriteAsync(writer, Options(pageIndex: true, dictionary), Batch(column));
            var stats = ChunkStatistics(path);

            Assert.Equal(low.AsSpan(0, Limit).ToArray(), stats.MinValue);
            // The last byte, 0xC3, increments; nothing after it is kept.
            Assert.Equal([.. Enumerable.Repeat((byte)'b', 63), (byte)0xC4], stats.MaxValue);
            Assert.Equal(PageIndexTruncation.TruncateMin(low, Limit, utf8: false), stats.MinValue);
            Assert.Equal(PageIndexTruncation.TruncateMax(high, Limit, utf8: false), stats.MaxValue);
            var index = PageColumnIndex(path)!;
            Assert.Equal(index.MinValues[0], stats.MinValue);
            Assert.Equal(index.MaxValues[0], stats.MaxValue);
        }
    }

    // ── Reader: bounds a byte-truncating writer left ──

    private static readonly byte[] ByteCutMin = [.. System.Text.Encoding.UTF8.GetBytes(new string('a', 63)), 0xC3];

    // a*61 + U+1F600 (F0 9F 98 80) cut at 64 bytes, last byte incremented: F0 9F 99 is no character, and read
    // leniently as U+FFFD it sorts BELOW the emoji in code point order, so the maximum fell under the value.
    private static readonly string EmojiTarget = new string('a', 61) + "\U0001F600" + "zzz";
    private static readonly byte[] ByteCutMax = [.. System.Text.Encoding.UTF8.GetBytes(new string('a', 61)), 0xF0, 0x9F, 0x99];

    private static void Plant(string path, byte[]? min, byte[]? max) =>
        FooterRewrite.Rewrite(path, metadata =>
        {
            var rowGroup = metadata.RowGroups[0];
            var chunk = rowGroup.Columns[0];
            var stats = chunk.MetaData!.Statistics!;
            if (min is not null)
            {
                stats = FooterRewrite.With(stats, nameof(Statistics.MinValue), min);
                stats = FooterRewrite.With(stats, nameof(Statistics.IsMinValueExact), (bool?)false);
            }
            if (max is not null)
            {
                stats = FooterRewrite.With(stats, nameof(Statistics.MaxValue), max);
                stats = FooterRewrite.With(stats, nameof(Statistics.IsMaxValueExact), (bool?)false);
            }
            var meta = FooterRewrite.With(chunk.MetaData!, nameof(ColumnMetaData.Statistics), stats);
            chunk = FooterRewrite.With(chunk, nameof(ColumnChunk.MetaData), meta);
            rowGroup = FooterRewrite.With(rowGroup, nameof(RowGroup.Columns), (IReadOnlyList<ColumnChunk>)[chunk]);
            return FooterRewrite.With(metadata, nameof(FileMetaData.RowGroups), (IReadOnlyList<RowGroup>)[rowGroup]);
        });

    [Theory]
    [InlineData(Op.Eq)]
    [InlineData(Op.LtEq)]
    [InlineData(Op.Lt)]
    [InlineData(Op.GtEq)]
    public async Task AByteTruncatedMinimum_KeepsTheMatchingRow(Op op)
    {
        string path = await WriteAsync(Writer.RowGroup, Options(pageIndex: false, dictionary: true), Batch(Strings(Target, "b", "c")));
        Plant(path, ByteCutMin, max: null);
        Assert.Equal(ByteCutMin, ChunkStatistics(path).MinValue);

        string probe = op == Op.Lt ? Target + "z" : Target;
        Assert.Contains(Target, await ReadAsync(path, Filter(op, probe)));
    }

    [Theory]
    [InlineData(Op.Eq)]
    [InlineData(Op.LtEq)]
    [InlineData(Op.Lt)]
    [InlineData(Op.GtEq)]
    public async Task AByteTruncatedMaximum_KeepsTheMatchingRow(Op op)
    {
        string path = await WriteAsync(Writer.RowGroup, Options(pageIndex: false, dictionary: true), Batch(Strings("0", EmojiTarget, "1")));
        Plant(path, min: null, ByteCutMax);
        Assert.Equal(ByteCutMax, ChunkStatistics(path).MaxValue);

        string probe = op == Op.Lt ? EmojiTarget + "z" : EmojiTarget;
        Assert.Contains(EmojiTarget, await ReadAsync(path, Filter(op, probe)));
    }

    // The old writer's other maximum shape: a continuation byte incremented past 0xBF and the rest zero-filled.
    [Fact]
    public async Task AnInvalidMaximum_IsNoUpperBound()
    {
        string path = await WriteAsync(Writer.RowGroup, Options(pageIndex: false, dictionary: true), Batch(Strings("0", Target)));
        Plant(path, min: null, [.. System.Text.Encoding.UTF8.GetBytes(new string('a', 62)), 0xC3, 0xC0]);

        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var accessor = new ParquetStatisticsAccessor(new EngineeredWood.Parquet.Schema.SchemaDescriptor(metadata.Schema));
        Assert.Null(accessor.GetMaxValue(metadata.RowGroups[0], ["s"]));
        Assert.Equal(LiteralValue.Of("0"), accessor.GetMinValue(metadata.RowGroups[0], ["s"]));
    }

    [Fact]
    public async Task AnInvalidMinimum_KeepsItsLongestValidPrefix()
    {
        string path = await WriteAsync(Writer.RowGroup, Options(pageIndex: false, dictionary: true), Batch(Strings(Target, "b")));
        Plant(path, ByteCutMin, max: null);

        await using var file = new LocalRandomAccessFile(path);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync();
        var accessor = new ParquetStatisticsAccessor(new EngineeredWood.Parquet.Schema.SchemaDescriptor(metadata.Schema));
        Assert.Equal(LiteralValue.Of(new string('a', 63)), accessor.GetMinValue(metadata.RowGroups[0], ["s"]));
    }

    [Theory]
    [InlineData(new byte[] { 0x61, 0x62 }, 2)]
    [InlineData(new byte[] { 0x61, 0xC3 }, 1)]
    [InlineData(new byte[] { 0x61, 0xC3, 0xA9 }, 3)]
    [InlineData(new byte[] { 0x61, 0xE2, 0x82 }, 1)]
    [InlineData(new byte[] { 0x61, 0xF0, 0x9F, 0x98 }, 1)]
    [InlineData(new byte[] { 0x61, 0xF0, 0x9F, 0x98, 0x80 }, 5)]
    [InlineData(new byte[] { 0x61, 0xC0, 0x80 }, 1)]          // overlong
    [InlineData(new byte[] { 0x61, 0xED, 0xA0, 0x80 }, 1)]    // surrogate
    [InlineData(new byte[] { 0x61, 0xF4, 0x90, 0x80, 0x80 }, 1)] // past U+10FFFF
    [InlineData(new byte[] { 0x61, 0x80 }, 1)]                // stray continuation
    [InlineData(new byte[] { 0x61, 0xC3, 0x00, 0x00 }, 1)]    // zero fill after a lead byte
    public void ValidUtf8PrefixLength_StopsAtTheFirstBadSequence(byte[] bytes, int expected) =>
        Assert.Equal(expected, PageIndexTruncation.ValidUtf8PrefixLength(bytes));

    // The truncator's contract, over random values: each bound holds, fits the limit unless kept whole, stays UTF-8
    // for UTF-8 input, and the span overloads (which the chunk statistics use) match the array ones byte for byte.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TheTruncator_KeepsItsContract(bool utf8)
    {
        var random = new Random(1095);
        int[] codePoints = [0x61, 0x7F, 0xE9, 0x7FF, 0x800, 0x20AC, 0xD7FF, 0xE000, 0xFFFD, 0xFFFF, 0x10000, 0x1F600, 0x10FFFF];
        for (int round = 0; round < 5_000; round++)
        {
            byte[] value;
            if (utf8)
            {
                var text = new System.Text.StringBuilder();
                int count = random.Next(0, 40);
                for (int i = 0; i < count; i++)
                    text.Append(char.ConvertFromUtf32(codePoints[random.Next(codePoints.Length)]));
                value = System.Text.Encoding.UTF8.GetBytes(text.ToString());
            }
            else
            {
                value = new byte[random.Next(0, 100)];
                random.NextBytes(value);
                if (random.Next(4) == 0)
                    value.AsSpan(random.Next(value.Length + 1)).Fill(0xFF);
            }

            byte[] min = PageIndexTruncation.TruncateMin(value, Limit, utf8);
            byte[] max = PageIndexTruncation.TruncateMax(value, Limit, utf8);
            Assert.Equal(min, PageIndexTruncation.TruncateMin((ReadOnlySpan<byte>)value, Limit, utf8));
            Assert.Equal(max, PageIndexTruncation.TruncateMax((ReadOnlySpan<byte>)value, Limit, utf8, out bool exact));
            Assert.Equal(max.AsSpan().SequenceEqual(value), exact);

            Assert.True(min.AsSpan().SequenceCompareTo(value) <= 0);
            Assert.True(max.AsSpan().SequenceCompareTo(value) >= 0);
            Assert.True(min.Length <= Limit);
            Assert.True(max.Length <= Limit || exact);
            if (utf8)
            {
                AssertValidUtf8(min);
                AssertValidUtf8(max);
            }
        }
    }

    // ── Ordering: Parquet orders UTF-8 by bytes; .NET's ordinal order is UTF-16 code units, and the two disagree
    //    between a supplementary character (surrogates) and U+E000..U+FFFF. ──

    [Theory]
    [MemberData(nameof(WriterMatrix))]
    public async Task ASupplementaryCharacter_IsOrderedAboveUFFFD(Writer writer, bool pageIndex, bool dictionary)
    {
        const string Replacement = "\uFFFD";
        const string Emoji = "\U0001F600";
        string path = await WriteAsync(writer, Options(pageIndex, dictionary), Batch(Strings(Replacement, Emoji)));

        var stats = ChunkStatistics(path);
        Assert.Equal(System.Text.Encoding.UTF8.GetBytes(Replacement), stats.MinValue);
        Assert.Equal(System.Text.Encoding.UTF8.GetBytes(Emoji), stats.MaxValue);

        Assert.Contains(Emoji, await ReadAsync(path, Ex.Equal("s", Emoji)));
        Assert.Contains(Emoji, await ReadAsync(path, Ex.GreaterThan("s", Replacement)));
        Assert.Contains(Replacement, await ReadAsync(path, Ex.Equal("s", Replacement)));
        Assert.Contains(Replacement, await ReadAsync(path, Ex.LessThan("s", Emoji)));
    }
}
