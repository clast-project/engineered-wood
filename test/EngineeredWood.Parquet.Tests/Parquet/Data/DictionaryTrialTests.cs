// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Data;
using EngineeredWood.Parquet.Schema;
using static EngineeredWood.Parquet.Data.DictionaryEncoder;

namespace EngineeredWood.Tests.Parquet.Data;

/// <summary>
/// A column's chunks pass on their last dictionary trial (#1227): a chunk smaller than a first page takes its test
/// early when the verdict agrees with the last one, and a kept dictionary's table is sized from the last. Neither
/// may change a byte of the file.
/// </summary>
public class DictionaryTrialTests : IDisposable
{
    private readonly string _dir = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "ew-dict-trial-" + Guid.NewGuid().ToString("N"))).FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    private static Int64Array Longs(int count, Func<int, long> value)
    {
        var builder = new Int64Array.Builder();
        for (int i = 0; i < count; i++)
            builder.Append(value(i));
        return builder.Build();
    }

    private static long Distinct(int i) => i * 2_654_435_761L;

    private static long Ten(int i) => i % 10;

    private static DictionaryBuilder Builder(DictionaryTrial? lastTrial) =>
        DictionaryBuilder.Create(PhysicalType.Int64, 0, ParquetWriteOptions.Default, lastTrial)!;

    /// <summary>A trial of 4,000 values decided short of a first page: checkpoints at 1,000 values, then every 500.</summary>
    private static DictionaryTrial Short(bool kept) => new(kept, SampledShort: true, Values: 4_000, Entries: kept ? 10 : 0, PageBytes: kept ? 80 : 0);

    // ───── The builder ─────

    [Fact]
    public void WithoutALastTrial_ASmallFeedWaitsForTheEnd()
    {
        var builder = Builder(null);
        Assert.Equal(DictionaryFeed.Pending, builder.Feed(Longs(1_000, Ten), null, 1_000).Outcome);
        Assert.True(builder.Decide());
        Assert.True(builder.SampledShort);
    }

    [Fact]
    public void AgreeingWithAKeptTrial_KeepsAtTheFirstCheckpoint()
    {
        var builder = Builder(Short(kept: true));
        Assert.Equal(DictionaryFeed.Accepted, builder.Feed(Longs(1_000, Ten), null, 1_000).Outcome);
        Assert.True(builder.Decided);
        Assert.True(builder.SampledShort);
    }

    [Fact]
    public void AgreeingWithARefusedTrial_DeclinesAtTheFirstCheckpoint()
    {
        var builder = Builder(Short(kept: false));
        // Declined at value 1,000 of 2,000, not at the end of the feed.
        Assert.Equal(DictionaryFeed.Declined, builder.Feed(Longs(2_000, Distinct), null, 2_000).Outcome);
        Assert.True(builder.Declined);
        Assert.True(builder.SampledShort);
    }

    [Fact]
    public void DisagreeingWithTheLastTrial_LeavesTheTestWhereItWas()
    {
        // Kept last time, but these values do not pay: no checkpoint declines, and the end does.
        var builder = Builder(Short(kept: true));
        Assert.Equal(DictionaryFeed.Pending, builder.Feed(Longs(3_000, Distinct), null, 3_000).Outcome);
        Assert.False(builder.Decide());

        // Refused last time, but these pay: no checkpoint keeps it, and the end does.
        builder = Builder(Short(kept: false));
        Assert.Equal(DictionaryFeed.Pending, builder.Feed(Longs(3_000, Ten), null, 3_000).Outcome);
        Assert.True(builder.Decide());
    }

    [Fact]
    public void ACheckpointThatDisagrees_IsTakenAgainLater()
    {
        // Kept last time. The first 1,000 values are distinct and do not pay; 2,000 repeats of ten values follow, and
        // by the checkpoint at 1,500 the dictionary pays: it is kept there, before the end.
        var builder = Builder(Short(kept: true));
        Assert.Equal(DictionaryFeed.Pending, builder.Feed(Longs(1_000, Distinct), null, 1_000).Outcome);
        Assert.Equal(DictionaryFeed.Accepted, builder.Feed(Longs(2_000, Ten), null, 2_000).Outcome);
    }

    [Fact]
    public void ATrialDecidedOnAFirstPage_GivesNoCheckpoints()
    {
        var builder = Builder(Short(kept: true) with { SampledShort = false });
        Assert.Equal(DictionaryFeed.Pending, builder.Feed(Longs(2_000, Ten), null, 2_000).Outcome);
    }

    [Fact]
    public void AVerdictAtTheFirstPage_IsNotShort()
    {
        var builder = Builder(null);
        int values = FirstPageBytes / 8 + 1;
        Assert.Equal(DictionaryFeed.Declined, builder.Feed(Longs(values, Distinct), null, values).Outcome);
        Assert.False(builder.SampledShort);
    }

    [Fact]
    public void ATableSizedFromTheLastTrial_BuildsTheSamePage()
    {
        // Sized for 10 entries and given 5,000: the table grows past its size as it would from nothing.
        var sized = DictionaryBuilder.Create(
            PhysicalType.ByteArray, 0, ParquetWriteOptions.Default, new DictionaryTrial(true, true, 4_000, 10, 60))!;
        var unsized = DictionaryBuilder.Create(PhysicalType.ByteArray, 0, ParquetWriteOptions.Default)!;
        var values = new StringArray.Builder().AppendRange(Enumerable.Range(0, 20_000).Select(i => $"v{i % 5_000}")).Build();
        sized.Feed(values, null, values.Length);
        unsized.Feed(values, null, values.Length);
        Assert.True(sized.Decide());
        Assert.True(unsized.Decide());
        Assert.Equal(unsized.ToPage(), sized.ToPage());
    }

    // ───── Through the file writer ─────

    private static readonly Apache.Arrow.Schema Schema = new Apache.Arrow.Schema.Builder()
        .Field(f => f.Name("kept").DataType(Int64Type.Default).Nullable(true))
        .Field(f => f.Name("refused").DataType(Int64Type.Default).Nullable(false))
        .Field(f => f.Name("text").DataType(StringType.Default).Nullable(true))
        .Field(f => f.Name("dec").DataType(new Decimal128Type(18, 2)).Nullable(true))
        .Field(f => f.Name("list").DataType(new ListType(new Field("item", Int32Type.Default, true))).Nullable(true))
        .Build();

    private static RecordBatch Batch(int start, int rows)
    {
        var kept = new Int64Array.Builder();
        var refused = new Int64Array.Builder();
        var text = new StringArray.Builder();
        var dec = new Decimal128Array.Builder(new Decimal128Type(18, 2));
        var list = new ListArray.Builder(Int32Type.Default);
        var items = (Int32Array.Builder)list.ValueBuilder;
        for (int i = start; i < start + rows; i++)
        {
            if (i % 7 == 0) kept.AppendNull(); else kept.Append(i % 13);
            refused.Append(Distinct(i));
            if (i % 5 == 0) text.AppendNull(); else text.Append($"city-{i % 300}");
            if (i % 11 == 0) dec.AppendNull(); else dec.Append(i % 1000 / 100m);
            if (i % 9 == 0) list.AppendNull();
            else
            {
                list.Append();
                for (int k = 0; k < i % 4; k++) items.Append(i % 17 + k);
            }
        }
        return new RecordBatch(Schema, [kept.Build(), refused.Build(), text.Build(), dec.Build(), list.Build()], rows);
    }

    private async Task<byte[]> WriteAsync(Action<ParquetFileWriter> configure)
    {
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".parquet");
        // Row groups of 3,000 rows from batches of 1,300: chunks far smaller than a first page, opened and filled by
        // different batches, and batches cut across row groups. Nullable, nested, narrowed-decimal and string leaves.
        var options = ParquetWriteOptions.Default with { RowGroupMaxRows = 3_000 };
        await using (var writer = new ParquetFileWriter(new LocalSequentialFile(path), ownsFile: true, options))
        {
            configure(writer);
            for (int start = 0; start < 40_000; start += 1_300)
                await writer.WriteBatchAsync(Batch(start, Math.Min(1_300, 40_000 - start)));
            await writer.CloseAsync();
        }
        return File.ReadAllBytes(path);
    }

    [Fact]
    public async Task DecidingEarly_WritesTheSameFile()
    {
        // Every column's verdict is the same in each row group, so the memory of the last trial decides every chunk
        // after the first early, and the backoff's skipped chunks are written as refused ones are.
        var remembered = await WriteAsync(_ => { });
        var forgotten = await WriteAsync(w => w.RemembersDictionaryRefusals = false);
        Assert.Equal(forgotten, remembered);
    }
}
