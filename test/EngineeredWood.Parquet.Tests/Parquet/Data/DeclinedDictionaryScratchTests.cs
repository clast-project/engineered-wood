// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Data;

namespace EngineeredWood.Tests.Parquet.Data;

/// <summary>
/// A declined dictionary lets go of the chunk's index scratch, which only a dictionary takes: kept, it held an array of
/// an append's length for the rest of the row group (#1227). Letting go must change nothing in what is written.
/// </summary>
public class DeclinedDictionaryScratchTests
{
    private static readonly string[] Path = ["c"];

    /// <summary>
    /// Appends of 1,000 strings: <paramref name="distinct"/> picks from 20 values (a dictionary that is kept) or makes
    /// every one different (one that is declined at its first-page test, partway through the chunk).
    /// </summary>
    private static List<StringArray> Appends(bool distinct, int count)
    {
        var random = new Random(1227);
        var appends = new List<StringArray>();
        for (int a = 0; a < count; a++)
        {
            var b = new StringArray.Builder();
            for (int i = 0; i < 1000; i++)
            {
                if (i % 11 == 0)
                    b.AppendNull();
                else
                    b.Append(distinct ? $"value-{a:D4}-{i:D4}-{random.Next():X8}" : "v" + random.Next(20));
            }
            appends.Add(b.Build());
        }
        return appends;
    }

    private static ColumnChunkWriter NewWriter() =>
        new(Path, PhysicalType.ByteArray, 0, maxDefLevel: 1, maxRepLevel: 0,
            ParquetWriteOptions.Default with { DataPageSize = 8 << 10 });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DeclinedDictionary_LetsGoOfIndexScratch_ForTheRestOfTheChunk(bool detach)
    {
        // ~30 KiB of values an append: the first-page test (1 MiB) falls well inside 80 appends.
        var appends = Appends(distinct: true, count: 80);
        var writer = NewWriter();
        bool declined = false;
        foreach (var append in appends)
        {
            writer.AppendFlat(append);
            if (detach)
                writer.Detach();
            // Held while the dictionary is undecided; once it is declined, never taken again.
            if (!writer.HoldsIndexScratch)
                declined = true;
            else
                Assert.False(declined, "index scratch taken again after the dictionary was declined");
        }

        Assert.True(declined, "the dictionary was not declined before Finish");
        var result = writer.Finish();
        Assert.DoesNotContain(Encoding.RleDictionary, result.MetaData.Encodings);
        GC.KeepAlive(appends);
    }

    [Fact]
    public void KeptDictionary_KeepsIndexScratch()
    {
        var appends = Appends(distinct: false, count: 80);
        var writer = NewWriter();
        foreach (var append in appends)
        {
            writer.AppendFlat(append);
            writer.Detach();
        }

        Assert.True(writer.HoldsIndexScratch);
        Assert.Contains(Encoding.RleDictionary, writer.Finish().MetaData.Encodings);
        GC.KeepAlive(appends);
    }

    [Fact]
    public void DeclinedDictionary_WritesTheSameWithAndWithoutDetach()
    {
        // Without Detach every append allocates its own arrays; with it they reuse the scratch the decline lets go of.
        var appends = Appends(distinct: true, count: 80);
        ColumnChunkWriter.ColumnChunkResult Write(bool detach)
        {
            var writer = NewWriter();
            foreach (var append in appends)
            {
                writer.AppendFlat(append);
                if (detach)
                    writer.Detach();
            }
            return writer.Finish();
        }

        var allocating = Write(detach: false);
        var detached = Write(detach: true);
        Assert.True(allocating.PageIndex!.PageLocations.Count > 3, $"{allocating.PageIndex.PageLocations.Count} pages");
        Assert.Equal(allocating.Data.ToArray(), detached.Data.ToArray());
        Assert.Equal(allocating.MetaData.Statistics!.NullCount, detached.MetaData.Statistics!.NullCount);
        GC.KeepAlive(appends);
    }
}
