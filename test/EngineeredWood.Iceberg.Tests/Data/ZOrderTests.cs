// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Iceberg.Data.Writing;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// The z-value a z-order compaction (#1163) sorts by (<see cref="ZOrder"/>, <see cref="ZValue"/>): how the columns'
/// bits interleave, that it keeps each column's order, and that a sort's buffer counts it. Java's own bytes are checked
/// in <see cref="RewriteDataFilesOracleTests"/>.
/// </summary>
public sealed class ZOrderTests : IDisposable
{
    private readonly string _spill = Path.Combine(Path.GetTempPath(), $"iceberg-zorder-{Guid.NewGuid():N}");

    public ZOrderTests() => Directory.CreateDirectory(_spill);

    public void Dispose()
    {
        try { Directory.Delete(_spill, recursive: true); } catch (IOException) { }
    }

    private static byte[] Interleave(int size, params byte[][] columns)
    {
        var output = new byte[size];
        ZOrder.Interleave(columns, output);
        return output;
    }

    [Fact]
    public void Bits_AreTakenOneFromEachColumnInTurn_MostSignificantFirst()
    {
        // a7 b7 a6 b6 ... of a = 11110000 and b = 00001111.
        Assert.Equal(new byte[] { 0xAA, 0x55 }, Interleave(2, [0xF0], [0x0F]));
        // Three columns: a7 b7 c7 a6 b6 c6 a5 b5 | c5 a4 b4 c4 ...
        Assert.Equal(new byte[] { 0b100_100_10, 0b0_100_100_1, 0b00_100_100 }, Interleave(3, [0xFF], [0x00], [0x00]));
    }

    [Fact]
    public void AColumnOutOfBytes_IsSkipped()
    {
        // a is one byte, b two: once a's byte is used, b's second byte follows on its own.
        Assert.Equal(new byte[] { 0xAA, 0xAA, 0xC3 }, Interleave(3, [0xFF], [0x00, 0xC3]));
    }

    [Fact]
    public void TheOutput_StopsWhenFull()
    {
        Assert.Equal(new byte[] { 0xAA }, Interleave(1, [0xF0, 0x12], [0x0F, 0x34]));
        Assert.Equal(new byte[] { 0x12 }, Interleave(1, [0x12, 0x34, 0x56]));
    }

    [Fact]
    public void Widths_AreCappedAsEachColumnIsAdded()
    {
        IcebergType[] types = [IcebergType.Int, IcebergType.String, IcebergType.Double];
        var (contributions, width) = ZOrder.Widths(types, 3, int.MaxValue);
        Assert.Equal([8, 3, 8], contributions);
        Assert.Equal(19, width);
        Assert.Equal(10, ZOrder.Widths(types, 3, 10).Width);
        // uuid and binary (and string and fixed) take the variable-length contribution.
        (contributions, width) = ZOrder.Widths([IcebergType.Uuid, IcebergType.Binary, new FixedType(2)], 20, int.MaxValue);
        Assert.Equal([20, 20, 20], contributions);
        Assert.Equal(60, width);
    }

    /// <summary>For each column, rows that differ only in it are in its order, whatever the others hold: the property a
    /// z-value has, for every type's ordered bytes.</summary>
    [Fact]
    public void ZValues_KeepEachColumnsOrder()
    {
        var random = new Random(1163);
        var schema = new Schema(0,
        [
            new NestedField(1, "i", IcebergType.Long, false),
            new NestedField(2, "d", IcebergType.Double, false),
            new NestedField(3, "s", IcebergType.String, false),
        ]);
        var zValue = new ZValue(schema, schema.Fields, varLengthContribution: 4, maxOutputSize: int.MaxValue);
        for (int round = 0; round < 200; round++)
        {
            long i = random.Next(-1000, 1000);
            double d = (random.NextDouble() - 0.5) * 1e6;
            string s = new string((char)random.Next('a', 'z'), random.Next(0, 6));
            int column = round % 3;
            // Two rows, the second greater in one column only.
            var rows = new[] { (i, d, s), column switch
            {
                0 => (i + random.Next(1, 100), d, s),
                1 => (i, d + random.NextDouble() * 10 + 1e-3, s),
                _ => (i, d, s + "z"),
            } };
            using var batch = Batch(rows);
            var keys = (FixedBytesKeys)zValue.Keys(batch);
            Assert.True(keys.CompareTo(0, keys, 1) <= 0, $"{rows[0]} then {rows[1]}");
        }
    }

    [Fact]
    public void SortKeys_CountTheZValuesWidth_AndOrderByItAfterTheirFields()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "i", IcebergType.Long, false),
            new NestedField(2, "d", IcebergType.Double, false),
            new NestedField(3, "s", IcebergType.String, false),
        ]);
        var zValue = new ZValue(schema, [schema.Fields[0], schema.Fields[2]], varLengthContribution: 5, maxOutputSize: int.MaxValue);
        Assert.Equal(13, zValue.Width);
        var byDThenZ = new SortKeys(schema, [new SortField(2, Transform.Identity, SortDirection.Desc, NullOrder.NullsFirst)], zValue);
        Assert.Equal(13, byDThenZ.FixedKeyBytesPerRow);
        Assert.Equal(0, new SortKeys(schema, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)]).FixedKeyBytesPerRow);

        using var batch = Batch([(1L, 1.0, "b"), (2L, 2.0, "a"), (1L, 2.0, "a")]);
        var keys = byDThenZ.Of(batch);
        // d descending first: rows 1 and 2 (d = 2) before row 0; between them, the z-value of (i, s).
        Assert.True(byDThenZ.Compare(keys, 1, keys, 0) < 0);
        Assert.True(byDThenZ.Compare(keys, 2, keys, 1) < 0);
    }

    [Fact]
    public async Task ASortsBuffer_CountsTheZValues_SoAWideOneSpillsSooner()
    {
        var schema = new Schema(0, [new NestedField(1, "i", IcebergType.Long, false), new NestedField(2, "d", IcebergType.Double, false), new NestedField(3, "s", IcebergType.String, false)]);
        var rows = Enumerable.Range(0, 1000).Select(n => ((long)n, (double)n, $"s{n}")).ToArray();
        (long, double, string)[] last = [(-1L, -1.0, "")];
        long arrowBytes;
        using (var probe = Batch(rows))
        using (var one = Batch(last))
            arrowBytes = EngineeredWood.Arrow.ArrowSizes.EstimatedBytes(probe) + EngineeredWood.Arrow.ArrowSizes.EstimatedBytes(one);
        // Room for the rows and 17-byte z-values (i and d take 8 bytes each, s one), not 80-byte ones (s 64).
        long buffer = arrowBytes + 1001 * 17 + 64;

        async Task<int> RunsAsync(int varLength)
        {
            var keys = new SortKeys(schema, [], new ZValue(schema, schema.Fields, varLength, int.MaxValue));
            await using var sorter = new ExternalSorter(keys, buffer, _spill);
            await sorter.AddAsync(Batch(rows), CancellationToken.None);
            await sorter.AddAsync(Batch(last), CancellationToken.None);
            int count = 0;
            await foreach (var sorted in sorter.SortedAsync(CancellationToken.None))
                count += sorted.Length;
            Assert.Equal(1001, count);
            return sorter.RunCount;
        }

        Assert.Equal(0, await RunsAsync(varLength: 1));
        Assert.True(await RunsAsync(varLength: 64) > 0);
    }

    /// <summary>The z-values of <paramref name="batch"/> as Java computes them: every column encoded at its whole
    /// contribution, then interleaved into the first width bytes.</summary>
    private static byte[][] Reference(RecordBatch batch, IcebergType[] types, int varLength, int maxOutput)
    {
        var (contributions, width) = ZOrder.Widths(types, varLength, maxOutput);
        var encoded = new byte[types.Length][];
        for (int c = 0; c < types.Length; c++)
        {
            encoded[c] = new byte[batch.Length * contributions[c]];
            ZOrder.Encode(batch.Column(c), types[c], contributions[c], encoded[c]);
        }
        var values = new byte[batch.Length][];
        for (int r = 0; r < batch.Length; r++)
        {
            values[r] = new byte[width];
            ZOrder.Interleave(encoded, contributions, r, values[r]);
        }
        return values;
    }

    private static readonly Schema ThreeColumns = new(0,
    [
        new NestedField(1, "i", IcebergType.Long, false),
        new NestedField(2, "d", IcebergType.Double, false),
        new NestedField(3, "s", IcebergType.String, false),
    ]);

    /// <summary>
    /// A column stores no more of its bytes than the z-value can read, and a batch is encoded a chunk of rows at a time:
    /// the z-values are still Java's. A string is cut to a whole character at its contribution, not at what is stored:
    /// "aaé" in 8 bytes keeps é's first byte (0xC3) among the 3 a z-value of 3 bytes reads, where a cut at 3 would not.
    /// </summary>
    [Theory]
    [InlineData(8, 3, 40)]
    [InlineData(8, 1, 40)]
    [InlineData(3, 20, 40)]
    [InlineData(100_000, 200_000, 50)]
    [InlineData(100_000, 5, 50)]
    public void ClampedChunkedZValues_AreJavas(int varLength, int maxOutput, int rows)
    {
        var random = new Random(varLength ^ maxOutput);
        string[] words = ["aaé", "aé", "é", "a\U0001F600b", "", "zz", "\u00FFx", "abcdefghij"];
        var data = Enumerable.Range(0, rows)
            .Select(n => ((long)random.Next(-500, 500), (random.NextDouble() - 0.5) * 1e3, words[random.Next(words.Length)] + new string('q', random.Next(0, 3))))
            .ToArray();
        using var batch = Batch(data);
        var zValue = new ZValue(ThreeColumns, ThreeColumns.Fields, varLength, maxOutput);

        var keys = (FixedBytesKeys)zValue.Keys(batch);

        var expected = Reference(batch, [IcebergType.Long, IcebergType.Double, IcebergType.String], varLength, maxOutput);
        for (int r = 0; r < rows; r++)
            Assert.Equal(expected[r], keys.Value(r).ToArray());
    }

    [Fact]
    public void AStringPrefix_IsCutAtItsContribution_ThenStored()
    {
        byte[] aae = System.Text.Encoding.UTF8.GetBytes("aaé");
        var whole = new byte[8];
        ZOrder.Utf8Prefix(aae, whole);
        var stored = new byte[3];
        ZOrder.Utf8Prefix(aae, 8, stored);
        Assert.Equal(whole.Take(3), stored);
        Assert.Equal(new byte[] { 0x61, 0x61, 0xC3 }, stored);
        // Cut at 3 itself, é does not fit whole.
        var cut = new byte[3];
        ZOrder.Utf8Prefix(aae, cut);
        Assert.Equal(new byte[] { 0x61, 0x61, 0x00 }, cut);
    }

    /// <summary>A wide contribution cut short by max-output-size allocates for what the z-value reads: 65,536 rows of
    /// a 65,536-byte contribution would be 4 GiB encoded whole (an int product that wraps to 0).</summary>
    [Fact]
    public void AWideContribution_CutShortByMaxOutputSize_EncodesWithinBounds()
    {
        var schema = new Schema(0, [new NestedField(1, "s", IcebergType.String, false)]);
        var s = new StringArray.Builder();
        for (int i = 0; i < 65_536; i++)
            s.Append(i % 2 == 0 ? "b" : "a");
        using var batch = new RecordBatch(new Apache.Arrow.Schema([new Field("s", Apache.Arrow.Types.StringType.Default, false)], null),
            [s.Build()], 65_536);
        var zValue = new ZValue(schema, schema.Fields, varLengthContribution: 65_536, maxOutputSize: 1);

        var keys = (FixedBytesKeys)zValue.Keys(batch);

        Assert.Equal(1, zValue.Width);
        Assert.Equal((byte)'b', keys.Value(0)[0]);
        Assert.Equal((byte)'a', keys.Value(1)[0]);
    }

    [Fact]
    public void ZValuesThatCannotFitOneArray_AreRefusedClearly()
    {
        var schema = new Schema(0, [new NestedField(1, "s", IcebergType.String, false)]);
        var s = new StringArray.Builder();
        for (int i = 0; i < 3; i++)
            s.Append("x");
        using var batch = new RecordBatch(new Apache.Arrow.Schema([new Field("s", Apache.Arrow.Types.StringType.Default, false)], null),
            [s.Build()], 3);
        var zValue = new ZValue(schema, schema.Fields, varLengthContribution: int.MaxValue, maxOutputSize: int.MaxValue);

        var e = Assert.Throws<InvalidOperationException>(() => zValue.Keys(batch));
        Assert.Contains("max-output-size or var-length-contribution", e.Message);
    }

    /// <summary>
    /// One batch whose z-values alone are 40 times the buffer is added a slice at a time, each spilled as it fills the
    /// buffer, so no spill computes keys for much more than the buffer holds; the rows still come out in z-value order,
    /// ties in the order added.
    /// </summary>
    [Fact]
    public async Task ABatchLargerThanTheBuffer_IsSpilledInSlices_OfAboutTheBuffer()
    {
        const int rows = 10_000;
        const long buffer = 1 << 20;
        var keys = new SortKeys(ThreeColumns, [], new ZValue(ThreeColumns, ThreeColumns.Fields, 4096, int.MaxValue));
        var random = new Random(1168);
        var data = Enumerable.Range(0, rows)
            .Select(n => ((long)random.Next(-50, 50), (double)random.Next(-5, 5), $"s{random.Next(0, 20)}")).ToArray();

        byte[][] z;
        using (var whole = Batch(data))
            z = Reference(whole, [IcebergType.Long, IcebergType.Double, IcebergType.String], 4096, int.MaxValue);
        var expected = Enumerable.Range(0, rows)
            .OrderBy(i => z[i], Comparer<byte[]>.Create((x, y) => x.AsSpan().SequenceCompareTo(y)))
            .Select(i => data[i]).ToList();

        var actual = new List<(long, double, string)>();
        int runs;
        await using (var sorter = new ExternalSorter(keys, buffer, _spill))
        {
            await sorter.AddAsync(Batch(data), CancellationToken.None);
            runs = sorter.RunCount;
            await foreach (var sorted in sorter.SortedAsync(CancellationToken.None))
            {
                var ids = (Int64Array)sorted.Batch.Column(0);
                var ds = (DoubleArray)sorted.Batch.Column(1);
                var ss = (StringArray)sorted.Batch.Column(2);
                for (int r = sorted.Offset; r < sorted.Offset + sorted.Length; r++)
                    actual.Add((ids.GetValue(r)!.Value, ds.GetValue(r)!.Value, ss.GetString(r)));
            }
        }

        // 4,112 bytes of z-value a row and a few of Arrow: about 255 rows fill the buffer.
        long rowBytes = 8 + 8 + 4096;
        Assert.InRange(runs, rows * rowBytes / buffer - 2, rows * rowBytes / buffer + 2);
        Assert.Equal(expected, actual);
        Assert.Empty(Directory.EnumerateFileSystemEntries(_spill).SelectMany(d => Directory.EnumerateFiles(d)));
    }

    private static RecordBatch Batch(IEnumerable<(long I, double D, string S)> rows)
    {
        var i = new Int64Array.Builder();
        var d = new DoubleArray.Builder();
        var s = new StringArray.Builder();
        int length = 0;
        foreach (var row in rows)
        {
            i.Append(row.I);
            d.Append(row.D);
            s.Append(row.S);
            length++;
        }
        var arrow = new Apache.Arrow.Schema(
            [new Field("i", Int64Type.Default, false), new Field("d", Apache.Arrow.Types.DoubleType.Default, false), new Field("s", Apache.Arrow.Types.StringType.Default, false)], null);
        return new RecordBatch(arrow, [i.Build(), d.Build(), s.Build()], length);
    }
}
