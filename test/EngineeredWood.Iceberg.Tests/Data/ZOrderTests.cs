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
