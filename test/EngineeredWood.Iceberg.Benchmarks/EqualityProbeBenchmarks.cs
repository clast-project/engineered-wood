// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using BenchmarkDotNet.Attributes;
using EngineeredWood.Iceberg.Data;

namespace EngineeredWood.Iceberg.Benchmarks;

/// <summary>
/// #1057 part 3: probing a loaded delete set alone, with no Parquet read: <see cref="EqualityDeletes.Keeps"/> (the
/// pushed-down row filter's answer for a batch of values) and <see cref="EqualityDeletes.Kept"/> (the post-filter), over
/// <see cref="Rows"/> distinct keys of <see cref="EqualityDeleteData"/>'s unique layout, as one plain Arrow column.
/// Divide by <see cref="Rows"/> for the cost of a row.
/// <para>Run from this project's directory with <c>--filter *EqualityProbeBenchmarks*</c>.</para>
/// </summary>
[Config(typeof(WarmConfig))]
public class EqualityProbeBenchmarks
{
    /// <summary>The rows probed per call: a quarter of the data file, one row group.</summary>
    public const int Rows = EqualityDeleteData.RowGroupRows;

    [Params(KeyType.Long, KeyType.String)]
    public KeyType Key { get; set; }

    [Params(10, 10_000, 1_000_000)]
    public int DeleteKeys { get; set; }

    private EqualityDeletes _deletes = null!;
    private IArrowArray[] _columns = null!;
    private RecordBatch _batch = null!;

    [GlobalSetup]
    public void Setup()
    {
        EqualityDeleteData.EnsureDeleteFileAsync(Key, KeyLayout.Unique, DeleteKeys).GetAwaiter().GetResult();
        string name = EqualityDeleteData.DeleteFileName(Key, KeyLayout.Unique, DeleteKeys);
        var field = EqualityDeleteData.Schema(Key).Fields[0];
        _deletes = EqualityDeletes.ReadAsync(
                [EqualityDeleteData.DeleteFileEntry(name, DeleteKeys)], "data.parquet", id => id == 1 ? field : null,
                BenchmarkStores.Resolver(Store.Local, [name]), cache: null, CancellationToken.None)
            .AsTask().GetAwaiter().GetResult()!;

        var keys = new long[Rows];
        for (int row = 0; row < Rows; row++)
            keys[row] = 2 * EqualityDeleteData.Entity(row, KeyLayout.Unique);
        IArrowArray column;
        if (Key == KeyType.Long)
        {
            column = new Int64Array.Builder().AppendRange(keys).Build();
        }
        else
        {
            var builder = new StringArray.Builder();
            foreach (long key in keys)
                builder.Append(EqualityDeleteData.StringKey(key));
            column = builder.Build();
        }
        _columns = [column];
        _batch = new RecordBatch(new Apache.Arrow.Schema.Builder().Field(f => f.Name("key").DataType(column.Data.DataType)).Build(), _columns, Rows);

        int kept = Keeps();
        Console.WriteLine($"// #1057 probe {Key} x {DeleteKeys:N0} keys: {Rows - kept:N0} of {Rows:N0} rows deleted");
        if (kept != Kept())
            throw new InvalidOperationException("Keeps and Kept disagree.");
    }

    [Benchmark]
    public int Keeps()
    {
        using var mask = _deletes.Keeps(0, _columns, Rows);
        return BitUtility.CountBits(mask.ValueBuffer.Span, 0, Rows); // no nulls: the set bits are the rows kept
    }

    [Benchmark]
    public int Kept() => _deletes.Kept(_batch, _ => 0).Length;
}
