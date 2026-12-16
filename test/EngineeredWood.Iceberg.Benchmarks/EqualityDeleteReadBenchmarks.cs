// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using BenchmarkDotNet.Attributes;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;

namespace EngineeredWood.Iceberg.Benchmarks;

/// <summary>
/// #1057 part 5: one task of <see cref="EqualityDeleteData"/>'s 2M-row data file with one equality-delete file of
/// <see cref="DeleteKeys"/> keys (0: no delete file), read whole (<see cref="KeyReturned"/>) or without the key, which
/// is then read for the deletes and dropped. The delete file is loaded inside every read, as the reader does per task
/// today; <see cref="DeleteSetLoadBenchmarks"/> times the load alone.
/// <para>Run from this project's directory with <c>--filter *EqualityDeleteReadBenchmarks*</c>.</para>
/// </summary>
[Config(typeof(WarmConfig))]
public class EqualityDeleteReadBenchmarks
{
    [Params(KeyType.Long, KeyType.String)]
    public KeyType Key { get; set; }

    [Params(KeyLayout.Unique, KeyLayout.GroupedDictionary, KeyLayout.GroupedPlain)]
    public KeyLayout Layout { get; set; }

    [Params(0, 10, 10_000, 1_000_000)]
    public int DeleteKeys { get; set; }

    [Params(true, false)]
    public bool KeyReturned { get; set; }

    /// <summary>True: the equality deletes go into the Parquet row filter (#1057 part 1); false: applied to the batches read, as before.</summary>
    [Params(false, true)]
    public bool PushDown { get; set; }

    [ParamsSource(nameof(Stores))]
    public Store Store { get; set; }

    public static IEnumerable<Store> Stores => [Store.Local];

    private IcebergTableReader _reader = null!;
    private FileScanTask _task = null!;
    private Schema _schema = null!;

    [GlobalSetup]
    public void Setup()
    {
        (_reader, _task, _schema) = EqualityDeleteSetup.Prepare(Store, Key, Layout, DeleteKeys, KeyReturned, PushDown);
    }

    [GlobalCleanup]
    public void Cleanup() => BenchmarkStores.Release(Store);

    [Benchmark]
    public long Read() => EqualityDeleteData.CountAsync(_reader, _task, _schema).GetAwaiter().GetResult();
}

/// <summary>
/// <see cref="EqualityDeleteReadBenchmarks"/> over object storage: <see cref="Store.Simulated"/>, and
/// <see cref="Store.Azurite"/> when <c>EW_BENCH_AZURITE=1</c> (start <c>azurite --silent --location &lt;dir&gt;</c> first).
/// <para>Run from this project's directory with <c>--filter *EqualityDeleteStoreBenchmarks*</c>.</para>
/// </summary>
[Config(typeof(WarmConfig))]
public class EqualityDeleteStoreBenchmarks
{
    [Params(KeyType.Long, KeyType.String)]
    public KeyType Key { get; set; }

    [Params(KeyLayout.Unique, KeyLayout.GroupedDictionary, KeyLayout.GroupedPlain)]
    public KeyLayout Layout { get; set; }

    [Params(0, 10, 10_000, 1_000_000)]
    public int DeleteKeys { get; set; }

    /// <summary>True: the equality deletes go into the Parquet row filter (#1057 part 1); false: applied to the batches read, as before.</summary>
    [Params(false, true)]
    public bool PushDown { get; set; }

    [ParamsSource(nameof(Stores))]
    public Store Store { get; set; }

    public static IEnumerable<Store> Stores => BenchmarkStores.Available.Where(s => s != Store.Local);

    private IcebergTableReader _reader = null!;
    private FileScanTask _task = null!;
    private Schema _schema = null!;

    [GlobalSetup]
    public void Setup()
    {
        (_reader, _task, _schema) = EqualityDeleteSetup.Prepare(Store, Key, Layout, DeleteKeys, keyReturned: true, PushDown);
    }

    [GlobalCleanup]
    public void Cleanup() => BenchmarkStores.Release(Store);

    [Benchmark]
    public long Read() => EqualityDeleteData.CountAsync(_reader, _task, _schema).GetAwaiter().GetResult();
}

internal static class EqualityDeleteSetup
{
    public static (IcebergTableReader Reader, FileScanTask Task, Schema Schema) Prepare(
        Store store, KeyType key, KeyLayout layout, int deleteKeys, bool keyReturned, bool pushDown)
    {
        EqualityDeleteData.EnsureDataFileAsync(key, layout).GetAwaiter().GetResult();
        string dataName = EqualityDeleteData.DataFileName(key, layout);
        var files = new List<string> { dataName };
        var deletes = new List<Manifest.DataFile>();
        if (deleteKeys > 0)
        {
            EqualityDeleteData.EnsureDeleteFileAsync(key, layout, deleteKeys).GetAwaiter().GetResult();
            string deleteName = EqualityDeleteData.DeleteFileName(key, layout, deleteKeys);
            files.Add(deleteName);
            deletes.Add(EqualityDeleteData.DeleteFileEntry(deleteName, deleteKeys));
        }

        var schema = EqualityDeleteData.Schema(key);
        var reader = new IcebergTableReader(TableMetadata.Create(schema), BenchmarkStores.Resolver(store, files))
        {
            PushesEqualityDeletes = pushDown,
        };
        var task = EqualityDeleteData.Task(EqualityDeleteData.DataFileEntry(dataName, EqualityDeleteData.Rows), deletes);
        var read = keyReturned ? schema : EqualityDeleteData.PayloadOnly(key);

        long rows = EqualityDeleteData.CountAsync(reader, task, read).GetAwaiter().GetResult();
        long expected = EqualityDeleteData.Rows - (deleteKeys > 0 ? EqualityDeleteData.DeletedRows(layout, deleteKeys) : 0);
        if (rows != expected)
            throw new InvalidOperationException($"Read {rows} rows; expected {expected}.");
        Console.WriteLine(
            $"// #1057 {key}/{layout}/{deleteKeys} keys, push down {pushDown}: {rows} rows kept ({100.0 * rows / EqualityDeleteData.Rows:F1}%); " +
            $"key encodings {EqualityDeleteData.KeyEncodingsAsync(dataName).GetAwaiter().GetResult()}");
        return (reader, task, read);
    }
}
