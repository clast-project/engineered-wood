// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using BenchmarkDotNet.Attributes;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;

namespace EngineeredWood.Iceberg.Benchmarks;

/// <summary>
/// #1057 parts 4 and 5: a partition of <see cref="EqualityDeleteData.PartitionFiles"/> data files (131,072 rows each,
/// unique long keys, 2M rows in all) that share one partition-scoped equality-delete file of <see cref="DeleteKeys"/>
/// keys, read task by task as <see cref="IcebergTableReader.ReadAsync(ScanPlan, CancellationToken)"/> reads a plan.
/// Each <see cref="Read"/> is one scan by a new reader, which loads the delete file once (#1057 part 4); before, every
/// task loaded it again. Compare with <see cref="EqualityDeleteReadBenchmarks"/>'s one file of
/// the same rows, which loads it once.
/// <para>Run from this project's directory with <c>--filter *SharedDeleteFileBenchmarks*</c>.</para>
/// </summary>
[Config(typeof(WarmConfig))]
public class SharedDeleteFileBenchmarks
{
    [Params(0, 10, 10_000, 1_000_000)]
    public int DeleteKeys { get; set; }

    /// <summary>True: the equality deletes go into the Parquet row filter (#1057 part 1); false: applied to the batches read, as before.</summary>
    [Params(false, true)]
    public bool PushDown { get; set; }

    [ParamsSource(nameof(Stores))]
    public Store Store { get; set; }

    public static IEnumerable<Store> Stores => BenchmarkStores.Available;

    private TableMetadata _metadata = null!;
    private EngineeredWood.IO.StorageResolver _resolver = null!;
    private List<FileScanTask> _tasks = null!;
    private Schema _schema = null!;

    [GlobalSetup]
    public void Setup()
    {
        EqualityDeleteData.EnsurePartitionAsync().GetAwaiter().GetResult();
        var files = Enumerable.Range(0, EqualityDeleteData.PartitionFiles).Select(EqualityDeleteData.PartitionFileName).ToList();
        var deletes = new List<Manifest.DataFile>();
        if (DeleteKeys > 0)
        {
            EqualityDeleteData.EnsureDeleteFileAsync(KeyType.Long, KeyLayout.Unique, DeleteKeys).GetAwaiter().GetResult();
            string name = EqualityDeleteData.DeleteFileName(KeyType.Long, KeyLayout.Unique, DeleteKeys);
            deletes.Add(EqualityDeleteData.DeleteFileEntry(name, DeleteKeys));
            files.Add(name);
        }

        _schema = EqualityDeleteData.Schema(KeyType.Long);
        _metadata = TableMetadata.Create(_schema);
        _resolver = BenchmarkStores.Resolver(Store, files);
        int rows = EqualityDeleteData.Rows / EqualityDeleteData.PartitionFiles;
        _tasks = Enumerable.Range(0, EqualityDeleteData.PartitionFiles)
            .Select(f => EqualityDeleteData.Task(EqualityDeleteData.DataFileEntry(EqualityDeleteData.PartitionFileName(f), rows), deletes))
            .ToList();

        long kept = Read();
        long expected = EqualityDeleteData.Rows - (DeleteKeys > 0 ? EqualityDeleteData.DeletedRows(KeyLayout.Unique, DeleteKeys) : 0);
        if (kept != expected)
            throw new InvalidOperationException($"Read {kept} rows; expected {expected}.");
        Console.WriteLine($"// #1057 partition, {DeleteKeys} keys: {kept} rows kept");
    }

    [GlobalCleanup]
    public void Cleanup() => BenchmarkStores.Release(Store);

    [Benchmark]
    public long Read()
    {
        // A reader per scan: what it keeps from one scan must not make the next one's work.
        var reader = new IcebergTableReader(_metadata, _resolver) { PushesEqualityDeletes = PushDown };
        long rows = 0;
        foreach (var task in _tasks)
            rows += EqualityDeleteData.CountAsync(reader, task, _schema).GetAwaiter().GetResult();
        return rows;
    }
}
