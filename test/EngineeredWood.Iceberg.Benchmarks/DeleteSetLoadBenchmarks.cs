// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using BenchmarkDotNet.Attributes;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Benchmarks;

/// <summary>
/// #1057: loading one equality-delete file of <see cref="DeleteKeys"/> keys into the reader's delete set, alone
/// (<c>EqualityDeletes.ReadAsync</c>): the part of <see cref="EqualityDeleteReadBenchmarks"/>'s time that does not
/// depend on the data file, and what a shared delete file costs each task (<see cref="SharedDeleteFileBenchmarks"/>).
/// <para>Run from this project's directory with <c>--filter *DeleteSetLoadBenchmarks*</c>.</para>
/// </summary>
[Config(typeof(WarmConfig))]
public class DeleteSetLoadBenchmarks
{
    [Params(KeyType.Long, KeyType.String)]
    public KeyType Key { get; set; }

    [Params(10, 10_000, 1_000_000)]
    public int DeleteKeys { get; set; }

    [ParamsSource(nameof(Stores))]
    public Store Store { get; set; }

    public static IEnumerable<Store> Stores => BenchmarkStores.Available;

    private StorageResolver _resolver = null!;
    private List<Manifest.DataFile> _files = null!;
    private NestedField _field = null!;

    [GlobalSetup]
    public void Setup()
    {
        EqualityDeleteData.EnsureDeleteFileAsync(Key, KeyLayout.Unique, DeleteKeys).GetAwaiter().GetResult();
        string name = EqualityDeleteData.DeleteFileName(Key, KeyLayout.Unique, DeleteKeys);
        _files = [EqualityDeleteData.DeleteFileEntry(name, DeleteKeys)];
        _resolver = BenchmarkStores.Resolver(Store, [name]);
        _field = EqualityDeleteData.Schema(Key).Fields[0];
    }

    [GlobalCleanup]
    public void Cleanup() => BenchmarkStores.Release(Store);

    [Benchmark]
    public object? Load() =>
        EqualityDeletes.ReadAsync(_files, "data.parquet", id => id == 1 ? _field : null, _resolver, cache: null, CancellationToken.None)
            .AsTask().GetAwaiter().GetResult();
}
