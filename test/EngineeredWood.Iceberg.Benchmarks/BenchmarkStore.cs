// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Azure.Storage.Blobs;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using Perfolizer.Horology;
using EngineeredWood.IO;
using EngineeredWood.IO.Azure;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Benchmarks;

/// <summary>Where the benchmark files are read from.</summary>
public enum Store
{
    /// <summary>The local disk (warm OS cache).</summary>
    Local,

    /// <summary>
    /// The local files behind <see cref="SimulatedObjectStore"/>: 5 ms per request plus 200 MB/s, nearby ranges
    /// coalesced and the object-store concurrency hint reported, so the Parquet reader behaves as on S3 (two passes,
    /// 4 requests in flight).
    /// </summary>
    Simulated,

    /// <summary>
    /// Azurite (the Azure Blob emulator) on <c>127.0.0.1:10000</c>, through <see cref="AzureTableFileSystem"/>: the real
    /// SDK and HTTP stack, with loopback latency. Offered only when <c>EW_BENCH_AZURITE=1</c>.
    /// </summary>
    Azurite,
}

internal static class BenchmarkStores
{
    public static IEnumerable<Store> Available =>
        Environment.GetEnvironmentVariable("EW_BENCH_AZURITE") == "1"
            ? [Store.Local, Store.Simulated, Store.Azurite]
            : [Store.Local, Store.Simulated];

    /// <summary>A resolver that maps <see cref="EqualityDeleteData.Prefix"/> to <paramref name="store"/>, holding <paramref name="files"/>.</summary>
    public static StorageResolver Resolver(Store store, IEnumerable<string> files)
    {
        var local = new LocalTableFileSystem(EqualityDeleteData.Root);
        ITableFileSystem fs = store switch
        {
            Store.Local => local,
            Store.Simulated => new SimulatedObjectStore(local, TimeSpan.FromMilliseconds(5), bytesPerSecond: 200L << 20),
            Store.Azurite => Azurite(files),
            _ => throw new ArgumentOutOfRangeException(nameof(store)),
        };
        if (store == Store.Simulated)
            SimulatedObjectStore.BeginHighResolutionTimers();
        return new StorageResolver().Register(EqualityDeleteData.Prefix, fs);
    }

    public static void Release(Store store)
    {
        if (store == Store.Simulated)
            SimulatedObjectStore.EndHighResolutionTimers();
    }

    private static AzureTableFileSystem Azurite(IEnumerable<string> files)
    {
        // Azurite refuses the SDK's newest service version (reference_cloud_emulator_oracles).
        var container = new BlobContainerClient(
            "UseDevelopmentStorage=true", "ew-iceberg-bench",
            new BlobClientOptions(BlobClientOptions.ServiceVersion.V2024_11_04));
        container.CreateIfNotExists();
        foreach (string name in files)
        {
            var blob = container.GetBlobClient(name);
            long size = new FileInfo(Path.Combine(EqualityDeleteData.Root, name)).Length;
            if (blob.Exists() && blob.GetProperties().Value.ContentLength == size)
                continue;
            blob.Upload(Path.Combine(EqualityDeleteData.Root, name), overwrite: true);
        }
        return new AzureTableFileSystem(container);
    }
}

/// <summary>
/// Enough warm-up that tiered compilation has finished: at least 10 x 250 ms before the first timed iteration, where
/// BenchmarkDotNet's default can stop after a few hundred milliseconds of tier-0 and OSR code.
/// </summary>
public sealed class WarmConfig : ManualConfig
{
    public WarmConfig()
    {
        AddJob(Job.Default
            .WithWarmupCount(10)
            .WithIterationCount(15)
            .WithMinIterationTime(TimeInterval.FromMilliseconds(250)));
        AddDiagnoser(MemoryDiagnoser.Default);
    }
}
