// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using System.Globalization;
using Apache.Arrow;
using Azure.Storage.Blobs;
using BenchmarkDotNet.Attributes;
using EngineeredWood.Benchmarks.Nv1210;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Azure;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Benchmarks;

/// <summary>How fast the caller takes batches.</summary>
public enum ViewConsumer
{
    /// <summary>Disposes each batch at once.</summary>
    Fast,

    /// <summary>Spins 2 ms per 65,536 rows.</summary>
    Slow,
}

/// <summary>What one read of a #1210 task measured. The reader's scan budget is its own, out of the benchmark's
/// reach.</summary>
public sealed class ViewRun(long rows, int batches, double ms)
{
    public long Rows { get; } = rows;

    public int Batches { get; } = batches;

    public double Ms { get; } = ms;
}

/// <summary>
/// #1210's Iceberg data: per shape, one Parquet file of 8 row groups of 2^20 rows (field ids on every field), and
/// position-delete files for the <see cref="ViewDeletes"/> cases. Under <c>%TEMP%\ew-nv1210-iceberg</c>.
/// </summary>
internal static class NestedViewIcebergData
{
    public const int Groups = 8;

    public const long Rows = (long)Groups * NestedViewData.GroupRows;

    public const string Prefix = "s3://ew-nv1210/";

    public static string Root { get; } = Path.Combine(Path.GetTempPath(), "ew-nv1210-iceberg");

    public static string DataName(ViewShape shape) => $"data-{shape}.parquet".ToLowerInvariant();

    public static string DeleteName(ViewDeletes deletes) => $"posdel-{deletes}.parquet".ToLowerInvariant();

    public static Schema Schema(ViewShape shape)
    {
        var fields = new List<NestedField> { new(1, "id", IcebergType.Long, true) };
        switch (shape)
        {
            case ViewShape.Flat:
                fields.Add(new NestedField(2, "amount", IcebergType.Double, true));
                fields.Add(new NestedField(3, "qty", IcebergType.Int, true));
                fields.Add(new NestedField(4, "ref", IcebergType.Long, false));
                break;
            case ViewShape.Struct:
                fields.Add(new NestedField(2, "s", new StructType(
                [
                    new NestedField(3, "x", IcebergType.Long, false),
                    new NestedField(4, "y", IcebergType.String, false),
                ]), false));
                break;
            case ViewShape.List:
                fields.Add(new NestedField(2, "l", new ListType(3, IcebergType.Long, false), false));
                break;
            case ViewShape.Map:
                fields.Add(new NestedField(2, "m", new MapType(3, IcebergType.String, 4, IcebergType.Long, false), false));
                break;
            case ViewShape.StructOfList:
                fields.Add(new NestedField(2, "s", new StructType(
                [
                    new NestedField(3, "x", IcebergType.Long, false),
                    new NestedField(4, "tags", new ListType(5, IcebergType.String, false), false),
                ]), false));
                break;
        }
        return new Schema(0, fields);
    }

    public static long LiveRows(ViewDeletes deletes) =>
        Rows - (Rows / (2 * NestedViewData.GroupRows)) * NestedViewData.DeletedPerFile(deletes, 2L * NestedViewData.GroupRows);

    private static readonly object Gate = new();

    public static void Ensure(ViewShape shape, ViewDeletes deletes)
    {
        lock (Gate)
        {
            Directory.CreateDirectory(Root);
            string data = Path.Combine(Root, DataName(shape));
            if (!File.Exists(data))
            {
                Write(data, new ParquetWriteOptions { RowGroupMaxRows = NestedViewData.GroupRows }, Rows,
                    (start, n) => NestedViewData.Rows(shape, start, n, ids: true));
            }

            if (deletes == ViewDeletes.None)
                return;
            string delete = Path.Combine(Root, DeleteName(deletes));
            if (File.Exists(delete))
                return;
            // Positions repeat the Delta tables' pattern, per pair of row groups.
            var positions = new List<long>();
            for (long p = 0; p < Rows; p++)
            {
                if (NestedViewData.Deleted(deletes, p % (2L * NestedViewData.GroupRows)))
                    positions.Add(p);
            }
            var schema = new Apache.Arrow.Schema(
            [
                new Field("file_path", Apache.Arrow.Types.StringType.Default, false, [new("PARQUET:field_id", "2147483546")]),
                new Field("pos", Apache.Arrow.Types.Int64Type.Default, false, [new("PARQUET:field_id", "2147483545")]),
            ], null);
            // Every data file shares the delete file: its rows name the shape's file, so one is written per shape.
            Write(delete, new ParquetWriteOptions(), positions.Count, (start, n) =>
            {
                var paths = new StringArray.Builder();
                var pos = new Int64Array.Builder();
                for (int i = 0; i < n; i++)
                {
                    paths.Append(Prefix + "{FILE}");
                    pos.Append(positions[(int)start + i]);
                }
                return new RecordBatch(schema, [paths.Build(), pos.Build()], n);
            });
        }
    }

    private static void Write(string path, ParquetWriteOptions options, long rows, Func<long, int, RecordBatch> batch)
    {
        string temporary = path + ".tmp";
        using (var stream = File.Create(temporary))
        {
        }
        var fs = new LocalTableFileSystem(Root);
        string name = Path.GetFileName(temporary);
        Task.Run(async () =>
        {
            await using var writer = new ParquetFileWriter(await fs.CreateAsync(name, overwrite: true), options: options);
            for (long start = 0; start < rows; start += 65_536)
            {
                using var b = batch(start, (int)Math.Min(65_536, rows - start));
                await writer.WriteBatchAsync(b);
            }
            await writer.CloseAsync();
        }).GetAwaiter().GetResult();
        File.Move(temporary, path);
    }

    public static StorageResolver Resolver(Store store, IEnumerable<string> files)
    {
        var local = new LocalTableFileSystem(Root);
        ITableFileSystem fs = store switch
        {
            Store.Local => local,
            Store.Simulated => new SimulatedObjectStore(local, TimeSpan.FromMilliseconds(5), bytesPerSecond: 200L << 20),
            Store.Azurite => Azurite(files),
            _ => throw new ArgumentOutOfRangeException(nameof(store)),
        };
        return new StorageResolver().Register(Prefix, fs);
    }

    private static AzureTableFileSystem Azurite(IEnumerable<string> files)
    {
        var container = new BlobContainerClient(
            "UseDevelopmentStorage=true", "ew-nv1210-iceberg",
            new BlobClientOptions(BlobClientOptions.ServiceVersion.V2024_11_04));
        container.CreateIfNotExists();
        foreach (string name in files)
        {
            var blob = container.GetBlobClient(name);
            long size = new FileInfo(Path.Combine(Root, name)).Length;
            if (blob.Exists() && blob.GetProperties().Value.ContentLength == size)
                continue;
            blob.Upload(Path.Combine(Root, name), overwrite: true);
        }
        return new AzureTableFileSystem(container);
    }
}

/// <summary>One #1210 Iceberg case: the shape's file read as one task, with the case's position deletes.</summary>
internal sealed class NestedViewIcebergCase
{
    private readonly IcebergTableReader _reader;
    private readonly FileScanTask _task;
    private readonly Schema _schema;
    private readonly ViewConsumer _consumer;

    public long ExpectedRows { get; }

    public NestedViewIcebergCase(ViewShape shape, ViewDeletes deletes, ViewConsumer consumer, Store store)
    {
        NestedViewIcebergData.Ensure(shape, deletes);
        string data = NestedViewIcebergData.DataName(shape);
        var files = new List<string> { data };
        var deleteFiles = new List<DataFile>();
        if (deletes != ViewDeletes.None)
        {
            // The delete file names its data file by a placeholder; a copy per shape names the real one.
            string template = Path.Combine(NestedViewIcebergData.Root, NestedViewIcebergData.DeleteName(deletes));
            string name = $"posdel-{deletes}-{shape}.parquet".ToLowerInvariant();
            if (!File.Exists(Path.Combine(NestedViewIcebergData.Root, name)))
                Rename(template, Path.Combine(NestedViewIcebergData.Root, name), NestedViewIcebergData.Prefix + data);
            files.Add(name);
            deleteFiles.Add(new DataFile
            {
                Content = FileContent.PositionDeletes,
                FilePath = NestedViewIcebergData.Prefix + name,
                FileFormat = FileFormat.Parquet,
                RecordCount = (NestedViewIcebergData.Rows - NestedViewIcebergData.LiveRows(deletes)),
                FileSizeInBytes = new FileInfo(Path.Combine(NestedViewIcebergData.Root, name)).Length,
            });
        }

        _schema = NestedViewIcebergData.Schema(shape);
        _reader = new IcebergTableReader(TableMetadata.Create(_schema), NestedViewIcebergData.Resolver(store, files));
        var dataFile = new DataFile
        {
            FilePath = NestedViewIcebergData.Prefix + data,
            FileFormat = FileFormat.Parquet,
            RecordCount = NestedViewIcebergData.Rows,
            FileSizeInBytes = new FileInfo(Path.Combine(NestedViewIcebergData.Root, data)).Length,
        };
        _task = new FileScanTask(
            dataFile, 0, 1, null, deleteFiles.Select(d => new ScanDeleteFile(d, 0, 2)).ToList(),
            EngineeredWood.Expressions.Expressions.True);
        _consumer = consumer;
        ExpectedRows = NestedViewIcebergData.LiveRows(deletes);
    }

    private static void Rename(string template, string target, string path)
    {
        var fs = new LocalTableFileSystem(NestedViewIcebergData.Root);
        var batches = new List<RecordBatch>();
        Task.Run(async () =>
        {
            using var reader = new ParquetFileReader(await fs.OpenReadAsync(Path.GetFileName(template)), ownsFile: true);
            await foreach (var b in reader.ReadAllAsync())
            {
                var pos = b.Column(1);
                var paths = new StringArray.Builder();
                for (int i = 0; i < b.Length; i++)
                    paths.Append(path);
                batches.Add(new RecordBatch(b.Schema, [paths.Build(), pos], b.Length));
            }
            string temporary = Path.GetFileName(target) + ".tmp";
            await using var writer = new ParquetFileWriter(await fs.CreateAsync(temporary, overwrite: true));
            foreach (var b in batches)
                await writer.WriteBatchAsync(b);
            await writer.CloseAsync();
        }).GetAwaiter().GetResult();
        File.Move(Path.Combine(NestedViewIcebergData.Root, Path.GetFileName(target) + ".tmp"), target);
    }

    public ViewRun Run()
    {
        var clock = Stopwatch.StartNew();
        long rows = 0;
        int batches = 0;
        Task.Run(async () =>
        {
            await foreach (var batch in _reader.ReadAsync(_task, _schema))
            {
                rows += batch.Length;
                batches++;
                batch.Dispose();
                if (_consumer == ViewConsumer.Slow)
                {
                    // 2 ms per 65,536 rows: a per-row cost, so cutting a view into slices does not slow it.
                    double ms = 2.0 * batch.Length / 65_536;
                    var spin = Stopwatch.StartNew();
                    while (spin.Elapsed.TotalMilliseconds < ms) { }
                }
            }
        }).GetAwaiter().GetResult();
        clock.Stop();
        if (rows != ExpectedRows)
            throw new InvalidOperationException($"{rows} rows, expected {ExpectedRows}");
        return new ViewRun(rows, batches, clock.Elapsed.TotalMilliseconds);
    }

    public static string Label => Environment.GetEnvironmentVariable("EW_NV1210_LABEL") is { Length: > 0 } l ? l : "run";

    public static void Append(string file, ViewShape shape, ViewDeletes deletes, ViewConsumer consumer, Store store, ViewRun run, double ms)
    {
        string csv = Path.Combine(NestedViewIcebergData.Root, file);
        if (!File.Exists(csv))
            File.AppendAllText(csv, "shape,deletes,consumer,store,ms,rows,batches\n");
        File.AppendAllText(csv, string.Join(",",
            shape, deletes, consumer, store, ms.ToString("F1", CultureInfo.InvariantCulture), run.Rows, run.Batches) + "\n");
    }

    public static IEnumerable<T> Filter<T>(IEnumerable<T> all, string name) where T : struct, Enum =>
        Environment.GetEnvironmentVariable("EW_NV1210_" + name) is { Length: > 0 } names
            ? all.Where(v => names.Split(',').Contains(v.ToString()))
            : all;

    /// <summary><c>nv1210-profile [repeats]</c>: every case warmed once, then run; the median time, printed and
    /// appended to <c>profile-&lt;label&gt;.csv</c>.</summary>
    public static int Profile(string[] args)
    {
        int repeats = args.Length > 0 ? int.Parse(args[0], CultureInfo.InvariantCulture) : 3;
        foreach (var store in Filter((Store[])Enum.GetValues(typeof(Store)), "STORES").Where(s => BenchmarkStores.Available.Contains(s)))
        foreach (var shape in Filter((ViewShape[])Enum.GetValues(typeof(ViewShape)), "SHAPES"))
        foreach (var deletes in Filter((ViewDeletes[])Enum.GetValues(typeof(ViewDeletes)), "DELETES"))
        foreach (var consumer in Filter((ViewConsumer[])Enum.GetValues(typeof(ViewConsumer)), "CONSUMERS"))
        {
            var c = new NestedViewIcebergCase(shape, deletes, consumer, store);
            if (store == Store.Simulated)
                SimulatedObjectStore.BeginHighResolutionTimers();
            try
            {
                c.Run();
                var times = new List<double>();
                ViewRun last = null!;
                for (int i = 0; i < repeats; i++)
                {
                    last = c.Run();
                    times.Add(last.Ms);
                }
                times.Sort();
                double median = times[times.Count / 2];
                Append($"profile-{Label}.csv", shape, deletes, consumer, store, last, median);
                Console.WriteLine(
                    $"{store,-9} {shape,-12} {deletes,-8} {consumer,-4} {median,8:F1} ms  batches {last.Batches,4}");
            }
            finally
            {
                if (store == Store.Simulated)
                    SimulatedObjectStore.EndHighResolutionTimers();
            }
        }
        return 0;
    }
}

/// <summary>
/// #1210: an Iceberg task over a file of 8 row groups of 2^20 rows, nested shapes and a flat control, with position
/// deletes or none, a fast or slow caller. Run from this project's directory with <c>--filter *NestedViewBenchmarks*</c>;
/// <c>EW_BENCH_AZURITE=1</c> adds Azurite. Each case's last run goes to <c>%TEMP%\ew-nv1210-iceberg\bdn-&lt;label&gt;.csv</c>.
/// </summary>
[MemoryDiagnoser]
[SimpleJob(warmupCount: 3, iterationCount: 8)]
public class NestedViewBenchmarks
{
    [ParamsAllValues]
    public ViewShape Shape { get; set; }

    [ParamsAllValues]
    public ViewDeletes Deletes { get; set; }

    [ParamsAllValues]
    public ViewConsumer Consumer { get; set; }

    [ParamsSource(nameof(Stores))]
    public Store Store { get; set; }

    public static IEnumerable<Store> Stores => BenchmarkStores.Available;

    private NestedViewIcebergCase _case = null!;
    private ViewRun? _last;

    [GlobalSetup]
    public void Setup()
    {
        _case = new NestedViewIcebergCase(Shape, Deletes, Consumer, Store);
        if (Store == Store.Simulated)
            SimulatedObjectStore.BeginHighResolutionTimers();
        _last = _case.Run();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (Store == Store.Simulated)
            SimulatedObjectStore.EndHighResolutionTimers();
        if (_last is { } run)
            NestedViewIcebergCase.Append($"bdn-{NestedViewIcebergCase.Label}.csv", Shape, Deletes, Consumer, Store, run, run.Ms);
    }

    [Benchmark]
    public long Read()
    {
        _last = _case.Run();
        return _last.Rows;
    }
}
