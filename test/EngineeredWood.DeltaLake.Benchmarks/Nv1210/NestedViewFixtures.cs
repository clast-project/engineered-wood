// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#if NET8_0_OR_GREATER
using System.Diagnostics;
using System.Runtime.CompilerServices;
#pragma warning disable EWDELTA0001 // codec seam is experimental

using Apache.Arrow;
using Azure.Storage.Blobs;
using EngineeredWood.Arrow;
using EngineeredWood.Benchmarks.Nv1210;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.IO;
using EngineeredWood.IO.Azure;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;

namespace EngineeredWood.DeltaLake.Benchmarks.Nv1210;

/// <summary>Which read of the table a case runs.</summary>
public enum ViewPath
{
    /// <summary>A scan with no filter: the deletion vector is applied by <c>ProcessFileBatchesAsync</c>.</summary>
    Scan,

    /// <summary>A scan with a filter every row passes, so the Parquet read selects the rows (<c>ReadSelectedAsync</c>'s
    /// path, <c>BatchSelector</c>).</summary>
    Selected,

    /// <summary>The change feed of the commit that overwrites the table: every live row as a <c>delete</c>.</summary>
    Cdf,

    /// <summary>A scan through the codec seam, its reader the built-in one in views of 65,536 rows.</summary>
    Seam,
}

/// <summary>How much the scan may hold.</summary>
public enum ViewBudget
{
    /// <summary><c>MaxBufferedReadBytes</c> unset: 256 MiB.</summary>
    Default,

    /// <summary>Three row groups' decodes (measured per shape).</summary>
    ThreeDecodes,
}

/// <summary>How fast the caller takes batches.</summary>
public enum ViewConsumer
{
    /// <summary>Disposes each batch at once.</summary>
    Fast,

    /// <summary>Spins 2 ms per 65,536 rows.</summary>
    Slow,
}

/// <summary>Where the tables are read from.</summary>
public enum ViewStore
{
    Local,

    /// <summary>Azurite on 127.0.0.1:10000; offered only when <c>EW_BENCH_AZURITE=1</c>.</summary>
    Azurite,
}

/// <summary>What one run of a case measured: its rows, batches and time, and its scan budget's cap, peak and what was
/// left to sweep up when it closed (0 for a read that returned all it charged).</summary>
public sealed record ViewRun(long Rows, int Batches, double Ms, long MaxBytes, long Peak, long LeftAtClose);

/// <summary>
/// #1210's Delta tables: <see cref="Files"/> files of 2 row groups of 2^20 rows, read in views of 65,536 rows, so each
/// row group's decode is returned as 16 views. Built once under <c>%TEMP%\ew-nv1210</c> and reused.
/// </summary>
internal static class NestedViewFixtures
{
    public const int Files = 4;

    public const int RowsPerFile = 2 * NestedViewData.GroupRows;

    public static string Root => Path.Combine(Path.GetTempPath(), "ew-nv1210");

    public static IEnumerable<ViewStore> Stores =>
        Environment.GetEnvironmentVariable("EW_BENCH_AZURITE") == "1" ? [ViewStore.Local, ViewStore.Azurite] : [ViewStore.Local];

    public static long LiveRows(ViewDeletes deletes) =>
        Files * (RowsPerFile - NestedViewData.DeletedPerFile(deletes, RowsPerFile));

    /// <summary>
    /// The table for (<paramref name="shape"/>, <paramref name="deletes"/>), with the change feed on: its last commit
    /// overwrites it with one row, so the feed of that commit returns every live row as a <c>delete</c>, and a scan reads
    /// the version before it.
    /// </summary>
    public static string Table(ViewShape shape, ViewDeletes deletes) =>
        Ensure(Path.Combine(Root, shape.ToString(), deletes.ToString()), shape, deletes, cdf: true);

    private static readonly object BuildGate = new();

    private static string Ensure(string dir, ViewShape shape, ViewDeletes deletes, bool cdf)
    {
        lock (BuildGate)
        {
            if (Directory.Exists(Path.Combine(dir, "_delta_log")))
                return dir;
            if (Directory.Exists(dir))
                Directory.Delete(dir, recursive: true);
            BuildAsync(dir, shape, deletes, cdf).GetAwaiter().GetResult();
            return dir;
        }
    }

    private static async Task BuildAsync(string dir, ViewShape shape, ViewDeletes deletes, bool cdf)
    {
        Directory.CreateDirectory(dir);
        var options = new DeltaTableOptions
        {
            ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = NestedViewData.GroupRows },
        };
        var schema = NestedViewData.SchemaOf(shape, ids: false);
        await using var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(dir), schema, options, enableDeletionVectors: true, enableRowTracking: false,
            configuration: cdf ? new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" } : null);
        for (int f = 0; f < Files; f++)
            await table.WriteAsync([NestedViewData.Rows(shape, (long)f * RowsPerFile, RowsPerFile, ids: false)]);
        if (table.CurrentSnapshot.ActiveFiles.Count != Files)
            throw new InvalidOperationException($"expected {Files} data files, got {table.CurrentSnapshot.ActiveFiles.Count}");

        if (deletes != ViewDeletes.None)
        {
            await table.DeleteAsync(batch =>
            {
                var id = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                var answer = new BooleanArray.Builder().Reserve(batch.Length);
                for (int i = 0; i < batch.Length; i++)
                    answer.Append(NestedViewData.Deleted(deletes, id.GetValue(i)!.Value % RowsPerFile));
                return answer.Build();
            }, RowDeleteMode.DeletionVector);
            if (table.CurrentSnapshot.ActiveFiles.Values.Any(a => a.DeletionVector is null))
                throw new InvalidOperationException("expected a deletion vector on every file");
        }

        if (cdf)
            await table.WriteAsync([NestedViewData.Rows(shape, 0, 1, ids: false)], DeltaWriteMode.Overwrite);
    }

    private static readonly Dictionary<ViewShape, long> Decodes = [];

    /// <summary>What one row group of <paramref name="shape"/> holds decoded: the distinct buffers of its views.</summary>
    public static long DecodeBytes(ViewShape shape)
    {
        lock (Decodes)
        {
            if (Decodes.TryGetValue(shape, out long known))
                return known;
            string dir = Table(shape, ViewDeletes.None);
            string file = Directory.EnumerateFiles(dir, "*.parquet").OrderByDescending(f => new FileInfo(f).Length).First();
            using var reader = new ParquetFileReader(
                new LocalTableFileSystem(dir).OpenReadAsync(Path.GetFileName(file)).AsTask().GetAwaiter().GetResult(),
                ownsFile: true, ParquetReadOptions.Default with { BatchSize = NestedViewData.ViewRows });
            var seen = new HashSet<ReadOnlyMemory<byte>>();
            long bytes = 0;
            int groups = reader.ReadMetadataAsync().AsTask().GetAwaiter().GetResult().RowGroups.Count;
            if (groups != 2)
                throw new InvalidOperationException($"expected 2 row groups a file, got {groups}");
            var e = reader.ReadRowGroupBatchesAsync(0).GetAsyncEnumerator();
            var held = new List<RecordBatch>();
            while (e.MoveNextAsync().AsTask().GetAwaiter().GetResult())
            {
                bytes += ArrowSizes.BytesBeyond(e.Current, seen);
                held.Add(e.Current);
            }
            e.DisposeAsync().AsTask().GetAwaiter().GetResult();
            foreach (var b in held)
                b.Dispose();
            Decodes[shape] = bytes;
            return bytes;
        }
    }

    public static ITableFileSystem Open(ViewStore store, string dir) => store switch
    {
        ViewStore.Local => new LocalTableFileSystem(dir),
        ViewStore.Azurite => Azurite(dir),
        _ => throw new ArgumentOutOfRangeException(nameof(store)),
    };

    private static AzureTableFileSystem Azurite(string dir)
    {
        var container = new BlobContainerClient(
            "UseDevelopmentStorage=true", "ew-nv1210", new BlobClientOptions(BlobClientOptions.ServiceVersion.V2024_11_04));
        container.CreateIfNotExists();
        string prefix = Path.GetRelativePath(Root, dir).Replace('\\', '/');
        foreach (string file in Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories))
        {
            string name = prefix + "/" + Path.GetRelativePath(dir, file).Replace('\\', '/');
            var blob = container.GetBlobClient(name);
            long size = new FileInfo(file).Length;
            if (blob.Exists() && blob.GetProperties().Value.ContentLength == size)
                continue;
            blob.Upload(file, overwrite: true);
        }
        return new AzureTableFileSystem(container, prefix);
    }

    /// <summary>A codec-seam reader: the built-in decode in views of 65,536 rows, one row group at a time.</summary>
    internal sealed class SeamReader(ITableFileSystem fs) : IDataFileReader
    {
        private static readonly ParquetReadOptions Options = ParquetReadOptions.Default with
        {
            BatchSize = NestedViewData.ViewRows,
            MaxConcurrentRowGroups = 1,
        };

        public async IAsyncEnumerable<RecordBatch> ReadAsync(
            string relativePath, IReadOnlyList<string>? physicalColumns,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await using var file = await fs.OpenReadAsync(relativePath, cancellationToken);
            using var reader = new ParquetFileReader(file, ownsFile: false, Options);
            await foreach (var b in reader.ReadAllAsync(columnNames: physicalColumns, cancellationToken: cancellationToken))
                yield return b;
        }
    }
}

/// <summary>One #1210 case: a table opened for a path, a budget, a store; <see cref="RunAsync"/> reads it once.</summary>
internal sealed class NestedViewCase : IAsyncDisposable
{
    private readonly DeltaTable _table;
    private readonly ViewPath _path;
    private readonly ViewConsumer _consumer;
    private readonly long _version;
    private readonly Expressions.Predicate _everyRow = SparkSqlParser.ParsePredicate("id >= 0");

    public long ExpectedRows { get; }

    private NestedViewCase(DeltaTable table, ViewPath path, ViewConsumer consumer, long expected)
    {
        _table = table;
        _path = path;
        _consumer = consumer;
        _version = table.CurrentSnapshot.Version;
        ExpectedRows = expected;
    }

    public static async Task<NestedViewCase> OpenAsync(
        ViewShape shape, ViewDeletes deletes, ViewPath path, ViewBudget budget, ViewConsumer consumer, ViewStore store,
        int batchRows = NestedViewData.ViewRows)
    {
        string dir = NestedViewFixtures.Table(shape, deletes);
        var fs = NestedViewFixtures.Open(store, dir);
        var options = new DeltaTableOptions
        {
            ParquetReadOptions = ParquetReadOptions.Default with { BatchSize = batchRows },
            DataFileReader = path == ViewPath.Seam ? new NestedViewFixtures.SeamReader(fs) : null,
            // The seam reads one file at a time unless told otherwise, and then holds no budget.
            MaxConcurrentReads = path == ViewPath.Seam ? 4 : null,
        };
        if (budget == ViewBudget.ThreeDecodes)
            options = options with { MaxBufferedReadBytes = 3 * NestedViewFixtures.DecodeBytes(shape) };
        var table = await DeltaTable.OpenAsync(fs, options);
        long expected = NestedViewFixtures.LiveRows(deletes) + (path == ViewPath.Cdf ? 1 : 0);
        return new NestedViewCase(table, path, consumer, expected);
    }

    public async Task<ViewRun> RunAsync()
    {
        var clock = Stopwatch.StartNew();
        long rows = 0;
        int batches = 0;
        await foreach (var batch in Batches())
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
        clock.Stop();
        if (rows != ExpectedRows)
            throw new InvalidOperationException($"{rows} rows, expected {ExpectedRows}");

        // The scan's budget (the change feed's too); none for a serial read.
        var budget = _table.LastScanBudget;
        return new ViewRun(
            rows, batches, clock.Elapsed.TotalMilliseconds,
            budget?.MaxBytes ?? 0, budget?.Peak ?? 0, budget?.LeftAtClose ?? 0);
    }

    private IAsyncEnumerable<RecordBatch> Batches() => _path switch
    {
        ViewPath.Scan or ViewPath.Seam => _table.ReadAsync(new DeltaReadOptions { AtVersion = _version - 1 }),
        ViewPath.Selected => _table.ReadAsync(new DeltaReadOptions { AtVersion = _version - 1, Filter = _everyRow, FilterRows = true }),
        ViewPath.Cdf => _table.ReadChangesAsync(new DeltaChangeReadOptions { StartVersion = _version, EndVersion = _version }),
        _ => throw new ArgumentOutOfRangeException(),
    };

    public ValueTask DisposeAsync() => _table.DisposeAsync();
}
#endif
