// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#if NET8_0_OR_GREATER
#pragma warning disable EWDELTA0001 // codec seam is experimental

using Apache.Arrow;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using EngineeredWood.DeltaLake.DeletionVectors;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Encodings;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.IO.Local;
using Perfolizer.Horology;

namespace EngineeredWood.DeltaLake.Benchmarks.Dg1208;

/// <summary>Enough warm-up for tiered compilation to finish, and enough iterations to see a few percent.</summary>
public sealed class Dg1208Config : ManualConfig
{
    public Dg1208Config()
    {
        AddJob(Job.Default
            .WithWarmupCount(6)
            .WithIterationCount(12)
            .WithMinIterationTime(TimeInterval.FromMilliseconds(250)));
        AddDiagnoser(MemoryDiagnoser.Default);
    }
}

/// <summary>
/// #1208: scans of a table whose deletion vector removes a few of a file's rows, through the paths that gather the rows
/// left outside the selected read. Run from this project's directory with <c>--filter *SparseDeleteScanBenchmarks*</c>;
/// <c>EW_BENCH_AZURITE=1</c> adds Azurite.
/// <list type="bullet">
/// <item><see cref="Scan"/>: no filter, so the vector is applied by <c>ProcessFileBatchesAsync</c>.</item>
/// <item><see cref="ScanTracked"/>: the same, with row ids, commit versions and row addresses, which ride along with
/// each batch's rows.</item>
/// <item><see cref="ScanFiltered"/>: a filter every row passes, so the Parquet read applies the vector (#1207's
/// path), for reference.</item>
/// <item><see cref="SeamFiltered"/>: the table with no vector, read through the codec seam with a row mask that drops the
/// case's rows (<c>FilterSeamBatchesAsync</c>), with row ids, versions and addresses.</item>
/// </list>
/// </summary>
[Config(typeof(Dg1208Config))]
public class SparseDeleteScanBenchmarks
{
    [ParamsAllValues]
    public GatherShape Shape { get; set; }

    [ParamsSource(nameof(Cases))]
    public DeleteCase Case { get; set; }

    [ParamsSource(nameof(Stores))]
    public GatherStore Store { get; set; }

    public static IEnumerable<GatherStore> Stores => SparseDeleteFixtures.Stores;

    public static IEnumerable<DeleteCase> Cases => SparseDeleteFixtures.Cases(Enum.GetValues<DeleteCase>());

    private DeltaTable _table = null!;
    private DeltaTable _seam = null!;
    private DeltaRowMask _seamMask = null!;
    private Expressions.Predicate _everyRow = null!;
    private long _live;

    [GlobalSetup]
    public void Setup()
    {
        string dir = SparseDeleteFixtures.Table(Shape, Case);
        _table = DeltaTable.OpenAsync(SparseDeleteFixtures.Open(Store, dir)).AsTask().GetAwaiter().GetResult();

        var noVector = SparseDeleteFixtures.Open(Store, SparseDeleteFixtures.Table(Shape, DeleteCase.None));
        _seam = DeltaTable.OpenAsync(noVector, new DeltaTableOptions
        {
            DataFileReader = new SparseDeleteFixtures.SeamReader(noVector),
        }).AsTask().GetAwaiter().GetResult();

        var deleted = SparseDeleteFixtures.Deleted(Case);
        _seamMask = new DeltaRowMask(["id"], batch =>
        {
            var id = ((Int64Array)batch.Column(0)).Values;
            var answer = new BooleanArray.Builder().Reserve(id.Length);
            for (int i = 0; i < id.Length; i++)
                answer.Append(!deleted[(int)id[i]]);
            return answer.Build();
        });
        _everyRow = SparkSqlParser.ParsePredicate("id >= 0");
        _live = SparseDeleteFixtures.LiveRows(Case);

        Check(nameof(Scan), Scan());
        Check(nameof(ScanTracked), ScanTracked());
        Check(nameof(ScanFiltered), ScanFiltered());
        Check(nameof(SeamFiltered), SeamFiltered());
    }

    private void Check(string name, Task<long> rows)
    {
        long n = rows.GetAwaiter().GetResult();
        if (n != _live)
            throw new InvalidOperationException($"{name}: {n} rows, expected {_live}");
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _table.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _seam.DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    [Benchmark]
    public Task<long> Scan() => Count(_table, new DeltaReadOptions());

    [Benchmark]
    public Task<long> ScanTracked() => Count(_table, new DeltaReadOptions
    {
        Metadata = DeltaRowMetadata.RowTracking | DeltaRowMetadata.RowAddress,
    });

    [Benchmark]
    public Task<long> ScanFiltered() => Count(_table, new DeltaReadOptions { Filter = _everyRow, FilterRows = true });

    [Benchmark]
    public Task<long> SeamFiltered() => Count(_seam, new DeltaReadOptions
    {
        RowMasks = [_seamMask],
        Metadata = DeltaRowMetadata.RowTracking | DeltaRowMetadata.RowAddress,
    });

    internal static async Task<long> Count(DeltaTable table, DeltaReadOptions options)
    {
        long rows = 0;
        await foreach (var batch in table.ReadAsync(options))
        {
            rows += batch.Length;
            batch.Dispose();
        }

        return rows;
    }
}

/// <summary>
/// #1208: the change feed of a commit that removes a file with a deletion vector, which reads the file and drops the
/// vector's rows (<c>CdfReader</c>). Run with <c>--filter *SparseDeleteCdfBenchmarks*</c>.
/// </summary>
[Config(typeof(Dg1208Config))]
public class SparseDeleteCdfBenchmarks
{
    [ParamsAllValues]
    public GatherShape Shape { get; set; }

    [ParamsSource(nameof(Cases))]
    public DeleteCase Case { get; set; }

    public static IEnumerable<DeleteCase> Cases => SparseDeleteFixtures.Cases(
        [DeleteCase.None, DeleteCase.One, DeleteCase.Ten, DeleteCase.TenEnd, DeleteCase.K1, DeleteCase.Quarter]);

    [ParamsSource(nameof(Stores))]
    public GatherStore Store { get; set; }

    public static IEnumerable<GatherStore> Stores => SparseDeleteFixtures.Stores;

    private DeltaTable _table = null!;
    private long _version;

    [GlobalSetup]
    public void Setup()
    {
        string dir = SparseDeleteFixtures.CdfTable(Shape, Case);
        _table = DeltaTable.OpenAsync(SparseDeleteFixtures.Open(Store, dir)).AsTask().GetAwaiter().GetResult();
        _version = _table.CurrentSnapshot.Version;
        long expected = SparseDeleteFixtures.LiveRows(Case) + 1; // the removed file's live rows, and the one added
        long rows = Changes().GetAwaiter().GetResult();
        if (rows != expected)
            throw new InvalidOperationException($"{rows} change rows, expected {expected}");
    }

    [GlobalCleanup]
    public void Cleanup() => _table.DisposeAsync().AsTask().GetAwaiter().GetResult();

    [Benchmark]
    public async Task<long> Changes()
    {
        long rows = 0;
        await foreach (var batch in _table.ReadChangesAsync(
                           new DeltaChangeReadOptions { StartVersion = _version, EndVersion = _version }))
        {
            rows += batch.Length;
            batch.Dispose();
        }

        return rows;
    }
}

/// <summary>
/// #1208: compacting a table whose one file has a deletion vector, which gathers the live rows before writing them
/// (<c>CompactionExecutor</c>). Each iteration compacts a fresh copy of the table. Local only. Run with
/// <c>--filter *SparseDeleteCompactBenchmarks*</c>.
/// </summary>
[MemoryDiagnoser]
[SimpleJob(warmupCount: 2, iterationCount: 10, invocationCount: 1)]
public class SparseDeleteCompactBenchmarks
{
    [ParamsAllValues]
    public GatherShape Shape { get; set; }

    [ParamsSource(nameof(Cases))]
    public DeleteCase Case { get; set; }

    public static IEnumerable<DeleteCase> Cases => SparseDeleteFixtures.Cases(
        [DeleteCase.One, DeleteCase.Ten, DeleteCase.K1, DeleteCase.Quarter]);

    private string _source = null!;
    private string _copy = null!;
    private DeltaTable _table = null!;

    private static readonly CompactionOptions Everything = CompactionOptions.Default with { MinFileSize = long.MaxValue };

    [GlobalSetup]
    public void Setup()
    {
        _source = SparseDeleteFixtures.CompactTable(Shape, Case);
        _copy = Path.Combine(SparseDeleteFixtures.Root, "compact-scratch");
        IterationSetup();
        if (Compact().GetAwaiter().GetResult() is null)
            throw new InvalidOperationException("compaction committed nothing");
        long rows = SparseDeleteScanBenchmarks.Count(_table, new DeltaReadOptions()).GetAwaiter().GetResult();
        var files = _table.CurrentSnapshot.ActiveFiles.Values;
        if (rows != SparseDeleteFixtures.LiveRows(Case) + 1 || files.Count() != 1 || files.First().DeletionVector is not null)
            throw new InvalidOperationException($"compaction left {rows} rows in {files.Count()} files");
        IterationCleanup();
    }

    [IterationSetup]
    public void IterationSetup()
    {
        SparseDeleteFixtures.Copy(_source, _copy);
        _table = DeltaTable.OpenAsync(new LocalTableFileSystem(_copy)).AsTask().GetAwaiter().GetResult();
    }

    [IterationCleanup]
    public void IterationCleanup() => _table.DisposeAsync().AsTask().GetAwaiter().GetResult();

    [Benchmark]
    public async Task<long?> Compact() => await _table.CompactAsync(Everything);
}

/// <summary>
/// #1208: <see cref="DeletionVectorFilter.Filter(RecordBatch, RoaringPositionBitmap, long)"/> over four batches of
/// 262,144 rows, the gather alone. Run with <c>--filter *SparseDeleteFilterBenchmarks*</c>.
/// </summary>
[Config(typeof(Dg1208Config))]
public class SparseDeleteFilterBenchmarks
{
    private const int BatchRows = 262_144;

    [ParamsAllValues]
    public GatherShape Shape { get; set; }

    [ParamsSource(nameof(Cases))]
    public DeleteCase Case { get; set; }

    public static IEnumerable<DeleteCase> Cases => SparseDeleteFixtures.Cases(Enum.GetValues<DeleteCase>());

    private RecordBatch[] _batches = null!;
    private RoaringPositionBitmap _deleted = null!;

    [GlobalSetup]
    public void Setup()
    {
        var all = SparseDeleteFixtures.Data(Shape);
        _batches = new RecordBatch[SparseDeleteFixtures.Rows / BatchRows];
        for (int b = 0; b < _batches.Length; b++)
        {
            var arrays = new IArrowArray[all.ColumnCount];
            for (int c = 0; c < arrays.Length; c++)
                arrays[c] = ArrowArrayFactory.BuildArray(all.Column(c).Data.Slice(b * BatchRows, BatchRows));
            _batches[b] = new RecordBatch(all.Schema, arrays, BatchRows);
        }

        var deleted = SparseDeleteFixtures.Deleted(Case);
        var positions = new List<long>();
        for (int i = 0; i < deleted.Length; i++)
        {
            if (deleted[i])
                positions.Add(i);
        }

        _deleted = RoaringBitmapReader.Deserialize(RoaringBitmapWriter.Serialize(positions.ToArray()));
        if (Filter() != SparseDeleteFixtures.LiveRows(Case))
            throw new InvalidOperationException("wrong row count");
    }

    [Benchmark]
    public long Filter()
    {
        long rows = 0;
        for (int b = 0; b < _batches.Length; b++)
        {
            var kept = DeletionVectorFilter.Filter(_batches[b], _deleted, (long)b * BatchRows);
            rows += kept.Length;
            if (!ReferenceEquals(kept, _batches[b]))
                kept.Dispose();
        }

        return rows;
    }

    /// <summary>The kept rows copied a run at a time where their mean run is long enough
    /// (<c>BatchSelector.Gather</c>, #1207), else row by row.</summary>
    [Benchmark]
    public long RunCopy()
    {
        long rows = 0;
        for (int b = 0; b < _batches.Length; b++)
        {
            var batch = _batches[b];
            using var kept = KeptRows.For(_deleted, (long)b * BatchRows, BatchRows);
            if (kept.AllKept)
            {
                rows += batch.Length;
                continue;
            }

            using var copy = Parquet.BatchSelector.Gather(batch, kept.Indices, static _ => true);
            rows += copy.Length;
        }

        return rows;
    }

    /// <summary>One reference-counted slice of every column per run of kept rows, whatever the runs.</summary>
    [Benchmark]
    public long Slices()
    {
        long rows = 0;
        for (int b = 0; b < _batches.Length; b++)
        {
            var batch = _batches[b];
            using var kept = KeptRows.For(_deleted, (long)b * BatchRows, BatchRows);
            if (kept.AllKept)
            {
                rows += batch.Length;
                continue;
            }

            var indices = kept.Indices;
            int start = 0;
            for (int i = 1; i <= indices.Length; i++)
            {
                if (i < indices.Length && indices[i] == indices[i - 1] + 1)
                    continue;
                int first = indices[start], length = i - start;
                var arrays = new IArrowArray[batch.ColumnCount];
                for (int c = 0; c < arrays.Length; c++)
                    arrays[c] = ArrowArrayFactory.BuildArray(batch.Column(c).Data.SliceShared(first, length));
                using var slice = new RecordBatch(batch.Schema, arrays, length);
                rows += slice.Length;
                start = i;
            }
        }

        return rows;
    }
}
#endif
