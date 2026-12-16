// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Scans;
using Perfolizer.Horology;

namespace EngineeredWood.Benchmarks;

/// <summary>How the rows a <see cref="SparseSelectBenchmarks"/> read deletes lie in each row group.</summary>
public enum DeletePattern
{
    /// <summary>Evenly spaced over the row group: one hole every <c>rows / deleted</c> rows.</summary>
    Spread,

    /// <summary>The row group's last rows, in one run.</summary>
    Clustered,
}

/// <summary>Where a <see cref="SparseSelectBenchmarks"/> read's deletes come from.</summary>
public enum DeleteSource
{
    /// <summary>A <see cref="RowPredicate"/> over <c>id</c>, as a Delta <c>FilterRows</c> conjunct or a pushed-down equality delete is.</summary>
    Predicate,

    /// <summary><see cref="ParquetScan.ExcludedRows"/>, as a deletion vector or a positional delete is.</summary>
    Excluded,
}

/// <summary>The columns a <see cref="SparseSelectBenchmarks"/> file holds besides <c>id</c>.</summary>
public enum SparseColumns
{
    /// <summary><c>amount</c> double, <c>qty</c> int, <c>note</c> dictionary-encoded string, <c>tag</c> plain string.</summary>
    Flat,

    /// <summary><see cref="Flat"/> and <c>scores</c>, a list of 0-3 ints.</summary>
    Nested,
}

/// <summary>
/// #1193: a selected read (<see cref="ParquetFileReader.ReadSelectedAsync"/>) whose filter or excluded rows delete
/// <see cref="Deleted"/> rows of each 512k-row row group, laid out by <see cref="Pattern"/>. The Parquet-level form of a
/// few equality deletes or a sparse deletion vector: every row group keeps most of its rows, and today each one is
/// gathered whole to drop the few. Local disk, one batch per row group (no batch size).
/// <para>Run from this project's directory with <c>--filter *SparseSelectBenchmarks*</c>.</para>
/// </summary>
[Config(typeof(SparseSelectConfig))]
public class SparseSelectBenchmarks
{
    public const int RowGroups = 4;
    public const int RowGroupRows = 1 << 19; // 524,288
    public const int Rows = RowGroups * RowGroupRows;

    [Params(SparseColumns.Flat, SparseColumns.Nested)]
    public SparseColumns Columns { get; set; }

    [ParamsSource(nameof(Sources))]
    public DeleteSource Source { get; set; }

    /// <summary>Both, or the one <c>EW_SPARSE_SOURCE</c> names.</summary>
    public static IEnumerable<DeleteSource> Sources =>
        Environment.GetEnvironmentVariable("EW_SPARSE_SOURCE") is { Length: > 0 } one
            ? [(DeleteSource)Enum.Parse(typeof(DeleteSource), one, ignoreCase: true)]
            : [DeleteSource.Predicate, DeleteSource.Excluded];

    [Params(DeletePattern.Spread, DeletePattern.Clustered)]
    public DeletePattern Pattern { get; set; }

    /// <summary>Rows deleted per row group (of 524,288).</summary>
    [Params(0, 1, 10, 100, 1_000, 10_000, 100_000, 262_144)]
    public int Deleted { get; set; }

    /// <summary>Whether the reader may read a row group in two passes (as over an object store); local reads use one.</summary>
    [ParamsSource(nameof(TwoPasses))]
    public bool TwoPass { get; set; }

    /// <summary>False, or what <c>EW_SPARSE_TWOPASS</c> lists (<c>false,true</c>).</summary>
    public static IEnumerable<bool> TwoPasses =>
        (Environment.GetEnvironmentVariable("EW_SPARSE_TWOPASS") ?? "false").Split(',').Select(bool.Parse);

    private string _path = null!;
    private ulong[] _deleted = null!;
    private ParquetScan _scan = null!;

    [GlobalSetup]
    public void Setup()
    {
        _path = EnsureFile(Columns);
        _deleted = DeletedRows(Pattern, Deleted);
        var deleted = _deleted;
        _scan = Source == DeleteSource.Predicate
            ? new ParquetScan { RowFilter = new RowFilter(new RowPredicate(["id"], b => Keeps(b, deleted))) }
            : new ParquetScan { ExcludedRows = new BitmapExclusions(deleted) };

        long rows = Read();
        long expected = Rows - (long)RowGroups * Deleted;
        if (rows != expected)
            throw new InvalidOperationException($"Read {rows} rows; expected {expected}.");
    }

    [Benchmark]
    public long Read() => ReadAsync().GetAwaiter().GetResult();

    private async Task<long> ReadAsync()
    {
        using var reader = new ParquetFileReader(new LocalRandomAccessFile(_path), ownsFile: true)
        {
            TwoPassReads = TwoPass,
        };
        long rows = 0;
        await foreach (var selected in reader.ReadSelectedAsync(_scan))
        {
            rows += selected.Batch.Length;
            selected.Dispose();
        }

        return rows;
    }

    /// <summary>One bit per row of the file, set for each deleted row.</summary>
    public static ulong[] DeletedRows(DeletePattern pattern, int perGroup)
    {
        var words = new ulong[Rows / 64];
        for (int g = 0; g < RowGroups; g++)
        {
            long groupStart = (long)g * RowGroupRows;
            for (int i = 0; i < perGroup; i++)
            {
                long row = groupStart + (pattern == DeletePattern.Clustered
                    ? RowGroupRows - perGroup + i
                    : (long)i * RowGroupRows / perGroup + RowGroupRows / (2 * perGroup));
                words[row >> 6] |= 1UL << (int)(row & 63);
            }
        }

        return words;
    }

    // TRUE for every row whose id is not deleted.
    private static BooleanArray Keeps(RecordBatch batch, ulong[] deleted)
    {
        var ids = (Int64Array)batch.Column(0);
        var values = ids.Values;
        int rows = ids.Length;
        var bits = new byte[(rows + 7) / 8];
        for (int i = 0; i < rows; i++)
        {
            long id = values[i];
            if ((deleted[id >> 6] & (1UL << (int)(id & 63))) == 0)
                bits[i >> 3] |= (byte)(1 << (i & 7));
        }

        return new BooleanArray(new ArrowBuffer(bits), ArrowBuffer.Empty, rows, 0, 0);
    }

    private static string EnsureFile(SparseColumns columns)
    {
        string dir = Path.Combine(Path.GetTempPath(), "ew-sparse-select-v1");
        string path = Path.Combine(dir, $"{columns}.parquet".ToLowerInvariant());
        if (File.Exists(path))
            return path;
        Directory.CreateDirectory(dir);
        string temporary = path + ".tmp";
        var options = new ParquetWriteOptions
        {
            RowGroupMaxRows = RowGroupRows,
            ColumnDictionaryEnabled = new Dictionary<string, bool> { ["tag"] = false },
        };
        using (var writer = new ParquetFileWriter(new LocalSequentialFile(temporary), options: options))
        {
            for (int start = 0; start < Rows; start += 65_536)
            {
                using var batch = Batch(columns, start, Math.Min(65_536, Rows - start));
                writer.WriteBatchAsync(batch).AsTask().GetAwaiter().GetResult();
            }

            writer.CloseAsync().AsTask().GetAwaiter().GetResult();
        }

        File.Move(temporary, path);
        return path;
    }

    private static RecordBatch Batch(SparseColumns columns, int start, int length)
    {
        var ids = new Int64Array.Builder();
        var amounts = new DoubleArray.Builder();
        var qtys = new Int32Array.Builder();
        var notes = new StringArray.Builder();
        var tags = new StringArray.Builder();
        var scores = new ListArray.Builder(Int32Type.Default);
        var scoreValues = (Int32Array.Builder)scores.ValueBuilder;
        for (int i = 0; i < length; i++)
        {
            long row = start + i;
            ids.Append(row);
            amounts.Append((row * 7919 % 100_000) / 100.0);
            qtys.Append((int)(row % 97));
            notes.Append("note-" + (row * 31 % 1000).ToString("D4", CultureInfo.InvariantCulture));
            tags.Append("t-" + (row * 0x9E3779B1L & 0xFFFFFFF).ToString("x7", CultureInfo.InvariantCulture));
            scores.Append();
            for (int j = 0; j < row % 4; j++)
                scoreValues.Append((int)(row + j));
        }

        var fields = new List<Field>
        {
            new("id", Int64Type.Default, false),
            new("amount", DoubleType.Default, false),
            new("qty", Int32Type.Default, false),
            new("note", StringType.Default, false),
            new("tag", StringType.Default, false),
        };
        var arrays = new List<IArrowArray> { ids.Build(), amounts.Build(), qtys.Build(), notes.Build(), tags.Build() };
        if (columns == SparseColumns.Nested)
        {
            fields.Add(new Field("scores", new ListType(new Field("item", Int32Type.Default, false)), false));
            arrays.Add(scores.Build());
        }

        return new RecordBatch(new Schema(fields, null), arrays, length);
    }

    /// <summary>Excluded rows from a bitmap over the file.</summary>
    private sealed class BitmapExclusions(ulong[] words) : IExcludedRows
    {
        public bool ExcludesAll(long firstRow, long rowCount)
        {
            for (long i = firstRow; i < firstRow + rowCount; i++)
            {
                if ((words[i >> 6] & (1UL << (int)(i & 63))) == 0)
                    return false;
            }

            return true;
        }

        public void ClearExcluded(long firstRow, int rowCount, Span<ulong> selection)
        {
            for (int i = 0; i < rowCount; i++)
            {
                long p = firstRow + i;
                if ((words[p >> 6] & (1UL << (int)(p & 63))) != 0)
                    selection[i >> 6] &= ~(1UL << (i & 63));
            }
        }
    }
}

/// <summary>As the Iceberg benchmarks' WarmConfig: enough warm-up for tiered compilation, and allocations.</summary>
public sealed class SparseSelectConfig : ManualConfig
{
    public SparseSelectConfig()
    {
        AddJob(Job.Default
            .WithWarmupCount(10)
            .WithIterationCount(15)
            .WithMinIterationTime(TimeInterval.FromMilliseconds(250)));
        AddDiagnoser(MemoryDiagnoser.Default);
    }
}
