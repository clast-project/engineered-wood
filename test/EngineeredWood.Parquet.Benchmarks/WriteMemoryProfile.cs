// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#if NET8_0_OR_GREATER
using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Benchmarks;

/// <summary>
/// The memory <see cref="ParquetFileWriter.WriteBatchAsync"/> needs, from the repro in #1227: 4M rows
/// of 14 columns written in 100K-row batches. <c>write-memory</c> runs one write and reports peak
/// working set, peak GC heap, the largest open row group between calls, allocation and file size.
/// <c>write-memory-grid</c> runs it repeatedly in child processes under <c>DOTNET_GCHeapHardLimit</c>
/// and counts the passes at each limit: the smallest heap the write completes under.
/// </summary>
/// <remarks>
/// <para>Run with:
/// <c>dotnet run -c Release -f net10.0 -- write-memory [rg=MiB] [batch=N] [rows=N] [rgrows=N] [nodict] [gen=old|lean] [reuse] [live]</c>
/// or <c>dotnet run -c Release -f net10.0 -- write-memory-grid [tries=N] [limits=200,180,...]</c>.
/// The child processes inherit the environment, so run the grid with <c>DOTNET_GCConserveMemory=5</c>
/// set to measure that setting.</para>
/// <para><c>gen=old</c> (the default, used for every number in #1227) builds each batch with Arrow
/// builders, which leaves about 700 B/row of garbage, as a typical caller would. <c>gen=lean</c> builds
/// the same values into exact-size buffers, and <c>reuse</c> makes it use the same buffers for every
/// batch, so the caller allocates almost nothing. <c>live</c> forces a full GC after every batch to
/// record the peak live heap, which slows the write and changes the GC's behaviour.</para>
/// <para>Peak heap varies by up to ~60 MiB between runs of identical code. Compare changes over
/// interleaved rounds, and judge a hard limit over 9 or more tries per cell.</para>
/// </remarks>
internal static class WriteMemoryProfile
{
    private const double MiB = 1024.0 * 1024;

    public static async Task<int> RunAsync(string[] args)
    {
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        var o = Options.Parse(args.AsSpan(1));
        string path = Path.Combine(Path.GetTempPath(), $"ew-write-memory-{Environment.ProcessId}.parquet");
        var data = new DataGenerator(o.Reuse);

        using var proc = Process.GetCurrentProcess();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        proc.Refresh();
        long baseline = proc.WorkingSet64;
        long peakWorkingSet = baseline, peakHeap = 0, peakOpen = 0, peakLive = 0, openAtPeakLive = 0, callerAlloc = 0, samplerAlloc = 0;
        bool done = false;
        var sampler = new Thread(() =>
        {
            using var p = Process.GetCurrentProcess();
            while (!Volatile.Read(ref done))
            {
                p.Refresh();
                peakWorkingSet = Math.Max(peakWorkingSet, p.WorkingSet64);
                peakHeap = Math.Max(peakHeap, GC.GetGCMemoryInfo().HeapSizeBytes);
                Thread.Sleep(5);
            }

            samplerAlloc = GC.GetAllocatedBytesForCurrentThread();
        }) { IsBackground = true };
        sampler.Start();

        var options = new ParquetWriteOptions
        {
            RowGroupMaxBytes = o.RowGroupMiB * 1024L * 1024,
            RowGroupMaxRows = o.RowGroupMaxRows,
            DictionaryEnabled = o.Dictionary,
        };
        long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
        var sw = Stopwatch.StartNew();
        try
        {
            await using (var writer = new ParquetFileWriter(new LocalSequentialFile(path), true, options))
            {
                for (long start = 0; start < o.TotalRows; start += o.BatchRows)
                {
                    int n = (int)Math.Min(o.BatchRows, o.TotalRows - start);
                    long before = GC.GetAllocatedBytesForCurrentThread();
                    using var batch = o.Generator == "lean" ? data.MakeLean(start, n) : data.MakeOld(start, n);
                    callerAlloc += GC.GetAllocatedBytesForCurrentThread() - before;
                    await writer.WriteBatchAsync(batch);

                    // Between calls only: a row group that fills inside a call is flushed before it returns,
                    // so this is the most the writer keeps across calls, not the peak within one.
                    peakOpen = Math.Max(peakOpen, writer.OpenRowGroupBytes);
                    if (o.Live)
                    {
                        long live = GC.GetTotalMemory(forceFullCollection: true);
                        if (live > peakLive)
                        {
                            peakLive = live;
                            openAtPeakLive = writer.OpenRowGroupBytes;
                        }
                    }
                }

                await writer.CloseAsync();
            }

            sw.Stop();
            Volatile.Write(ref done, true);
            sampler.Join();
            long total = GC.GetTotalAllocatedBytes(precise: true) - allocBefore - samplerAlloc;

            int rowGroups;
            using (var reader = new ParquetFileReader(new LocalRandomAccessFile(path)))
                rowGroups = (await reader.ReadMetadataAsync()).RowGroups.Count;
            Console.WriteLine(
                $"rowgroups={rowGroups} rg={o.RowGroupMiB}MiB dict={o.Dictionary} gen={o.Generator}{(o.Reuse ? "+reuse" : "")} " +
                $"server={System.Runtime.GCSettings.IsServerGC} file={new FileInfo(path).Length / MiB:F1}MiB " +
                $"peakRSSdelta={(peakWorkingSet - baseline) / MiB:F0}MiB peakHeap={peakHeap / MiB:F0}MiB " +
                $"openRGBetweenCalls={peakOpen / MiB:F1}MiB time={sw.Elapsed.TotalSeconds:F1}s " +
                $"alloc={total / MiB:F0}MiB callerAlloc={callerAlloc / MiB:F0}MiB libAlloc={(total - callerAlloc) / MiB:F0}MiB " +
                $"gen2={GC.CollectionCount(2)} gen0={GC.CollectionCount(0)}" +
                (o.Live ? $" peakLive={peakLive / MiB:F0}MiB (open={openAtPeakLive / MiB:F0}MiB)" : ""));
            return 0;
        }
        finally
        {
            Volatile.Write(ref done, true);
            File.Delete(path);
        }
    }

    /// <summary>
    /// Runs <c>write-memory</c> in child processes under each <c>DOTNET_GCHeapHardLimit</c>, for the
    /// three configurations #1227 compares, and prints the passes out of <c>tries</c> per cell.
    /// </summary>
    public static async Task<int> RunGridAsync(string[] args)
    {
        int tries = 3;
        int[] limits = [200, 180, 160, 144, 128];
        foreach (string arg in args.AsSpan(1))
        {
            if (arg.StartsWith("tries=", StringComparison.Ordinal))
                tries = int.Parse(arg["tries=".Length..], CultureInfo.InvariantCulture);
            else if (arg.StartsWith("limits=", StringComparison.Ordinal))
                limits = arg["limits=".Length..].Split(',').Select(s => int.Parse(s, CultureInfo.InvariantCulture)).ToArray();
            else
                throw new ArgumentException($"Unknown argument '{arg}'.");
        }

        string host = Environment.ProcessPath ?? throw new InvalidOperationException("No process path.");
        string conserve = Environment.GetEnvironmentVariable("DOTNET_GCConserveMemory") ?? "unset";
        Console.WriteLine($"Passes out of {tries} per cell; DOTNET_GCConserveMemory={conserve}.");
        Console.WriteLine($"| Configuration | {string.Join(" | ", limits.Select(l => l + " MiB"))} |");
        Console.WriteLine($"|---|{string.Concat(limits.Select(_ => "---|"))}");
        foreach (var (label, config) in new[]
        {
            ("Default", "rg=128"),
            ("DictionaryEnabled = false", "rg=128 nodict"),
            ("RowGroupMaxBytes = 8 MiB", "rg=8"),
        })
        {
            var cells = new List<string>();
            foreach (int limit in limits)
            {
                int passes = 0;
                for (int i = 0; i < tries; i++)
                {
                    var psi = new ProcessStartInfo(host)
                    {
                        UseShellExecute = false,
                        RedirectStandardOutput = true,
                        RedirectStandardError = true,
                    };

                    // Started as `dotnet app.dll` (or with no apphost), this process is the dotnet host, not the
                    // app; the child has to be told which app to run.
                    if (Path.GetFileNameWithoutExtension(host).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
                        psi.ArgumentList.Add(typeof(WriteMemoryProfile).Assembly.Location);
                    psi.ArgumentList.Add("write-memory");
                    foreach (string arg in config.Split(' '))
                        psi.ArgumentList.Add(arg);
                    psi.Environment["DOTNET_GCHeapHardLimit"] = (limit * 1024L * 1024).ToString("X", CultureInfo.InvariantCulture);
                    using var child = Process.Start(psi)!;
                    var stdout = child.StandardOutput.ReadToEndAsync();
                    var stderr = child.StandardError.ReadToEndAsync();
                    await child.WaitForExitAsync();
                    await Task.WhenAll(stdout, stderr);
                    if (child.ExitCode == 0)
                        passes++;
                }

                cells.Add($"{passes}/{tries}");
            }

            Console.WriteLine($"| {label} | {string.Join(" | ", cells)} |");
        }

        return 0;
    }

    private sealed record Options(
        int RowGroupMiB, int BatchRows, long TotalRows, int RowGroupMaxRows, bool Dictionary, string Generator, bool Reuse, bool Live)
    {
        public static Options Parse(ReadOnlySpan<string> args)
        {
            var o = new Options(128, 100_000, 4_000_000, 1_000_000, true, "old", false, false);
            foreach (string arg in args)
            {
                int eq = arg.IndexOf('=');
                string key = eq < 0 ? arg : arg[..eq];
                string value = eq < 0 ? "" : arg[(eq + 1)..];
                o = key switch
                {
                    "rg" => o with { RowGroupMiB = int.Parse(value, CultureInfo.InvariantCulture) },
                    "batch" => o with { BatchRows = int.Parse(value, CultureInfo.InvariantCulture) },
                    "rows" => o with { TotalRows = long.Parse(value, CultureInfo.InvariantCulture) },
                    "rgrows" => o with { RowGroupMaxRows = int.Parse(value, CultureInfo.InvariantCulture) },
                    "nodict" => o with { Dictionary = false },
                    "gen" when value is "old" or "lean" => o with { Generator = value },
                    "reuse" => o with { Reuse = true, Generator = "lean" },
                    "live" => o with { Live = true },
                    _ => throw new ArgumentException($"Unknown argument '{arg}'."),
                };
            }

            if (o.RowGroupMiB <= 0 || o.BatchRows <= 0 || o.TotalRows < 0 || o.RowGroupMaxRows <= 0)
                throw new ArgumentException("rg, batch and rgrows must be positive, and rows must not be negative.");
            return o;
        }
    }

    /// <summary>
    /// The #1227 schema: int64 id, int32, random int64, 4 doubles, timestamp, date32, bool, and 4 strings
    /// (6-value category, 5,000-value city, short phrases, UUIDs). Both generators draw the same values
    /// from the same seeded sequence; the UUIDs differ between runs.
    /// </summary>
    private sealed class DataGenerator(bool reuse)
    {
        private static readonly TimestampType TimestampUtc = new(TimeUnit.Microsecond, "UTC");
        private static readonly string[] Categories = ["A", "B", "C", "D", "E", "F"];
        private static readonly string[] Cities = Enumerable.Range(0, 5000).Select(i => $"City-{i:D5}").ToArray();
        private static readonly string[] Words = ["lorem", "ipsum", "dolor", "sit", "amet", "consectetur", "adipiscing", "elit", "sed", "do"];
        private static readonly byte[][] CategoriesUtf8 = Categories.Select(System.Text.Encoding.UTF8.GetBytes).ToArray();
        private static readonly byte[][] CitiesUtf8 = Cities.Select(System.Text.Encoding.UTF8.GetBytes).ToArray();
        private static readonly byte[][] WordsUtf8 = Words.Select(System.Text.Encoding.UTF8.GetBytes).ToArray();
        private static readonly DateTimeOffset Epoch = new(2024, 1, 1, 0, 0, 0, TimeSpan.Zero);

        private static readonly Schema Schema = new Schema.Builder()
            .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false))
            .Field(f => f.Name("qty").DataType(Int32Type.Default))
            .Field(f => f.Name("big").DataType(Int64Type.Default))
            .Field(f => f.Name("price").DataType(DoubleType.Default))
            .Field(f => f.Name("disc").DataType(DoubleType.Default))
            .Field(f => f.Name("tax").DataType(DoubleType.Default))
            .Field(f => f.Name("score").DataType(DoubleType.Default))
            .Field(f => f.Name("ts").DataType(TimestampUtc))
            .Field(f => f.Name("day").DataType(Date32Type.Default))
            .Field(f => f.Name("flag").DataType(BooleanType.Default))
            .Field(f => f.Name("cat").DataType(StringType.Default))
            .Field(f => f.Name("city").DataType(StringType.Default))
            .Field(f => f.Name("comment").DataType(StringType.Default))
            .Field(f => f.Name("uuid").DataType(StringType.Default))
            .Build();

        private readonly Random _rng = new(42);
        private readonly Dictionary<int, byte[]> _pool = new();

        public RecordBatch MakeOld(long start, int n)
        {
            var id = new Int64Array.Builder();
            var qty = new Int32Array.Builder();
            var big = new Int64Array.Builder();
            var price = new DoubleArray.Builder();
            var disc = new DoubleArray.Builder();
            var tax = new DoubleArray.Builder();
            var score = new DoubleArray.Builder();
            var ts = new TimestampArray.Builder(TimestampUtc);
            var day = new Date32Array.Builder();
            var flag = new BooleanArray.Builder();
            var cat = new StringArray.Builder();
            var city = new StringArray.Builder();
            var comment = new StringArray.Builder();
            var uuid = new StringArray.Builder();
            for (int i = 0; i < n; i++)
            {
                long r = start + i;
                id.Append(r);
                qty.Append(_rng.Next(1, 51));
                big.Append(_rng.NextInt64());
                price.Append(Math.Round(_rng.NextDouble() * 1000, 2));
                disc.Append(_rng.Next(0, 11) / 100.0);
                tax.Append(_rng.Next(0, 9) / 100.0);
                score.Append(_rng.NextDouble());
                ts.Append(Epoch.AddSeconds(r));
                day.Append(DateTime.UnixEpoch.AddDays(18000 + _rng.Next(0, 2500)));
                flag.Append(_rng.Next(2) == 0);
                cat.Append(Categories[_rng.Next(Categories.Length)]);
                city.Append(Cities[_rng.Next(Cities.Length)]);
                int wordCount = _rng.Next(3, 10);
                comment.Append(string.Join(' ', Enumerable.Range(0, wordCount).Select(_ => Words[_rng.Next(Words.Length)])));
                uuid.Append(Guid.NewGuid().ToString());
            }

            return new RecordBatch(Schema, new IArrowArray[]
            {
                id.Build(), qty.Build(), big.Build(), price.Build(), disc.Build(), tax.Build(), score.Build(),
                ts.Build(), day.Build(), flag.Build(), cat.Build(), city.Build(), comment.Build(), uuid.Build(),
            }, n);
        }

        public RecordBatch MakeLean(long start, int n)
        {
            byte[] id = Buffer(0, n * 8), qty = Buffer(1, n * 4), big = Buffer(2, n * 8);
            byte[] price = Buffer(3, n * 8), disc = Buffer(4, n * 8), tax = Buffer(5, n * 8), score = Buffer(6, n * 8);
            byte[] ts = Buffer(7, n * 8), day = Buffer(8, n * 4), flag = Buffer(9, (n + 7) / 8);
            System.Array.Clear(flag, 0, (n + 7) / 8);
            var offsets = new byte[4][];
            var data = new byte[4][];
            var used = new int[4];
            for (int c = 0; c < 4; c++)
            {
                offsets[c] = Buffer(10 + c, (n + 1) * 4);
                data[c] = reuse && _pool.TryGetValue(20 + c, out var pooled)
                    ? pooled
                    : new byte[c == 2 ? n * 48 : c == 3 ? n * 36 : n * 10];
            }

            long t0Micros = Epoch.ToUnixTimeMilliseconds() * 1000;
            Span<char> guidChars = stackalloc char[36];
            Span<byte> guidBytes = stackalloc byte[36];
            for (int i = 0; i < n; i++)
            {
                long r = start + i;
                BinaryPrimitives.WriteInt64LittleEndian(id.AsSpan(i * 8), r);
                BinaryPrimitives.WriteInt32LittleEndian(qty.AsSpan(i * 4), _rng.Next(1, 51));
                BinaryPrimitives.WriteInt64LittleEndian(big.AsSpan(i * 8), _rng.NextInt64());
                BinaryPrimitives.WriteDoubleLittleEndian(price.AsSpan(i * 8), Math.Round(_rng.NextDouble() * 1000, 2));
                BinaryPrimitives.WriteDoubleLittleEndian(disc.AsSpan(i * 8), _rng.Next(0, 11) / 100.0);
                BinaryPrimitives.WriteDoubleLittleEndian(tax.AsSpan(i * 8), _rng.Next(0, 9) / 100.0);
                BinaryPrimitives.WriteDoubleLittleEndian(score.AsSpan(i * 8), _rng.NextDouble());
                BinaryPrimitives.WriteInt64LittleEndian(ts.AsSpan(i * 8), t0Micros + r * 1_000_000);
                BinaryPrimitives.WriteInt32LittleEndian(day.AsSpan(i * 4), 18000 + _rng.Next(0, 2500));
                if (_rng.Next(2) == 0)
                    flag[i >> 3] |= (byte)(1 << (i & 7));
                for (int c = 0; c < 4; c++)
                    BinaryPrimitives.WriteInt32LittleEndian(offsets[c].AsSpan(i * 4), used[c]);
                Put(0, CategoriesUtf8[_rng.Next(Categories.Length)]);
                Put(1, CitiesUtf8[_rng.Next(Cities.Length)]);
                int wordCount = _rng.Next(3, 10);
                for (int w = 0; w < wordCount; w++)
                {
                    if (w > 0)
                        Put(2, " "u8);
                    Put(2, WordsUtf8[_rng.Next(Words.Length)]);
                }

                Guid.NewGuid().TryFormat(guidChars, out _);
                for (int k = 0; k < 36; k++)
                    guidBytes[k] = (byte)guidChars[k];
                Put(3, guidBytes);
            }

            for (int c = 0; c < 4; c++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(offsets[c].AsSpan(n * 4), used[c]);
                if (reuse)
                    _pool[20 + c] = data[c];
                else if (data[c].Length != used[c])
                    System.Array.Resize(ref data[c], used[c]); // exact size, as a builder's final copy would be
            }

            return new RecordBatch(Schema, new IArrowArray[]
            {
                new Int64Array(Wrap(id, n * 8), ArrowBuffer.Empty, n, 0, 0),
                new Int32Array(Wrap(qty, n * 4), ArrowBuffer.Empty, n, 0, 0),
                new Int64Array(Wrap(big, n * 8), ArrowBuffer.Empty, n, 0, 0),
                new DoubleArray(Wrap(price, n * 8), ArrowBuffer.Empty, n, 0, 0),
                new DoubleArray(Wrap(disc, n * 8), ArrowBuffer.Empty, n, 0, 0),
                new DoubleArray(Wrap(tax, n * 8), ArrowBuffer.Empty, n, 0, 0),
                new DoubleArray(Wrap(score, n * 8), ArrowBuffer.Empty, n, 0, 0),
                new TimestampArray(TimestampUtc, Wrap(ts, n * 8), ArrowBuffer.Empty, n, 0, 0),
                new Date32Array(Wrap(day, n * 4), ArrowBuffer.Empty, n, 0, 0),
                new BooleanArray(Wrap(flag, (n + 7) / 8), ArrowBuffer.Empty, n, 0, 0),
                Strings(0), Strings(1), Strings(2), Strings(3),
            }, n);

            void Put(int c, ReadOnlySpan<byte> value)
            {
                if (used[c] + value.Length > data[c].Length)
                    System.Array.Resize(ref data[c], Math.Max(data[c].Length * 2, used[c] + value.Length));
                value.CopyTo(data[c].AsSpan(used[c]));
                used[c] += value.Length;
            }

            StringArray Strings(int c) =>
                new(n, Wrap(offsets[c], (n + 1) * 4), Wrap(data[c], used[c]), ArrowBuffer.Empty, 0, 0);
        }

        private static ArrowBuffer Wrap(byte[] array, int length) => new(array.AsMemory(0, length));

        private byte[] Buffer(int key, int size)
        {
            if (!reuse)
                return new byte[size];
            if (!_pool.TryGetValue(key, out var buffer) || buffer.Length < size)
                _pool[key] = buffer = new byte[size];
            return buffer;
        }
    }
}
#endif
