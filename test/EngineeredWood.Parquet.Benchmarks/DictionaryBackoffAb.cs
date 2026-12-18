// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#if NET8_0_OR_GREATER
using System.Diagnostics;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Compression;
using EngineeredWood.Parquet;

namespace EngineeredWood.Benchmarks;

/// <summary>
/// A file of many row groups, with columns whose dictionaries are refused and columns whose are kept, written with
/// the dictionary trial in every row group, with refusals remembered across row groups (#1222, #1224), and with the
/// dictionary off, by <see cref="ParquetFileWriter"/> and by <see cref="BufferedParquetWriter"/>.
/// </summary>
/// <remarks>
/// Run with: dotnet run -c Release -f net10.0 -- dict-backoff-ab [rounds] [groupRows] [groups]. Snappy (the default),
/// in memory, bytes counted and discarded. <see cref="ParquetFileWriter"/> takes one
/// <see cref="ParquetFileWriter.WriteRowGroupAsync"/> of the whole table; <see cref="BufferedParquetWriter"/> takes
/// the table a row group at a time, cut by <see cref="ParquetWriteOptions.RowGroupMaxRows"/>. Each case is warmed for
/// 3 s first.
/// </remarks>
internal static class DictionaryBackoffAb
{
    public static async Task<int> RunAsync(string[] args)
    {
        int rounds = args.Length > 1 ? int.Parse(args[1], CultureInfo.InvariantCulture) : 7;
        int groupRows = args.Length > 2 ? int.Parse(args[2], CultureInfo.InvariantCulture) : 122_880;
        int groups = args.Length > 3 ? int.Parse(args[3], CultureInfo.InvariantCulture) : 16;

        var batch = Table(groupRows * groups);
        var on = ParquetWriteOptions.Default with { RowGroupMaxRows = groupRows };
        var off = on with { DictionaryEnabled = false };

        Console.WriteLine($"{groups} row groups of {groupRows:N0} rows, {batch.ColumnCount} columns, Snappy; best of {rounds} after a 3 s warm-up.");
        Console.WriteLine("| Case | Write (ms) | Bytes |");
        Console.WriteLine("|---|---|---|");
        foreach (var (name, options, remember, buffered) in new[]
        {
            ("Dictionary, tried every row group", on, false, false),
            ("Dictionary, refusals remembered", on, true, false),
            ("Dictionary off", off, true, false),
            ("Buffered: dictionary, tried every row group", on, false, true),
            ("Buffered: dictionary, refusals remembered", on, true, true),
            ("Buffered: dictionary off", off, true, true),
        })
        {
            long bytes = 0;
            double ms = Time(rounds, () => bytes = (buffered
                ? WriteBufferedAsync(batch, groupRows, options, remember)
                : WriteAsync(batch, options, remember)).GetAwaiter().GetResult());
            Console.WriteLine($"| {name} | {ms:F1} | {bytes:N0} |");
        }

        return 0;
    }

    private static async Task<long> WriteAsync(RecordBatch batch, ParquetWriteOptions options, bool remember)
    {
        var file = new CountingSequentialFile();
        await using var writer = new ParquetFileWriter(file, ownsFile: true, options) { RemembersDictionaryRefusals = remember };
        await writer.WriteRowGroupAsync(batch);
        await writer.CloseAsync();
        return file.Position;
    }

    private static async Task<long> WriteBufferedAsync(RecordBatch batch, int groupRows, ParquetWriteOptions options, bool remember)
    {
        var file = new CountingSequentialFile();
        await using var writer = new BufferedParquetWriter(file, ownsFile: true, options) { RemembersDictionaryRefusals = remember };
        for (int start = 0; start < batch.Length; start += groupRows)
            await writer.AppendAsync(batch.Slice(start, Math.Min(groupRows, batch.Length - start)));
        await writer.CloseAsync();
        return file.Position;
    }

    /// <summary>Refused: a random id, a random double, a random string, an ascending timestamp. Kept: the rest.</summary>
    private static RecordBatch Table(int rows)
    {
        var random = new Random(1222);
        var id = new Int64Array.Builder();
        var measure = new DoubleArray.Builder();
        var token = new StringArray.Builder();
        var timestamp = new Int64Array.Builder();
        var category = new Int32Array.Builder();
        var status = new StringArray.Builder();
        var price = new DoubleArray.Builder();
        var country = new StringArray.Builder();
        string[] statuses = ["open", "closed", "pending", "cancelled", "returned"];

        for (int i = 0; i < rows; i++)
        {
            id.Append(random.NextInt64());
            measure.Append(random.NextDouble());
            token.Append(random.NextInt64().ToString("x16", CultureInfo.InvariantCulture));
            timestamp.Append(1_700_000_000_000L + i * 37L + random.Next(37));
            category.Append(random.Next(200));
            status.Append(statuses[random.Next(statuses.Length)]);
            price.Append(Math.Round(random.Next(1, 500) * 0.99, 2));
            country.Append("C" + random.Next(60).ToString(CultureInfo.InvariantCulture));
        }

        var schema = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false))
            .Field(f => f.Name("measure").DataType(DoubleType.Default).Nullable(false))
            .Field(f => f.Name("token").DataType(StringType.Default).Nullable(false))
            .Field(f => f.Name("timestamp").DataType(Int64Type.Default).Nullable(false))
            .Field(f => f.Name("category").DataType(Int32Type.Default).Nullable(false))
            .Field(f => f.Name("status").DataType(StringType.Default).Nullable(false))
            .Field(f => f.Name("price").DataType(DoubleType.Default).Nullable(false))
            .Field(f => f.Name("country").DataType(StringType.Default).Nullable(false))
            .Build();
        return new RecordBatch(schema,
            [id.Build(), measure.Build(), token.Build(), timestamp.Build(), category.Build(), status.Build(), price.Build(), country.Build()],
            rows);
    }

    private static double Time(int rounds, Action action)
    {
        for (var warm = Stopwatch.StartNew(); warm.ElapsedMilliseconds < 3000;)
            action();

        double best = double.MaxValue;
        for (int i = 0; i < rounds; i++)
        {
            var clock = Stopwatch.StartNew();
            action();
            best = Math.Min(best, clock.Elapsed.TotalMilliseconds);
        }

        return best;
    }
}
#endif
