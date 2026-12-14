// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Benchmarks;

/// <summary>The type of the equality-delete key: Iceberg <c>long</c> or <c>string</c>.</summary>
public enum KeyType
{
    Long,
    String,
}

/// <summary>How a data file's key column is laid out.</summary>
public enum KeyLayout
{
    /// <summary>One row per key (an upsert table): every value distinct, so the writer stores the key PLAIN.</summary>
    Unique,

    /// <summary>64 rows per key, scattered over the file: about 6% distinct per row group, so the key is dictionary-encoded.</summary>
    GroupedDictionary,

    /// <summary><see cref="GroupedDictionary"/>'s values with the key's dictionary turned off.</summary>
    GroupedPlain,
}

/// <summary>
/// The files the equality-delete benchmarks (#1057) read, written once under <see cref="Root"/> and reused.
/// </summary>
/// <remarks>
/// <para>A data file holds <see cref="Rows"/> rows in four row groups: <c>key</c> (field 1), <c>amount</c> (double, 2),
/// <c>qty</c> (int, 3) and <c>note</c> (a string of 1,000 values, 4). Its keys are entity numbers scattered over the file
/// by a multiplicative permutation, so neither the rows nor the row groups are sorted by key; a key is twice its
/// entity's number (<c>k0000000042</c> as a string), so an odd key matches nothing.</para>
/// <para>An equality-delete file of <c>n</c> keys holds <c>min(n / 2, entities / 10)</c> keys of the file's entities,
/// chosen by another permutation, and makes up the rest from keys no row holds: odd keys inside the file's key range
/// first, then keys above it. The planner's key-range pruning (#1047) keeps such a file, as it would a real one whose
/// range overlaps the data file's. At most a tenth of the entities, and so of the rows, is ever deleted.</para>
/// </remarks>
internal static class EqualityDeleteData
{
    public const int Rows = 1 << 21; // 2,097,152

    public const int RowGroupRows = Rows / 4;

    /// <summary>Rows per entity in the grouped layouts.</summary>
    public const int GroupSize = 64;

    /// <summary>The files a partition-scoped delete file is shared by, in <see cref="EnsurePartitionAsync"/>.</summary>
    public const int PartitionFiles = 16;

    /// <summary>The prefix every benchmark file's location starts with, registered with the store under test.</summary>
    public const string Prefix = "s3://ew-bench/";

    public static string Root { get; } = Path.Combine(Path.GetTempPath(), "ew-iceberg-eqdel-v1");

    public static Schema Schema(KeyType key) => new(0, [
        new NestedField(1, "key", key == KeyType.Long ? IcebergType.Long : IcebergType.String, false),
        new NestedField(2, "amount", IcebergType.Double, false),
        new NestedField(3, "qty", IcebergType.Int, false),
        new NestedField(4, "note", IcebergType.String, false),
    ]);

    /// <summary>The schema without the key: a read that asks for the payload only, so the key is read for the deletes and dropped.</summary>
    public static Schema PayloadOnly(KeyType key) => new(0, Schema(key).Fields.Skip(1).ToList());

    public static int Entities(KeyLayout layout) => layout == KeyLayout.Unique ? Rows : Rows / GroupSize;

    public static long Entity(long row, KeyLayout layout)
    {
        long permuted = unchecked(row * 0x9E3779B1L) & (Rows - 1);
        return layout == KeyLayout.Unique ? permuted : permuted / GroupSize;
    }

    public static string StringKey(long key) => "k" + key.ToString("D10", CultureInfo.InvariantCulture);

    public static string DataFileName(KeyType key, KeyLayout layout) => $"data-{key}-{layout}.parquet".ToLowerInvariant();

    public static string DeleteFileName(KeyType key, KeyLayout layout, int count) =>
        $"eqdel-{key}-{(layout == KeyLayout.Unique ? "unique" : "grouped")}-{count}.parquet".ToLowerInvariant();

    /// <summary>How many rows of a data file a delete file of <paramref name="count"/> keys deletes.</summary>
    public static long DeletedRows(KeyLayout layout, int count) =>
        (long)Hits(layout, count) * (layout == KeyLayout.Unique ? 1 : GroupSize);

    private static int Hits(KeyLayout layout, int count) => Math.Min(count / 2, Entities(layout) / 10);

    public static async Task EnsureDataFileAsync(KeyType key, KeyLayout layout)
    {
        string name = DataFileName(key, layout);
        if (File.Exists(Path.Combine(Root, name)))
            return;
        Directory.CreateDirectory(Root);
        var options = new ParquetWriteOptions
        {
            RowGroupMaxRows = RowGroupRows,
            ColumnDictionaryEnabled = new Dictionary<string, bool> { ["key"] = layout != KeyLayout.GroupedPlain },
        };
        await WriteAsync(name, options, Rows, start => DataBatch(key, layout, start, Math.Min(65_536, Rows - (int)start)));
    }

    /// <summary>Writes the partition of <see cref="PartitionFiles"/> unique-long-key files that share one delete file.</summary>
    public static async Task EnsurePartitionAsync()
    {
        Directory.CreateDirectory(Root);
        int rows = Rows / PartitionFiles;
        for (int f = 0; f < PartitionFiles; f++)
        {
            string name = PartitionFileName(f);
            if (File.Exists(Path.Combine(Root, name)))
                continue;
            long first = (long)f * rows;
            await WriteAsync(name, new ParquetWriteOptions(), rows,
                start => DataBatch(KeyType.Long, KeyLayout.Unique, first + start, Math.Min(65_536, rows - (int)start)));
        }
    }

    public static string PartitionFileName(int file) => $"part-{file:D2}.parquet";

    public static async Task EnsureDeleteFileAsync(KeyType key, KeyLayout layout, int count)
    {
        string name = DeleteFileName(key, layout, count);
        if (File.Exists(Path.Combine(Root, name)))
            return;
        Directory.CreateDirectory(Root);
        long entities = Entities(layout);
        int hits = Hits(layout, count);
        var keys = new long[count];
        for (int i = 0; i < hits; i++)
            keys[i] = 2 * (unchecked(i * 0x2545F491L) & (entities - 1)); // a permutation of the entities: distinct
        for (int i = hits; i < count; i++)
        {
            long miss = i - hits;
            keys[i] = miss < entities ? 2 * miss + 1 : 2 * entities + miss;
        }
        await WriteAsync(name, new ParquetWriteOptions(), count, start =>
        {
            int length = Math.Min(65_536, count - (int)start);
            var field = KeyField(key);
            IArrowArray array = key == KeyType.Long
                ? new Int64Array.Builder().AppendRange(keys.Skip((int)start).Take(length)).Build()
                : BuildStrings(keys.Skip((int)start).Take(length).Select(StringKey));
            return new RecordBatch(new Apache.Arrow.Schema([field], null), [array], length);
        });
    }

    public static DataFile DataFileEntry(string name, long rows) => new()
    {
        FilePath = Prefix + name,
        FileFormat = FileFormat.Parquet,
        RecordCount = rows,
        FileSizeInBytes = new FileInfo(Path.Combine(Root, name)).Length,
    };

    public static DataFile DeleteFileEntry(string name, int count) => new()
    {
        Content = FileContent.EqualityDeletes,
        FilePath = Prefix + name,
        FileFormat = FileFormat.Parquet,
        RecordCount = count,
        FileSizeInBytes = new FileInfo(Path.Combine(Root, name)).Length,
        EqualityIds = [1],
    };

    public static FileScanTask Task(DataFile data, IReadOnlyList<DataFile> deletes) =>
        new(data, 0, 1, null, deletes.Select(d => new ScanDeleteFile(d, 0, 2)).ToList(), EngineeredWood.Expressions.Expressions.True);

    /// <summary>The key column's encodings in each row group, to show which layout a file really has.</summary>
    public static async Task<string> KeyEncodingsAsync(string name)
    {
        using var reader = new ParquetFileReader(new LocalTableFileSystem(Root).OpenReadAsync(name).AsTask().Result, ownsFile: true);
        var metadata = await reader.ReadMetadataAsync();
        return string.Join(" | ", metadata.RowGroups.Select(g => string.Join(",", g.Columns[0].MetaData!.Encodings)));
    }

    /// <summary>Reads a task, disposing every batch, and returns how many rows it yielded.</summary>
    public static async Task<long> CountAsync(IcebergTableReader reader, FileScanTask task, Schema schema)
    {
        long rows = 0;
        await foreach (var batch in reader.ReadAsync(task, schema))
        {
            rows += batch.Length;
            batch.Dispose();
        }
        return rows;
    }

    private static RecordBatch DataBatch(KeyType key, KeyLayout layout, long start, int length)
    {
        var keys = new long[length];
        var amounts = new double[length];
        var qtys = new int[length];
        var notes = new string[length];
        for (int i = 0; i < length; i++)
        {
            long row = start + i;
            keys[i] = 2 * Entity(row, layout);
            amounts[i] = (row * 7919 % 100_000) / 100.0;
            qtys[i] = (int)(row % 97);
            notes[i] = "note-" + (row * 31 % 1000).ToString("D4", CultureInfo.InvariantCulture);
        }
        IArrowArray keyArray = key == KeyType.Long
            ? new Int64Array.Builder().AppendRange(keys).Build()
            : BuildStrings(keys.Select(StringKey));
        var schema = new Apache.Arrow.Schema([
            KeyField(key),
            Field("amount", A.DoubleType.Default, 2),
            Field("qty", A.Int32Type.Default, 3),
            Field("note", A.StringType.Default, 4),
        ], null);
        return new RecordBatch(schema, [
            keyArray,
            new DoubleArray.Builder().AppendRange(amounts).Build(),
            new Int32Array.Builder().AppendRange(qtys).Build(),
            BuildStrings(notes),
        ], length);
    }

    private static Field KeyField(KeyType key) =>
        Field("key", key == KeyType.Long ? A.Int64Type.Default : A.StringType.Default, 1);

    private static Field Field(string name, A.IArrowType type, int id) =>
        new(name, type, true, [new KeyValuePair<string, string>("PARQUET:field_id", id.ToString(CultureInfo.InvariantCulture))]);

    private static StringArray BuildStrings(IEnumerable<string> values)
    {
        var builder = new StringArray.Builder();
        foreach (var value in values)
            builder.Append(value);
        return builder.Build();
    }

    private static async Task WriteAsync(string name, ParquetWriteOptions options, long rows, Func<long, RecordBatch> batch)
    {
        var fs = new LocalTableFileSystem(Root);
        string temporary = name + ".tmp";
        await using (var writer = new ParquetFileWriter(await fs.CreateAsync(temporary, overwrite: true), options: options))
        {
            for (long start = 0; start < rows; start += 65_536)
            {
                using var b = batch(start);
                await writer.WriteBatchAsync(b);
            }
            await writer.CloseAsync();
        }
        File.Move(Path.Combine(Root, temporary), Path.Combine(Root, name));
    }
}
