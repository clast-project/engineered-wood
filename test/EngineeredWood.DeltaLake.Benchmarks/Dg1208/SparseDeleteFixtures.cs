// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

#if NET8_0_OR_GREATER
using System.Runtime.CompilerServices;
#pragma warning disable EWDELTA0001 // codec seam is experimental

using Apache.Arrow;
using Apache.Arrow.Types;
using Azure.Storage.Blobs;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO;
using EngineeredWood.IO.Azure;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;

namespace EngineeredWood.DeltaLake.Benchmarks.Dg1208;

/// <summary>The columns of a <see cref="SparseDeleteFixtures"/> table, besides its <c>id</c>.</summary>
public enum GatherShape
{
    /// <summary>Fixed width: a double, an int, a nullable long.</summary>
    Fixed,

    /// <summary>Strings: 16 categories, a 16-character payload, a nullable note of 0-40 characters.</summary>
    Strings,

    /// <summary>Nested: a struct of a long and a string, a nullable list of longs, a map of strings to longs.</summary>
    Nested,
}

/// <summary>What the table's deletion vector deletes, of its 2^20 rows.</summary>
public enum DeleteCase
{
    /// <summary>No deletion vector.</summary>
    None,

    /// <summary>One row, in the middle.</summary>
    One,

    /// <summary>10 rows, evenly spread.</summary>
    Ten,

    /// <summary>The last 10 rows.</summary>
    TenEnd,

    /// <summary>1,000 rows, evenly spread.</summary>
    K1,

    /// <summary>The last 1,000 rows.</summary>
    K1End,

    /// <summary>Every fourth row.</summary>
    Quarter,

    /// <summary>The last quarter of the rows.</summary>
    QuarterEnd,
}

/// <summary>Where the tables are read from.</summary>
public enum GatherStore
{
    /// <summary>The local disk (warm OS cache).</summary>
    Local,

    /// <summary>Azurite on 127.0.0.1:10000, through <see cref="AzureTableFileSystem"/>. Offered only when
    /// <c>EW_BENCH_AZURITE=1</c> (start <c>azurite --silent --location &lt;dir&gt;</c> first).</summary>
    Azurite,
}

/// <summary>
/// #1208's tables: one data file of 2^20 rows in one row group, written with row tracking and deletion vectors, the
/// <see cref="DeleteCase"/>'s rows deleted by a vector. A scan reads it in 4 batches of 262,144 rows. Built once
/// under <c>%TEMP%\ew-dg1208</c> and reused, so two builds read the same bytes.
/// </summary>
internal static class SparseDeleteFixtures
{
    public const int Rows = 1 << 20;

    public static string Root => Path.Combine(Path.GetTempPath(), "ew-dg1208");

    public static IEnumerable<GatherStore> Stores =>
        Environment.GetEnvironmentVariable("EW_BENCH_AZURITE") == "1"
            ? [GatherStore.Local, GatherStore.Azurite]
            : [GatherStore.Local];

    /// <summary><paramref name="all"/>, or those of them <c>EW_DG1208_CASES</c> (comma-separated names) lists.</summary>
    public static IEnumerable<DeleteCase> Cases(IEnumerable<DeleteCase> all) =>
        Environment.GetEnvironmentVariable("EW_DG1208_CASES") is { Length: > 0 } names
            ? all.Where(c => names.Split(',').Contains(c.ToString()))
            : all;

    public static bool[] Deleted(DeleteCase c)
    {
        var deleted = new bool[Rows];
        switch (c)
        {
            case DeleteCase.One:
                deleted[Rows / 2] = true;
                break;
            case DeleteCase.Ten:
                Spread(10);
                break;
            case DeleteCase.TenEnd:
                deleted.AsSpan(Rows - 10).Fill(true);
                break;
            case DeleteCase.K1:
                Spread(1000);
                break;
            case DeleteCase.K1End:
                deleted.AsSpan(Rows - 1000).Fill(true);
                break;
            case DeleteCase.Quarter:
                for (int i = 1; i < Rows; i += 4)
                    deleted[i] = true;
                break;
            case DeleteCase.QuarterEnd:
                deleted.AsSpan(Rows - Rows / 4).Fill(true);
                break;
        }

        return deleted;

        void Spread(int n)
        {
            for (int k = 0; k < n; k++)
                deleted[(int)((long)k * Rows / n + Rows / (2 * n))] = true;
        }
    }

    public static long LiveRows(DeleteCase c) => Deleted(c).LongCount(d => !d);

    public static Apache.Arrow.Schema SchemaOf(GatherShape shape)
    {
        var b = new Apache.Arrow.Schema.Builder().Field(new Field("id", Int64Type.Default, false));
        switch (shape)
        {
            case GatherShape.Fixed:
                b.Field(new Field("amount", DoubleType.Default, false))
                    .Field(new Field("qty", Int32Type.Default, false))
                    .Field(new Field("ref", Int64Type.Default, true));
                break;
            case GatherShape.Strings:
                b.Field(new Field("category", StringType.Default, false))
                    .Field(new Field("payload", StringType.Default, false))
                    .Field(new Field("note", StringType.Default, true));
                break;
            case GatherShape.Nested:
                b.Field(new Field("s", StructOf, true))
                    .Field(new Field("l", new ListType(new Field("element", Int64Type.Default, true)), true))
                    .Field(new Field("m", MapOf, true));
                break;
        }

        return b.Build();
    }

    private static readonly StructType StructOf = new(
    [
        new Field("x", Int64Type.Default, true),
        new Field("y", StringType.Default, true),
    ]);

    private static readonly MapType MapOf = new(
        new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true));

    /// <summary>The table's rows: <c>id</c> is the row's position.</summary>
    public static RecordBatch Data(GatherShape shape)
    {
        var random = new Random(1208);
        var ids = new Int64Array.Builder().Reserve(Rows);
        for (int i = 0; i < Rows; i++)
            ids.Append(i);
        var schema = SchemaOf(shape);
        switch (shape)
        {
            case GatherShape.Fixed:
            {
                var amount = new DoubleArray.Builder().Reserve(Rows);
                var qty = new Int32Array.Builder().Reserve(Rows);
                var refs = new Int64Array.Builder().Reserve(Rows);
                for (int i = 0; i < Rows; i++)
                {
                    amount.Append(random.NextDouble() * 1000);
                    qty.Append(random.Next(100));
                    if (i % 7 == 3) refs.AppendNull(); else refs.Append(random.NextInt64());
                }

                return new RecordBatch(schema, [ids.Build(), amount.Build(), qty.Build(), refs.Build()], Rows);
            }
            case GatherShape.Strings:
            {
                var category = new StringArray.Builder();
                var payload = new StringArray.Builder();
                var note = new StringArray.Builder();
                for (int i = 0; i < Rows; i++)
                {
                    category.Append("category_" + (i % 16).ToString("00"));
                    payload.Append(random.Next().ToString("x8") + random.Next().ToString("x8"));
                    if (i % 5 == 2) note.AppendNull(); else note.Append(new string('n', random.Next(41)));
                }

                return new RecordBatch(schema, [ids.Build(), category.Build(), payload.Build(), note.Build()], Rows);
            }
            default:
            {
                var x = new Int64Array.Builder().Reserve(Rows);
                var y = new StringArray.Builder();
                var structNulls = new ArrowBuffer.BitmapBuilder(Rows);
                int structNullCount = 0;
                var list = new ListArray.Builder(Int64Type.Default);
                var values = (Int64Array.Builder)list.ValueBuilder;
                var map = new MapArray.Builder(MapOf);
                var keys = (StringArray.Builder)map.KeyBuilder;
                var mapValues = (Int64Array.Builder)map.ValueBuilder;
                for (int i = 0; i < Rows; i++)
                {
                    bool structNull = i % 11 == 5;
                    structNulls.Append(!structNull);
                    if (structNull) structNullCount++;
                    x.Append(random.NextInt64());
                    y.Append("y" + (i % 1000));

                    if (i % 9 == 4)
                    {
                        list.AppendNull();
                    }
                    else
                    {
                        list.Append();
                        int n = random.Next(5);
                        for (int k = 0; k < n; k++)
                            values.Append(random.Next());
                    }

                    map.Append();
                    int entries = random.Next(4);
                    for (int k = 0; k < entries; k++)
                    {
                        keys.Append("k" + k);
                        mapValues.Append(random.Next());
                    }
                }

                var s = new StructArray(StructOf, Rows, [x.Build(), y.Build()], structNulls.Build(), structNullCount);
                return new RecordBatch(schema, [ids.Build(), s, list.Build(), map.Build()], Rows);
            }
        }
    }

    /// <summary>The directory of the scan table for (<paramref name="shape"/>, <paramref name="c"/>), built if it is
    /// not there yet.</summary>
    public static string Table(GatherShape shape, DeleteCase c) =>
        Ensure(Path.Combine(Root, "scan", shape.ToString(), c.ToString()), shape, c, cdf: false);

    /// <summary>
    /// The compaction table: the scan table with a second file of one row appended, since compaction leaves a
    /// partition's only small file alone.
    /// </summary>
    public static string CompactTable(GatherShape shape, DeleteCase c)
    {
        string dir = Path.Combine(Root, "compact", shape.ToString(), c.ToString());
        if (Directory.Exists(Path.Combine(dir, "_delta_log")))
            return dir;
        Copy(Table(shape, c), dir);
        AppendOneRowAsync(dir, shape).GetAwaiter().GetResult();
        return dir;
    }

    /// <summary>Copies the table in <paramref name="from"/> to <paramref name="to"/>, replacing what is there.</summary>
    public static void Copy(string from, string to)
    {
        if (Directory.Exists(to))
            Directory.Delete(to, recursive: true);
        foreach (string file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            string target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }

    private static async Task AppendOneRowAsync(string dir, GatherShape shape)
    {
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(dir));
        await table.WriteAsync([OneRow(shape)]);
    }

    private static RecordBatch OneRow(GatherShape shape)
    {
        var all = Data(shape);
        var arrays = new IArrowArray[all.ColumnCount];
        for (int i = 0; i < arrays.Length; i++)
            arrays[i] = ArrowArrayFactory.BuildArray(all.Column(i).Data.Slice(0, 1));
        return new RecordBatch(all.Schema, arrays, 1);
    }

    /// <summary>
    /// The change-feed table: the scan table with the change feed enabled and a fourth commit that overwrites the
    /// table with one row, so the feed of that commit reads the vector's file whole for its <c>delete</c> rows, less
    /// the rows the vector deleted.
    /// </summary>
    public static string CdfTable(GatherShape shape, DeleteCase c) =>
        Ensure(Path.Combine(Root, "cdf", shape.ToString(), c.ToString()), shape, c, cdf: true);

    private static string Ensure(string dir, GatherShape shape, DeleteCase c, bool cdf)
    {
        if (Directory.Exists(Path.Combine(dir, "_delta_log")))
            return dir;
        if (Directory.Exists(dir))
            Directory.Delete(dir, recursive: true);
        BuildAsync(dir, shape, c, cdf).GetAwaiter().GetResult();
        return dir;
    }

    private static async Task BuildAsync(string dir, GatherShape shape, DeleteCase c, bool cdf)
    {
        Directory.CreateDirectory(dir);
        var options = new DeltaTableOptions
        {
            ParquetWriteOptions = ParquetWriteOptions.Default with { RowGroupMaxRows = Rows },
        };
        var schema = SchemaOf(shape);
        await using var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(dir), schema, options, enableDeletionVectors: true, enableRowTracking: true,
            configuration: cdf ? new Dictionary<string, string> { ["delta.enableChangeDataFeed"] = "true" } : null);
        await table.WriteAsync([Data(shape)]);
        if (table.CurrentSnapshot.ActiveFiles.Count != 1)
            throw new InvalidOperationException("expected one data file");

        var deleted = Deleted(c);
        if (deleted.Any(d => d))
        {
            await table.DeleteAsync(batch =>
            {
                var id = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                var answer = new BooleanArray.Builder().Reserve(batch.Length);
                for (int i = 0; i < batch.Length; i++)
                    answer.Append(deleted[(int)id.GetValue(i)!.Value]);
                return answer.Build();
            }, RowDeleteMode.DeletionVector);
            if (table.CurrentSnapshot.ActiveFiles.Values.First().DeletionVector is null)
                throw new InvalidOperationException("expected a deletion vector");
        }

        if (cdf)
        {
            var one = Data(shape);
            var arrays = new IArrowArray[one.ColumnCount];
            for (int i = 0; i < arrays.Length; i++)
                arrays[i] = ArrowArrayFactory.BuildArray(one.Column(i).Data.Slice(0, 1));
            await table.WriteAsync([new RecordBatch(schema, arrays, 1)], DeltaWriteMode.Overwrite);
        }
    }

    /// <summary>The file system to read the table in <paramref name="dir"/> through.</summary>
    public static ITableFileSystem Open(GatherStore store, string dir) => store switch
    {
        GatherStore.Local => new LocalTableFileSystem(dir),
        GatherStore.Azurite => Azurite(dir),
        _ => throw new ArgumentOutOfRangeException(nameof(store)),
    };

    private static AzureTableFileSystem Azurite(string dir)
    {
        // Azurite refuses the SDK's newest service version.
        var container = new BlobContainerClient(
            "UseDevelopmentStorage=true", "ew-dg1208",
            new BlobClientOptions(BlobClientOptions.ServiceVersion.V2024_11_04));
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

    /// <summary>A codec-seam reader: the built-in decode, 262,144 rows a batch, handed to the table as a host's would
    /// be.</summary>
    internal sealed class SeamReader(ITableFileSystem fs) : IDataFileReader
    {
        private static readonly ParquetReadOptions Options = ParquetReadOptions.Default with
        {
            BatchSize = DeltaTable.DefaultReadBatchSize,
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
#endif
