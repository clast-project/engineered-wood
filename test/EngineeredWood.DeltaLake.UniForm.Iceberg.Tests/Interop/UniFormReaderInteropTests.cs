// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Interop;

using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Operations.VariantJson;
using Apache.Arrow.Scalars.Variant;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Iceberg.Tests.Interop;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.TableFormat;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;

/// <summary>
/// <para>#1128: the Iceberg metadata EW's UniForm converter writes, read by other engines' Iceberg readers: pyiceberg,
/// DuckDB's <c>iceberg_scan</c> and iceberg-go per commit (<c>ci.yml</c>), and Spark by path through Iceberg Java's
/// HadoopTables nightly (<c>iceberg-interop-nightly.yml</c>). The tables are written through EW's Delta table layer
/// with the converter registered, and each reader's rows must equal EW's read of the Delta table, column types
/// included. The shapes are those of the EW-reader tier (<see cref="IcebergConversionTests"/>).</para>
///
/// <para>The readers are the Iceberg suite's (<c>Interop/IcebergReaders.cs</c>, linked), with the same probes and
/// <c>EW_REQUIRE_ICEBERG_*</c> gates, so a missing tool reports these tests Skipped, never passed.</para>
/// </summary>
public sealed class UniFormReaderInteropTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"uniform-oracle-{Guid.NewGuid():N}");
    private readonly LocalTableFileSystem _fs;
    private readonly StorageResolver _resolver;
    private readonly string _location;

    public UniFormReaderInteropTests()
    {
        Directory.CreateDirectory(_root);
        _fs = new LocalTableFileSystem(_root);
        _resolver = new StorageResolver().Register(_fs);
        _location = _fs.Location.ToString();
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private static readonly string[] ReaderNames = ["pyiceberg", "duckdb", "iceberg-go", "spark"];

    public static TheoryData<string> Readers
    {
        get
        {
            var data = new TheoryData<string>();
            foreach (string name in ReaderNames)
                data.Add(name);
            return data;
        }
    }

    /// <summary>The readers that take a filter (iceberg-go's driver does not).</summary>
    public static TheoryData<string> FilteringReaders => ["pyiceberg", "duckdb", "spark"];

    // ── Tables ──

    private static readonly TimestampType Utc = new(TimeUnit.Microsecond, "UTC");
    private static readonly TimestampType Local = new(TimeUnit.Microsecond, (string?)null);

    /// <summary>Most of the types a reader reports differently: a timestamp with and without a zone, a date, a
    /// decimal, a boolean and a Delta <c>short</c> (an Iceberg <c>int</c>).</summary>
    private static readonly Apache.Arrow.Schema Events = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("name", StringType.Default, true))
        .Field(new Field("score", DoubleType.Default, true))
        .Field(new Field("ts", Utc, true))
        .Field(new Field("local", Local, true))
        .Field(new Field("day", Date32Type.Default, true))
        .Field(new Field("amount", new Decimal128Type(10, 2), true))
        .Field(new Field("flag", BooleanType.Default, true))
        .Field(new Field("small", Int16Type.Default, true))
        .Field(new Field("part", StringType.Default, true))
        .Build();

    /// <summary>Rows of <see cref="Events"/>: every column derived from the id, so that a row read wrong shows, with
    /// nulls where the id is a multiple of 4. <c>at</c> keeps its microseconds, as a timestamp maximum must.</summary>
    private static RecordBatch Rows(IEnumerable<long> ids, Func<long, string?>? part = null)
    {
        var list = ids.ToList();
        var b = (id: new Int64Array.Builder(), name: new StringArray.Builder(), score: new DoubleArray.Builder(),
            at: new TimestampArray.Builder(Utc), local: new TimestampArray.Builder(Local), day: new Date32Array.Builder(),
            amount: new Decimal128Array.Builder(new Decimal128Type(10, 2)), flag: new BooleanArray.Builder(),
            small: new Int16Array.Builder(), part: new StringArray.Builder());
        foreach (long id in list)
        {
            b.id.Append(id);
            bool nulls = id % 4 == 0;
            if (nulls) b.name.AppendNull(); else b.name.Append($"name-{id}");
            if (nulls) b.score.AppendNull(); else b.score.Append(id * 1.25 - 3);
            if (nulls) b.at.AppendNull(); else b.at.Append(Instant(id));
            if (nulls) b.local.AppendNull(); else b.local.Append(Instant(id).AddHours(-8));
            if (nulls) b.day.AppendNull(); else b.day.Append(new DateTime(2026, 1, 1).AddDays(id - 50));
            if (nulls) b.amount.AppendNull(); else b.amount.Append(id * 10.25m - 100);
            if (nulls) b.flag.AppendNull(); else b.flag.Append(id % 3 == 0);
            if (nulls) b.small.AppendNull(); else b.small.Append((short)(id - 300));
            string? p = part is null ? "x" : part(id);
            if (p is null) b.part.AppendNull(); else b.part.Append(p);
        }

        return new RecordBatch(Events,
        [
            b.id.Build(), b.name.Build(), b.score.Build(), b.at.Build(), b.local.Build(), b.day.Build(),
            b.amount.Build(), b.flag.Build(), b.small.Build(), b.part.Build(),
        ], list.Count);
    }

    /// <summary>The instant of row <paramref name="id"/>: microseconds past a millisecond, so that a bound truncated
    /// to milliseconds would be below it.</summary>
    private static DateTimeOffset Instant(long id) =>
        DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000 + id * 1_000).AddTicks(1234);

    private static Dictionary<string, string> UniForm(string compat = Delta.IcebergCompat.EnableV2Key) => new()
    {
        [compat] = "true",
        [Delta.UniversalFormat.EnabledFormatsKey] = "iceberg",
    };

    private IcebergUniversalFormatConverter Converter() => new(_resolver, _location);

    private DeltaTableOptions Options(List<PostCommitMaintenanceFailure> failures) => new()
    {
        UniversalFormatConverters = [Converter()],
        OnPostCommitMaintenanceFailure = failures.Add,
        CheckpointInterval = 0,
    };

    private async Task<(DeltaTable Table, List<PostCommitMaintenanceFailure> Failures)> CreateAsync(
        IReadOnlyList<string>? partitionColumns = null, Dictionary<string, string>? configuration = null,
        Apache.Arrow.Schema? schema = null, bool enableDeletionVectors = false)
    {
        var failures = new List<PostCommitMaintenanceFailure>();
        var table = await DeltaTable.CreateAsync(_fs, schema ?? Events, Options(failures),
            partitionColumns: partitionColumns, configuration: configuration ?? UniForm(),
            enableDeletionVectors: enableDeletionVectors);
        return (table, failures);
    }

    // ── Reading ──

    /// <summary>The metadata file the conversion last wrote, as the file URI readers take.</summary>
    private async Task<string> MetadataLocationAsync(DeltaTable table, List<PostCommitMaintenanceFailure> failures)
    {
        Assert.Empty(failures.Select(f => f.Exception.ToString()));
        var iceberg = await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location);
        Assert.Equal(table.CurrentSnapshot.Version.ToString(CultureInfo.InvariantCulture),
            iceberg.Metadata.Properties[IcebergUniversalFormatConverter.DeltaVersionProperty]);
        return iceberg.MetadataLocation!;
    }

    /// <summary>The reader reads the Iceberg table as EW reads the Delta table: the same rows, and the same column
    /// types when there are rows to type.</summary>
    private async Task AssertReadsAsDeltaAsync(
        IcebergReader reader, DeltaTable table, List<PostCommitMaintenanceFailure> failures, ReaderFilter? filter = null)
    {
        string metadata = await MetadataLocationAsync(table, failures);
        var expected = await DeltaScan.RowsAsync(table);
        if (filter is not null)
            expected = expected.Where(filter.Keep);
        var actual = reader.Scan(metadata, rowLineage: false, filter?.For(reader));

        if (expected.Rows.Count > 0)
            Assert.Equal(expected.Schema, actual.Schema);
        AssertSameRows(reader, expected, actual);
    }

    /// <summary>The same rows, or the first that differs, in full.</summary>
    private static void AssertSameRows(IcebergReader reader, ScanRows expected, ScanRows actual)
    {
        var want = expected.Canonical(expected.Rows.Count > 0 ? null : actual.Columns);
        var got = actual.Canonical(expected.Rows.Count > 0 ? null : actual.Columns);
        Assert.True(want.Count == got.Count, $"{reader}: {got.Count} rows, Delta {want.Count}");
        for (int i = 0; i < want.Count; i++)
            Assert.True(want[i] == got[i], $"{reader} row {i}:{Environment.NewLine}  Delta:  {want[i]}{Environment.NewLine}  reader: {got[i]}");
    }

    /// <summary>A filter in the syntax pyiceberg, DuckDB and Spark SQL share, with a reader's own spelling where they
    /// differ (a timestamp literal), and the same predicate over EW's rows.</summary>
    private sealed record ReaderFilter(
        string Sql, Func<IReadOnlyDictionary<string, JsonElement>, bool> Keep, IReadOnlyDictionary<string, string>? PerReader = null)
    {
        public string For(IcebergReader reader) =>
            PerReader is not null && PerReader.TryGetValue(reader.Name, out string? own) ? own : Sql;

        public override string ToString() => Sql;
    }

    // ── The life of a table ──

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task EveryCommit_ReadsAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows([1, 2, 3, 4])]);                                    // append
            await AssertReadsAsDeltaAsync(reader, table, failures);
            await table.WriteAsync([Rows([5, 6, 7, 8])]);                                    // append
            await AssertReadsAsDeltaAsync(reader, table, failures);
            await table.DeleteAsync(b => IdIn(b, 2, 6));                                     // copy-on-write delete
            await AssertReadsAsDeltaAsync(reader, table, failures);
            await table.WriteAsync([Rows([10, 11])], DeltaWriteMode.Overwrite);              // overwrite
            await AssertReadsAsDeltaAsync(reader, table, failures);
            await table.AddColumnAsync(new Field("extra", Int32Type.Default, true));         // a new schema
            await table.WriteAsync([new RecordBatch(Events.FieldsList.Aggregate(new Apache.Arrow.Schema.Builder(), (s, f) => s.Field(f))
                .Field(new Field("extra", Int32Type.Default, true)).Build(),
                [.. Rows([12]).Arrays, new Int32Array.Builder().Append(42).Build()], 1)]);
            await AssertReadsAsDeltaAsync(reader, table, failures);                          // the older files' extra is null
        }
    }

    // ── Partitions and metrics ──

    [SkippableTheory]
    [MemberData(nameof(FilteringReaders))]
    public async Task APartitionedTable_ReadsAndPrunesAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync(partitionColumns: ["part", "day"]);
        await using (table)
        {
            await table.WriteAsync([Rows([1, 2, 3, 4, 5, 6, 7], id => id switch { < 3 => "a", < 6 => "b", _ => null })]);
            await AssertReadsAsDeltaAsync(reader, table, failures);
            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("part = 'b'", r => Text(r["part"]) == "b"));
            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("part IS NULL", r => r["part"].ValueKind == JsonValueKind.Null));

            if (reader == IcebergReader.PyIcebergReader)
            {
                // The partition values prune: one file per (part, day), and part = 'b' holds three of the seven rows.
                string metadata = await MetadataLocationAsync(table, failures);
                Assert.Equal(7, Tasks(PyIceberg.Plan(metadata)));
                Assert.Equal(3, Tasks(PyIceberg.Plan(metadata, "part = 'b'")));
            }
        }
    }

    public static TheoryData<string, string> FilteringReadersByCompat()
    {
        var data = new TheoryData<string, string>();
        foreach (string reader in new[] { "pyiceberg", "duckdb", "spark" })
        {
            data.Add(reader, Delta.IcebergCompat.EnableV2Key);
            data.Add(reader, Delta.IcebergCompat.EnableV3Key);
        }

        return data;
    }

    /// <summary>
    /// #1198: a decimal partition column, which IcebergCompat V2 and V3 allow (delta-spark from 4.5.0): an identity
    /// partition of Iceberg type decimal, its values the unscaled integers, negative and NULL ones among them.
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(FilteringReadersByCompat))]
    public async Task ADecimalPartitionedTable_ReadsAndPrunesAsTheDeltaTable(string readerName, string compat)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync(partitionColumns: ["amount"], configuration: UniForm(compat));
        await using (table)
        {
            // amount = id * 10.25 - 100: -89.75 to -28.25, NULL for id 4, and 2.50 for id 10.
            await table.WriteAsync([Rows([1, 2, 3, 4, 5, 6, 7])]);
            await table.WriteAsync([Rows([10])]);
            await AssertReadsAsDeltaAsync(reader, table, failures);
            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("amount > -60", r => Amount(r) > -60m));
            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("amount = 2.50", r => Amount(r) == 2.50m));
            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("amount IS NULL", r => r["amount"].ValueKind == JsonValueKind.Null));

            if (reader == IcebergReader.PyIcebergReader)
            {
                // One file per amount: eight, of which amount > -60 keeps four (-48.75, -38.50, -28.25 and 2.50).
                string metadata = await MetadataLocationAsync(table, failures);
                Assert.Equal(8, Tasks(PyIceberg.Plan(metadata)));
                Assert.Equal(4, Tasks(PyIceberg.Plan(metadata, "amount > -60")));
                Assert.Equal(1, Tasks(PyIceberg.Plan(metadata, "amount = 2.50")));
            }
        }
    }

    // ── Column defaults ──

    /// <summary>
    /// #1270: a table whose Iceberg schema has <c>write-default</c>s reads as the Delta table: a NULL written explicitly,
    /// and a column added after a file was written, stay null.
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task ColumnDefaults_ReadAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var defaults = new Dictionary<string, string>
        {
            ["name"] = "'it\\'s é'", ["score"] = "5", ["amount"] = "1.5", ["flag"] = "true", ["small"] = "-3",
            ["ts"] = "'2024-01-01 00:00:00'", ["local"] = "'2024-01-01T00:00:00.5'", ["day"] = "'2024-02-29'",
            ["late"] = "'2024-02-29'",
        };

        var (table, failures) = await CreateAsync(configuration: UniForm(Delta.IcebergCompat.EnableV3Key));
        await using (table)
        {
            await table.WriteAsync([Rows([1, 2, 3, 4])]);
            var late = new Field("late", Date32Type.Default, true);
            await table.AddColumnAsync(late); // The first file has no such column: null there, not the default.
            var fields = table.CurrentSnapshot.Schema.Fields.Select(f => defaults.TryGetValue(f.Name, out string? text)
                ? new Delta.StructField
                {
                    Name = f.Name, Type = f.Type, Nullable = f.Nullable,
                    Metadata = new Dictionary<string, string>(f.Metadata!.ToDictionary(p => p.Key, p => p.Value))
                    {
                        [Delta.IcebergCompat.CurrentDefaultKey] = text,
                    },
                }
                : f).ToList();
            await table.CommitDataFilesAsync(System.Array.Empty<WrittenDataFile>(), extraActions:
            [
                table.CurrentSnapshot.Metadata with
                {
                    SchemaString = Delta.DeltaSchemaSerializer.Serialize(new Delta.StructType { Fields = fields }),
                },
            ]);
            var lates = new Date32Array.Builder().Append(new DateTime(2024, 2, 29)).AppendNull().Build();
            await table.WriteAsync([new RecordBatch(
                new Apache.Arrow.Schema([.. Events.FieldsList, late], null), [.. Rows([5, 6]).Arrays, lates], 2)]);

            var metadata = (await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location)).Metadata;
            Assert.Equal(defaults.Keys.OrderBy(k => k, StringComparer.Ordinal),
                metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId).Fields
                    .Where(f => f.WriteDefault is not null).Select(f => f.Name).OrderBy(k => k, StringComparer.Ordinal));

            await AssertReadsAsDeltaAsync(reader, table, failures);
        }
    }

    // ── Variants ──

    private static Apache.Arrow.Schema Documents(string column) => new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field(column, VariantType.Default, true))
        .Build();

    /// <summary>A row per id, <c>n</c> ten times the id, with a null variant where the id is a multiple of 4. The keys are
    /// in order, as every reader writes them. No variant holds a JSON null, which DuckDB and iceberg-go report as they do
    /// a null variant.</summary>
    private static RecordBatch Docs(params long[] ids) => DocsIn("v", ids);

    private static RecordBatch DocsIn(string column, params long[] ids)
    {
        var id = new Int64Array.Builder().AppendRange(ids).Build();
        var v = new VariantArray.Builder();
        foreach (long i in ids)
        {
            if (i % 4 == 0)
            {
                v.AppendNull();
                continue;
            }
            var (metadata, value) = VariantJsonReader.Parse($$$"""{"n":{{{i * 10}}},"o":{"x":{{{i}}}.5},"s":"s{{{i}}}"}""");
            v.Append(new VariantReader(metadata, value).ToVariantValue());
        }
        return new RecordBatch(Documents(column), [id, v.Build(allocator: null)], ids.Length);
    }

    private static async Task<(DeltaTable Table, List<PostCommitMaintenanceFailure> Failures)> CreateDocumentsAsync(
        LocalTableFileSystem fs, bool shredded, string column = "v")
    {
        var failures = new List<PostCommitMaintenanceFailure>();
        var configuration = UniForm(Delta.IcebergCompat.EnableV3Key);
        var options = new DeltaTableOptions
        {
            UniversalFormatConverters =
                [new IcebergUniversalFormatConverter(new StorageResolver().Register(fs), fs.Location.ToString())],
            OnPostCommitMaintenanceFailure = failures.Add,
            CheckpointInterval = 0,
        };
        if (shredded)
        {
            configuration["delta.enableVariantShredding"] = "true";
            options = options with { ParquetWriteOptions = ParquetWriteOptions.Default with { ShredVariants = ShredOptions.Default } };
        }
        return (await DeltaTable.CreateAsync(fs, Documents(column), options, configuration: configuration), failures);
    }

    public static TheoryData<string, bool> ReadersByShredding()
    {
        var data = new TheoryData<string, bool>();
        foreach (string reader in ReaderNames)
        {
            data.Add(reader, false);
            data.Add(reader, true);
        }

        return data;
    }

    /// <summary>
    /// #1269: a variant column, as Delta writes it unshredded and shredded, reads as a variant, and a filter on one of
    /// its paths keeps the rows it should, whatever the reader prunes by the converted bounds. pyiceberg 0.12 has no
    /// variant type and refuses the table's metadata; when it no longer does, it can take the readers' path here.
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(ReadersByShredding))]
    public async Task AVariantColumn_ReadsAsTheDeltaTable(string readerName, bool shredded)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateDocumentsAsync(_fs, shredded);
        await using (table)
        {
            await table.WriteAsync([Docs(13, 14, 16)]);
            await table.WriteAsync([Docs(101, 102, 104)]);
            if (reader == IcebergReader.PyIcebergReader)
            {
                string metadata = await MetadataLocationAsync(table, failures);
                var refused = Assert.ThrowsAny<Exception>(() => reader.Scan(metadata, rowLineage: false));
                Assert.Contains("Unsupported field type: 'variant'", refused.Message);
                return;
            }

            await AssertReadsAsDeltaAsync(reader, table, failures);
            if (reader.Filters)
            {
                await AssertReadsAsDeltaAsync(reader, table, failures, new ReaderFilter(
                    "try_variant_get(v, '$.n', 'int') > 135", r => N(r) > 135,
                    new Dictionary<string, string> { ["duckdb"] = "TRY_CAST(v.n AS INTEGER) > 135" }));
            }
        }
    }

    /// <summary>A variant column whose name needs quoting in SQL reads as any other (#1279 review).</summary>
    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task AVariantColumnWhoseNameNeedsQuoting_ReadsAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        Skip.If(reader == IcebergReader.PyIcebergReader, "pyiceberg 0.12 has no variant type");
        reader.Require();

        const string column = "a.b`c\"d";
        var (table, failures) = await CreateDocumentsAsync(_fs, shredded: false, column);
        await using (table)
        {
            await table.WriteAsync([DocsIn(column, 13, 14, 16)]);
            await AssertReadsAsDeltaAsync(reader, table, failures);
        }
    }

    private static int? N(IReadOnlyDictionary<string, JsonElement> row)
    {
        if (row["v"].ValueKind != JsonValueKind.String)
            return null;
        using var doc = JsonDocument.Parse(row["v"].GetString()!);
        return doc.RootElement.GetProperty("n").GetInt32();
    }

    /// <summary>#1269: Iceberg Java prunes a shredded table's files by the bounds converted from Delta's statistics
    /// (<see cref="IcebergSpark.VariantPlan"/>, which needs the table where a Hadoop catalog has it). A theory of one case,
    /// since the nightly selects the Spark cases by their argument.</summary>
    [SkippableTheory]
    [InlineData("spark")]
    public async Task IcebergJava_PrunesByAVariantsConvertedBounds(string readerName)
    {
        IcebergReader.Named(readerName).Require();
        string directory = Path.Combine(_root, "db", "docs");
        Directory.CreateDirectory(directory);
        var (table, failures) = await CreateDocumentsAsync(new LocalTableFileSystem(directory), shredded: true);
        await using (table)
        {
            await table.WriteAsync([Docs(13, 14, 16)]);
            await table.WriteAsync([Docs(101, 102, 104)]);
            Assert.Empty(failures.Select(f => f.Exception.ToString()));

            (string Path, string Type, string Op, object Value, int Kept)[] filters =
            [
                ("$.n", "int", "=", 130, 1),
                ("$.n", "int", ">", 100, 2),
                ("$.n", "int", ">", 140, 1),
                ("$.n", "long", ">", 1020L, 0),
                ("$.s", "string", "<", "s11", 1),
                ("$.s", "string", ">", "s2", 0),
            ];
            var result = IcebergSpark.VariantPlan(_root, "docs", "v", [],
                filters.Select(f => (f.Path, f.Type, f.Op, f.Value)).ToList());
            var plans = result.GetProperty("plans").EnumerateArray().ToList();
            Assert.Equal(filters.Select(f => f.Kept), plans.Select(p => p.GetProperty("files").GetArrayLength()));
            Assert.Equal(filters.Select(f => f.Kept > 0), plans.Select(p => p.GetProperty("matching").GetInt64() > 0));
        }
    }

    private static decimal? Amount(IReadOnlyDictionary<string, JsonElement> row) =>
        row["amount"].ValueKind == JsonValueKind.String
            ? decimal.Parse(row["amount"].GetString()!, NumberStyles.Number, CultureInfo.InvariantCulture)
            : null;

    [SkippableTheory]
    [MemberData(nameof(FilteringReaders))]
    public async Task TheMetrics_PruneSoundly(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows([1, 2, 3, 5])]);
            await table.WriteAsync([Rows([100, 101, 103])]);

            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("id > 50", r => r["id"].GetInt64() > 50));
            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("name = 'name-3'", r => Text(r["name"]) == "name-3"));
            await AssertReadsAsDeltaAsync(reader, table, failures,
                new ReaderFilter("score < 0", r => r["score"].ValueKind == JsonValueKind.Number && r["score"].GetDouble() < 0));

            // The largest instant of the second file, to the microsecond. Delta's statistics keep milliseconds, so a
            // maximum written as they hold it would be below this, and a reader would prune the row away.
            var max = Instant(103);
            long maxMicros = (max.ToUnixTimeMilliseconds() * 10_000 + max.Ticks % 10_000) / 10;
            string iso = max.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
            await AssertReadsAsDeltaAsync(reader, table, failures, new ReaderFilter(
                $"ts >= '{iso}+00:00'",
                r => r["ts"].ValueKind == JsonValueKind.Number && r["ts"].GetInt64() >= maxMicros,
                new Dictionary<string, string>
                {
                    ["duckdb"] = $"ts >= TIMESTAMPTZ '{iso.Replace('T', ' ')}+00'",
                    ["spark"] = $"ts >= TIMESTAMP '{iso.Replace('T', ' ')}'", // the driver's session zone is UTC
                }));

            if (reader == IcebergReader.PyIcebergReader)
            {
                string metadata = await MetadataLocationAsync(table, failures);
                Assert.Equal(2, Tasks(PyIceberg.Plan(metadata)));
                Assert.Equal(1, Tasks(PyIceberg.Plan(metadata, "id > 50")));          // the id bounds (BIGINT) prune
                Assert.Equal(1, Tasks(PyIceberg.Plan(metadata, "name = 'name-3'")));  // and the string bounds
                Assert.Equal(1, Tasks(PyIceberg.Plan(metadata, $"ts >= '{iso}+00:00'")));
            }
        }
    }

    // ── Schema shapes ──

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task ARenamedColumn_InFilesWithoutFieldIds_ReadsThroughTheNameMapping(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Rows([1, 2, 3, 4])]);
            await table.RenameColumnAsync("name", "label");
            string metadata = await MetadataLocationAsync(table, failures);
            var expected = await DeltaScan.RowsAsync(table);

            // A rename keeps the field id: the files with ids read under the new name.
            AssertSameRows(reader, expected, reader.Scan(metadata, rowLineage: false));

            // Without ids, a reader can only find the columns through schema.name-mapping.default, which maps each
            // field from its physical name (Delta's files name columns physically).
            Assert.True(await ParquetFieldIds.StripAsync(_root) > 0);
            metadata = await RestateFileSizesAsync();
            var mapped = reader.Scan(metadata, rowLineage: false);
            Assert.Equal(expected.Schema, mapped.Schema);
            AssertSameRows(reader, expected, mapped);
        }
    }

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task NestedColumns_ReadAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var pointType = new StructType([
            new Field("x", DoubleType.Default, true),
            new Field("inner", new StructType([new Field("ts", Utc, true), new Field("n", Int32Type.Default, true)]), true)]);
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("tags", new ListType(new Field("element", StringType.Default, true)), true))
            .Field(new Field("attrs", new MapType(
                new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true)), true))
            .Field(new Field("point", pointType, true))
            .Build();

        var tags = new ListArray.Builder(StringType.Default);
        var tagValues = (StringArray.Builder)tags.ValueBuilder;
        tags.Append(); tagValues.Append("a"); tagValues.AppendNull();
        tags.AppendNull();
        tags.Append();

        var attrs = new MapArray.Builder(new MapType(StringType.Default, Int64Type.Default));
        attrs.Append();
        ((StringArray.Builder)attrs.KeyBuilder).Append("k");
        ((Int64Array.Builder)attrs.ValueBuilder).Append(9);
        ((StringArray.Builder)attrs.KeyBuilder).Append("j");
        ((Int64Array.Builder)attrs.ValueBuilder).AppendNull();
        attrs.AppendNull();
        attrs.Append();

        var innerType = (StructType)pointType.Fields[1].DataType;
        var inner = new StructArray(innerType, 3,
            [new TimestampArray.Builder(Utc).Append(Instant(1)).AppendNull().AppendNull().Build(),
             new Int32Array.Builder().Append(7).Append(8).AppendNull().Build()],
            ArrowBuffer.Empty, nullCount: 0);
        var point = new StructArray(pointType, 3,
            [new DoubleArray.Builder().Append(1.5).AppendNull().Append(3).Build(), inner],
            new ArrowBuffer.BitmapBuilder().Append(true).Append(true).Append(false).Build(), nullCount: 1);

        var (table, failures) = await CreateAsync(schema: schema);
        await using (table)
        {
            await table.WriteAsync([new RecordBatch(schema,
                [new Int64Array.Builder().Append(1).Append(2).Append(3).Build(), tags.Build(), attrs.Build(), point], 3)]);
            await AssertReadsAsDeltaAsync(reader, table, failures);
        }
    }

    // ── Catching up, REPLACE, versions ──

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task AConversionThatMissedCommits_ReadsAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var options = new DeltaTableOptions { AllowWritesWithoutUniversalFormatConversion = true, CheckpointInterval = 0 };
        await using (var unconverted = await DeltaTable.CreateAsync(_fs, Events, options, configuration: UniForm()))
        {
            await unconverted.WriteAsync([Rows([1, 2])]);
            await unconverted.DeleteAsync(b => IdIn(b, 1));
        }

        var failures = new List<PostCommitMaintenanceFailure>();
        await using var table = await DeltaTable.OpenAsync(_fs, Options(failures));
        await table.WriteAsync([Rows([3, 4])]);
        await AssertReadsAsDeltaAsync(reader, table, failures);
    }

    /// <summary>
    /// #1129: commits converted in one catch-up, each its own Iceberg snapshot (an append, a delete, an overwrite, a
    /// replace, and a schema change between them). Each snapshot reads as the Delta table did at its version: Spark
    /// reads it by time travel (<c>versionAsOf</c>); the others, which take a metadata file, through a copy of the
    /// metadata that makes it current.
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task ACatchUp_EverySnapshotReadsAsItsDeltaVersion(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync(partitionColumns: ["part"]);
        await using (table)
            await table.WriteAsync([Rows([1, 2, 3, 4], id => id % 2 == 0 ? "a" : "b")]);              // v1

        // Written while the conversion is not running.
        var unconverted = new DeltaTableOptions { AllowWritesWithoutUniversalFormatConversion = true, CheckpointInterval = 0 };
        await using (var missed = await DeltaTable.OpenAsync(_fs, unconverted))
        {
            await missed.WriteAsync([Rows([5, 6], _ => "c")]);                                         // v2: append
            await missed.DeleteAsync(EngineeredWood.Expressions.Expressions.Equal(
                "part", EngineeredWood.Expressions.LiteralValue.Of("c")));                             // v3: delete
            await missed.DeleteAsync(b => IdIn(b, 2));                                                 // v4: overwrite
            await missed.WriteAsync([Rows([7], _ => "a")]);                                            // v5: append
            await missed.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });          // v6: replace
            await missed.AddColumnAsync(new Field("extra", Int64Type.Default, true));                  // v7: none
        }

        failures.Clear();
        await using var reopened = await DeltaTable.OpenAsync(_fs, Options(failures));
        await reopened.WriteAsync([Rows([8], _ => "b")]);                                              // v8: append

        string current = await MetadataLocationAsync(reopened, failures);
        var metadata = (await new Ice.FileSystemTables(_resolver).LoadTableAsync(_location)).Metadata;
        Assert.Equal(new[] { "append", "append", "delete", "overwrite", "append", "replace", "append" },
            metadata.Snapshots.Select(s => s.Summary["operation"]));
        Directory.CreateDirectory(Path.Combine(_root, "as-of"));
        foreach (var snapshot in metadata.Snapshots)
        {
            var asOf = Ice.SnapshotRefs.SyncMainBranch(metadata with
            {
                CurrentSnapshotId = snapshot.SnapshotId,
                CurrentSchemaId = snapshot.SchemaId!.Value,
            });
            string name = $"as-of/{snapshot.SequenceNumber}.metadata.json";
            File.WriteAllText(Path.Combine(_root, name), Ice.Serialization.IcebergJsonSerializer.Serialize(asOf));
            string location = StorageLocation.Parse(_location).Combine(name).ToString();

            var expected = await DeltaScan.RowsAtVersionAsync(reopened, snapshot.SequenceNumber);
            var actual = reader.Name == "spark"
                ? ScanRows.From(IcebergSpark.ScanPath(current, snapshotId: snapshot.SnapshotId))
                : reader.Scan(location, rowLineage: false);
            Assert.Equal(expected.Schema, actual.Schema);
            AssertSameRows(reader, expected, actual);
        }
    }

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task AReplacedTable_ReadsAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync();
        await using (table)
            await table.WriteAsync([Rows([1, 2, 3])]);

        await using var replaced = await DeltaTable.CreateOrReplaceAsync(
            _fs, Events, [Rows([7, 8])], Options(failures), partitionColumns: ["part"], configuration: UniForm());
        await AssertReadsAsDeltaAsync(reader, replaced, failures);
    }

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task AnIcebergCompatV1Table_ReadsAsTheDeltaTable(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync(configuration: UniForm(Delta.IcebergCompat.EnableV1Key));
        await using (table)
        {
            await table.WriteAsync([Rows([1, 2, 3, 4])]);
            await table.WriteAsync([Rows([5])]);
            await AssertReadsAsDeltaAsync(reader, table, failures);
        }
    }

    // ── The delta-spark corpus (#1131) ──

    /// <summary>
    /// Every reader with every table of the delta-spark corpora (<see cref="Corpus.DeltaSparkCorpus"/>) but
    /// <c>types</c>: its NaN and binary values have no form in the readers' row transport (JSON, shared with the
    /// Iceberg suite). <c>Corpus/DeltaSparkCorpusRowsTests</c> reads that table's every value through EW's reader.
    /// </summary>
    public static TheoryData<string, string, string> ReadersByCorpusTable()
    {
        var data = new TheoryData<string, string, string>();
        foreach (string reader in ReaderNames)
        {
            foreach (var row in Corpus.DeltaSparkCorpus.ConvertedTables())
            {
                if ((string)row[1] != "types")
                    data.Add(reader, (string)row[0], (string)row[1]);
            }
        }

        return data;
    }

    /// <summary>
    /// The tables delta-spark wrote, converted by EW, read as EW reads the Delta table: data files Spark wrote (its
    /// types, nested ids, partition values and statistics), and in 4.4.1 its row tracking and deletion vectors.
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(ReadersByCorpusTable))]
    public async Task ADeltaSparkTable_ConvertedByEw_ReadsAsTheDeltaTable(string readerName, string version, string tableName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        await Corpus.DeltaSparkCorpus.For(version).ConvertWithEwAsync(tableName, _root);
        await using var table = await DeltaTable.OpenAsync(_fs, new DeltaTableOptions());
        if (Delta.IcebergCompat.GetVersion(table.CurrentSnapshot.Metadata.Configuration) == Delta.IcebergCompatVersion.V3)
            await AssertReadsAsDeltaV3Async(reader, table, []);
        else
            await AssertReadsAsDeltaAsync(reader, table, []);
    }

    // ── Helpers ──

    /// <summary>
    /// Commits each data file again with the size it has now, after a test rewrote it in place: Spark (Iceberg Java)
    /// reads a file's footer at the size its manifest records, so a stale size fails the read ("Failed to fetch
    /// file"), where the other readers take the size from the file. Returns the new metadata file.
    /// </summary>
    // ── IcebergCompatV3 (#1130) ──

    /// <summary>
    /// A V3 table's deletion vectors (copied into Puffin) and row lineage, read after every commit: the reader's rows
    /// are the Delta table's, and where it reads row lineage, each row's <c>_row_id</c> and
    /// <c>_last_updated_sequence_number</c> are its Delta row id and row commit version.
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task AnIcebergCompatV3Table_ReadsWithDeletionVectorsAndDeltasRowTracking(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        var (table, failures) = await CreateAsync(
            configuration: UniForm(Delta.IcebergCompat.EnableV3Key), enableDeletionVectors: true);
        await using (table)
        {
            await table.WriteAsync([Rows(Enumerable.Range(1, 12).Select(i => (long)i))]);       // append
            await AssertReadsAsDeltaV3Async(reader, table, failures);
            await table.WriteAsync([Rows([20, 21, 22, 23])]);                                     // append
            await AssertReadsAsDeltaV3Async(reader, table, failures);
            await table.DeleteAsync(b => IdIn(b, 2, 21), RowDeleteMode.DeletionVector);           // DV delete
            await AssertReadsAsDeltaV3Async(reader, table, failures);
            await table.DeleteAsync(b => IdIn(b, 3), RowDeleteMode.DeletionVector);               // the DV grows
            await AssertReadsAsDeltaV3Async(reader, table, failures);
            await table.UpdateAsync(b => IdIn(b, 22), b => b, mode: RowDeleteMode.DeletionVector); // DV update
            await AssertReadsAsDeltaV3Async(reader, table, failures);
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });     // optimize
            await AssertReadsAsDeltaV3Async(reader, table, failures);
        }
    }

    private async Task AssertReadsAsDeltaV3Async(
        IcebergReader reader, DeltaTable table, List<PostCommitMaintenanceFailure> failures)
    {
        string metadata = await MetadataLocationAsync(table, failures);
        var expected = await DeltaScan.RowsAsync(table);
        var actual = reader.Scan(metadata, rowLineage: true);
        Assert.Equal(expected.Schema, actual.Schema.Where(c => !c.StartsWith("_", StringComparison.Ordinal)));
        var want = expected.Canonical();
        var got = actual.Canonical(expected.Columns);
        Assert.True(want.Count == got.Count, $"{reader}: {got.Count} rows, Delta {want.Count}");
        for (int i = 0; i < want.Count; i++)
            Assert.True(want[i] == got[i], $"{reader} row {i}:{Environment.NewLine}  Delta:  {want[i]}{Environment.NewLine}  reader: {got[i]}");
        if (!reader.ReadsRowLineage)
            return;

        var lineage = new Dictionary<long, (long, long)>();
        await foreach (var batch in table.ReadAsync(new DeltaReadOptions { Metadata = DeltaRowMetadata.RowTracking }))
        {
            var ids = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
            var rowIds = (Int64Array)batch.Column(batch.Schema.GetFieldIndex(
                DeltaMetadataColumns.DefaultPrefix + DeltaMetadataColumns.RowIdSuffix));
            var versions = (Int64Array)batch.Column(batch.Schema.GetFieldIndex(
                DeltaMetadataColumns.DefaultPrefix + DeltaMetadataColumns.RowCommitVersionSuffix));
            for (int i = 0; i < batch.Length; i++)
                lineage.Add(ids.GetValue(i)!.Value, (rowIds.GetValue(i)!.Value, versions.GetValue(i)!.Value));
        }
        var read = actual.Rows.ToDictionary(
            r => r["id"].GetInt64(),
            r => (r["_row_id"].GetInt64(), r["_last_updated_sequence_number"].GetInt64()));
        Assert.Equal(lineage.OrderBy(e => e.Key), read.OrderBy(e => e.Key));
    }

    private async Task<string> RestateFileSizesAsync()
    {
        var tables = new Ice.FileSystemTables(_resolver);
        var metadata = (await tables.LoadTableAsync(_location)).Metadata;
        var plan = await new Ice.Expressions.TableScan(metadata, _resolver).PlanFilesAsync();
        var overwrite = new Ice.OverwriteFiles(_resolver);
        foreach (var file in plan.Tasks.Select(t => t.File))
        {
            overwrite.DeleteFile(file);
            overwrite.AddFile(file with { FileSizeInBytes = new FileInfo(new Uri(file.FilePath).LocalPath).Length });
        }

        var table = await tables.CommitWithRetryAsync(_location, (current, ct) => overwrite.ApplyAsync(current, ct));
        return table.MetadataLocation!;
    }

    private static int Tasks(JsonElement plan) => plan.GetProperty("tasks").GetArrayLength();

    private static string? Text(JsonElement value) => value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    private static BooleanArray IdIn(RecordBatch batch, params long[] ids)
    {
        var array = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
        var result = new BooleanArray.Builder();
        for (int i = 0; i < array.Length; i++)
            result.Append(ids.Contains(array.GetValue(i)!.Value));
        return result.Build();
    }
}
