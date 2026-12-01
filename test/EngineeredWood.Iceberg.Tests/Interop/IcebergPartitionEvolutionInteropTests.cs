// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Corpus;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>Writing under evolved partition specs (#1067): EW rebuilds each Spark corpus table whose spec evolved and
/// writes the corpus table's rows into it, and other engines read them back.</para>
/// <list type="number">
///   <item>EW reads the corpus table's current rows (deletes applied) with its own reader, grouped by the spec each
///   data file was written under.</item>
///   <item>It creates a table with Spark's final schema and Spark's first spec, at the format version Spark created
///   the table with, then replays Spark's spec history through <see cref="PartitionSpecUpdate"/>
///   (<see cref="SparkPartitionEvolutionReplayTests"/>), appending each spec's rows through <see cref="IcebergTable"/>
///   while that spec is the default.</item>
///   <item>Spark reads exactly the rows it read from its own table (its capture in <c>expected/</c>); pyiceberg, DuckDB
///   and iceberg-go read the same ids and agree with each other column by column.</item>
/// </list>
/// <para>The corpus tables themselves are not copied: every location in them, manifests included, is absolute under
/// the corpus's neutral warehouse, so another engine could only read a copy whose manifests were all rewritten.</para>
/// </summary>
public sealed class IcebergPartitionEvolutionInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ewpe_" + Guid.NewGuid().ToString("N").Substring(0, 8));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;
    private static readonly TableIdentifier Target = new(Namespace.Of("db"), "target");

    /// <summary>Every evolved table EW can write: t_javatypes has an identity partition on a <c>fixed</c> column,
    /// whose values EW refuses to write (apache/iceberg#17501; see known-issues, and #1081 for the review).</summary>
    public static TheoryData<string> WritableTables() =>
        [.. SparkPartitionEvolutionReplayTests.Histories.Keys.Where(t => t != "t_javatypes")];

    public static TheoryData<string, string> ReadersByTable()
    {
        var data = new TheoryData<string, string>();
        foreach (var table in SparkPartitionEvolutionReplayTests.Histories.Keys.Where(t => t != "t_javatypes"))
        {
            foreach (var reader in new[] { "pyiceberg", "duckdb", "iceberg-go" })
            {
                if (!(reader == "iceberg-go" && table == "t_truncate"))
                    data.Add(reader, table);
            }
        }
        return data;
    }

    /// <summary>
    /// iceberg-go v0.8.0-rc0 cannot open a data file under a partition directory whose name holds an escaped
    /// character: EW, as Iceberg Java does, escapes a partition value in the path (a truncated binary's base64 <c>=</c>
    /// is <c>%3D</c>), and iceberg-go decodes the <c>%3D</c> of the file's URI and looks for a directory that does not
    /// exist. Spark's own t_truncate lays its files out the same way. This pins the failure.
    /// </summary>
    [SkippableFact]
    public async Task IcebergGo_CannotOpenAFileUnderAnEscapedPartitionPath_KnownBug()
    {
        IcebergGo.Require();
        var (location, _) = await BuildAsync(_warehouse, "t_truncate");
        var ex = Assert.ThrowsAny<Exception>(() => IcebergReader.IcebergGoReader.Scan(location, rowLineage: false));
        Assert.Contains("bin_t=", ex.Message);
        Assert.True(Directory.EnumerateDirectories(_warehouse, "bin_t=*%3D", SearchOption.AllDirectories).Any());
    }

    /// <summary>
    /// Builds <c>db.target</c> under <paramref name="warehouse"/> from <paramref name="table"/> as described above;
    /// returns its metadata location and how many rows it holds.
    /// </summary>
    internal static async Task<(string Location, int Rows)> BuildAsync(string warehouse, string table)
    {
        var spark = Corpus.Metadata(table);
        var created = IcebergJsonSerializer.Deserialize<TableMetadata>(File.ReadAllText(
            Path.Combine(Corpus.WarehouseDirectory, "db", table, "metadata", "v1.metadata.json")));

        // The corpus table's rows, as EW reads them, by the spec their file was written under.
        var plan = await new TableScan(spark, Corpus.Resolver).PlanFilesAsync();
        var reader = new IcebergTableReader(spark, Corpus.Resolver);
        var bySpec = new Dictionary<int, List<RecordBatch>>();
        int rows = 0;
        foreach (var task in plan.Tasks)
        {
            await foreach (var batch in reader.ReadAsync(task, plan.Schema))
            {
                if (!bySpec.TryGetValue(task.SpecId, out var list))
                    bySpec[task.SpecId] = list = [];
                list.Add(batch);
                rows += batch.Length;
            }
        }

        Directory.CreateDirectory(warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(warehouse));
        await catalog.CreateNamespaceAsync(Target.Namespace);
        var schema = spark.Schemas.Single(s => s.SchemaId == spark.CurrentSchemaId);
        await catalog.CreateTableAsync(Target, schema with { SchemaId = 0 }, created.PartitionSpecs.Single(),
            properties: TestCatalogs.FormatVersion(created.FormatVersion));
        var icebergTable = new IcebergTable(catalog, Target, catalog.Resolver);

        async Task AppendCurrentSpecAsync()
        {
            var md = (await catalog.LoadTableAsync(Target)).Metadata;
            if (bySpec.TryGetValue(md.DefaultSpecId, out var batches))
            {
                await icebergTable.AppendAsync(batches);
                bySpec.Remove(md.DefaultSpecId);
            }
        }

        await AppendCurrentSpecAsync();
        foreach (var step in SparkPartitionEvolutionReplayTests.Histories[table])
        {
            var current = await catalog.LoadTableAsync(Target);
            await catalog.CommitTableAsync(current, step(current.Metadata));
            await AppendCurrentSpecAsync();
        }

        Assert.Empty(bySpec); // every spec a file was written under became the default spec at some point
        var final = await catalog.LoadTableAsync(Target);
        Assert.Equal(spark.PartitionSpecs.Count, final.Metadata.PartitionSpecs.Count);
        return (final.MetadataLocation!, rows);
    }

    [SkippableTheory]
    [MemberData(nameof(ReadersByTable))]
    public async Task Reader_ReadsRowsEwWroteUnderEachEvolvedSpec(string readerName, string table)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();
        IcebergReader.DuckDb.Require();
        var (location, rows) = await BuildAsync(_warehouse, table);

        var scanned = reader.Scan(location, rowLineage: false);
        var sparkIds = Corpus.Expected(table).GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("id").GetInt64()).OrderBy(x => x);
        Assert.Equal(rows, scanned.Rows.Count);
        Assert.Equal(sparkIds, scanned.Ids);
        if (readerName != "duckdb")
        {
            // Every column but binary ones, which the drivers spell differently.
            var columns = scanned.Columns.Where(c => !scanned.Types[c].Contains("binary")).ToList();
            Assert.Equal(IcebergReader.DuckDb.Scan(location, rowLineage: false).Canonical(columns), scanned.Canonical(columns));
        }
    }

    [SkippableTheory]
    [MemberData(nameof(WritableTables))]
    public async Task Spark_ReadsTheRowsItReadFromItsOwnTable(string table)
    {
        IcebergSpark.Require();
        await BuildAsync(_warehouse, table);

        var predicates = PruningPredicates[table].Concat(ValuePredicates(table)).ToList();
        var after = IcebergSpark.Describe(_warehouse, "ew_evolved", predicates);
        var expected = Corpus.Expected(table).GetProperty("rows").EnumerateArray();
        Assert.Equal(Canonical(expected), Canonical(after.GetProperty("rows").EnumerateArray()));

        // Spark prunes by the partition tuples EW wrote under each spec (and by the files' metrics): a tuple EW got
        // wrong would drop rows the predicate matches.
        var pruned = after.GetProperty("pruned").EnumerateArray().ToList();
        Assert.Equal(predicates.Count, pruned.Count);
        foreach (var p in pruned)
            Assert.True(p.GetProperty("unpruned").GetInt64() == p.GetProperty("pruned").GetInt64(),
                $"{table}: '{p.GetProperty("predicate").GetString()}' read {p.GetProperty("pruned").GetInt64()} rows with pruning, " +
                $"{p.GetProperty("unpruned").GetInt64()} without");
        Assert.Contains(pruned, p => p.GetProperty("unpruned").GetInt64() > 0);
    }

    /// <summary>
    /// Equality predicates on values the table holds, for every source column of every spec's fields: a row's
    /// partition tuple that EW got wrong (by as little as one day) puts its file in another partition, which the
    /// predicate prunes, and the row goes missing. Range predicates alone rarely catch that.
    /// </summary>
    private static IEnumerable<string> ValuePredicates(string table)
    {
        var md = Corpus.Metadata(table);
        var schema = md.Schemas.Single(s => s.SchemaId == md.CurrentSchemaId);
        var sources = md.PartitionSpecs.SelectMany(s => s.Fields).Where(f => f.Transform is not VoidTransform)
            .Select(f => f.SourceId).Distinct()
            .Select(id => schema.Fields.FirstOrDefault(c => c.Id == id)).Where(c => c is not null).Select(c => c!).ToList();
        var rows = Corpus.Expected(table).GetProperty("rows").EnumerateArray().ToList();
        var sample = Enumerable.Range(0, Math.Min(6, rows.Count)).Select(i => rows[i * rows.Count / Math.Min(6, rows.Count)]);
        foreach (var row in sample)
        {
            foreach (var column in sources)
            {
                if (row.TryGetProperty(column.Name, out var value) && value.ValueKind != JsonValueKind.Null
                    && Literal(column.Type, value) is { } literal)
                    yield return $"{column.Name} = {literal}";
            }
        }
    }

    /// <summary>A Spark SQL literal for a value as the driver writes it, or null for a type not covered.</summary>
    private static string? Literal(IcebergType type, JsonElement value) => type switch
    {
        IntegerType or LongType => value.GetRawText(),
        DecimalType d => $"CAST('{value.GetString()}' AS DECIMAL({d.Precision}, {d.Scale}))",
        StringType => $"'{value.GetString()!.Replace("'", "''")}'",
        BinaryType => $"X'{BitConverter.ToString(Convert.FromBase64String(value.GetString()!)).Replace("-", "")}'",
        DateType => $"DATE '{value.GetString()}'",
        TimestampType => $"TIMESTAMP_NTZ '{value.GetString()}'",
        TimestamptzType => $"TIMESTAMP '{value.GetString()}'",
        _ => null,
    };

    // Predicates over each table's partition sources, so Spark prunes by every evolved spec's tuples.
    private static readonly string[] Typed =
    [
        "i = 3", "i < 0", "l > 0", "l < 2000000000", "d > 0", "d < -5000", "s LIKE 'gamma%'", "s = 'alpha7'",
        "bin = X'a3a44f0e'", "dt < DATE '1990-01-01'", "dt >= DATE '2010-06-01'",
        "ts >= TIMESTAMP_NTZ '2000-01-01 00:00:00'", "ts < TIMESTAMP_NTZ '1975-01-01 00:00:00'",
        "tstz < TIMESTAMP '1990-01-01 00:00:00+00:00'", "tstz > TIMESTAMP '2020-06-15 12:00:00+00:00'",
    ];

    private static readonly Dictionary<string, string[]> PruningPredicates = new()
    {
        ["promote"] = ["i = 3", "i > 10", "i < 0"],
        ["spec_evo"] = ["part = 1", "part = 2 AND id > 10", "id = 3", "id >= 20"],
        ["t_bucket"] = Typed,
        ["t_truncate"] = Typed,
        ["t_temporal"] = Typed,
        ["v1"] = ["p = 1", "p = 2 AND id > 5", "id = 3"],
        ["v1_v2"] = ["p = 1", "p IS NULL", "id = 3"],
    };

    [Fact]
    public async Task TJavatypes_IsRefused_ForItsFixedIdentityPartition()
    {
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => BuildAsync(_warehouse, "t_javatypes"));
        Assert.Contains("fixed", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    private static List<string> Canonical(IEnumerable<JsonElement> rows) =>
        [.. rows.Select(r => string.Join(",", r.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal)
            .Select(p => $"{p.Name}={p.Value.GetRawText()}"))).OrderBy(s => s, StringComparer.Ordinal)];
}
