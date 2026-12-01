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

        var after = IcebergSpark.Describe(_warehouse, "ew_evolved");
        var expected = Corpus.Expected(table).GetProperty("rows").EnumerateArray();
        Assert.Equal(Canonical(expected), Canonical(after.GetProperty("rows").EnumerateArray()));
        foreach (var p in after.GetProperty("pruned").EnumerateArray())
            Assert.Equal(p.GetProperty("unpruned").GetInt64(), p.GetProperty("pruned").GetInt64());
    }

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
