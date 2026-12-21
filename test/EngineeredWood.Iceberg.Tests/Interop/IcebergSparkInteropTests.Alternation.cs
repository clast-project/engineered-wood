// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    private static readonly TableIdentifier Alternating = new(Namespace.Of("db"), "alt");

    public static TheoryData<int> AlternationVersions => [2, 3];

    /// <summary>
    /// <para>#955's exit criterion: EW and Spark alternate commits on one table, EW → Spark → EW → Spark, with appends,
    /// overwrites and deletes. EW creates the table (<c>id long, s string, part int</c>, identity-partitioned by
    /// <c>part</c>); the v3 table deletes merge-on-read, so Spark's DELETEs write deletion vectors that EW's overwrite
    /// then removes with their files, and the v2 table copies on write.</para>
    /// <list type="number">
    ///   <item>EW appends ids 0-29.</item>
    ///   <item>Spark inserts 100-109, overwrites <c>part = 0</c> (<c>writeTo(...).overwrite</c>) and deletes
    ///   <c>id = 4</c>.</item>
    ///   <item>EW appends 300-308, overwrites <c>part = 1</c> and deletes <c>part = 2 AND 100 &lt;= id &lt; 110</c> (the
    ///   whole of a file Spark wrote).</item>
    ///   <item>Spark inserts 500-505, overwrites <c>part = 2</c> and deletes <c>id = 300</c>.</item>
    /// </list>
    /// <para>After every step, Spark and EW's reader both read exactly the rows the test expects, and in v3 the same
    /// <c>_row_id</c> and <c>_last_updated_sequence_number</c> for each. Every row that survives a step keeps both;
    /// the rows a step adds take row ids no other row has, from the <c>next-row-id</c> before it, and a sequence
    /// number the step committed. The lineage validator runs on every commit, Spark's as well as EW's (EW's through
    /// the validating catalog, Spark's from the metadata files it wrote), and Spark prunes as it scans.</para>
    /// </summary>
    [SkippableTheory]
    [MemberData(nameof(AlternationVersions))]
    public async Task EwAndSpark_AlternateCommits(int formatVersion)
    {
        IcebergSpark.Require();
        bool v3 = formatVersion == 3;
        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Alternating.Namespace);
        var properties = TestCatalogs.FormatVersion(formatVersion).ToDictionary(kv => kv.Key, kv => kv.Value);
        if (v3)
        {
            properties["write.delete.mode"] = "merge-on-read";
            properties["write.update.mode"] = "merge-on-read";
            properties["write.merge.mode"] = "merge-on-read";
        }

        await catalog.CreateTableAsync(Alternating,
            new Schema(0,
            [
                new NestedField(1, "id", IcebergType.Long, true),
                new NestedField(2, "s", IcebergType.String, false),
                new NestedField(3, "part", IcebergType.Int, false),
            ]),
            new PartitionSpec(0, [new PartitionField(3, 1000, "part", Transform.Identity)]),
            properties: properties);
        var table = new IcebergTable(catalog, Alternating, catalog.Resolver);

        // The rows the table must hold: id -> s. A row's part is always id % 3.
        var expected = new SortedDictionary<long, string>();
        var state = new AlternationState(catalog, Alternating, _warehouse, v3);
        await state.StartStepAsync();

        // 1. EW appends.
        await table.AppendAsync([EwRows(Enumerable.Range(0, 30))]);
        Add(expected, "ew", Enumerable.Range(0, 30));
        await state.EndEwStepAsync(expected, "EW append");

        // 2. Spark inserts, overwrites a partition, and deletes a row.
        await state.StartStepAsync();
        var spark = IcebergSpark.Steps(_warehouse, Alternating.Name, v3,
        [
            new { kind = "insert", rows = SparkRows(100, 110, 1) },
            new { kind = "overwrite", filter = "part = 0", rows = SparkRows(201, 210, 3) },
            new { kind = "delete", where = "id = 4" },
        ]);
        Add(expected, "spark", Enumerable.Range(100, 10));
        RemoveWhere(expected, id => id % 3 == 0);
        Add(expected, "spark", [201, 204, 207]);
        expected.Remove(4);
        await state.EndSparkStepAsync(expected, spark, "Spark insert, overwrite, delete");
        // v3 deletes merge-on-read: id 4 is gone by a DV. v2 copies on write.
        Assert.Equal(v3 ? 1 : 0, DeleteFiles(spark));

        // 3. EW appends, overwrites a partition (with, in v3, the DV Spark wrote in it), and deletes one of Spark's files.
        await state.StartStepAsync();
        await table.AppendAsync([EwRows(Enumerable.Range(300, 9))]);
        await table.OverwriteAsync(IcebergExpressions.Equal("part", 1), [EwRows([400, 403, 406])], IsolationLevel.Serializable);
        await table.DeleteAsync(IcebergExpressions.And(IcebergExpressions.Equal("part", 2),
            IcebergExpressions.And(IcebergExpressions.GreaterThanOrEqual("id", 100L), IcebergExpressions.LessThan("id", 110L))));
        Add(expected, "ew", Enumerable.Range(300, 9));
        RemoveWhere(expected, id => id % 3 == 1);
        Add(expected, "ew", [400, 403, 406]);
        RemoveWhere(expected, id => id % 3 == 2 && id is >= 100 and < 110);
        var afterEw = await state.EndEwStepAsync(expected, "EW append, overwrite, delete");
        // EW's overwrite of part 1 took Spark's DV with the file it applied to.
        Assert.Equal(0, DeleteFiles(afterEw));

        // 4. Spark again, on top of EW's commits.
        await state.StartStepAsync();
        spark = IcebergSpark.Steps(_warehouse, Alternating.Name, v3,
        [
            new { kind = "insert", rows = SparkRows(500, 506, 1) },
            new { kind = "overwrite", filter = "part = 2", rows = SparkRows(602, 611, 3) },
            new { kind = "delete", where = "id = 300" },
        ]);
        Add(expected, "spark", Enumerable.Range(500, 6));
        RemoveWhere(expected, id => id % 3 == 2);
        Add(expected, "spark", [602, 605, 608]);
        expected.Remove(300);
        await state.EndSparkStepAsync(expected, spark, "Spark insert, overwrite, delete again");
        Assert.Equal(v3 ? 1 : 0, DeleteFiles(spark));

        // Every step left rows of both writers behind it.
        Assert.Contains(expected.Values, s => s.StartsWith("ew", StringComparison.Ordinal));
        Assert.Contains(expected.Values, s => s.StartsWith("spark", StringComparison.Ordinal));

        // Each snapshot names the library that wrote it (#1260), and Spark's commits keep EW's snapshots as EW wrote
        // them. Only Spark's name an engine: the test's host sets none.
        var snapshots = (await catalog.LoadTableAsync(Alternating)).Metadata.Snapshots;
        var ews = snapshots.Where(s => s.Summary[IcebergEnvironment.IcebergVersionKey] == IcebergEnvironment.IcebergVersion).ToList();
        var sparks = snapshots.Except(ews).ToList();
        Assert.Same(snapshots[0], ews[0]);
        Assert.NotEmpty(sparks);
        Assert.All(ews, s => Assert.False(s.Summary.ContainsKey(IcebergEnvironment.EngineNameKey)));
        Assert.All(sparks, s =>
        {
            Assert.StartsWith("Apache Iceberg ", s.Summary[IcebergEnvironment.IcebergVersionKey], StringComparison.Ordinal);
            Assert.Equal("spark", s.Summary[IcebergEnvironment.EngineNameKey]);
        });

        static int DeleteFiles(JsonElement description) =>
            Items(description, "files").Count(f => f.GetProperty("content").GetInt32() != 0);

        static void Add(SortedDictionary<long, string> rows, string writer, IEnumerable<int> ids)
        {
            foreach (var id in ids)
                rows.Add(id, writer + id.ToString(CultureInfo.InvariantCulture));
        }

        static void RemoveWhere(SortedDictionary<long, string> rows, Func<long, bool> predicate)
        {
            foreach (var id in rows.Keys.Where(predicate).ToList())
                rows.Remove(id);
        }

        // Spark's query for ids [start, end) by step, its columns named as the table's (writeTo resolves by name).
        static string SparkRows(int start, int end, int step) =>
            $"SELECT id, concat('spark', id) AS s, CAST(id % 3 AS INT) AS part FROM range({start}, {end}, {step})";
    }

    private static RecordBatch EwRows(IEnumerable<int> ids)
    {
        var id = new Int64Array.Builder();
        var s = new StringArray.Builder();
        var part = new Int32Array.Builder();
        int count = 0;
        foreach (var k in ids)
        {
            id.Append(k);
            s.Append("ew" + k.ToString(CultureInfo.InvariantCulture));
            part.Append(k % 3);
            count++;
        }

        var schema = new Apache.Arrow.Schema(
        [
            new Field("id", Apache.Arrow.Types.Int64Type.Default, false),
            new Field("s", Apache.Arrow.Types.StringType.Default, true),
            new Field("part", Apache.Arrow.Types.Int32Type.Default, true),
        ], null);
        return new RecordBatch(schema, [id.Build(), s.Build(), part.Build()], count);
    }

    /// <summary>What an alternation has seen so far: each row's lineage after the last step, the table as it stood
    /// before the current one, and the metadata versions the lineage validator has checked.</summary>
    private sealed class AlternationState(ValidatingFileSystemCatalog catalog, TableIdentifier identifier, string warehouse, bool v3)
    {
        private static readonly Regex MetadataFile = new(@"^v(\d+)\.metadata\.json$");

        private Dictionary<long, (long RowId, long Sequence)> _lineage = [];
        private TableMetadata _before = null!;
        private int _validatedVersion;

        public async Task StartStepAsync()
        {
            _before = (await catalog.LoadTableAsync(identifier)).Metadata;
            _validatedVersion = Math.Max(_validatedVersion, Versions().Max());
        }

        /// <summary>After EW's step: EW's reader reads the expected rows, and Spark reads what EW does. The rows
        /// <paramref name="updated"/> names keep their row ids and take a sequence number of this step.</summary>
        public async Task<JsonElement> EndEwStepAsync(
            SortedDictionary<long, string> expected, string step, IReadOnlyCollection<long>? updated = null)
        {
            var spark = IcebergSpark.Read(warehouse, identifier.Name, v3);
            await EndStepAsync(expected, spark, step, updated);
            return spark;
        }

        /// <summary>After Spark's step: every metadata file it wrote passes the lineage validator, and EW's reader
        /// reads what Spark does.</summary>
        public async Task EndSparkStepAsync(
            SortedDictionary<long, string> expected, JsonElement spark, string step, IReadOnlyCollection<long>? updated = null)
        {
            int latest = Versions().Max();
            Assert.True(latest > _validatedVersion, $"{step}: Spark committed nothing");
            var previous = ReadVersion(_validatedVersion);
            for (int version = _validatedVersion + 1; version <= latest; version++)
            {
                var next = ReadVersion(version);
                await LineageValidator.ValidateAsync(catalog.Resolver, previous, next);
                previous = next;
            }

            await EndStepAsync(expected, spark, step, updated);
        }

        private async Task EndStepAsync(
            SortedDictionary<long, string> expected, JsonElement spark, string step, IReadOnlyCollection<long>? updated)
        {
            var after = (await catalog.LoadTableAsync(identifier)).Metadata;
            Assert.Equal(Path.GetFullPath(MetadataPath(Versions().Max())),
                Path.GetFullPath(spark.GetProperty("metadata_location").GetString()!));

            // Both engines read exactly the expected rows.
            var expectedRows = expected.Select(kv => (kv.Key, kv.Value, (int)(kv.Key % 3))).ToList();
            var sparkRows = Items(spark, "rows")
                .Select(r => (r.GetProperty("id").GetInt64(), r.GetProperty("s").GetString()!, r.GetProperty("part").GetInt32()))
                .OrderBy(r => r.Item1).ToList();
            Assert.True(expectedRows.SequenceEqual(sparkRows), $"{step}: Spark read {string.Join(", ", sparkRows.Select(r => r.Item1))}");
            var ours = await ReadWithEwAsync(after);
            Assert.True(expectedRows.SequenceEqual(ours.Select(r => (r.Id, r.S, r.Part))),
                $"{step}: EW read {string.Join(", ", ours.Select(r => r.Id))}");
            AssertPrunesAsItScans(spark);

            if (!v3)
            {
                Assert.Null(after.NextRowId);
                return;
            }

            // Spark reads EW's lineage, row by row.
            var sparkLineage = Items(spark, "lineage").ToDictionary(r => r.GetProperty("id").GetInt64(),
                r => (RowId: r.GetProperty("_row_id").GetInt64(), Sequence: r.GetProperty("_last_updated_sequence_number").GetInt64()));
            var lineage = ours.ToDictionary(r => r.Id, r => (RowId: r.RowId!.Value, Sequence: r.Sequence!.Value));
            Assert.Equal(lineage.OrderBy(kv => kv.Key), sparkLineage.OrderBy(kv => kv.Key));

            // Row ids are unique; a surviving row keeps its lineage; a new row's comes from this step.
            Assert.Equal(lineage.Count, lineage.Values.Select(l => l.RowId).Distinct().Count());
            foreach (var (id, (rowId, sequence)) in lineage)
            {
                if (_lineage.TryGetValue(id, out var before))
                {
                    if (updated?.Contains(id) == true)
                    {
                        // An updated row keeps its id and takes the step's sequence number.
                        Assert.True(before.RowId == rowId, $"{step}: updated row {id} had row id {before.RowId}, now {rowId}");
                        Assert.True(sequence > _before.LastSequenceNumber && sequence <= after.LastSequenceNumber,
                            $"{step}: updated row {id} has sequence number {sequence}, outside ({_before.LastSequenceNumber}, {after.LastSequenceNumber}]");
                        continue;
                    }
                    Assert.True(before == (rowId, sequence), $"{step}: row {id} had lineage {before}, now ({rowId}, {sequence})");
                    continue;
                }

                Assert.True(rowId >= _before.NextRowId && rowId < after.NextRowId,
                    $"{step}: new row {id} has row id {rowId}, outside [{_before.NextRowId}, {after.NextRowId})");
                Assert.True(sequence > _before.LastSequenceNumber && sequence <= after.LastSequenceNumber,
                    $"{step}: new row {id} has sequence number {sequence}, outside ({_before.LastSequenceNumber}, {after.LastSequenceNumber}]");
            }

            _lineage = lineage;
        }

        private async Task<List<(long Id, string S, int Part, long? RowId, long? Sequence)>> ReadWithEwAsync(TableMetadata metadata)
        {
            var plan = await new TableScan(metadata, catalog.Resolver).PlanFilesAsync();
            var readSchema = v3
                ? new Schema(plan.Schema.SchemaId, [.. plan.Schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber])
                : plan.Schema;
            var rows = new List<(long, string, int, long?, long?)>();
            await foreach (var batch in new IcebergTableReader(metadata, catalog.Resolver).ReadAsync(plan, readSchema))
            {
                using (batch)
                {
                    var id = (Int64Array)batch.Column("id");
                    var s = (StringArray)batch.Column("s");
                    var part = (Int32Array)batch.Column("part");
                    for (int i = 0; i < batch.Length; i++)
                    {
                        rows.Add((id.GetValue(i)!.Value, s.GetString(i), part.GetValue(i)!.Value,
                            v3 ? ((Int64Array)batch.Column(3)).GetValue(i) : null,
                            v3 ? ((Int64Array)batch.Column(4)).GetValue(i) : null));
                    }
                }
            }

            return [.. rows.OrderBy(r => r.Item1)];
        }

        // The Hadoop layout both catalogs write: <warehouse>/<namespace>/<table>/metadata/vN.metadata.json.
        private string MetadataDirectory() => Path.Combine([warehouse, .. identifier.Namespace.Levels, identifier.Name, "metadata"]);

        private string MetadataPath(int version) => Path.Combine(MetadataDirectory(), $"v{version}.metadata.json");

        private IEnumerable<int> Versions() => Directory.EnumerateFiles(MetadataDirectory())
            .Select(f => MetadataFile.Match(Path.GetFileName(f)))
            .Where(m => m.Success)
            .Select(m => int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture));

        private TableMetadata ReadVersion(int version) =>
            IcebergJsonSerializer.Deserialize<TableMetadata>(File.ReadAllText(MetadataPath(version)));
    }
}
