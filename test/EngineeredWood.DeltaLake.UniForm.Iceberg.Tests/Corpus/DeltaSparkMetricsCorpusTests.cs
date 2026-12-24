// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Corpus;

using System.Buffers.Binary;
using Apache.Arrow;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// <para>#1128, #1131: EW's Iceberg metrics against delta-spark's (4.3.1 and 4.4.1), on Delta tables delta-spark wrote
/// with UniForm on (<see cref="DeltaSparkCorpus"/>). EW converts each corpus table afresh, and every data file's metrics are compared
/// with those delta-spark's converter wrote for it, field id by field id: the record count, null counts, lower and
/// upper bounds, and the counts neither converter writes (value, NaN and column sizes). The partition tuples and the
/// schemas are compared as well, since a metric keyed by the wrong id would be meaningless.</para>
///
/// <para>The metrics must be equal except in the ways <c>doc/known-issues.md</c> lists, and each of those is checked
/// as a difference of its own exact shape (<see cref="Difference"/>), not tolerated:</para>
/// <list type="bullet">
/// <item>BIGINT: delta-spark writes no bounds; EW's are the column's minimum and maximum in the file.</item>
/// <item>A timestamp maximum: Delta's statistics keep milliseconds, so EW raises delta-spark's by 999µs.</item>
/// <item>NaN: delta-spark writes a NaN bound (Spark orders NaN above every number); EW writes none.</item>
/// <item>Zero: EW widens a lower bound of +0 to -0 and an upper bound of -0 to +0, to cover both zeros.</item>
/// <item>A list or map column: delta-spark writes a null count under the list's or map's own field id (Delta's
/// statistics count a top-level array or map column's nulls); EW writes none there, as Iceberg Java's writers
/// record metrics for primitive fields only. FOUND by this corpus.</item>
/// <item>delta-spark 4.3.1 (on Spark 4.1.2) writes the record count and no column metrics at all: no null counts and
/// no bounds, on every file. Its jar has the statistics conversion 4.4.1 uses, and logs no failure; the cause is
/// unexamined. MEASURED (#1131). So the 4.3.1 corpus checks the schema, record counts and partitions, and EW's
/// metrics are checked against 4.4.1's.</item>
/// </list>
/// <para>The fourth documented difference, a file whose log records no row count, has no delta-spark conversion to
/// compare with: delta-spark refuses to convert such a file (<see cref="AFileWithoutStatistics_DeltaSparkRefuses_EwCountsItsFooter"/>).
/// Snapshot ids are not compared: OSS delta-spark's are random.</para>
/// </summary>
public sealed class DeltaSparkMetricsCorpusTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"uniform-corpus-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>A way EW's metrics may differ from delta-spark's: the documented ones, nothing else.</summary>
    public enum Difference
    {
        BigintBounds,
        TimestampMaxPlus999Micros,
        NaNBoundDropped,
        ZeroBoundWidened,
        ListMapNullCounts,
        NoColumnMetrics,
    }

    /// <summary>The differences each corpus shows: delta-spark 4.3.1 writes no column metrics to differ in.</summary>
    private static readonly Dictionary<string, Difference[]> ExpectedDifferences = new(StringComparer.Ordinal)
    {
        ["4.3.1"] = [Difference.NoColumnMetrics],
        ["4.4.1"] = [Difference.BigintBounds, Difference.TimestampMaxPlus999Micros, Difference.NaNBoundDropped,
            Difference.ZeroBoundWidened, Difference.ListMapNullCounts],
    };

    [Theory]
    [MemberData(nameof(DeltaSparkCorpus.ConvertedTables), MemberType = typeof(DeltaSparkCorpus))]
    public async Task EachFilesMetrics_AreDeltaSparks_OrDifferAsDocumented(string version, string table)
    {
        var corpus = DeltaSparkCorpus.For(version);
        var ew = await ConvertAsync(corpus, table);
        var deltaSpark = corpus.DeltaSparkMetadata(table);

        Assert.Equal(Describe(SchemaOf(deltaSpark)), Describe(SchemaOf(ew.Metadata)));
        Assert.Equal(table.StartsWith("v3", StringComparison.Ordinal) ? 3 : 2, ew.Metadata.FormatVersion);
        Assert.Equal(deltaSpark.FormatVersion, ew.Metadata.FormatVersion);
        Assert.Equal(deltaSpark.Properties["delta-version"], ew.Metadata.Properties["delta-version"]);
        // delta-spark converts before the commit, so without an in-commit timestamp it has no commit time to record.
        // EW converts after it and records the commit's timestamp.
        Assert.Equal("-1", deltaSpark.Properties["delta-timestamp"]);
        Assert.True(long.Parse(ew.Metadata.Properties["delta-timestamp"], System.Globalization.CultureInfo.InvariantCulture) > 0);

        var expected = await corpus.DeltaSparkFilesAsync(table);
        Assert.Equal(expected.Keys.OrderBy(k => k, StringComparer.Ordinal), ew.Files.Keys.OrderBy(k => k, StringComparer.Ordinal));
        foreach (var (path, dsFile) in expected.Select(kv => (kv.Key, kv.Value)))
            await CompareAsync(version, table, path, dsFile, ew.Files[path], SchemaOf(ew.Metadata), ew.Directory);
    }

    /// <summary>Each documented difference occurs somewhere in each corpus, so the comparison above has really checked
    /// its shape: a regenerated corpus that lost one fails here rather than passing by having nothing to compare.</summary>
    [Theory]
    [InlineData("4.3.1")]
    [InlineData("4.4.1")]
    public async Task EveryDocumentedDifference_OccursInTheCorpus(string version)
    {
        var corpus = DeltaSparkCorpus.For(version);
        var seen = new HashSet<Difference>();
        foreach (string table in corpus.ConvertedTableNames)
        {
            var ew = await ConvertAsync(corpus, table);
            foreach (var (path, dsFile) in (await corpus.DeltaSparkFilesAsync(table)).Select(kv => (kv.Key, kv.Value)))
                seen.UnionWith(await CompareAsync(version, table, path, dsFile, ew.Files[path], SchemaOf(ew.Metadata), ew.Directory));
        }

        Assert.Equal(ExpectedDifferences[version].OrderBy(d => d), seen.OrderBy(d => d));
    }

    /// <summary>
    /// delta-spark 4.4.1 cannot convert a file whose log records no row count. Its converter would write -1, but no
    /// such file gets there: it refuses to commit an add without <c>numRecords</c> to an IcebergCompat table (V1 and
    /// V2), and enabling UniForm over a table that has one fails in Iceberg's DataFiles builder. The generator
    /// recorded the three refusals and kept the table as plain Delta. EW converts the same file, delta-spark's own,
    /// taking its record count from the Parquet footer.
    /// </summary>
    [Fact]
    public async Task AFileWithoutStatistics_DeltaSparkRefuses_EwCountsItsFooter()
    {
        var corpus = DeltaSparkCorpus.For("4.4.1");
        var refused = corpus.Table("nostats").GetProperty("delta_spark_refused");
        Assert.Contains("IcebergCompatV1 requires all AddFiles to contain the numRecords statistic",
            refused.GetProperty("insert_without_stats_V1").GetString());
        Assert.Contains("IcebergCompatV2 requires all AddFiles to contain the numRecords statistic",
            refused.GetProperty("insert_without_stats_V2").GetString());
        Assert.Contains("Record count is required", refused.GetProperty("enable_v1_over_file_without_stats").GetString());
        Assert.False(Directory.Exists(Path.Combine(corpus.WarehouseDirectory, "nostats", "metadata")));

        string directory = Path.Combine(_root, "nostats");
        corpus.CopyDeltaTable("nostats", directory);
        var fs = new LocalTableFileSystem(directory);
        var resolver = new StorageResolver().Register(fs);
        await using var table = await DeltaTable.OpenAsync(fs, new DeltaTableOptions());
        var schema = IcebergSchemaConversion.Convert(table.CurrentSnapshot.Schema, Delta.ColumnMappingMode.Name, formatVersion: 2);

        var counts = new List<(long? Logged, long Converted)>();
        foreach (var add in table.CurrentSnapshot.ActiveFiles.Values)
        {
            var file = await IcebergDataFileConversion.ConvertAsync(
                add, fs.Location.Combine(add.Path).ToString(), schema, Ice.PartitionSpec.Unpartitioned, [], resolver,
                CancellationToken.None);
            counts.Add((add.GetNumRecords(), file.RecordCount));
        }

        // The file without statistics (3 rows, its count from the footer) and the one with (1 row, from the log).
        Assert.Equal(new (long?, long)[] { (1, 1), (null, 3) }, counts.OrderBy(c => c.Converted));
    }

    // ── Converting a corpus table with EW ──

    private sealed record Converted(Ice.TableMetadata Metadata, IReadOnlyDictionary<string, IceManifest.DataFile> Files, string Directory);

    private async Task<Converted> ConvertAsync(DeltaSparkCorpus corpus, string table)
    {
        string directory = Path.Combine(_root, corpus.Version, table);
        var (metadata, resolver) = await corpus.ConvertWithEwAsync(table, directory);
        return new Converted(metadata, await DeltaSparkCorpus.FilesAsync(metadata, resolver), directory);
    }

    // ── Comparing one file ──

    private static async Task<IReadOnlyCollection<Difference>> CompareAsync(
        string version, string table, string path, IceManifest.DataFile deltaSpark, IceManifest.DataFile ew, Ice.Schema schema,
        string directory)
    {
        string where = $"{version}/{table}/{path}";
        Assert.True(deltaSpark.RecordCount == ew.RecordCount, $"{where}: record count {deltaSpark.RecordCount} vs EW {ew.RecordCount}");
        Assert.True(Equals(deltaSpark.Partition, ew.Partition), $"{where}: partition {deltaSpark.Partition} vs EW {ew.Partition}");
        AssertSameCounts(where, "value_counts", deltaSpark.ValueCounts, ew.ValueCounts);
        AssertSameCounts(where, "nan_value_counts", deltaSpark.NanValueCounts, ew.NanValueCounts);
        AssertSameCounts(where, "column_sizes", deltaSpark.ColumnSizes, ew.ColumnSizes);

        var seen = new HashSet<Difference>();
        var types = FieldTypes(schema);

        if (version == "4.3.1")
        {
            // No column metrics at all, on every file: nothing left to compare.
            Assert.True(deltaSpark.NullValueCounts is null || deltaSpark.NullValueCounts.Count == 0, $"{where}: delta-spark 4.3.1 wrote null counts");
            Assert.True(deltaSpark.LowerBounds is null || deltaSpark.LowerBounds.Count == 0, $"{where}: delta-spark 4.3.1 wrote lower bounds");
            Assert.True(deltaSpark.UpperBounds is null || deltaSpark.UpperBounds.Count == 0, $"{where}: delta-spark 4.3.1 wrote upper bounds");
            Assert.True(ew.NullValueCounts is { Count: > 0 }, $"{where}: EW wrote no null counts");
            seen.Add(Difference.NoColumnMetrics);
            return seen;
        }

        // Null counts: the same, except that delta-spark also counts a list's or map's own nulls under its id.
        var dsNulls = deltaSpark.NullValueCounts?.ToDictionary(c => c.Key, c => c.Value) ?? new Dictionary<int, long>();
        foreach (int id in dsNulls.Keys.Where(id => types[id] is Ice.ListType or Ice.MapType).ToList())
        {
            Assert.True(ew.NullValueCounts is null || !ew.NullValueCounts.ContainsKey(id), $"{where}: EW counted the nulls of list/map field {id}");
            dsNulls.Remove(id);
            seen.Add(Difference.ListMapNullCounts);
        }

        AssertSameCounts(where, "null_value_counts", dsNulls, ew.NullValueCounts);

        var lowerIds = Keys(deltaSpark.LowerBounds).Union(Keys(ew.LowerBounds));
        var upperIds = Keys(deltaSpark.UpperBounds).Union(Keys(ew.UpperBounds));
        foreach (int id in lowerIds.Union(upperIds).OrderBy(i => i))
        {
            var type = types[id];
            byte[]? dsLower = Get(deltaSpark.LowerBounds, id), ewLower = Get(ew.LowerBounds, id);
            byte[]? dsUpper = Get(deltaSpark.UpperBounds, id), ewUpper = Get(ew.UpperBounds, id);
            string field = $"{where} field {id} ({type})";

            if (type is Ice.LongType && dsLower is null && dsUpper is null)
            {
                // delta-spark writes no BIGINT bounds; EW's are the file's own minimum and maximum.
                var (min, max) = await LongRangeAsync(Path.Combine(directory, path), id);
                Assert.True(ewLower is not null && ewUpper is not null, $"{field}: EW wrote no BIGINT bounds");
                Assert.True(min == BinaryPrimitives.ReadInt64LittleEndian(ewLower), $"{field}: EW lower {BinaryPrimitives.ReadInt64LittleEndian(ewLower)}, file min {min}");
                Assert.True(max == BinaryPrimitives.ReadInt64LittleEndian(ewUpper), $"{field}: EW upper {BinaryPrimitives.ReadInt64LittleEndian(ewUpper)}, file max {max}");
                seen.Add(Difference.BigintBounds);
                continue;
            }

            seen.UnionWith(CompareBound(field, type, isUpper: false, dsLower, ewLower));
            seen.UnionWith(CompareBound(field, type, isUpper: true, dsUpper, ewUpper));
        }

        return seen;
    }

    /// <summary>One bound: equal bytes, or one of the documented differences in its exact shape.</summary>
    private static IEnumerable<Difference> CompareBound(string field, Ice.IcebergType type, bool isUpper, byte[]? deltaSpark, byte[]? ew)
    {
        string which = isUpper ? "upper" : "lower";
        if (deltaSpark is not null && ew is not null && deltaSpark.AsSpan().SequenceEqual(ew))
            yield break;

        if (type is Ice.TimestampType or Ice.TimestamptzType && isUpper && deltaSpark is not null && ew is not null)
        {
            long ds = BinaryPrimitives.ReadInt64LittleEndian(deltaSpark), mine = BinaryPrimitives.ReadInt64LittleEndian(ew);
            Assert.True(ds % 1000 == 0, $"{field}: delta-spark's timestamp maximum {ds} is not on a millisecond");
            Assert.True(mine == ds + 999, $"{field}: EW's timestamp maximum {mine}, delta-spark's {ds}: expected +999µs");
            yield return Difference.TimestampMaxPlus999Micros;
            yield break;
        }

        if (type is Ice.FloatType or Ice.DoubleType && deltaSpark is not null)
        {
            double ds = Floating(type, deltaSpark);
            if (double.IsNaN(ds))
            {
                Assert.True(ew is null, $"{field}: delta-spark's {which} bound is NaN, and EW wrote one");
                yield return Difference.NaNBoundDropped;
                yield break;
            }

            if (ds == 0 && ew is not null)
            {
                double mine = Floating(type, ew);
                // A lower bound of +0 becomes -0 and an upper bound of -0 becomes +0; nothing else about a zero changes.
                bool dsNegative = BitConverter.DoubleToInt64Bits(ds) < 0, mineNegative = BitConverter.DoubleToInt64Bits(mine) < 0;
                Assert.True(mine == 0 && dsNegative == isUpper && mineNegative != isUpper,
                    $"{field}: {which} bound delta-spark {(dsNegative ? "-0" : "+0")}, EW {mine.ToString("R", System.Globalization.CultureInfo.InvariantCulture)}{(mineNegative ? " (-)" : "")}");
                yield return Difference.ZeroBoundWidened;
                yield break;
            }
        }

        Assert.Fail($"{field}: {which} bound differs undocumented: delta-spark {Hex(deltaSpark)}, EW {Hex(ew)}");
    }

    private static double Floating(Ice.IcebergType type, byte[] bytes) => type is Ice.FloatType
        ? BitConverter.ToSingle(bytes, 0)
        : BitConverter.ToDouble(bytes, 0);

    /// <summary>The minimum and maximum of the BIGINT column with field id <paramref name="fieldId"/> in a data file,
    /// read from the file itself.</summary>
    private static async Task<(long Min, long Max)> LongRangeAsync(string file, int fieldId)
    {
        long min = long.MaxValue, max = long.MinValue;
        var local = new LocalTableFileSystem(Path.GetDirectoryName(file)!);
        using var reader = new EngineeredWood.Parquet.ParquetFileReader(await local.OpenReadAsync(Path.GetFileName(file)), ownsFile: true);
        await foreach (var batch in reader.ReadAllAsync())
        {
            int index = batch.Schema.FieldsList.ToList().FindIndex(f =>
                f.HasMetadata && f.Metadata.TryGetValue("PARQUET:field_id", out string? fid) && fid == fieldId.ToString(System.Globalization.CultureInfo.InvariantCulture));
            Assert.True(index >= 0, $"{file}: no top-level column has field id {fieldId}");
            var values = (Int64Array)batch.Column(index);
            for (int i = 0; i < values.Length; i++)
            {
                if (values.GetValue(i) is long v)
                {
                    min = Math.Min(min, v);
                    max = Math.Max(max, v);
                }
            }
        }

        return (min, max);
    }

    private static void AssertSameCounts(string where, string what, IReadOnlyDictionary<int, long>? deltaSpark, IReadOnlyDictionary<int, long>? ew)
    {
        string Text(IReadOnlyDictionary<int, long>? counts) => counts is null || counts.Count == 0
            ? "(none)"
            : string.Join(", ", counts.OrderBy(c => c.Key).Select(c => $"{c.Key}:{c.Value}"));
        Assert.True(Text(deltaSpark) == Text(ew), $"{where}: {what} delta-spark {Text(deltaSpark)}, EW {Text(ew)}");
    }

    private static IEnumerable<int> Keys(IReadOnlyDictionary<int, byte[]>? bounds) => bounds?.Keys ?? Enumerable.Empty<int>();

    private static byte[]? Get(IReadOnlyDictionary<int, byte[]>? bounds, int id) =>
        bounds is not null && bounds.TryGetValue(id, out byte[]? value) ? value : null;

    private static string Hex(byte[]? bytes) => bytes is null ? "(none)" : BitConverter.ToString(bytes);

    // ── Schemas ──

    private static Ice.Schema SchemaOf(Ice.TableMetadata metadata) =>
        metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId);

    /// <summary>Every field of the schema by id, nested ones included.</summary>
    private static Dictionary<int, Ice.IcebergType> FieldTypes(Ice.Schema schema)
    {
        var types = new Dictionary<int, Ice.IcebergType>();
        void Visit(int id, Ice.IcebergType type)
        {
            types[id] = type;
            switch (type)
            {
                case Ice.StructType s:
                    foreach (var f in s.Fields) Visit(f.Id, f.Type);
                    break;
                case Ice.ListType l:
                    Visit(l.ElementId, l.ElementType);
                    break;
                case Ice.MapType m:
                    Visit(m.KeyId, m.KeyType);
                    Visit(m.ValueId, m.ValueType);
                    break;
            }
        }

        foreach (var f in schema.Fields)
            Visit(f.Id, f.Type);
        return types;
    }

    /// <summary>A schema as one comparable list: each field's id, name, whether it is required, and its type, nested
    /// fields indented under their parents.</summary>
    private static IReadOnlyList<string> Describe(Ice.Schema schema)
    {
        var lines = new List<string>();
        void Field(string indent, int id, string name, bool required, Ice.IcebergType type)
        {
            switch (type)
            {
                case Ice.StructType s:
                    lines.Add($"{indent}{id} {name} {(required ? "required" : "optional")} struct");
                    foreach (var f in s.Fields) Field(indent + "  ", f.Id, f.Name, f.IsRequired, f.Type);
                    break;
                case Ice.ListType l:
                    lines.Add($"{indent}{id} {name} {(required ? "required" : "optional")} list");
                    Field(indent + "  ", l.ElementId, "element", l.ElementRequired, l.ElementType);
                    break;
                case Ice.MapType m:
                    lines.Add($"{indent}{id} {name} {(required ? "required" : "optional")} map");
                    Field(indent + "  ", m.KeyId, "key", true, m.KeyType);
                    Field(indent + "  ", m.ValueId, "value", m.ValueRequired, m.ValueType);
                    break;
                default:
                    lines.Add($"{indent}{id} {name} {(required ? "required" : "optional")} {type}");
                    break;
            }
        }

        foreach (var f in schema.Fields)
            Field("", f.Id, f.Name, f.IsRequired, f.Type);
        return lines;
    }
}
