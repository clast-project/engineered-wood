// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// <see cref="IcebergTableReader"/> over the iceberg-rust corpus: every snapshot of every table is planned and reads
/// row-identical to iceberg-rust's own scan of it (<c>scans</c>), lineage columns included on v3 tables.
/// </summary>
/// <remarks>
/// iceberg-rust is a weak reader oracle (#954). Its capture has a second opinion beside it: pyiceberg's and DuckDB's
/// scans (<c>cross_check</c>). Where iceberg-rust's own scan fails or is wrong, the snapshot is listed in
/// <see cref="KnownRustReaderBugs"/>, and EW is held to DuckDB's rows instead, which pyiceberg must agree with.
/// </remarks>
public class IcebergRustReaderCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.IcebergRust;

    /// <summary>
    /// iceberg-rust 0.11.0's scans that are not an oracle, by table and the error the scan raised. Snapshot ids change
    /// each time the corpus is generated, so the error picks the snapshots out.
    /// <list type="bullet">
    /// <item>A field added inside a struct (<c>st.y</c>): every snapshot that still reads a data file written before
    /// the field was added fails, "Incorrect number of arrays for StructArray fields, expected 2 got 1". In
    /// <c>v3_defaults</c> the field has an <c>initial-default</c>, so the snapshot would hit
    /// apache/iceberg-rust#3261 (nested defaults not applied) next. pyiceberg and DuckDB read both tables, and the
    /// default, alike.</item>
    /// </list>
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> KnownRustReaderBugs = new Dictionary<string, string>
    {
        ["v2_evolve"] = "Incorrect number of arrays for StructArray fields",
        ["v3_defaults"] = "Incorrect number of arrays for StructArray fields",
    };

    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergRustTables), MemberType = typeof(IcebergCorpus))]
    public async Task SnapshotsReadAsIcebergRustReadThem(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var reader = new IcebergTableReader(md, Corpus.Resolver);
        var failures = new List<string>();
        int snapshots = 0;

        foreach (var bySnapshot in expected.GetProperty("scans").EnumerateObject())
        {
            long snapshotId = long.Parse(bySnapshot.Name, CultureInfo.InvariantCulture);
            string where = $"{table} @{snapshotId}";
            var plan = await new TableScan(md, Corpus.Resolver).UseSnapshot(snapshotId).PlanFilesAsync();
            Assert.Equal(md.Snapshots.Single(s => s.SnapshotId == snapshotId).SchemaId, plan.Schema.SchemaId);
            var schema = md.FormatVersion >= 3
                ? new Schema(plan.Schema.SchemaId, [.. plan.Schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber])
                : plan.Schema;

            var capture = Oracle(table, snapshotId, bySnapshot.Value);
            var columns = capture.GetProperty("columns").EnumerateArray().Select(c => c.GetString()!).ToList();
            Assert.Equal(schema.Fields.Select(f => f.Name), columns);

            var theirs = capture.GetProperty("rows").EnumerateArray().Select(r => RustRow(schema, r)).ToList();
            var ours = new List<string>();
            await foreach (var batch in reader.ReadAsync(plan, schema))
            {
                using (batch)
                {
                    for (int i = 0; i < batch.Length; i++)
                        ours.Add(SparkReaderCorpusTests.ArrowStruct(schema.AsStruct(), schema.Fields.Count, f => batch.Column(f), i));
                }
            }

            ours.Sort(StringComparer.Ordinal);
            theirs.Sort(StringComparer.Ordinal);
            if (!ours.SequenceEqual(theirs, StringComparer.Ordinal))
            {
                failures.Add($"{where}: EW read {ours.Count} rows, the oracle {theirs.Count}"
                    + "\n  EW only:     " + string.Join("\n               ", ours.Except(theirs))
                    + "\n  oracle only: " + string.Join("\n               ", theirs.Except(ours)));
            }
            snapshots++;
        }

        Assert.True(failures.Count == 0, string.Join("\n", failures));
        Assert.Equal(md.Snapshots.Count, snapshots);
    }

    /// <summary>
    /// <see cref="KnownRustReaderBugs"/> is exactly where iceberg-rust's capture is not the oracle: every snapshot it
    /// failed on is listed, by the error it raised, and every snapshot it read, it read as pyiceberg and DuckDB did
    /// (pyiceberg in the table's columns; it cannot select the lineage columns).
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergRustTables), MemberType = typeof(IcebergCorpus))]
    public void IcebergRustReadsAsPyIcebergAndDuckDbOutsideItsKnownBugs(string table)
    {
        var expected = Corpus.Expected(table);
        var cross = expected.GetProperty("cross_check");
        int known = 0;
        foreach (var bySnapshot in expected.GetProperty("scans").EnumerateObject())
        {
            string where = $"{table} @{bySnapshot.Name}";
            var rust = bySnapshot.Value;
            var duck = cross.GetProperty("duckdb").GetProperty(bySnapshot.Name);
            var py = cross.GetProperty("pyiceberg").GetProperty(bySnapshot.Name);
            Assert.False(duck.TryGetProperty("error", out var de), $"{where}: DuckDB failed: {de}");
            Assert.False(py.TryGetProperty("error", out var pe), $"{where}: pyiceberg failed: {pe}");
            Assert.Equal(Rows(duck, Columns(py)), Rows(py, Columns(py)));

            if (rust.TryGetProperty("error", out var error))
            {
                Assert.True(KnownRustReaderBugs.TryGetValue(table, out var bug) && error.GetString()!.Contains(bug),
                    $"{where}: iceberg-rust failed and the failure is not a known bug: {error}");
                known++;
                continue;
            }
            Assert.Equal(Rows(duck, Columns(rust)), Rows(rust, Columns(rust)));
        }

        if (KnownRustReaderBugs.ContainsKey(table))
            Assert.True(known > 0, $"{table} is listed in KnownRustReaderBugs, but iceberg-rust read every snapshot");
    }

    /// <summary>
    /// <c>v3_defaults</c>' last snapshot, read as the spec says: the row written before <c>r</c>, <c>o</c> and
    /// <c>st.y</c> were added reads their initial defaults, 7, "dflt" and 5, and a null <c>st</c> stays null. This is
    /// the snapshot iceberg-rust cannot read, so the oracle is DuckDB's; this pins what it holds.
    /// </summary>
    [Fact]
    public void NestedDefaultIsTheCrossCheckOracle()
    {
        var md = Corpus.Metadata("v3_defaults");
        var expected = Corpus.Expected("v3_defaults");
        var duck = expected.GetProperty("cross_check").GetProperty("duckdb")
            .GetProperty(md.CurrentSnapshotId!.Value.ToString(CultureInfo.InvariantCulture));
        var columns = Columns(duck);
        var first = duck.GetProperty("rows").EnumerateArray().Single(r => r[columns.IndexOf("id")].GetInt64() == 1);
        Assert.Equal(7, first[columns.IndexOf("r")].GetInt32());
        Assert.Equal("dflt", first[columns.IndexOf("o")].GetString());
        Assert.Equal(5, first[columns.IndexOf("st")].GetProperty("y").GetInt32());
        var second = duck.GetProperty("rows").EnumerateArray().Single(r => r[columns.IndexOf("id")].GetInt64() == 2);
        Assert.Equal(JsonValueKind.Null, second[columns.IndexOf("st")].ValueKind);
    }

    /// <summary>The rows EW is held to: iceberg-rust's scan, or DuckDB's where iceberg-rust's is a known bug.</summary>
    internal static JsonElement Oracle(string table, long snapshotId, JsonElement rust)
    {
        if (!rust.TryGetProperty("error", out var error))
            return rust;
        Assert.True(KnownRustReaderBugs.TryGetValue(table, out var bug) && error.GetString()!.Contains(bug),
            $"{table} @{snapshotId}: iceberg-rust failed and the failure is not a known bug: {error}");
        return Corpus.Expected(table).GetProperty("cross_check").GetProperty("duckdb")
            .GetProperty(snapshotId.ToString(CultureInfo.InvariantCulture));
    }

    private static List<string> Columns(JsonElement capture) =>
        capture.GetProperty("columns").EnumerateArray().Select(c => c.GetString()!).ToList();

    /// <summary>A capture's rows over <paramref name="columns"/>, as sorted JSON, for comparing readers.</summary>
    private static List<string> Rows(JsonElement capture, List<string> columns)
    {
        var all = Columns(capture);
        var idx = columns.Select(c => all.IndexOf(c)).ToList();
        Assert.DoesNotContain(-1, idx);
        var rows = capture.GetProperty("rows").EnumerateArray()
            .Select(r => "[" + string.Join(",", idx.Select(i => Canonical(r[i]))) + "]")
            .ToList();
        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static string Canonical(JsonElement v) => v.ValueKind switch
    {
        JsonValueKind.Object => "{" + string.Join(",", v.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal)
            .Select(p => p.Name + ":" + Canonical(p.Value))) + "}",
        // pyiceberg and DuckDB write a whole float as 1.0, iceberg-rust as 1.0 too, but compare as numbers.
        JsonValueKind.Number => v.TryGetInt64(out long l) ? l.ToString(CultureInfo.InvariantCulture) : v.GetDouble().ToString("R", CultureInfo.InvariantCulture),
        _ => v.GetRawText(),
    };

    // ── A captured row as the canonical text SparkReaderCorpusTests.ArrowStruct makes of EW's ──

    private static string RustRow(Schema schema, JsonElement row) => RustStruct(schema.AsStruct(), row.EnumerateArray().ToList());

    private static string RustStruct(StructType type, IReadOnlyList<JsonElement> values)
    {
        var text = new StringBuilder("{");
        for (int f = 0; f < type.Fields.Count; f++)
        {
            if (values[f].ValueKind == JsonValueKind.Null)
                continue;
            text.Append(type.Fields[f].Name).Append(':').Append(RustValue(type.Fields[f].Type, values[f])).Append(',');
        }
        return text.Append('}').ToString();
    }

    private static string RustValue(IcebergType type, JsonElement v)
    {
        if (type is StructType st)
        {
            return RustStruct(st, st.Fields
                .Select(f => v.TryGetProperty(f.Name, out var child) ? child : default)
                .Select(child => child.ValueKind == JsonValueKind.Undefined ? Null : child)
                .ToList());
        }

        object physical = type switch
        {
            BooleanType => v.GetBoolean(),
            IntegerType or DateType => v.GetInt32(),
            LongType or TimeType or TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType => v.GetInt64(),
            FloatType => IcebergRustValues.Float(v),
            DoubleType => IcebergRustValues.Double(v),
            DecimalType => BigInteger.Parse(v.GetString()!, CultureInfo.InvariantCulture),
            StringType => v.GetString()!,
            UuidType => Guid.Parse(v.GetString()!),
            FixedType or BinaryType => Convert.FromBase64String(v.GetString()!),
            _ => throw new NotSupportedException(type.ToString()),
        };
        return SparkReaderCorpusTests.Text(physical);
    }

    private static readonly JsonElement Null = JsonDocument.Parse("null").RootElement;
}
