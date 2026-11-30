// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// <see cref="IcebergTableReader"/> over the Spark corpus: every snapshot of every table reads as the rows Spark read
/// from it (<c>rows_by_snapshot</c>), or is refused for a reason the reader does not handle yet.
/// </summary>
public class SparkReaderCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;

    /// <summary>
    /// The snapshots whose files hold a column at a type it was promoted from since: <c>promote</c> before its
    /// int-to-long, float-to-double and decimal widening, and <c>nested</c>'s struct field <c>st.a</c>. The reader
    /// refuses them until type promotion (#954 item 9, step 3).
    /// </summary>
    private static readonly HashSet<(string Table, long Snapshot)> Promoted =
    [
        ("promote", 3665235101538962135),
        ("nested", 9206392276004082862),
    ];

    /// <summary>
    /// Every snapshot of every table reads as Spark read it, unless it needs what the reader does not do yet, which it
    /// refuses: deletes (a task with delete files), a variant column, a promoted type (<see cref="Promoted"/>).
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task SnapshotsReadAsSparkReadThem(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var reader = new IcebergTableReader(md, Corpus.Resolver);
        var failures = new List<string>();

        foreach (var bySnapshot in expected.GetProperty("rows_by_snapshot").EnumerateObject())
        {
            long snapshotId = long.Parse(bySnapshot.Name, CultureInfo.InvariantCulture);
            string where = $"{table} @{snapshotId}";
            var plan = await new TableScan(md, Corpus.Resolver).UseSnapshot(snapshotId).PlanFilesAsync();

            string? refusal =
                plan.Tasks.Any(t => t.Deletes.Count > 0) ? "delete file" :
                plan.Schema.Fields.Any(f => f.Type is VariantType) ? "no Arrow type" :
                Promoted.Contains((table, snapshotId)) ? "promoted type" :
                null;

            List<string> ours;
            try
            {
                ours = await ReadRowsAsync(reader, plan);
            }
            catch (NotSupportedException e)
            {
                if (refusal is null || !e.Message.Contains(refusal, StringComparison.Ordinal))
                    failures.Add($"{where}: refused ({e.Message}), expected {refusal ?? "to read"}");
                continue;
            }

            if (refusal is not null)
            {
                failures.Add($"{where}: read, expected a refusal for a {refusal}");
                continue;
            }

            var spark = bySnapshot.Value.EnumerateArray().Select(r => SparkRow(plan.Schema.AsStruct(), r)).ToList();
            ours.Sort(StringComparer.Ordinal);
            spark.Sort(StringComparer.Ordinal);
            if (!ours.SequenceEqual(spark, StringComparer.Ordinal))
            {
                failures.Add($"{where}: EW read {ours.Count} rows, Spark {spark.Count}"
                    + "\n  EW only:    " + string.Join("\n              ", ours.Except(spark))
                    + "\n  Spark only: " + string.Join("\n              ", spark.Except(ours)));
            }
        }

        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    private static async Task<List<string>> ReadRowsAsync(IcebergTableReader reader, ScanPlan plan)
    {
        var rows = new List<string>();
        var type = plan.Schema.AsStruct();
        await foreach (var batch in reader.ReadAsync(plan))
        {
            Assert.Equal(IcebergArrowSchema.ToArrowSchema(plan.Schema).FieldsList.Select(f => f.Name), batch.Schema.FieldsList.Select(f => f.Name));
            for (int i = 0; i < batch.Length; i++)
                rows.Add(ArrowStruct(type, batch.Schema.FieldsList.Count, f => batch.Column(f), i));
        }
        return rows;
    }

    // ── Canonical text of a row, from Arrow and from Spark's JSON. Null fields are left out, as Spark's capture
    // leaves them out; values are compared in their Iceberg physical form. ──

    private static string ArrowStruct(StructType type, int count, Func<int, IArrowArray> column, int row)
    {
        Assert.Equal(type.Fields.Count, count);
        var text = new StringBuilder("{");
        for (int f = 0; f < type.Fields.Count; f++)
        {
            var array = column(f);
            if (array.IsNull(row))
                continue;
            text.Append(type.Fields[f].Name).Append(':').Append(ArrowValue(type.Fields[f].Type, array, row)).Append(',');
        }
        return text.Append('}').ToString();
    }

    private static string ArrowValue(IcebergType type, IArrowArray array, int row)
    {
        if (array.IsNull(row))
            return "null";
        switch (type)
        {
            case StructType st:
                var structArray = (StructArray)array;
                return ArrowStruct(st, structArray.Fields.Count, f => structArray.Fields[f], row);
            case MapType mt:
            {
                var map = (MapArray)array;
                var entries = new List<string>();
                for (int k = map.ValueOffsets[row]; k < map.ValueOffsets[row + 1]; k++)
                    entries.Add(ArrowValue(mt.KeyType, map.Keys, k) + "=" + ArrowValue(mt.ValueType, map.Values, k));
                entries.Sort(StringComparer.Ordinal);
                return "map{" + string.Join(",", entries) + "}";
            }
            case ListType lt:
            {
                var list = (ListArray)array;
                var elements = new List<string>();
                for (int k = list.ValueOffsets[row]; k < list.ValueOffsets[row + 1]; k++)
                    elements.Add(ArrowValue(lt.ElementType, list.Values, k));
                return "[" + string.Join(",", elements) + "]";
            }
        }

        object physical = array switch
        {
            BooleanArray a => a.GetValue(row)!.Value,
            Int32Array a => a.GetValue(row)!.Value,
            Date32Array a => a.Values[row],
            Int64Array a => a.GetValue(row)!.Value,
            Time64Array a => a.Values[row],
            TimestampArray a => a.Values[row],
            FloatArray a => a.GetValue(row)!.Value,
            DoubleArray a => a.GetValue(row)!.Value,
            Decimal128Array a => new BigInteger(a.ValueBuffer.Span.Slice((a.Offset + row) * 16, 16).ToArray()),
            StringArray a => a.GetString(row),
            FixedSizeBinaryArray a when type is UuidType => SingleValueBinary.ReadUuid(a.GetBytes(row)),
            FixedSizeBinaryArray a => a.GetBytes(row).ToArray(),
            BinaryArray a => a.GetBytes(row).ToArray(),
            _ => throw new InvalidOperationException($"{type} read as {array.Data.DataType.Name}"),
        };
        return Text(physical);
    }

    private static string SparkRow(StructType type, JsonElement row)
    {
        var text = new StringBuilder("{");
        foreach (var field in type.Fields)
        {
            if (!row.TryGetProperty(field.Name, out var value) || value.ValueKind == JsonValueKind.Null)
                continue;
            text.Append(field.Name).Append(':').Append(SparkValue(field.Type, value)).Append(',');
        }
        foreach (var property in row.EnumerateObject())
            Assert.Contains(type.Fields, f => f.Name == property.Name);
        return text.Append('}').ToString();
    }

    private static string SparkValue(IcebergType type, JsonElement json)
    {
        if (json.ValueKind == JsonValueKind.Null)
            return "null";
        switch (type)
        {
            case StructType st:
                return SparkRow(st, json);
            case MapType mt:
            {
                var entries = json.EnumerateObject()
                    .Select(p => SparkValue(mt.KeyType, JsonDocument.Parse(JsonSerializer.Serialize(p.Name)).RootElement)
                        + "=" + SparkValue(mt.ValueType, p.Value))
                    .ToList();
                entries.Sort(StringComparer.Ordinal);
                return "map{" + string.Join(",", entries) + "}";
            }
            case ListType lt:
                return "[" + string.Join(",", json.EnumerateArray().Select(e => SparkValue(lt.ElementType, e))) + "]";
        }

        return Text(ConstantArrays.Physical(type, SparkCorpusTests.SparkLiteral(type, json))!);
    }

    private static string Text(object physical) => physical switch
    {
        bool b => b ? "true" : "false",
        float f => "f" + f.ToString("R", CultureInfo.InvariantCulture),
        double d => "d" + d.ToString("R", CultureInfo.InvariantCulture),
        string s => JsonSerializer.Serialize(s),
        byte[] bytes => "b" + Convert.ToBase64String(bytes),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => physical.ToString()!,
    };
}
