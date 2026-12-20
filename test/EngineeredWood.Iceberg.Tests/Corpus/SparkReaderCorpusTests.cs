// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Operations.VariantJson;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// <see cref="IcebergTableReader"/> over the Spark corpus: every snapshot of every table reads as the rows Spark read
/// from it (<c>rows_by_snapshot</c>), and as the rows Spark keeps under each of the table's filters
/// (<c>rows_by_filter</c>).
/// </summary>
public class SparkReaderCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;

    /// <summary>
    /// Every snapshot of every table reads as Spark read it, the variant tables (<c>variant</c>, and
    /// <c>variant_shred</c>'s shredded file) included. Deletion vectors (<c>dv_multi</c>), position-delete files (<c>v2_posdel</c>,
    /// <c>v1_v2</c>, <c>v2_to_v3</c> before its upgrade) and equality-delete files (<c>v2_eqdel</c>, <c>eqdel_ranges</c>)
    /// are applied. Among the snapshots read are those whose files hold a column at a type it
    /// was promoted from since: <c>promote</c> before its int-to-long, float-to-double and decimal widening, and
    /// <c>nested</c>'s struct field <c>st.a</c>.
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
            var plan = await new TableScan(md, Corpus.Resolver).UseSnapshot(snapshotId).PlanFilesAsync();
            await CompareAsync(reader, plan, bySnapshot.Value, $"{table} @{snapshotId}", failures);
        }

        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    /// <summary>
    /// Every snapshot of every table, planned with each of the table's filters, reads as the rows Spark keeps under
    /// that filter: the planner prunes the files, and the reader drops the rows of the files it keeps that the task's
    /// residual rules out. A filter naming a column the snapshot's schema does not have is refused by the planner, as
    /// Spark refuses it.
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task FilteredSnapshotsReadAsSparkFilteredThem(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var reader = new IcebergTableReader(md, Corpus.Resolver);
        var failures = new List<string>();
        int compared = 0;

        foreach (var bySnapshot in expected.GetProperty("rows_by_filter").EnumerateObject())
        {
            long snapshotId = long.Parse(bySnapshot.Name, CultureInfo.InvariantCulture);
            foreach (var byFilter in bySnapshot.Value.EnumerateObject())
            {
                string where = $"{table} @{snapshotId} [{byFilter.Name}]";
                var scan = new TableScan(md, Corpus.Resolver).UseSnapshot(snapshotId)
                    .Filter(SparkPlannerCorpusTests.ParseFilter(byFilter.Name));
                if (byFilter.Value.ValueKind == JsonValueKind.Object)
                {
                    // Spark could not evaluate the filter: a column the snapshot's schema lacks.
                    Assert.Matches("UNRESOLVED_COLUMN|FIELD_NOT_FOUND", byFilter.Value.GetProperty("error").GetString());
                    await Assert.ThrowsAsync<UnboundReferenceException>(async () => await scan.PlanFilesAsync());
                    continue;
                }

                var plan = await scan.PlanFilesAsync();
                await CompareAsync(reader, plan, byFilter.Value, where, failures);
                compared++;
            }
        }

        Assert.True(failures.Count == 0, string.Join("\n", failures));
        Assert.True(compared > 0, $"{table} has no filtered captures");
    }

    /// <summary>
    /// <c>variant_shred</c>'s file holds its variant shredded, so <see cref="SnapshotsReadAsSparkReadThem"/> covers
    /// reassembling one; <c>variant</c>'s holds it unshredded.
    /// </summary>
    [Theory]
    [InlineData("variant_shred", true)]
    [InlineData("variant", false)]
    public async Task TheVariantTablesFilesAreShreddedAsExpected(string table, bool shredded)
    {
        var plan = await new TableScan(Corpus.Metadata(table), Corpus.Resolver).PlanFilesAsync();
        var resolved = Corpus.Resolver.Resolve(Assert.Single(plan.Tasks).File.FilePath);
        using var reader = new EngineeredWood.Parquet.ParquetFileReader(
            await resolved.FileSystem.OpenReadAsync(resolved.Path), ownsFile: true);
        var variant = (await reader.GetSchemaAsync()).FindFieldId(2);
        Assert.NotNull(variant);
        Assert.Equal(shredded, variant.Children.Any(c => c.Name == "typed_value"));
    }

    /// <summary>
    /// Every table's current snapshot reads <c>_file</c>, <c>_pos</c>, <c>_spec_id</c> and <c>_partition</c> as Spark
    /// read them (<c>metadata_columns</c>): <c>_pos</c> counts the deleted rows of <c>dv_multi</c> and
    /// <c>v2_posdel</c>, <c>_partition</c> spans every spec of <c>spec_evo</c>, <c>t_temporal</c> and <c>v1</c>, and
    /// is null in an unpartitioned table.
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task MetadataColumnsReadAsSparkReadThem(string table)
    {
        var md = Corpus.Metadata(table);
        var plan = await new TableScan(md, Corpus.Resolver).PlanFilesAsync();
        var schema = new Schema(plan.Schema.SchemaId,
        [
            plan.Schema.Fields.Single(f => f.Name == "id"),
            MetadataColumns.FilePath,
            MetadataColumns.RowPosition,
            MetadataColumns.SpecId,
            MetadataColumns.Partition(md),
        ]);
        var failures = new List<string>();
        await CompareAsync(new IcebergTableReader(md, Corpus.Resolver), plan, schema,
            Corpus.Expected(table).GetProperty("metadata_columns"), table, failures);
        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    /// <summary>
    /// Every v3 table's current snapshot reads <c>_row_id</c> and <c>_last_updated_sequence_number</c> as Spark read
    /// them (<c>lineage</c>): inherited from the file's <c>first_row_id</c> and data sequence number, or as
    /// <c>compacted</c>'s rewritten files store them, and null in <c>v2_to_v3</c>'s files from before the upgrade
    /// until a commit after it assigns their row ids.
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task LineageColumnsReadAsSparkReadThem(string table)
    {
        var md = Corpus.Metadata(table);
        if (!Corpus.Expected(table).TryGetProperty("lineage", out var lineage))
        {
            Assert.True(md.FormatVersion < 3, $"{table} is v3 but has no lineage capture");
            return;
        }
        var plan = await new TableScan(md, Corpus.Resolver).PlanFilesAsync();
        var schema = new Schema(plan.Schema.SchemaId,
        [
            plan.Schema.Fields.Single(f => f.Name == "id"),
            MetadataColumns.RowId,
            MetadataColumns.LastUpdatedSequenceNumber,
        ]);
        var failures = new List<string>();
        await CompareAsync(new IcebergTableReader(md, Corpus.Resolver), plan, schema, lineage, table, failures);
        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    /// <summary>
    /// A v3 table's snapshots from before its upgrade (their manifests assign no row ids) read <c>_row_id</c> and
    /// <c>_last_updated_sequence_number</c> as null in every row, as the spec says, and those after it read them
    /// non-null.
    /// </summary>
    [Fact]
    public async Task LineageColumnsAreNullBeforeTheUpgrade()
    {
        var md = Corpus.Metadata("v2_to_v3");
        var reader = new IcebergTableReader(md, Corpus.Resolver);
        int before = 0, after = 0;
        foreach (var snapshot in md.Snapshots)
        {
            var plan = await new TableScan(md, Corpus.Resolver).UseSnapshot(snapshot.SnapshotId).PlanFilesAsync();
            var schema = new Schema(plan.Schema.SchemaId,
                [.. plan.Schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber]);
            bool assigned = snapshot.FirstRowId is not null;
            int rows = 0;
            await foreach (var batch in reader.ReadAsync(plan, schema))
            {
                using (batch)
                {
                    var rowIds = batch.Column(MetadataColumns.RowId.Name);
                    var sequenceNumbers = batch.Column(MetadataColumns.LastUpdatedSequenceNumber.Name);
                    Assert.Equal(assigned ? 0 : batch.Length, rowIds.NullCount);
                    Assert.Equal(assigned ? 0 : batch.Length, sequenceNumbers.NullCount);
                    rows += batch.Length;
                }
            }
            Assert.True(rows > 0, $"snapshot {snapshot.SnapshotId} has no rows");
            if (assigned)
                after++;
            else
                before++;
        }
        Assert.True(before > 0 && after > 0, $"{before} snapshots before the upgrade, {after} after");
    }

    /// <summary>
    /// Adding every metadata column to the schema read leaves the table's columns as they were, at every snapshot and
    /// under every filter: they are carried through equality deletes and residuals with the rows.
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task MetadataColumnsLeaveTheTableColumnsAlone(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var reader = new IcebergTableReader(md, Corpus.Resolver);
        var partition = MetadataColumns.Partition(md);
        var failures = new List<string>();

        foreach (var bySnapshot in expected.GetProperty("rows_by_snapshot").EnumerateObject())
        {
            long snapshotId = long.Parse(bySnapshot.Name, CultureInfo.InvariantCulture);
            var plan = await new TableScan(md, Corpus.Resolver).UseSnapshot(snapshotId).PlanFilesAsync();
            await CompareAsync(reader, plan, WithMetadataColumns(plan.Schema, partition), bySnapshot.Value,
                $"{table} @{snapshotId}", failures, compared: plan.Schema.Fields.Count);
        }
        foreach (var bySnapshot in expected.GetProperty("rows_by_filter").EnumerateObject())
        {
            long snapshotId = long.Parse(bySnapshot.Name, CultureInfo.InvariantCulture);
            foreach (var byFilter in bySnapshot.Value.EnumerateObject().Where(f => f.Value.ValueKind == JsonValueKind.Array))
            {
                var plan = await new TableScan(md, Corpus.Resolver).UseSnapshot(snapshotId)
                    .Filter(SparkPlannerCorpusTests.ParseFilter(byFilter.Name)).PlanFilesAsync();
                await CompareAsync(reader, plan, WithMetadataColumns(plan.Schema, partition), byFilter.Value,
                    $"{table} @{snapshotId} [{byFilter.Name}]", failures, compared: plan.Schema.Fields.Count);
            }
        }

        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    private static Schema WithMetadataColumns(Schema schema, NestedField partition) => new(schema.SchemaId,
    [
        .. schema.Fields,
        MetadataColumns.FilePath,
        MetadataColumns.RowPosition,
        MetadataColumns.SpecId,
        partition,
        MetadataColumns.RowId,
        MetadataColumns.LastUpdatedSequenceNumber,
    ]);

    /// <summary>Reads <paramref name="plan"/> and compares its rows with Spark's.</summary>
    private static Task CompareAsync(
        IcebergTableReader reader, ScanPlan plan, JsonElement sparkRows, string where, List<string> failures) =>
        CompareAsync(reader, plan, plan.Schema, sparkRows, where, failures);

    /// <param name="compared">How many of <paramref name="schema"/>'s first fields Spark's rows hold; all when null.</param>
    private static async Task CompareAsync(
        IcebergTableReader reader, ScanPlan plan, Schema schema, JsonElement sparkRows, string where, List<string> failures,
        int? compared = null)
    {
        var sparkSchema = new Schema(schema.SchemaId, schema.Fields.Take(compared ?? schema.Fields.Count).ToList());
        List<string> ours;
        try
        {
            ours = await ReadRowsAsync(reader, plan, schema, sparkSchema.Fields.Count);
        }
        catch (NotSupportedException e)
        {
            failures.Add($"{where}: refused ({e.Message}), expected to read");
            return;
        }

        var spark = sparkRows.EnumerateArray().Select(r => SparkRow(sparkSchema.AsStruct(), r)).ToList();
        ours.Sort(StringComparer.Ordinal);
        spark.Sort(StringComparer.Ordinal);
        if (!ours.SequenceEqual(spark, StringComparer.Ordinal))
        {
            failures.Add($"{where}: EW read {ours.Count} rows, Spark {spark.Count}"
                + "\n  EW only:    " + string.Join("\n              ", ours.Except(spark))
                + "\n  Spark only: " + string.Join("\n              ", spark.Except(ours)));
        }
    }

    private static async Task<List<string>> ReadRowsAsync(IcebergTableReader reader, ScanPlan plan, Schema schema, int compared)
    {
        var rows = new List<string>();
        var type = new StructType(schema.Fields.Take(compared).ToList());
        await foreach (var batch in reader.ReadAsync(plan, schema))
        {
            Assert.Equal(IcebergArrowSchema.ToArrowSchema(schema).FieldsList.Select(f => f.Name), batch.Schema.FieldsList.Select(f => f.Name));
            for (int i = 0; i < batch.Length; i++)
                rows.Add(ArrowStruct(type, compared, f => batch.Column(f), i));
        }
        return rows;
    }

    // ── Canonical text of a row, from Arrow and from Spark's JSON. Null fields are left out, as Spark's capture
    // leaves them out; values are compared in their Iceberg physical form, a variant as its JSON. ──

    internal static string ArrowStruct(StructType type, int count, Func<int, IArrowArray> column, int row)
    {
        Assert.Equal(type.Fields.Count, count);
        var text = new StringBuilder("{");
        for (int f = 0; f < type.Fields.Count; f++)
        {
            var array = column(f);
            if (array.IsNull(row))
                continue;
            string value = ArrowValue(type.Fields[f].Type, array, row);
            // Spark's to_json writes a variant holding JSON null as a null field, as it writes a null variant.
            if (type.Fields[f].Type is VariantType && value == "null")
                continue;
            text.Append(type.Fields[f].Name).Append(':').Append(value).Append(',');
        }
        return text.Append('}').ToString();
    }

    internal static string ArrowValue(IcebergType type, IArrowArray array, int row)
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
            case VariantType:
                return VariantJson(
                    JsonDocument.Parse(VariantJsonWriter.ToJson(((VariantArray)array).GetLogicalVariantValue(row), indented: false)).RootElement,
                    fromArrow: true);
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
                // A JSON object's keys are strings: Spark writes a number key (orc_v3's map<int, string>) as its digits.
                var entries = json.EnumerateObject()
                    .Select(p => SparkValue(
                            mt.KeyType,
                            JsonDocument.Parse(mt.KeyType is IntegerType or LongType ? p.Name : JsonSerializer.Serialize(p.Name)).RootElement)
                        + "=" + SparkValue(mt.ValueType, p.Value))
                    .ToList();
                entries.Sort(StringComparer.Ordinal);
                return "map{" + string.Join(",", entries) + "}";
            }
            case ListType lt:
                return "[" + string.Join(",", json.EnumerateArray().Select(e => SparkValue(lt.ElementType, e))) + "]";
            case VariantType:
                return VariantJson(json, fromArrow: false);
        }

        return Text(ConstantArrays.Physical(type, SparkCorpusTests.SparkLiteral(type, json))!);
    }

    /// <summary>
    /// A variant's JSON as the corpus holds Spark's: object keys sorted, and a number that is not an integer as a
    /// string (the capture parses a non-integral number to its text). Spark writes a decimal without trailing zeros
    /// (a decimal 5.0 as <c>5</c>), so a number read from Arrow is trimmed to match. A string that looks like a number
    /// is indistinguishable from that number in Spark's capture; the comparison accepts the same loss.
    /// </summary>
    private static string VariantJson(JsonElement json, bool fromArrow)
    {
        switch (json.ValueKind)
        {
            case JsonValueKind.Object:
                return "{" + string.Join(",", json.EnumerateObject()
                    .OrderBy(p => p.Name, StringComparer.Ordinal)
                    .Select(p => JsonSerializer.Serialize(p.Name) + ":" + VariantJson(p.Value, fromArrow))) + "}";
            case JsonValueKind.Array:
                return "[" + string.Join(",", json.EnumerateArray().Select(e => VariantJson(e, fromArrow))) + "]";
            case JsonValueKind.Number when fromArrow:
            {
                string number = json.GetRawText();
                if (number.IndexOfAny(['e', 'E']) >= 0)
                    return JsonSerializer.Serialize(number);
                if (number.IndexOf('.') >= 0)
                    number = number.TrimEnd('0').TrimEnd('.');
                return number.IndexOf('.') >= 0 ? JsonSerializer.Serialize(number) : number;
            }
            case JsonValueKind.Number:
                return json.GetRawText();
            case JsonValueKind.String:
                return JsonSerializer.Serialize(json.GetString());
            default:
                return json.GetRawText();
        }
    }

    internal static string Text(object physical) => physical switch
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
