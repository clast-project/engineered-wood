// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// <see cref="IcebergTableReader"/> over the iceberg-go corpus: each table's current snapshot reads the rows iceberg-go
/// scanned (<c>scan.rows</c>), compared in every column it scanned (<c>scan.columns</c>): the table's columns, a
/// <c>timestamptz_ns</c> among them, and the row-lineage columns <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c>. iceberg-go writes its deletion vectors, position-delete files and
/// equality-delete files itself, partitioned ones included, so they are a second writer's beside Spark's.
/// </summary>
public class IcebergGoReaderCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.IcebergGo;

    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergGoTables), MemberType = typeof(IcebergCorpus))]
    public async Task CurrentSnapshotReadsAsIcebergGoScannedIt(string table)
    {
        var md = Corpus.Metadata(table);
        var plan = await new TableScan(md, Corpus.Resolver).PlanFilesAsync();
        var reader = new IcebergTableReader(md, Corpus.Resolver);
        var scan = Corpus.Expected(table).GetProperty("scan");
        var columns = scan.GetProperty("columns").EnumerateArray().Select(c => c.GetProperty("name").GetString()!).ToList();
        var schema = new Schema(plan.Schema.SchemaId,
            [.. plan.Schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber]);
        Assert.All(columns, c => Assert.Contains(schema.Fields, f => f.Name == c));

        var ours = new List<string>();
        await foreach (var batch in reader.ReadAsync(plan, schema))
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                    ours.Add(string.Join(",", columns.Select(c => Value(batch.Column(c), i))));
            }
        }

        var theirs = scan.GetProperty("rows").EnumerateArray()
            .Select(r => string.Join(",", r.EnumerateArray().Select(v => v.GetRawText())))
            .ToList();
        ours.Sort(StringComparer.Ordinal);
        theirs.Sort(StringComparer.Ordinal);
        Assert.Equal(theirs, ours);
    }

    /// <summary>A value as iceberg-go's capture spells it: JSON, a timestamp as its integer count of units, a uuid as text.</summary>
    private static string Value(IArrowArray array, int row) => array.IsNull(row) ? "null" : array switch
    {
        Int32Array a => a.Values[row].ToString(CultureInfo.InvariantCulture),
        Int64Array a => a.Values[row].ToString(CultureInfo.InvariantCulture),
        TimestampArray a => a.Values[row].ToString(CultureInfo.InvariantCulture),
        FixedSizeBinaryArray a => JsonSerializer.Serialize(SingleValueBinary.ReadUuid(a.GetBytes(row)).ToString("D")),
        StringArray a => JsonSerializer.Serialize(a.GetString(row)),
        _ => throw new InvalidOperationException($"No capture form for {array.Data.DataType.Name}"),
    };
}
