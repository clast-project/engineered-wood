// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>The row-level DML tests' table, <c>id long, v string</c> (and with <c>p int</c>), and its rows.</summary>
internal static class RowLevelRows
{
    public static Schema Schema(bool withP = false) => new(0,
    [
        new NestedField(1, "id", IcebergType.Long, false),
        new NestedField(2, "v", IcebergType.String, false),
        .. withP ? new[] { new NestedField(3, "p", IcebergType.Int, false) } : [],
    ]);

    /// <summary>A batch of <paramref name="rows"/>; a null <c>p</c> everywhere leaves the column out.</summary>
    public static RecordBatch Batch(IEnumerable<(long Id, string? V, int? P)> rows)
    {
        var list = rows.ToList();
        var id = new Int64Array.Builder();
        var v = new StringArray.Builder();
        var p = new Int32Array.Builder();
        foreach (var (i, s, part) in list)
        {
            id.Append(i);
            if (s is null) v.AppendNull(); else v.Append(s);
            if (part is null) p.AppendNull(); else p.Append(part.Value);
        }
        bool withP = list.Any(r => r.P is not null);
        var fields = new List<Field>
        {
            new("id", Apache.Arrow.Types.Int64Type.Default, true),
            new("v", Apache.Arrow.Types.StringType.Default, true),
        };
        var columns = new List<IArrowArray> { id.Build(), v.Build() };
        if (withP)
        {
            fields.Add(new Field("p", Apache.Arrow.Types.Int32Type.Default, true));
            columns.Add(p.Build());
        }
        return new RecordBatch(new Apache.Arrow.Schema(fields, null), columns, list.Count);
    }

    /// <summary>The table's rows, as <see cref="Show"/> spells them, in id order.</summary>
    public static async Task<List<string>> ReadAsync(TableMetadata metadata, StorageResolver resolver, bool lineage)
    {
        var plan = await new TableScan(metadata, resolver).PlanFilesAsync();
        var schema = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId);
        bool withP = schema.Fields.Any(f => f.Name == "p");
        var read = new Schema(schema.SchemaId,
        [
            .. schema.Fields,
            .. lineage ? new[] { MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber } : [],
        ]);
        var rows = new List<(long Id, string Row)>();
        await foreach (var batch in new IcebergTableReader(metadata, resolver).ReadAsync(plan, read))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var vs = (StringArray)batch.Column("v");
                var ps = withP ? (Int32Array)batch.Column("p") : null;
                var rowIds = lineage ? (Int64Array)batch.Column(MetadataColumns.RowId.Name) : null;
                var seqs = lineage ? (Int64Array)batch.Column(MetadataColumns.LastUpdatedSequenceNumber.Name) : null;
                for (int i = 0; i < batch.Length; i++)
                {
                    rows.Add((ids.GetValue(i)!.Value, Show(
                        ids.GetValue(i)!.Value, vs.GetString(i), ps?.GetValue(i), rowIds?.GetValue(i), seqs?.GetValue(i))));
                }
            }
        }
        return rows.OrderBy(r => r.Id).Select(r => r.Row).ToList();
    }

    public static string Show(long id, string? v, int? p, long? rowId, long? sequenceNumber) =>
        $"{id}:{v ?? "null"}" + (p is null ? "" : $" p={p}") + (rowId is null && sequenceNumber is null ? "" : $" [{rowId},{sequenceNumber}]");
}
