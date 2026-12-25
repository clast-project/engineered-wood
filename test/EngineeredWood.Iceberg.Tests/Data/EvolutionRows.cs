// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.IO;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// Batches of any type from plain values, and schemas and rows as text, for the schema-evolution tests. A struct's value is
/// an array of its fields' values, a list's an array of elements, a map's an array of (key, value) pairs.
/// </summary>
internal static class EvolutionRows
{
    public static RecordBatch Batch((string Name, A.IArrowType Type)[] columns, params object?[][] rows) => new(
        new Apache.Arrow.Schema(columns.Select(c => new Field(c.Name, c.Type, true)).ToList(), null),
        columns.Select((c, i) => Build(c.Type, rows.Select(r => r[i]).ToList())), rows.Length);

    private static IArrowArray Build(A.IArrowType type, List<object?> values)
    {
        switch (type)
        {
            case A.NullType: return new NullArray(values.Count);
            case A.Int16Type: return Fill(new Int16Array.Builder(), (b, v) => b.Append((short)v), b => b.AppendNull()).Build();
            case A.Int32Type: return Fill(new Int32Array.Builder(), (b, v) => b.Append((int)v), b => b.AppendNull()).Build();
            case A.Int64Type: return Fill(new Int64Array.Builder(), (b, v) => b.Append((long)v), b => b.AppendNull()).Build();
            case A.FloatType: return Fill(new FloatArray.Builder(), (b, v) => b.Append((float)v), b => b.AppendNull()).Build();
            case A.DoubleType: return Fill(new DoubleArray.Builder(), (b, v) => b.Append((double)v), b => b.AppendNull()).Build();
            case A.StringType: return Fill(new StringArray.Builder(), (b, v) => b.Append((string)v), b => b.AppendNull()).Build();
            case A.Decimal128Type d: return Fill(new Decimal128Array.Builder(d), (b, v) => b.Append((decimal)v), b => b.AppendNull()).Build();
            case A.Time64Type or A.TimestampType: // from their raw values
            {
                var raw = Build(A.Int64Type.Default, values).Data;
                return ArrowArrayFactory.BuildArray(new ArrayData(type, raw.Length, raw.NullCount, 0, raw.Buffers));
            }
            case Apache.Arrow.VariantType:
                return Fill(new VariantArray.Builder(), (b, v) => b.Append(Apache.Arrow.Scalars.Variant.VariantValue.FromInt32((int)v)), b => b.AppendNull()).Build();
            case A.StructType s:
            {
                var children = s.Fields.Select((f, i) => Build(f.DataType, values.Select(v => (v as object?[])?[i]).ToList())).ToList();
                return new StructArray(s, values.Count, children, Validity(values), values.Count(v => v is null));
            }
            case A.ListType l:
            {
                var elements = values.SelectMany(v => (object?[]?)v ?? []).ToList();
                return new ListArray(l, values.Count, Offsets(values), Build(l.ValueDataType, elements), Validity(values), values.Count(v => v is null));
            }
            case A.MapType m:
            {
                var entries = values.SelectMany(v => (object?[]?)v ?? []).Select(e => (System.Runtime.CompilerServices.ITuple)e!).ToList();
                var pairs = new StructArray((A.StructType)m.Fields[0].DataType, entries.Count,
                    [Build(m.KeyField.DataType, entries.Select(e => e[0]).ToList()), Build(m.ValueField.DataType, entries.Select(e => e[1]).ToList())],
                    ArrowBuffer.Empty, 0);
                return new MapArray(m, values.Count, Offsets(values), pairs, Validity(values), values.Count(v => v is null));
            }
            default:
                Assert.Empty(values);
                return ArrowCompute.MakeNullArray(type, 0);
        }

        TBuilder Fill<TBuilder>(TBuilder builder, Action<TBuilder, object> append, Action<TBuilder> appendNull)
        {
            foreach (var value in values)
            {
                if (value is null) appendNull(builder); else append(builder, value);
            }
            return builder;
        }
    }

    private static ArrowBuffer Validity(List<object?> values)
    {
        var bitmap = new ArrowBuffer.BitmapBuilder(values.Count);
        foreach (var value in values)
            bitmap.Append(value is not null);
        return bitmap.Build();
    }

    private static ArrowBuffer Offsets(List<object?> values)
    {
        var offsets = new ArrowBuffer.Builder<int>().Append(0);
        int at = 0;
        foreach (var value in values)
            offsets.Append(at += ((object?[]?)value)?.Length ?? 0);
        return offsets.Build();
    }

    /// <summary>The current schema, a field as <c>id:name type</c>, with <c>!</c> after a required one's name (or id).</summary>
    public static string Show(TableMetadata metadata) =>
        string.Join(", ", MergeOperation.CurrentSchema(metadata).Fields.Select(Show));

    private static string Show(NestedField f) => $"{f.Id}:{f.Name}{(f.IsRequired ? "!" : "")} {Show(f.Type)}";

    private static string Show(IcebergType type) => type switch
    {
        StructType s => $"struct<{string.Join(", ", s.Fields.Select(Show))}>",
        ListType l => $"list<{l.ElementId}{(l.ElementRequired ? "!" : "")}: {Show(l.ElementType)}>",
        MapType m => $"map<{m.KeyId}: {Show(m.KeyType)}, {m.ValueId}{(m.ValueRequired ? "!" : "")}: {Show(m.ValueType)}>",
        IntegerType => "int",
        _ => StoreAssignment.Describe(type),
    };

    /// <summary>The rows of the current snapshot, or <paramref name="branch"/>'s, under the current schema, in order of
    /// their first column: <c>1|a|{2,x}|[k=v]</c>.</summary>
    public static async Task<List<string>> ReadAsync(TableMetadata metadata, StorageResolver resolver, string? branch = null)
    {
        var scan = new TableScan(metadata, resolver);
        if (branch is not null)
            scan.UseRef(branch);
        var plan = await scan.PlanFilesAsync();
        var rows = new List<(long Id, string Row)>();
        await foreach (var batch in new IcebergTableReader(metadata, resolver).ReadAsync(plan, MergeOperation.CurrentSchema(metadata)))
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                {
                    string row = string.Join("|", batch.Arrays.Select(a => Text(a, i)));
                    rows.Add((long.Parse(row.Split('|')[0], CultureInfo.InvariantCulture), row));
                }
            }
        }
        return rows.OrderBy(r => r.Id).Select(r => r.Row).ToList();
    }

    public static string Text(object? value) => value switch
    {
        null => "null",
        decimal d => d.ToString("0.00", CultureInfo.InvariantCulture),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString()!,
    };

    public static string Cell(IArrowArray array, int i) => Text(array, i);

    private static string Text(IArrowArray array, int i)
    {
        if (array.IsNull(i))
            return "null";
        switch (array)
        {
            case Int32Array a: return Text(a.GetValue(i));
            case Int64Array a: return Text(a.GetValue(i));
            case FloatArray a: return Text(a.GetValue(i));
            case DoubleArray a: return Text(a.GetValue(i));
            case Decimal128Array a: return Text(a.GetValue(i));
            case Time64Array a: return Text(a.GetValue(i));
            case TimestampArray a: return Text(a.GetValue(i));
            case VariantArray a: return "variant " + Text(a.GetVariantValue(i).AsInt32());
            case StringArray a: return a.GetString(i);
            case StructArray a: return "{" + string.Join(",", a.Fields.Select(f => Text(f, i))) + "}";
            case MapArray a:
                return "[" + string.Join(",", Enumerable.Range(a.ValueOffsets[i], a.ValueOffsets[i + 1] - a.ValueOffsets[i])
                    .Select(e => $"{Text(a.Keys, e)}={Text(a.Values, e)}")) + "]";
            case ListArray a:
                return "[" + string.Join(",", Enumerable.Range(a.ValueOffsets[i], a.ValueOffsets[i + 1] - a.ValueOffsets[i])
                    .Select(e => Text(a.Values, e))) + "]";
            default: throw new NotSupportedException(array.GetType().Name);
        }
    }
}
