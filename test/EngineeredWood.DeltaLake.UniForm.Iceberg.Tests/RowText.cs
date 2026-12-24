// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using System.Globalization;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Operations.VariantJson;

/// <summary>
/// A batch's rows as text, one string per row with its columns in name order, so that a Delta read and an Iceberg
/// read compare as sets of rows whatever their column order and integer widths.
/// </summary>
internal static class RowText
{
    public static IEnumerable<string> Of(RecordBatch batch)
    {
        var columns = Enumerable.Range(0, batch.ColumnCount)
            .Select(i => (Name: batch.Schema.GetFieldByIndex(i).Name, Array: batch.Column(i)))
            .OrderBy(c => c.Name, StringComparer.Ordinal)
            .ToList();
        for (int row = 0; row < batch.Length; row++)
        {
            var text = new StringBuilder();
            foreach (var (name, array) in columns)
                text.Append(name).Append('=').Append(Value(array, row)).Append(';');
            yield return text.ToString();
        }
    }

    private static string Value(IArrowArray array, int i)
    {
        if (array.IsNull(i))
            return "null";
        return array switch
        {
            BooleanArray a => a.GetValue(i)!.Value ? "true" : "false",
            Int8Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            Int16Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            Int32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            Int64Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            FloatArray a => a.GetValue(i)!.Value.ToString("R", CultureInfo.InvariantCulture),
            DoubleArray a => a.GetValue(i)!.Value.ToString("R", CultureInfo.InvariantCulture),
            StringArray a => "'" + a.GetString(i) + "'",
            BinaryArray a => Convert.ToBase64String(a.GetBytes(i).ToArray()),
            Date32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            TimestampArray a => a.GetTimestamp(i)!.Value.UtcTicks.ToString(CultureInfo.InvariantCulture),
            Decimal128Array a => a.GetSqlDecimal(i)!.Value.ToString(),
            // Tagged, so that a variant holding a JSON null is not taken for a null variant.
            VariantArray a => "variant:" + VariantJsonWriter.ToJson(a.GetLogicalVariantValue(i), indented: false),
            MapArray a => "{" + Entries(a, i) + "}",
            ListArray a => "[" + string.Join(",", Range(a.ValueOffsets[i], a.ValueOffsets[i + 1]).Select(j => Value(a.Values, j))) + "]",
            StructArray a => "(" + string.Join(",", Enumerable.Range(0, a.Fields.Count)
                .Select(f => ((Apache.Arrow.Types.StructType)a.Data.DataType).Fields[f].Name + ":" + Value(a.Fields[f], i))) + ")",
            _ => throw new NotSupportedException($"No text for {array.GetType().Name}."),
        };
    }

    private static string Entries(MapArray map, int i)
    {
        var parts = new List<string>();
        for (int j = map.ValueOffsets[i]; j < map.ValueOffsets[i + 1]; j++)
            parts.Add(Value(map.Keys, j) + ":" + Value(map.Values, j));
        return string.Join(",", parts);
    }

    private static IEnumerable<int> Range(int from, int to) => Enumerable.Range(from, to - from);
}
