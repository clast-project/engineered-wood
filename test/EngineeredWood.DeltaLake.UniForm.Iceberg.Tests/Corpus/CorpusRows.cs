// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Corpus;

using System.Globalization;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

/// <summary>
/// <para>Compares a corpus table's expected rows (<c>expected-rows.json</c>, which delta-spark read) with rows an Iceberg
/// reader returned, as text: each row its columns in name order, each value in one form both sides can produce
/// exactly.</para>
///
/// <para>The generator writes integers as JSON numbers, floating-point values as Python's <c>repr</c> in a string
/// (<c>"nan"</c>, <c>"-0.0"</c>), decimals as plain text, binary as base64, a date as its days since the epoch, a timestamp
/// as its microseconds since the epoch, a struct as an object, a list as an array and a map as an array of
/// <c>[key, value]</c>. A JSON value is read by the Arrow type of the column the reader returned, so a column whose type
/// the reader got wrong shows as a difference, not as a parse failure. Floating-point values compare by their bits
/// (NaN as one value), so <c>-0.0</c> and <c>0.0</c> differ.</para>
/// </summary>
internal static class CorpusRows
{
    /// <summary>The expected rows, as text, sorted, each column typed by <paramref name="schema"/> (the reader's);
    /// <paramref name="rename"/> maps an expected column name onto the reader's.</summary>
    public static List<string> Expected(
        IEnumerable<JsonElement> rows, Apache.Arrow.Schema schema, IReadOnlyDictionary<string, string>? rename = null)
    {
        var result = new List<string>();
        foreach (var row in rows)
        {
            var text = new StringBuilder();
            foreach (var property in row.EnumerateObject()
                         .Select(p => (Name: rename is not null && rename.TryGetValue(p.Name, out string? to) ? to : p.Name, p.Value))
                         .OrderBy(p => p.Name, StringComparer.Ordinal))
            {
                var field = schema.FieldsList.FirstOrDefault(f => f.Name == property.Name);
                text.Append(property.Name).Append('=')
                    .Append(field is null ? "(no such column read)" : FromJson(property.Value, field.DataType)).Append(';');
            }

            result.Add(text.ToString());
        }

        result.Sort(StringComparer.Ordinal);
        return result;
    }

    /// <summary>A batch's rows as text, in the form <see cref="Expected"/> gives.</summary>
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
                text.Append(name).Append('=').Append(FromArrow(array, row)).Append(';');
            yield return text.ToString();
        }
    }

    // ── From the expected JSON ──

    private static string FromJson(JsonElement value, IArrowType type)
    {
        if (value.ValueKind == JsonValueKind.Null)
            return "null";
        switch (type)
        {
            case BooleanType:
                return value.GetBoolean() ? "true" : "false";
            case Int8Type or Int16Type or Int32Type or Int64Type:
                return value.GetInt64().ToString(CultureInfo.InvariantCulture);
            case FloatType:
                return Bits((float)ParsePythonFloat(value.GetString()!));
            case DoubleType:
                return Bits(ParsePythonFloat(value.GetString()!));
            case Decimal128Type or Decimal256Type:
            case StringType:
                return Quote(value.GetString()!);
            case BinaryType:
                return value.GetString()!;
            case Date32Type:
                return value.GetInt32().ToString(CultureInfo.InvariantCulture);
            case TimestampType:
                return value.GetInt64().ToString(CultureInfo.InvariantCulture) + "us";
            case StructType s:
                return "{" + string.Join(",", s.Fields.OrderBy(f => f.Name, StringComparer.Ordinal)
                    .Select(f => f.Name + ":" + (value.TryGetProperty(f.Name, out var v) ? FromJson(v, f.DataType) : "(missing)"))) + "}";
            case MapType m:
                return "[" + string.Join(",", value.EnumerateArray().Select(e =>
                    "(" + FromJson(e[0], m.KeyField.DataType) + "," + FromJson(e[1], m.ValueField.DataType) + ")")) + "]";
            case ListType l:
                return "[" + string.Join(",", value.EnumerateArray().Select(e => FromJson(e, l.ValueDataType))) + "]";
            default:
                throw new NotSupportedException($"No expected-row form for {type.Name}.");
        }
    }

    /// <summary>A float Python's <c>repr</c> wrote. The sign of a zero is taken from the text: .NET Framework parses
    /// <c>-0.0</c> as +0.</summary>
    private static double ParsePythonFloat(string text) => text switch
    {
        "nan" => double.NaN,
        "inf" => double.PositiveInfinity,
        "-inf" => double.NegativeInfinity,
        _ when text.StartsWith("-", StringComparison.Ordinal) && double.Parse(text, CultureInfo.InvariantCulture) == 0 => -0.0,
        _ => double.Parse(text, CultureInfo.InvariantCulture),
    };

    // ── From an Iceberg reader's Arrow ──

    private static string FromArrow(IArrowArray array, int i)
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
            FloatArray a => Bits(a.GetValue(i)!.Value),
            DoubleArray a => Bits(a.GetValue(i)!.Value),
            Decimal128Array a => Quote(a.GetSqlDecimal(i)!.Value.ToString()),
            StringArray a => Quote(a.GetString(i)),
            BinaryArray a => Convert.ToBase64String(a.GetBytes(i).ToArray()),
            Date32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
            TimestampArray a => Micros(a, i).ToString(CultureInfo.InvariantCulture) + "us",
            StructArray a => "{" + string.Join(",", ((StructType)a.Data.DataType).Fields
                .Select((f, index) => (f.Name, index))
                .OrderBy(f => f.Name, StringComparer.Ordinal)
                .Select(f => f.Name + ":" + FromArrow(a.Fields[f.index], i))) + "}",
            MapArray a => "[" + string.Join(",", Enumerable.Range(a.ValueOffsets[i], a.ValueOffsets[i + 1] - a.ValueOffsets[i])
                .Select(j => "(" + FromArrow(a.Keys, j) + "," + FromArrow(a.Values, j) + ")")) + "]",
            ListArray a => "[" + string.Join(",", Enumerable.Range(a.ValueOffsets[i], a.ValueOffsets[i + 1] - a.ValueOffsets[i])
                .Select(j => FromArrow(a.Values, j))) + "]",
            _ => throw new NotSupportedException($"No expected-row form for {array.GetType().Name}."),
        };
    }

    private static long Micros(TimestampArray array, int i)
    {
        long value = array.Values[i];
        return ((TimestampType)array.Data.DataType).Unit switch
        {
            TimeUnit.Second => value * 1_000_000,
            TimeUnit.Millisecond => value * 1_000,
            TimeUnit.Microsecond => value,
            _ => Math.DivRem(value, 1_000, out long rest) is long micros && rest == 0
                ? micros
                : throw new InvalidOperationException($"timestamp {value}ns has no exact microseconds"),
        };
    }

    private static string Bits(double value) => double.IsNaN(value)
        ? "NaN"
        : BitConverter.DoubleToInt64Bits(value).ToString("X16", CultureInfo.InvariantCulture) + "(" + value.ToString("R", CultureInfo.InvariantCulture) + ")";

    private static string Quote(string value) => "'" + value + "'";
}
