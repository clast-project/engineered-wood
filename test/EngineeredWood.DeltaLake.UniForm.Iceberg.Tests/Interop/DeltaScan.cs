// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Interop;

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Operations.Shredding;
using Apache.Arrow.Operations.VariantJson;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// EW's read of a Delta table in the shape the Iceberg reader drivers report a scan in (<see cref="ScanRows"/>):
/// columns with pyarrow's type names, and rows of JSON-native values, timestamps and dates as integers. Each type is
/// the one the Iceberg schema converts it to, which is what a reader of the Iceberg table reports: Delta's
/// <c>byte</c> and <c>short</c> are Iceberg <c>int</c>s, and a timestamp is in microseconds whatever unit the Arrow
/// read carries.
/// </summary>
internal static class DeltaScan
{
    public static Task<ScanRows> RowsAsync(DeltaTable table, Predicate? filter = null) =>
        RowsAsync(table.ReadAllAsync(null, filter));

    /// <summary>The rows of <paramref name="table"/> as of <paramref name="version"/>.</summary>
    public static Task<ScanRows> RowsAtVersionAsync(DeltaTable table, long version) =>
        RowsAsync(table.ReadAtVersionAsync(version));

    private static async Task<ScanRows> RowsAsync(IAsyncEnumerable<RecordBatch> read)
    {
        var batches = new List<RecordBatch>();
        await foreach (var batch in read)
            batches.Add(batch);

        using var json = new MemoryStream();
        using (var writer = new Utf8JsonWriter(json))
        {
            writer.WriteStartObject();
            writer.WriteStartArray("columns");
            // An empty read has no batch to take the columns from; its rows compare all the same.
            foreach (var field in batches.Count > 0 ? batches[0].Schema.FieldsList : [])
            {
                writer.WriteStartObject();
                writer.WriteString("name", field.Name);
                writer.WriteString("type", TypeName(field.DataType));
                writer.WriteEndObject();
            }

            writer.WriteEndArray();
            writer.WriteStartArray("rows");
            foreach (var batch in batches)
            {
                for (int row = 0; row < batch.Length; row++)
                {
                    writer.WriteStartArray();
                    for (int c = 0; c < batch.ColumnCount; c++)
                        WriteValue(writer, batch.Column(c), row);
                    writer.WriteEndArray();
                }
            }

            writer.WriteEndArray();
            writer.WriteEndObject();
        }

        using var doc = JsonDocument.Parse(json.ToArray());
        return ScanRows.From(doc.RootElement.Clone());
    }

    /// <summary>An Arrow type, as Iceberg converts it, in pyarrow's spelling.</summary>
    private static string TypeName(IArrowType type) => type switch
    {
        Int8Type or Int16Type or Int32Type => "int32",
        Int64Type => "int64",
        FloatType => "float",
        DoubleType => "double",
        BooleanType => "bool",
        StringType or StringViewType or LargeStringType => "string",
        BinaryType or LargeBinaryType => "binary",
        Date32Type => "date32[day]",
        VariantType => "variant",
        TimestampType t => t.Timezone is null ? "timestamp[us]" : "timestamp[us, tz=UTC]",
        Decimal128Type d => $"decimal128({d.Precision}, {d.Scale})",
        MapType m => $"map<{TypeName(m.KeyField.DataType)}, {TypeName(m.ValueField.DataType)}>",
        ListType l => $"list<element: {TypeName(l.ValueDataType)}>",
        StructType s => "struct<" + string.Join(", ", s.Fields.Select(f => $"{f.Name}: {TypeName(f.DataType)}")) + ">",
        _ => throw new NotSupportedException($"No reader-tier spelling for {type.Name}; add one."),
    };

    private static void WriteValue(Utf8JsonWriter writer, IArrowArray array, int row)
    {
        if (array.IsNull(row))
        {
            writer.WriteNullValue();
            return;
        }

        switch (array)
        {
            case Int8Array a: writer.WriteNumberValue(a.GetValue(row)!.Value); break;
            case Int16Array a: writer.WriteNumberValue(a.GetValue(row)!.Value); break;
            case Int32Array a: writer.WriteNumberValue(a.GetValue(row)!.Value); break;
            case Int64Array a: writer.WriteNumberValue(a.GetValue(row)!.Value); break;
            case FloatArray a: writer.WriteNumberValue(a.GetValue(row)!.Value); break;
            case DoubleArray a: writer.WriteNumberValue(a.GetValue(row)!.Value); break;
            case BooleanArray a: writer.WriteBooleanValue(a.GetValue(row)!.Value); break;
            case StringArray a: writer.WriteStringValue(a.GetString(row)); break;
            case Date32Array a: writer.WriteNumberValue(a.Values[row]); break;
            case TimestampArray a:
            {
                var unit = ((TimestampType)a.Data.DataType).Unit;
                long value = a.Values[row];
                writer.WriteNumberValue(unit switch
                {
                    TimeUnit.Second => value * 1_000_000,
                    TimeUnit.Millisecond => value * 1_000,
                    TimeUnit.Microsecond => value,
                    _ => throw new NotSupportedException("A Delta read has no nanosecond timestamps."),
                });
                break;
            }

            case VariantArray a:
                writer.WriteStringValue(VariantJsonWriter.ToJson(a.GetLogicalVariantValue(row), indented: false));
                break;
            case Decimal128Array a: writer.WriteStringValue(a.GetSqlDecimal(row)!.Value.ToString()); break;
            case MapArray m:
            {
                writer.WriteStartArray();
                for (int i = m.ValueOffsets[row]; i < m.ValueOffsets[row + 1]; i++)
                {
                    writer.WriteStartArray();
                    WriteValue(writer, m.Keys, i);
                    WriteValue(writer, m.Values, i);
                    writer.WriteEndArray();
                }

                writer.WriteEndArray();
                break;
            }

            case ListArray l:
            {
                writer.WriteStartArray();
                for (int i = l.ValueOffsets[row]; i < l.ValueOffsets[row + 1]; i++)
                    WriteValue(writer, l.Values, i);
                writer.WriteEndArray();
                break;
            }

            case StructArray s:
            {
                writer.WriteStartObject();
                var type = (StructType)s.Data.DataType;
                for (int f = 0; f < type.Fields.Count; f++)
                {
                    writer.WritePropertyName(type.Fields[f].Name);
                    WriteValue(writer, s.Fields[f], row);
                }

                writer.WriteEndObject();
                break;
            }

            default:
                throw new NotSupportedException($"No reader-tier value for {array.Data.DataType.Name}; add one.");
        }
    }
}
