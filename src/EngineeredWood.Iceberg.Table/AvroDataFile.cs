// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using EngineeredWood.Avro;
using EngineeredWood.Avro.Schema;
using EngineeredWood.IO;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// An Avro data file (an object container file) as Iceberg Java writes one: its record fields carry Iceberg's
/// <c>field-id</c>, its arrays an <c>element-id</c>, and its maps a <c>key-id</c> and <c>value-id</c>. A map whose
/// keys are not strings is an array of records of a <c>key</c> and a <c>value</c> field, annotated with the
/// <c>map</c> logical type; it reads as an Arrow map. A variant is a record of a binary <c>metadata</c> and
/// <c>value</c> without field ids (the spec's mapping; Java also gives it the <c>variant</c> logical type), never shredded;
/// it reads as Arrow's variant.
/// </summary>
/// <remarks>
/// Avro has no row index, so every block is decoded; only the columns asked for are materialized. A timestamp reads as
/// the table types it, whatever the file's <c>adjust-to-utc</c> says, as Iceberg Java's Avro reader reads it.
/// </remarks>
internal sealed class AvroDataFile : IRowDataFile
{
    /// <summary>Rows per batch.</summary>
    internal const int BatchSize = 8192;

    private readonly IRandomAccessFile _file;

    private AvroDataFile(IRandomAccessFile file, Apache.Arrow.Schema schema)
    {
        _file = file;
        Schema = schema;
    }

    public Apache.Arrow.Schema Schema { get; }

    /// <summary>Opens the Avro data file <paramref name="file"/>, which the result takes over.</summary>
    /// <exception cref="InvalidDataException">The file is not an Avro object container file of records.</exception>
    public static async Task<AvroDataFile> OpenAsync(IRandomAccessFile file, string path, CancellationToken cancellationToken)
    {
        try
        {
            AvroRecordSchema writer;
            Apache.Arrow.Schema arrow;
            // The reader completes its stream when disposed: this one is for the header only.
            var stream = await RandomAccessFileStream.OpenAsync(file, ownsFile: false, cancellationToken).ConfigureAwait(false);
            await using (var reader = await new AvroReaderBuilder().BuildAsync(stream, cancellationToken).ConfigureAwait(false))
            {
                writer = reader.WriterSchema.Parsed as AvroRecordSchema
                    ?? throw new InvalidDataException($"Avro data file '{path}' does not hold records.");
                arrow = reader.Schema;
            }
            return new AvroDataFile(file, Annotate(arrow, writer, path));
        }
        catch
        {
            file.Dispose();
            throw;
        }
    }

    public async IAsyncEnumerable<RecordBatch> ReadAsync(
        IReadOnlyList<string> columns, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // With no column asked for, the reader skips every field and gives batches of no columns, of the rows' count.
        var stream = await RandomAccessFileStream.OpenAsync(_file, ownsFile: false, cancellationToken).ConfigureAwait(false);
        await using var reader = await new AvroReaderBuilder()
            .WithBatchSize(BatchSize)
            .WithProjection([.. columns])
            .BuildAsync(stream, cancellationToken)
            .ConfigureAwait(false);
        await foreach (var batch in reader.WithCancellation(cancellationToken).ConfigureAwait(false))
            yield return batch;
    }

    public RecordBatch Conform(RecordBatch batch) =>
        RowDataFiles.Conform(batch, Schema, (data, field, name) => RowDataFiles.Retype(data, field.DataType, name));

    public ValueTask DisposeAsync() => _file.DisposeAsync();

    /// <summary>The reader's Arrow schema with the ids <paramref name="writer"/> gives its fields.</summary>
    private static Apache.Arrow.Schema Annotate(Apache.Arrow.Schema arrow, AvroRecordSchema writer, string path)
    {
        var fields = new List<Field>(arrow.FieldsList.Count);
        foreach (var field in arrow.FieldsList)
        {
            var node = writer.Fields.First(f => f.Name == field.Name);
            fields.Add(Annotate(field, node.Schema, node.FieldId, path + "." + field.Name));
        }
        return new Apache.Arrow.Schema(fields, metadata: null);
    }

    private static Field Annotate(Field field, AvroSchemaNode node, int? id, string path)
    {
        node = Unwrap(node);
        var type = node is AvroRecordSchema record && IsVariant(record, id) && field.DataType is A.StructType
            ? Apache.Arrow.VariantType.Default
            : Annotate(field.DataType, node, path);
        return RowDataFiles.WithId(new Field(field.Name, type, field.IsNullable), id);
    }

    private static A.IArrowType Annotate(A.IArrowType type, AvroSchemaNode node, string path)
    {
        switch (type, node)
        {
            case (A.StructType st, AvroRecordSchema record):
            {
                // Empty records are left out of the Arrow struct: match the rest by name.
                var fields = st.Fields.Select(f =>
                {
                    var child = record.Fields.First(c => c.Name == f.Name);
                    return Annotate(f, child.Schema, child.FieldId, path + "." + f.Name);
                }).ToList();
                return new A.StructType(fields);
            }
            case (A.ListType list, AvroArraySchema array)
                when array.LogicalType == "map" && Unwrap(array.Items) is AvroRecordSchema entry
                    && list.ValueDataType is A.StructType { Fields.Count: 2 } pair:
            {
                var key = entry.Fields.FirstOrDefault(f => f.Name == "key");
                var value = entry.Fields.FirstOrDefault(f => f.Name == "value");
                if (key is null || value is null || pair.Fields[0].Name != "key" || pair.Fields[1].Name != "value")
                    throw new InvalidDataException(
                        $"Field '{path}' is an Avro array with the map logical type, but its items are not records of a " +
                        "key and a value.");
                return new A.MapType(
                    Annotate(pair.Fields[0], key.Schema, key.FieldId, path + ".key"),
                    Annotate(pair.Fields[1], value.Schema, value.FieldId, path + ".value"));
            }
            case (A.ListType list, AvroArraySchema array):
                return new A.ListType(Annotate(list.ValueField, array.Items, array.ElementId, path + ".element"));
            case (A.MapType map, AvroMapSchema avroMap):
                return new A.MapType(
                    RowDataFiles.WithId(map.KeyField, avroMap.KeyId),
                    Annotate(map.ValueField, avroMap.Values, avroMap.ValueId, path + ".value"));
            default:
                return type;
        }
    }

    /// <summary>
    /// Whether <paramref name="record"/> is a variant: one Java annotated with the <c>variant</c> logical type, or, in a
    /// field that carries an id (so a file Iceberg wrote, whose structs' fields all carry ids), a record of just a
    /// binary <c>metadata</c> and <c>value</c> without ids, as the spec maps a variant.
    /// </summary>
    private static bool IsVariant(AvroRecordSchema record, int? id)
    {
        if (record.LogicalType == "variant"
            || (record.Properties.TryGetValue("logicalType", out var logical)
                && logical.ValueKind == System.Text.Json.JsonValueKind.String && logical.GetString() == "variant"))
            return true;
        return id is not null
            && record.Fields.Count == 2
            && record.Fields.All(f => f.FieldId is null && Unwrap(f.Schema) is AvroPrimitiveSchema { Type: AvroType.Bytes, LogicalType: null })
            && record.Fields.Any(f => f.Name == "metadata") && record.Fields.Any(f => f.Name == "value");
    }

    private static AvroSchemaNode Unwrap(AvroSchemaNode node) =>
        node is AvroUnionSchema union && union.IsNullable(out var inner, out _) ? inner : node;
}
