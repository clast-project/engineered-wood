// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Avro;
using EngineeredWood.Avro.Container;
using EngineeredWood.Avro.Encoding;
using EngineeredWood.Avro.Schema;
using EngineeredWood.Buffers;
using S = EngineeredWood.Iceberg.PartitionStatisticsSchema;

namespace EngineeredWood.Iceberg.Manifest;

/// <summary>
/// Partition-statistics files in Avro: the format Iceberg Java writes them in when <c>write.format.default</c> is
/// <c>avro</c>. Fields are matched by <c>field-id</c>, as Java reads them.
/// </summary>
internal static class PartitionStatisticsAvro
{
    /// <summary>The rows as an Avro object container file of <paramref name="schema"/>.</summary>
    public static byte[] Encode(Schema schema, IReadOnlyList<PartitionStatistics> rows)
    {
        var avro = ManifestAvroSchemas.PartitionStatistics(schema);
        var partitionField = avro.Fields.Single(f => f.FieldId == S.PartitionId);
        var partitionSchema = (AvroRecordSchema)partitionField.Schema;
        var partitionType = (StructType)schema.Fields.Single(f => f.Id == S.PartitionId).Type;

        var buffer = new GrowableBuffer();
        var w = new AvroBinaryWriter(buffer);
        foreach (var row in rows)
        {
            var partition = new object?[partitionType.Fields.Count];
            for (int i = 0; i < partition.Length; i++)
            {
                var field = partitionType.Fields[i];
                row.Partition.TryGetValue(field.Id, out var value);
                partition[i] = IcebergAvroTypes.ToAvro(value, field.Type);
            }

            var values = new object?[avro.Fields.Count];
            for (int i = 0; i < values.Length; i++)
            {
                values[i] = avro.Fields[i].FieldId switch
                {
                    S.PartitionId => new AvroRecordValue(partitionSchema, partition),
                    S.SpecIdId => row.SpecId,
                    S.DataRecordCountId => row.DataRecordCount,
                    S.DataFileCountId => row.DataFileCount,
                    S.TotalDataFileSizeInBytesId => row.TotalDataFileSizeInBytes,
                    S.PositionDeleteRecordCountId => row.PositionDeleteRecordCount,
                    S.PositionDeleteFileCountId => row.PositionDeleteFileCount,
                    S.EqualityDeleteRecordCountId => row.EqualityDeleteRecordCount,
                    S.EqualityDeleteFileCountId => row.EqualityDeleteFileCount,
                    S.TotalRecordCountId => row.TotalRecordCount,
                    S.LastUpdatedAtId => row.LastUpdatedAt,
                    S.LastUpdatedSnapshotIdId => row.LastUpdatedSnapshotId,
                    S.DvCountId => row.DvCount,
                    var id => throw new InvalidOperationException($"No value for partition statistics field {id}."),
                };
            }
            AvroDatum.Write(w, avro, new AvroRecordValue(avro, values));
        }

        var ms = new MemoryStream();
        using (var writer = new OcfWriter(ms, AvroCodec.Null))
        {
            writer.WriteHeader(avro, new Dictionary<string, byte[]>());
            if (rows.Count > 0)
                writer.WriteBlock(w.WrittenSpan, rows.Count);
        }
        return ms.ToArray();
    }

    /// <summary>
    /// The rows of an Avro partition-statistics file, read as <paramref name="schema"/> (the table's current one): a
    /// field the file lacks takes its initial default (<c>dv_count</c> 0), else null, else 0 for a count.
    /// </summary>
    public static List<PartitionStatistics> Decode(byte[] data, Schema schema, string path)
    {
        var partitionType = (StructType)schema.Fields.Single(f => f.Id == S.PartitionId).Type;
        using var stream = new MemoryStream(data);
        using var reader = OcfReader.Open(stream);
        var avro = reader.WriterSchema;
        var top = Ids(avro);
        int partitionIndex = Array.IndexOf(top, S.PartitionId);
        if (partitionIndex < 0 || Unwrap(avro.Fields[partitionIndex].Schema) is not AvroRecordSchema partitionSchema)
            throw new InvalidDataException($"Partition statistics file '{path}' has no partition record (field-id {S.PartitionId}).");
        var partitionIds = Ids(partitionSchema);

        var rows = new List<PartitionStatistics>();
        while (reader.ReadBlock() is { } block)
        {
            var br = new AvroBinaryReader(block.data.Span);
            for (long n = 0; n < block.objectCount; n++)
            {
                var record = (AvroRecordValue)AvroDatum.Read(ref br, avro)!;
                var partitionRecord = record.Values[partitionIndex] as AvroRecordValue
                    ?? throw new InvalidDataException($"Partition statistics file '{path}' has a row with a null partition.");
                var values = new PartitionValue[partitionType.Fields.Count];
                for (int i = 0; i < values.Length; i++)
                {
                    var field = partitionType.Fields[i];
                    int at = Array.IndexOf(partitionIds, field.Id);
                    object? value = at < 0 ? null : IcebergAvroTypes.ToPhysical(partitionRecord.Values[at], field.Type);
                    values[i] = new PartitionValue(field.Id, field.Name, field.Type, value);
                }

                object? Get(int id)
                {
                    int at = Array.IndexOf(top, id);
                    return at < 0 ? null : record.Values[at];
                }
                // A field every format version requires; the delete counts were optional before v3, so a file of
                // v2 holds no value for them, and they read as 0.
                object Required(int id, string name) => Get(id)
                    ?? throw new InvalidDataException($"Partition statistics file '{path}' has a row with no {name}.");
                long Long(int id) => Get(id) is { } v ? Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture) : 0;
                int Int(int id) => Get(id) is { } v ? Convert.ToInt32(v, System.Globalization.CultureInfo.InvariantCulture) : 0;
                long? OptionalLong(int id) => Get(id) is { } v ? Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture) : null;

                rows.Add(new PartitionStatistics(
                    new PartitionData(values),
                    Convert.ToInt32(Required(S.SpecIdId, "spec_id"), System.Globalization.CultureInfo.InvariantCulture),
                    Convert.ToInt64(Required(S.DataRecordCountId, "data_record_count"), System.Globalization.CultureInfo.InvariantCulture),
                    Convert.ToInt32(Required(S.DataFileCountId, "data_file_count"), System.Globalization.CultureInfo.InvariantCulture),
                    Convert.ToInt64(Required(S.TotalDataFileSizeInBytesId, "total_data_file_size_in_bytes"), System.Globalization.CultureInfo.InvariantCulture),
                    Long(S.PositionDeleteRecordCountId), Int(S.PositionDeleteFileCountId),
                    Long(S.EqualityDeleteRecordCountId), Int(S.EqualityDeleteFileCountId),
                    OptionalLong(S.TotalRecordCountId), OptionalLong(S.LastUpdatedAtId), OptionalLong(S.LastUpdatedSnapshotIdId),
                    Int(S.DvCountId)));
            }
            if (!br.IsEmpty)
                throw new InvalidDataException(
                    $"Partition statistics file '{path}' has a block with {br.Remaining} bytes left after its {block.objectCount} records.");
        }
        return rows;
    }

    private static int[] Ids(AvroRecordSchema schema) =>
        schema.Fields.Select(f => f.FieldId ?? -1).ToArray();

    private static AvroSchemaNode Unwrap(AvroSchemaNode node) =>
        node is AvroUnionSchema u && u.IsNullable(out var inner, out _) ? inner : node;
}
