// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.Parquet;
using S = EngineeredWood.Iceberg.PartitionStatisticsSchema;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// <para>Reads a table's partition-statistics files, as Iceberg Java 1.12's <c>PartitionStatisticsScan</c> does: the
/// file registered for exactly the snapshot asked for (there is no fallback to an ancestor's), in Parquet or Avro by
/// its name's extension, read as the table's current format version's schema
/// (<see cref="PartitionStatisticsSchema.For(TableMetadata)"/>). A file written before an upgrade to format version 3 reads with
/// <see cref="PartitionStatistics.DvCount"/> 0, its initial default.</para>
/// <para>Iceberg uses these files for nothing when planning: they are for engines and users that want a table's
/// per-partition counts without reading its manifests.</para>
/// </summary>
public static class PartitionStatisticsFiles
{
    /// <summary>
    /// The partition statistics of snapshot <paramref name="snapshotId"/> (the current one when null), or none when no
    /// file is registered for it or the table has no snapshot.
    /// </summary>
    /// <exception cref="ArgumentException">The table has no snapshot <paramref name="snapshotId"/>.</exception>
    /// <exception cref="InvalidOperationException">The table is not partitioned.</exception>
    /// <exception cref="NotSupportedException">The file's name says neither Parquet nor Avro.</exception>
    public static async Task<IReadOnlyList<PartitionStatistics>> ReadAsync(
        TableMetadata metadata, StorageResolver resolver, long? snapshotId = null, CancellationToken cancellationToken = default)
    {
        if (metadata is null) throw new ArgumentNullException(nameof(metadata));
        if (resolver is null) throw new ArgumentNullException(nameof(resolver));
        long id;
        if (snapshotId is { } requested)
        {
            if (!metadata.Snapshots.Any(s => s.SnapshotId == requested))
                throw new ArgumentException($"Cannot find snapshot with ID {requested}", nameof(snapshotId));
            id = requested;
        }
        else if (metadata.CurrentSnapshotId is { } current and not -1)
        {
            id = current;
        }
        else
        {
            return [];
        }

        if (metadata.PartitionStatistics?.FirstOrDefault(f => f.SnapshotId == id) is not { } file)
            return [];
        return await ReadFileAsync(
            new LocationFileSystem(resolver), file.StatisticsPath, S.For(metadata), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Reads one partition-statistics file as <paramref name="schema"/>.</summary>
    internal static async Task<List<PartitionStatistics>> ReadFileAsync(
        ITableFileSystem fs, string path, Schema schema, CancellationToken cancellationToken)
    {
        switch (FormatOf(path))
        {
            case FileFormat.Avro:
            {
                var data = await fs.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
                return PartitionStatisticsAvro.Decode(data, schema, path);
            }
            case FileFormat.Parquet:
                return await ReadParquetAsync(fs, path, schema, cancellationToken).ConfigureAwait(false);
            default:
                throw new NotSupportedException($"Unable to determine format of file: {path}");
        }
    }

    /// <summary>
    /// Writes <paramref name="rows"/> as <paramref name="schema"/> to <paramref name="path"/>, in
    /// <paramref name="format"/>, and returns the file's size.
    /// </summary>
    internal static async Task<long> WriteFileAsync(
        ITableFileSystem fs, string path, FileFormat format, Schema schema, IReadOnlyList<PartitionStatistics> rows,
        CancellationToken cancellationToken)
    {
        if (format == FileFormat.Avro)
        {
            var bytes = PartitionStatisticsAvro.Encode(schema, rows);
            await fs.WriteAllBytesAsync(path, bytes, cancellationToken).ConfigureAwait(false);
            return bytes.Length;
        }

        // Java's InternalData writer takes none of the table's write.parquet.* properties: its defaults are used here.
        var options = IcebergDataFileWriter.ParquetOptions(new Dictionary<string, string>());
        await using var writer = new RollingParquetWriter(fs, () => path, options, long.MaxValue, fileClosed: null, retainFiles: true);
        using (var batch = ToBatch(schema, rows))
            await writer.WriteAsync(new WriteSchema(schema).Conform(batch), cancellationToken).ConfigureAwait(false);
        var files = await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        return files.Count == 1
            ? files[0].Size
            : throw new InvalidOperationException($"Writing '{path}' produced {files.Count} files; expected one.");
    }

    /// <summary>The format a partition-statistics file is in, by its name's extension (Java's <c>FileFormat.fromFileName</c>).</summary>
    internal static FileFormat? FormatOf(string path)
    {
        string name = path.Substring(path.LastIndexOf('/') + 1);
        if (name.EndsWith(".parquet", StringComparison.OrdinalIgnoreCase)) return FileFormat.Parquet;
        if (name.EndsWith(".avro", StringComparison.OrdinalIgnoreCase)) return FileFormat.Avro;
        if (name.EndsWith(".orc", StringComparison.OrdinalIgnoreCase)) return FileFormat.Orc;
        return null;
    }

    // One Arrow decimal type per Iceberg decimal, whatever physical type the writer stored it in (as the table reader).
    private static readonly ParquetReadOptions ReadOptions = new() { DecimalOutput = DecimalOutputKind.Decimal128 };

    private static async Task<List<PartitionStatistics>> ReadParquetAsync(
        ITableFileSystem fs, string path, Schema schema, CancellationToken cancellationToken)
    {
        var file = await fs.OpenReadAsync(path, cancellationToken).ConfigureAwait(false);
        using var reader = new ParquetFileReader(file, ownsFile: true, ReadOptions);
        var projection = new FileProjection(
            schema.Fields, new Dictionary<int, PartitionValue>(),
            await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false), mapping: null);
        var partitionType = (StructType)schema.Fields[0].Type;
        var rows = new List<PartitionStatistics>();
        await foreach (var read in reader.ReadAllAsync(ColumnSelection.ByNames(projection.ReadColumns), cancellationToken)
                           .ConfigureAwait(false))
        {
            using var batch = projection.Project(read);
            var partition = (StructArray)batch.Column(0);
            for (int i = 0; i < batch.Length; i++)
            {
                var values = new PartitionValue[partitionType.Fields.Count];
                for (int f = 0; f < values.Length; f++)
                {
                    var field = partitionType.Fields[f];
                    values[f] = new PartitionValue(field.Id, field.Name, field.Type, ValueAt(partition.Fields[f], i, field.Type));
                }

                // A field every format version requires; the delete counts were optional before v3, so a file of
                // v2 holds no value for them, and they read as 0.
                int Missing(string name) =>
                    throw new InvalidDataException($"Partition statistics file '{path}' has a row with no {name}.");
                long? Long(int id) => Column(batch, schema, id) is Int64Array a ? a.GetValue(i) : null;
                int? Int(int id) => Column(batch, schema, id) is Int32Array a ? a.GetValue(i) : null;
                rows.Add(new PartitionStatistics(
                    new PartitionData(values),
                    Int(S.SpecIdId) ?? Missing("spec_id"),
                    Long(S.DataRecordCountId) ?? Missing("data_record_count"), Int(S.DataFileCountId) ?? Missing("data_file_count"),
                    Long(S.TotalDataFileSizeInBytesId) ?? Missing("total_data_file_size_in_bytes"),
                    Long(S.PositionDeleteRecordCountId) ?? 0, Int(S.PositionDeleteFileCountId) ?? 0,
                    Long(S.EqualityDeleteRecordCountId) ?? 0, Int(S.EqualityDeleteFileCountId) ?? 0,
                    Long(S.TotalRecordCountId), Long(S.LastUpdatedAtId), Long(S.LastUpdatedSnapshotIdId),
                    Int(S.DvCountId) ?? 0));
            }
        }
        return rows;
    }

    private static IArrowArray? Column(RecordBatch batch, Schema schema, int id)
    {
        for (int i = 0; i < schema.Fields.Count; i++)
        {
            if (schema.Fields[i].Id == id)
                return batch.Column(i);
        }
        return null;
    }

    /// <summary>The rows as one batch of <paramref name="schema"/>'s Arrow form.</summary>
    private static RecordBatch ToBatch(Schema schema, IReadOnlyList<PartitionStatistics> rows)
    {
        var arrowSchema = IcebergArrowSchema.ToArrowSchema(schema);
        var columns = new IArrowArray[schema.Fields.Count];
        for (int c = 0; c < columns.Length; c++)
        {
            var field = schema.Fields[c];
            columns[c] = field.Id switch
            {
                S.PartitionId => PartitionColumn((StructType)field.Type, (Apache.Arrow.Types.StructType)arrowSchema.FieldsList[c].DataType, rows),
                S.SpecIdId => Ints(rows, r => r.SpecId),
                S.DataRecordCountId => Longs(rows, r => r.DataRecordCount),
                S.DataFileCountId => Ints(rows, r => r.DataFileCount),
                S.TotalDataFileSizeInBytesId => Longs(rows, r => r.TotalDataFileSizeInBytes),
                S.PositionDeleteRecordCountId => Longs(rows, r => r.PositionDeleteRecordCount),
                S.PositionDeleteFileCountId => Ints(rows, r => r.PositionDeleteFileCount),
                S.EqualityDeleteRecordCountId => Longs(rows, r => r.EqualityDeleteRecordCount),
                S.EqualityDeleteFileCountId => Ints(rows, r => r.EqualityDeleteFileCount),
                S.TotalRecordCountId => Longs(rows, r => r.TotalRecordCount),
                S.LastUpdatedAtId => Longs(rows, r => r.LastUpdatedAt),
                S.LastUpdatedSnapshotIdId => Longs(rows, r => r.LastUpdatedSnapshotId),
                S.DvCountId => Ints(rows, r => r.DvCount),
                var id => throw new InvalidOperationException($"No value for partition statistics field {id}."),
            };
        }
        return new RecordBatch(arrowSchema, columns, rows.Count);
    }

    private static IArrowArray PartitionColumn(StructType type, Apache.Arrow.Types.StructType arrowType, IReadOnlyList<PartitionStatistics> rows)
    {
        var children = new IArrowArray[type.Fields.Count];
        for (int f = 0; f < children.Length; f++)
        {
            var field = type.Fields[f];
            var values = new object?[rows.Count];
            for (int r = 0; r < values.Length; r++)
                rows[r].Partition.TryGetValue(field.Id, out values[r]);
            children[f] = ArrowArrayFactory.BuildArray(ConstantArrays.Values(field.Type, values));
        }
        return new StructArray(arrowType, rows.Count, children, ArrowBuffer.Empty, nullCount: 0);
    }

    private static Int32Array Ints(IReadOnlyList<PartitionStatistics> rows, Func<PartitionStatistics, int> value)
    {
        var builder = new Int32Array.Builder();
        foreach (var row in rows)
            builder.Append(value(row));
        return builder.Build();
    }

    private static Int64Array Longs(IReadOnlyList<PartitionStatistics> rows, Func<PartitionStatistics, long?> value)
    {
        var builder = new Int64Array.Builder();
        foreach (var row in rows)
        {
            if (value(row) is { } v)
                builder.Append(v);
            else
                builder.AppendNull();
        }
        return builder.Build();
    }

    /// <summary>The value at <paramref name="index"/> of <paramref name="array"/>, in <paramref name="type"/>'s physical
    /// form (as <see cref="PartitionData"/> holds it), or null.</summary>
    private static object? ValueAt(IArrowArray array, int index, IcebergType type)
    {
        if (array.IsNull(index))
            return null;
        switch (type)
        {
            case BooleanType: return ((BooleanArray)array).GetValue(index);
            case IntegerType or DateType: return ((PrimitiveArray<int>)array).GetValue(index);
            case LongType or TimeType or TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType:
                return ((PrimitiveArray<long>)array).GetValue(index);
            case FloatType: return ((FloatArray)array).GetValue(index);
            case DoubleType: return ((DoubleArray)array).GetValue(index);
            case StringType: return ((StringArray)array).GetString(index);
            case BinaryType: return ((BinaryArray)array).GetBytes(index).ToArray();
            case UuidType: return IcebergAvroTypes.GuidFromBigEndian(((Apache.Arrow.Arrays.FixedSizeBinaryArray)array).GetBytes(index).ToArray());
            case FixedType: return ((Apache.Arrow.Arrays.FixedSizeBinaryArray)array).GetBytes(index).ToArray();
            case DecimalType:
            {
                var decimals = (Decimal128Array)array;
                var bytes = decimals.ValueBuffer.Span.Slice((decimals.Offset + index) * 16, 16).ToArray();
                return new BigInteger(bytes); // little-endian two's complement
            }
            default:
                throw new NotSupportedException($"A partition value of type {type} cannot be read here.");
        }
    }
}
