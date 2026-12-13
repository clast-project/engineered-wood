// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>One row of a partition-statistics file: the files and records of one partition of one partition spec, in a
/// snapshot, as Iceberg Java 1.12's <c>PartitionStatistics</c> holds them.</para>
/// <para>A row counts the live files of the snapshot's manifests: data files, position-delete files, deletion vectors
/// and equality-delete files. A deletion vector counts towards <see cref="PositionDeleteRecordCount"/> and
/// <see cref="DvCount"/>, not <see cref="PositionDeleteFileCount"/>, as in Java.</para>
/// </summary>
/// <param name="Partition">
/// The partition, as a tuple of the table's unified partition type (every spec's fields, ordered by field id; see
/// <see cref="PartitionStatisticsSchema"/>), with null for a field the row's spec does not have.
/// </param>
/// <param name="SpecId">The partition spec the row's files were written with.</param>
/// <param name="DataRecordCount">Records in the partition's data files.</param>
/// <param name="DataFileCount">The partition's data files.</param>
/// <param name="TotalDataFileSizeInBytes">The size of the partition's data files.</param>
/// <param name="PositionDeleteRecordCount">Records in the partition's position-delete files and deletion vectors.</param>
/// <param name="PositionDeleteFileCount">The partition's position-delete files, deletion vectors not included.</param>
/// <param name="EqualityDeleteRecordCount">Records in the partition's equality-delete files.</param>
/// <param name="EqualityDeleteFileCount">The partition's equality-delete files.</param>
/// <param name="TotalRecordCount">
/// Records after applying deletes. Iceberg Java never computes it, and neither does this library: it is null unless
/// a file another writer wrote holds it.
/// </param>
/// <param name="LastUpdatedAt">
/// The timestamp, in milliseconds, of the latest snapshot that added or removed a file of the partition and is still in
/// the table, or null when there is none.
/// </param>
/// <param name="LastUpdatedSnapshotId">That snapshot's id, or null.</param>
/// <param name="DvCount">The partition's deletion vectors. Format version 3 files only; 0 when read from an older file.</param>
public sealed record PartitionStatistics(
    PartitionData Partition,
    int SpecId,
    long DataRecordCount,
    int DataFileCount,
    long TotalDataFileSizeInBytes,
    long PositionDeleteRecordCount,
    int PositionDeleteFileCount,
    long EqualityDeleteRecordCount,
    int EqualityDeleteFileCount,
    long? TotalRecordCount,
    long? LastUpdatedAt,
    long? LastUpdatedSnapshotId,
    int DvCount);

/// <summary>
/// The schema of a partition-statistics file, as Iceberg Java 1.12's <c>PartitionStatistics.schema</c> gives it: 12
/// fields up to format version 2, 13 from format version 3, which adds <c>dv_count</c> and makes the delete counts
/// required.
/// </summary>
public static class PartitionStatisticsSchema
{
    /// <summary>The field ids, as Java numbers them.</summary>
    public const int PartitionId = 1, SpecIdId = 2, DataRecordCountId = 3, DataFileCountId = 4,
        TotalDataFileSizeInBytesId = 5, PositionDeleteRecordCountId = 6, PositionDeleteFileCountId = 7,
        EqualityDeleteRecordCountId = 8, EqualityDeleteFileCountId = 9, TotalRecordCountId = 10, LastUpdatedAtId = 11,
        LastUpdatedSnapshotIdId = 12, DvCountId = 13;

    private static readonly JsonElement Zero = JsonDocument.Parse("0").RootElement.Clone();

    /// <summary>
    /// The schema of <paramref name="table"/>'s partition-statistics files: its format version's fields, with the
    /// <c>partition</c> struct of the table's unified partition type (every spec's fields, as <c>_partition</c> holds
    /// them).
    /// </summary>
    /// <exception cref="InvalidOperationException">The table is not partitioned.</exception>
    /// <exception cref="NotSupportedException">A spec has a field of an unknown or multi-argument transform.</exception>
    public static Schema For(TableMetadata table)
    {
        if (table is null)
            throw new ArgumentNullException(nameof(table));
        return For(PartitionType(table), table.FormatVersion);
    }

    /// <summary>The schema for <paramref name="partitionType"/> and <paramref name="formatVersion"/>.</summary>
    internal static Schema For(StructType partitionType, int formatVersion)
    {
        if (partitionType.Fields.Count == 0)
            throw new InvalidOperationException("Table must be partitioned");
        if (formatVersion <= 0)
            throw new ArgumentOutOfRangeException(nameof(formatVersion), formatVersion, $"Invalid format version: {formatVersion}");

        bool v3 = formatVersion >= 3;
        var fields = new List<NestedField>
        {
            new(PartitionId, "partition", partitionType, IsRequired: true),
            new(SpecIdId, "spec_id", IcebergType.Int, IsRequired: true),
            new(DataRecordCountId, "data_record_count", IcebergType.Long, IsRequired: true),
            new(DataFileCountId, "data_file_count", IcebergType.Int, IsRequired: true),
            new(TotalDataFileSizeInBytesId, "total_data_file_size_in_bytes", IcebergType.Long, IsRequired: true),
            new(PositionDeleteRecordCountId, "position_delete_record_count", IcebergType.Long, IsRequired: v3),
            new(PositionDeleteFileCountId, "position_delete_file_count", IcebergType.Int, IsRequired: v3),
            new(EqualityDeleteRecordCountId, "equality_delete_record_count", IcebergType.Long, IsRequired: v3),
            new(EqualityDeleteFileCountId, "equality_delete_file_count", IcebergType.Int, IsRequired: v3),
            new(TotalRecordCountId, "total_record_count", IcebergType.Long, IsRequired: false),
            new(LastUpdatedAtId, "last_updated_at", IcebergType.Long, IsRequired: false),
            new(LastUpdatedSnapshotIdId, "last_updated_snapshot_id", IcebergType.Long, IsRequired: false),
        };
        if (v3)
            fields.Add(new(DvCountId, "dv_count", IcebergType.Int, IsRequired: true, InitialDefault: Zero, WriteDefault: Zero));
        return new Schema(0, fields);
    }

    /// <summary>
    /// The table's unified partition type (Java's <c>Partitioning.partitionType</c>), refused when no spec partitions
    /// the table (Java's <c>Partitioning.isPartitioned</c>).
    /// </summary>
    internal static StructType PartitionType(TableMetadata table)
    {
        if (!table.PartitionSpecs.Any(s => s.Fields.Any(f => f.Transform is not VoidTransform)))
            throw new InvalidOperationException("Table must be partitioned");
        var type = (StructType)MetadataColumns.Partition(table).Type;
        if (type.Fields.Count == 0)
            throw new InvalidOperationException("Table must be partitioned");
        return type;
    }
}
