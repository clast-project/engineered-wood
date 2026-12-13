// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

public sealed partial class IcebergSparkInteropTests
{
    /// <summary>
    /// <para>Partition statistics (#1170) between EW and Spark, in both directions, on a table Spark wrote (merge-on-read
    /// deletes: position-delete files in v2, deletion vectors in v3) partitioned by bucket, truncate, days and an
    /// identity decimal.</para>
    /// <para>EW computes and registers the file of Spark's snapshot; Spark's <c>PartitionStatisticsScan</c> reads it
    /// as EW does. Spark then commits more and runs <c>compute_partition_stats</c>, which computes incrementally from
    /// EW's file; EW reads Spark's file, its rows are what EW computes in full, and EW returns Spark's file for that
    /// snapshot rather than computing another.</para>
    /// </summary>
    [SkippableTheory]
    [InlineData(2, "parquet")]
    [InlineData(3, "parquet")]
    [InlineData(3, "avro")]
    public async Task SparkReadsEwsPartitionStatistics_AndEwReadsSparks(int formatVersion, string format)
    {
        IcebergSpark.Require();
        const string table = "ps";
        var id = new TableIdentifier(Namespace.Of("db"), table);
        string Rows(int from, int count) => string.Join(", ", Enumerable.Range(from, count).Select(k =>
            $"({k}, '{(k % 3 == 0 ? "ab" : "aa")}{k}', TIMESTAMP '2026-01-0{1 + k % 2} 10:00:00+00:00', " +
            $"CAST({(k % 2 == 0 ? "1.25" : "-3.50")} AS DECIMAL(10, 2)))"));

        var created = IcebergSpark.PartitionStats(_warehouse, table,
        [
            "CREATE TABLE {t} (id BIGINT, s STRING, ts TIMESTAMP, d DECIMAL(10, 2)) USING iceberg " +
            "PARTITIONED BY (bucket(2, id), truncate(2, s), days(ts), d) TBLPROPERTIES (" +
            $"'format-version' = '{formatVersion}', 'write.format.default' = '{format}', " +
            "'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read')",
            $"INSERT INTO {{t}} VALUES {Rows(0, 40)}",
            $"INSERT INTO {{t}} VALUES {Rows(40, 20)}",
            "DELETE FROM {t} WHERE id % 7 = 0",
        ], compute: false, read: []);
        long sparkSnapshot = created.GetProperty("snapshot_id").GetInt64();

        // EW computes and registers; Spark reads EW's file.
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var ew = await new ComputePartitionStatistics(catalog.Resolver).ExecuteAsync(catalog, id);
        Assert.Equal(PartitionStatisticsComputation.Full, ew.Computation);
        Assert.EndsWith("." + format, ew.StatisticsFile!.StatisticsPath);
        var ewRows = Show(ew.Table.Metadata, await PartitionStatisticsFiles.ReadAsync(ew.Table.Metadata, catalog.Resolver, sparkSnapshot));
        Assert.True(ewRows.Count > 4, string.Join("\n", ewRows));
        Assert.Contains(ewRows, r => r.Split('|')[5] != "0");

        var spark = IcebergSpark.PartitionStats(_warehouse, table,
            [$"INSERT INTO {{t}} VALUES {Rows(60, 15)}", "DELETE FROM {t} WHERE id % 11 = 0"],
            compute: true, read: [sparkSnapshot]);
        Assert.Equal(ewRows, Strings(spark.GetProperty("reads").GetProperty(sparkSnapshot.ToString(CultureInfo.InvariantCulture))));

        // Spark computed incrementally from EW's file; EW reads Spark's file, and computes the same in full.
        long latest = spark.GetProperty("snapshot_id").GetInt64();
        var files = spark.GetProperty("files").EnumerateArray()
            .ToDictionary(f => f.GetProperty("snapshot_id").GetInt64(), f => f.GetProperty("path").GetString()!);
        Assert.Equal(new HashSet<long> { sparkSnapshot, latest }, files.Keys.ToHashSet());
        Assert.Equal(ew.StatisticsFile.StatisticsPath, files[sparkSnapshot]);
        Assert.EndsWith("." + format, files[latest]);

        var md = (await catalog.LoadTableAsync(id)).Metadata;
        var sparkRows = Strings(IcebergSpark.PartitionStats(_warehouse, table, [], compute: false, read: [latest])
            .GetProperty("reads").GetProperty(latest.ToString(CultureInfo.InvariantCulture)));
        Assert.Equal(sparkRows, Show(md, await PartitionStatisticsFiles.ReadAsync(md, catalog.Resolver, latest)));

        var existing = await new ComputePartitionStatistics(catalog.Resolver).ExecuteAsync(catalog, id);
        Assert.Equal(PartitionStatisticsComputation.Existing, existing.Computation);
        Assert.Equal(files[latest], existing.StatisticsFile!.StatisticsPath);

        var full = await new ComputePartitionStatistics(catalog.Resolver).FullCompute().ExecuteAsync(catalog, id);
        Assert.Equal(sparkRows, Show(full.Table.Metadata, await PartitionStatisticsFiles.ReadAsync(full.Table.Metadata, catalog.Resolver, latest)));

        static List<string> Strings(JsonElement array) => array.EnumerateArray().Select(e => e.GetString()!).ToList();
    }

    /// <summary>A row as the driver's <c>_partition_stats_rows</c> spells it.</summary>
    private static List<string> Show(TableMetadata md, IReadOnlyList<PartitionStatistics> rows) => rows.Select(r =>
    {
        static string Value(object? v) => v switch
        {
            null => "null",
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
            _ => v.ToString()!,
        };
        return string.Join("|",
            r.SpecId, "(" + string.Join(",", r.Partition.Values.Select(p => Value(p.Value))) + ")",
            r.DataRecordCount, r.DataFileCount, r.TotalDataFileSizeInBytes, r.PositionDeleteRecordCount,
            r.PositionDeleteFileCount, r.EqualityDeleteRecordCount, r.EqualityDeleteFileCount, Value(r.TotalRecordCount),
            Value(r.LastUpdatedSnapshotId), Value(r.LastUpdatedAt),
            md.FormatVersion >= 3 ? r.DvCount.ToString(CultureInfo.InvariantCulture) : "-");
    }).ToList();
}
