// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Expressions;

/// <summary>
/// Plans scans over files committed to a new table, so that pruning is checked through the manifests the
/// planner really reads.
/// </summary>
internal static class ScanTestTables
{
    /// <summary>Where a file given by bare name is placed.</summary>
    public const string DataDirectory = "s3://bucket/t/data/";

    /// <summary>
    /// Creates a table of <paramref name="schema"/> at <paramref name="location"/>, appends
    /// <paramref name="files"/> (their <see cref="DataFile.ColumnLowerBounds"/> and
    /// <see cref="DataFile.ColumnUpperBounds"/> encoded as the manifest's raw bounds), and plans a scan of it.
    /// With no files, the table has no snapshot.
    /// </summary>
    public static async Task<ScanPlan> PlanAsync(
        EngineeredWood.IO.Local.LocalTableFileSystem fs, Schema schema, string location, IReadOnlyList<DataFile> files,
        Func<TableScan, TableScan>? configure = null)
    {
        // v3, so that a schema may hold the types and defaults v3 introduced.
        var metadata = TableMetadata.Create(schema, location: location, formatVersion: 3);
        if (files.Count > 0)
            metadata = await new TestTableOps(TestResolvers.For(fs)).AppendFilesAsync(
                metadata, files.Select(f => WithRawBounds(f, schema)).ToList());
        var scan = new TableScan(metadata, TestResolvers.For(fs));
        return await (configure?.Invoke(scan) ?? scan).PlanFilesAsync();
    }

    /// <summary>
    /// <paramref name="file"/> as a manifest stores it: its decoded bounds encoded as raw bounds, and a bare file
    /// name made absolute under <see cref="DataDirectory"/>.
    /// </summary>
    public static DataFile WithRawBounds(DataFile file, Schema schema) => file with
    {
        FilePath = file.FilePath.Contains(':') ? file.FilePath : DataDirectory + file.FilePath,
        LowerBounds = Encode(file.ColumnLowerBounds, schema) ?? file.LowerBounds,
        UpperBounds = Encode(file.ColumnUpperBounds, schema) ?? file.UpperBounds,
        ColumnLowerBounds = null,
        ColumnUpperBounds = null,
    };

    private static Dictionary<int, byte[]>? Encode(IReadOnlyDictionary<int, LiteralValue>? bounds, Schema schema) =>
        bounds?.ToDictionary(
            b => b.Key,
            b => SingleValueBinary.Encode(PartitionTypes.FindField(schema.Fields, b.Key)!.Type, b.Value));
}
