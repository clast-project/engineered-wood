// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>
/// A rewrite carries row lineage (#1106): <see cref="IcebergDataFileWriter"/> created with <c>rowLineage</c> writes
/// <c>_row_id</c> and <c>_last_updated_sequence_number</c> as Iceberg Java's Spark writer does (Spark 4.1.2 / Iceberg
/// 1.12 probe): optional longs after the table's columns, under their reserved field ids, with full metrics.
/// </summary>
public sealed class IcebergDataFileWriterRowLineageTests : IDisposable
{
    private static readonly Schema TableSchema = new(0,
    [
        new NestedField(1, "id", IcebergType.Long, true),
        new NestedField(2, "v", IcebergType.String, false),
    ]);

    private static readonly Schema LineageSchema = TableSchema with
    {
        Fields = [.. TableSchema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber],
    };

    private readonly string _root = Path.Combine(Path.GetTempPath(), "ew-icelin-" + Guid.NewGuid().ToString("N").Substring(0, 8));
    private readonly StorageResolver _resolver;
    private readonly string _location;

    public IcebergDataFileWriterRowLineageTests()
    {
        Directory.CreateDirectory(_root);
        _resolver = TestResolvers.For(new LocalTableFileSystem(_root));
        _location = StorageLocation.Parse(_root).Combine("t").ToString();
    }

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    private TableMetadata Table(int formatVersion = 3, Dictionary<string, string>? properties = null) =>
        TableMetadata.Create(TableSchema, null, null, _location, properties, formatVersion);

    /// <summary>
    /// The copy-on-write UPDATE of the probe. Row 1 is modified, row 3 deleted and a row inserted, and the rest are
    /// copied. The copied rows keep their materialised ids and sequence numbers, and the modified row keeps its id
    /// under the rewrite's sequence number. The inserted row takes the new file's <c>first_row_id</c> plus its
    /// position. The rewrite takes ids for every row of the new file, as Java's manifest list writer assigns them.
    /// </summary>
    [Fact]
    public async Task ACopyOnWriteRewriteKeepsEachRowsLineage()
    {
        var table = Table();
        IReadOnlyList<DataFile> original;
        await using (var writer = new IcebergDataFileWriter(table, _resolver))
        {
            await writer.WriteAsync(Rows([1, 2, 3, 4], ["a", "b", "c", "d"]));
            original = await writer.CompleteAsync();
        }
        table = await new AppendFiles(_resolver).AppendFile(Assert.Single(original)).ApplyAsync(table);
        // A second file, so the rewritten file is not the table's first and its ids do not start at 0.
        await using (var writer = new IcebergDataFileWriter(table, _resolver))
        {
            await writer.WriteAsync(Rows([10], ["x"]));
            table = await new AppendFiles(_resolver).AppendFile(Assert.Single(await writer.CompleteAsync())).ApplyAsync(table);
        }
        Assert.Equal(5, table.NextRowId);

        var before = await ReadLineageAsync(table);
        Assert.Equal([(1L, "a", 0L, 1L), (2, "b", 1, 1), (3, "c", 2, 1), (4, "d", 3, 1), (10, "x", 4, 2)], before);

        // Read the first file's rows with their lineage, as a rewrite would, and write them back changed.
        var plan = await new TableScan(table, _resolver).PlanFilesAsync();
        var task = plan.Tasks.Single(t => t.File.FilePath == original[0].FilePath);
        var read = new List<RecordBatch>();
        await foreach (var batch in new IcebergTableReader(table, _resolver).ReadAsync(task, LineageSchema))
            read.Add(batch);
        var rows = Assert.Single(read);
        var ids = (Int64Array)rows.Column(0);
        var rowIds = (Int64Array)rows.Column(2);
        var sequences = (Int64Array)rows.Column(3);

        var newIds = new Int64Array.Builder();
        var newValues = new StringArray.Builder();
        var newRowIds = new Int64Array.Builder();
        var newSequences = new Int64Array.Builder();
        for (int i = 0; i < rows.Length; i++)
        {
            long id = ids.GetValue(i)!.Value;
            if (id == 4)
                continue; // deleted
            newIds.Append(id);
            newValues.Append(id == 2 ? "B" : ((StringArray)rows.Column(1)).GetString(i));
            newRowIds.Append(rowIds.GetValue(i)!.Value);
            if (id == 2)
                newSequences.AppendNull(); // modified
            else
                newSequences.Append(sequences.GetValue(i)!.Value);
        }
        newIds.Append(9);
        newValues.Append("new");
        newRowIds.AppendNull(); // inserted
        newSequences.AppendNull();
        // The batch keeps the reader's fields, field ids included.
        var rewrite = new RecordBatch(rows.Schema, [newIds.Build(), newValues.Build(), newRowIds.Build(), newSequences.Build()], 4);

        IReadOnlyList<DataFile> rewritten;
        await using (var writer = new IcebergDataFileWriter(table, _resolver, rowLineage: true))
        {
            await writer.WriteAsync(rewrite);
            rewritten = await writer.CompleteAsync();
        }
        var file = Assert.Single(rewritten);
        long rewriteSequence = table.LastSequenceNumber + 1;
        table = await new OverwriteFiles(_resolver).DeleteFile(original[0]).AddFile(file).ApplyAsync(table);
        Assert.Equal(rewriteSequence, table.LastSequenceNumber);

        // The new file's manifest takes ids 5..8: the snapshot's added-rows is the file's whole record count.
        var snapshot = table.Snapshots.Single(s => s.SnapshotId == table.CurrentSnapshotId);
        Assert.Equal((5L, 4L), (snapshot.FirstRowId!.Value, snapshot.AddedRows!.Value));
        Assert.Equal(9, table.NextRowId);

        var after = await ReadLineageAsync(table);
        Assert.Equal(
            [(1L, "a", 0L, 1L), (2, "B", 1, rewriteSequence), (3, "c", 2, 1), (9, "new", 5 + 3, rewriteSequence), (10, "x", 4, 2)],
            after);

        // The file stores both columns after the table's, as optional longs under their reserved field ids.
        var footer = await FooterAsync(file);
        var leaves = footer.Schema.Skip(1).Select(e => (e.Name, e.FieldId, e.RepetitionType, e.Type)).ToList();
        Assert.Equal(
            [
                ("id", 1, FieldRepetitionType.Required, PhysicalType.Int64),
                ("v", 2, FieldRepetitionType.Optional, PhysicalType.ByteArray),
                ("_row_id", MetadataColumns.RowIdId, FieldRepetitionType.Optional, PhysicalType.Int64),
                ("_last_updated_sequence_number", MetadataColumns.LastUpdatedSequenceNumberId,
                    FieldRepetitionType.Optional, PhysicalType.Int64),
            ],
            leaves.Select(l => (l.Name, l.FieldId!.Value, l.RepetitionType!.Value, l.Type!.Value)));

        // Metrics as Java records them for the table's default mode: counts and bounds of the values stored.
        Assert.Equal(4, file.ValueCounts![MetadataColumns.RowIdId]);
        Assert.Equal(1, file.NullValueCounts![MetadataColumns.RowIdId]);
        Assert.Equal(2, file.NullValueCounts![MetadataColumns.LastUpdatedSequenceNumberId]);
        Assert.Equal(0, Long(file.LowerBounds![MetadataColumns.RowIdId]));
        Assert.Equal(2, Long(file.UpperBounds![MetadataColumns.RowIdId]));
        Assert.Equal(1, Long(file.LowerBounds![MetadataColumns.LastUpdatedSequenceNumberId]));
        Assert.Equal(1, Long(file.UpperBounds![MetadataColumns.LastUpdatedSequenceNumberId]));
        Assert.True(file.ColumnSizes!.ContainsKey(MetadataColumns.RowIdId));
        Assert.True(file.ColumnSizes!.ContainsKey(MetadataColumns.LastUpdatedSequenceNumberId));
    }

    /// <summary>
    /// A batch without the lineage columns writes both null, so every row inherits; the file still has them. Matched
    /// by name too, and a sequence number alone with a null row id is refused.
    /// </summary>
    [Fact]
    public async Task LineageColumnsMayBeLeftOutOrMatchedByName()
    {
        var table = Table();
        await using var writer = new IcebergDataFileWriter(table, _resolver, rowLineage: true);
        await writer.WriteAsync(Rows([1, 2], ["a", "b"]));
        var byName = Batch(
            (Named("id", A.Int64Type.Default, false), Longs(3)),
            (Named("_row_id", A.Int64Type.Default), Longs(42)));
        await writer.WriteAsync(byName);
        var file = Assert.Single(await writer.CompleteAsync());

        Assert.Equal(3, file.NullValueCounts![MetadataColumns.LastUpdatedSequenceNumberId]);
        Assert.False(file.LowerBounds!.ContainsKey(MetadataColumns.LastUpdatedSequenceNumberId));
        Assert.Equal(2, file.NullValueCounts![MetadataColumns.RowIdId]);
        Assert.Equal(42, Long(file.LowerBounds![MetadataColumns.RowIdId]));

        table = await new AppendFiles(_resolver).AppendFile(file).ApplyAsync(table);
        Assert.Equal([(1L, "a", 0L, 1L), (2, "b", 1, 1), (3, null, 42, 1)], await ReadLineageAsync(table));
    }

    [Fact]
    public async Task ASequenceNumberWithoutARowIdIsRefused()
    {
        await using var writer = new IcebergDataFileWriter(Table(), _resolver, rowLineage: true);
        var batch = Batch(
            (Named("id", A.Int64Type.Default, false), Longs(1, 2)),
            (Named("_row_id", A.Int64Type.Default), new Int64Array.Builder().Append(7).AppendNull().Build()),
            (Named("_last_updated_sequence_number", A.Int64Type.Default), Longs(3, 3)));
        var e = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(batch).AsTask());
        Assert.Contains("Row 1", e.Message, StringComparison.Ordinal);

        // The writer stays usable: the batch was refused before anything was written.
        await writer.WriteAsync(Rows([1], ["a"]));
        Assert.Equal(1, Assert.Single(await writer.CompleteAsync()).RecordCount);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ATableBeforeV3HasNoLineageToCarry(int formatVersion)
    {
        var e = Assert.Throws<ArgumentException>(() => new IcebergDataFileWriter(Table(formatVersion), _resolver, rowLineage: true));
        Assert.Equal("rowLineage", e.ParamName);

        // Without it, the lineage columns stay refused.
        await using var writer = new IcebergDataFileWriter(Table(), _resolver);
        var batch = Batch((Named("id", A.Int64Type.Default, false), Longs(1)), (Named("_row_id", A.Int64Type.Default), Longs(1)));
        var refused = await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(batch).AsTask());
        Assert.Contains("row lineage", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The lineage columns take the table's default metrics mode, as Java's <c>MetricsConfig.forTable</c> gives a
    /// column it does not name.
    /// </summary>
    [Theory]
    [InlineData("none", false, false)]
    [InlineData("counts", true, false)]
    [InlineData("full", true, true)]
    public async Task TheLineageColumnsTakeTheDefaultMetricsMode(string mode, bool counts, bool bounds)
    {
        var table = Table(properties: new() { ["write.metadata.metrics.default"] = mode });
        await using var writer = new IcebergDataFileWriter(table, _resolver, rowLineage: true);
        await writer.WriteAsync(Batch(
            (Named("id", A.Int64Type.Default, false), Longs(1)),
            (Named("_row_id", A.Int64Type.Default), Longs(5)),
            (Named("_last_updated_sequence_number", A.Int64Type.Default), Longs(2))));
        var file = Assert.Single(await writer.CompleteAsync());
        foreach (int id in new[] { MetadataColumns.RowIdId, MetadataColumns.LastUpdatedSequenceNumberId })
        {
            Assert.Equal(counts, file.ValueCounts?.ContainsKey(id) ?? false);
            Assert.Equal(bounds, file.LowerBounds?.ContainsKey(id) ?? false);
        }
    }

    private async Task<List<(long Id, string? V, long RowId, long Sequence)>> ReadLineageAsync(TableMetadata table)
    {
        var plan = await new TableScan(table, _resolver).PlanFilesAsync();
        var rows = new List<(long, string?, long, long)>();
        await foreach (var batch in new IcebergTableReader(table, _resolver).ReadAsync(plan, LineageSchema))
        {
            for (int i = 0; i < batch.Length; i++)
            {
                rows.Add((
                    ((Int64Array)batch.Column(0)).GetValue(i)!.Value,
                    ((StringArray)batch.Column(1)).GetString(i),
                    ((Int64Array)batch.Column(2)).GetValue(i)!.Value,
                    ((Int64Array)batch.Column(3)).GetValue(i)!.Value));
            }
        }
        return rows.OrderBy(r => r.Item1).ToList();
    }

    private async Task<Parquet.Metadata.FileMetaData> FooterAsync(DataFile file)
    {
        var fs = new LocationFileSystem(_resolver);
        using var reader = new ParquetFileReader(await fs.OpenReadAsync(file.FilePath), ownsFile: true);
        return await reader.ReadMetadataAsync();
    }

    private static long Long(byte[] bound) => BinaryPrimitives.ReadInt64LittleEndian(bound);

    private static RecordBatch Rows(long[] ids, string[] values) => Batch(
        (Named("id", A.Int64Type.Default, false), Longs(ids)),
        (Named("v", A.StringType.Default), new StringArray.Builder().AppendRange(values).Build()));

    private static Field Named(string name, A.IArrowType type, bool nullable = true) => new(name, type, nullable);

    private static RecordBatch Batch(params (Field Field, IArrowArray Array)[] columns)
    {
        var schema = new Apache.Arrow.Schema.Builder();
        foreach (var (field, _) in columns)
            schema.Field(field);
        return new RecordBatch(schema.Build(), columns.Select(c => c.Array), columns[0].Array.Length);
    }

    private static Int64Array Longs(params long[] values) => new Int64Array.Builder().AppendRange(values).Build();
}
