// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Tests.Puffin;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>A v3 table EW committed under two partition specs (#1074), read by pyiceberg, DuckDB and iceberg-go:</para>
/// <list type="number">
///   <item>rows 0-39 appended under spec 0 (<c>day(ts)</c>);</item>
///   <item>rows 40-59 written for spec 0, then the spec evolved to add <c>bucket(4, id)</c> (spec 1), then rows 60-99
///   written for spec 1, and both sets committed in one append: a manifest per spec;</item>
///   <item>a deletion vector for a file of step 1, under spec 0 as Iceberg Java lists it.</item>
/// </list>
/// <para>Every reader reads iceberg-go's rows: all 100 but the two the DV deletes. DuckDB and iceberg-go, which select
/// the lineage columns, read the same <c>_row_id</c>s, each once.</para>
/// </summary>
public sealed class IcebergMultiSpecInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_icespec_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    public static TheoryData<string> Readers() => ["pyiceberg", "duckdb", "iceberg-go"];

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task Reader_ReadsATableCommittedUnderTwoSpecs_WithADvUnderTheOlder(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();
        IcebergGo.Require();

        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var fs = new LocationFileSystem(catalog.Resolver);
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        var created = await catalog.CreateTableAsync(id, WriterRows.Schema(),
            new PartitionSpec(0, [new PartitionField(4, 1000, "ts_day", Transform.Day)]));
        await catalog.CommitTableAsync(created, created.Metadata with { FormatVersion = 3, NextRowId = 0 });

        // 1. An append under spec 0.
        var first = await new IcebergTable(catalog, id, catalog.Resolver).AppendAsync([WriterRows.Batch(0, 40)]);
        var table = first.Table;

        // 2. Files written for spec 0 and for spec 1, committed together.
        var spec0Files = await WriteAsync(table.Metadata, catalog.Resolver, WriterRows.Batch(40, 20));
        table = await catalog.CommitTableAsync(table, new PartitionSpecUpdate(table.Metadata).AddField("id", Transform.Bucket(4)).Apply());
        var spec1Files = await WriteAsync(table.Metadata, catalog.Resolver, WriterRows.Batch(60, 40));
        var append = new AppendFiles(catalog.Resolver);
        foreach (var file in spec0Files.Concat(spec1Files))
            append.AppendFile(file);
        table = await append.CommitAsync(catalog, id);
        var appendManifests = await ManifestIO.ReadManifestListAsync(fs, table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId).ManifestList);
        Assert.Equal([0, 1], appendManifests.Where(m => m.AddedSnapshotId == table.Metadata.CurrentSnapshotId).Select(m => m.PartitionSpecId));

        // 3. A DV for a file of the first append, under its spec.
        var victim = (await new TestTableOps(catalog.Resolver).ListDataFilesAsync(table.Metadata))
            .Where(f => first.AddedFiles.Any(a => a.FilePath == f.FilePath) && f.RecordCount >= 2)
            .OrderBy(f => f.FilePath, StringComparer.Ordinal).First();
        Assert.Equal(0, victim.SpecId);
        var ids = await IdsAsync(fs, victim.FilePath);
        long[] positions = [0, ids.Count - 1];
        string dvPath = victim.FilePath.Substring(0, victim.FilePath.LastIndexOf('/')) + $"/ew-{Guid.NewGuid():N}-deletes.puffin";
        var dv = await TestDeletionVectors.WriteAsync(fs, dvPath, victim, positions);
        table = await new RowDelta(catalog.Resolver).BasedOn(table.Metadata).AddDeletes(dv).CommitAsync(catalog, id);
        var deleted = positions.Select(p => ids[(int)p]).ToHashSet();

        string location = table.MetadataLocation!;
        var reference = IcebergReader.IcebergGoReader.Scan(location, rowLineage: true);
        var rows = reader.Scan(location, rowLineage: true);
        Assert.Equal(Enumerable.Range(0, 100).Select(i => (long)i).Where(i => !deleted.Contains(i)), rows.Ids);
        var dataColumns = WriterRows.Schema().Fields.Select(f => f.Name).ToList();
        Assert.Equal(reference.Canonical(dataColumns), rows.Canonical(dataColumns));

        if (!reader.ReadsRowLineage)
            return;
        Assert.Equal(reference.Canonical(["id", "_row_id"]), rows.Canonical(["id", "_row_id"]));
        var rowIds = rows.Rows.Select(r => r["_row_id"].GetInt64()).ToList();
        Assert.Equal(rowIds.Count, rowIds.Distinct().Count());
        Assert.All(rowIds, r => Assert.InRange(r, 0, 99));
    }

    private static async Task<IReadOnlyList<DataFile>> WriteAsync(TableMetadata metadata, StorageResolver resolver, RecordBatch batch)
    {
        await using var writer = new IcebergDataFileWriter(metadata, resolver);
        await writer.WriteAsync(batch);
        return await writer.CompleteAsync();
    }

    private static async Task<List<long>> IdsAsync(ITableFileSystem fs, string path)
    {
        var ids = new List<long>();
        using var reader = new ParquetFileReader(await fs.OpenReadAsync(path), ownsFile: true);
        await foreach (var batch in reader.ReadAllAsync())
        {
            var column = (Int64Array)batch.Column(0);
            for (int i = 0; i < batch.Length; i++)
                ids.Add(column.GetValue(i)!.Value);
        }
        return ids;
    }
}
