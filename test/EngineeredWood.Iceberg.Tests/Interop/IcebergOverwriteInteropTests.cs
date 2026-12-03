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
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>A table EW overwrote and deleted by filter (#1065), read by pyiceberg, DuckDB and iceberg-go. The table is
/// partitioned by <c>bucket(4, id)</c>, or not partitioned (#1066), and appended to three times (ids 0-49, 50-89, 90-99), so every file's id bounds
/// lie within one append and a filter on <c>id</c> matches whole files by their metrics. In v3, two deletion vectors
/// follow: one for a file of the first append, one for a file of the second. Then, through <see cref="IcebergTable"/>:</para>
/// <list type="number">
///   <item><see cref="IcebergTable.OverwriteAsync(EngineeredWood.Expressions.Predicate, IEnumerable{RecordBatch}, IsolationLevel?, string?, CommitRetryOptions?, CancellationToken)"/>
///   replaces <c>id &lt; 50</c> with ids 1000-1019 (serializable): the first append's files go, and so does the DV of one
///   of them;</item>
///   <item><see cref="IcebergTable.DeleteAsync"/> deletes <c>90 &lt;= id &lt; 100</c>: the third append's files.</item>
/// </list>
/// <para>Every reader reads ids 50-89 (less the two the second DV deletes) and 1000-1019, as iceberg-go does. In v3 the
/// readers that select lineage read every surviving row's <c>_row_id</c> as it was before, and new, unique ones for the
/// new rows.</para>
/// </summary>
public sealed class IcebergOverwriteInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_iceow_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    public static TheoryData<string, int, bool> ReadersByVersion()
    {
        var data = new TheoryData<string, int, bool>();
        foreach (var reader in new[] { "pyiceberg", "duckdb", "iceberg-go" })
        {
            foreach (var partitioned in new[] { true, false })
            {
                data.Add(reader, 2, partitioned);
                data.Add(reader, 3, partitioned);
            }
        }
        return data;
    }

    [SkippableTheory]
    [MemberData(nameof(ReadersByVersion))]
    public async Task Reader_ReadsAnEwOverwriteAndDeleteByFilter(string readerName, int formatVersion, bool partitioned)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();
        IcebergGo.Require();

        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        var fs = new LocationFileSystem(catalog.Resolver);
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        await catalog.CreateTableAsync(id, WriterRows.Schema(),
            partitioned ? new PartitionSpec(0, [new PartitionField(1, 1000, "id_bucket", Transform.Bucket(4))]) : PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(formatVersion));

        var table = new IcebergTable(catalog, id, catalog.Resolver);
        var first = await table.AppendAsync([WriterRows.Batch(0, 50)]);
        var second = await table.AppendAsync([WriterRows.Batch(50, 40)]);
        var last = await table.AppendAsync([WriterRows.Batch(90, 10)]);
        var expected = Enumerable.Range(50, 40).Select(i => (long)i).ToHashSet();

        if (formatVersion == 3)
        {
            // A DV for a file the overwrite removes (it must go with it), and one for a file that stays.
            await AddDvAsync(catalog, fs, id, first.AddedFiles.Where(f => f.RecordCount >= 2).OrderBy(f => f.FilePath, StringComparer.Ordinal).First());
            var kept = second.AddedFiles.Where(f => f.RecordCount >= 2).OrderBy(f => f.FilePath, StringComparer.Ordinal).First();
            foreach (var deleted in await AddDvAsync(catalog, fs, id, kept))
                expected.Remove(deleted);
        }

        string beforeLocation = (await catalog.LoadTableAsync(id)).MetadataLocation!;
        var lineageBefore = formatVersion == 3
            ? IcebergReader.IcebergGoReader.Scan(beforeLocation, rowLineage: true).Rows
                .ToDictionary(r => r["id"].GetInt64(), r => r["_row_id"].GetInt64())
            : null;

        var overwrite = await table.OverwriteAsync(IcebergExpressions.LessThan("id", 50L), [WriterRows.Batch(1000, 20)],
            IsolationLevel.Serializable);
        var overwriteSummary = overwrite.Table.Metadata.Snapshots.Single(s => s.SnapshotId == overwrite.SnapshotId).Summary;
        Assert.Equal(("overwrite", first.AddedFiles.Count.ToString()), (overwriteSummary["operation"], overwriteSummary["deleted-data-files"]));
        if (formatVersion == 3)
            Assert.Equal("1", overwriteSummary["removed-dvs"]);
        var delete = await table.DeleteAsync(
            IcebergExpressions.And(IcebergExpressions.GreaterThanOrEqual("id", 90L), IcebergExpressions.LessThan("id", 100L)));
        var deleteSummary = delete.Table.Metadata.Snapshots.Single(s => s.SnapshotId == delete.SnapshotId).Summary;
        Assert.Equal(("delete", last.AddedFiles.Count.ToString()), (deleteSummary["operation"], deleteSummary["deleted-data-files"]));
        foreach (var i in Enumerable.Range(1000, 20))
            expected.Add(i);

        string location = delete.Table.MetadataLocation!;
        bool v3 = formatVersion == 3;
        var reference = IcebergReader.IcebergGoReader.Scan(location, rowLineage: v3);
        var rows = reader.Scan(location, rowLineage: v3);
        Assert.Equal(expected.OrderBy(x => x), rows.Ids);
        var dataColumns = WriterRows.Schema().Fields.Select(f => f.Name).ToList();
        Assert.Equal(reference.Canonical(dataColumns), rows.Canonical(dataColumns));

        if (!v3 || !reader.ReadsRowLineage)
            return;
        Assert.Equal(reference.Canonical(["id", "_row_id", "_last_updated_sequence_number"]),
            rows.Canonical(["id", "_row_id", "_last_updated_sequence_number"]));
        var rowIds = rows.Rows.ToDictionary(r => r["id"].GetInt64(), r => r["_row_id"].GetInt64());
        Assert.Equal(rowIds.Count, rowIds.Values.Distinct().Count());
        foreach (var (rowId, before) in lineageBefore!.Where(kv => rowIds.ContainsKey(kv.Key)))
            Assert.Equal(before, rowIds[rowId]);
        Assert.All(Enumerable.Range(1000, 20), i => Assert.True(rowIds[i] >= 100));
    }

    /// <summary>Commits a deletion vector of the first and last rows of <paramref name="file"/>; returns their ids.</summary>
    private static async Task<long[]> AddDvAsync(ValidatingFileSystemCatalog catalog, ITableFileSystem fs, TableIdentifier id, DataFile file)
    {
        var ids = await IdsAsync(fs, file.FilePath);
        long[] positions = [0, ids.Count - 1];
        string dvPath = file.FilePath.Substring(0, file.FilePath.LastIndexOf('/')) + $"/ew-{Guid.NewGuid():N}-deletes.puffin";
        var dv = await TestDeletionVectors.WriteAsync(fs, dvPath, file, positions);
        var table = await catalog.LoadTableAsync(id);
        await new RowDelta(catalog.Resolver).BasedOn(table.Metadata).AddDeletes(dv).CommitAsync(catalog, id);
        return positions.Select(p => ids[(int)p]).ToArray();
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
