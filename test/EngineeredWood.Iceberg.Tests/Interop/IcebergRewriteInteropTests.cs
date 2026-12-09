// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// A <c>replace</c> snapshot EW committed with <see cref="RewriteFiles"/> (#1129), read by pyiceberg, DuckDB,
/// iceberg-go and Spark (by path). Three appends (ids 0-49, 50-89, 90-99); then one rewrite that replaces a file of the first append by a
/// copy at a new location, and lists the file of the second append again, at the same location, without its metrics.
/// In v3 the file listed again keeps its row ids and data sequence number (<see cref="RewriteFiles.KeepRowIds"/>), as
/// UniForm lists a Delta file again (#1130), so its rows keep their <c>_row_id</c> and
/// <c>_last_updated_sequence_number</c>, which DuckDB and iceberg-go report. Before the rewrite, ids 60 and 61 are
/// deleted by merge-on-read (a deletion vector in v3, a position delete in v2), and the rewrite lists that delete file
/// again with its data file: it still applies, since the file keeps its data sequence number. Every reader reads the 98
/// other ids once.
/// </summary>
public sealed class IcebergRewriteInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_icerw_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    /// <summary>Each id's <c>_row_id</c> and <c>_last_updated_sequence_number</c>, or nulls from a reader without them.</summary>
    private static Dictionary<long, (long?, long?)> Lineage(ScanRows rows) => rows.Rows.ToDictionary(
        r => r["id"].GetInt64(),
        r => (Value(r, "_row_id"), Value(r, "_last_updated_sequence_number")));

    private static long? Value(IReadOnlyDictionary<string, System.Text.Json.JsonElement> row, string column) =>
        row.TryGetValue(column, out var v) && v.ValueKind == System.Text.Json.JsonValueKind.Number ? v.GetInt64() : null;

    public static TheoryData<string, int> ReadersByVersion()
    {
        var data = new TheoryData<string, int>();
        foreach (var reader in new[] { "pyiceberg", "duckdb", "iceberg-go", "spark" })
        {
            data.Add(reader, 2);
            data.Add(reader, 3);
        }
        return data;
    }

    [SkippableTheory]
    [MemberData(nameof(ReadersByVersion))]
    public async Task Reader_ReadsAnEwRewrite(string readerName, int formatVersion)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        Directory.CreateDirectory(_warehouse);
        var catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        await catalog.CreateTableAsync(id, WriterRows.Schema(), PartitionSpec.Unpartitioned,
            properties: TestCatalogs.FormatVersion(formatVersion));

        var table = new IcebergTable(catalog, id, catalog.Resolver);
        var first = await table.AppendAsync([WriterRows.Batch(0, 50)]);
        var second = await table.AppendAsync([WriterRows.Batch(50, 40)]);
        await table.AppendAsync([WriterRows.Batch(90, 10)]);

        var moved = first.AddedFiles.OrderBy(f => f.FilePath, StringComparer.Ordinal).First();
        string copyPath = moved.FilePath.Replace(".parquet", "-copy.parquet");
        File.Copy(StorageLocation.Parse(moved.FilePath).LocalPath!, StorageLocation.Parse(copyPath).LocalPath!);
        var relisted = Assert.Single(second.AddedFiles);
        var secondSnapshot = second.Table.Metadata.Snapshots.Single(s => s.SnapshotId == second.SnapshotId);
        var deleted = await table.DeleteAsync(
            IcebergExpressions.Or(IcebergExpressions.Equal("id", 60L), IcebergExpressions.Equal("id", 61L)),
            RowDeleteMode.DeletionVector);
        var delete = Assert.Single(deleted.AddedDeleteFiles);
        var lineageBefore = Lineage(reader.Scan(deleted.Table.MetadataLocation!, rowLineage: formatVersion >= 3));

        // Listed again under its own location, as a re-added Delta file is. In v3 it keeps its row ids (one file, so
        // its manifest's first_row_id is its own) and its data sequence number.
        var again = relisted with
        {
            LowerBounds = null,
            UpperBounds = null,
            NullValueCounts = null,
            ValueCounts = null,
            ColumnSizes = null,
            NanValueCounts = null,
            FirstRowId = secondSnapshot.FirstRowId,
        };
        var rewrite = new RewriteFiles(catalog.Resolver).KeepRowIds().ValidateFromSnapshot(deleted.SnapshotId)
            .DeleteFile(moved).AddFile(moved with { FilePath = copyPath, FirstRowId = null })
            .DeleteFile(relisted).AddFile(again, secondSnapshot.SequenceNumber)
            .DeleteFile(delete).AddFile(delete);
        var rewritten = await rewrite.CommitAsync(catalog, id);
        var summary = rewritten.Metadata.Snapshots.Single(s => s.SnapshotId == rewritten.Metadata.CurrentSnapshotId).Summary;
        Assert.Equal(("replace", "2", "2"), (summary["operation"], summary["added-data-files"], summary["deleted-data-files"]));

        var rows = reader.Scan(rewritten.MetadataLocation!, rowLineage: formatVersion >= 3);
        Assert.Equal(Enumerable.Range(0, 100).Where(i => i is not (60 or 61)).Select(i => (long)i), rows.Ids);
        if (formatVersion >= 3 && reader.ReadsRowLineage)
        {
            // The file listed again (ids 50-89) keeps its rows' lineage; the moved copy takes new row ids, as in Java.
            var after = Lineage(rows);
            foreach (long rowId in Enumerable.Range(50, 40).Where(i => i is not (60 or 61)))
                Assert.Equal(lineageBefore[rowId], after[rowId]);
            Assert.All(Enumerable.Range(0, 50), i => Assert.NotEqual(lineageBefore[i], after[i]));
        }
    }
}
