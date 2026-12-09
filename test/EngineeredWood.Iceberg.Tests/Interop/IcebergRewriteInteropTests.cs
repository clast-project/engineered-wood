// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// A <c>replace</c> snapshot EW committed with <see cref="RewriteFiles"/> (#1129), read by pyiceberg, DuckDB and
/// iceberg-go. Three appends (ids 0-49, 50-89, 90-99); then one rewrite that replaces a file of the first append by a
/// copy at a new location, and (in v2) lists a file of the second append again, at the same location, without its
/// metrics.
/// Every reader reads all 100 ids once.
/// </summary>
public sealed class IcebergRewriteInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_icerw_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    public static TheoryData<string, int> ReadersByVersion()
    {
        var data = new TheoryData<string, int>();
        foreach (var reader in new[] { "pyiceberg", "duckdb", "iceberg-go" })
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
        var relisted = second.AddedFiles.OrderBy(f => f.FilePath, StringComparer.Ordinal).First();

        var rewrite = new RewriteFiles(catalog.Resolver)
            .DeleteFile(moved).AddFile(moved with { FilePath = copyPath, FirstRowId = null });
        if (formatVersion == 2)
        {
            // Listed again under its own location, as a re-added Delta file is. In v3 that would give its rows new
            // row ids, as in Java, unless the rewrite carries them (UniForm's v3 conversion, #1130).
            rewrite.DeleteFile(relisted).AddFile(relisted with
            {
                LowerBounds = null,
                UpperBounds = null,
                NullValueCounts = null,
                ValueCounts = null,
                ColumnSizes = null,
                NanValueCounts = null,
            });
        }
        var rewritten = await rewrite.CommitAsync(catalog, id);
        string files = formatVersion == 2 ? "2" : "1";
        var summary = rewritten.Metadata.Snapshots.Single(s => s.SnapshotId == rewritten.Metadata.CurrentSnapshotId).Summary;
        Assert.Equal(("replace", files, files), (summary["operation"], summary["added-data-files"], summary["deleted-data-files"]));

        var rows = reader.Scan(rewritten.MetadataLocation!, rowLineage: false);
        Assert.Equal(Enumerable.Range(0, 100).Select(i => (long)i), rows.Ids);
    }
}
