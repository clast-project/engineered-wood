// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// <para>Tables appended to through <see cref="IcebergTable"/> (#1064), read by pyiceberg, DuckDB and iceberg-go: a v2
/// table, a v3 table, and a v2 table upgraded to v3 between appends, whose first v3 append must give the rows written
/// before the upgrade their row ids too. Each is partitioned (bucket and day) and appended to twice; the v2 and v3
/// tables also unpartitioned (#1066).</para>
/// <para>Every reader reads the rows iceberg-go reads. The readers that can select the lineage columns (DuckDB,
/// iceberg-go; pyiceberg 0.12 cannot) read the same <c>_row_id</c> and <c>_last_updated_sequence_number</c> as
/// iceberg-go, and those are what the spec says they are: in v3 the row ids are exactly 0 to the row count, each
/// once, and a row's sequence number is that of the append that wrote it.</para>
/// </summary>
public sealed class IcebergAppendInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_iceappend_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    private static readonly string[] Readers = ["pyiceberg", "duckdb", "iceberg-go"];
    private static readonly string[] Tables = ["v2", "v3", "v2-upgraded-to-v3", "v2-unpartitioned", "v3-unpartitioned"];

    public static TheoryData<string, string> ReadersByTable()
    {
        var data = new TheoryData<string, string>();
        foreach (var reader in Readers)
        {
            foreach (var table in Tables)
                data.Add(reader, table);
        }
        return data;
    }

    // The appends' rows: ids 0-79 in two batches, then 80-99.
    private static readonly (int Start, int Count)[][] Appends = [[(0, 50), (50, 30)], [(80, 20)]];

    [SkippableTheory]
    [MemberData(nameof(ReadersByTable))]
    public async Task Reader_ReadsAnEwAppendedTable(string readerName, string kind)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();
        IcebergGo.Require();

        Directory.CreateDirectory(_warehouse);
        var local = new LocalTableFileSystem(_warehouse);
        var catalog = TestCatalogs.FileSystem(local);
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        var spec = kind.EndsWith("-unpartitioned", StringComparison.Ordinal)
            ? PartitionSpec.Unpartitioned
            : new PartitionSpec(0,
            [
                new PartitionField(1, 1000, "id_bucket", Transform.Bucket(4)),
                new PartitionField(4, 1001, "ts_day", Transform.Day),
            ]);
        await catalog.CreateTableAsync(id, WriterRows.Schema(), spec,
            properties: TestCatalogs.FormatVersion(kind.StartsWith("v3", StringComparison.Ordinal) ? 3 : 2));

        var table = new IcebergTable(catalog, id, catalog.Resolver);
        var sequenceOfId = new Dictionary<long, long>();
        IcebergCommitResult? last = null;
        foreach (var batches in Appends)
        {
            if (kind == "v2-upgraded-to-v3" && last is not null)
                await catalog.CommitTableAsync(last.Table, TestCatalogs.UpgradedTo(last.Table.Metadata, 3));

            last = await table.AppendAsync(batches.Select(b => WriterRows.Batch(b.Start, b.Count)));
            var snapshot = last.Table.Metadata.Snapshots.Single(s => s.SnapshotId == last.SnapshotId);
            Assert.Equal(last.Table.Metadata.CurrentSnapshotId, last.SnapshotId);
            Assert.Equal(last.AddedFiles.Count.ToString(), snapshot.Summary["added-data-files"]);
            foreach (var (start, count) in batches)
            {
                for (long i = start; i < start + count; i++)
                    sequenceOfId[i] = snapshot.SequenceNumber;
            }
        }

        var metadata = last!.Table.Metadata;
        bool v3 = !kind.StartsWith("v2", StringComparison.Ordinal) || kind == "v2-upgraded-to-v3";
        Assert.Equal(v3 ? 3 : 2, metadata.FormatVersion);
        Assert.Equal(v3 ? 100 : null, metadata.NextRowId);

        string location = last.Table.MetadataLocation!;
        var reference = IcebergReader.IcebergGoReader.Scan(location, rowLineage: v3);
        var rows = reader.Scan(location, rowLineage: v3);
        Assert.Equal(Enumerable.Range(0, 100).Select(i => (long)i), rows.Ids);
        var dataColumns = WriterRows.Schema().Fields.Select(f => f.Name).ToList();
        Assert.Equal(reference.Canonical(dataColumns), rows.Canonical(dataColumns));

        if (!v3 || !reader.ReadsRowLineage)
            return;

        // Every reader's lineage is iceberg-go's, and is what the spec says it is.
        Assert.Equal(reference.Canonical(["id", "_row_id", "_last_updated_sequence_number"]),
            rows.Canonical(["id", "_row_id", "_last_updated_sequence_number"]));
        Assert.Equal(Enumerable.Range(0, 100).Select(i => (long)i),
            rows.Rows.Select(r => r["_row_id"].GetInt64()).OrderBy(x => x));
        Assert.All(rows.Rows, r => Assert.Equal(
            sequenceOfId[r["id"].GetInt64()], r["_last_updated_sequence_number"].GetInt64()));
    }
}
