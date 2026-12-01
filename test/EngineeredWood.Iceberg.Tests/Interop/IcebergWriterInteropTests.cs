// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Writing;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// Data files <see cref="IcebergDataFileWriter"/> writes, committed to a v2 table through today's append, read
/// row-identically by pyiceberg, DuckDB and iceberg-go: a partitioned table (a bucket and a day transform) over most
/// column kinds, a struct among them, with nulls, NaNs and strings longer than the metrics keep.
/// </summary>
public sealed class IcebergWriterInteropTests : IDisposable
{
    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), "ew_icewriter_" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch { }
    }

    public static TheoryData<string> Readers => ["pyiceberg", "duckdb", "iceberg-go"];

    [SkippableTheory]
    [MemberData(nameof(Readers))]
    public async Task Reader_ReadsAnEwWrittenV2Table(string readerName)
    {
        var reader = IcebergReader.Named(readerName);
        reader.Require();

        Directory.CreateDirectory(_warehouse);
        var local = new LocalTableFileSystem(_warehouse);
        var resolver = TestResolvers.For(local);
        var catalog = TestCatalogs.FileSystem(local);
        await catalog.CreateNamespaceAsync(Namespace.Of("db"));
        var schema = WriterRows.Schema();
        var spec = new PartitionSpec(0,
        [
            new PartitionField(1, 1000, "id_bucket", Transform.Bucket(4)),
            new PartitionField(4, 1001, "ts_day", Transform.Day),
        ]);
        var table = await catalog.CreateTableAsync(new TableIdentifier(Namespace.Of("db"), "t"), schema, spec,
            properties: new Dictionary<string, string> { ["format-version"] = "2" });
        var ops = new TestTableOps(resolver);

        // Two appends, the first of two batches.
        foreach (var batches in new[] { new[] { (0, 50), (50, 30) }, new[] { (80, 20) } })
        {
            IReadOnlyList<DataFile> files;
            await using (var writer = new IcebergDataFileWriter(table.Metadata, resolver))
            {
                foreach (var (start, count) in batches)
                    await writer.WriteAsync(WriterRows.Batch(start, count));
                files = await writer.CompleteAsync();
            }

            table = await catalog.CommitTableAsync(table, await ops.AppendFilesAsync(table.Metadata, files));
        }

        Assert.Equal(2, table.Metadata.FormatVersion);
        var rows = reader.Scan(table.MetadataLocation!, rowLineage: false);
        Assert.Equal(Enumerable.Range(0, 100).Select(i => (long)i), rows.Ids);
        Assert.Equal(["id", "s", "d", "ts", "amount", "score", "st"], rows.Columns);
        if (reader != IcebergReader.PyIcebergReader)
        {
            IcebergReader.PyIcebergReader.Require();
            var expected = IcebergReader.PyIcebergReader.Scan(table.MetadataLocation!, rowLineage: false);
            Assert.Equal(expected.Schema, rows.Schema);
            Assert.True(expected.Canonical().SequenceEqual(rows.Canonical()),
                $"pyiceberg: {expected.Canonical()[0]} | {readerName}: {rows.Canonical()[0]}");
        }
    }
}
