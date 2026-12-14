// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Interop;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// <para>pyiceberg, DuckDB and Spark share a REST catalog (<see cref="RestFixture"/>, Iceberg Java 1.12.0's server)
/// with EW: each writes a table through it, EW reads the table and appends to it through <see cref="RestCatalog"/>, the
/// engine reads EW's rows back through the catalog, and appends on top of EW's commit, which EW reads again. Needs the
/// REST tier and the engine's tier (Spark's is nightly).</para>
/// <para>EW authenticates with an OAuth2 client credential, so its token request goes to Java's own token endpoint
/// (which issues a token for any credential); Spark does too. EW reads and writes each table through the table's own
/// <see cref="Table.Resolver"/>, whose fallback holds the warehouse.</para>
/// </summary>
public sealed class RestInteropTests(RestFixture fixture) : IClassFixture<RestFixture>
{
    public static TheoryData<string> Engines => ["pyiceberg", "duckdb", "spark"];

    [SkippableTheory]
    [MemberData(nameof(Engines))]
    public async Task AnEnginesTable_IsAppendedToByEw_AndEachReadsTheOthersRows(string engine)
    {
        await fixture.StartAsync();
        (engine switch { "pyiceberg" => (Action)PyIceberg.Require, "duckdb" => DuckDbIceberg.Require, _ => IcebergSpark.Require })();
        var ns = "x_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var id = new TableIdentifier(new Namespace([ns]), "t");

        Write(engine, ns, [1, 2, 3]);

        var resolver = TestResolvers.For(new LocalTableFileSystem(fixture.Warehouse));
        using var catalog = await fixture.CatalogAsync(resolver, new Dictionary<string, string> { ["credential"] = "ew:test-secret" });
        var table = await catalog.LoadTableAsync(id);
        Assert.Same(resolver, table.Resolver!.Fallback);
        Assert.Equal(Rows(engine, 1, 2, 3), await RowsAsync(table, table.Resolver!));

        table = await catalog.CommitTableAsync(table,
            await new TestTableOps(table.Resolver!).AppendFilesAsync(table.Metadata, await WriteAsync(table, table.Resolver!, 4, 5)));
        var expected = Rows(engine, 1, 2, 3).Concat(Rows("ew", 4, 5)).ToList();
        Assert.Equal(expected, Scan(engine, ns));

        Write(engine, ns, [6]);
        expected.AddRange(Rows(engine, 6));
        var reloaded = await catalog.LoadTableAsync(id);
        Assert.Equal(expected, await RowsAsync(reloaded, reloaded.Resolver!));
    }

    /// <summary>
    /// <c>write.metadata.path</c> (#1172) set by Spark when it creates the table: Spark (through Java's
    /// <c>RESTTableOperations</c>) and EW both put their manifests and manifest lists under it, next to the metadata the
    /// server writes there, and each reads the other's commits.
    /// </summary>
    [SkippableFact]
    public async Task UnderWriteMetadataPath_SparkAndEwPutManifestsInOnePlace_AndReadEachOthersRows()
    {
        await fixture.StartAsync();
        IcebergSpark.Require();
        var ns = "m_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var id = new TableIdentifier(new Namespace([ns]), "t");
        string meta = fixture.WarehouseUri + "/meta_" + ns;
        IcebergSpark.RestWrite(fixture.Uri, ns, "t", [1, 2], SparkCredential,
            new Dictionary<string, string> { ["write.metadata.path"] = meta + "/", ["format-version"] = "2" });

        var resolver = TestResolvers.For(new LocalTableFileSystem(fixture.Warehouse));
        using var catalog = await fixture.CatalogAsync(resolver, new Dictionary<string, string> { ["credential"] = "ew:test-secret" });
        var table = await catalog.LoadTableAsync(id);
        // The value as Spark stored it, in its own spelling of the same location (file:/C:/... for file:///C:/...).
        var metaLocation = StorageLocation.Parse(meta);
        Assert.Equal(metaLocation, StorageLocation.Parse(table.Metadata.Properties["write.metadata.path"].TrimEnd('/')));
        StorageLocation DirectoryOf(string file) => StorageLocation.Parse(file.Substring(0, file.LastIndexOf('/')));
        var append = new AppendFiles(table.Resolver!);
        foreach (var file in await WriteAsync(table, table.Resolver!, 3, 4))
            append.AppendFile(file);
        await append.CommitAsync(catalog, id);
        Assert.Equal(Rows("spark", 1, 2).Concat(Rows("ew", 3, 4)).ToList(), Scan("spark", ns));

        IcebergSpark.RestWrite(fixture.Uri, ns, "t", [5], SparkCredential);
        var loaded = await catalog.LoadTableAsync(id);
        Assert.Equal(Rows("spark", 1, 2).Concat(Rows("ew", 3, 4)).Concat(Rows("spark", 5)).ToList(),
            await RowsAsync(loaded, loaded.Resolver!));

        // Three snapshots (Spark, EW, Spark), each with its manifest list and manifests where Java places them.
        Assert.Equal(3, loaded.Metadata.Snapshots.Count);
        Assert.Equal(metaLocation, DirectoryOf(loaded.MetadataLocation!));
        var fs = new LocationFileSystem(loaded.Resolver!);
        foreach (var snapshot in loaded.Metadata.Snapshots)
        {
            Assert.Equal(metaLocation, DirectoryOf(snapshot.ManifestList));
            foreach (var manifest in await ManifestIO.ReadManifestListAsync(fs, snapshot.ManifestList))
                Assert.Equal(metaLocation, DirectoryOf(manifest.ManifestPath));
        }
    }

    /// <summary>
    /// Orphan removal over a <c>write.metadata.path</c> outside the table (#1173), where Spark and EW have both written
    /// manifests and the server its metadata files: EW deletes only the stray file, and Spark still reads every row.
    /// </summary>
    [SkippableFact]
    public async Task UnderWriteMetadataPath_EwRemovesOnlyTheOrphans_AndSparkStillReadsTheTable()
    {
        await fixture.StartAsync();
        IcebergSpark.Require();
        var ns = "o_" + Guid.NewGuid().ToString("N").Substring(0, 8);
        var id = new TableIdentifier(new Namespace([ns]), "t");
        string meta = fixture.WarehouseUri + "/meta_" + ns;
        IcebergSpark.RestWrite(fixture.Uri, ns, "t", [1, 2], SparkCredential,
            new Dictionary<string, string> { ["write.metadata.path"] = meta, ["format-version"] = "2" });
        var resolver = TestResolvers.For(new LocalTableFileSystem(fixture.Warehouse));
        using var catalog = await fixture.CatalogAsync(resolver, new Dictionary<string, string> { ["credential"] = "ew:test-secret" });
        var table = await catalog.LoadTableAsync(id);
        var append = new AppendFiles(table.Resolver!);
        foreach (var file in await WriteAsync(table, table.Resolver!, 3, 4))
            append.AppendFile(file);
        await append.CommitAsync(catalog, id);
        IcebergSpark.RestWrite(fixture.Uri, ns, "t", [5], SparkCredential);
        string stray = Path.Combine(new Uri(meta).LocalPath, $"snap-1-1-{Guid.NewGuid()}.avro");
        File.WriteAllBytes(stray, [1, 2, 3]);
        int before = Directory.GetFiles(new Uri(meta).LocalPath).Length;

        OrphanFilesResult result;
        using (OperationClock.Fix(DateTimeOffset.UtcNow.AddDays(10)))
        {
            table = await catalog.LoadTableAsync(id);
            result = await new DeleteOrphanFiles(table.Resolver).Location(meta).ExecuteAsync(catalog, id);
        }

        Assert.Equal([StorageLocation.Parse(new Uri(stray).AbsoluteUri)], result.DeletedFiles.Select(StorageLocation.Parse));
        Assert.Empty(result.FailedDeletes);
        Assert.Equal(before - 1, Directory.GetFiles(new Uri(meta).LocalPath).Length);
        Assert.Equal(Rows("spark", 1, 2).Concat(Rows("ew", 3, 4)).Concat(Rows("spark", 5)).ToList(), Scan("spark", ns));
    }

    private void Write(string engine, string ns, long[] ids)
    {
        if (engine == "pyiceberg")
            PyIceberg.RestWrite(fixture.Uri, ns, "t", ids);
        else if (engine == "duckdb")
            DuckDbIceberg.RestWrite(fixture.Uri, ns, "t", ids);
        else
            IcebergSpark.RestWrite(fixture.Uri, ns, "t", ids, SparkCredential);
    }

    private List<(long, string)> Scan(string engine, string ns)
    {
        var result = engine switch
        {
            "pyiceberg" => PyIceberg.RestScan(fixture.Uri, ns, "t"),
            "duckdb" => DuckDbIceberg.RestScan(fixture.Uri, ns, "t"),
            _ => IcebergSpark.RestScan(fixture.Uri, ns, "t", SparkCredential),
        };
        return result.GetProperty("rows").EnumerateArray()
            .Select(r => (r[0].GetInt64(), r[1].GetString()!))
            .OrderBy(r => r.Item1).ToList();
    }

    private const string SparkCredential = "spark:test-secret";

    /// <summary>The rows each writer writes: an id and its name, prefixed by who wrote it.</summary>
    private static IEnumerable<(long, string)> Rows(string writer, params long[] ids) =>
        ids.Select(i => (i, writer switch { "pyiceberg" => "py", "duckdb" => "duck", "spark" => "spark", _ => "ew" } + i));

    private static async Task<IReadOnlyList<EngineeredWood.Iceberg.Manifest.DataFile>> WriteAsync(Table table, StorageResolver resolver, params long[] ids)
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("id").DataType(Apache.Arrow.Types.Int64Type.Default).Nullable(false))
            .Field(f => f.Name("name").DataType(Apache.Arrow.Types.StringType.Default).Nullable(true))
            .Build();
        var batch = new RecordBatch(schema,
        [
            new Int64Array.Builder().AppendRange(ids).Build(),
            new StringArray.Builder().AppendRange(ids.Select(i => "ew" + i)).Build(),
        ], ids.Length);
        await using var writer = new IcebergDataFileWriter(table.Metadata, resolver);
        await writer.WriteAsync(batch);
        return await writer.CompleteAsync();
    }

    private static async Task<List<(long, string)>> RowsAsync(Table table, StorageResolver resolver)
    {
        var rows = new List<(long, string)>();
        var plan = await new TableScan(table.Metadata, resolver).PlanFilesAsync();
        await foreach (var batch in new IcebergTableReader(table.Metadata, resolver).ReadAsync(plan))
        {
            var ids = (Int64Array)batch.Column("id");
            var names = (StringArray)batch.Column("name");
            for (int i = 0; i < batch.Length; i++)
                rows.Add((ids.GetValue(i)!.Value, names.GetString(i)));
        }
        return rows.OrderBy(r => r.Item1).ToList();
    }
}
