// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using static EngineeredWood.Iceberg.Tests.Commits.ConflictMatrixTests;

namespace EngineeredWood.Iceberg.Tests.Catalog;

/// <summary>
/// <para>Where metadata files go under <c>write.metadata.path</c> (#1172), against Iceberg Java 1.12 itself.
/// <c>TestData/metadata-path/MetadataPathOracle.java</c> created a table per case in core's <c>InMemoryCatalog</c> (a
/// metastore catalog), appended twice (the second append merging both manifests into one) and computed partition
/// statistics, recording where the metadata JSON, manifest list, manifests and statistics file went; and created or
/// altered a table with <c>HadoopTables</c>, recording its refusals. Here the same steps run on EngineeredWood's
/// <see cref="InMemoryCatalog"/> and <see cref="FileSystemTables"/>, and each file must go in the directory Java's
/// went in.</para>
/// <para>Where Java writes a file at no absolute location (a value of <c>s3://</c>, <c>/</c> or a relative path), EW
/// refuses the commit instead: it writes only absolute locations.</para>
/// </summary>
public sealed class MetadataPathOracleTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"iceberg-metadata-path-oracle-{Guid.NewGuid():N}");
    private readonly StorageResolver _resolver;

    /// <summary>Cases Java runs and EW refuses, as the remarks say.</summary>
    private static readonly HashSet<string> RefusedByEw = new(StringComparer.Ordinal) { "scheme-only", "root", "relative" };

    public MetadataPathOracleTests()
    {
        Directory.CreateDirectory(Path.Combine(_root, "s3"));
        Directory.CreateDirectory(Path.Combine(_root, "gs"));
        Directory.CreateDirectory(Path.Combine(_root, "local"));
        _resolver = new StorageResolver()
            .Register("s3://bucket", new LocalTableFileSystem(Path.Combine(_root, "s3")))
            .Register("gs://other", new LocalTableFileSystem(Path.Combine(_root, "gs")));
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
    }

    private static readonly Lazy<JsonElement> Vectors = new(() =>
    {
        var path = Path.Combine(AppContext.BaseDirectory, "TestData", "metadata-path", "metadata-path-vectors.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return doc.RootElement.Clone();
    });

    public static TheoryData<string> MetastoreCases()
    {
        var data = new TheoryData<string>();
        foreach (var c in Vectors.Value.GetProperty("metastore").EnumerateArray())
            data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    public static TheoryData<string> HadoopCases()
    {
        var data = new TheoryData<string>();
        foreach (var c in Vectors.Value.GetProperty("hadoop").EnumerateArray())
            data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    [Fact]
    public void TheVectorsCoverEveryCase()
    {
        Assert.Equal(11, Vectors.Value.GetProperty("metastore").GetArrayLength());
        Assert.Equal(3, Vectors.Value.GetProperty("hadoop").GetArrayLength());
    }

    private static JsonElement Case(string kind, string name) =>
        Vectors.Value.GetProperty(kind).EnumerateArray().Single(c => c.GetProperty("name").GetString() == name);

    private static string Directory_(string location) => location.Substring(0, location.LastIndexOf('/'));

    [Theory]
    [MemberData(nameof(MetastoreCases))]
    public async Task AMetastoreCatalog_PlacesEachFileWhereJavaDoes(string name)
    {
        var java = Case("metastore", name);
        string location = java.GetProperty("location").GetString()!;
        var properties = new Dictionary<string, string>
        {
            ["format-version"] = "2",
            [SnapshotProducer.MinCountToMergeProperty] = "2",
        };
        if (java.GetProperty("property").GetString() is { } value)
            properties["write.metadata.path"] = value;

        var catalog = TestCatalogs.InMemory("s3://bucket/wh", _resolver);
        var id = new TableIdentifier(Namespace.Of("db"), "t");
        await catalog.CreateNamespaceAsync(id.Namespace);

        if (java.TryGetProperty("error", out var error))
        {
            // "IllegalArgumentException: path must not be null or empty"
            var e = await Assert.ThrowsAsync<ArgumentException>(() =>
                catalog.CreateTableAsync(id, TableSchema, Spec, location: location, properties: properties));
            Assert.Contains(error.GetString()!.Substring("IllegalArgumentException: ".Length), e.Message, StringComparison.Ordinal);
            return;
        }
        if (RefusedByEw.Contains(name))
        {
            var e = await Assert.ThrowsAsync<ArgumentException>(() =>
                catalog.CreateTableAsync(id, TableSchema, Spec, location: location, properties: properties));
            Assert.Contains("not an absolute location", e.Message, StringComparison.Ordinal);
            return;
        }

        var created = await catalog.CreateTableAsync(id, TableSchema, Spec, location: location, properties: properties);
        await new AppendFiles(_resolver).AppendFile(DataFile("f1", 1, 1, 1, 1)).CommitAsync(catalog, id);
        var table = await new AppendFiles(_resolver).MergeManifests().AppendFile(DataFile("f2", 2, 1, 2, 2)).CommitAsync(catalog, id);
        var stats = await new ComputePartitionStatistics(_resolver).ExecuteAsync(catalog, id);

        string expected = Directory_(java.GetProperty("manifestList").GetString()!);
        Assert.Equal(Directory_(java.GetProperty("metadataJson").GetString()!), Directory_(created.MetadataLocation!));
        var snapshot = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId);
        Assert.Equal(expected, Directory_(snapshot.ManifestList));
        var manifests = await ManifestIO.ReadManifestListAsync(new LocationFileSystem(_resolver), snapshot.ManifestList);
        Assert.Equal(
            java.GetProperty("manifests").EnumerateArray().Select(m => Directory_(m.GetString()!)).ToList(),
            manifests.Select(m => Directory_(m.ManifestPath)).ToList());
        Assert.Equal(Directory_(java.GetProperty("partitionStats").GetString()!), Directory_(stats.StatisticsFile!.StatisticsPath));
    }

    [Theory]
    [MemberData(nameof(HadoopCases))]
    public async Task FileSystemTables_RefusesWhatJavasHadoopTablesRefuses(string name)
    {
        var java = Case("hadoop", name);
        var tables = new FileSystemTables(new StorageResolver().Register(new LocalTableFileSystem(Path.Combine(_root, "local"))));
        string? value = java.GetProperty("property").GetString();
        var properties = value is null ? new Dictionary<string, string>() : new Dictionary<string, string> { ["write.metadata.path"] = value };
        string location = new Uri(Path.Combine(_root, "local", "t-" + name)).AbsoluteUri;

        static void Check(string javaResult, Exception? e)
        {
            if (javaResult == "ok")
            {
                Assert.Null(e);
                return;
            }
            Assert.IsType<ArgumentException>(e);
            Assert.StartsWith(javaResult.Substring("IllegalArgumentException: ".Length), e!.Message, StringComparison.Ordinal);
        }

        Check(java.GetProperty("create").GetString()!,
            await Record.ExceptionAsync(() => tables.CreateTableAsync(location, TableSchema, Spec, properties: properties)));

        if (java.TryGetProperty("set", out var set))
        {
            string plain = new Uri(Path.Combine(_root, "local", "plain-" + name)).AbsoluteUri;
            await tables.CreateTableAsync(plain, TableSchema, Spec);
            Check(set.GetString()!, await Record.ExceptionAsync(() => tables.CommitWithRetryAsync(plain, (md, _) =>
                new ValueTask<TableMetadata>(new PropertiesUpdate(md).Set("write.metadata.path", value!).Apply()))));
        }
    }
}
