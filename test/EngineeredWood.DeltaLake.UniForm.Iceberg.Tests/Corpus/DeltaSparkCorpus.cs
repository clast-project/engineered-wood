// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Corpus;

using System.Collections.Concurrent;
using System.Text.Json;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using Ice = global::EngineeredWood.Iceberg;
using IceExpressions = global::EngineeredWood.Iceberg.Expressions;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// One committed corpus in <c>TestData/corpus/delta-spark-&lt;version&gt;</c>: Delta tables written by that delta-spark
/// with UniForm Iceberg on, each with the Iceberg metadata delta-spark's converter wrote for its last version and the
/// rows delta-spark reads from it (<c>Interop/spark/generate_metrics_corpus.py</c>).
/// </summary>
/// <remarks>
/// delta-spark wrote its Iceberg metadata under a neutral location, recorded as <c>warehouse_uri</c> in
/// <c>corpus.json</c>, and names every file by an absolute location under it. <see cref="Resolver"/> maps that
/// prefix onto the committed copy. The Delta logs hold paths relative to each table and need no mapping.
/// </remarks>
internal sealed class DeltaSparkCorpus
{
    /// <summary>The delta-spark versions with a corpus: 4.3.1 on Spark 4.1 (V1, V2) and 4.4.1 on Spark 4.2 (V1-V3).</summary>
    public static readonly IReadOnlyList<string> Versions = ["4.3.1", "4.4.1"];

    private static readonly ConcurrentDictionary<string, DeltaSparkCorpus> Loaded = new(StringComparer.Ordinal);

    private readonly string _root;
    private readonly JsonElement _rows;

    private DeltaSparkCorpus(string version)
    {
        Version = version;
        _root = SourceDirectory(version);
        Info = JsonDocument.Parse(File.ReadAllText(Path.Combine(_root, "corpus.json"))).RootElement;
        _rows = JsonDocument.Parse(File.ReadAllText(Path.Combine(_root, "expected-rows.json"))).RootElement.GetProperty("tables");
        WarehouseUri = Info.GetProperty("warehouse_uri").GetString()!.TrimEnd('/');
        Resolver = new StorageResolver().Register(StorageLocation.Parse(WarehouseUri), new LocalTableFileSystem(WarehouseDirectory));
    }

    public static DeltaSparkCorpus For(string version) => Loaded.GetOrAdd(version, v => new DeltaSparkCorpus(v));

    public string Version { get; }

    public JsonElement Info { get; }

    public string WarehouseUri { get; }

    /// <summary>Reaches every location delta-spark's Iceberg metadata names, in the committed copy.</summary>
    public StorageResolver Resolver { get; }

    public string WarehouseDirectory => Path.Combine(_root, "wh");

    public IEnumerable<string> Tables => Info.GetProperty("tables").EnumerateObject().Select(p => p.Name);

    public JsonElement Table(string name) => Info.GetProperty("tables").GetProperty(name);

    /// <summary>The tables delta-spark converted (the others record why it could not).</summary>
    public IEnumerable<string> ConvertedTableNames =>
        Tables.Where(t => Table(t).GetProperty("metadata").ValueKind == JsonValueKind.String);

    /// <summary>The rows delta-spark reads from the table at its last version (<see cref="CorpusRows"/> says how each
    /// value is written).</summary>
    public IReadOnlyList<JsonElement> ExpectedRows(string table) => _rows.GetProperty(table).EnumerateArray().ToList();

    /// <summary>Every corpus's converted tables, as (version, table) theory data.</summary>
    public static TheoryData<string, string> ConvertedTables()
    {
        var data = new TheoryData<string, string>();
        foreach (string version in Versions)
        {
            foreach (string name in For(version).ConvertedTableNames)
                data.Add(version, name);
        }

        return data;
    }

    /// <summary>The Iceberg metadata delta-spark wrote for the table's last Delta version.</summary>
    public Ice.TableMetadata DeltaSparkMetadata(string table)
    {
        string relative = Table(table).GetProperty("metadata").GetString()!;
        string text = File.ReadAllText(Path.Combine(WarehouseDirectory, table, relative.Replace('/', Path.DirectorySeparatorChar)));
        return Ice.Serialization.IcebergJsonSerializer.Deserialize<Ice.TableMetadata>(text);
    }

    /// <summary>The live data files of delta-spark's current snapshot, by path relative to the table.</summary>
    public async Task<IReadOnlyDictionary<string, IceManifest.DataFile>> DeltaSparkFilesAsync(string table)
    {
        var metadata = DeltaSparkMetadata(table);
        return await FilesAsync(metadata, Resolver);
    }

    /// <summary>A copy of the Delta table alone (its log, data files and deletion vectors, not delta-spark's Iceberg
    /// metadata) in <paramref name="directory"/>, which a conversion can then write into.</summary>
    public void CopyDeltaTable(string table, string directory)
    {
        string source = Path.Combine(WarehouseDirectory, table);
        foreach (string file in Directory.EnumerateFiles(source, "*", SearchOption.AllDirectories))
        {
            string relative = file.Substring(source.Length + 1);
            if (relative.StartsWith("metadata" + Path.DirectorySeparatorChar, StringComparison.Ordinal))
                continue;
            string target = Path.Combine(directory, relative);
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }

    /// <summary>
    /// Copies the Delta table into <paramref name="directory"/> and converts its last version with EW's converter, as
    /// a first conversion (in one snapshot). Returns the Iceberg metadata and a resolver for the copy.
    /// </summary>
    public async Task<(Ice.TableMetadata Metadata, StorageResolver Resolver)> ConvertWithEwAsync(string table, string directory)
    {
        CopyDeltaTable(table, directory);
        var fs = new LocalTableFileSystem(directory);
        var resolver = new StorageResolver().Register(fs);
        string location = fs.Location.ToString();

        await using (var delta = await DeltaTable.OpenAsync(fs, new DeltaTableOptions()))
        {
            Assert.Equal(Table(table).GetProperty("delta_version").GetInt64(), delta.CurrentSnapshot.Version);
            await new IcebergUniversalFormatConverter(resolver, location).ConvertAsync(new UniversalFormatConversionContext
            {
                Log = new TransactionLog(fs),
                CommittedVersion = delta.CurrentSnapshot.Version,
                Snapshot = delta.CurrentSnapshot,
            }, CancellationToken.None);
        }

        return ((await new Ice.FileSystemTables(resolver).LoadTableAsync(location)).Metadata, resolver);
    }

    /// <summary>A table's live data files, keyed by their path relative to the table's location, unescaped: the
    /// two converters spell the same file differently (<c>file:/tmp/...</c> and <c>file:///C:/...</c>).</summary>
    public static async Task<IReadOnlyDictionary<string, IceManifest.DataFile>> FilesAsync(
        Ice.TableMetadata metadata, StorageResolver resolver)
    {
        if (metadata.CurrentSnapshotId is null)
            return new Dictionary<string, IceManifest.DataFile>();
        var plan = await new IceExpressions.TableScan(metadata, resolver).PlanFilesAsync();
        string prefix = metadata.Location.TrimEnd('/') + "/";
        return plan.Tasks.Select(t => t.File).ToDictionary(
            f =>
            {
                Assert.StartsWith(prefix, f.FilePath, StringComparison.Ordinal);
                return Uri.UnescapeDataString(f.FilePath.Substring(prefix.Length));
            },
            StringComparer.Ordinal);
    }

    /// <summary>
    /// The corpus in the source tree, found by walking up from the test output. It is not copied to the output: a
    /// column-mapped table's paths are long already, and a test copies the table it converts anyway.
    /// </summary>
    private static string SourceDirectory(string version)
    {
        string name = "delta-spark-" + version;
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            string candidate = Path.Combine(dir.FullName, "TestData", "corpus", name);
            if (Directory.Exists(candidate) && File.Exists(Path.Combine(dir.FullName, "EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.csproj")))
                return candidate;
        }

        throw new DirectoryNotFoundException(
            $"test/EngineeredWood.DeltaLake.UniForm.Iceberg.Tests/TestData/corpus/{name} not found above " + AppContext.BaseDirectory);
    }
}
