// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Corpus;

using System.Text.Json;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using Ice = global::EngineeredWood.Iceberg;
using IceExpressions = global::EngineeredWood.Iceberg.Expressions;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// The committed corpus in <c>TestData/corpus/delta-spark-4.4.1</c>: Delta tables written by delta-spark 4.4.1 with
/// UniForm Iceberg on, each with the Iceberg metadata delta-spark's converter wrote for its last version
/// (<c>Interop/spark/generate_metrics_corpus.py</c>).
/// </summary>
/// <remarks>
/// delta-spark wrote its Iceberg metadata under a neutral location, recorded as <c>warehouse_uri</c> in
/// <c>corpus.json</c>, and names every file by an absolute location under it. <see cref="Resolver"/> maps that
/// prefix onto the committed copy. The Delta logs hold paths relative to each table and need no mapping.
/// </remarks>
internal sealed class DeltaSparkCorpus
{
    public static readonly DeltaSparkCorpus Instance = new();

    private readonly string _root;

    private DeltaSparkCorpus()
    {
        _root = SourceDirectory();
        Info = JsonDocument.Parse(File.ReadAllText(Path.Combine(_root, "corpus.json"))).RootElement;
        WarehouseUri = Info.GetProperty("warehouse_uri").GetString()!.TrimEnd('/');
        Resolver = new StorageResolver().Register(StorageLocation.Parse(WarehouseUri), new LocalTableFileSystem(WarehouseDirectory));
    }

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

    /// <summary><see cref="ConvertedTableNames"/>, as theory data.</summary>
    public static TheoryData<string> ConvertedTables()
    {
        var data = new TheoryData<string>();
        foreach (string name in Instance.ConvertedTableNames)
            data.Add(name);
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

    /// <summary>A copy of the Delta table alone (its log and data files, not delta-spark's Iceberg metadata) in
    /// <paramref name="directory"/>, which a conversion can then write into.</summary>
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
    private static string SourceDirectory()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            string candidate = Path.Combine(dir.FullName, "TestData", "corpus", "delta-spark-4.4.1");
            if (Directory.Exists(candidate) && File.Exists(Path.Combine(dir.FullName, "EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.csproj")))
                return candidate;
        }

        throw new DirectoryNotFoundException(
            "test/EngineeredWood.DeltaLake.UniForm.Iceberg.Tests/TestData/corpus/delta-spark-4.4.1 not found above " + AppContext.BaseDirectory);
    }
}
