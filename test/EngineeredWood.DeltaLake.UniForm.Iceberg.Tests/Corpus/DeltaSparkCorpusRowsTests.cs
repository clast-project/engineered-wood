// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests.Corpus;

using EngineeredWood.IO;
using Ice = global::EngineeredWood.Iceberg;
using IceData = global::EngineeredWood.Iceberg.Data;
using IceExpressions = global::EngineeredWood.Iceberg.Expressions;

/// <summary>
/// <para>#1131: the rows of each corpus table (<see cref="DeltaSparkCorpus"/>), as delta-spark reads them from the Delta
/// table, read back through Iceberg: from EW's conversion of the table, and from delta-spark's own. With row tracking
/// (IcebergCompatV3) each row's <c>_row_id</c> must be its Delta row id and its <c>_last_updated_sequence_number</c> its
/// Delta row commit version, in both conversions.</para>
///
/// <para>delta-spark's conversion lists its deletion vectors as delete files pointing into Delta's own <c>.bin</c> files,
/// where EW's copies them into Puffin files: EW's Iceberg reader reads both.</para>
/// </summary>
public sealed class DeltaSparkCorpusRowsTests : IDisposable
{
    private static readonly Dictionary<string, string> Lineage = new(StringComparer.Ordinal)
    {
        ["_row_commit_version"] = "_last_updated_sequence_number",
    };

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"uniform-corpus-rows-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>EW converts each table, and its Iceberg table reads as delta-spark reads the Delta table.</summary>
    [Theory]
    [MemberData(nameof(DeltaSparkCorpus.ConvertedTables), MemberType = typeof(DeltaSparkCorpus))]
    public async Task EwsConversion_ReadsAsDeltaSparkReadsTheDeltaTable(string version, string table)
    {
        var corpus = DeltaSparkCorpus.For(version);
        var (metadata, resolver) = await corpus.ConvertWithEwAsync(table, Path.Combine(_root, table));
        await AssertRowsAsync(corpus, table, metadata, resolver);
    }

    /// <summary>delta-spark's own conversion of each table reads, through EW's Iceberg reader, as delta-spark reads the
    /// Delta table.</summary>
    [Theory]
    [MemberData(nameof(DeltaSparkCorpus.ConvertedTables), MemberType = typeof(DeltaSparkCorpus))]
    public async Task DeltaSparksConversion_ReadsAsDeltaSparkReadsTheDeltaTable(string version, string table)
    {
        var corpus = DeltaSparkCorpus.For(version);
        await AssertRowsAsync(corpus, table, corpus.DeltaSparkMetadata(table), corpus.Resolver);
    }

    /// <summary>Every snapshot delta-spark's metadata keeps, not only the current one, can be planned: the corpus holds
    /// its manifest list and manifests (a V3 conversion replays several commits into several snapshots).</summary>
    [Theory]
    [MemberData(nameof(DeltaSparkCorpus.ConvertedTables), MemberType = typeof(DeltaSparkCorpus))]
    public async Task EverySnapshotDeltaSparkKept_IsInTheCorpus(string version, string table)
    {
        var corpus = DeltaSparkCorpus.For(version);
        var metadata = corpus.DeltaSparkMetadata(table);
        foreach (var snapshot in metadata.Snapshots)
            await new IceExpressions.TableScan(metadata, corpus.Resolver).UseSnapshot(snapshot.SnapshotId).PlanFilesAsync();
    }

    /// <summary>The corpus holds what the tests above are meant to cover: V3 tables with row lineage, one with deletion
    /// vectors, in the corpus that can write them.</summary>
    [Fact]
    public void TheV3Tables_CarryLineageAndDeletionVectors()
    {
        var corpus = DeltaSparkCorpus.For("4.4.1");
        foreach (string table in new[] { "v3", "v3dv" })
        {
            Assert.Equal(3, corpus.DeltaSparkMetadata(table).FormatVersion);
            Assert.All(corpus.ExpectedRows(table), r => Assert.True(r.TryGetProperty("_row_id", out _)));
        }

        Assert.NotEmpty(Directory.GetFiles(Path.Combine(corpus.WarehouseDirectory, "v3dv"), "deletion_vector_*.bin"));
        Assert.DoesNotContain(DeltaSparkCorpus.For("4.3.1").Tables, t => t.StartsWith("v3", StringComparison.Ordinal));
    }

    private static async Task AssertRowsAsync(
        DeltaSparkCorpus corpus, string table, Ice.TableMetadata metadata, StorageResolver resolver)
    {
        var expectedRows = corpus.ExpectedRows(table);
        bool lineage = expectedRows.Count > 0 && expectedRows[0].TryGetProperty("_row_id", out _);
        Assert.Equal(lineage, metadata.FormatVersion >= 3);

        var schema = metadata.Schemas.Single(s => s.SchemaId == metadata.CurrentSchemaId);
        if (lineage)
            schema = schema with { Fields = [.. schema.Fields, Ice.MetadataColumns.RowId, Ice.MetadataColumns.LastUpdatedSequenceNumber] };

        var actual = new List<string>();
        Apache.Arrow.Schema? arrowSchema = null;
        if (metadata.CurrentSnapshotId is not null)
        {
            var plan = await new IceExpressions.TableScan(metadata, resolver).PlanFilesAsync();
            await foreach (var batch in new IceData.IcebergTableReader(metadata, resolver).ReadAsync(plan, schema))
            {
                arrowSchema ??= batch.Schema;
                actual.AddRange(CorpusRows.Of(batch));
            }
        }

        actual.Sort(StringComparer.Ordinal);
        Assert.True(arrowSchema is not null || expectedRows.Count == 0, $"{corpus.Version}/{table}: Iceberg read no batch");
        var expected = arrowSchema is null ? [] : CorpusRows.Expected(expectedRows, arrowSchema, Lineage);
        Assert.Equal(expected, actual);
    }
}
