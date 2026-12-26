// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Globalization;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Data.Writing;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Corpus;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Iceberg.Tests.Writing;

/// <summary>
/// The metrics oracle: each data file Spark (Iceberg Java 1.12) wrote into the corpus is written again, its rows in
/// its order, under the schema and partition spec Spark wrote it with, and the <see cref="DataFile"/> EW makes must
/// carry the metrics Spark's manifest entry does, byte for byte: value, null and NaN counts and lower and upper bounds
/// (truncation, nested leaves, floats, decimals, UUIDs and every temporal type), and the same partition tuple in a
/// directory of the same name. EW leaves out UUID bounds that are inverted in Java's own order, as Java would skip
/// files that match by them (#1261). Column sizes are left out, since another Parquet writer's encodings differ.
/// </summary>
public sealed class SparkWriterMetricsCorpusTests : IDisposable
{
    private const string Warehouse = "file:/ew-writer/wh";

    // Variants read as the variant extension, reassembled, as the table reader reads them.
    private static readonly ParquetReadOptions ReadOptions = new()
    {
        DecimalOutput = DecimalOutputKind.Decimal128,
        ExtensionRegistry = VariantRegistry(),
    };

    private static ExtensionTypeRegistry VariantRegistry()
    {
        var registry = new ExtensionTypeRegistry();
        registry.Register(VariantExtensionDefinition.Instance);
        return registry;
    }

    private readonly string _root = Path.Combine(Path.GetTempPath(), "ew-writer-" + Guid.NewGuid().ToString("N").Substring(0, 8));
    private readonly StorageResolver _resolver;

    public SparkWriterMetricsCorpusTests()
    {
        Directory.CreateDirectory(_root);
        _resolver = new StorageResolver().Register(StorageLocation.Parse(Warehouse), new LocalTableFileSystem(_root));
    }

    public void Dispose()
    {
        if (Directory.Exists(_root))
            Directory.Delete(_root, recursive: true);
    }

    private static IcebergCorpus Corpus => IcebergCorpus.Spark;

    // Every table but namemap and hivepart (files without field ids, registered by add_files), and tables with no data
    // file. variant_shred's table sets write.parquet.shred-variants, so its file is shredded as Java shreds it (#1252).
    [Theory]
    [InlineData("t_bucket", 12)]
    [InlineData("t_truncate", 12)]
    [InlineData("t_temporal", 24)]
    [InlineData("t_javatypes", 4)]
    [InlineData("dv_multi", 3)]
    [InlineData("v2_posdel", 6)]
    [InlineData("v2_eqdel", 3)]
    [InlineData("eqdel_ranges", 4)]
    [InlineData("v2_to_v3", 3)]
    [InlineData("defaults", 2)]
    [InlineData("branches", 2)]
    [InlineData("compacted", 1)]
    [InlineData("v1", 10)]
    [InlineData("v1_v2", 4)]
    [InlineData("promote", 7)]
    [InlineData("evolve", 5)]
    [InlineData("nested", 2)]
    [InlineData("spec_evo", 7)]
    [InlineData("variant", 1)]
    [InlineData("variant_shred", 1)]
    public async Task RewrittenFilesCarrySparksMetrics(string table, int expectedFiles)
    {
        var md = Corpus.Metadata(table);
        var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var fs = Corpus.FileSystem;

        int compared = 0;
        foreach (var mle in await ManifestIO.ReadSnapshotManifestListAsync(fs, md, current, default))
        {
            if (mle.Content != ManifestContent.Data)
                continue;
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, md, current, mle, default))
            {
                if (entry.Status == ManifestEntryStatus.Deleted)
                    continue;
                if (await CompareAsync(table, md, mle.PartitionSpecId, entry.DataFile, compared))
                    compared++;
            }
        }

        Assert.Equal(expectedFiles, compared);
    }

    /// <summary>
    /// The variant metrics oracle (#1240), apart from EW's writer: the metrics are derived from the footer of Spark's
    /// own file (<see cref="RewrittenFilesCarrySparksMetrics"/> rewrites it, #1252), and must be the counts and the path-keyed bounds Spark's
    /// manifest entry carries, byte for byte. <c>variant</c> is unshredded (counts only); <c>variant_shred</c> shreds
    /// an int8, a decimal, a string field that is an int in one row (so it gets no bound) and an array (none either).
    /// </summary>
    [Theory]
    [InlineData("variant", 1, false)]
    [InlineData("variant_shred", 1, true)]
    public async Task VariantMetricsFromSparksFooterAreSparks(string table, int expectedFiles, bool bounded)
    {
        var md = Corpus.Metadata(table);
        var schema = md.Schemas.Single(s => s.SchemaId == md.CurrentSchemaId);
        int variantId = schema.Fields.Single(f => f.Type is VariantType).Id;
        var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var metrics = new FileMetrics(schema, MetricsConfig.From(md.Properties, schema, md.SortOrders.SingleOrDefault(o => o.OrderId == md.DefaultSortOrderId)));

        int compared = 0;
        foreach (var mle in await ManifestIO.ReadSnapshotManifestListAsync(Corpus.FileSystem, md, current, default))
        {
            if (mle.Content != ManifestContent.Data)
                continue;
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(Corpus.FileSystem, md, current, mle, default))
            {
                if (entry.Status == ManifestEntryStatus.Deleted)
                    continue;
                var spark = entry.DataFile;
                string where = $"{table} {Path.GetFileName(spark.FilePath)}";
                var (footer, _) = await ReadAsync(Corpus.LocalPath(spark.FilePath));
                var ew = metrics.Compute(footer, new ValueBounds(metrics.BoundedValueColumns));

                Assert.Equal(spark.ValueCounts![variantId], ew.ValueCounts[variantId]);
                Assert.Equal(spark.NullValueCounts![variantId], ew.NullValueCounts[variantId]);
                AssertBounds(Only(spark.LowerBounds, variantId), Only(ew.LowerBounds, variantId), where + " lower_bounds");
                AssertBounds(Only(spark.UpperBounds, variantId), Only(ew.UpperBounds, variantId), where + " upper_bounds");
                Assert.Equal(bounded, ew.LowerBounds.ContainsKey(variantId));
                Assert.False(ew.ColumnSizes.ContainsKey(variantId), $"{where}: Java records no size for a variant");
                compared++;
            }
        }

        Assert.Equal(expectedFiles, compared);

        static Dictionary<int, byte[]> Only(IReadOnlyDictionary<int, byte[]>? bounds, int id) =>
            bounds is not null && bounds.TryGetValue(id, out byte[]? b) ? new Dictionary<int, byte[]> { [id] = b } : [];
    }

    private async Task<bool> CompareAsync(string table, TableMetadata md, int specId, DataFile spark, int ordinal)
    {
        string where = $"{table} {Path.GetFileName(spark.FilePath)}";
        var (footer, batches) = await ReadAsync(Corpus.LocalPath(spark.FilePath));

        // The schema Spark wrote the file with: the latest whose field ids are the file's and whose types its columns
        // have (a column renamed later keeps its id; one promoted later does not keep its type).
        var fileIds = footer.Schema.Skip(1).Where(e => e.FieldId is not null).Select(e => e.FieldId!.Value).ToHashSet();
        // A file Spark rewrote carries its rows' lineage columns: rewriting rows is the snapshot producer's (#1064).
        if (fileIds.Any(MetadataColumns.IsMetadataColumn))
            return false;
        var candidates = md.Schemas.Where(s => AllIds(s).SetEquals(fileIds)).OrderByDescending(s => s.SchemaId).ToList();
        Assert.True(candidates.Count > 0, $"{where}: no schema has the file's field ids {string.Join(",", fileIds.OrderBy(i => i))}");

        string location = $"{Warehouse}/{table}-{ordinal}";
        var properties = md.Properties.Where(p => !p.Key.StartsWith("write.data.path", StringComparison.Ordinal))
            .ToDictionary(p => p.Key, p => p.Value);
        DataFile? written = null;
        foreach (var schema in candidates)
        {
            var target = md with
            {
                Location = location,
                CurrentSchemaId = schema.SchemaId,
                DefaultSpecId = specId,
                Properties = properties,
            };
            await using var writer = new IcebergDataFileWriter(target, _resolver);
            try
            {
                foreach (var batch in batches)
                    await writer.WriteAsync(batch);
            }
            catch (ArgumentException) when (schema != candidates[candidates.Count - 1])
            {
                continue;
            }

            written = Assert.Single(await writer.CompleteAsync());
            break;
        }

        var ew = written!;
        Assert.True(spark.RecordCount == ew.RecordCount, $"{where}: record count");
        AssertCounts(spark.ValueCounts, ew.ValueCounts, where + " value_counts");
        AssertCounts(spark.NullValueCounts, ew.NullValueCounts, where + " null_value_counts");
        AssertCounts(spark.NanValueCounts, ew.NanValueCounts, where + " nan_value_counts");
        var invertedUuids = ManifestValues.BoundColumnTypes(candidates[0]).Where(c => c.Value is UuidType)
            .Select(c => c.Key)
            .Where(id => spark.LowerBounds?.ContainsKey(id) == true && CompareAsJava(spark.LowerBounds[id], spark.UpperBounds![id]) > 0)
            .ToHashSet();
        AssertBounds(Except(spark.LowerBounds), ew.LowerBounds, where + " lower_bounds");
        AssertBounds(Except(spark.UpperBounds), ew.UpperBounds, where + " upper_bounds");
        Dictionary<int, byte[]>? Except(IReadOnlyDictionary<int, byte[]>? bounds) =>
            bounds?.Where(b => !invertedUuids.Contains(b.Key)).ToDictionary(b => b.Key, b => b.Value);
        Assert.Equal(spark.ColumnSizes?.Keys.OrderBy(k => k), ew.ColumnSizes?.Keys.OrderBy(k => k));

        // A variant column is laid out as Spark's: unshredded, or shredded into the same typed_value (#1252).
        var (ewFooter, _) = await ReadAsync(Path.Combine(_root, ew.FilePath.Substring(Warehouse.Length + 1)));
        Assert.Equal(VariantLayouts(footer), VariantLayouts(ewFooter));

        var spec = md.PartitionSpecs.Single(s => s.SpecId == specId);
        if (spec.Fields.Count == 0)
        {
            Assert.Null(ew.Partition);
        }
        else
        {
            Assert.True(Equals(spark.Partition, ew.Partition), $"{where}: partition {spark.Partition} vs {ew.Partition}");
        }

        if (spec.Fields.All(f => f.Transform is VoidTransform))
        {
            // No directory of its own, as Java writes a file of a spec with no fields or only void ones.
            Assert.Equal(md.Location.TrimEnd('/') + "/data/" + spark.FilePath.Substring(spark.FilePath.LastIndexOf('/') + 1), spark.FilePath);
            Assert.Equal(location + "/data/" + Path.GetFileName(ew.FilePath), ew.FilePath);
        }
        else
        {
            Assert.Equal(
                PartitionDirectory(spark.FilePath, md.Location.TrimEnd('/') + "/data/"),
                PartitionDirectory(ew.FilePath, location + "/data/"));
        }

        return true;
    }

    /// <summary><c>java.util.UUID.compareTo</c>: the high halves, signed, then the low ones.</summary>
    private static int CompareAsJava(byte[] a, byte[] b)
    {
        int high = BinaryPrimitives.ReadInt64BigEndian(a).CompareTo(BinaryPrimitives.ReadInt64BigEndian(b));
        return high != 0
            ? high
            : BinaryPrimitives.ReadInt64BigEndian(a.AsSpan(8)).CompareTo(BinaryPrimitives.ReadInt64BigEndian(b.AsSpan(8)));
    }

    /// <summary>Each variant column's schema elements, one line each: name, repetition, type, annotation, field id.</summary>
    private static List<string> VariantLayouts(FileMetaData footer)
    {
        var lines = new List<string>();
        var elements = footer.Schema;
        for (int i = 0; i < elements.Count; i++)
        {
            if (elements[i].LogicalType is LogicalType.VariantType)
                Add(i, 0);
        }
        return lines;

        int Add(int index, int depth)
        {
            var e = elements[index];
            lines.Add($"{new string(' ', depth * 2)}{e.RepetitionType} {e.Type?.ToString() ?? "group"} {e.Name} {e.LogicalType} id={e.FieldId}");
            int next = index + 1;
            for (int c = 0; c < (e.NumChildren ?? 0); c++)
                next = Add(next, depth + 1);
            return next;
        }
    }

    private static string PartitionDirectory(string path, string dataLocation)
    {
        Assert.StartsWith(dataLocation, path, StringComparison.Ordinal);
        string relative = path.Substring(dataLocation.Length);
        int slash = relative.LastIndexOf('/');
        Assert.True(slash > 0, $"{path} is not in a partition directory");
        return relative.Substring(0, slash);
    }

    private static void AssertCounts(IReadOnlyDictionary<int, long>? expected, IReadOnlyDictionary<int, long>? actual, string where)
    {
        string Show(IReadOnlyDictionary<int, long>? m) =>
            m is null ? "" : string.Join(", ", m.OrderBy(p => p.Key).Select(p => $"{p.Key}={p.Value}"));
        Assert.True(Show(expected) == Show(actual), $"{where}: Spark {{{Show(expected)}}}, EW {{{Show(actual)}}}");
    }

    private static void AssertBounds(IReadOnlyDictionary<int, byte[]>? expected, IReadOnlyDictionary<int, byte[]>? actual, string where)
    {
        string Show(IReadOnlyDictionary<int, byte[]>? m) => m is null
            ? ""
            : string.Join(", ", m.OrderBy(p => p.Key).Select(p => $"{p.Key}={string.Concat(p.Value.Select(b => b.ToString("x2", CultureInfo.InvariantCulture)))}"));
        Assert.True(Show(expected) == Show(actual), $"{where}: Spark {{{Show(expected)}}}, EW {{{Show(actual)}}}");
    }

    private static HashSet<int> AllIds(Schema schema)
    {
        var ids = new HashSet<int>();
        foreach (var field in schema.Fields)
            Add(field.Id, field.Type);
        return ids;

        void Add(int id, IcebergType type)
        {
            ids.Add(id);
            switch (type)
            {
                case StructType s:
                    foreach (var f in s.Fields)
                        Add(f.Id, f.Type);
                    break;
                case ListType l:
                    Add(l.ElementId, l.ElementType);
                    break;
                case MapType m:
                    Add(m.KeyId, m.KeyType);
                    Add(m.ValueId, m.ValueType);
                    break;
            }
        }
    }

    private static async Task<(FileMetaData Footer, List<RecordBatch> Batches)> ReadAsync(string path)
    {
        var file = new LocalRandomAccessFile(path);
        using var reader = new ParquetFileReader(file, ownsFile: true, ReadOptions);
        var footer = await reader.ReadMetadataAsync();
        var batches = new List<RecordBatch>();
        await foreach (var batch in reader.ReadAllAsync())
            batches.Add(batch);
        return (footer, batches);
    }
}
