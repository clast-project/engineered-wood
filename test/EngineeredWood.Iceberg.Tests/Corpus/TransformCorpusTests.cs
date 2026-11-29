// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// The partition transforms reproduce the partition tuples other engines wrote. In the partitioned tables almost
/// every data file holds one row, so its lower bound for a column is that row's value (and a null count of one
/// means null). Transforming those values under the file's own spec must give the file's tuple as the writer's
/// manifest records it. <c>t_temporal</c> covers four specs, one per batch of rows. iceberg-go's <c>v3_part</c>
/// adds a bucket and a day over a nanosecond timestamp, which Spark cannot write.
/// </summary>
public class TransformCorpusTests
{
    [Theory]
    [InlineData("spark", "t_bucket", 12)]
    [InlineData("spark", "t_truncate", 12)]
    [InlineData("spark", "t_temporal", 24)]
    [InlineData("spark", "t_javatypes", 3)] // 4 files; the fourth holds rows 1 and 4, which share a partition
    [InlineData("iceberg-go", "v3_part", 6)] // 8 written, 2 deleted by the second snapshot
    public async Task TransformsReproduceTheWritersPartitionTuples(string engine, string table, int expectedFiles)
    {
        var corpus = engine == "spark" ? IcebergCorpus.Spark : IcebergCorpus.IcebergGo;
        var md = corpus.Metadata(table);
        var schema = md.Schemas.Single(s => s.SchemaId == md.CurrentSchemaId);
        var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var fs = corpus.FileSystem;

        int compared = 0, fields = 0;
        foreach (var mle in await ManifestIO.ReadSnapshotManifestListAsync(fs, md, current, default))
        {
            var spec = md.PartitionSpecs.Single(s => s.SpecId == mle.PartitionSpecId);
            foreach (var entry in await ManifestIO.ReadSnapshotManifestAsync(fs, md, current, mle, default))
            {
                var file = entry.DataFile;
                if (entry.Status == ManifestEntryStatus.Deleted || file.Content != FileContent.Data || file.RecordCount != 1)
                    continue;

                foreach (var field in spec.Fields)
                {
                    var source = PartitionTypes.FindField(schema.Fields, field.SourceId)!.Type;
                    var resultType = PartitionTypes.ResultType(field.Transform, source);
                    string where = $"{table} spec {spec.SpecId} {field.Name} in {Path.GetFileName(file.FilePath)}";

                    var actual = field.Transform.Apply(source, RowValue(file, field.SourceId, source, where));
                    Assert.True(file.Partition!.TryGetValue(field.FieldId, out object? raw), $"{where}: no partition value");
                    if (raw is null)
                    {
                        Assert.True(actual.IsNull, $"{where}: {engine} wrote null, EW computed {actual}");
                    }
                    else
                    {
                        Assert.False(actual.IsNull, $"{where}: {engine} wrote {raw}, EW computed null");
                        var expected = ManifestValues.ToLiteral(resultType, raw);
                        Assert.True(
                            SingleValueBinary.Encode(resultType, expected).AsSpan()
                                .SequenceEqual(SingleValueBinary.Encode(resultType, actual)),
                            $"{where}: {engine} wrote {expected}, EW computed {actual}");
                    }

                    fields++;
                }

                compared++;
            }
        }

        Assert.Equal(expectedFiles, compared);
        Assert.True(fields >= compared, $"{table}: no partition fields compared");
    }

    /// <summary>The one row's value of a column: null when its null count is one, else its lower bound.</summary>
    private static LiteralValue RowValue(DataFile file, int fieldId, IcebergType type, string where)
    {
        if (file.NullValueCounts is { } nulls && nulls.TryGetValue(fieldId, out long n) && n == 1)
            return LiteralValue.Null;
        Assert.True(file.LowerBounds is { } lower && lower.ContainsKey(fieldId), $"{where}: no lower bound for field {fieldId}");
        Assert.True(file.LowerBounds![fieldId].AsSpan().SequenceEqual(file.UpperBounds![fieldId]),
            $"{where}: a one-row file's bounds differ (a truncated bound?)");
        return SingleValueBinary.Decode(type, file.LowerBounds[fieldId]);
    }
}
