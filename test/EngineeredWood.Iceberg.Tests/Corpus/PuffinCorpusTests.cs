// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Puffin;
using EngineeredWood.TableFormat;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// The deletion vectors Spark and iceberg-go wrote into the corpora, read two ways that must agree: by their
/// manifest entries' offset and size (as the table reader reads them), and through the Puffin footer.
/// </summary>
public class PuffinCorpusTests
{
    public static TheoryData<string, string> Tables()
    {
        var data = new TheoryData<string, string>();
        foreach (var corpus in new[] { IcebergCorpus.Spark, IcebergCorpus.IcebergGo })
        {
            foreach (string table in corpus.Tables)
                data.Add(corpus.Engine, table);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Tables))]
    public async Task DeletionVectorsAreWhereTheirEntriesSay(string engine, string table)
    {
        var corpus = engine == IcebergCorpus.Spark.Engine ? IcebergCorpus.Spark : IcebergCorpus.IcebergGo;
        var md = corpus.Metadata(table);
        var dvs = new Dictionary<(string, long?), DataFile>();
        foreach (var snapshot in md.Snapshots)
        {
            var plan = await new TableScan(md, corpus.Resolver).UseSnapshot(snapshot.SnapshotId).PlanFilesAsync();
            foreach (var delete in plan.Tasks.SelectMany(t => t.Deletes))
            {
                if (delete.File.FileFormat == FileFormat.Puffin)
                    dvs[(delete.File.FilePath, delete.File.ContentOffset)] = delete.File;
            }
        }

        foreach (var dv in dvs.Values)
        {
            var resolved = corpus.Resolver.Resolve(dv.FilePath);
            await using var reader = new PuffinReader(await resolved.FileSystem.OpenReadAsync(resolved.Path));
            var file = await reader.ReadFileMetadataAsync();
            var blob = Assert.Single(file.Blobs, b => b.Offset == dv.ContentOffset);

            Assert.Equal("deletion-vector-v1", blob.Type);
            Assert.Equal(dv.ContentSizeInBytes, blob.Length);
            Assert.Null(blob.CompressionCodec); // the spec stores DVs uncompressed
            Assert.Equal(dv.ReferencedDataFile, blob.Properties["referenced-data-file"]);
            Assert.Equal(dv.RecordCount.ToString(System.Globalization.CultureInfo.InvariantCulture), blob.Properties["cardinality"]);

            var positions = DeletionVectorBlob.Decode(await reader.ReadBlobAsync(blob));
            Assert.Equal(dv.RecordCount, positions.Count);
        }

        if (table is "dv_multi" or "v3_dv")
            Assert.NotEmpty(dvs);
    }
}
