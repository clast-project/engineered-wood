// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// <see cref="IcebergTableReader"/> over the iceberg-go corpus: each table's current snapshot reads the rows iceberg-go
/// scanned (<c>scan.rows</c>), compared by <c>id</c> and <c>name</c>, or is refused for equality deletes, which the
/// reader does not apply yet. iceberg-go writes its deletion vectors and position-delete files itself, partitioned ones
/// included, so they are a second writer's beside Spark's.
/// </summary>
public class IcebergGoReaderCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.IcebergGo;

    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergGoTables), MemberType = typeof(IcebergCorpus))]
    public async Task CurrentSnapshotReadsAsIcebergGoScannedIt(string table)
    {
        var md = Corpus.Metadata(table);
        var plan = await new TableScan(md, Corpus.Resolver).PlanFilesAsync();
        var reader = new IcebergTableReader(md, Corpus.Resolver);

        if (plan.Tasks.Any(t => t.Deletes.Any(d => d.File.Content == FileContent.EqualityDeletes)))
        {
            var e = await Assert.ThrowsAsync<NotSupportedException>(async () =>
            {
                await foreach (var batch in reader.ReadAsync(plan))
                    batch.Dispose();
            });
            Assert.Contains("equality-delete files", e.Message);
            return;
        }

        var ours = new List<string>();
        await foreach (var batch in reader.ReadAsync(plan))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var names = (StringArray)batch.Column("name");
                for (int i = 0; i < batch.Length; i++)
                    ours.Add($"{ids.GetValue(i)}:{names.GetString(i)}");
            }
        }

        var theirs = Corpus.Expected(table).GetProperty("scan").GetProperty("rows").EnumerateArray()
            .Select(r => $"{r[0].GetInt64()}:{r[1].GetString()}")
            .ToList();
        ours.Sort(StringComparer.Ordinal);
        theirs.Sort(StringComparer.Ordinal);
        Assert.Equal(theirs, ours);
    }
}
