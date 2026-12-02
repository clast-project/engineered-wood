// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// <para>Partition evolution against the Spark corpus (#1067): every corpus table whose partition spec evolved is
/// replayed from the metadata Spark created it with (<c>v1.metadata.json</c>), through <see cref="PartitionSpecUpdate"/>,
/// with the operations <c>Interop/spark/generate_corpus.py</c> ran on it. The result must be Spark's final metadata
/// exactly: every spec (id, field ids, names, sources, transforms, order), the default spec and
/// <c>last-partition-id</c>.</para>
/// <para>The operations, as Spark (Iceberg 1.12) runs them: <c>short_partition_names</c> renames every field of the
/// current spec ending in a long suffix (<c>_bucket</c> to <c>_b</c>, ...) in one update; <c>REPLACE PARTITION FIELD a
/// WITH b</c> removes <c>a</c> and adds <c>b</c> in one update; <c>DROP</c> and <c>ADD PARTITION FIELD</c> are an update
/// each. The iceberg-go and iceberg-rust corpora have no table whose spec evolved.</para>
/// </summary>
public class SparkPartitionEvolutionReplayTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;

    internal static readonly Dictionary<string, Func<TableMetadata, TableMetadata>[]> Histories = new()
    {
        ["promote"] = [ShortNames],
        ["spec_evo"] =
        [
            md => new PartitionSpecUpdate(md).AddField("part").Apply(),
            md => new PartitionSpecUpdate(md).AddField("id", Transform.Bucket(2), "id_b").Apply(),
        ],
        ["t_bucket"] = [ShortNames],
        ["t_truncate"] = [ShortNames],
        ["t_javatypes"] = [ShortNames],
        ["t_temporal"] =
        [
            ShortNames,
            Replace("dt", Transform.Year, Transform.Month),
            Replace("ts", Transform.Month, Transform.Day),
            Replace("tstz", Transform.Day, Transform.Hour),
            ShortNames,
            Replace("dt", Transform.Month, Transform.Day),
            Replace("ts", Transform.Day, Transform.Hour),
            Replace("tstz", Transform.Hour, Transform.Year),
            ShortNames,
            md => new PartitionSpecUpdate(md).RemoveField("dt", Transform.Day).Apply(),
            Replace("ts", Transform.Hour, Transform.Year),
            Replace("tstz", Transform.Year, Transform.Month),
            ShortNames,
        ],
        ["v1"] = [ShortNames],
        ["v1_v2"] = [md => new PartitionSpecUpdate(md).RemoveField("p").Apply()],
    };

    public static TheoryData<string> Tables() => [.. Histories.Keys];

    [Fact]
    public void EveryEvolvedCorpusTableIsReplayed()
    {
        var evolved = Corpus.Tables.Where(t => Corpus.Metadata(t).PartitionSpecs.Count > 1).OrderBy(t => t, StringComparer.Ordinal);
        Assert.Equal(evolved, Histories.Keys.OrderBy(t => t, StringComparer.Ordinal));
    }

    [Theory]
    [MemberData(nameof(Tables))]
    public void ReplayingSparksEvolution_GivesSparksSpecs(string table)
    {
        var created = IcebergJsonSerializer.Deserialize<TableMetadata>(File.ReadAllText(
            Path.Combine(Corpus.WarehouseDirectory, "db", table, "metadata", "v1.metadata.json")));
        Assert.Single(created.PartitionSpecs);

        var md = created;
        foreach (var step in Histories[table])
            md = step(md);

        var spark = Corpus.Metadata(table);
        Assert.Equal(Describe(spark.PartitionSpecs), Describe(md.PartitionSpecs));
        Assert.Equal(spark.DefaultSpecId, md.DefaultSpecId);
        Assert.Equal(spark.LastPartitionId, md.LastPartitionId);
    }

    /// <summary>The generator's <c>short_partition_names</c>: one update renaming every long-suffixed field.</summary>
    private static TableMetadata ShortNames(TableMetadata md)
    {
        (string Long, string Short)[] suffixes =
            [("_bucket", "_b"), ("_trunc", "_t"), ("_year", "_y"), ("_month", "_m"), ("_day", "_d"), ("_hour", "_h")];
        var update = new PartitionSpecUpdate(md);
        foreach (var field in md.PartitionSpecs.Single(s => s.SpecId == md.DefaultSpecId).Fields)
        {
            foreach (var (longSuffix, shortSuffix) in suffixes)
            {
                if (field.Name.EndsWith(longSuffix, StringComparison.Ordinal))
                    update.RenameField(field.Name, field.Name.Substring(0, field.Name.Length - longSuffix.Length) + shortSuffix);
            }
        }
        return update.Apply();
    }

    /// <summary>Spark's <c>REPLACE PARTITION FIELD from(source) WITH to(source)</c>.</summary>
    private static Func<TableMetadata, TableMetadata> Replace(string source, Transform from, Transform to) =>
        md => new PartitionSpecUpdate(md).RemoveField(source, from).AddField(source, to).Apply();

    private static string Describe(IEnumerable<PartitionSpec> specs) => string.Join("\n", specs.Select(s =>
        $"{s.SpecId}:{string.Concat(s.Fields.Select(f => $" {f.FieldId}/{f.Name}/{f.SourceId}/{TransformConverter.Format(f.Transform)}"))}"));
}
