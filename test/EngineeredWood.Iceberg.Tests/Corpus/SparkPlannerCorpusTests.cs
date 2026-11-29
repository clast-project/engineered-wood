// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// EW's planner (<see cref="TableScan"/>) against Iceberg Java's, at every snapshot of every Spark corpus table
/// and for each of its filters (the <c>plan</c> captures; see the corpus README).
/// </summary>
/// <remarks>
/// <para>What is checked, per plan:</para>
/// <list type="bullet">
/// <item>A filter Java refuses (a column the snapshot's schema does not have) is refused.</item>
/// <item>The scan's schema is the snapshot's.</item>
/// <item>Soundness: every data file Java plans, and every file <c>missed_files</c> says Java wrongly left out, is
/// planned. Partition pruning is not done yet (#954 item 8, PR 2), so EW may plan more; with no filter it plans
/// exactly Java's files and counts exactly Java's manifests.</item>
/// <item>The deletes attached to each of Java's tasks include Java's. The only ones EW may add are equality
/// deletes: Java also skips an equality delete whose key ranges cannot overlap the data file's
/// (<c>canContainEqDeletesForFile</c>), which EW does not do yet.</item>
/// <item>The delete index holds what Java's holds when nothing prunes it (no filter).</item>
/// </list>
/// </remarks>
public class SparkPlannerCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;

    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task PlansContainJavasPlans(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);

        foreach (var bySnapshot in expected.GetProperty("plan").EnumerateObject())
        {
            long snapshotId = long.Parse(bySnapshot.Name, CultureInfo.InvariantCulture);
            var snapshot = md.Snapshots.Single(s => s.SnapshotId == snapshotId);
            foreach (var byFilter in bySnapshot.Value.EnumerateObject())
            {
                string where = $"{table} @{bySnapshot.Name} [{byFilter.Name}]";
                var java = byFilter.Value;
                var scan = new TableScan(md, Corpus.Resolver).UseSnapshot(snapshotId);
                if (byFilter.Name != "true")
                    scan.Filter(ParseFilter(byFilter.Name));

                if (java.TryGetProperty("error", out _))
                {
                    await Assert.ThrowsAsync<UnboundReferenceException>(async () => await scan.PlanFilesAsync());
                    continue;
                }

                var plan = await scan.PlanFilesAsync();
                Assert.True(snapshot.SchemaId is null || plan.Schema.SchemaId == snapshot.SchemaId, $"{where} schema {plan.Schema.SchemaId}");

                var ew = plan.Tasks.ToDictionary(t => t.File.FilePath, StringComparer.Ordinal);
                foreach (var task in java.GetProperty("tasks").EnumerateArray())
                {
                    string path = task.GetProperty("data_file").GetString()!;
                    Assert.True(ew.TryGetValue(path, out var mine), $"{where} does not plan {path}, which Java plans");
                    Assert.True(task.GetProperty("spec_id").GetInt32() == mine.SpecId, $"{where} {path} spec id");

                    var javaDeletes = task.GetProperty("deletes").EnumerateArray()
                        .Select(d => Key(d.GetProperty("path").GetString()!, Offset(d))).ToHashSet(StringComparer.Ordinal);
                    var ewDeletes = mine.Deletes.ToDictionary(d => Key(d.File.FilePath, d.File.ContentOffset), StringComparer.Ordinal);
                    foreach (var d in javaDeletes)
                        Assert.True(ewDeletes.ContainsKey(d), $"{where} {path} lacks delete {d}, which Java attaches");
                    foreach (var (key, d) in ewDeletes)
                        Assert.True(javaDeletes.Contains(key) || d.File.Content == FileContent.EqualityDeletes,
                            $"{where} {path} attaches {key}, which Java does not");
                }

                foreach (var missed in java.GetProperty("missed_files").EnumerateArray())
                    Assert.True(ew.ContainsKey(missed.GetString()!), $"{where} does not plan {missed.GetString()}, which holds a matching row");

                var metrics = java.GetProperty("metrics");
                void Check(string counter, long actual) =>
                    Assert.True(Counter(metrics, counter) == actual, $"{where} {counter}: {actual}, Java {Counter(metrics, counter)}");

                Check("total-data-manifests", plan.Metrics.TotalDataManifests);
                Check("total-delete-manifests", plan.Metrics.TotalDeleteManifests);
                if (byFilter.Name == "true")
                {
                    Assert.Equal(java.GetProperty("tasks").GetArrayLength(), plan.Tasks.Count);
                    Check("scanned-data-manifests", plan.Metrics.ScannedDataManifests);
                    Check("skipped-data-manifests", plan.Metrics.SkippedDataManifests);
                    Check("scanned-delete-manifests", plan.Metrics.ScannedDeleteManifests);
                    Check("skipped-delete-manifests", plan.Metrics.SkippedDeleteManifests);
                    Check("result-data-files", plan.Metrics.ResultDataFiles);
                    Check("skipped-data-files", plan.Metrics.SkippedDataFiles);
                    Check("total-file-size-in-bytes", plan.Metrics.TotalFileSizeInBytes);
                    Check("indexed-delete-files", plan.Metrics.IndexedDeleteFiles);
                    Check("skipped-delete-files", plan.Metrics.SkippedDeleteFiles);
                    Check("dvs", plan.Metrics.DeletionVectors);
                    Check("positional-delete-files", plan.Metrics.PositionalDeleteFiles);
                    Check("equality-delete-files", plan.Metrics.EqualityDeleteFiles);
                    Assert.All(plan.Tasks, t => Assert.IsType<TruePredicate>(t.Residual));
                }
            }
        }
    }

    /// <summary>
    /// The tasks carry what the read path needs: the data sequence number every delete was matched against, and
    /// the inherited first row id on v3 tables, which differ between files.
    /// </summary>
    [Fact]
    public async Task TasksCarryInheritedSequenceNumbersAndRowIds()
    {
        var md = Corpus.Metadata("compacted");
        var plan = await new TableScan(md, Corpus.Resolver).PlanFilesAsync();

        Assert.NotEmpty(plan.Tasks);
        Assert.All(plan.Tasks, t => Assert.NotNull(t.FirstRowId));
        Assert.Equal(plan.Tasks.Count, plan.Tasks.Select(t => t.FirstRowId).Distinct().Count());
        Assert.All(plan.Tasks, t => Assert.All(t.Deletes, d => Assert.True(d.DataSequenceNumber >= t.DataSequenceNumber)));
    }

    /// <summary>
    /// A capture's filter as a predicate. The generator spells a prefix match <c>c STARTS WITH 'p'</c>, which is
    /// not Spark SQL; Spark's form is <c>startswith(c, 'p')</c>.
    /// </summary>
    private static Predicate ParseFilter(string filter)
    {
        var startsWith = System.Text.RegularExpressions.Regex.Match(filter, @"^(\w+) STARTS WITH (.+)$");
        return SparkSqlParser.ParsePredicate(startsWith.Success
            ? $"startswith({startsWith.Groups[1].Value}, {startsWith.Groups[2].Value})"
            : filter);
    }

    private static long? Offset(JsonElement delete) =>
        delete.GetProperty("content_offset").ValueKind == JsonValueKind.Null ? null : delete.GetProperty("content_offset").GetInt64();

    private static string Key(string path, long? offset) => offset is { } o ? $"{path}@{o}" : path;

    private static long Counter(JsonElement metrics, string name) => metrics.GetProperty(name).GetInt64();
}
