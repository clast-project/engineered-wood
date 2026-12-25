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
/// <item>The data files planned are Java's, plus every file <c>missed_files</c> says Java wrongly left out, and
/// the data-side counters are Java's. Where Java's plan is unsound (a UUID plan of <c>t_javatypes</c> and one of <c>uuid_row_groups</c>; see
/// the corpus README), EW only has to plan a superset.</item>
/// <item>Each task's residual keeps the filter leaves Java's keeps. Java's residual is compared by the columns
/// it names, not parsed: no corpus filter names a column twice.</item>
/// <item>The deletes attached to each of Java's tasks are Java's, an equality delete left off a data file whose
/// key ranges it cannot overlap (<c>canContainEqDeletesForFile</c>) included.</item>
/// <item>The delete-side counters are Java's: delete manifests scanned and skipped, delete files skipped by the
/// filter and indexed (in total and by kind), and the deletes attached and their size.</item>
/// </list>
/// </remarks>
public class SparkPlannerCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.Spark;

    [Theory]
    [MemberData(nameof(IcebergCorpus.SparkTables), MemberType = typeof(IcebergCorpus))]
    public async Task PlansMatchJavasPlans(string table)
    {
        var md = Corpus.Metadata(table);
        var expected = Corpus.Expected(table);
        var failures = new List<string>();
        void Expect(bool condition, string message)
        {
            if (!condition)
                failures.Add(message);
        }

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
                Expect(snapshot.SchemaId is null || plan.Schema.SchemaId == snapshot.SchemaId, $"{where} schema {plan.Schema.SchemaId}");

                // Where Java's plan is unsound, EW must plan a superset of Java's files; everywhere else, exactly Java's.
                var missedFiles = java.GetProperty("missed_files").EnumerateArray().Select(m => m.GetString()!).ToList();
                bool exact = missedFiles.Count == 0;

                var ew = plan.Tasks.ToDictionary(t => t.File.FilePath, StringComparer.Ordinal);
                foreach (var task in java.GetProperty("tasks").EnumerateArray())
                {
                    string path = task.GetProperty("data_file").GetString()!;
                    if (!ew.TryGetValue(path, out var mine))
                    {
                        failures.Add($"{where} does not plan {path}, which Java plans");
                        continue;
                    }
                    Expect(task.GetProperty("spec_id").GetInt32() == mine.SpecId, $"{where} {path} spec id");

                    var javaKept = Leaves(ParseFilter(byFilter.Name))
                        .Where(c => task.GetProperty("residual").GetString()!.Contains($"ref(name=\"{c}\")", StringComparison.Ordinal))
                        .ToHashSet(StringComparer.Ordinal);
                    var ewKept = Leaves(mine.Residual).ToHashSet(StringComparer.Ordinal);
                    Expect(exact ? javaKept.SetEquals(ewKept) : ewKept.IsSupersetOf(javaKept),
                        $"{where} {path} residual keeps [{string.Join(", ", ewKept)}], Java's [{string.Join(", ", javaKept)}]");

                    var javaDeletes = task.GetProperty("deletes").EnumerateArray()
                        .Select(d => Key(d.GetProperty("path").GetString()!, Offset(d))).ToHashSet(StringComparer.Ordinal);
                    var ewDeletes = mine.Deletes.ToDictionary(d => Key(d.File.FilePath, d.File.ContentOffset), StringComparer.Ordinal);
                    foreach (var d in javaDeletes)
                        Expect(ewDeletes.ContainsKey(d), $"{where} {path} lacks delete {d}, which Java attaches");
                    foreach (var key in ewDeletes.Keys)
                        Expect(javaDeletes.Contains(key), $"{where} {path} attaches {key}, which Java does not");
                }

                foreach (var missed in missedFiles)
                    Expect(ew.ContainsKey(missed), $"{where} does not plan {missed}, which holds a matching row");
                if (exact)
                {
                    var javaFiles = java.GetProperty("tasks").EnumerateArray().Select(t => t.GetProperty("data_file").GetString()!);
                    foreach (var path in ew.Keys.Except(javaFiles, StringComparer.Ordinal))
                        failures.Add($"{where} plans {path}, which Java prunes");
                }

                var metrics = java.GetProperty("metrics");
                void Check(string counter, long actual) =>
                    Expect(Counter(metrics, counter) == actual, $"{where} {counter}: {actual}, Java {Counter(metrics, counter)}");

                Check("total-data-manifests", plan.Metrics.TotalDataManifests);
                Check("total-delete-manifests", plan.Metrics.TotalDeleteManifests);
                if (exact)
                {
                    Check("scanned-data-manifests", plan.Metrics.ScannedDataManifests);
                    Check("skipped-data-manifests", plan.Metrics.SkippedDataManifests);
                    Check("result-data-files", plan.Metrics.ResultDataFiles);
                    Check("skipped-data-files", plan.Metrics.SkippedDataFiles);
                    Check("total-file-size-in-bytes", plan.Metrics.TotalFileSizeInBytes);
                }

                if (exact)
                {
                    Check("scanned-delete-manifests", plan.Metrics.ScannedDeleteManifests);
                    Check("skipped-delete-manifests", plan.Metrics.SkippedDeleteManifests);
                    Check("indexed-delete-files", plan.Metrics.IndexedDeleteFiles);
                    Check("skipped-delete-files", plan.Metrics.SkippedDeleteFiles);
                    Check("result-delete-files", plan.Metrics.ResultDeleteFiles);
                    Check("total-delete-file-size-in-bytes", plan.Metrics.TotalDeleteFileSizeInBytes);
                    Check("dvs", plan.Metrics.DeletionVectors);
                    Check("positional-delete-files", plan.Metrics.PositionalDeleteFiles);
                    Check("equality-delete-files", plan.Metrics.EqualityDeleteFiles);
                }
                if (byFilter.Name == "true")
                    Assert.All(plan.Tasks, t => Assert.IsType<TruePredicate>(t.Residual));
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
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
    internal static Predicate ParseFilter(string filter)
    {
        var startsWith = System.Text.RegularExpressions.Regex.Match(filter, @"^(\w+) STARTS WITH '(.*)'$");
        return startsWith.Success
            ? new ComparisonPredicate(
                new UnboundReference(startsWith.Groups[1].Value), ComparisonOperator.StartsWith,
                new LiteralExpression(LiteralValue.Of(startsWith.Groups[2].Value)))
            : SparkSqlParser.ParsePredicate(filter);
    }

    /// <summary>The columns the leaves of <paramref name="filter"/> name, as dotted paths.</summary>
    private static IEnumerable<string> Leaves(Predicate filter) => filter switch
    {
        TruePredicate or FalsePredicate => [],
        AndPredicate a => a.Children.SelectMany(Leaves),
        OrPredicate o => o.Children.SelectMany(Leaves),
        NotPredicate n => Leaves(n.Child),
        ComparisonPredicate { Left: UnboundReference r } => [r.Name],
        ComparisonPredicate { Right: UnboundReference r } => [r.Name],
        UnaryPredicate { Operand: UnboundReference r } => [r.Name],
        SetPredicate { Operand: UnboundReference r } => [r.Name],
        _ => throw new InvalidOperationException($"Unexpected residual leaf {filter}."),
    };

    private static long? Offset(JsonElement delete) =>
        delete.GetProperty("content_offset").ValueKind == JsonValueKind.Null ? null : delete.GetProperty("content_offset").GetInt64();

    private static string Key(string path, long? offset) => offset is { } o ? $"{path}@{o}" : path;

    private static long Counter(JsonElement metrics, string name) => metrics.GetProperty(name).GetInt64();
}
