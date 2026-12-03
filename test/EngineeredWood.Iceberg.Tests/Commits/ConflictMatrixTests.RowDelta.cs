// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Tests.Lineage;
using IcebergExpressions = EngineeredWood.Iceberg.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Commits;

/// <summary>
/// <para>Row delta conflict validation (#1105) against Iceberg Java 1.12: <c>ConflictOracle.java rowdelta</c> plays
/// each scenario through Java's <c>RowDelta</c> with the checks Spark's merge-on-read write asks for, and records the
/// outcome in <c>rowdelta-vectors.json</c>. Its levels are Spark's command and isolation level: <c>none</c> asks for
/// nothing; <c>delete-*</c> sets the starting snapshot, the conflict filter and the referenced data files;
/// <c>update-*</c> adds <c>validateDeletedFiles</c> and <c>validateNoConflictingDeleteFiles</c>; <c>*-serializable</c>
/// adds <c>validateNoConflictingDataFiles</c>.</para>
/// <para>Intended divergences, each asserted as such:</para>
/// <list type="bullet">
///   <item>EW refuses a second deletion vector for a data file even outside the conflict filter, where Java commits
///   one and leaves the table unreadable (apache/iceberg#15966).</item>
///   <item>EW refuses to remove a file the table no longer holds at every level, as for overwrites.</item>
///   <item>With no starting snapshot, EW checks deletion vectors against the table, where Java walks the whole history:
///   Java then refuses to replace a deletion vector, any commit once a snapshot has expired, and a deletion vector for
///   a data file whose earlier one went with the file. EW commits all three.</item>
/// </list>
/// </summary>
public partial class ConflictMatrixTests
{
    private static readonly Lazy<List<JsonElement>> RowDeltaVectors = new(() => Load("rowdelta-vectors.json"));

    public static TheoryData<int, string> RowDeltaScenarios() => ScenariosOf(RowDeltaVectors.Value);

    private static readonly string[] RowDeltaLevels =
        ["none", "delete-snapshot", "delete-serializable", "update-snapshot", "update-serializable"];

    [Fact]
    public void TheRowDeltaVectorsCoverEveryPairAndLevel()
    {
        // 12 concurrent commits x 6 row deltas x 5 levels x 2 versions, and 10 special cases x 5 levels x 2 versions:
        // regenerate with ConflictOracle.java rowdelta if this changes.
        Assert.Equal(12 * 6 * 5 * 2 + 10 * 5 * 2, RowDeltaVectors.Value.Count);
        foreach (var kind in new[] { "added-data", "new-delete-files", "new-deletes-for-file", "missing", "missing-data", "dv",
                     "referenced-removed", "not-ancestor", "history" })
            Assert.Contains(RowDeltaVectors.Value, v => v.TryGetProperty("message", out var m) && Kind(m.GetString()!) == kind);
    }

    [Theory]
    [MemberData(nameof(RowDeltaScenarios))]
    public async Task RowDeltaMatchesJava(int index, string scenario)
    {
        var v = RowDeltaVectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();
        string concurrent = v.GetProperty("concurrent").GetString()!;
        string operation = v.GetProperty("operation").GetString()!;
        string level = v.GetProperty("isolation").GetString()!;
        Assert.Contains(level, RowDeltaLevels);

        var (catalog, s0) = await CreateTableAsync(version);
        long? start = s0;
        Exception? error = null;
        try
        {
            if (concurrent == "special")
                start = await RowDeltaSpecialAsync(catalog, operation, version, s0);
            else
                await ConcurrentAsync(catalog, concurrent, version);
            await RowDeltaAsync(catalog, concurrent == "special" ? RowDeltaSpecialOperation(operation) : operation, level, start, version);
        }
        catch (CommitValidationException e)
        {
            error = e;
        }

        await AssertLikeJavaAsync(catalog, v, scenario, error, RowDeltaDivergence(version, concurrent, operation, level, v));
    }

    /// <summary>What EW does instead of Java in the cells where it diverges on purpose, or null.</summary>
    private static string? RowDeltaDivergence(int version, string concurrent, string operation, string level, JsonElement v)
    {
        bool javaCommitted = v.GetProperty("outcome").GetString() == "committed";

        // A deletion vector outside the conflict filter (apache/iceberg#15966).
        if (version >= 3 && level != "none"
            && ((concurrent, operation) is ("posdel-f3", "rowdelta-dv-f3-cdf-p1") or ("special", "rd-two-dvs-narrow-filter")))
            return "dv";

        // A removal of a file the table no longer holds: Java skips it unless validateDeletedFiles is on.
        if (javaCommitted
            && ((concurrent is "delete-f1" or "overwrite-f1" && operation == "rowdelta-remove-f1")
                || (concurrent, operation) is ("special", "rd-replace-dv-concurrent")))
            return "missing";

        // With no starting snapshot, Java walks the whole history for deletion vectors; EW checks the table.
        if (version >= 3 && level == "none" && concurrent == "special"
            && operation is "rd-replace-dv" or "rd-start-expired" or "rd-intermediate-expired" or "rd-dv-then-delete")
            return "committed";

        return null;
    }

    // ── The row deltas, as ConflictOracle.java plays them ──

    private async Task RowDeltaAsync(ICatalog catalog, string name, string level, long? start, int version)
    {
        var op = new RowDelta(_resolver);
        Predicate? cdf = null;
        var referenced = new List<string>();
        var p1 = IcebergExpressions.Equal("p", 1);
        switch (name)
        {
            case "rowdelta-dv-f1":
                op.AddDeletes(PositionDelete(version, "x", "f1", 1));
                referenced.Add(Data + "f1.parquet");
                break;
            case "rowdelta-dv-f1-cdf-p1":
                op.AddDeletes(PositionDelete(version, "x", "f1", 1));
                referenced.Add(Data + "f1.parquet");
                cdf = p1;
                break;
            case "rowdelta-dv-f3-cdf-p1":
                op.AddDeletes(PositionDelete(version, "x", "f3", 2));
                referenced.Add(Data + "f3.parquet");
                cdf = p1;
                break;
            case "rowdelta-update-f1":
                op.AddDeletes(PositionDelete(version, "x", "f1", 1)).AddRows(DataFile("u1", 1, 2, 3, 4));
                referenced.Add(Data + "f1.parquet");
                cdf = p1;
                break;
            case "rowdelta-remove-f1":
                op.RemoveRows(F1).AddRows(R1);
                cdf = p1;
                break;
            case "rowdelta-eqdel-p1":
                op.AddDeletes(EqualityDelete("eqx", 1));
                cdf = p1;
                break;
            case "rowdelta-replace-dv-f1":
                op.AddDeletes(PositionDelete(version, "y", "f1", 1)).RemoveDeletes(PositionDelete(version, "f1", 1));
                referenced.Add(Data + "f1.parquet");
                cdf = p1;
                break;
            case "rowdelta-remove-referenced":
                op.RemoveRows(F1).AddRows(R1).AddDeletes(PositionDelete(version, "x", "f1", 1));
                referenced.Add(Data + "f1.parquet");
                cdf = p1;
                break;
            case "rowdelta-dv-f1-f3-cdf-p1":
                op.AddDeletes(PositionDelete(version, "x", "f1", 1)).AddDeletes(PositionDelete(version, "x", "f3", 2));
                referenced.Add(Data + "f1.parquet");
                referenced.Add(Data + "f3.parquet");
                cdf = p1;
                break;
            default:
                throw new ArgumentException(name);
        }

        if (level != "none")
        {
            if (start is { } s)
                op.ValidateFromSnapshot(s);
            if (cdf is not null)
                op.ConflictDetectionFilter(cdf);
            op.ValidateDataFilesExist(referenced).WithIsolation(
                level.EndsWith("serializable", StringComparison.Ordinal) ? IsolationLevel.Serializable : IsolationLevel.Snapshot,
                level.StartsWith("update", StringComparison.Ordinal) ? RowLevelCommand.Update : RowLevelCommand.Delete);
        }
        await op.CommitAsync(catalog, _id);
    }

    private async Task<long?> RowDeltaSpecialAsync(ValidatingFileSystemCatalog catalog, string name, int version, long s0)
    {
        switch (name)
        {
            case "rd-start-expired" or "rd-intermediate-expired" or "rd-start-not-ancestor" or "rd-no-start-snapshot":
                return await SpecialAsync(catalog, name["rd-".Length..], version, s0);
            case "rd-replace-dv":
            {
                var t = await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id);
                return t.Metadata.CurrentSnapshotId;
            }
            case "rd-replace-dv-concurrent":
            {
                var t = await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id);
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "c", "f1", 1))
                    .RemoveDeletes(PositionDelete(version, "f1", 1)).ValidateFromSnapshot(t.Metadata.CurrentSnapshotId!.Value)
                    .CommitAsync(catalog, _id);
                return t.Metadata.CurrentSnapshotId;
            }
            case "rd-concurrent-replace":
                await ReplaceAsync(catalog, F1, DataFile("f1c", 1, 10, 1, 10));
                return s0;
            case "rd-two-dvs-narrow-filter":
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f3", 2)).CommitAsync(catalog, _id);
                return s0;
            case "rd-dv-then-delete":
                await new RowDelta(_resolver).AddDeletes(PositionDelete(version, "f1", 1)).CommitAsync(catalog, _id);
                await new DeleteFiles(_resolver).DeleteFile(F1).CommitAsync(catalog, _id);
                return s0;
            default:
                return s0;
        }
    }

    /// <summary>
    /// A compaction of <paramref name="old"/> into <paramref name="compacted"/>: EW has no compaction producer, so the
    /// files change as Java's <c>RewriteFiles</c> changes them, and the snapshot is labelled "replace" before it is
    /// committed.
    /// </summary>
    private async Task ReplaceAsync(ValidatingFileSystemCatalog catalog, DataFile old, DataFile compacted)
    {
        var before = await catalog.LoadTableAsync(_id);
        var md = await new OverwriteFiles(_resolver).DeleteFile(old).AddFile(compacted).ApplyAsync(before.Metadata);
        var snapshots = md.Snapshots.Select(s => s.SnapshotId != md.CurrentSnapshotId ? s : s with
        {
            Summary = s.Summary.Where(kv => kv.Key != "operation")
                .Append(new KeyValuePair<string, string>("operation", "replace")).ToDictionary(kv => kv.Key, kv => kv.Value),
        }).ToList();
        await catalog.CommitTableAsync(before, md with { Snapshots = snapshots });
    }

    private static string RowDeltaSpecialOperation(string name) => name switch
    {
        "rd-replace-dv" or "rd-replace-dv-concurrent" => "rowdelta-replace-dv-f1",
        "rd-start-expired" or "rd-intermediate-expired" or "rd-start-not-ancestor" or "rd-no-start-snapshot"
            or "rd-concurrent-replace" or "rd-dv-then-delete" => "rowdelta-dv-f1",
        "rd-remove-referenced" => "rowdelta-remove-referenced",
        "rd-two-dvs-narrow-filter" => "rowdelta-dv-f1-f3-cdf-p1",
        _ => throw new ArgumentException(name),
    };
}
