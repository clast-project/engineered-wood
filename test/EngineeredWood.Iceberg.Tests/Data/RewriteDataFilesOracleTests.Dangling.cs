// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.RegularExpressions;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// Removing dangling delete files (#1164) against Iceberg Java 1.12's <c>RemoveDanglingDeleteFilesAction</c>, the
/// core action behind Spark's <c>RemoveDanglingDeletesSparkAction</c> and <c>RewriteDataFiles</c>'
/// <c>remove-dangling-deletes</c>. <c>dangling-vectors.json</c> holds, for each scenario's table, the delete files Java
/// removed (with the rival steps run between its scan and its commit), or its refusal, and the snapshot and live files
/// it left. EW's <see cref="RemoveDanglingDeletes"/> runs on the same table, with the rival at the same point.
/// </summary>
public sealed partial class RewriteDataFilesOracleTests
{
    private static readonly Lazy<List<JsonElement>> DanglingVectors = new(() => Load("dangling-vectors.json"));

    public static TheoryData<int, string> DanglingScenarios() => Names(DanglingVectors.Value);

    [Fact]
    public void TheDanglingVectorsCoverEveryScenario()
    {
        // Regenerate with RewriteDataFilesOracle.java dangling if this changes.
        Assert.Equal(28, DanglingVectors.Value.Count);
        // Every kind of removal is covered.
        var removed = DanglingVectors.Value.SelectMany(v => v.GetProperty("removed").EnumerateArray())
            .Select(r => r.GetString()!).ToList();
        Assert.Contains(removed, r => r.StartsWith("pos-", StringComparison.Ordinal));
        Assert.Contains(removed, r => r.StartsWith("ppos-", StringComparison.Ordinal));
        Assert.Contains(removed, r => r.StartsWith("eq-all-", StringComparison.Ordinal));
        Assert.Contains(removed, r => r.StartsWith("eq-1-", StringComparison.Ordinal));
    }

    /// <summary>
    /// Two live deletion-vector entries at one Puffin location and offset, differing only in content size: one of a
    /// live data file, one of a data file the table never held. Only the second dangles, and only it may go: the
    /// commit tells delete files apart by location, offset and size, as Java's <c>DeleteFileSet</c> does, so the first
    /// stays.
    /// </summary>
    [Fact]
    public async Task RemoveDanglingDeletes_TellsDeletionVectorsApartBySizeToo()
    {
        await CreateAsync(3, partitioned: true);
        await ApplyAsync(3, JsonDocument.Parse("""{"op": "append", "items": ["f1:1:100:10", "f2:1:100:10"]}""").RootElement);
        var table = await _catalog.LoadTableAsync(_id);
        var spec = table.CurrentSpec;
        DataFile Dv(string target, long size) => new()
        {
            Content = FileContent.PositionDeletes, FilePath = _data + "shared.puffin", FileFormat = FileFormat.Puffin,
            FileSizeInBytes = 500, RecordCount = 1, SpecId = spec.SpecId, Partition = Data("x:1:1:1", spec).Partition,
            ReferencedDataFile = _data + target + ".parquet", ContentOffset = 4, ContentSizeInBytes = size,
        };
        await new RowDelta(_resolver).AddDeletes(Dv("f1", 40)).AddDeletes(Dv("ghost", 41)).CommitAsync(_catalog, _id);

        var result = await new RemoveDanglingDeletes(_resolver).ExecuteAsync(_catalog, _id);

        var removed = Assert.Single(result.RemovedDeleteFiles);
        Assert.Equal(41, removed.ContentSizeInBytes);
        var md = (await _catalog.LoadTableAsync(_id)).Metadata;
        Assert.Equal("1", md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId).Summary!["removed-dvs"]);
        var plan = await new EngineeredWood.Iceberg.Expressions.TableScan(md, _resolver).PlanFilesAsync();
        var f1 = plan.Tasks.Single(t => Name(t.File.FilePath) == "f1.parquet");
        Assert.Equal(40, Assert.Single(f1.Deletes).File.ContentSizeInBytes);
    }

    [Theory]
    [MemberData(nameof(DanglingScenarios))]
    public async Task RemovesDanglingDeletesAsJavaDoes(int index, string scenario)
    {
        _ = scenario;
        var v = DanglingVectors.Value[index];
        int version = v.GetProperty("formatVersion").GetInt32();
        await CreateAsync(version, v.GetProperty("partitioned").GetBoolean());
        foreach (var step in v.GetProperty("setup").EnumerateArray())
            await ApplyAsync(version, step);

        var action = new RemoveDanglingDeletes(_resolver);
        if (v.GetProperty("branch").GetString() is { } branch)
            action.ToBranch(branch);
        foreach (var p in v.GetProperty("properties").EnumerateObject())
            action.SnapshotProperty(p.Name, p.Value.GetString()!);

        var before = await _catalog.LoadTableAsync(_id);
        var rival = v.GetProperty("rival").EnumerateArray().ToList();
        string? javaError = v.GetProperty("error").GetString();
        Task<RemoveDanglingDeletesResult> Run() => action.ExecuteAsync(before, async rewrite =>
        {
            // Between the scan and the commit, as the oracle runs them inside the action's finder.
            foreach (var step in rival)
                await ApplyAsync(version, step);
            return await rewrite.CommitAsync(_catalog, _id);
        }, CancellationToken.None);

        if (javaError is not null)
        {
            var e = await Assert.ThrowsAnyAsync<Exception>(Run);
            Assert.IsType(javaError.StartsWith("Cannot remove dangling delete files from branch", StringComparison.Ordinal)
                ? typeof(ArgumentException) : typeof(CommitValidationException), e);
            // Snapshot ids are random.
            Assert.Equal(Regex.Replace(javaError, @"-?\d{6,}", "N"), Regex.Replace(e.Message, @"-?\d{6,}", "N"));
            return;
        }

        var result = await Run();
        Assert.Equal(
            v.GetProperty("removed").EnumerateArray().Select(r => r.GetString()!),
            result.RemovedDeleteFiles.Select(f => Name(f.FilePath)).OrderBy(n => n, StringComparer.Ordinal));
        bool committed = v.GetProperty("committed").GetBoolean();
        Assert.Equal(committed, result.SnapshotId is not null);
        var md = (await _catalog.LoadTableAsync(_id)).Metadata;
        if (committed)
        {
            Assert.Equal(result.SnapshotId, md.CurrentSnapshotId);
            var snapshot = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
            Assert.Equal(v.GetProperty("operation").GetString(), snapshot.Summary!["operation"]);
            // The vectors leave out Java's iceberg-version; EW's names EW.
            Assert.Equal(IcebergEnvironment.IcebergVersion, snapshot.Summary![IcebergEnvironment.IcebergVersionKey]);
            var summary = snapshot.Summary!.Where(kv => kv.Key is not ("operation" or IcebergEnvironment.IcebergVersionKey))
                .OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}");
            Assert.Equal(
                v.GetProperty("summary").EnumerateObject().Select(p => $"{p.Name}={p.Value.GetString()}"), summary);
            Assert.Equal(v.GetProperty("sequenceNumber").GetInt64(), snapshot.SequenceNumber);
        }
        else
        {
            Assert.Equal(before.Metadata.CurrentSnapshotId, md.CurrentSnapshotId);
        }
        if (v.TryGetProperty("live", out var live))
            Assert.Equal(live.EnumerateArray().Select(f => f.GetString()!), await LiveAsync(md));
    }
}
