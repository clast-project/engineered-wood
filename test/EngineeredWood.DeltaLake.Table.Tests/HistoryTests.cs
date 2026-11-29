// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using System.Globalization;
using System.Text.Json.Nodes;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// commitInfo (operation + timestamp) is written on EVERY commit — those are standard, feature-free fields,
/// so a plain writer-v2 table gets a usable history and resolvable timestamps without opting into the
/// inCommitTimestamps feature. GetHistoryAsync is the reader for it.
/// </summary>
public class HistoryTests : IDisposable
{
    private readonly string _tempDir;

    public HistoryTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_hist_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private static Apache.Arrow.Schema Schema() =>
        new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Build();

    private static RecordBatch Rows(Apache.Arrow.Schema schema, params long[] ids)
    {
        var b = new Int64Array.Builder();
        foreach (var id in ids)
            b.Append(id);
        return new RecordBatch(schema, [b.Build()], ids.Length);
    }

    private static async Task<List<DeltaTable.DeltaHistoryEntry>> HistoryAsync(DeltaTable table)
    {
        var list = new List<DeltaTable.DeltaHistoryEntry>();
        await foreach (var e in table.GetHistoryAsync())
            list.Add(e);
        return list;
    }

    private string[] CommitFiles() =>
        Directory.GetFiles(Path.Combine(_tempDir, "_delta_log"), "*.json").OrderBy(f => f, StringComparer.Ordinal).ToArray();

    private static JsonObject ReadCommitInfo(string file) =>
        File.ReadAllLines(file)
            .Select(line => JsonNode.Parse(line)!.AsObject())
            .Single(action => action.ContainsKey("commitInfo"))["commitInfo"]!.AsObject();

    // Rewrites the commitInfo of one commit file in place; null removes its timestamp.
    private static void SetCommitTimestamp(string file, long? timestampMs)
    {
        var lines = File.ReadAllLines(file).Select(line =>
        {
            var action = JsonNode.Parse(line)!.AsObject();
            if (action["commitInfo"] is JsonObject commitInfo)
            {
                commitInfo.Remove("timestamp");
                if (timestampMs is { } ts)
                    commitInfo["timestamp"] = ts;
            }
            return action.ToJsonString();
        });
        File.WriteAllLines(file, lines.ToArray());
    }

    private async Task<string[]> ThreeCommitTableAsync()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var options = new DeltaTableOptions { CheckpointInterval = 0 };
        await using (var table = await DeltaTable.CreateAsync(fs, Schema(), options))
        {
            await table.WriteAsync([Rows(table.ArrowSchema, 1)]);
            await table.WriteAsync([Rows(table.ArrowSchema, 2)]);
        }
        var files = CommitFiles();
        Assert.Equal(3, files.Length);
        return files;
    }

    private async Task AssertHistoryResolvesAsync(long[] expectedTimestamps)
    {
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        var history = await HistoryAsync(table);
        Assert.Equal(expectedTimestamps, history.Select(h => h.TimestampMs));
        foreach (var entry in history)
        {
            var snapshot = await table.GetSnapshotAtTimestampAsync(
                DateTimeOffset.FromUnixTimeMilliseconds(entry.TimestampMs));
            Assert.Equal(entry.Version, snapshot.Version);
        }
    }

    // #1024: commits stamped in the same millisecond. History reported the stored time for each, while time
    // travel raised each tie to one past the commit before it, so the time history showed for v1 resolved to v0.
    // History now reports the times time travel uses, as Spark's DESCRIBE HISTORY does.
    [Fact]
    public async Task History_TiedTimestamps_AreRaisedAndResolveBackToTheirVersion()
    {
        var files = await ThreeCommitTableAsync();
        const long t = 1_700_000_000_000;
        foreach (var file in files)
            SetCommitTimestamp(file, t);

        await AssertHistoryResolvesAsync([t, t + 1, t + 2]);
    }

    // A clock that stepped back: the later commit is reported after the earlier one, not before it.
    [Fact]
    public async Task History_BackwardsTimestamp_IsRaisedPastThePreviousCommit()
    {
        var files = await ThreeCommitTableAsync();
        const long t = 1_700_000_000_000;
        SetCommitTimestamp(files[0], t);
        SetCommitTimestamp(files[1], t + 1_000);
        SetCommitTimestamp(files[2], t + 500);

        await AssertHistoryResolvesAsync([t, t + 1_000, t + 1_001]);
    }

    // A commit with no timestamp (another writer, or one predating always-on commitInfo) is dated by its file's
    // modification time, as time travel dates it, rather than reported without one.
    [Fact]
    public async Task History_MissingTimestamp_FallsBackToTheFileModificationTime()
    {
        var files = await ThreeCommitTableAsync();
        const long t = 1_700_000_000_000;
        SetCommitTimestamp(files[0], t);
        SetCommitTimestamp(files[1], null);
        SetCommitTimestamp(files[2], t + 20_000);
        File.SetLastWriteTimeUtc(files[1], DateTimeOffset.FromUnixTimeMilliseconds(t + 10_000).UtcDateTime);

        await AssertHistoryResolvesAsync([t, t + 10_000, t + 20_000]);
    }

    // Writes commits at the given stored timestamps, with in-commit timestamps turned on mid-life at `ictFrom`
    // (its enablement point recorded), so the history before and inside the in-commit-timestamp range can be set.
    // Versions in `unstamped` carry no inCommitTimestamp even inside the range: a log the configuration misdescribes.
    private async Task WriteMidLifeIctTableAsync(long[] timestamps, int ictFrom, int[]? unstamped = null)
    {
        const string schema =
            """{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}""";
        var log = new TransactionLog(new LocalTableFileSystem(_tempDir));
        for (int v = 0; v < timestamps.Length; v++)
        {
            var actions = new List<DeltaAction>
            {
                InCommitTimestamp.CreateCommitInfo(
                    timestamps[v], v == 0 ? "CREATE TABLE" : "WRITE",
                    includeInCommitTimestamp: v >= ictFrom && unstamped?.Contains(v) != true),
            };
            if (v == 0)
            {
                actions.Add(new ProtocolAction
                {
                    MinReaderVersion = 1,
                    MinWriterVersion = 7,
                    WriterFeatures = ["inCommitTimestamp"],
                });
            }
            if (v == 0 || v == ictFrom)
            {
                var configuration = new Dictionary<string, string>();
                if (v == ictFrom)
                {
                    configuration[InCommitTimestamp.EnableKey] = "true";
                    configuration[InCommitTimestamp.EnablementVersionKey] = v.ToString(CultureInfo.InvariantCulture);
                    configuration[InCommitTimestamp.EnablementTimestampKey] =
                        timestamps[v].ToString(CultureInfo.InvariantCulture);
                }
                actions.Add(new MetadataAction
                {
                    Id = "history-ict",
                    Format = Format.Parquet,
                    SchemaString = schema,
                    PartitionColumns = [],
                    Configuration = configuration,
                });
            }
            await log.WriteCommitAsync(v, actions);
        }
    }

    // Below the enablement point the tied plain commits are raised; from it on, the in-commit timestamps are
    // reported as stored, and every time resolves back to its version.
    [Fact]
    public async Task History_InCommitTimestampRange_IsReportedAsStored_AfterTiedPlainCommits()
    {
        const long t = 1_700_000_000_000;
        await WriteMidLifeIctTableAsync([t, t, t + 5, t + 6], ictFrom: 2);

        await AssertHistoryResolvesAsync([t, t + 1, t + 5, t + 6]);
    }

    // #1031 review: the enabling commit's inCommitTimestamp (T + 1) is at or before v1's raised time (T + 1). Time
    // travel takes it as stored (its binary search), so history must too: raising it to T + 2, as history first
    // did, gave a time that time travel resolves to v3. Spark's DESCRIBE HISTORY splits at the enablement version
    // the same way.
    //
    // v1 itself does not resolve back: its raised time reaches the enablement timestamp, and time travel at or
    // after that answers from the in-commit-timestamp range. Spark behaves the same way; pinned so a change to it
    // is deliberate. Only a log written elsewhere looks like this: since #1033 this library floors an enabling commit
    // at the previous commit's raised time (InCommitTimestampMidLifeTests covers that case).
    [Fact]
    public async Task History_RaisedTimeReachingTheEnablementTimestamp_ResolvesToTheEnablingCommit()
    {
        const long t = 1_700_000_000_000;
        await WriteMidLifeIctTableAsync([t, t, t + 1, t + 2], ictFrom: 2);

        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        var history = await HistoryAsync(table);
        Assert.Equal([t, t + 1, t + 1, t + 2], history.Select(h => h.TimestampMs));

        foreach (var (version, expected) in new[] { (0L, 0L), (1L, 2L), (2L, 2L), (3L, 3L) })
        {
            var snapshot = await table.GetSnapshotAtTimestampAsync(
                DateTimeOffset.FromUnixTimeMilliseconds(history[(int)version].TimestampMs));
            Assert.Equal(expected, snapshot.Version);
        }
    }

    // #1031 review: a commit inside the in-commit-timestamp range without an inCommitTimestamp. A search that probes
    // it walks the whole log instead, raising v3's stored T + 2 past v2's T + 5. History reported v3's stored time,
    // which is before the enablement timestamp, so time travel walked below the range and gave v1. History now
    // reports the walk's times from the unstamped commit on.
    [Fact]
    public async Task History_UnstampedCommitInsideTheRange_ReportsTheWalksTimesFromThere()
    {
        const long t = 1_700_000_000_000;
        await WriteMidLifeIctTableAsync([t, t, t + 5, t + 2], ictFrom: 2, unstamped: [2]);

        await AssertHistoryResolvesAsync([t, t + 1, t + 5, t + 6]);
    }

    [Fact]
    public async Task History_IsOldestFirst_AndRecordsOperations()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var options = new DeltaTableOptions { CheckpointInterval = 0 };

        await using var table = await DeltaTable.CreateAsync(fs, Schema(), options);
        await table.WriteAsync([Rows(table.ArrowSchema, 1, 2)]);
        await table.WriteAsync([Rows(table.ArrowSchema, 3)]);

        var history = await HistoryAsync(table);

        Assert.Equal(3, history.Count);
        Assert.Equal([0L, 1L, 2L], history.Select(h => h.Version));
        Assert.Equal("CREATE TABLE", history[0].Operation);
        Assert.Equal("WRITE", history[1].Operation);
        Assert.Equal("WRITE", history[2].Operation);
    }

    // Every commit carries a timestamp even on a plain table, so the history is fully dated.
    [Fact]
    public async Task History_EveryCommitHasATimestamp_OnAPlainTable()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var options = new DeltaTableOptions { CheckpointInterval = 0 };

        await using var table = await DeltaTable.CreateAsync(fs, Schema(), options);
        await table.WriteAsync([Rows(table.ArrowSchema, 1)]);

        // A plain table: no inCommitTimestamps feature declared.
        Assert.Null(table.CurrentSnapshot.Protocol.WriterFeatures);

        // The commitInfo itself carries it: history would otherwise fall back to the file's modification time.
        Assert.All(CommitFiles(), file => Assert.NotNull(ReadCommitInfo(file)["timestamp"]));

        var history = await HistoryAsync(table);
        // operationParameters is present (at least as an empty object) for history tooling.
        Assert.All(history, h => Assert.NotNull(h.OperationParameters));
    }

    // OPTIMIZE was the only commit path that wrote no commitInfo at all.
    [Fact]
    public async Task History_RecordsOptimize()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var options = new DeltaTableOptions { CheckpointInterval = 0 };

        await using var table = await DeltaTable.CreateAsync(fs, Schema(), options);
        for (int i = 0; i < 4; i++)
            await table.WriteAsync([Rows(table.ArrowSchema, i)]);

        var compacted = await table.CompactAsync(new CompactionOptions
        {
            MinFileSize = long.MaxValue,
            TargetFileSize = long.MaxValue,
        });
        Assert.NotNull(compacted);

        var history = await HistoryAsync(table);
        var optimize = history.Single(h => h.Version == compacted!.Value);
        Assert.Equal("OPTIMIZE", optimize.Operation);
    }

    // VACUUM writes a Spark-parity START/END commitInfo-only pair around the physical deletes, so other
    // engines can see why older versions stopped being physically readable.
    [Fact]
    public async Task History_RecordsVacuumStartAndEnd()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var options = new DeltaTableOptions { CheckpointInterval = 0 };

        await using var table = await DeltaTable.CreateAsync(fs, Schema(), options);
        await table.WriteAsync([Rows(table.ArrowSchema, 1)]);

        long versionBefore = table.CurrentSnapshot.Version;
        await table.VacuumAsync(TimeSpan.FromDays(7), dryRun: false);

        var history = await HistoryAsync(table);
        var after = history.Where(h => h.Version > versionBefore).ToList();

        Assert.Equal(2, after.Count);
        Assert.Equal("VACUUM START", after[0].Operation);
        Assert.Equal("VACUUM END", after[1].Operation);
        // The START commit records what it intended to delete; END records what it did.
        Assert.Contains("retentionDurationMillis", after[0].OperationParameters!);
        Assert.Contains("COMPLETED", after[1].OperationParameters!);
    }

    [Fact]
    public async Task Vacuum_DryRun_WritesNoCommits()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var options = new DeltaTableOptions { CheckpointInterval = 0 };

        await using var table = await DeltaTable.CreateAsync(fs, Schema(), options);
        await table.WriteAsync([Rows(table.ArrowSchema, 1)]);

        long versionBefore = table.CurrentSnapshot.Version;
        await table.VacuumAsync(TimeSpan.FromDays(7), dryRun: true);

        var history = await HistoryAsync(table);
        Assert.Equal(versionBefore, history.Max(h => h.Version));
    }

    // The point of the always-on timestamp: time travel by timestamp works on a plain table.
    [Fact]
    public async Task TimestampTimeTravel_WorksOnAPlainTable()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        var options = new DeltaTableOptions { CheckpointInterval = 0 };

        await using var table = await DeltaTable.CreateAsync(fs, Schema(), options);
        await table.WriteAsync([Rows(table.ArrowSchema, 1)]);

        var history = await HistoryAsync(table);
        long firstWriteTs = history.Single(h => h.Version == 1).TimestampMs;

        await table.WriteAsync([Rows(table.ArrowSchema, 2)]);

        // Resolving at the first write's timestamp must land on v1, not the latest.
        var snapshot = await table.GetSnapshotAtTimestampAsync(
            DateTimeOffset.FromUnixTimeMilliseconds(firstWriteTs));
        Assert.Equal(1L, snapshot.Version);
    }
}
