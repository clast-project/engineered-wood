// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.ChangeDataFeed;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #1032: the change feed's <c>_commit_timestamp</c> is each commit's time as history reports it (and time travel
/// resolves it): ties and backwards steps raised past the previous commit, a missing timestamp taken from the commit
/// file's modification time, and in-commit timestamps as stored from the enablement point on. The walk starts at
/// most 100 versions before the feed, as Spark's does.
/// </summary>
public class CdfCommitTimestampTests : IDisposable
{
    private const long T = 1_700_000_000_000;
    private readonly string _tempDir;

    public CdfCommitTimestampTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_cdfts_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private string LogDir => Path.Combine(_tempDir, "_delta_log");

    private string CommitFile(long version) =>
        Path.Combine(LogDir, version.ToString("D20", CultureInfo.InvariantCulture) + ".json");

    private static RecordBatch Rows(Apache.Arrow.Schema schema, long id)
    {
        var b = new Int64Array.Builder();
        b.Append(id);
        return new RecordBatch(schema, [b.Build()], 1);
    }

    // A table of `commits` versions, each after the first an append of one row. The .crc files are removed so the
    // commit files can be rewritten freely.
    private async Task WriteTableAsync(int commits)
    {
        var schema = new Apache.Arrow.Schema.Builder().Field(new Field("id", Int64Type.Default, false)).Build();
        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, schema, new DeltaTableOptions { CheckpointInterval = 0 }))
        {
            for (int v = 1; v < commits; v++)
                await table.WriteAsync([Rows(table.ArrowSchema, v)]);
        }
        foreach (var crc in Directory.GetFiles(LogDir, "*.crc"))
            File.Delete(crc);
        Assert.True(File.Exists(CommitFile(commits - 1)));
    }

    // Rewrites one commit file's actions in place.
    private void EditCommit(long version, Action<List<JsonObject>> edit)
    {
        string file = CommitFile(version);
        var modified = File.GetLastWriteTimeUtc(file);
        var actions = File.ReadAllLines(file).Select(line => JsonNode.Parse(line)!.AsObject()).ToList();
        edit(actions);
        File.WriteAllLines(file, actions.Select(a => a.ToJsonString()).ToArray());
        File.SetLastWriteTimeUtc(file, modified);
    }

    private static JsonObject CommitInfo(List<JsonObject> actions) =>
        actions.Single(a => a.ContainsKey("commitInfo"))["commitInfo"]!.AsObject();

    // Sets the commitInfo timestamp of one commit; null removes it.
    private void SetTimestamp(long version, long? timestampMs) =>
        EditCommit(version, actions =>
        {
            var commitInfo = CommitInfo(actions);
            commitInfo.Remove("timestamp");
            if (timestampMs is { } ts)
                commitInfo["timestamp"] = ts;
        });

    // Turns in-commit timestamps on at `ictFrom`, with its enablement point recorded, and stamps each commit from
    // there with its commitInfo timestamp.
    private void EnableInCommitTimestampsAt(int ictFrom, int commits)
    {
        EditCommit(0, actions =>
        {
            var protocol = actions.Single(a => a.ContainsKey("protocol"))["protocol"]!.AsObject();
            protocol["minWriterVersion"] = 7;
            protocol["writerFeatures"] = new JsonArray("inCommitTimestamp");
            protocol.Remove("readerFeatures");
        });
        JsonObject metadata = null!;
        EditCommit(0, actions => metadata = actions.Single(a => a.ContainsKey("metaData"))["metaData"]!.DeepClone().AsObject());
        for (int v = ictFrom; v < commits; v++)
        {
            int version = v;
            EditCommit(version, actions =>
            {
                var commitInfo = CommitInfo(actions);
                long ts = commitInfo["timestamp"]!.GetValue<long>();
                commitInfo["inCommitTimestamp"] = ts;
                if (version == ictFrom)
                {
                    var configuration = metadata["configuration"] as JsonObject ?? new JsonObject();
                    configuration[InCommitTimestamp.EnableKey] = "true";
                    configuration[InCommitTimestamp.EnablementVersionKey] = version.ToString(CultureInfo.InvariantCulture);
                    configuration[InCommitTimestamp.EnablementTimestampKey] = ts.ToString(CultureInfo.InvariantCulture);
                    metadata["configuration"] = configuration;
                    actions.Add(new JsonObject { ["metaData"] = metadata });
                }
                // commitInfo must be the first action of a commit with in-commit timestamps.
                var info = actions.Single(a => a.ContainsKey("commitInfo"));
                actions.Remove(info);
                actions.Insert(0, info);
            });
        }
    }

    // The feed's _commit_timestamp for each version it reports, checking that it is one non-null value per version.
    private static async Task<SortedDictionary<long, long>> FeedTimestampsAsync(DeltaTable table, long start, long end)
    {
        var result = new SortedDictionary<long, long>();
        await foreach (var batch in table.ReadChangesAsync(new DeltaChangeReadOptions { StartVersion = start, EndVersion = end }))
        {
            using (batch)
            {
                var versions = (Int64Array)batch.Column(CdfConfig.CommitVersionColumn);
                var timestamps = (Int64Array)batch.Column(CdfConfig.CommitTimestampColumn);
                Assert.Equal(0, timestamps.NullCount);
                for (int i = 0; i < batch.Length; i++)
                {
                    long v = versions.GetValue(i)!.Value;
                    long ts = timestamps.GetValue(i)!.Value;
                    if (result.TryGetValue(v, out long seen))
                        Assert.Equal(seen, ts);
                    result[v] = ts;
                }
            }
        }
        return result;
    }

    private static async Task<Dictionary<long, long>> HistoryTimestampsAsync(DeltaTable table)
    {
        var result = new Dictionary<long, long>();
        await foreach (var entry in table.GetHistoryAsync())
            result[entry.Version] = entry.TimestampMs;
        return result;
    }

    private async Task<DeltaTable> OpenAsync() => await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));

    private static async Task AssertFeedMatchesHistoryAsync(DeltaTable table, long start, long end)
    {
        var feed = await FeedTimestampsAsync(table, start, end);
        var history = await HistoryTimestampsAsync(table);
        Assert.NotEmpty(feed);
        foreach (var (version, ts) in feed)
            Assert.Equal(history[version], ts);
    }

    [Fact]
    public async Task TiedTimestamps_AreRaisedPastThePreviousCommit()
    {
        await WriteTableAsync(4);
        for (int v = 0; v < 4; v++)
            SetTimestamp(v, T);

        await using var table = await OpenAsync();
        var feed = await FeedTimestampsAsync(table, 1, 3);
        Assert.Equal([T + 1, T + 2, T + 3], feed.Values);
        await AssertFeedMatchesHistoryAsync(table, 1, 3);
    }

    // The tie is with commits before the feed's first version, so the walk has to start before it.
    [Fact]
    public async Task TieWithCommitsBeforeTheFeed_IsRaisedByLookingBack()
    {
        await WriteTableAsync(4);
        for (int v = 0; v < 4; v++)
            SetTimestamp(v, T);

        await using var table = await OpenAsync();
        var feed = await FeedTimestampsAsync(table, 3, 3);
        Assert.Equal([T + 3], feed.Values);
    }

    [Fact]
    public async Task BackwardsTimestamp_IsRaisedPastThePreviousCommit()
    {
        await WriteTableAsync(3);
        SetTimestamp(0, T);
        SetTimestamp(1, T + 1_000);
        SetTimestamp(2, T + 500);

        await using var table = await OpenAsync();
        var feed = await FeedTimestampsAsync(table, 1, 2);
        Assert.Equal([T + 1_000, T + 1_001], feed.Values);
        await AssertFeedMatchesHistoryAsync(table, 1, 2);
    }

    // A commit without a timestamp was reported with a null _commit_timestamp; it now takes the commit file's
    // modification time, as history and time travel do.
    [Fact]
    public async Task MissingTimestamp_FallsBackToTheFileModificationTime()
    {
        await WriteTableAsync(3);
        SetTimestamp(0, T);
        SetTimestamp(1, null);
        SetTimestamp(2, T + 20_000);
        File.SetLastWriteTimeUtc(CommitFile(1), DateTimeOffset.FromUnixTimeMilliseconds(T + 10_000).UtcDateTime);

        await using var table = await OpenAsync();
        var feed = await FeedTimestampsAsync(table, 1, 2);
        Assert.Equal([T + 10_000, T + 20_000], feed.Values);
        await AssertFeedMatchesHistoryAsync(table, 1, 2);
    }

    // The walk starts 100 versions before the feed, not at the first commit, as Spark's does: with every commit
    // tied, version 102's walk starts at version 2, so it gets T + 100 where history, walking from version 0, gives
    // T + 102. Pinned so a change to the window is deliberate.
    [Fact]
    public async Task Walk_StartsAtMostOneHundredVersionsBeforeTheFeed()
    {
        await WriteTableAsync(103);
        for (int v = 0; v < 103; v++)
            SetTimestamp(v, T);

        await using var table = await OpenAsync();
        var feed = await FeedTimestampsAsync(table, 102, 102);
        Assert.Equal(100, ChangeDataFeed.CdfReader.PotentiallyUnmonotonizedTimestamps);
        Assert.Equal([T + 100], feed.Values);
        Assert.Equal(T + 102, (await HistoryTimestampsAsync(table))[102]);
    }

    // From the enablement point on, the in-commit timestamps are reported as stored, after raised plain commits.
    [Fact]
    public async Task InCommitTimestampRange_IsReportedAsStored()
    {
        await WriteTableAsync(4);
        long[] stored = [T, T, T + 5, T + 6];
        for (int v = 0; v < 4; v++)
            SetTimestamp(v, stored[v]);
        EnableInCommitTimestampsAt(ictFrom: 2, commits: 4);

        await using var table = await OpenAsync();
        var feed = await FeedTimestampsAsync(table, 1, 3);
        Assert.Equal([T + 1, T + 5, T + 6], feed.Values);
        await AssertFeedMatchesHistoryAsync(table, 1, 3);
    }

    // #1033's boundary: v1's raised time (T + 1) reaches the enabling commit's stored inCommitTimestamp (T + 1).
    // History and Spark report the stored value; walking every commit would have raised it to T + 2.
    [Fact]
    public async Task EnablingCommit_IsNotRaisedPastARaisedPlainCommit()
    {
        await WriteTableAsync(4);
        long[] stored = [T, T, T + 1, T + 2];
        for (int v = 0; v < 4; v++)
            SetTimestamp(v, stored[v]);
        EnableInCommitTimestampsAt(ictFrom: 2, commits: 4);

        await using var table = await OpenAsync();
        var feed = await FeedTimestampsAsync(table, 1, 3);
        Assert.Equal([T + 1, T + 1, T + 2], feed.Values);
        await AssertFeedMatchesHistoryAsync(table, 1, 3);

        // Started inside the range, the feed reads no earlier commit and gives the same times.
        var fromRange = await FeedTimestampsAsync(table, 2, 3);
        Assert.Equal([T + 1, T + 2], fromRange.Values);
    }
}
