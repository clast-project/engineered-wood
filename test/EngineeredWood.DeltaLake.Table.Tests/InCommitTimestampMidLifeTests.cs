// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// #598: every public path that can turn in-commit timestamps on for an EXISTING table timestamps that commit and
/// records it as the enablement point. Before, none did, and Spark's <c>DESCRIBE HISTORY</c> and
/// <c>TIMESTAMP AS OF</c> then failed with <c>DELTA_MISSING_COMMIT_TIMESTAMP</c> (see the interop twin in
/// <c>Interop/InCommitTimestampMidLifeInteropTests</c>).
/// </summary>
public class InCommitTimestampMidLifeTests : IDisposable
{
    private readonly string _tempDir;

    public InCommitTimestampMidLifeTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_ict_midlife_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private static readonly Apache.Arrow.Schema IdSchema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, nullable: true))
        .Build();

    private static RecordBatch Ids(params long[] ids) =>
        new(IdSchema, [new Int64Array.Builder().AppendRange(ids).Build()], ids.Length);

    private async Task<DeltaTable> CreateWithRowsAsync()
    {
        var table = await DeltaTable.CreateAsync(new LocalTableFileSystem(_tempDir), IdSchema);
        await table.WriteAsync([Ids(1, 2)]);
        await table.WriteAsync([Ids(3)]);
        return table;
    }

    /// <summary>The table's metadata with in-commit timestamps on, and a protocol that declares the feature.</summary>
    private static DeltaAction[] Enabling(DeltaTable table)
    {
        var current = table.CurrentSnapshot.Metadata;
        var configuration = new Dictionary<string, string>(StringComparer.Ordinal);
        if (current.Configuration is not null)
        {
            foreach (var kvp in current.Configuration)
                configuration[kvp.Key] = kvp.Value;
        }
        configuration[InCommitTimestamp.EnableKey] = "true";
        var protocol = table.CurrentSnapshot.Protocol;
        var writerFeatures = new List<string>(protocol.WriterFeatures ?? ["appendOnly", "invariants"]);
        writerFeatures.Add("inCommitTimestamp");
        return
        [
            current with { Configuration = configuration },
            new ProtocolAction
            {
                MinReaderVersion = protocol.MinReaderVersion,
                MinWriterVersion = 7,
                ReaderFeatures = protocol.ReaderFeatures,
                WriterFeatures = writerFeatures,
            },
        ];
    }

    private List<JsonElement> CommitOnDisk(long version) =>
        [.. File.ReadAllLines(Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json"))
            .Where(line => line.Length > 0)
            .Select(line => JsonDocument.Parse(line).RootElement)];

    private static IEnumerable<JsonElement> Of(List<JsonElement> actions, string kind) =>
        actions.Where(a => a.TryGetProperty(kind, out _)).Select(a => a.GetProperty(kind));

    /// <summary>The commit carries an inCommitTimestamp, and its metadata names it as the enablement point.</summary>
    private void AssertEnablementStamped(long version)
    {
        var actions = CommitOnDisk(version);
        var commitInfo = Of(actions, "commitInfo").Single();
        Assert.True(commitInfo.TryGetProperty("inCommitTimestamp", out var stamp), "the enabling commit is timestamped");
        var configuration = Of(actions, "metaData").Single().GetProperty("configuration");
        Assert.Equal(version.ToString(), configuration.GetProperty(InCommitTimestamp.EnablementVersionKey).GetString());
        Assert.Equal(
            stamp.GetInt64().ToString(),
            configuration.GetProperty(InCommitTimestamp.EnablementTimestampKey).GetString());
        // The spec allows one protocol action per commit.
        Assert.True(Of(actions, "protocol").Count() <= 1, "at most one protocol action");
    }

    [Theory]
    [InlineData("commit data files")]
    [InlineData("clustering")]
    [InlineData("transaction")]
    public async Task EnablingThroughExtraActions_StampsTheEnablementPoint(string seam)
    {
        await using var table = await CreateWithRowsAsync();
        var enabling = Enabling(table);

        switch (seam)
        {
            case "commit data files":
                await table.CommitDataFilesAsync([], extraActions: enabling, operation: "SET TBLPROPERTIES");
                break;
            case "clustering":
                await table.SetClusteringColumnsAsync(null, extraActions: enabling);
                break;
            case "transaction":
            {
                await using var txn = table.StartTransaction();
                txn.StageActions(enabling);
                await txn.CommitAsync();
                break;
            }
        }

        long version = table.CurrentSnapshot.Version;
        Assert.Equal(3, version);
        AssertEnablementStamped(version);
        Assert.Equal(
            (3L, table.CurrentSnapshot.InCommitTimestamp!.Value),
            InCommitTimestamp.GetEnablement(table.CurrentSnapshot.Metadata.Configuration));

        // The next commit is timestamped too, after the enabling one, and leaves the enablement point alone.
        await table.WriteAsync([Ids(4)]);
        var next = Of(CommitOnDisk(4), "commitInfo").Single();
        long enabledAt = Of(CommitOnDisk(3), "commitInfo").Single().GetProperty("inCommitTimestamp").GetInt64();
        Assert.True(next.GetProperty("inCommitTimestamp").GetInt64() > enabledAt);
        Assert.Equal(
            (3L, enabledAt), InCommitTimestamp.GetEnablement(table.CurrentSnapshot.Metadata.Configuration));
    }

    /// <summary>
    /// Declaring clustering upgrades the protocol, and a caller's protocol in <c>extraActions</c> used to be committed
    /// BESIDE that upgrade: two protocol actions in one commit, which the spec forbids. The caller's now carries the
    /// upgrade.
    /// </summary>
    [Fact]
    public async Task ClusteringWithACallersProtocol_CommitsOneProtocol_CarryingBoth()
    {
        await using var table = await CreateWithRowsAsync();

        await table.SetClusteringColumnsAsync(["id"], extraActions: Enabling(table));

        AssertEnablementStamped(3);
        var features = table.CurrentSnapshot.Protocol.WriterFeatures!;
        Assert.Contains("inCommitTimestamp", features);
        Assert.Contains("clustering", features);
        Assert.Contains("domainMetadata", features);
    }

    [Fact]
    public async Task CreateOrReplace_ThatEnablesThem_StampsTheEnablementPoint()
    {
        await (await CreateWithRowsAsync()).DisposeAsync();

        await using var replaced = await DeltaTable.CreateOrReplaceAsync(
            new LocalTableFileSystem(_tempDir), IdSchema, [Ids(7)],
            configuration: new Dictionary<string, string> { [InCommitTimestamp.EnableKey] = "true" });

        Assert.Equal(3, replaced.CurrentSnapshot.Version);
        AssertEnablementStamped(3);
    }

    [Fact]
    public async Task CreateOrReplace_OfATableThatAlreadyHasThem_KeepsItsEnablementPoint()
    {
        await using (var table = await CreateWithRowsAsync())
            await table.CommitDataFilesAsync([], extraActions: Enabling(table), operation: "SET TBLPROPERTIES");

        // The replacement configuration says nothing about where they began; the commits before v3 still have no
        // timestamp, so the point stays.
        await using var replaced = await DeltaTable.CreateOrReplaceAsync(
            new LocalTableFileSystem(_tempDir), IdSchema, [Ids(7)],
            configuration: new Dictionary<string, string> { [InCommitTimestamp.EnableKey] = "true" });

        Assert.Equal(3L, InCommitTimestamp.GetEnablement(replaced.CurrentSnapshot.Metadata.Configuration)?.Version);
    }

    /// <summary>
    /// #660 review: both VACUUM bookends were floored against the snapshot VACUUM started from, so with the previous
    /// commit's timestamp ahead of this clock, START and END got the same one.
    /// </summary>
    [Fact]
    public async Task VacuumBookends_EachFollowTheCommitBeforeThem()
    {
        var fs = new LocalTableFileSystem(_tempDir);
        long ahead = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
        await using (var created = await DeltaTable.CreateAsync(
            fs, IdSchema, configuration: new Dictionary<string, string> { [InCommitTimestamp.EnableKey] = "true" }))
        {
            // v1, stamped by a writer whose clock runs an hour ahead.
            await new TransactionLog(fs).WriteCommitAsync(1, [InCommitTimestamp.CreateCommitInfo(ahead, "WRITE")]);
        }
        await using var table = await DeltaTable.OpenAsync(fs);

        await table.VacuumAsync(TimeSpan.FromDays(7));

        long start = Of(CommitOnDisk(2), "commitInfo").Single().GetProperty("inCommitTimestamp").GetInt64();
        long end = Of(CommitOnDisk(3), "commitInfo").Single().GetProperty("inCommitTimestamp").GetInt64();
        Assert.Equal(ahead + 1, start);
        Assert.Equal(start + 1, end);
    }

    // #1033: the commits before a mid-life enablement, stamped at the given times by a clock ahead of this one, so
    // the floor rather than the clock decides the enabling commit's timestamp.
    private async Task<DeltaTable> PlainCommitsAtAsync(params long[] timestamps)
    {
        var fs = new LocalTableFileSystem(_tempDir);
        await using (var table = await DeltaTable.CreateAsync(fs, IdSchema))
        {
            for (int v = 1; v < timestamps.Length; v++)
                await table.WriteAsync([Ids(v)]);
        }
        for (int v = 0; v < timestamps.Length; v++)
            SetCommitTimestamp(v, timestamps[v]);
        return await DeltaTable.OpenAsync(fs);
    }

    // Rewrites one commit's commitInfo.timestamp in place.
    private void SetCommitTimestamp(long version, long timestampMs)
    {
        string file = Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json");
        var lines = File.ReadAllLines(file).Where(line => line.Length > 0).Select(line =>
        {
            var action = JsonNode.Parse(line)!.AsObject();
            if (action["commitInfo"] is JsonObject commitInfo)
                commitInfo["timestamp"] = timestampMs;
            return action.ToJsonString();
        });
        File.WriteAllLines(file, lines.ToArray());
    }

    private long InCommitTimestampOf(long version) =>
        Of(CommitOnDisk(version), "commitInfo").Single().GetProperty("inCommitTimestamp").GetInt64();

    // Every version's history time, and each resolves back to its own version by time travel.
    private async Task<List<long>> AssertHistoryResolvesAsync()
    {
        await using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_tempDir));
        var times = new List<long>();
        await foreach (var entry in table.GetHistoryAsync())
        {
            times.Add(entry.TimestampMs);
            var snapshot = await table.GetSnapshotAtTimestampAsync(
                DateTimeOffset.FromUnixTimeMilliseconds(entry.TimestampMs));
            Assert.Equal(entry.Version, snapshot.Version);
        }
        return times;
    }

    /// <summary>
    /// #1033: commits tied at T are raised to T, T + 1, T + 2 by time travel and history. The enabling commit was
    /// floored at v2's STORED time, T, and stamped T + 1, which v1's raised time reaches: time travel to it answered
    /// from the in-commit-timestamp range with v3, and v1 could not be reached by timestamp. It is now floored at
    /// v2's raised time.
    /// </summary>
    [Fact]
    public async Task EnablingAfterTiedCommits_FloorsAtThePreviousCommitsRaisedTime()
    {
        long t = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
        await using (var table = await PlainCommitsAtAsync(t, t, t))
            await table.CommitDataFilesAsync([], extraActions: Enabling(table), operation: "SET TBLPROPERTIES");

        AssertEnablementStamped(3);
        Assert.Equal(t + 3, InCommitTimestampOf(3));
        Assert.Equal([t, t + 1, t + 2, t + 3], await AssertHistoryResolvesAsync());
    }

    /// <summary>#1033: a clock that stepped back before the enablement; v2 is raised past v1, and so is the floor.</summary>
    [Fact]
    public async Task EnablingAfterABackwardsStep_FloorsAtThePreviousCommitsRaisedTime()
    {
        long t = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
        await using (var table = await PlainCommitsAtAsync(t, t + 1_000, t + 500))
            await table.CommitDataFilesAsync([], extraActions: Enabling(table), operation: "SET TBLPROPERTIES");

        Assert.Equal(t + 1_002, InCommitTimestampOf(3));
        Assert.Equal([t, t + 1_000, t + 1_001, t + 1_002], await AssertHistoryResolvesAsync());
    }

    /// <summary>
    /// #1033: an enabling commit rebased over a concurrent plain commit, tied with the ones before it. The floor moves
    /// past that commit's raised time (T + 3), not to its stored one (T).
    /// </summary>
    [Fact]
    public async Task EnablingRebasedOverATiedConcurrentCommit_FloorsAtItsRaisedTime()
    {
        long t = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
        await using (var table = await PlainCommitsAtAsync(t, t, t))
        {
            var enabling = Enabling(table);
            // Lands at v3 after this handle read v2.
            await new TransactionLog(new LocalTableFileSystem(_tempDir))
                .WriteCommitAsync(3, [InCommitTimestamp.CreateCommitInfo(t, "WRITE", includeInCommitTimestamp: false)]);

            await table.CommitDataFilesAsync([], extraActions: enabling, operation: "SET TBLPROPERTIES");
            Assert.Equal(4, table.CurrentSnapshot.Version);
        }

        AssertEnablementStamped(4);
        Assert.Equal(t + 4, InCommitTimestampOf(4));
        Assert.Equal([t, t + 1, t + 2, t + 3, t + 4], await AssertHistoryResolvesAsync());
    }

    /// <summary>
    /// #1046 review: rebased twice, over two concurrent commits tied at T, one per collision. Each collision lists
    /// the concurrent commits from the base, so the second must not walk the first again: T + 5, not T + 6.
    /// </summary>
    [Fact]
    public async Task EnablingRebasedTwice_CountsEachConcurrentCommitOnce()
    {
        long t = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
        await (await PlainCommitsAtAsync(t, t, t)).DisposeAsync();
        var inner = new LocalTableFileSystem(_tempDir);
        var log = new TransactionLog(inner);
        var racing = new CommitRacingFileSystem(inner, races: 2, async version =>
            await log.WriteCommitAsync(version, [InCommitTimestamp.CreateCommitInfo(t, "WRITE", includeInCommitTimestamp: false)]));

        await using (var table = await DeltaTable.OpenAsync(racing))
        {
            await table.CommitDataFilesAsync([], extraActions: Enabling(table), operation: "SET TBLPROPERTIES");
            Assert.Equal(5, table.CurrentSnapshot.Version);
        }

        AssertEnablementStamped(5);
        Assert.Equal(t + 5, InCommitTimestampOf(5));
        Assert.Equal([t, t + 1, t + 2, t + 3, t + 4, t + 5], await AssertHistoryResolvesAsync());
    }

    /// <summary>
    /// #1046 review: a concurrent commit with no timestamp at all, from another writer, is dated by its file's
    /// modification time, as the walk dates it. Moving the floor only one past it stamped T + 4, before that time,
    /// and v3 could not be reached by timestamp.
    /// </summary>
    [Fact]
    public async Task EnablingRebasedOverAConcurrentCommitWithoutATimestamp_FloorsAtItsFileTime()
    {
        long t = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
        await (await PlainCommitsAtAsync(t, t, t)).DisposeAsync();
        var inner = new LocalTableFileSystem(_tempDir);
        var racing = new CommitRacingFileSystem(inner, races: 1, async version =>
        {
            string file = Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json");
            Assert.True(await inner.TryWriteAllBytesAsync(
                $"_delta_log/{version:D20}.json", System.Text.Encoding.UTF8.GetBytes("{\"commitInfo\":{\"operation\":\"WRITE\"}}\n")));
            File.SetLastWriteTimeUtc(file, DateTimeOffset.FromUnixTimeMilliseconds(t + 1_000).UtcDateTime);
        });

        await using (var table = await DeltaTable.OpenAsync(racing))
        {
            await table.CommitDataFilesAsync([], extraActions: Enabling(table), operation: "SET TBLPROPERTIES");
            Assert.Equal(4, table.CurrentSnapshot.Version);
        }

        Assert.Equal(t + 1_001, InCommitTimestampOf(4));
        Assert.Equal([t, t + 1, t + 2, t + 1_000, t + 1_001], await AssertHistoryResolvesAsync());
    }

    /// <summary>
    /// Runs <c>race</c> with the version just before each of this handle's first <c>races</c> commit-file writes,
    /// so another writer takes that version first.
    /// </summary>
    private sealed class CommitRacingFileSystem(ITableFileSystem inner, int races, Func<long, Task> race)
        : ITableFileSystem
    {
        private int _left = races;

        public PathNameConstraints PathConstraints => inner.PathConstraints;

        public async ValueTask<bool> TryWriteAllBytesAsync(
            string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            if (path.StartsWith("_delta_log/", StringComparison.Ordinal)
                && DeltaVersion.TryParseCommitVersion(Path.GetFileName(path), out long version)
                && Interlocked.Decrement(ref _left) >= 0)
            {
                await race(version);
            }
            return await inner.TryWriteAllBytesAsync(path, data, cancellationToken);
        }

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default)
            => inner.OpenReadAsync(path, cancellationToken);

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default)
            => inner.ListAsync(prefix, cancellationToken);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default)
            => inner.ReadAllBytesAsync(path, cancellationToken);

        public ValueTask<ISequentialFile> CreateAsync(
            string path, bool overwrite = false, CancellationToken cancellationToken = default)
            => inner.CreateAsync(path, overwrite, cancellationToken);

        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default)
            => inner.DeleteAsync(path, cancellationToken);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default)
            => inner.ExistsAsync(path, cancellationToken);

        public ValueTask WriteAllBytesAsync(
            string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
            => inner.WriteAllBytesAsync(path, data, cancellationToken);
    }

    [Fact]
    public async Task CreatingWithThem_RecordsNoEnablementPoint()
    {
        await using var table = await DeltaTable.CreateAsync(
            new LocalTableFileSystem(_tempDir), IdSchema,
            configuration: new Dictionary<string, string> { [InCommitTimestamp.EnableKey] = "true" });
        await table.WriteAsync([Ids(1)]);

        Assert.Null(InCommitTimestamp.GetEnablement(table.CurrentSnapshot.Metadata.Configuration));
        Assert.True(Of(CommitOnDisk(0), "commitInfo").Single().TryGetProperty("inCommitTimestamp", out _));
    }
}
