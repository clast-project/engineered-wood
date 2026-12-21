// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Checkpoint;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Snapshot;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Tests;

/// <summary>
/// PROTOCOL.md (delta-io/delta#8395): every <c>add</c> and <c>remove</c> in one commit carries the same
/// <c>dataChange</c> value. <see cref="LogCommitter"/> refuses a commit that mixes them, as staged or as a rebase
/// handler re-derived it, and writes nothing. <c>cdc</c> actions are outside the rule (#1201).
/// </summary>
public class MixedDataChangeCommitTests : IDisposable
{
    private readonly string _tempDir;
    private readonly LocalTableFileSystem _fs;
    private readonly TransactionLog _log;

    public MixedDataChangeCommitTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_mixed_dc_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _fs = new LocalTableFileSystem(_tempDir);
        _log = new TransactionLog(_fs);
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        if (Directory.Exists(_tempDir))
            Directory.Delete(_tempDir, recursive: true);
    }

    private static AddFile Add(string path, bool dataChange = true) => new()
    {
        Path = path,
        PartitionValues = new Dictionary<string, string>(),
        Size = 100,
        ModificationTime = 1700000001000,
        DataChange = dataChange,
    };

    private static RemoveFile Remove(string path, bool dataChange = true) => new()
    {
        Path = path,
        DeletionTimestamp = 1700000002000,
        DataChange = dataChange,
    };

    private static CdcFile Cdc(string path) => new()
    {
        Path = path,
        PartitionValues = new Dictionary<string, string>(),
        Size = 10,
        DataChange = false,
    };

    /// <summary>Version 0, holding <paramref name="files"/>.</summary>
    private async ValueTask<Snapshot.Snapshot> CreateTableAsync(params string[] files)
    {
        var actions = new List<DeltaAction>
        {
            new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 },
            new MetadataAction
            {
                Id = "mixed-data-change",
                Format = Format.Parquet,
                SchemaString =
                    """{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}}]}""",
                PartitionColumns = [],
                Configuration = new Dictionary<string, string>(),
                CreatedTime = 1700000000000,
            },
        };
        actions.AddRange(files.Select(f => Add(f)));
        await _log.WriteCommitAsync(0, actions);
        return await SnapshotBuilder.BuildAsync(_log, new CheckpointReader(_fs), atVersion: null);
    }

    private LogCommitter Committer() => new(_log, new LogCommitOptions { CheckpointInterval = 0 });

    private bool CommitExists(long version) =>
        File.Exists(Path.Combine(_tempDir, "_delta_log", $"{DeltaVersion.Format(version)}.json"));

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AMixedCommit_IsRefused_AndNothingIsWritten(bool removeChangesData)
    {
        var snapshot = await CreateTableAsync("a.parquet");

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await Committer().CommitAsync(
            new LogCommitRequest
            {
                BaseSnapshot = snapshot,
                Actions = [Remove("a.parquet", removeChangesData), Add("b.parquet", !removeChangesData)],
            }));

        Assert.Equal(DeltaErrorCodes.MixedDataChange, ex.ErrorCode);
        Assert.Contains("a.parquet", ex.Message);
        Assert.Contains("b.parquet", ex.Message);
        Assert.False(CommitExists(1));
    }

    [Fact]
    public async Task TwoAddsThatDisagree_AreRefused()
    {
        var snapshot = await CreateTableAsync();

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await Committer().CommitAsync(
            new LogCommitRequest
            {
                BaseSnapshot = snapshot,
                Actions = [Add("a.parquet"), Add("b.parquet", dataChange: false)],
            }));

        Assert.Equal(DeltaErrorCodes.MixedDataChange, ex.ErrorCode);
        Assert.False(CommitExists(1));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACommitThatAgrees_Lands(bool dataChange)
    {
        var snapshot = await CreateTableAsync("a.parquet");

        var result = await Committer().CommitAsync(new LogCommitRequest
        {
            BaseSnapshot = snapshot,
            Actions = [Remove("a.parquet", dataChange), Add("b.parquet", dataChange)],
        });

        Assert.Equal(1, result.Version);
    }

    /// <summary>A change-data file is always <c>dataChange=false</c>, and sits beside data-changing adds and removes
    /// (an UPDATE with the change data feed on): the rule does not count it.</summary>
    [Fact]
    public async Task ChangeDataFiles_AreOutsideTheRule()
    {
        var snapshot = await CreateTableAsync("a.parquet");

        var result = await Committer().CommitAsync(new LogCommitRequest
        {
            BaseSnapshot = snapshot,
            Actions = [Remove("a.parquet"), Add("b.parquet"), Cdc("_change_data/c.parquet")],
        });

        Assert.Equal(1, result.Version);
    }

    /// <summary>A rebase handler's re-derivation is held to the rule too: the staged actions agree, the ones the
    /// handler hands back do not, and nothing is written at the version it was rebasing onto.</summary>
    [Fact]
    public async Task ARebaseThatMixes_IsRefused()
    {
        var snapshot = await CreateTableAsync("a.parquet");
        // A concurrent blind append takes version 1.
        await _log.WriteCommitAsync(1, [Add("other.parquet")]);

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await Committer().CommitAsync(
            new LogCommitRequest
            {
                BaseSnapshot = snapshot,
                Actions = [Add("b.parquet")],
                Rebase = new MixingRebase(),
            }));

        Assert.Equal(DeltaErrorCodes.MixedDataChange, ex.ErrorCode);
        Assert.False(CommitExists(2));
    }

    private sealed class MixingRebase : ICommitRebaseHandler
    {
        public bool NeedsLatestSnapshot => false;

        public ValueTask<CommitRebase> RebaseAsync(CommitRebaseContext context, CancellationToken cancellationToken) =>
            new(new CommitRebase([.. context.StagedActions, Remove("a.parquet", dataChange: false)]));
    }

    /// <summary>Only writes are refused. A mixed commit another writer made is read like any other.</summary>
    [Fact]
    public async Task AMixedCommitInTheLog_IsStillRead()
    {
        await CreateTableAsync("a.parquet");
        await _log.WriteCommitAsync(1, [Remove("a.parquet"), Add("b.parquet", dataChange: false)]);

        var snapshot = await SnapshotBuilder.BuildAsync(_log, new CheckpointReader(_fs), atVersion: null);

        Assert.Equal(1, snapshot.Version);
        Assert.Equal(["b.parquet"], snapshot.ActiveFiles.Keys);
    }
}
