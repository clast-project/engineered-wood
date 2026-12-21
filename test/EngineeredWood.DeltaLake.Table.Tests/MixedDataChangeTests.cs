// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.ChangeDataFeed;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// PROTOCOL.md (delta-io/delta#8395): every <c>add</c> and <c>remove</c> in one commit carries the same
/// <c>dataChange</c> value (#1201). The host-supplied paths — <see cref="DeltaTable.CommitDataFilesAsync"/>'
/// <c>extraActions</c>, and a transaction's staged files beside raw actions — are refused when they mix, with
/// nothing written; a dynamic partition overwrite without a data change marks its removes as it marks its adds;
/// and a mixed commit another writer made is still read, fed and rebased past.
/// </summary>
public class MixedDataChangeTests : IDisposable
{
    private readonly string _tempDir;

    public MixedDataChangeTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_mixed_dc_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_tempDir))
        {
            try { Directory.Delete(_tempDir, recursive: true); } catch { }
        }
    }

    private LocalTableFileSystem Fs => new(_tempDir);

    private static Apache.Arrow.Schema IdValueSchema { get; } = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Field(new Field("value", StringType.Default, true))
        .Build();

    private static RecordBatch Batch(long startId, int count)
    {
        var ids = new Int64Array.Builder();
        var values = new StringArray.Builder();
        for (int i = 0; i < count; i++)
        {
            ids.Append(startId + i);
            values.Append("v" + (startId + i));
        }
        return new RecordBatch(IdValueSchema, [ids.Build(), values.Build()], count);
    }

    private static AddFile RawAdd(WrittenDataFile file, bool dataChange) => new()
    {
        Path = file.RelativePath,
        PartitionValues = new Dictionary<string, string>(),
        Size = file.SizeBytes,
        ModificationTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        DataChange = dataChange,
        Stats = file.StatsJson ?? $"{{\"numRecords\":{file.NumRecords}}}",
    };

    private static RemoveFile RemoveOf(AddFile add, bool dataChange) => new()
    {
        Path = add.Path,
        DeletionTimestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        DataChange = dataChange,
        ExtendedFileMetadata = true,
        PartitionValues = add.PartitionValues,
        Size = add.Size,
    };

    private bool CommitExists(long version) =>
        File.Exists(Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json"));

    private async Task<List<long>> ReadIdsFreshAsync()
    {
        await using var reader = await DeltaTable.OpenAsync(Fs);
        var ids = new List<long>();
        await foreach (var batch in reader.ReadAllAsync())
        {
            var col = (Int64Array)batch.Column("id");
            for (int i = 0; i < batch.Length; i++)
                ids.Add(col.GetValue(i)!.Value);
        }
        ids.Sort();
        return ids;
    }

    /// <summary>A rewrite (<c>dataChange: false</c>) fused with a data-changing remove in <c>extraActions</c>.</summary>
    [Fact]
    public async Task CommitDataFiles_RewriteFusedWithADataChangingRemove_IsRefused()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdValueSchema);
        await table.WriteAsync([Batch(1, 2)]); // v1
        var existing = Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
        var files = await table.WriteDataFilesAsync([Batch(1, 2)]);

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await table.CommitDataFilesAsync(
            files, operation: "OPTIMIZE", dataChange: false,
            extraActions: [RemoveOf(existing, dataChange: true)]));

        Assert.Equal(DeltaErrorCodes.MixedDataChange, ex.ErrorCode);
        Assert.False(CommitExists(2));
        Assert.Equal([1L, 2L], await ReadIdsFreshAsync());
    }

    /// <summary>An append (<c>dataChange: true</c>) fused with a rewrite's remove.</summary>
    [Fact]
    public async Task CommitDataFiles_AppendFusedWithANonDataChangingRemove_IsRefused()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdValueSchema);
        await table.WriteAsync([Batch(1, 2)]); // v1
        var existing = Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
        var files = await table.WriteDataFilesAsync([Batch(3, 2)]);

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await table.CommitDataFilesAsync(
            files, extraActions: [RemoveOf(existing, dataChange: false)]));

        Assert.Equal(DeltaErrorCodes.MixedDataChange, ex.ErrorCode);
        Assert.False(CommitExists(2));
    }

    /// <summary>A transaction that stages written files (an append) and a raw non-data-changing add.</summary>
    [Fact]
    public async Task Transaction_StagedFilesBesideANonDataChangingRawAdd_IsRefused()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdValueSchema);
        await table.WriteAsync([Batch(1, 2)]); // v1
        var appended = await table.WriteDataFilesAsync([Batch(3, 2)]);
        var rewritten = Assert.Single(await table.WriteDataFilesAsync([Batch(5, 1)]));

        await using var txn = table.StartTransaction();
        txn.StageDataFiles(appended);
        txn.StageActions([RawAdd(rewritten, dataChange: false)]);

        var ex = await Assert.ThrowsAsync<DeltaFormatException>(async () => await txn.CommitAsync());

        Assert.Equal(DeltaErrorCodes.MixedDataChange, ex.ErrorCode);
        Assert.False(CommitExists(2));
        Assert.Equal([1L, 2L], await ReadIdsFreshAsync());
    }

    /// <summary>The same transaction with every action agreeing lands.</summary>
    [Fact]
    public async Task Transaction_StagedFilesBesideADataChangingRawAdd_Lands()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdValueSchema);
        await table.WriteAsync([Batch(1, 2)]); // v1
        var appended = await table.WriteDataFilesAsync([Batch(3, 2)]);
        var raw = Assert.Single(await table.WriteDataFilesAsync([Batch(5, 1)]));

        await using (var txn = table.StartTransaction())
        {
            txn.StageDataFiles(appended);
            txn.StageActions([RawAdd(raw, dataChange: true)]);
            Assert.Equal(2, await txn.CommitAsync());
        }

        Assert.Equal([1L, 2L, 3L, 4L, 5L], await ReadIdsFreshAsync());
    }

    /// <summary>A dynamic partition overwrite without a data change used to mark its removes
    /// <c>dataChange=true</c> beside <c>dataChange=false</c> adds. Its removes now carry the adds' value.</summary>
    [Fact]
    public async Task DynamicPartitionOverwrite_WithoutADataChange_MarksItsRemovesFalseToo()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("region", StringType.Default, false))
            .Field(new Field("id", Int64Type.Default, false))
            .Build();
        RecordBatch Part(string region, params long[] ids) => new(schema,
            [
                new StringArray.Builder().AppendRange(Enumerable.Repeat(region, ids.Length)).Build(),
                new Int64Array.Builder().AppendRange(ids).Build(),
            ], ids.Length);

        long version;
        await using (var table = await DeltaTable.CreateAsync(Fs, schema, partitionColumns: ["region"]))
        {
            await table.WriteAsync([Part("US", 1, 2), Part("EU", 3, 4)]); // v1
            var files = await table.WriteDataFilesAsync([Part("US", 1, 2)]);
            version = await table.CommitDataFilesAsync(
                files, dynamicPartitionOverwrite: true, operation: "OPTIMIZE", dataChange: false);
        }

        var actions = await new TransactionLog(Fs).ReadCommitAsync(version);
        Assert.Single(actions.OfType<RemoveFile>());
        Assert.Single(actions.OfType<AddFile>());
        Assert.All(actions.OfType<RemoveFile>(), r => Assert.False(r.DataChange));
        Assert.All(actions.OfType<AddFile>(), a => Assert.False(a.DataChange));
        Assert.Equal([1L, 2L, 3L, 4L], await ReadIdsFreshAsync());
    }

    /// <summary>Only writes are refused. Another writer's mixed commit is read, fed to the change data feed by its
    /// data-changing actions, and rebased past by a commit that collides with it.</summary>
    [Fact]
    public async Task AnotherWritersMixedCommit_IsReadFedAndRebasedPast()
    {
        await using var table = await DeltaTable.CreateAsync(
            Fs, IdValueSchema, new DeltaTableOptions { CheckpointInterval = 0 },
            configuration: new Dictionary<string, string> { [CdfConfig.EnableKey] = "true" });
        await table.WriteAsync([Batch(1, 2)]); // v1
        var first = Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
        await table.WriteAsync([Batch(3, 2)]); // v2
        var rewritten = Assert.Single(await table.WriteDataFilesAsync([Batch(10, 1)]));

        // v3, by another writer: the first file removed as a data change, a file added without one.
        await new TransactionLog(Fs).WriteCommitAsync(3,
            [RemoveOf(first, dataChange: true), RawAdd(rewritten, dataChange: false)]);

        // This table still stands at v2, so its append collides with v3 and rebases past it.
        Assert.Equal(4, await table.WriteAsync([Batch(20, 1)]));
        Assert.Equal([3L, 4L, 10L, 20L], await ReadIdsFreshAsync());

        var changes = new List<(long Id, string ChangeType)>();
        await foreach (var b in table.ReadChangesAsync(new DeltaChangeReadOptions { StartVersion = 3, EndVersion = 3 }))
        {
            var ids = (Int64Array)b.Column(b.Schema.GetFieldIndex("id"));
            var types = (StringArray)b.Column(b.Schema.GetFieldIndex(CdfConfig.ChangeTypeColumn));
            for (int i = 0; i < b.Length; i++)
                changes.Add((ids.GetValue(i)!.Value, types.GetString(i)));
        }
        Assert.Equal([(1L, "delete"), (2L, "delete")], changes.OrderBy(c => c.Id));
    }
}
