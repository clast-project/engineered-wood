// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// The invariant behind slice 5, rather than the two parameters that prompted it:
///
/// <para><b>Anything the auto-committing surface can express, the staged surface can express.</b></para>
///
/// <para>A host that stages its work on a <see cref="DeltaTransaction"/> gets the commit loop — conflict
/// checking, rebase, retry — for free. Every capability that exists ONLY on
/// <see cref="DeltaTable.CommitDataFilesAsync"/> is therefore a capability whose users must hand-roll that
/// loop. Two such gaps were found by a downstream host rather than by us, and the second
/// (<c>identityValuesPreGenerated</c>) meant an identity table's appends could not be staged AT ALL.</para>
///
/// <para>So this walks <see cref="DeltaTable.CommitDataFilesAsync"/>' parameters by reflection and requires
/// each one to be either mapped to a real member of the staged surface or explicitly allow-listed with a
/// reason. The next parameter added without a staged counterpart fails a build instead of waiting for
/// another host to report it.</para>
/// </summary>
public class StagedCommitParityTests : IDisposable
{
    private readonly string _tempDir;

    public StagedCommitParityTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_parity_{Guid.NewGuid():N}");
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

    /// <summary>How the staged surface expresses one of <c>CommitDataFilesAsync</c>' capabilities: the member
    /// that carries it, and — for a parameter — the parameter name on that member.</summary>
    private sealed record StagedCounterpart(Type Declaring, string Member, string? Parameter = null);

    /// <summary>
    /// Every <c>CommitDataFilesAsync</c> parameter, mapped to the staged member that expresses it. Each entry
    /// is checked to EXIST by reflection, so a rename on either side breaks this test rather than quietly
    /// leaving a false claim of parity behind.
    /// </summary>
    private static readonly Dictionary<string, StagedCounterpart> Mapped = new(StringComparer.Ordinal)
    {
        ["files"] = new(typeof(DeltaTransaction), nameof(DeltaTransaction.StageDataFilesAsync), "files"),
        ["identityValuesPreGenerated"] = new(
            typeof(DeltaTransaction), nameof(DeltaTransaction.StageDataFilesAsync),
            "identityValuesPreGenerated"),
        // Index-keyed on the committing side, path-keyed here — the key only ever has to identify a file
        // within the same call's list, and WrittenDataFile.RelativePath is what add.path becomes.
        ["deletedPositionsByFileIndex"] = new(
            typeof(DeltaTransaction), nameof(DeltaTransaction.StageDataFilesAsync), "bornDeleted"),
        // Arbitrary pre-built actions fused into the same commit.
        ["extraActions"] = new(typeof(DeltaTransaction), nameof(DeltaTransaction.StageActions), "actions"),
        // What commitInfo records. A PROPERTY since slice 4, not a per-call argument: Delta's operation
        // field is one string per commit, so it describes the transaction rather than any one staged thing.
        ["operation"] = new(typeof(DeltaTransaction), nameof(DeltaTransaction.Operation)),
        // The other commitInfo claim, and a property for exactly the same reason: whether the transaction
        // READ anything is one answer per commit, not one per staging call.
        ["isBlindAppend"] = new(typeof(DeltaTransaction), nameof(DeltaTransaction.IsBlindAppend)),
        // The caller's own commitInfo keys: one set per commit, so a property too.
        ["commitProperties"] = new(typeof(DeltaTransaction), nameof(DeltaTransaction.CommitProperties)),
        // First-committer-wins pinning. A transaction is pinned by construction — and, since slice 3, to a
        // version the host chooses rather than always to CurrentSnapshot, which is what makes the pinning
        // mean the same thing on both surfaces.
        ["expectedVersion"] = new(
            typeof(DeltaTable), nameof(DeltaTable.StartTransactionAsync), "baseVersion"),
        ["cancellationToken"] = new(
            typeof(DeltaTransaction), nameof(DeltaTransaction.StageDataFilesAsync), "cancellationToken"),
        // The host's assertion that it enforced the table's write-time expressions itself. Stageable
        // because it says something about the ROWS in this call's files, which a rebase carries
        // unchanged — unlike the overwrite family below, whose meaning depends on the base snapshot.
        ["constraintsEnforcedByCaller"] = new(
            typeof(DeltaTransaction), nameof(DeltaTransaction.StageDataFilesAsync),
            "constraintsEnforcedByCaller"),
        // Domains a fused schema change was validated against. Staged, they ride in on the change itself
        // (DeferredSchemaChange.ReadDomains), which StageSchemaChange declares read.
        ["readDomains"] = new(
            typeof(DeltaTransaction), nameof(DeltaTransaction.StageSchemaChange), "change"),
    };

    /// <summary>
    /// What genuinely cannot be staged, with the reason. Everything here is the overwrite/rewrite family: it
    /// removes files the transaction did not itself add, which is exactly what a rebase cannot re-derive — a
    /// removal computed against the base snapshot is not still correct against a newer one, and a rewrite's
    /// fresh add embeds the attempted version's row-id high-water mark. Use the auto-committing surface.
    /// </summary>
    private static readonly Dictionary<string, string> AllowListed = new(StringComparer.Ordinal)
    {
        ["mode"] = "Overwrite removes the whole active set — a rebase cannot re-derive it.",
        ["dynamicPartitionOverwrite"] = "Removes the active files of the touched partitions; same reason.",
        ["dataChange"] = "dataChange=false is the REWRITE family (compaction / clustering OPTIMIZE), which "
                         + "removes the files it replaces; a rewrite's add is not verbatim-rebase-safe.",
        ["clusteringProvider"] = "Stamped by a clustering OPTIMIZE, which is a rewrite; same reason.",
    };

    [Fact]
    public void EveryCommitDataFilesCapability_IsEitherStageableOrExplicitlyAllowListed()
    {
        var commit = typeof(DeltaTable).GetMethod(nameof(DeltaTable.CommitDataFilesAsync));
        Assert.NotNull(commit);

        var unexplained = commit!.GetParameters()
            .Select(p => p.Name!)
            .Where(name => !Mapped.ContainsKey(name) && !AllowListed.ContainsKey(name))
            .ToList();

        Assert.True(
            unexplained.Count == 0,
            "CommitDataFilesAsync gained capabilities with no staged counterpart and no recorded reason: "
            + string.Join(", ", unexplained)
            + ". Either add them to DeltaTransaction's staged surface, or allow-list them here with why a "
            + "rebase cannot carry them.");
    }

    [Fact]
    public void EveryClaimedStagedCounterpart_ActuallyExists()
    {
        foreach (var (capability, counterpart) in Mapped)
        {
            var member = counterpart.Declaring
                .GetMember(counterpart.Member, BindingFlags.Public | BindingFlags.Instance)
                .FirstOrDefault();
            Assert.True(
                member is not null,
                $"'{capability}' claims to be staged by {counterpart.Declaring.Name}.{counterpart.Member}, "
                + "which does not exist.");

            if (counterpart.Parameter is null)
                continue;

            var parameters = ((MethodInfo)member!).GetParameters().Select(p => p.Name).ToList();
            Assert.True(
                parameters.Contains(counterpart.Parameter),
                $"'{capability}' claims to be staged by {counterpart.Declaring.Name}."
                + $"{counterpart.Member}'s '{counterpart.Parameter}' parameter, which does not exist. "
                + $"It has: {string.Join(", ", parameters)}.");
        }
    }

    [Fact]
    public void TheAllowList_ExplainsOnlyRealCommitParameters()
    {
        // A stale allow-list entry is a claim that something cannot be staged when it may no longer exist —
        // as misleading as a missing one.
        var commitParams = typeof(DeltaTable).GetMethod(nameof(DeltaTable.CommitDataFilesAsync))!
            .GetParameters().Select(p => p.Name!).ToHashSet(StringComparer.Ordinal);

        foreach (string name in AllowListed.Keys.Concat(Mapped.Keys))
        {
            Assert.True(
                commitParams.Contains(name),
                $"'{name}' is recorded here but is no longer a CommitDataFilesAsync parameter — remove it.");
        }
    }

    // ── the two gaps, exercised end to end ──

    private static Apache.Arrow.Schema IdSchema { get; } = new Apache.Arrow.Schema.Builder()
        .Field(new Field("id", Int64Type.Default, false))
        .Build();

    private static RecordBatch Batch(long startId, int count)
    {
        var ids = new Int64Array.Builder();
        for (int i = 0; i < count; i++)
            ids.Append(startId + i);
        return new RecordBatch(IdSchema, [ids.Build()], count);
    }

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

    /// <summary>
    /// A row inserted and deleted inside one transaction never appears in any committed version — the add is
    /// born with an inline deletion vector rather than the commit carrying an insert the next one undoes.
    /// </summary>
    [Fact]
    public async Task BornDeleted_RowsNeverAppearInAnyCommittedVersion()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema, enableDeletionVectors: true);

        var files = await table.WriteDataFilesAsync([Batch(1, 5)]); // ids 1..5, positions 0..4
        var file = Assert.Single(files);

        var txn = table.StartTransaction();
        long live = await txn.StageDataFilesAsync(
            files,
            bornDeleted: RowSelection.ByPath(new Dictionary<string, IReadOnlyCollection<long>>
            {
                [file.RelativePath] = new long[] { 1, 3 },   // ids 2 and 4
            }));
        Assert.Equal(3, live);   // five rows staged, two born deleted
        long version = await txn.CommitAsync();

        Assert.Equal(new long[] { 1, 3, 5 }, await ReadIdsFreshAsync());

        // The add carries the vector inline, and its stats are no longer tight — the bounds were computed
        // over rows the vector now hides.
        await using var check = await DeltaTable.OpenAsync(Fs);
        var add = Assert.Single(check.CurrentSnapshot.ActiveFiles.Values);
        Assert.NotNull(add.DeletionVector);
        Assert.Equal(2, add.DeletionVector!.Cardinality);
        Assert.Contains("\"tightBounds\":false", add.GetStatsJson());

        // Nothing was ever visible and then removed: the rows are absent from the version that added them.
        var atCommit = new List<long>();
        await foreach (var batch in check.ReadAtVersionAsync(version))
        {
            var col = (Int64Array)batch.Column("id");
            for (int i = 0; i < batch.Length; i++)
                atCommit.Add(col.GetValue(i)!.Value);
        }
        atCommit.Sort();
        Assert.Equal(new long[] { 1, 3, 5 }, atCommit);
    }

    [Fact]
    public async Task BornDeleted_WithoutIt_TheSameStagingIsAPlainAppend()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema);

        var files = await table.WriteDataFilesAsync([Batch(1, 3)]);
        var txn = table.StartTransaction();
        Assert.Equal(3, await txn.StageDataFilesAsync(files));
        await txn.CommitAsync();

        Assert.Equal(new long[] { 1, 2, 3 }, await ReadIdsFreshAsync());
        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.All(check.CurrentSnapshot.ActiveFiles.Values, a => Assert.Null(a.DeletionVector));
    }

    [Fact]
    public async Task BornDeleted_NamingAFileNotBeingStaged_Throws()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema, enableDeletionVectors: true);
        var files = await table.WriteDataFilesAsync([Batch(1, 3)]);
        var txn = table.StartTransaction();

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => txn.StageDataFilesAsync(
            files,
            bornDeleted: RowSelection.ByPath(new Dictionary<string, IReadOnlyCollection<long>>
            {
                ["somewhere-else.parquet"] = new long[] { 0 },
            })).AsTask());
        Assert.Contains("somewhere-else.parquet", ex.Message);
    }

    [Fact]
    public async Task BornDeleted_PositionPastTheFilesRowCount_Throws()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema, enableDeletionVectors: true);
        var files = await table.WriteDataFilesAsync([Batch(1, 3)]);
        var file = Assert.Single(files);
        var txn = table.StartTransaction();

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => txn.StageDataFilesAsync(
            files,
            bornDeleted: RowSelection.ByPath(new Dictionary<string, IReadOnlyCollection<long>>
            {
                [file.RelativePath] = new long[] { 99 },
            })).AsTask());
        Assert.Contains("99", ex.Message);
        Assert.Contains("3 row", ex.Message);
    }

    /// <summary>Born-deleted rows become an inline deletion vector, which a table without vectors has not
    /// declared — refused on both surfaces rather than committed under a protocol that hides it (#524).</summary>
    [Fact]
    public async Task BornDeleted_OnATableWithoutDeletionVectors_Throws()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema);
        var files = await table.WriteDataFilesAsync([Batch(1, 3)]);
        var file = Assert.Single(files);
        var txn = table.StartTransaction();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => txn.StageDataFilesAsync(
            files,
            bornDeleted: RowSelection.ByPath(new Dictionary<string, IReadOnlyCollection<long>>
            {
                [file.RelativePath] = new long[] { 1 },
            })).AsTask());
        Assert.Contains("enableDeletionVectors", ex.Message);

        // An empty selection names no rows, so it needs no vector and stays a plain append.
        Assert.Equal(3, await txn.StageDataFilesAsync(
            files,
            bornDeleted: RowSelection.ByPath(new Dictionary<string, IReadOnlyCollection<long>>())));
        await txn.CommitAsync();
        Assert.Equal(new long[] { 1, 2, 3 }, await ReadIdsFreshAsync());
    }

    [Fact]
    public async Task CommitDataFiles_DeletedPositions_OnATableWithoutDeletionVectors_Throws()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema);
        var files = await table.WriteDataFilesAsync([Batch(1, 3)]);

        await Assert.ThrowsAsync<InvalidOperationException>(() => table.CommitDataFilesAsync(
            files,
            deletedPositionsByFileIndex: new Dictionary<int, IReadOnlyCollection<long>>
            {
                [0] = new long[] { 1 },
            }).AsTask());
        Assert.Equal(0, table.CurrentSnapshot.Version);
    }

    // ── the identity gap ──

    private static string IdentitySchemaString()
    {
        var idMeta = IdentityColumn.CreateMetadata(start: 1, step: 1, allowExplicitInsert: false);
        string idMetaJson = System.Text.Json.JsonSerializer.Serialize(idMeta);
        return $@"{{""type"":""struct"",""fields"":[{{""name"":""id"",""type"":""long"",""nullable"":true,""metadata"":{idMetaJson}}},{{""name"":""value"",""type"":""string"",""nullable"":true,""metadata"":{{}}}}]}}";
    }

    private async Task<DeltaTable> CreateIdentityTableAsync()
    {
        var log = new TransactionLog(Fs);
        await log.WriteCommitAsync(0, new List<DeltaAction>
        {
            new ProtocolAction
            {
                MinReaderVersion = 1,
                MinWriterVersion = 7,
                WriterFeatures = ["identityColumns"],
            },
            new MetadataAction
            {
                Id = "id-parity",
                Format = Format.Parquet,
                SchemaString = IdentitySchemaString(),
                PartitionColumns = [],
            },
        });
        return await DeltaTable.OpenAsync(Fs);
    }

    /// <summary>An INSERT-shaped batch: the identity column arrives as NULLs for the engine to fill.</summary>
    private static RecordBatch InsertBatch(params string[] values)
    {
        var ids = new Int64Array.Builder();
        var vals = new StringArray.Builder();
        foreach (var v in values)
        {
            ids.AppendNull();
            vals.Append(v);
        }
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, true))
            .Field(new Field("value", StringType.Default, true))
            .Build();
        return new RecordBatch(schema, [ids.Build(), vals.Build()], values.Length);
    }

    /// <summary>
    /// The gap that mattered most: without <c>identityValuesPreGenerated</c> an identity table's appends
    /// could not be staged AT ALL, so a host on such a table had no transaction to put anything else into
    /// either — it had to drop to CommitDataFilesAsync and hand-roll the commit loop. This is the staged
    /// twin of <c>IdentityTransactionSeamsTests.FusedIdentityCommit_OneMetadataAction_HwmPersists</c>.
    /// </summary>
    [Fact]
    public async Task IdentityTable_AppendsAreStageable_WhenTheValuesWerePreGenerated()
    {
        await using var table = await CreateIdentityTableAsync();
        Assert.False(table.SupportsExternalDataFileCommit); // identity columns: the committing writer's job

        // The host generates the identity values itself — the write-time per-row processing an outside
        // writer would have skipped — and chains them across two statements of one transaction.
        var gen1 = table.GenerateIdentityValues([InsertBatch("a", "b", "c")]);
        var gen2 = table.GenerateIdentityValues([InsertBatch("d", "e")], gen1.HighWaterMarks);
        var files1 = await table.WriteDataFilesAsync(gen1.Batches, identityValuesPreGenerated: true);
        var files2 = await table.WriteDataFilesAsync(gen2.Batches, identityValuesPreGenerated: true);

        var txn = table.StartTransaction();
        Assert.Equal(3, await txn.StageDataFilesAsync(files1, identityValuesPreGenerated: true));
        Assert.Equal(2, await txn.StageDataFilesAsync(files2, identityValuesPreGenerated: true));
        // The final marks ride along as a metaData action, so the fused commit persists them.
        txn.StageActions([table.BuildIdentityMetadataAction(gen2.HighWaterMarks)]);
        await txn.CommitAsync();

        Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, await ReadIdsFreshAsync());

        // And the persisted high-water mark drives the NEXT (committing) write, so nothing double-issues.
        await using var check = await DeltaTable.OpenAsync(Fs);
        // The committing write leaves the identity column out: carrying it, even all NULL, is refused (#595).
        var valueOnly = new Apache.Arrow.Schema.Builder().Field(new Field("value", StringType.Default, true)).Build();
        await check.WriteAsync([new RecordBatch(valueOnly, [new StringArray.Builder().Append("f").Build()], 1)]);
        Assert.Equal(new long[] { 1, 2, 3, 4, 5, 6 }, await ReadIdsFreshAsync());
    }

    /// <summary>
    /// A streamed append's pre-generated identity values (#1234 review): the writer advances the marks past the values
    /// it wrote and stages them, so the next write continues from them, and an append later on the same transaction does
    /// too. The caller hands over no marks, so it cannot hand over too few.
    /// </summary>
    [Fact]
    public async Task IdentityTable_StreamedAppend_StagesTheMarks()
    {
        await using var table = await CreateIdentityTableAsync();

        var gen1 = table.GenerateIdentityValues([InsertBatch("a", "b")]);
        var gen2 = table.GenerateIdentityValues([InsertBatch("c")], gen1.HighWaterMarks);
        var txn = table.StartTransaction();
        await using (var writer = txn.OpenDataFileWriter(identityValuesPreGenerated: true))
        {
            // Out of order: the mark is the furthest value written, not the last.
            await writer.AddAsync(gen2.Batches[0]);
            await writer.AddAsync(gen1.Batches[0]);
            await writer.CompleteAsync();
        }
        // Continues from the streamed marks, in the same commit.
        var valueOnly = new Apache.Arrow.Schema.Builder().Field(new Field("value", StringType.Default, true)).Build();
        await txn.WriteAsync([new RecordBatch(valueOnly, [new StringArray.Builder().Append("d").Build()], 1)]);
        await txn.CommitAsync();
        Assert.Equal(new long[] { 1, 2, 3, 4 }, await ReadIdsFreshAsync());

        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(4, IdentityColumn.GetConfig(check.CurrentSnapshot.Schema.Fields[0])!.HighWaterMark);
        await check.WriteAsync([new RecordBatch(valueOnly, [new StringArray.Builder().Append("e").Build()], 1)]);
        Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, await ReadIdsFreshAsync());
    }

    /// <summary>
    /// After an identity append staged on the same transaction, a streamed append starts from that append's marks, not
    /// the committed ones (#1234 review): values it writes below them must not take the mark back, or a later write
    /// reissues the staged append's ids.
    /// </summary>
    [Fact]
    public async Task IdentityTable_StreamedAppend_AfterAStagedAppend_KeepsItsMarks()
    {
        await using var table = await CreateIdentityTableAsync();
        var valueOnly = new Apache.Arrow.Schema.Builder().Field(new Field("value", StringType.Default, true)).Build();
        var three = new StringArray.Builder().Append("a").Append("b").Append("c").Build();

        await using (var txn = table.StartTransaction())
        {
            await txn.WriteAsync([new RecordBatch(valueOnly, [three], 3)]); // ids 1-3, mark 3 pending
            // Generated against the committed marks, so below the pending one.
            var low = table.GenerateIdentityValues([InsertBatch("d")]);
            await using (var writer = txn.OpenDataFileWriter(identityValuesPreGenerated: true))
            {
                await writer.AddAsync(low.Batches[0]);
                await writer.CompleteAsync();
            }
            await txn.CommitAsync();
        }

        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(3, IdentityColumn.GetConfig(check.CurrentSnapshot.Schema.Fields[0])!.HighWaterMark);
    }

    /// <summary>
    /// On a column-mapped table a batch may carry the identity column under its physical name, as every other check
    /// accepts (#1234 review): its values still advance the mark.
    /// </summary>
    [Fact]
    public async Task IdentityTable_StreamedAppend_ColumnUnderItsPhysicalName_AdvancesTheMark()
    {
        await using var table = await CreateMappedIdentityTableAsync();

        var generated = table.GenerateIdentityValues([InsertBatch("a", "b", "c")]).Batches[0];
        int idIndex = generated.Schema.GetFieldIndex("id");
        var physical = new Apache.Arrow.Schema.Builder();
        for (int i = 0; i < generated.ColumnCount; i++)
        {
            var field = generated.Schema.FieldsList[i];
            physical.Field(i == idIndex ? new Field("col-id", field.DataType, field.IsNullable) : field);
        }
        var batch = new RecordBatch(
            physical.Build(), Enumerable.Range(0, generated.ColumnCount).Select(generated.Column), generated.Length);

        await using (var txn = table.StartTransaction())
        {
            await using (var writer = txn.OpenDataFileWriter(identityValuesPreGenerated: true))
            {
                await writer.AddAsync(batch);
                await writer.CompleteAsync();
            }
            await txn.CommitAsync();
        }

        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(3, IdentityColumn.GetConfig(check.CurrentSnapshot.Schema.Fields[0])!.HighWaterMark);
        Assert.Equal(new long[] { 1, 2, 3 }, await ReadIdsFreshAsync());
    }

    /// <summary>A streamed identity append alone commits its marks too.</summary>
    [Fact]
    public async Task IdentityTable_StreamedAppend_Alone_PersistsTheMarks()
    {
        await using var table = await CreateIdentityTableAsync();
        var gen = table.GenerateIdentityValues([InsertBatch("a", "b", "c")]);

        await using (var txn = table.StartTransaction())
        {
            await using (var writer = txn.OpenDataFileWriter(identityValuesPreGenerated: true))
            {
                await writer.AddAsync(gen.Batches[0]);
                await writer.CompleteAsync();
            }
            await txn.CommitAsync();
        }

        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(3, IdentityColumn.GetConfig(check.CurrentSnapshot.Schema.Fields[0])!.HighWaterMark);
    }

    /// <summary>The identity table, column-mapped by name: id is stored as col-id, value as col-value.</summary>
    private async Task<DeltaTable> CreateMappedIdentityTableAsync()
    {
        string identity = System.Text.Json.JsonSerializer.Serialize(
            IdentityColumn.CreateMetadata(start: 1, step: 1, allowExplicitInsert: false));
        string idMeta = identity.TrimEnd('}') + @",""delta.columnMapping.id"":1,""delta.columnMapping.physicalName"":""col-id""}";
        string schema = $@"{{""type"":""struct"",""fields"":[{{""name"":""id"",""type"":""long"",""nullable"":true,""metadata"":{idMeta}}},{{""name"":""value"",""type"":""string"",""nullable"":true,""metadata"":{{""delta.columnMapping.id"":2,""delta.columnMapping.physicalName"":""col-value""}}}}]}}";
        await new TransactionLog(Fs).WriteCommitAsync(0, new List<DeltaAction>
        {
            new ProtocolAction
            {
                MinReaderVersion = 2, MinWriterVersion = 7, WriterFeatures = ["columnMapping", "identityColumns"],
            },
            new MetadataAction
            {
                Id = "id-mapped", Format = Format.Parquet, SchemaString = schema, PartitionColumns = [],
                Configuration = new Dictionary<string, string>
                {
                    ["delta.columnMapping.mode"] = "name",
                    ["delta.columnMapping.maxColumnId"] = "2",
                },
            },
        });
        return await DeltaTable.OpenAsync(Fs);
    }

    // ── a staged schema change beside an identity append (#1235) ──

    private static RecordBatch ValueOnly(params string[] values)
    {
        var vals = new StringArray.Builder();
        foreach (var v in values)
            vals.Append(v);
        var schema = new Apache.Arrow.Schema.Builder().Field(new Field("value", StringType.Default, true)).Build();
        return new RecordBatch(schema, [vals.Build()], values.Length);
    }

    private async Task<(string[] Columns, long? Mark)> CommittedAsync(string identityColumn = "id")
    {
        await using var check = await DeltaTable.OpenAsync(Fs);
        var fields = check.CurrentSnapshot.Schema.Fields;
        return (fields.Select(f => f.Name).ToArray(),
            IdentityColumn.GetConfig(fields.Single(f => f.Name == identityColumn))!.HighWaterMark);
    }

    /// <summary>
    /// An identity append staged after a schema change carries the change in the metaData it stages for its marks
    /// (#1235): built from the base schema, it replaced the ALTER and the commit dropped it silently.
    /// </summary>
    [Fact]
    public async Task IdentityTable_SchemaChangeThenWrite_KeepsTheChange()
    {
        await using var table = await CreateIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            await txn.WriteAsync([ValueOnly("a")]);
            await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(1, mark);
    }

    /// <summary>An append staged after a schema change is written under it, so it may carry the column just added
    /// (#1235).</summary>
    [Fact]
    public async Task IdentityTable_SchemaChangeThenWrite_AcceptsTheNewColumn()
    {
        await using var table = await CreateIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            var schema = new Apache.Arrow.Schema.Builder()
                .Field(new Field("value", StringType.Default, true))
                .Field(new Field("extra", Int32Type.Default, true))
                .Build();
            await txn.WriteAsync([new RecordBatch(schema,
                [new StringArray.Builder().Append("a").Build(), new Int32Array.Builder().Append(7).Build()], 1)]);
            await txn.CommitAsync();
        }

        Assert.Equal(["id", "value", "extra"], (await CommittedAsync()).Columns);
        await using var reader = await DeltaTable.OpenAsync(Fs);
        await foreach (var batch in reader.ReadAllAsync())
            Assert.Equal(7, ((Int32Array)batch.Column("extra")).GetValue(0));
    }

    /// <summary>The same for a streamed identity append (#1235).</summary>
    [Fact]
    public async Task IdentityTable_SchemaChangeThenStreamedAppend_KeepsTheChange()
    {
        await using var table = await CreateIdentityTableAsync();
        var gen = table.GenerateIdentityValues([InsertBatch("a", "b")]);
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            await using (var writer = txn.OpenDataFileWriter(identityValuesPreGenerated: true))
            {
                await writer.AddAsync(gen.Batches[0]);
                await writer.CompleteAsync();
            }
            await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(2, mark);
        Assert.Equal(new long[] { 1, 2 }, await ReadIdsFreshAsync());
    }

    /// <summary>The same for a MERGE that inserts identity rows (#1235).</summary>
    [Fact]
    public async Task IdentityTable_SchemaChangeThenMergeInsert_KeepsTheChange()
    {
        await using var table = await CreateIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            await txn.MergeAsync([ValueOnly("a", "b")], new MergeOptions
            {
                Keys = ["value"], WhenNotMatched = [MergeAction.InsertColumns("value")],
            });
            await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(2, mark);
    }

    /// <summary>
    /// The reverse order (#1235): a schema change staged after an identity append was computed from the committed
    /// marks, so it takes on the pending ones, or the commit would take the marks back and a later write reissue ids.
    /// </summary>
    [Fact]
    public async Task IdentityTable_WriteThenSchemaChange_KeepsTheMarks()
    {
        await using var table = await CreateIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            await txn.WriteAsync([ValueOnly("a", "b", "c")]);
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            await txn.WriteAsync([ValueOnly("d")]);
            await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(4, mark);
        Assert.Equal(new long[] { 1, 2, 3, 4 }, await ReadIdsFreshAsync());
    }

    /// <summary>A rename of the identity column after an append keeps the column's pending mark (#1235).</summary>
    [Fact]
    public async Task IdentityTable_WriteThenRenameIdentityColumn_KeepsTheMark()
    {
        await using var table = await CreateMappedIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            await txn.WriteAsync([ValueOnly("a", "b", "c")]);
            txn.StageSchemaChange(table.ComputeRenameColumn("id", "key"));
            await txn.WriteAsync([ValueOnly("d")]);
            await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync("key");
        Assert.Equal(["key", "value"], columns);
        Assert.Equal(4, mark);
    }

    /// <summary>The change StageSchemaChange returns is the one staged: after an identity append, its metaData and
    /// schema carry the mark the append left pending, not the committed one (#1246 review).</summary>
    [Fact]
    public async Task IdentityTable_WriteThenSchemaChange_ReturnsThePendingMark()
    {
        await using var table = await CreateMappedIdentityTableAsync();
        await using var txn = table.StartTransaction();
        await txn.WriteAsync([ValueOnly("a", "b", "c")]);
        var staged = txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));

        var id = staged.NewSchema.Fields.Single(f => f.Name == "id");
        Assert.Equal(3, IdentityColumn.GetConfig(id)!.HighWaterMark);
        Assert.Contains(staged.Metadata, staged.Actions);
        Assert.Equal(staged.Metadata.SchemaString, DeltaSchemaSerializer.Serialize(staged.NewSchema));
    }

    /// <summary>
    /// A streamed append opened after a staged drop of the only identity column is checked against the schema it was
    /// opened on when its files are staged too (#1236 review): it needs no pre-generated values, so completing it must
    /// not refuse it for the column the change dropped.
    /// </summary>
    [Fact]
    public async Task IdentityTable_DropIdentityColumnThenStreamedAppend_Completes()
    {
        await using var table = await CreateMappedIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeDropColumn("id"));
            await using (var writer = txn.OpenDataFileWriter())
            {
                await writer.AddAsync(ValueOnly("a", "b"));
                await writer.CompleteAsync();
            }
            await txn.CommitAsync();
        }

        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(["value"], check.CurrentSnapshot.Schema.Fields.Select(f => f.Name).ToArray());
        long rows = 0;
        await foreach (var batch in check.ReadAllAsync())
            rows += batch.Length;
        Assert.Equal(2, rows);
    }

    /// <summary>
    /// A MERGE runs against the transaction's pending snapshot, so that is the one its writability gate checks (#1236
    /// review): a staged protocol declaring a writer feature this library cannot honour refuses it, as it refuses an
    /// append, before any file is written.
    /// </summary>
    [Fact]
    public async Task StagedUnsupportedWriterFeature_RefusesMergeAndWrite()
    {
        await using var table = await CreateIdentityTableAsync();
        var protocol = table.CurrentSnapshot.Protocol;
        await using var txn = table.StartTransaction();
        txn.StageActions([protocol with { WriterFeatures = [.. protocol.WriterFeatures!, "madeUpWriterFeature"] }]);

        var merge = await Assert.ThrowsAnyAsync<Exception>(() => txn.MergeAsync([ValueOnly("a")], new MergeOptions
        {
            Keys = ["value"], WhenNotMatched = [MergeAction.InsertColumns("value")],
        }).AsTask());
        var write = await Assert.ThrowsAnyAsync<Exception>(() => txn.WriteAsync([ValueOnly("a")]).AsTask());
        Assert.Equal(write.GetType(), merge.GetType());
        Assert.Contains("madeUpWriterFeature", merge.Message);
    }

    /// <summary>
    /// Two staged schema changes that each carry a protocol commit one (#1236 review): a version may carry at most one
    /// <c>protocol</c> action, and the writes after them were checked against the later one, so that is the one
    /// committed, as the later <c>metaData</c> is.
    /// </summary>
    [Fact]
    public async Task TwoStagedProtocols_CommitOne()
    {
        await using var table = await CreateIdentityTableAsync();
        var protocol = table.CurrentSnapshot.Protocol;
        var first = protocol with { WriterFeatures = [.. protocol.WriterFeatures!, "appendOnly"] };
        var second = first with { WriterFeatures = [.. first.WriterFeatures!, "checkConstraints"] };
        long version;
        await using (var txn = table.StartTransaction())
        {
            txn.StageActions([first]);
            txn.StageActions([second]);
            version = await txn.CommitAsync();
        }

        string commit = Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json");
        Assert.Single(File.ReadAllLines(commit), line => line.Contains("\"protocol\""));
        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Contains("checkConstraints", check.CurrentSnapshot.Protocol.WriterFeatures!);
    }

    /// <summary>The commit file of <paramref name="version"/>'s lines that carry <paramref name="action"/>.</summary>
    private int CommitLinesWith(long version, string action) =>
        File.ReadAllLines(Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json"))
            .Count(line => line.Contains($"\"{action}\""));

    /// <summary>
    /// A metaData staged through StageActions is taken in as a schema change's is (#1235): an identity append staged
    /// after it builds on it, so the commit carries one metaData with both the change and the marks.
    /// </summary>
    [Fact]
    public async Task IdentityTable_StageActionsMetadataThenWrite_KeepsTheChange()
    {
        await using var table = await CreateIdentityTableAsync();
        long version;
        await using (var txn = table.StartTransaction())
        {
            txn.StageActions(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)).Actions);
            await txn.WriteAsync([ValueOnly("a", "b")]);
            version = await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(2, mark);
        Assert.Equal(1, CommitLinesWith(version, "metaData"));
    }

    /// <summary>
    /// The reverse order: a metaData staged through StageActions after an identity append was computed from the
    /// committed marks, so it takes on the pending ones rather than taking them back (#1235). This is the one way
    /// StageActions does not commit what it is given verbatim.
    /// </summary>
    [Fact]
    public async Task IdentityTable_WriteThenStageActionsMetadata_KeepsTheMarks()
    {
        await using var table = await CreateIdentityTableAsync();
        long version;
        await using (var txn = table.StartTransaction())
        {
            await txn.WriteAsync([ValueOnly("a", "b", "c")]);
            txn.StageActions(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)).Actions);
            await txn.WriteAsync([ValueOnly("d")]);
            version = await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(4, mark);
        Assert.Equal(new long[] { 1, 2, 3, 4 }, await ReadIdsFreshAsync());
        Assert.Equal(1, CommitLinesWith(version, "metaData"));
    }

    // ── replaceWhere and host-written files after a staged schema change (#1238) ──

    private static EngineeredWood.Expressions.Predicate Where(string sql) =>
        EngineeredWood.Expressions.Sql.SparkSqlParser.ParsePredicate(sql);

    private static RecordBatch IdExtra(long id, int extra)
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("extra", Int32Type.Default, true))
            .Build();
        return new RecordBatch(schema,
            [new Int64Array.Builder().Append(id).Build(), new Int32Array.Builder().Append(extra).Build()], 1);
    }

    /// <summary>Every committed row as <c>id:extra</c>, sorted, with a missing or null <c>extra</c> as <c>null</c>.</summary>
    private async Task<string[]> IdExtraRowsAsync()
    {
        await using var reader = await DeltaTable.OpenAsync(Fs);
        var rows = new List<string>();
        await foreach (var batch in reader.ReadAllAsync())
        {
            var ids = (Int64Array)batch.Column("id");
            var extra = batch.Schema.GetFieldIndex("extra") >= 0 ? (Int32Array)batch.Column("extra") : null;
            for (int i = 0; i < batch.Length; i++)
                rows.Add($"{ids.GetValue(i)}:{extra?.GetValue(i)?.ToString() ?? "null"}");
        }
        rows.Sort(StringComparer.Ordinal);
        return rows.ToArray();
    }

    /// <summary>
    /// A replaceWhere staged after a schema change writes its rows under the change, as WriteAsync does, so they may
    /// fill the column it adds (#1238). The delete still selects the committed rows.
    /// </summary>
    [Fact]
    public async Task SchemaChangeThenReplaceWhere_FillsTheNewColumn()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema);
        await table.WriteAsync([Batch(1, 2)]);
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            var (deleted, written) = await txn.OverwriteWhereAsync([IdExtra(1, 7)], Where("id = 1"));
            Assert.Equal((1, 1), (deleted, written));
            await txn.CommitAsync();
        }

        Assert.Equal(["1:7", "2:null"], await IdExtraRowsAsync());
    }

    /// <summary>The same under column mapping, where the new column is written by the physical name the change gave
    /// it (#1238).</summary>
    [Fact]
    public async Task SchemaChangeThenReplaceWhere_ColumnMapped_FillsTheNewColumn()
    {
        await using var table = await DeltaTable.CreateAsync(
            Fs, IdSchema, configuration: new Dictionary<string, string> { ["delta.columnMapping.mode"] = "name" });
        await table.WriteAsync([Batch(1, 2)]);
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            await txn.OverwriteWhereAsync([IdExtra(2, 9)], Where("id = 2"));
            await txn.CommitAsync();
        }

        Assert.Equal(["1:null", "2:9"], await IdExtraRowsAsync());
    }

    /// <summary>
    /// The window selects committed rows under the committed schema, so a predicate naming a column the staged change
    /// adds is refused before anything is written, rather than matching every committed row as NULL (#1238).
    /// </summary>
    [Fact]
    public async Task SchemaChangeThenReplaceWhere_OnTheNewColumn_IsRefused()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema);
        await table.WriteAsync([Batch(1, 2)]);
        await using var txn = table.StartTransaction();
        txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
        var ex = await Assert.ThrowsAsync<DeltaFormatException>(
            () => txn.OverwriteWhereAsync([IdExtra(1, 7)], Where("extra = 7")).AsTask());
        Assert.Contains("'extra'", ex.Message);
        Assert.Empty(Directory.EnumerateFiles(_tempDir, "*.parquet").Skip(1));
    }

    /// <summary>
    /// An identity replaceWhere staged after a schema change runs against it, so the metaData its marks need carries
    /// the change rather than dropping it; #1236 refused it instead (#1238).
    /// </summary>
    [Fact]
    public async Task IdentityTable_SchemaChangeThenReplaceWhere_KeepsTheChange()
    {
        await using var table = await CreateIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("extra", Int32Type.Default, true)));
            await txn.OverwriteWhereAsync([ValueOnly("a")], Where("value = 'a'"));
            await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(1, mark);
    }

    /// <summary>The same after a mergeSchema write: the replaceWhere's metaData carries the merged column and both
    /// appends' marks (#1238).</summary>
    [Fact]
    public async Task IdentityTable_MergeSchemaWriteThenReplaceWhere_KeepsTheMerge()
    {
        await using var table = await CreateIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            var schema = new Apache.Arrow.Schema.Builder()
                .Field(new Field("value", StringType.Default, true))
                .Field(new Field("extra", Int32Type.Default, true))
                .Build();
            await txn.WriteAsync([new RecordBatch(schema,
                [new StringArray.Builder().Append("a").Build(), new Int32Array.Builder().Append(7).Build()], 1)],
                mergeSchema: true);
            await txn.OverwriteWhereAsync([ValueOnly("b")], Where("value = 'b'"));
            await txn.CommitAsync();
        }

        var (columns, mark) = await CommittedAsync();
        Assert.Equal(["id", "value", "extra"], columns);
        Assert.Equal(2, mark);
    }

    /// <summary>
    /// Host-written files fill a column a staged change adds when the host writes them under the change's schema
    /// (<c>schemaOverride</c>), and both staging calls take them (#1238).
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SchemaChangeThenHostWrittenFiles_FillTheNewColumn(bool async)
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema);
        await table.WriteAsync([Batch(1, 1)]);
        await using (var txn = table.StartTransaction())
        {
            var change = table.ComputeAddColumn(new Field("extra", Int32Type.Default, true));
            txn.StageSchemaChange(change);
            var files = await table.WriteDataFilesAsync([IdExtra(2, 7)], schemaOverride: change.NewSchema);
            if (async)
                await txn.StageDataFilesAsync(files);
            else
                txn.StageDataFiles(files);
            await txn.CommitAsync();
        }

        Assert.Equal(["1:null", "2:7"], await IdExtraRowsAsync());
    }

    /// <summary>
    /// On a column-mapped table, a staged drop and re-add gives a column a new id and physical name under the same
    /// name. A window naming it would select committed rows by the old column and check the new rows by the new one,
    /// so it is refused before anything is written (#1245 review).
    /// </summary>
    [Fact]
    public async Task ColumnMapped_DropAndReAddThenReplaceWhereOnIt_IsRefused()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("extra", Int32Type.Default, true))
            .Build();
        await using var table = await DeltaTable.CreateAsync(
            Fs, schema, configuration: new Dictionary<string, string> { ["delta.columnMapping.mode"] = "name" });
        await table.WriteAsync([IdExtra(1, 7)]);
        int filesBefore = Directory.EnumerateFiles(_tempDir, "*.parquet").Count();

        await using var txn = table.StartTransaction();
        var drop = table.ComputeDropColumn("extra");
        txn.StageSchemaChange(drop);
        txn.StageSchemaChange(table.ComputeAddColumn(
            new Field("extra", Int32Type.Default, true), baseMetadata: drop.Metadata));
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => txn.OverwriteWhereAsync([IdExtra(2, 7)], Where("extra = 7")).AsTask());
        Assert.Contains("'extra'", ex.Message);
        Assert.Equal(filesBefore, Directory.EnumerateFiles(_tempDir, "*.parquet").Count());

        // A window on a column the change left alone is still one window.
        await txn.OverwriteWhereAsync([IdExtra(1, 8)], Where("id = 1"));
    }

    /// <summary>
    /// A staged protocol that adds row tracking makes the replaceWhere's write reserve row ids, while its copy-on-write
    /// delete, computed against the untracked committed snapshot, reports 0. The next append must still start past the
    /// write's ids, not reuse them (#1245 review).
    /// </summary>
    [Fact]
    public async Task StagedRowTracking_ReplaceWhereThenWrite_DoesNotReuseRowIds()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema);
        await table.WriteAsync([Batch(1, 2)]);   // one file: a delete of id 1 rewrites it, keeping id 2
        var baseProtocol = table.CurrentSnapshot.Protocol;

        long version;
        await using (var txn = table.StartTransaction())
        {
            txn.StageActions([new ProtocolAction
            {
                MinReaderVersion = baseProtocol.MinReaderVersion,
                MinWriterVersion = 7,
                WriterFeatures = ["appendOnly", "invariants", "domainMetadata", "rowTracking"],
            }]);
            await txn.OverwriteWhereAsync([Batch(1, 1)], Where("id = 1"));
            await txn.WriteAsync([Batch(20, 1)]);
            version = await txn.CommitAsync();
        }

        // Each add's reserved range [baseRowId, baseRowId + numRecords) must not overlap another's.
        string commit = Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json");
        var ranges = new List<(long Start, long End)>();
        foreach (string line in File.ReadAllLines(commit))
        {
            using var doc = System.Text.Json.JsonDocument.Parse(line);
            if (!doc.RootElement.TryGetProperty("add", out var add)
                || !add.TryGetProperty("baseRowId", out var baseRowId)
                || baseRowId.ValueKind == System.Text.Json.JsonValueKind.Null)
            {
                continue;
            }
            using var stats = System.Text.Json.JsonDocument.Parse(add.GetProperty("stats").GetString()!);
            long start = baseRowId.GetInt64();
            ranges.Add((start, start + stats.RootElement.GetProperty("numRecords").GetInt64()));
        }
        Assert.True(ranges.Count >= 2, $"expected at least the two appends to reserve ids: {File.ReadAllText(commit)}");
        ranges.Sort();
        for (int i = 1; i < ranges.Count; i++)
            Assert.True(ranges[i].Start >= ranges[i - 1].End, $"row-id ranges overlap: {string.Join(", ", ranges)}");
    }

    /// <summary>
    /// A staged rename of a partition column is in the schema a host writes under but not yet in the committed metadata,
    /// so the writer finds the partition column by its physical name and splits on the new name. Before, it looked for
    /// the old name and refused the batch (#1245 review).
    /// </summary>
    [Fact]
    public async Task SchemaChangeRenamingPartition_ThenHostWrittenFiles_ArePartitioned()
    {
        static RecordBatch Rows(string partitionName, long id, string part)
        {
            var schema = new Apache.Arrow.Schema.Builder()
                .Field(new Field("id", Int64Type.Default, false))
                .Field(new Field(partitionName, StringType.Default, true))
                .Build();
            return new RecordBatch(schema,
                [new Int64Array.Builder().Append(id).Build(), new StringArray.Builder().Append(part).Build()], 1);
        }

        await using var table = await DeltaTable.CreateAsync(
            Fs, Rows("p", 0, "x").Schema, partitionColumns: ["p"],
            configuration: new Dictionary<string, string> { ["delta.columnMapping.mode"] = "name" });
        await table.WriteAsync([Rows("p", 1, "a")]);
        await using (var txn = table.StartTransaction())
        {
            var change = table.ComputeRenameColumn("p", "q");
            txn.StageSchemaChange(change);
            var files = await table.WriteDataFilesAsync([Rows("q", 2, "b")], schemaOverride: change.NewSchema);
            Assert.Equal("b", Assert.Single(Assert.Single(files).PartitionValues!).Value);
            txn.StageDataFiles(files);
            await txn.CommitAsync();
        }

        await using var reader = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(["q"], reader.CurrentSnapshot.Metadata.PartitionColumns);
        var rows = new List<string>();
        await foreach (var batch in reader.ReadAllAsync())
        {
            for (int i = 0; i < batch.Length; i++)
                rows.Add($"{((Int64Array)batch.Column("id")).GetValue(i)}:{((StringArray)batch.Column("q")).GetString(i)}");
        }
        rows.Sort(StringComparer.Ordinal);
        Assert.Equal(["1:a", "2:b"], rows);
    }

    /// <summary>
    /// Host-written files are staged under the transaction's pending schema: once a staged change drops the identity
    /// column, they need no pre-generated identity values; the committed schema still declared it (#1238).
    /// </summary>
    [Fact]
    public async Task SchemaChangeDroppingIdentity_ThenHostWrittenFiles_AreStaged()
    {
        await using var table = await CreateMappedIdentityTableAsync();
        await using (var txn = table.StartTransaction())
        {
            var change = table.ComputeDropColumn("id");
            txn.StageSchemaChange(change);
            // The table-level writer still sees the committed identity column, so it needs the flag; the staging does not.
            var files = await table.WriteDataFilesAsync(
                [ValueOnly("a")], schemaOverride: change.NewSchema, identityValuesPreGenerated: true);
            txn.StageDataFiles(files);
            await txn.CommitAsync();
        }

        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Equal(["value"], check.CurrentSnapshot.Schema.Fields.Select(f => f.Name).ToArray());
        long rows = 0;
        await foreach (var batch in check.ReadAllAsync())
            rows += batch.Length;
        Assert.Equal(1, rows);
    }

    [Fact]
    public async Task IdentityTable_WithoutThePreGeneratedFlag_IsStillRefused()
    {
        await using var table = await CreateIdentityTableAsync();
        Assert.False(table.SupportsExternalDataFileCommit);

        var txn = table.StartTransaction();
        var stub = new[] { new WrittenDataFile("x.parquet", 1, 1, null, null) };

        // Both the sync and the async form refuse: the flag is an assertion the caller did the work, not a
        // way to skip it.
        await Assert.ThrowsAsync<NotSupportedException>(() => txn.StageDataFilesAsync(stub).AsTask());
        Assert.Throws<NotSupportedException>(() => txn.StageDataFiles(stub));
    }

    /// <summary>Both new arguments compose with the rest of a transaction — the point of staging at all is
    /// that everything lands in ONE version.</summary>
    [Fact]
    public async Task StagedDataFiles_FuseWithOtherStagedWorkIntoOneVersion()
    {
        await using var table = await DeltaTable.CreateAsync(Fs, IdSchema, enableDeletionVectors: true);
        await table.WriteAsync([Batch(100, 3)]);            // 100,101,102
        long before = table.CurrentSnapshot.Version;

        var files = await table.WriteDataFilesAsync([Batch(1, 4)]);   // 1..4
        var file = Assert.Single(files);

        var txn = table.StartTransaction();
        await txn.StageDataFilesAsync(
            files,
            bornDeleted: RowSelection.ByPath(new Dictionary<string, IReadOnlyCollection<long>>
            {
                [file.RelativePath] = new long[] { 0 },     // id 1, born deleted
            }));
        await txn.DeleteAsync(Expressions.Expressions.Equal("id", 101L));
        long version = await txn.CommitAsync();

        Assert.Equal(before + 1, version);                  // ONE version, not two
        Assert.Equal(new long[] { 2, 3, 4, 100, 102 }, await ReadIdsFreshAsync());
    }
}
