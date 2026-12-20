// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Schema;
using EngineeredWood.IO.Local;
using DeltaStructType = EngineeredWood.DeltaLake.Schema.StructType;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// Two schema changes staged on one transaction both land (#1237). The commit carries one <c>metaData</c>, so a change
/// computed against the committed table is computed again on the schema the transaction has pending, rather than
/// replacing the change staged before it.
/// </summary>
public class ChainedSchemaChangeTests : IDisposable
{
    private readonly string _tempDir;

    public ChainedSchemaChangeTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"delta_chained_{Guid.NewGuid():N}");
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

    private async Task<DeltaTable> CreateAsync(bool mapped, params Field[] extra)
    {
        var builder = new Apache.Arrow.Schema.Builder().Field(new Field("id", Int64Type.Default, false));
        foreach (var field in extra)
            builder.Field(field);
        return await DeltaTable.CreateAsync(
            Fs, builder.Build(),
            configuration: mapped ? new Dictionary<string, string> { [ColumnMapping.ModeKey] = "name" } : null);
    }

    private async Task<DeltaStructType> CommittedSchemaAsync()
    {
        await using var check = await DeltaTable.OpenAsync(Fs);
        return check.CurrentSnapshot.Schema;
    }

    private int CommitLinesWith(long version, string action) =>
        File.ReadAllLines(Path.Combine(_tempDir, "_delta_log", $"{version:D20}.json"))
            .Count(line => line.Contains($"\"{action}\""));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TwoAddsFromTheCommittedTable_BothLand(bool mapped)
    {
        await using var table = await CreateAsync(mapped);
        long version;
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("a", Int32Type.Default, true)));
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("b", Int32Type.Default, true)));
            version = await txn.CommitAsync();
        }

        Assert.Equal(1, CommitLinesWith(version, "metaData"));
        var schema = await CommittedSchemaAsync();
        Assert.Equal(["id", "a", "b"], schema.Fields.Select(f => f.Name));
        if (mapped)
        {
            // Computed again on the pending schema, `b` takes the next id rather than the one `a` holds.
            var ids = schema.Fields.Select(ColumnMapping.GetFieldId).ToList();
            Assert.Equal(ids.Count, ids.Distinct().Count());
            var physical = schema.Fields.Select(f => ColumnMapping.GetPhysicalName(f, ColumnMappingMode.Name)).ToList();
            Assert.Equal(physical.Count, physical.Distinct().Count());
        }
    }

    /// <summary>The change <see cref="DeltaTransaction.StageSchemaChange"/> returns is the one staged: its schema is
    /// the one to write data files with, since under column mapping the recomputed column has a new physical
    /// name.</summary>
    [Fact]
    public async Task ColumnMapped_ReturnedChangeWritesTheColumn()
    {
        await using var table = await CreateAsync(mapped: true);
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("a", Int32Type.Default, true)));
            var computed = table.ComputeAddColumn(new Field("b", Int32Type.Default, true));
            var staged = txn.StageSchemaChange(computed);
            Assert.NotEqual(computed.Metadata, staged.Metadata);
            Assert.Equal(["id", "a", "b"], staged.NewSchema.Fields.Select(f => f.Name));

            var schema = new Apache.Arrow.Schema.Builder()
                .Field(new Field("id", Int64Type.Default, false))
                .Field(new Field("b", Int32Type.Default, true))
                .Build();
            var batch = new RecordBatch(
                schema,
                [new Int64Array.Builder().Append(1).Build(), new Int32Array.Builder().Append(7).Build()],
                1);
            var files = await table.WriteDataFilesAsync([batch], schemaOverride: staged.NewSchema);
            txn.StageDataFiles(files);
            await txn.CommitAsync();
        }

        await using var check = await DeltaTable.OpenAsync(Fs);
        var rows = new List<string>();
        await foreach (var read in check.ReadAllAsync())
        {
            var id = (Int64Array)read.Column("id");
            var a = (Int32Array)read.Column("a");
            var b = (Int32Array)read.Column("b");
            for (int i = 0; i < read.Length; i++)
                rows.Add($"{id.GetValue(i)}:{a.GetValue(i)?.ToString() ?? "null"}:{b.GetValue(i)?.ToString() ?? "null"}");
        }
        Assert.Equal(["1:null:7"], rows);
    }

    [Fact]
    public async Task ChainedByTheCaller_IsStagedAsItIs()
    {
        await using var table = await CreateAsync(mapped: false);
        await using var txn = table.StartTransaction();
        var first = txn.StageSchemaChange(table.ComputeAddColumn(new Field("a", Int32Type.Default, true)));
        var second = table.ComputeAddColumn(new Field("b", Int32Type.Default, true), first.Metadata, first.ProtocolUpgrade);
        Assert.Same(second.Metadata, txn.StageSchemaChange(second).Metadata);
        await txn.CommitAsync();
        Assert.Equal(["id", "a", "b"], (await CommittedSchemaAsync()).Fields.Select(f => f.Name));
    }

    /// <summary>A change that no longer applies on the pending schema is refused, and the transaction keeps the one
    /// staged before it.</summary>
    [Fact]
    public async Task DropOfAColumnAnEarlierChangeRenamed_IsRefused()
    {
        await using var table = await CreateAsync(mapped: true, new Field("x", Int32Type.Default, true));
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeRenameColumn("x", "y"));
            var drop = table.ComputeDropColumn("x");
            var ex = Assert.Throws<InvalidOperationException>(() => txn.StageSchemaChange(drop));
            Assert.Contains("'x' does not exist", ex.Message);
            await txn.CommitAsync();
        }

        Assert.Equal(["id", "y"], (await CommittedSchemaAsync()).Fields.Select(f => f.Name));
    }

    [Fact]
    public async Task TheSameColumnAddedTwice_IsRefused()
    {
        await using var table = await CreateAsync(mapped: false);
        await using var txn = table.StartTransaction();
        txn.StageSchemaChange(table.ComputeAddColumn(new Field("a", Int32Type.Default, true)));
        var again = table.ComputeAddColumn(new Field("a", Int32Type.Default, true));
        var ex = Assert.Throws<InvalidOperationException>(() => txn.StageSchemaChange(again));
        Assert.Contains("'a' already exists", ex.Message);
    }

    /// <summary>Each change's protocol upgrade was computed from the committed protocol; the second, computed again,
    /// keeps the feature the first declared.</summary>
    [Fact]
    public async Task TwoProtocolUpgrades_BothFeaturesLand()
    {
        await using var table = await CreateAsync(mapped: false);
        long version;
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(
                new Field("ts", new TimestampType(TimeUnit.Microsecond, (string?)null), true)));
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("v", VariantType.Default, true)));
            version = await txn.CommitAsync();
        }

        Assert.Equal(1, CommitLinesWith(version, "protocol"));
        await using var check = await DeltaTable.OpenAsync(Fs);
        Assert.Contains("timestampNtz", check.CurrentSnapshot.Protocol.WriterFeatures!);
        Assert.Contains("variantType", check.CurrentSnapshot.Protocol.WriterFeatures!);
        Assert.Equal(["id", "ts", "v"], check.CurrentSnapshot.Schema.Fields.Select(f => f.Name));
    }

    /// <summary>A metaData staged raw through StageActions is pending too: a schema change after it is applied on top of
    /// it.</summary>
    [Fact]
    public async Task AfterStageActionsMetadata_TheChangeIsAppliedOnTop()
    {
        await using var table = await CreateAsync(mapped: false);
        await using (var txn = table.StartTransaction())
        {
            var first = table.ComputeAddColumn(new Field("a", Int32Type.Default, true));
            txn.StageActions(first.Actions);
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("b", Int32Type.Default, true)));
            await txn.CommitAsync();
        }

        Assert.Equal(["id", "a", "b"], (await CommittedSchemaAsync()).Fields.Select(f => f.Name));
    }

    /// <summary>A change not made by a Compute* method cannot be computed again, so after another it is refused;
    /// staged first, it is staged as it is.</summary>
    [Fact]
    public async Task HandBuiltChange_AfterAnother_IsRefused()
    {
        await using var table = await CreateAsync(mapped: false);
        var computed = table.ComputeAddColumn(new Field("b", Int32Type.Default, true));
        var handBuilt = new DeltaTable.DeferredSchemaChange(
            computed.Actions, computed.Metadata, computed.ProtocolUpgrade, computed.NewSchema);

        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("a", Int32Type.Default, true)));
            var ex = Assert.Throws<InvalidOperationException>(() => txn.StageSchemaChange(handBuilt));
            Assert.Contains("Compute*", ex.Message);
        }

        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(handBuilt);
            await txn.CommitAsync();
        }
        Assert.Equal(["id", "b"], (await CommittedSchemaAsync()).Fields.Select(f => f.Name));
    }

    /// <summary>A nested change keeps the path it was computed with: a caller reusing its list for another change does
    /// not retarget it when it is computed again (#1246 review).</summary>
    [Fact]
    public async Task NestedRename_CallerReusesThePath_RenamesTheOriginalField()
    {
        var s = new Field("s", new Apache.Arrow.Types.StructType(
            [new Field("x", Int32Type.Default, true), new Field("y", Int32Type.Default, true)]), true);
        await using var table = await CreateAsync(mapped: true, s);
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("a", Int32Type.Default, true)));
            var path = new List<string> { "s", "x" };
            var rename = table.ComputeRenameField(path, "z");
            path[1] = "y";
            txn.StageSchemaChange(rename);
            await txn.CommitAsync();
        }

        var nested = (DeltaStructType)(await CommittedSchemaAsync()).Fields[1].Type;
        Assert.Equal(["z", "y"], nested.Fields.Select(f => f.Name));
    }

    /// <summary>A nested add computed against the committed table lands beside a top-level add staged before it.</summary>
    [Fact]
    public async Task TopLevelThenNestedAdd_BothLand()
    {
        var s = new Field("s", new Apache.Arrow.Types.StructType([new Field("x", Int32Type.Default, true)]), true);
        await using var table = await CreateAsync(mapped: true, s);
        await using (var txn = table.StartTransaction())
        {
            txn.StageSchemaChange(table.ComputeAddColumn(new Field("a", Int32Type.Default, true)));
            txn.StageSchemaChange(table.ComputeAddField(["s"], new Field("y", Int32Type.Default, true)));
            await txn.CommitAsync();
        }

        var schema = await CommittedSchemaAsync();
        Assert.Equal(["id", "s", "a"], schema.Fields.Select(f => f.Name));
        var nested = (DeltaStructType)schema.Fields[1].Type;
        Assert.Equal(["x", "y"], nested.Fields.Select(f => f.Name));
    }
}
