// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.TableFormat;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;
using IceData = global::EngineeredWood.Iceberg.Data;
using IceExpressions = global::EngineeredWood.Iceberg.Expressions;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// #1129: the commits since the last conversion replayed one by one, each as its own Iceberg snapshot classified as
/// delta-spark classifies it; and the conversions that bring the Iceberg table up in one snapshot instead.
/// </summary>
public sealed partial class IcebergConversionTests
{
    /// <summary>A converter that can be switched off, as a failing conversion is: the Delta commit lands, and the
    /// failure is reported.</summary>
    private sealed class Switchable(IUniversalFormatConverter inner) : IUniversalFormatConverter
    {
        public bool On { get; set; } = true;

        public string Format => inner.Format;

        public ValueTask ConvertAsync(UniversalFormatConversionContext context, CancellationToken cancellationToken) =>
            On ? inner.ConvertAsync(context, cancellationToken) : throw new IOException("The Iceberg store is down.");
    }

    private (Switchable Converter, List<IcebergConversionResult> Results) Replaying(int maxPendingCommits = 100)
    {
        var results = new List<IcebergConversionResult>();
        var converter = new IcebergUniversalFormatConverter(_resolver, _location,
            new IcebergConversionOptions { MaxPendingCommits = maxPendingCommits, OnConverted = results.Add });
        return (new Switchable(converter), results);
    }

    private static string[] Operations(Ice.TableMetadata metadata) =>
        metadata.Snapshots.Select(s => s.Summary["operation"]).ToArray();

    /// <summary>
    /// Every Iceberg snapshot lists the data files the Delta table listed at the version that is its sequence number,
    /// reads that version's rows, and carries that version's column names.
    /// </summary>
    private async Task AssertEverySnapshotIsItsVersionAsync(DeltaTable table)
    {
        var metadata = (await IcebergAsync()).Metadata;
        var location = StorageLocation.Parse(_location);
        foreach (var snapshot in metadata.Snapshots)
        {
            var delta = await table.GetSnapshotAtVersionAsync(snapshot.SequenceNumber);
            var deltaFiles = delta.ActiveFiles.Values
                .Select(a => IcebergUniversalFormatConverter.DataFileLocation(location, a.Path))
                .OrderBy(p => p, StringComparer.Ordinal);
            var scan = new IceExpressions.TableScan(metadata, _resolver).UseSnapshot(snapshot.SnapshotId);
            var plan = await scan.PlanFilesAsync();
            Assert.Equal(deltaFiles, plan.Tasks.Select(t => t.File.FilePath).OrderBy(p => p, StringComparer.Ordinal));

            var schema = metadata.Schemas.Single(s => s.SchemaId == snapshot.SchemaId);
            Assert.Equal(delta.Schema.Fields.Select(f => f.Name), schema.Fields.Select(f => f.Name));

            var deltaRows = new List<string>();
            await foreach (var batch in table.ReadAtVersionAsync(snapshot.SequenceNumber))
                deltaRows.AddRange(RowText.Of(batch));
            var icebergRows = new List<string>();
            await foreach (var batch in new IceData.IcebergTableReader(metadata, _resolver).ReadAsync(plan))
                icebergRows.AddRange(RowText.Of(batch));
            deltaRows.Sort(StringComparer.Ordinal);
            icebergRows.Sort(StringComparer.Ordinal);
            Assert.Equal(deltaRows, icebergRows);
        }
    }

    private Task<long> StageAsync(DeltaTable table, params DeltaAction[] actions) =>
        StageAsync(table, null, actions);

    private static async Task<long> StageAsync(DeltaTable table, string? operation, params DeltaAction[] actions)
    {
        await using var transaction = table.StartTransaction();
        if (operation is not null)
            transaction.Operation = operation;
        transaction.StageActions(actions);
        return await transaction.CommitAsync();
    }

    // ── Replay ──

    [Fact]
    public async Task ACatchUp_ReplaysEachMissedCommit_AsItsOwnSnapshot()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(partitionColumns: ["part"], converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"), (2, "b", 2, 2, "x"))]);                   // v1
            await AssertConvertedAsync(table, failures);
            results.Clear();

            converter.On = false;
            await table.WriteAsync([Rows((3, "c", 3, 3, "y"))]);                                      // v2: append
            await table.WriteAsync([Rows((4, "d", 4, 4, "z"))]);                                      // v3: append
            await table.DeleteAsync(Expressions.Equal("part", LiteralValue.Of("y")));                  // v4: delete
            await table.DeleteAsync(b => Equals(b, "id", 1));                                         // v5: overwrite
            await table.WriteAsync([Rows((5, "e", 5, 5, "x"))]);                                      // v6: append
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });          // v7: rewrite
            await table.RenameColumnAsync("name", "label");                                           // v8: none
            Assert.Equal(7, failures.Count);
            failures.Clear();

            converter.On = true;
            await table.WriteAsync([RowsOfTable(table, 6)]);                                          // v9: append
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal(
                new[] { "append", "append", "append", "delete", "overwrite", "append", "replace", "append" },
                Operations(metadata));
            Assert.Equal(new long[] { 1, 2, 3, 4, 5, 6, 7, 9 }, metadata.Snapshots.Select(s => s.SequenceNumber));
            Assert.Equal(metadata.Snapshots.Count, metadata.Snapshots.Select(s => s.SnapshotId).Distinct().Count());
            var result = Assert.Single(results);
            Assert.Equal(new IcebergConversionResult(1, 9, IcebergConversionMode.Incremental,
                IcebergFullConversionReason.None, 7), result);
            await AssertEverySnapshotIsItsVersionAsync(table);
        }
    }

    [Fact]
    public async Task ACatchUp_IsOneIcebergCommit()
    {
        var (converter, _) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            int before = Directory.GetFiles(Path.Combine(_root, "metadata"), "*.metadata.json").Length;

            converter.On = false;
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Rows((4, "d", 4, 4, "x"))]);
            await AssertConvertedAsync(table, failures);

            Assert.Equal(before + 1, Directory.GetFiles(Path.Combine(_root, "metadata"), "*.metadata.json").Length);
            Assert.Equal(4, (await IcebergAsync()).Metadata.Snapshots.Count);
        }
    }

    [Fact]
    public async Task SchemaAndPropertyChanges_InTheRange_ApplyFromTheirCommit()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);                                      // v1
            converter.On = false;

            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);                                      // v2: old schema
            await table.AddColumnAsync(new Field("extra", Int64Type.Default, true));                   // v3
            await table.RenameColumnAsync("name", "label");                                           // v4
            await table.WriteAsync([WithExtra(Rows((3, "c", 3, 3, "x")), 30)]);                       // v5
            await table.DropColumnAsync("score");                                                     // v6
            var configured = table.CurrentSnapshot.Metadata.Configuration!.ToDictionary(p => p.Key, p => p.Value);
            configured["delta.universalformat.config.iceberg.write.target-file-size-bytes"] = "1024";
            var withProperty = table.CurrentSnapshot.Metadata with { Configuration = configured };
            await StageAsync(table, withProperty);                                                     // v7
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([RowsOfTable(table, 4)]);                                          // v8
            await AssertConvertedAsync(table, failures);

            Assert.Equal(IcebergConversionMode.Incremental, results[^1].Mode);
            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal("1024", metadata.Properties["write.target-file-size-bytes"]);
            Assert.Equal(new long[] { 1, 2, 5, 8 }, metadata.Snapshots.Select(s => s.SequenceNumber));
            await AssertEverySnapshotIsItsVersionAsync(table);
        }
    }

    private static RecordBatch WithExtra(RecordBatch batch, long extra)
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("label", StringType.Default, true))
            .Field(new Field("score", DoubleType.Default, true))
            .Field(new Field("at", new TimestampType(TimeUnit.Microsecond, "UTC"), true))
            .Field(new Field("part", StringType.Default, true))
            .Field(new Field("extra", Int64Type.Default, true))
            .Build();
        var extras = new Int64Array.Builder();
        for (int i = 0; i < batch.Length; i++)
            extras.Append(extra);
        return new RecordBatch(schema, [.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column), extras.Build()],
            batch.Length);
    }

    /// <summary>One row in the table's current (Arrow) schema, every column but <c>id</c> null.</summary>
    private static RecordBatch RowsOfTable(DeltaTable table, long id)
    {
        var schema = table.CurrentSnapshot.ArrowSchema;
        var columns = schema.FieldsList.Select(f => f.Name == "id"
            ? (IArrowArray)new Int64Array.Builder().Append(id).Build()
            : new NullArrayFor(f.DataType).Array).ToArray();
        return new RecordBatch(schema, columns, 1);
    }

    private sealed class NullArrayFor(IArrowType type)
    {
        public IArrowArray Array { get; } = type switch
        {
            StringType => new StringArray.Builder().AppendNull().Build(),
            Int64Type => new Int64Array.Builder().AppendNull().Build(),
            DoubleType => new DoubleArray.Builder().AppendNull().Build(),
            TimestampType t => new TimestampArray.Builder(t).AppendNull().Build(),
            _ => throw new NotSupportedException(type.ToString()),
        };
    }

    [Fact]
    public async Task TypeWidening_InTheRange_IsReplayed()
    {
        var configuration = UniForm();
        configuration["delta.enableTypeWidening"] = "true";
        var narrow = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("n", Int32Type.Default, true))
            .Build();
        var wide = new Apache.Arrow.Schema.Builder()
            .Field(new Field("id", Int64Type.Default, false))
            .Field(new Field("n", Int64Type.Default, true))
            .Build();
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(configuration: configuration, schema: narrow, converter: converter);
        await using (table)
        {
            await table.WriteAsync([new RecordBatch(narrow,
                [new Int64Array.Builder().Append(1).Build(), new Int32Array.Builder().Append(10).Build()], 1)]);
            converter.On = false;
            await table.WriteAsync([new RecordBatch(narrow,
                [new Int64Array.Builder().Append(2).Build(), new Int32Array.Builder().Append(20).Build()], 1)]);
            await table.WriteAsync([new RecordBatch(wide,
                [new Int64Array.Builder().Append(3).Build(), new Int64Array.Builder().Append(1L << 40).Build()], 1)],
                mergeSchema: true);
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([new RecordBatch(wide,
                [new Int64Array.Builder().Append(4).Build(), new Int64Array.Builder().Append(40).Build()], 1)]);
            await AssertConvertedAsync(table, failures);

            Assert.Equal(IcebergConversionMode.Incremental, results[^1].Mode);
            var metadata = (await IcebergAsync()).Metadata;
            var types = metadata.Snapshots.Select(s => metadata.Schemas.Single(x => x.SchemaId == s.SchemaId)
                .Fields.Single(f => f.Name == "n").Type).ToList();
            Assert.Equal(new[] { Ice.IcebergType.Int, Ice.IcebergType.Int, Ice.IcebergType.Long, Ice.IcebergType.Long },
                types);
        }
    }

    // ── Classification of hand-made commits ──

    [Fact]
    public async Task HandMadeCommits_AreClassifiedAsDeltaSparkDoes_WithEWsTwoDifferences()
    {
        var (converter, _) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);
            await table.WriteAsync([Rows((4, "d", 4, 4, "x"))]);
            var files = table.CurrentSnapshot.ActiveFiles.Values.OrderBy(a => a.Path, StringComparer.Ordinal).ToList();
            static RemoveFile Remove(AddFile a, bool dataChange) => new()
            {
                Path = a.Path,
                DeletionTimestamp = 1,
                DataChange = dataChange,
                Size = a.Size,
                PartitionValues = a.PartitionValues,
            };
            converter.On = false;

            // A file added again without a data change (COMPUTE STATS): delta-spark adds no snapshot; EW lists it
            // again, so new statistics reach Iceberg.
            await StageAsync(table, "COMPUTE STATS", files[0] with { DataChange = false });
            // A remove without a data change, alone: a delete, as delta-spark makes it.
            await StageAsync(table, Remove(files[1], dataChange: false));
            // Mixed dataChange (a file removed as a change, another re-added without one): delta-spark refuses it;
            // EW makes it an overwrite. EW no longer writes such a commit (#1201), so another writer's is made here,
            // straight into the log.
            await new TransactionLog(_fs).WriteCommitAsync(
                table.CurrentSnapshot.Version + 1,
                [Remove(files[2], dataChange: true), files[3] with { DataChange = false }]);
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Rows((5, "e", 5, 5, "x"))]);
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal(new[] { "append", "append", "append", "append", "replace", "delete", "overwrite", "append" },
                Operations(metadata));
            await AssertEverySnapshotIsItsVersionAsync(table);
        }
    }

    [Fact]
    public async Task AFileAddedAgainWithNewStatistics_GetsFreshMetrics()
    {
        var (converter, _) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"), (2, "b", 2, 2, "x"))]);
            var file = Assert.Single(table.CurrentSnapshot.ActiveFiles.Values);
            var before = Assert.Single(await IcebergFilesAsync((await IcebergAsync()).Metadata));
            Assert.NotNull(before.LowerBounds);

            // The same file listed again with statistics that leave the bounds out.
            await StageAsync(table, file with
            {
                DataChange = false,
                Stats = "{\"numRecords\":2,\"minValues\":{},\"maxValues\":{},\"nullCount\":{}}",
            });
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal("replace", Operations(metadata)[^1]);
            var after = Assert.Single(await IcebergFilesAsync(metadata));
            Assert.Equal(before.FilePath, after.FilePath);
            Assert.True(after.LowerBounds is null || after.LowerBounds.Count == 0);
        }
    }

    // ── In one snapshot instead ──

    [Fact]
    public async Task AGapOverTheLimit_IsConvertedInOneSnapshot()
    {
        var (converter, results) = Replaying(maxPendingCommits: 3);
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            converter.On = false;
            for (int i = 2; i <= 5; i++)
                await table.WriteAsync([Rows((i, "b", i, i, "x"))]);
            converter.On = true;
            failures.Clear();
            results.Clear();
            await table.WriteAsync([Rows((6, "f", 6, 6, "x"))]);                                     // v6: 5 pending
            await AssertConvertedAsync(table, failures);

            Assert.Equal(new IcebergConversionResult(1, 6, IcebergConversionMode.Full,
                IcebergFullConversionReason.TooManyPendingCommits, 1), Assert.Single(results));
            Assert.Equal(new long[] { 1, 6 }, (await IcebergAsync()).Metadata.Snapshots.Select(s => s.SequenceNumber));

            // Within the limit again, it replays.
            converter.On = false;
            await table.WriteAsync([Rows((7, "g", 7, 7, "x"))]);
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Rows((8, "h", 8, 8, "x"))]);
            Assert.Equal(IcebergConversionMode.Incremental, results[^1].Mode);
            await AssertEverySnapshotIsItsVersionAsync(table);
        }
    }

    [Fact]
    public async Task MaxPendingCommitsZero_AlwaysConvertsInOneSnapshot()
    {
        var (converter, results) = Replaying(maxPendingCommits: 0);
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal(IcebergFullConversionReason.TooManyPendingCommits, results[^1].FullConversionReason);
        }
    }

    [Fact]
    public void ANegativeLimit_IsRefused()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new IcebergUniversalFormatConverter(
            _resolver, _location, new IcebergConversionOptions { MaxPendingCommits = -1 }));
    }

    [Fact]
    public async Task CommitsCleanedUpBeforeTheCatchUp_AreConvertedInOneSnapshot()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);                                      // v1
            converter.On = false;
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);                                      // v2
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);                                      // v3
            await table.CheckpointAsync();
            // Log cleanup: the commits the checkpoint covers go.
            File.Delete(Path.Combine(_root, "_delta_log", DeltaVersion.CommitPath(2).Split('/')[^1]));
            converter.On = true;
            failures.Clear();
            results.Clear();
            await table.WriteAsync([Rows((4, "d", 4, 4, "x"))]);                                      // v4
            await AssertConvertedAsync(table, failures);

            Assert.Equal(new IcebergConversionResult(1, 4, IcebergConversionMode.Full,
                IcebergFullConversionReason.CommitsMissing, 1), Assert.Single(results));
        }
    }

    [Fact]
    public async Task UniFormTurnedOffAndOnAgain_IsConvertedInOneSnapshot()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);                                      // v1
            var on = table.CurrentSnapshot.Metadata;
            var offConfiguration = on.Configuration!.ToDictionary(p => p.Key, p => p.Value);
            offConfiguration.Remove(Delta.UniversalFormat.EnabledFormatsKey);
            await StageAsync(table, on with { Configuration = offConfiguration });                     // v2: off
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);                                      // v3
            results.Clear();
            await StageAsync(table, on);                                                               // v4: on
            await AssertConvertedAsync(table, failures);

            Assert.Equal(new IcebergConversionResult(1, 4, IcebergConversionMode.Full,
                IcebergFullConversionReason.UniversalFormatEnabled, 1), Assert.Single(results));
        }
    }

    [Fact]
    public async Task AColumnIcebergRefuses_AddedThenDropped_IsConvertedInOneSnapshot()
    {
        // #1280: the replay of the commit that added the column failed again at every later conversion.
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(
            configuration: UniForm(Delta.IcebergCompat.EnableV1Key), converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);                                      // v1
            await AssertConvertedAsync(table, failures);
            await table.AddColumnAsync(new Field("v", VariantType.Default, true));                     // v2: refused
            Assert.IsType<NotSupportedException>(Assert.Single(failures).Exception);
            // While the table holds the column, every conversion is refused, and none is converted in part.
            await table.DeleteAsync(b => Equals(b, "id", 1));                                         // v3: refused
            Assert.Equal(2, failures.Count);
            Assert.IsType<NotSupportedException>(failures[1].Exception);
            Assert.Equal("1", (await IcebergAsync()).Metadata.Properties[IcebergUniversalFormatConverter.DeltaVersionProperty]);
            failures.Clear();
            results.Clear();

            await table.DropColumnAsync("v");                                                         // v4
            await AssertConvertedAsync(table, failures);
            var result = Assert.Single(results);
            Assert.Equal((1L, 4L, IcebergConversionMode.Full, IcebergFullConversionReason.CommitNotConvertible),
                (result.FromVersion!.Value, result.ToVersion, result.Mode, result.FullConversionReason));
            Assert.Contains("'v'", Assert.IsType<NotSupportedException>(result.ReplayFailure).Message);

            // And the next commit is replayed as usual.
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);                                      // v5
            await AssertConvertedAsync(table, failures);
            Assert.Equal(new IcebergConversionResult(4, 5, IcebergConversionMode.Incremental,
                IcebergFullConversionReason.None, 1), results[^1]);
        }
    }

    [Fact]
    public async Task APartitionNameTakenOnlyByTheReplaysOwnSpec_IsConvertedInOneSnapshot()
    {
        // Replayed, the first rename writes a partition spec whose field name the new column then takes; the target's
        // schema clashes only with that spec, which a conversion in one snapshot never writes.
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(partitionColumns: ["part"], converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            converter.On = false;
            await table.RenameColumnAsync("part", "between");
            await table.RenameColumnAsync("between", "last");
            failures.Clear();
            converter.On = true;
            await table.AddColumnAsync(new Field("between", StringType.Default, true));
            await AssertConvertedAsync(table, failures);
            Assert.Equal(IcebergFullConversionReason.CommitNotConvertible, results[^1].FullConversionReason);
            Assert.Contains("has the name of partition field 'between'", results[^1].ReplayFailure!.Message);
        }
    }

    [Fact]
    public async Task ADeletionVectorTheReplayWrote_IsListedUnderTheTargetsPartitionSpec()
    {
        // Each REPLACE gives the columns new ids, so the replay writes a partition spec for each. It copies the vector
        // under the second, then fails; the conversion in one snapshot reuses the copy, in a table whose only new spec
        // is the second REPLACE's.
        var (converter, results) = Replaying();
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
            await table.WriteAsync([Ids(0, 10)]);
        converter.On = false;
        var configuration = UniForm(Delta.IcebergCompat.EnableV3Key);
        await using (await DeltaTable.CreateOrReplaceAsync(_fs, Events, [Ids(0, 10)], Options(failures, converter),
            partitionColumns: ["part"], configuration: configuration, enableDeletionVectors: true))
        {
        }
        await using var replaced = await DeltaTable.CreateOrReplaceAsync(_fs, Events, [Ids(0, 10)],
            Options(failures, converter), partitionColumns: ["part"], configuration: configuration,
            enableDeletionVectors: true);
        await replaced.DeleteAsync(b => Equals(b, "id", 3), RowDeleteMode.DeletionVector);
        var add = replaced.CurrentSnapshot.ActiveFiles.Values.First();
        // The deletion vector of gone.parquet cannot be read, so the replay stops there.
        var vector = new DeletionVector
        {
            StorageType = "p",
            PathOrInlineDv = _location + "/gone.bin",
            Offset = 1,
            SizeInBytes = 40,
            Cardinality = 1,
        };
        await StageAsync(replaced, add with { Path = "gone.parquet", DeletionVector = vector });
        await StageAsync(replaced, new RemoveFile
        {
            Path = "gone.parquet", DeletionVector = vector, DeletionTimestamp = 1, DataChange = true,
        });
        failures.Clear();
        converter.On = true;
        await replaced.WriteAsync([Ids(100, 2)]);
        await AssertConvertedV3Async(replaced, failures);
        Assert.Equal(IcebergFullConversionReason.CommitNotConvertible, results[^1].FullConversionReason);
        Assert.IsAssignableFrom<IOException>(results[^1].ReplayFailure);
        Assert.Equal(2, (await IcebergAsync()).Metadata.PartitionSpecs.Count);
    }

    [Fact]
    public async Task AFileOfAMissedCommit_GoneSince_IsConvertedInOneSnapshot()
    {
        // Its row count is not in the log, so the replay reads the file's footer; a later commit removed the file, and
        // VACUUM has deleted it.
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            var add = table.CurrentSnapshot.ActiveFiles.Values.Single();
            converter.On = false;
            await StageAsync(table, add with { Path = "gone.parquet", Stats = null });
            await StageAsync(table, new RemoveFile { Path = "gone.parquet", DeletionTimestamp = 1, DataChange = true });
            failures.Clear();
            converter.On = true;
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal(IcebergFullConversionReason.CommitNotConvertible, results[^1].FullConversionReason);
            Assert.IsAssignableFrom<IOException>(results[^1].ReplayFailure);
        }
    }

    [Fact]
    public async Task AReplace_IsReplayedAsAnOverwrite()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
        results.Clear();

        await using var replaced = await DeltaTable.CreateOrReplaceAsync(
            _fs, Events, [Rows((9, "z", 9, 9, "z"))], Options(failures, converter), configuration: UniForm());
        await AssertConvertedAsync(replaced, failures);
        Assert.Equal(IcebergConversionMode.Incremental, Assert.Single(results).Mode);
        Assert.Equal("overwrite", Operations((await IcebergAsync()).Metadata)[^1]);
        await AssertEverySnapshotIsItsVersionAsync(replaced);
    }

    /// <summary>
    /// Another writer deletes an Iceberg file that Delta deletes later in the range: replayed, the commits would end at
    /// Delta's files, but the snapshots between would lack the file. Iceberg's files are checked against Delta's at the
    /// last conversion, so the table is mended in one snapshot instead.
    /// </summary>
    [Fact]
    public async Task AFileAnotherWriterDeleted_ThatDeltaDeletesLater_IsMendedInOneSnapshot()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(partitionColumns: ["part"], converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);                                      // v1
            await table.WriteAsync([Rows((2, "b", 2, 2, "y"))]);                                      // v2
            await AssertConvertedAsync(table, failures);
            // The file v2 added, which v4 deletes.
            var v1 = (await table.GetSnapshotAtVersionAsync(1)).ActiveFiles.Keys;
            string added = Assert.Single(table.CurrentSnapshot.ActiveFiles.Keys.Except(v1));
            string path = IcebergUniversalFormatConverter.DataFileLocation(StorageLocation.Parse(_location), added);
            var tables = new Ice.FileSystemTables(_resolver);
            await tables.CommitWithRetryAsync(_location,
                (m, ct) => new Ice.DeleteFiles(_resolver).DeleteFile(path).ApplyAsync(m, ct), null, default);

            converter.On = false;
            await table.WriteAsync([Rows((3, "c", 3, 3, "z"))]);                                      // v3: append
            await table.DeleteAsync(Expressions.Equal("part", LiteralValue.Of("y")));                  // v4: delete
            failures.Clear();
            results.Clear();
            converter.On = true;
            await table.WriteAsync([Rows((4, "d", 4, 4, "x"))]);                                      // v5: append
            await AssertConvertedAsync(table, failures);

            var result = Assert.Single(results);
            Assert.Equal(IcebergConversionMode.Full, result.Mode);
            Assert.Equal(IcebergFullConversionReason.ReplayDiverged, result.FullConversionReason);
        }
    }

    /// <summary>
    /// Another writer commits a position-delete file: the data files still match Delta's, but the delete would hide a
    /// row Delta has from every snapshot replayed onto it. The table is mended in one snapshot, which removes it.
    /// </summary>
    [Fact]
    public async Task ADeleteFileAnotherWriterCommitted_IsRemovedInOneSnapshot()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"), (2, "b", 2, 2, "x"))]);                   // v1
            await AssertConvertedAsync(table, failures);
            var tables = new Ice.FileSystemTables(_resolver);
            var data = Assert.Single(await IcebergFilesAsync((await tables.LoadTableAsync(_location)).Metadata));
            var delete = new IceManifest.DataFile
            {
                Content = IceManifest.FileContent.PositionDeletes,
                FilePath = data.FilePath.Replace(".parquet", "-deletes.parquet"),
                FileFormat = IceManifest.FileFormat.Parquet,
                RecordCount = 1,
                FileSizeInBytes = 600,
                ReferencedDataFile = data.FilePath,
            };
            await tables.CommitWithRetryAsync(_location,
                (m, ct) => new Ice.RowDelta(_resolver).AddDeletes(delete).ApplyAsync(m, ct), null, default);
            var withDelete = await new IceExpressions.TableScan(
                (await tables.LoadTableAsync(_location)).Metadata, _resolver).PlanFilesAsync();
            Assert.NotEmpty(Assert.Single(withDelete.Tasks).Deletes);

            results.Clear();
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);                                      // v2
            await AssertConvertedAsync(table, failures);

            var result = Assert.Single(results);
            Assert.Equal(IcebergConversionMode.Full, result.Mode);
            Assert.Equal(IcebergFullConversionReason.ReplayDiverged, result.FullConversionReason);
            var plan = await new IceExpressions.TableScan((await IcebergAsync()).Metadata, _resolver).PlanFilesAsync();
            Assert.Equal(2, plan.Tasks.Count);
            Assert.All(plan.Tasks, t => Assert.Empty(t.Deletes));
        }
    }

    /// <summary>
    /// Another writer renames an Iceberg column, and Delta then only appends: each replayed snapshot carries the Delta
    /// table's schema, not the other writer's.
    /// </summary>
    [Fact]
    public async Task ASchemaAnotherWriterChanged_IsPutBackBeforeTheReplay()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);                                      // v1
            await AssertConvertedAsync(table, failures);
            await new Ice.FileSystemTables(_resolver).CommitWithRetryAsync(_location,
                (m, ct) => new ValueTask<Ice.TableMetadata>(new Ice.SchemaUpdate(m).RenameColumn("name", "label").Apply()),
                null, default);

            converter.On = false;
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);                                      // v2: append
            failures.Clear();
            results.Clear();
            converter.On = true;
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);                                      // v3: append
            await AssertConvertedAsync(table, failures);

            Assert.Equal(IcebergConversionMode.Incremental, Assert.Single(results).Mode);
            await AssertEverySnapshotIsItsVersionAsync(table);
        }
    }

    [Fact]
    public async Task AnIcebergTableChangedByAnotherWriter_IsMendedInOneSnapshot()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            // Someone else deletes the Iceberg table's file.
            var tables = new Ice.FileSystemTables(_resolver);
            var iceberg = await tables.LoadTableAsync(_location);
            string path = Assert.Single(await IcebergFilesAsync(iceberg.Metadata)).FilePath;
            await tables.CommitWithRetryAsync(_location,
                (m, ct) => new Ice.DeleteFiles(_resolver).DeleteFile(path).ApplyAsync(m, ct), null, default);

            results.Clear();
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal(IcebergFullConversionReason.ReplayDiverged, Assert.Single(results).FullConversionReason);
            // The other writer's snapshot took sequence number 2, so the mending one takes the next.
            Assert.Equal(new long[] { 1, 2, 3 }, (await IcebergAsync()).Metadata.Snapshots.Select(s => s.SequenceNumber));
        }
    }

    // ── Concurrency ──

    [Fact]
    public async Task ConcurrentConversions_CommitTheCatchUpOnce()
    {
        var (switchable, _) = Replaying();
        var (table, failures) = await CreateAsync(converter: switchable);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            switchable.On = false;
            for (int i = 2; i <= 6; i++)
                await table.WriteAsync([Rows((i, "b", i, i, "x"))]);

            var results = new System.Collections.Concurrent.ConcurrentBag<IcebergConversionResult>();
            var context = new UniversalFormatConversionContext
            {
                Log = new TransactionLog(_fs),
                CommittedVersion = table.CurrentSnapshot.Version,
                Snapshot = table.CurrentSnapshot,
            };
            var converters = Enumerable.Range(0, 4).Select(_ => new IcebergUniversalFormatConverter(
                _resolver, _location, new IcebergConversionOptions { OnConverted = results.Add })).ToList();
            await Task.WhenAll(converters.Select(c => Task.Run(() => c.ConvertAsync(context, default).AsTask())));

            Assert.Equal(1, results.Count(r => r.Mode == IcebergConversionMode.Incremental));
            Assert.Equal(3, results.Count(r => r.Mode == IcebergConversionMode.AlreadyConverted));
            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal(new long[] { 1, 2, 3, 4, 5, 6 }, metadata.Snapshots.Select(s => s.SequenceNumber));
            switchable.On = true;
            failures.Clear();
            await AssertConvertedAsync(table, failures);
        }
    }

    [Fact]
    public async Task AConversionAfterAnotherConvertedPartOfTheRange_ReplaysTheRest()
    {
        var (switchable, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: switchable);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            switchable.On = false;
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            var atV2 = table.CurrentSnapshot;
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);
            var atV3 = table.CurrentSnapshot;

            // A conversion of v2 (a writer behind this one) commits first; the conversion of v3 replays v3 alone.
            var log = new TransactionLog(_fs);
            var converter = new IcebergUniversalFormatConverter(_resolver, _location,
                new IcebergConversionOptions { OnConverted = results.Add });
            await converter.ConvertAsync(
                new UniversalFormatConversionContext { Log = log, CommittedVersion = 2, Snapshot = atV2 }, default);
            await converter.ConvertAsync(
                new UniversalFormatConversionContext { Log = log, CommittedVersion = 3, Snapshot = atV3 }, default);

            Assert.Equal(new IcebergConversionResult(2, 3, IcebergConversionMode.Incremental,
                IcebergFullConversionReason.None, 1), results[^1]);
            Assert.Equal(new long[] { 1, 2, 3 }, (await IcebergAsync()).Metadata.Snapshots.Select(s => s.SequenceNumber));
            failures.Clear();
            switchable.On = true;
            await AssertEverySnapshotIsItsVersionAsync(table);
        }
    }

    // ── Incremental and full agree ──

    /// <summary>
    /// A seeded run of random commits on a partitioned table, converted with the converter switched off at random (so
    /// catch-ups of every length happen) and a low limit (so some are in one snapshot). After every conversion every
    /// Iceberg snapshot must list its Delta version's files; at the end, a full conversion of a copy of the table
    /// must list the same files, with the same record counts and metrics, as the incremental one.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task IncrementalAndFullConversion_AgreeOnFileSets(int seed)
    {
        var random = new Random(seed);
        var (converter, results) = Replaying(maxPendingCommits: 4);
        var (table, failures) = await CreateAsync(partitionColumns: ["part"], converter: converter);
        string[] parts = ["x", "y", "z"];
        long nextId = 1;
        await using (table)
        {
            for (int step = 0; step < 30; step++)
            {
                converter.On = random.Next(3) == 0;
                switch (random.Next(6))
                {
                    case 0 or 1:
                        await table.WriteAsync([Rows(Enumerable.Range(0, random.Next(1, 4))
                            .Select(_ => (nextId++, (string?)"n", (double?)random.Next(100), (long?)nextId,
                                (string?)parts[random.Next(3)])).ToArray())]);
                        break;
                    case 2:
                        long victim = random.Next(1, (int)nextId);
                        await table.DeleteAsync(b => Equals(b, "id", victim));
                        break;
                    case 3:
                        await table.DeleteAsync(Expressions.Equal("part", LiteralValue.Of(parts[random.Next(3)])));
                        break;
                    case 4:
                        await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
                        break;
                    default:
                        await table.WriteAsync([Rows((nextId++, "o", 1, 1, parts[random.Next(3)]))],
                            DeltaWriteMode.Overwrite);
                        break;
                }
            }
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Rows((nextId++, "last", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);
            await AssertEverySnapshotIsItsVersionAsync(table);
            Assert.Contains(results, r => r.Mode == IcebergConversionMode.Incremental && r.SnapshotsAdded > 1);
        }

        // The same Delta table, copied without its Iceberg metadata, converted in one snapshot.
        string copy = Path.Combine(Path.GetTempPath(), $"uniform-iceberg-copy-{Guid.NewGuid():N}");
        try
        {
            CopyDirectory(_root, copy, skip: "metadata");
            var copyFs = new LocalTableFileSystem(copy);
            var copyResolver = new StorageResolver().Register(copyFs);
            string copyLocation = copyFs.Location.ToString();
            var full = new IcebergUniversalFormatConverter(copyResolver, copyLocation,
                new IcebergConversionOptions { MaxPendingCommits = 0 });
            await using (var copied = await DeltaTable.OpenAsync(copyFs, Options([], full)))
            {
                await full.ConvertAsync(new UniversalFormatConversionContext
                {
                    Log = new TransactionLog(copyFs),
                    CommittedVersion = copied.CurrentSnapshot.Version,
                    Snapshot = copied.CurrentSnapshot,
                }, default);
            }

            static string Describe(Ice.Manifest.DataFile f, string root) =>
                $"{f.FilePath.Substring(root.Length)} records={f.RecordCount} " +
                string.Join(",", (f.LowerBounds ?? new Dictionary<int, byte[]>()).OrderBy(b => b.Key)
                    .Select(b => $"{b.Key}:{Convert.ToBase64String(b.Value)}")) + " | " +
                string.Join(",", (f.UpperBounds ?? new Dictionary<int, byte[]>()).OrderBy(b => b.Key)
                    .Select(b => $"{b.Key}:{Convert.ToBase64String(b.Value)}"));

            var incremental = (await IcebergFilesAsync((await IcebergAsync()).Metadata))
                .Select(f => Describe(f, _location)).OrderBy(s => s, StringComparer.Ordinal);
            var copyMetadata = (await new Ice.FileSystemTables(copyResolver).LoadTableAsync(copyLocation)).Metadata;
            var plan = await new IceExpressions.TableScan(copyMetadata, copyResolver).PlanFilesAsync();
            var fullFiles = plan.Tasks.Select(t => Describe(t.File, copyLocation)).OrderBy(s => s, StringComparer.Ordinal);
            Assert.Equal(incremental, fullFiles);
        }
        finally
        {
            try { Directory.Delete(copy, recursive: true); } catch (IOException) { }
        }
    }

    private static void CopyDirectory(string from, string to, string skip)
    {
        Directory.CreateDirectory(to);
        foreach (string file in Directory.GetFiles(from))
            File.Copy(file, Path.Combine(to, Path.GetFileName(file)));
        foreach (string directory in Directory.GetDirectories(from))
        {
            if (Path.GetFileName(directory) != skip)
                CopyDirectory(directory, Path.Combine(to, Path.GetFileName(directory)), skip: "");
        }
    }
}
