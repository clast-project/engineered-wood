// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

using System.Globalization;
using Apache.Arrow;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.DeletionVectors;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.RowTracking;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;
using IceData = global::EngineeredWood.Iceberg.Data;
using IceExpressions = global::EngineeredWood.Iceberg.Expressions;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// #1130: an IcebergCompatV3 table becomes a format-version-3 Iceberg table whose row lineage is Delta's row tracking
/// (each row's <c>_row_id</c> its Delta row id, its <c>_last_updated_sequence_number</c> its row commit version), and
/// whose deletion vectors are Delta's, copied into Puffin files.
/// </summary>
public sealed partial class IcebergConversionTests
{
    private Task<(DeltaTable Table, List<PostCommitMaintenanceFailure> Failures)> CreateV3Async(
        IUniversalFormatConverter? converter = null, IReadOnlyList<string>? partitionColumns = null) =>
        CreateAsync(partitionColumns, UniForm(Delta.IcebergCompat.EnableV3Key), converter: converter,
            enableDeletionVectors: true);

    private static RecordBatch Ids(long from, int count) =>
        Rows(Enumerable.Range(0, count)
            .Select(i => (from + i, (string?)("n" + (from + i)), (double?)i, (long?)null, (string?)(i % 2 == 0 ? "x" : "y")))
            .ToArray());

    /// <summary>Each row's Delta row id and row commit version, by id, at <paramref name="version"/>.</summary>
    private static async Task<Dictionary<long, (long RowId, long Version)>> DeltaLineageAsync(DeltaTable table, long version)
    {
        var result = new Dictionary<long, (long, long)>();
        await foreach (var batch in table.ReadAsync(
                           new DeltaReadOptions { Metadata = DeltaRowMetadata.RowTracking, AtVersion = version }))
        {
            var ids = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
            var rowIds = (Int64Array)batch.Column(batch.Schema.GetFieldIndex(
                DeltaMetadataColumns.DefaultPrefix + DeltaMetadataColumns.RowIdSuffix));
            var versions = (Int64Array)batch.Column(batch.Schema.GetFieldIndex(
                DeltaMetadataColumns.DefaultPrefix + DeltaMetadataColumns.RowCommitVersionSuffix));
            for (int i = 0; i < batch.Length; i++)
                result.Add(ids.GetValue(i)!.Value, (rowIds.GetValue(i)!.Value, versions.GetValue(i)!.Value));
        }
        return result;
    }

    /// <summary>Each row's <c>_row_id</c> and <c>_last_updated_sequence_number</c>, by id, in <paramref name="snapshotId"/>.</summary>
    private async Task<Dictionary<long, (long RowId, long Version)>> IcebergLineageAsync(
        Ice.TableMetadata metadata, long snapshotId)
    {
        var result = new Dictionary<long, (long, long)>();
        var snapshot = metadata.Snapshots.Single(s => s.SnapshotId == snapshotId);
        var schema = metadata.Schemas.Single(s => s.SchemaId == snapshot.SchemaId);
        schema = schema with { Fields = [.. schema.Fields, Ice.MetadataColumns.RowId, Ice.MetadataColumns.LastUpdatedSequenceNumber] };
        var plan = await new IceExpressions.TableScan(metadata, _resolver).UseSnapshot(snapshotId).PlanFilesAsync();
        await foreach (var batch in new IceData.IcebergTableReader(metadata, _resolver).ReadAsync(plan, schema))
        {
            var ids = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
            var rowIds = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("_row_id"));
            var versions = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("_last_updated_sequence_number"));
            for (int i = 0; i < batch.Length; i++)
                result.Add(ids.GetValue(i)!.Value, (rowIds.GetValue(i)!.Value, versions.GetValue(i)!.Value));
        }
        return result;
    }

    /// <summary>
    /// The current Iceberg snapshot reads the Delta table's rows with Delta's row ids and row commit versions, the table
    /// is format version 3, its next row id lies past the Delta high-water mark, which it records, and its delete files
    /// are this conversion's Puffin deletion vectors, one per data file with a Delta deletion vector.
    /// </summary>
    private async Task AssertConvertedV3Async(DeltaTable table, List<PostCommitMaintenanceFailure> failures)
    {
        await AssertConvertedAsync(table, failures);
        var metadata = (await IcebergAsync()).Metadata;
        Assert.Equal(3, metadata.FormatVersion);
        var delta = table.CurrentSnapshot;
        long? highWaterMark = RowTrackingConfig.TryReadHighWaterMark(delta.DomainMetadata);
        if (highWaterMark is { } hwm)
        {
            Assert.Equal(hwm.ToString(CultureInfo.InvariantCulture),
                metadata.Properties[IcebergUniversalFormatConverter.DeltaHighWaterMarkProperty]);
            Assert.True(metadata.NextRowId > hwm, $"next-row-id {metadata.NextRowId} is not past the high-water mark {hwm}");
        }
        if (metadata.CurrentSnapshotId is { } current)
        {
            Assert.Equal(await DeltaLineageAsync(table, delta.Version), await IcebergLineageAsync(metadata, current));
            await AssertVectorsAreDeltasAsync(metadata, delta);
        }
    }

    /// <summary>The current snapshot's delete files are Delta's deletion vectors, copied into Puffin under
    /// <c>metadata/</c>.</summary>
    private async Task AssertVectorsAreDeltasAsync(Ice.TableMetadata metadata, DeltaLake.Snapshot.Snapshot delta)
    {
        var location = StorageLocation.Parse(_location);
        var expected = delta.ActiveFiles.Values
            .Where(a => a.DeletionVector is not null)
            .ToDictionary(a => IcebergUniversalFormatConverter.DataFileLocation(location, a.Path), a => a.DeletionVector!.Cardinality);
        var plan = await new IceExpressions.TableScan(metadata, _resolver).PlanFilesAsync();
        var deletes = plan.Tasks.SelectMany(t => t.Deletes).Select(d => d.File)
            .GroupBy(d => (d.FilePath, d.ContentOffset)).Select(g => g.First()).ToList();
        Assert.Equal(expected.Count, deletes.Count);
        foreach (var file in deletes)
        {
            Assert.Equal(IceManifest.FileFormat.Puffin, file.FileFormat);
            Assert.StartsWith(_location + "/metadata/delta-dv-", file.FilePath, StringComparison.Ordinal);
            Assert.Equal(expected[file.ReferencedDataFile!], file.RecordCount);
        }
    }

    [Fact]
    public async Task AV3Table_ReadsWithDeltasRowTracking_AndDeletionVectors_AfterEveryCommit()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            var created = (await IcebergAsync()).Metadata;
            Assert.Equal(3, created.FormatVersion);

            await table.WriteAsync([Ids(0, 20)]);                                                       // v1: append
            await AssertConvertedV3Async(table, failures);
            await table.WriteAsync([Ids(100, 10)]);                                                     // v2: append
            await AssertConvertedV3Async(table, failures);
            await table.DeleteAsync(b => Equals(b, "id", 3), RowDeleteMode.DeletionVector);              // v3: DV
            await AssertConvertedV3Async(table, failures);
            await table.DeleteAsync(b => Equals(b, "id", 4), RowDeleteMode.DeletionVector);              // v4: DV grows
            await AssertConvertedV3Async(table, failures);
            await table.UpdateAsync(b => Equals(b, "id", 105), b => b, mode: RowDeleteMode.DeletionVector); // v5: update
            await AssertConvertedV3Async(table, failures);
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });           // v6: optimize
            await AssertConvertedV3Async(table, failures);
            await table.DeleteAsync(Expressions.Equal("part", LiteralValue.Of("y")), RowDeleteMode.DeletionVector); // v7
            await AssertConvertedV3Async(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal(["append", "append", "delete", "delete", "overwrite", "replace", "delete"], Operations(metadata));
            // Each snapshot is numbered with its Delta version, as delta-spark numbers them.
            Assert.Equal([1L, 2, 3, 4, 5, 6, 7], metadata.Snapshots.Select(s => s.SequenceNumber));
            // Every commit after the first is replayed: the conversion recognizes its own deletion vectors.
            Assert.All(results.Skip(1), r => Assert.Equal(IcebergFullConversionReason.None, r.FullConversionReason));
        }
    }

    /// <summary>delta-spark 4.4.1 numbers a CREATE TABLE AS SELECT's snapshot 0, and every later conversion of the table
    /// then fails (measured). Here the first snapshot is 0, and the deletion vectors of the next commit apply to it.</summary>
    [Fact]
    public async Task ATableCreatedWithData_AtVersion0_TakesDeletionVectorsAfter()
    {
        var failures = new List<PostCommitMaintenanceFailure>();
        var table = await DeltaTable.CreateOrReplaceAsync(_fs, Events, [Ids(0, 10)], Options(failures, Converter()),
            configuration: UniForm(Delta.IcebergCompat.EnableV3Key), enableDeletionVectors: true);
        await using (table)
        {
            Assert.Equal(0, table.CurrentSnapshot.Version);
            await AssertConvertedV3Async(table, failures);
            Assert.Equal(0, (await IcebergAsync()).Metadata.Snapshots.Single().SequenceNumber);
            await table.DeleteAsync(b => Equals(b, "id", 3), RowDeleteMode.DeletionVector);
            await AssertConvertedV3Async(table, failures);
            await table.WriteAsync([Ids(100, 5)]);
            await AssertConvertedV3Async(table, failures);
            Assert.Equal([0L, 1, 2], (await IcebergAsync()).Metadata.Snapshots.Select(s => s.SequenceNumber));
        }
    }

    [Fact]
    public async Task AFileBackedDeletionVector_IsCopiedToPuffin_AsAnInlineOneIs()
    {
        var (table, failures) = await CreateV3Async();
        await using (table)
        {
            await table.WriteAsync([Ids(0, 10)]);
            var add = table.CurrentSnapshot.ActiveFiles.Values.Single();
            var dv = await new DeletionVectorWriter(_fs) { InlineThreshold = 0 }.CreateAsync([1L, 2, 7]);
            Assert.Equal("u", dv.StorageType);
            await StageAsync(table, "DELETE",
                new RemoveFile { Path = add.Path, DeletionTimestamp = 1, DataChange = true, Size = add.Size },
                add with { DeletionVector = dv, DataChange = true });
            await AssertConvertedV3Async(table, failures);

            var inline = await new DeletionVectorWriter(_fs).CreateAsync([1L, 2, 7, 8]);
            Assert.Equal("i", inline.StorageType);
            await StageAsync(table, "DELETE",
                new RemoveFile { Path = add.Path, DeletionTimestamp = 1, DataChange = true, Size = add.Size, DeletionVector = dv },
                add with { DeletionVector = inline, DataChange = true });
            await AssertConvertedV3Async(table, failures);
        }
    }

    [Fact]
    public async Task MissedCommits_WithDeletionVectors_AreReplayed_EachSnapshotWithItsVersionsLineage()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 20)]);                                                       // v1
            converter.On = false;
            await table.WriteAsync([Ids(100, 10)]);                                                     // v2
            await table.DeleteAsync(b => Equals(b, "id", 3), RowDeleteMode.DeletionVector);              // v3
            await table.DeleteAsync(b => Equals(b, "id", 4), RowDeleteMode.DeletionVector);              // v4
            await table.UpdateAsync(b => Equals(b, "id", 105), b => b, mode: RowDeleteMode.DeletionVector); // v5
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });           // v6
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Ids(200, 5)]);                                                      // v7
            await AssertConvertedV3Async(table, failures);

            Assert.Equal(IcebergFullConversionReason.None, results[^1].FullConversionReason);
            var metadata = (await IcebergAsync()).Metadata;
            Assert.Equal(["append", "append", "delete", "delete", "overwrite", "replace", "append"], Operations(metadata));
            await AssertEverySnapshotIsItsVersionAsync(table);
            foreach (var snapshot in metadata.Snapshots)
            {
                Assert.Equal(await DeltaLineageAsync(table, snapshot.SequenceNumber),
                    await IcebergLineageAsync(metadata, snapshot.SnapshotId));
            }
        }
    }

    [Fact]
    public async Task AFullConversion_KeepsWhatMatches_AndListsAgainWhatDoesNot()
    {
        var (converter, results) = Replaying(maxPendingCommits: 0);
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 20)]);
            await table.WriteAsync([Ids(100, 10)]);
            await table.DeleteAsync(b => Equals(b, "id", 3), RowDeleteMode.DeletionVector);
            await AssertConvertedV3Async(table, failures);
            await table.DeleteAsync(b => Equals(b, "id", 4), RowDeleteMode.DeletionVector);
            await AssertConvertedV3Async(table, failures);
            Assert.Equal(IcebergFullConversionReason.TooManyPendingCommits, results[^1].FullConversionReason);

            // Only the deletion vector changed: the data files stay as they were listed.
            var metadata = (await IcebergAsync()).Metadata;
            var last = metadata.Snapshots[^1];
            Assert.Equal("delete", last.Summary["operation"]);
            Assert.False(last.Summary.ContainsKey("added-data-files"));
            Assert.Equal("1", last.Summary["added-delete-files"]);
            Assert.Equal("1", last.Summary["removed-delete-files"]);

            // Nothing changed: no snapshot.
            int snapshots = metadata.Snapshots.Count;
            await table.SetDomainMetadataAsync("test.nothing", "{}");
            await AssertConvertedV3Async(table, failures);
            Assert.Equal(snapshots, (await IcebergAsync()).Metadata.Snapshots.Count);
        }
    }

    [Fact]
    public async Task AnotherWritersDeleteFile_IsRemoved_ByAFullConversion()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 10)]);
            await AssertConvertedV3Async(table, failures);

            // Another Iceberg writer deletes a row with its own deletion vector.
            await new Ice.FileSystemTables(_resolver).CommitWithRetryAsync(_location, async (m, ct) =>
                {
                    var plan = await new IceExpressions.TableScan(m, _resolver).PlanFilesAsync(ct);
                    var writer = new IceData.IcebergDeletionVectorWriter(m, _resolver);
                    writer.Delete(plan.Tasks.Single(), 5);
                    var written = await writer.CompleteAsync(ct);
                    return await IceData.RowDeltaExtensions.AddDeletes(new Ice.RowDelta(_resolver), written).ApplyAsync(m, ct);
                },
                null, default);

            await table.WriteAsync([Ids(100, 5)]);
            await AssertConvertedV3Async(table, failures);
            Assert.Equal(IcebergFullConversionReason.ReplayDiverged, results[^1].FullConversionReason);
        }
    }

    /// <summary>Spark's ALTER TABLE: IcebergCompatV3 and row tracking, with the files (of up to 10 rows) given row ids (a
    /// backfill).</summary>
    private async Task EnableV3Async(DeltaTable table)
    {
        var protocol = table.CurrentSnapshot.Protocol;
        var (rowIdName, rowVersionName) = RowTrackingConfig.GenerateMaterializedColumnNames();
        var configuration = table.CurrentSnapshot.Metadata.Configuration!.ToDictionary(e => e.Key, e => e.Value);
        configuration[Delta.IcebergCompat.EnableV3Key] = "true";
        configuration[RowTrackingConfig.EnableKey] = "true";
        configuration[RowTrackingConfig.MaterializedRowIdColumnNameKey] = rowIdName;
        configuration[RowTrackingConfig.MaterializedRowCommitVersionColumnNameKey] = rowVersionName;
        configuration[Delta.IcebergCompat.EnableV2Key] = "false";
        var upgrade = new List<DeltaAction>
        {
            protocol with
            {
                WriterFeatures = [.. protocol.WriterFeatures!, "rowTracking", "domainMetadata", "icebergCompatV3"],
            },
            table.CurrentSnapshot.Metadata with { Configuration = configuration },
        };
        long nextRowId = 0, version = table.CurrentSnapshot.Version + 1;
        foreach (var add in table.CurrentSnapshot.ActiveFiles.Values)
        {
            upgrade.Add(add with { DataChange = false, BaseRowId = nextRowId, DefaultRowCommitVersion = version });
            nextRowId += 10;
        }
        upgrade.Add(new DomainMetadata
        {
            Domain = RowTrackingConfig.DomainName,
            Configuration = "{\"rowIdHighWaterMark\":" + (nextRowId - 1).ToString(CultureInfo.InvariantCulture) + "}",
            Removed = false,
        });
        await StageAsync(table, "SET TBLPROPERTIES", [.. upgrade]);
    }

    [Fact]
    public async Task EnablingV3_OnAConvertedV2Table_UpgradesTheIcebergTable_AndListsItsFilesWithDeltasRowIds()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(converter: converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 10)]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal(2, (await IcebergAsync()).Metadata.FormatVersion);

            await EnableV3Async(table);
            Assert.All(table.CurrentSnapshot.ActiveFiles.Values, a => Assert.NotNull(a.BaseRowId));
            await table.WriteAsync([Ids(100, 5)]);
            await AssertConvertedV3Async(table, failures);
            Assert.Contains(results, r => r.FullConversionReason == IcebergFullConversionReason.RowTrackingEnabled);
        }
    }

    [Theory]
    [InlineData(100)] // each commit replayed
    [InlineData(0)]   // each commit converted in full
    public async Task ADeletionVector_RestoredInPlaceOfOneThatDeletesAsManyRows_ReplacesIt(int maxPendingCommits)
    {
        var (converter, results) = Replaying(maxPendingCommits);
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 20)]);                                                       // v1
            await table.DeleteAsync(b => Equals(b, "id", 3), RowDeleteMode.DeletionVector);              // v2: {3}
            await AssertConvertedV3Async(table, failures);
            await table.RestoreAsync(1);                                                                // v3: none
            await AssertConvertedV3Async(table, failures);
            await table.DeleteAsync(b => Equals(b, "id", 4), RowDeleteMode.DeletionVector);              // v4: {4}
            await AssertConvertedV3Async(table, failures);
            await table.RestoreAsync(2);                                                                // v5: {3} again
            await AssertConvertedV3Async(table, failures);
            Assert.All(results.Skip(1), r => Assert.Equal(
                maxPendingCommits == 0 ? IcebergFullConversionReason.TooManyPendingCommits : IcebergFullConversionReason.None,
                r.FullConversionReason));
        }
    }

    [Fact]
    public async Task AFullConversion_PassingOverAMissedAppendAndItsDelete_TakesNextRowIdPastTheirRowIds()
    {
        var (converter, results) = Replaying(maxPendingCommits: 0);
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            converter.On = false;
            await table.WriteAsync([Ids(0, 10)]);                                                       // row ids 0-9
            await table.DeleteAsync(Expressions.LessThan("id", LiteralValue.Of(10L)));                   // file removed
            converter.On = true;
            failures.Clear();
            await table.SetDomainMetadataAsync("test.nothing", "{}");
            Assert.Equal(IcebergFullConversionReason.TooManyPendingCommits, results[^1].FullConversionReason);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.Null(metadata.CurrentSnapshotId);
            Assert.Equal(10, metadata.NextRowId);
            await AssertConvertedV3Async(table, failures);
        }
    }

    [Fact]
    public async Task AV3IcebergTable_IsCreated_WithItsNextRowIdPastTheHighWaterMark()
    {
        var (converter, _) = Replaying();
        converter.On = false;
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 10)]);                                                       // row ids 0-9
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Ids(100, 5)]);                                                      // row ids 10-14
            await AssertConvertedV3Async(table, failures);

            // The table as created, before the conversion's snapshot.
            var created = (await IcebergAsync()).Metadata.MetadataLog[0].MetadataFile;
            var resolved = _resolver.Resolve(created);
            using var json = System.Text.Json.JsonDocument.Parse(await resolved.FileSystem.ReadAllBytesAsync(resolved.Path));
            Assert.False(json.RootElement.TryGetProperty("current-snapshot-id", out var current)
                && current.ValueKind == System.Text.Json.JsonValueKind.Number);
            Assert.Equal(15, json.RootElement.GetProperty("next-row-id").GetInt64());
        }
    }

    [Fact]
    public async Task ADeletionVector_InAnIcebergCompatV2Table_IsRefused_NotConvertedWithoutIt()
    {
        var (table, failures) = await CreateAsync();
        await using (table)
        {
            await table.WriteAsync([Ids(0, 10)]);
            await AssertConvertedAsync(table, failures);
            var add = table.CurrentSnapshot.ActiveFiles.Values.Single();
            var dv = await new DeletionVectorWriter(_fs).CreateAsync([1L, 2]);
            await StageAsync(table, "DELETE",
                new RemoveFile { Path = add.Path, DeletionTimestamp = 1, DataChange = true, Size = add.Size },
                add with { DeletionVector = dv, DataChange = true });

            var failure = Assert.Single(failures);
            Assert.IsType<NotSupportedException>(failure.Exception);
            Assert.Contains("deletion vector", failure.Exception.Message);
            Assert.Equal("1", (await IcebergAsync()).Metadata.Properties[IcebergUniversalFormatConverter.DeltaVersionProperty]);
        }
    }

    [Theory]
    [InlineData(false)] // the vector removed
    [InlineData(true)]  // the vector replaced by one that deletes fewer rows
    public async Task AFileListedAgainForItsLineage_LeavesItsOldDeletionVectorBehind(bool newVector)
    {
        var (converter, _) = Replaying(maxPendingCommits: 0);
        var (table, failures) = await CreateV3Async(converter);
        await using (table)
        {
            await table.WriteAsync([Ids(0, 10)]);
            await table.DeleteAsync(Expressions.LessThan("id", LiteralValue.Of(3L)), RowDeleteMode.DeletionVector);
            await AssertConvertedV3Async(table, failures);

            // The same file, with other row ids: Iceberg lists it again.
            var add = table.CurrentSnapshot.ActiveFiles.Values.Single();
            Assert.Equal(3, add.DeletionVector!.Cardinality);
            var vector = newVector ? await new DeletionVectorWriter(_fs).CreateAsync([5L]) : null;
            await StageAsync(table, "RESTORE",
                new RemoveFile
                {
                    Path = add.Path, DeletionTimestamp = 1, DataChange = true, Size = add.Size,
                    DeletionVector = add.DeletionVector,
                },
                add with { DeletionVector = vector, BaseRowId = 100, DataChange = true },
                new DomainMetadata
                {
                    Domain = RowTrackingConfig.DomainName, Configuration = "{\"rowIdHighWaterMark\":109}", Removed = false,
                });
            await AssertConvertedV3Async(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            var plan = await new IceExpressions.TableScan(metadata, _resolver).PlanFilesAsync();
            var task = Assert.Single(plan.Tasks);
            Assert.Equal(100, task.FirstRowId);
            Assert.Equal(newVector ? new[] { 1L } : System.Array.Empty<long>(), task.Deletes.Select(d => d.File.RecordCount).ToArray());
        }
    }
}
