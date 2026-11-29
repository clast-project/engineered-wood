// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// <para>Appends data files to a v3 table as a lineage-aware v3 writer does, for tests about something other than
/// the append: deletion vectors, geo columns, encryption. EW refuses to add rows to a v3 table until it assigns
/// lineage itself (#1034, #955).</para>
///
/// <para>It follows the spec's row-lineage example. The new files go in one manifest as ADDED entries with no
/// <c>first_row_id</c>. In the manifest list, that manifest, and any carried data manifest without one, gets a
/// <c>first_row_id</c> from the table's <c>next-row-id</c>, taking as many ids as it has added and existing rows.
/// The snapshot records <c>first-row-id</c> and <c>added-rows</c>, and <c>next-row-id</c> moves past the ids taken.
/// Partition summaries are left out, which a reader takes as "unknown". When #955 lands, tests append through
/// <see cref="TableOperations"/> and this goes away.</para>
/// </summary>
internal static class V3TestWriter
{
    public static async Task<TableMetadata> AppendAsync(StorageResolver resolver, TableMetadata current, IReadOnlyList<DataFile> files)
    {
        if (current.FormatVersion != 3 || current.NextRowId is not { } firstRowId)
            throw new ArgumentException("Expected a format-version 3 table with a next-row-id.", nameof(current));

        var fs = new LocationFileSystem(resolver);
        long snapshotId = SnapshotIdFactory.Generate();
        long sequenceNumber = current.LastSequenceNumber + 1;
        string metadataDir = StorageLocation.Parse(current.Location).Combine("metadata").ToString();
        var parent = current.CurrentSnapshotOrNull();

        string manifestPath = $"{metadataDir}/{Guid.NewGuid():N}.avro";
        var entries = files.Select(f => new ManifestEntry { Status = ManifestEntryStatus.Added, SnapshotId = snapshotId, DataFile = f }).ToList();
        long manifestLength = await ManifestIO.WriteManifestAsync(
            fs, manifestPath, entries, ManifestWriteOptions.For(current, current.DefaultSpecId, ManifestContent.Data));

        var manifests = parent is null ? new List<ManifestListEntry>() : await ManifestIO.ReadManifestListAsync(fs, parent.ManifestList);
        long addedRows = files.Sum(f => f.RecordCount);
        manifests.Add(new ManifestListEntry
        {
            ManifestPath = manifestPath,
            ManifestLength = manifestLength,
            PartitionSpecId = current.DefaultSpecId,
            Content = ManifestContent.Data,
            SequenceNumber = sequenceNumber,
            MinSequenceNumber = sequenceNumber,
            AddedSnapshotId = snapshotId,
            AddedDataFilesCount = files.Count,
            ExistingDataFilesCount = 0,
            DeletedDataFilesCount = 0,
            AddedRowsCount = addedRows,
            ExistingRowsCount = 0,
            DeletedRowsCount = 0,
        });

        long nextRowId = firstRowId;
        for (int i = 0; i < manifests.Count; i++)
        {
            if (manifests[i].Content != ManifestContent.Data || manifests[i].FirstRowId is not null)
                continue;
            manifests[i] = manifests[i] with { FirstRowId = nextRowId };
            nextRowId += manifests[i].AddedRowsCount!.Value + manifests[i].ExistingRowsCount!.Value;
        }

        string manifestList = $"{metadataDir}/snap-{snapshotId}.avro";
        await ManifestIO.WriteManifestListAsync(fs, manifestList, manifests, new ManifestListWriteOptions
        {
            FormatVersion = 3,
            SnapshotId = snapshotId,
            ParentSnapshotId = parent?.SnapshotId,
            SequenceNumber = sequenceNumber,
            FirstRowId = firstRowId,
        });

        long priorTotal = parent is null ? 0 : long.Parse(parent.Summary["total-records"]);
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var snapshot = new Snapshot(
            SnapshotId: snapshotId,
            ParentSnapshotId: parent?.SnapshotId,
            SequenceNumber: sequenceNumber,
            TimestampMs: now,
            ManifestList: manifestList,
            Summary: new Dictionary<string, string>
            {
                ["operation"] = "append",
                ["added-data-files"] = files.Count.ToString(),
                ["added-records"] = addedRows.ToString(),
                ["total-records"] = (priorTotal + addedRows).ToString(),
            },
            SchemaId: current.CurrentSchemaId,
            FirstRowId: firstRowId,
            AddedRows: nextRowId - firstRowId);

        return SnapshotRefs.SyncMainBranch(current with
        {
            LastSequenceNumber = sequenceNumber,
            LastUpdatedMs = now,
            CurrentSnapshotId = snapshotId,
            Snapshots = [.. current.Snapshots, snapshot],
            SnapshotLog = [.. current.SnapshotLog, new SnapshotLogEntry(now, snapshotId)],
            NextRowId = nextRowId,
        });
    }
}
