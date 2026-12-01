// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Manifest;

/// <summary>
/// Lists the data and delete files of a table's current snapshot. Changes are committed with
/// <see cref="AppendFiles"/>, <see cref="OverwriteFiles"/> and <see cref="RowDelta"/>.
/// </summary>
public sealed class TableOperations
{
    private readonly ITableFileSystem _fs;

    /// <summary>
    /// Initializes a new instance that reads manifests at the absolute locations table metadata names, through
    /// <paramref name="resolver"/>.
    /// </summary>
    public TableOperations(StorageResolver resolver)
    {
        _fs = new LocationFileSystem(resolver);
    }

    /// <summary>
    /// List active data files (content = Data) in the current snapshot.
    /// </summary>
    public async ValueTask<IReadOnlyList<DataFile>> ListDataFilesAsync(
        TableMetadata metadata, CancellationToken ct = default)
    {
        return await ListFilesByContentAsync(metadata, FileContent.Data, ct)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// List delete files (position deletes + equality deletes) in the current snapshot.
    /// </summary>
    public async ValueTask<IReadOnlyList<DataFile>> ListDeleteFilesAsync(
        TableMetadata metadata, CancellationToken ct = default)
    {
        var pos = await ListFilesByContentAsync(metadata, FileContent.PositionDeletes, ct)
            .ConfigureAwait(false);
        var eq = await ListFilesByContentAsync(metadata, FileContent.EqualityDeletes, ct)
            .ConfigureAwait(false);
        return [.. pos, .. eq];
    }

    /// <summary>
    /// List all active file entries from manifests, grouped as data files and their applicable delete files.
    /// </summary>
    public async ValueTask<(IReadOnlyList<DataFile> DataFiles, IReadOnlyList<DataFile> DeleteFiles)> ScanFilesAsync(
        TableMetadata metadata, CancellationToken ct = default)
    {
        var dataFiles = await ListDataFilesAsync(metadata, ct).ConfigureAwait(false);
        var deleteFiles = await ListDeleteFilesAsync(metadata, ct).ConfigureAwait(false);
        return (dataFiles, deleteFiles);
    }

    // --- Internal helpers ---

    private async ValueTask<IReadOnlyList<DataFile>> ListFilesByContentAsync(
        TableMetadata metadata, FileContent contentType, CancellationToken ct)
    {
        var snapshot = metadata.CurrentSnapshotOrNull();
        metadata.ThrowIfDataInaccessible(snapshot);
        if (snapshot is null)
            return [];

        var manifestList = await ReadManifestListAsync(metadata, snapshot, ct).ConfigureAwait(false);
        var result = new List<DataFile>();

        foreach (var mle in manifestList)
        {
            var entries = await ReadManifestAsync(metadata, snapshot, mle, ct).ConfigureAwait(false);
            foreach (var entry in entries)
            {
                if (entry.Status != ManifestEntryStatus.Deleted && entry.DataFile.Content == contentType)
                    result.Add(entry.DataFile);
            }
        }

        return result;
    }

    private ValueTask<List<ManifestListEntry>> ReadManifestListAsync(
        TableMetadata metadata, Snapshot snapshot, CancellationToken ct) =>
        ManifestIO.ReadSnapshotManifestListAsync(_fs, metadata, snapshot, ct);

    private ValueTask<List<ManifestEntry>> ReadManifestAsync(
        TableMetadata metadata, Snapshot snapshot, ManifestListEntry manifest, CancellationToken ct) =>
        ManifestIO.ReadSnapshotManifestAsync(_fs, metadata, snapshot, manifest, ct);
}
