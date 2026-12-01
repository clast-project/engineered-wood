// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests.Lineage;

/// <summary>
/// <para>Commits for tests about something else (scans, deletes, time travel), which change metadata without a
/// catalog: each method builds the producer a caller would (<see cref="AppendFiles"/>, <see cref="OverwriteFiles"/>,
/// <see cref="RowDelta"/>), applies it, and checks the result with <see cref="LineageValidator"/>, as
/// <see cref="ValidatingCatalog"/> checks a catalog commit. Listing goes to <see cref="TableOperations"/>.</para>
/// <para>Tests of the producers themselves use them directly.</para>
/// </summary>
internal sealed class TestTableOps(StorageResolver resolver)
{
    private readonly TableOperations _list = new(resolver);

    public StorageResolver Resolver { get; } = resolver;

    /// <summary>A fast append of <paramref name="files"/>.</summary>
    public ValueTask<TableMetadata> AppendFilesAsync(TableMetadata current, IReadOnlyList<DataFile> files, CancellationToken ct = default)
    {
        var append = new AppendFiles(Resolver);
        foreach (var file in files)
            append.AppendFile(file);
        return ApplyAsync(append, current, ct);
    }

    /// <summary>A row delta that adds <paramref name="deleteFiles"/>.</summary>
    public ValueTask<TableMetadata> AppendDeleteFilesAsync(TableMetadata current, IReadOnlyList<DataFile> deleteFiles, CancellationToken ct = default)
    {
        var delta = new RowDelta(Resolver);
        foreach (var file in deleteFiles)
            delta.AddDeletes(file);
        return ApplyAsync(delta, current, ct);
    }

    /// <summary>
    /// Removes <paramref name="filesToDelete"/> and adds <paramref name="filesToAdd"/>: an <see cref="OverwriteFiles"/>
    /// when only data files are involved, and a <see cref="RowDelta"/> when a delete file is removed or added.
    /// </summary>
    public ValueTask<TableMetadata> OverwriteFilesAsync(
        TableMetadata current, IReadOnlyList<DataFile> filesToDelete, IReadOnlyList<DataFile> filesToAdd, CancellationToken ct = default)
    {
        if (filesToDelete.Concat(filesToAdd).All(f => f.Content == FileContent.Data))
        {
            var overwrite = new OverwriteFiles(Resolver);
            foreach (var file in filesToDelete)
                overwrite.DeleteFile(file);
            foreach (var file in filesToAdd)
                overwrite.AddFile(file);
            return ApplyAsync(overwrite, current, ct);
        }

        var delta = new RowDelta(Resolver);
        foreach (var file in filesToDelete)
        {
            if (file.Content == FileContent.Data) delta.RemoveRows(file);
            else delta.RemoveDeletes(file);
        }
        foreach (var file in filesToAdd)
        {
            if (file.Content == FileContent.Data) delta.AddRows(file);
            else delta.AddDeletes(file);
        }
        return ApplyAsync(delta, current, ct);
    }

    public ValueTask<IReadOnlyList<DataFile>> ListDataFilesAsync(TableMetadata metadata, CancellationToken ct = default) =>
        _list.ListDataFilesAsync(metadata, ct);

    public ValueTask<IReadOnlyList<DataFile>> ListDeleteFilesAsync(TableMetadata metadata, CancellationToken ct = default) =>
        _list.ListDeleteFilesAsync(metadata, ct);

    public ValueTask<(IReadOnlyList<DataFile> DataFiles, IReadOnlyList<DataFile> DeleteFiles)> ScanFilesAsync(
        TableMetadata metadata, CancellationToken ct = default) =>
        _list.ScanFilesAsync(metadata, ct);

    /// <summary>Applies <paramref name="producer"/> to <paramref name="current"/> and validates the result's lineage.</summary>
    public async ValueTask<TableMetadata> ApplyAsync(SnapshotProducer producer, TableMetadata current, CancellationToken ct = default)
    {
        var updated = await producer.ApplyAsync(current, ct).ConfigureAwait(false);
        await LineageValidator.ValidateAsync(Resolver, current, updated).ConfigureAwait(false);
        return updated;
    }
}
