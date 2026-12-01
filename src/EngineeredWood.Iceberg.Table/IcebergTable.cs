// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// <para>An Iceberg table in a catalog, for writing rows to: <see cref="AppendAsync(IAsyncEnumerable{RecordBatch}, string?, CommitRetryOptions?, CancellationToken)"/>
/// writes them as data files with <see cref="IcebergDataFileWriter"/> and commits those with <see cref="AppendFiles"/>,
/// retrying after a concurrent commit.</para>
/// <para>The rows are written for the table as it is loaded when the append starts: its current schema and default
/// partition spec. A retry commits the same files to the newer table. In a v3 table the new rows take row ids from the
/// table's <c>next-row-id</c> as of the attempt that commits.</para>
/// <para>If the commit fails, the files written are left in place, uncommitted, for orphan-file removal (as Iceberg Java
/// leaves them).</para>
/// </summary>
public sealed class IcebergTable
{
    private readonly StorageResolver _resolver;

    /// <summary>Creates a writer's view of <paramref name="identifier"/> in <paramref name="catalog"/>.</summary>
    /// <param name="catalog">The catalog holding the table.</param>
    /// <param name="identifier">The table.</param>
    /// <param name="resolver">Resolves the table's locations, for data files, manifests and manifest lists.</param>
    public IcebergTable(ICatalog catalog, TableIdentifier identifier, StorageResolver resolver)
    {
        Catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
        Identifier = identifier ?? throw new ArgumentNullException(nameof(identifier));
        _resolver = resolver ?? throw new ArgumentNullException(nameof(resolver));
    }

    /// <summary>The catalog holding the table.</summary>
    public ICatalog Catalog { get; }

    /// <summary>The table.</summary>
    public TableIdentifier Identifier { get; }

    /// <summary>Loads the table as it is now.</summary>
    public Task<Table> LoadAsync(CancellationToken cancellationToken = default) =>
        Catalog.LoadTableAsync(Identifier, cancellationToken);

    /// <summary>Appends <paramref name="batches"/>' rows as one new <c>append</c> snapshot.</summary>
    /// <param name="batches">The rows, as batches of the table's schema (see <see cref="IcebergDataFileWriter"/>).</param>
    /// <param name="branch">The branch to commit to; <c>main</c> when null. A branch that does not exist is created
    /// from the current snapshot.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, and the data files it added.</returns>
    /// <exception cref="ArgumentException">The batches hold no rows: there is nothing to commit.</exception>
    public async Task<IcebergCommitResult> AppendAsync(
        IAsyncEnumerable<RecordBatch> batches, string? branch = null, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (batches is null) throw new ArgumentNullException(nameof(batches));

        var table = await LoadAsync(cancellationToken).ConfigureAwait(false);
        IReadOnlyList<DataFile> files;
        await using (var writer = new IcebergDataFileWriter(table.Metadata, _resolver))
        {
            await foreach (var batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
                await writer.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
            files = await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }
        if (files.Count == 0)
            throw new ArgumentException("The batches hold no rows: there is nothing to append.", nameof(batches));

        // Bound to the table the files were written for: their spec, even if another writer has changed the default
        // since, and no commit if the table was dropped and re-created while the rows were written.
        var append = new AppendFiles(_resolver).BasedOn(table.Metadata);
        foreach (var file in files)
            append.AppendFile(file);
        if (branch is not null)
            append.ToBranch(branch);

        var committed = await append.CommitAsync(Catalog, Identifier, retry, cancellationToken).ConfigureAwait(false);
        return new IcebergCommitResult(committed, append.SnapshotId, files);
    }

    /// <summary>Appends <paramref name="batches"/>' rows as one new <c>append</c> snapshot.</summary>
    /// <inheritdoc cref="AppendAsync(IAsyncEnumerable{RecordBatch}, string?, CommitRetryOptions?, CancellationToken)"/>
    public Task<IcebergCommitResult> AppendAsync(
        IEnumerable<RecordBatch> batches, string? branch = null, CommitRetryOptions? retry = null,
        CancellationToken cancellationToken = default)
    {
        if (batches is null) throw new ArgumentNullException(nameof(batches));
        return AppendAsync(ToAsync(batches), branch, retry, cancellationToken);
    }

    /// <summary>
    /// <para>Replaces the rows that match <paramref name="filter"/> with <paramref name="batches"/>' rows, in one snapshot:
    /// <see cref="OverwriteFiles.OverwriteByRowFilter"/> removes every data file whose rows all match, and the new rows
    /// are added as data files. Spark's <c>INSERT OVERWRITE</c> and <c>DataFrameWriterV2.overwrite</c> commit the same
    /// way. A data file the filter matches only in part fails the commit with <see cref="CommitValidationException"/>;
    /// overwrite by a filter its files' partitions decide, such as an identity partition's value.</para>
    /// <para>With no <paramref name="isolation"/>, as Spark by default, nothing is checked against other writers: a retry
    /// overwrites what the filter matches at that point, including rows another writer appended meanwhile. With one,
    /// the commit is checked against every snapshot since the one loaded when the overwrite started
    /// (<see cref="OverwriteFiles.ValidateFromSnapshot"/>), as Spark's <c>isolation-level</c> write option asks.</para>
    /// </summary>
    /// <param name="filter">The rows to replace, naming columns of the table's current schema.</param>
    /// <param name="batches">The new rows; none makes the overwrite a delete.</param>
    /// <param name="isolation">The conflict checks, or null for none.</param>
    /// <param name="branch">The branch to commit to; <c>main</c> when null.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, and the data files it added.</returns>
    /// <exception cref="CommitValidationException">A file matches only in part, or a conflict check failed.</exception>
    public async Task<IcebergCommitResult> OverwriteAsync(
        Predicate filter, IAsyncEnumerable<RecordBatch> batches, IsolationLevel? isolation = null, string? branch = null,
        CommitRetryOptions? retry = null, CancellationToken cancellationToken = default)
    {
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        if (batches is null) throw new ArgumentNullException(nameof(batches));

        var table = await LoadAsync(cancellationToken).ConfigureAwait(false);
        IReadOnlyList<DataFile> files;
        await using (var writer = new IcebergDataFileWriter(table.Metadata, _resolver))
        {
            await foreach (var batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
                await writer.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
            files = await writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }

        var overwrite = new OverwriteFiles(_resolver).BasedOn(table.Metadata).OverwriteByRowFilter(filter);
        foreach (var file in files)
            overwrite.AddFile(file);
        if (branch is not null)
            overwrite.ToBranch(branch);
        if (isolation is { } level)
        {
            if (Head(table.Metadata, branch) is { } read)
                overwrite.ValidateFromSnapshot(read);
            overwrite.WithIsolation(level);
        }

        var committed = await overwrite.CommitAsync(Catalog, Identifier, retry, cancellationToken).ConfigureAwait(false);
        return new IcebergCommitResult(committed, overwrite.SnapshotId, files);
    }

    /// <inheritdoc cref="OverwriteAsync(Predicate, IAsyncEnumerable{RecordBatch}, IsolationLevel?, string?, CommitRetryOptions?, CancellationToken)"/>
    public Task<IcebergCommitResult> OverwriteAsync(
        Predicate filter, IEnumerable<RecordBatch> batches, IsolationLevel? isolation = null, string? branch = null,
        CommitRetryOptions? retry = null, CancellationToken cancellationToken = default)
    {
        if (batches is null) throw new ArgumentNullException(nameof(batches));
        return OverwriteAsync(filter, ToAsync(batches), isolation, branch, retry, cancellationToken);
    }

    /// <summary>
    /// Deletes the data files whose rows all match <paramref name="filter"/>, in one <c>delete</c> snapshot
    /// (<see cref="DeleteFiles.DeleteFromRowFilter"/>), as Spark deletes when a DELETE's condition covers whole files. A
    /// data file the filter matches only in part fails the commit with <see cref="CommitValidationException"/>. A retry
    /// evaluates the filter again, so matching rows another writer appended meanwhile are deleted too.
    /// </summary>
    /// <param name="filter">The rows to delete, naming columns of the table's current schema.</param>
    /// <param name="branch">The branch to commit to; <c>main</c> when null.</param>
    /// <param name="retry">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The committed table, the new snapshot's id, and no added files.</returns>
    public async Task<IcebergCommitResult> DeleteAsync(
        Predicate filter, string? branch = null, CommitRetryOptions? retry = null, CancellationToken cancellationToken = default)
    {
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        var table = await LoadAsync(cancellationToken).ConfigureAwait(false);
        var delete = new DeleteFiles(_resolver).BasedOn(table.Metadata).DeleteFromRowFilter(filter);
        if (branch is not null)
            delete.ToBranch(branch);
        var committed = await delete.CommitAsync(Catalog, Identifier, retry, cancellationToken).ConfigureAwait(false);
        return new IcebergCommitResult(committed, delete.SnapshotId, []);
    }

    /// <summary>The snapshot a change to <paramref name="branch"/> reads: its head, or the current snapshot for
    /// <c>main</c> or a branch that does not exist yet.</summary>
    private static long? Head(TableMetadata metadata, string? branch) =>
        branch is not null && branch != SnapshotRefs.MainBranch && metadata.Refs.TryGetValue(branch, out var r)
            ? r.SnapshotId
            : metadata.CurrentSnapshotId;

    private static async IAsyncEnumerable<RecordBatch> ToAsync(
        IEnumerable<RecordBatch> batches, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        foreach (var batch in batches)
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return batch;
        }
        await Task.CompletedTask.ConfigureAwait(false);
    }
}

/// <summary>What a commit through <see cref="IcebergTable"/> did.</summary>
/// <param name="Table">The table as committed, which a further commit can build on.</param>
/// <param name="SnapshotId">The id of the snapshot the commit added.</param>
/// <param name="AddedFiles">The data files the commit added.</param>
public sealed record IcebergCommitResult(Table Table, long SnapshotId, IReadOnlyList<DataFile> AddedFiles);
