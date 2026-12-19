// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// Where a run of a batch's rows was written by a <see cref="DeltaDataFileWriter"/>: consecutive rows of the batch,
/// at consecutive positions of one data file. A batch's runs come in order and cover its rows exactly, so its row
/// <c>i</c> is in the run whose rows include it, counting the runs' <see cref="RowCount"/>s from the batch's start.
/// </summary>
/// <param name="RelativePath">The data file, relative to the table root, as <see cref="WrittenDataFile.RelativePath"/>
/// names it: the key <see cref="RowSelection.ByPath"/> takes for the file once it is committed, to delete these rows
/// by deletion vector.</param>
/// <param name="FirstRowPosition">The position in the file of the run's first row, counted from 0: the position a
/// deletion vector names it by.</param>
/// <param name="RowCount">The rows in the run.</param>
public readonly record struct DataFilePlacement(string RelativePath, long FirstRowPosition, int RowCount);

/// <summary>
/// Streams an append into a <see cref="DeltaTransaction"/> one batch at a time, without holding the batches: opened by
/// <see cref="DeltaTransaction.OpenDataFileWriter"/>, it writes the rows to data files as they come and reports, for
/// each batch, which file and position each of its rows went to (#1232).
///
/// <para>The files roll at <see cref="DeltaTableOptions.TargetFileSize"/> and row groups span batches, as
/// <see cref="DeltaTransaction.WriteAsync"/>'s do: how the caller sizes its batches does not decide how the files are
/// cut. With the built-in Parquet writer each batch is encoded as it is added, so the writer holds only the open row
/// group's pages, not the batch. A host <see cref="IDataFileWriter"/> is handed each file's batches whole, so under one
/// the writer holds a file's batches until the file is written, and they must stay readable until then.</para>
///
/// <para>Each batch is checked as <see cref="DeltaTransaction.WriteAsync"/> checks it before any of it is written:
/// its columns against the table schema, its NOT NULL columns, and the table's CHECK constraints and invariants, with
/// generated columns computed. A batch refused there writes nothing and leaves the writer usable. A failure while
/// writing ends the writer: every later call but <see cref="DisposeAsync"/> throws.</para>
///
/// <para>The files are the transaction's. <see cref="CompleteAsync(CancellationToken)"/> closes the last one and stages the adds of all of
/// them, and the transaction commits them or, aborted or disposed, deletes them, as it does
/// <see cref="DeltaTransaction.WriteAsync"/>'s. Disposing the writer without completing it deletes the files it wrote
/// and stages nothing, and the transaction can go on. While the writer is open the transaction stages nothing else and
/// does not commit; aborting it disposes the writer first.</para>
///
/// <para>Only an unpartitioned table, and not one with IcebergCompat. On a table with identity columns the caller
/// supplies their values (<see cref="DeltaTable.GenerateIdentityValues"/>), as for
/// <see cref="DeltaTable.WriteDataFilesAsync"/>, and hands the marks they leave to
/// <see cref="CompleteAsync(IReadOnlyDictionary{string, long}, CancellationToken)"/>, which stages them. Not
/// thread-safe: one caller adds at a time.</para>
/// </summary>
public sealed class DeltaDataFileWriter : IAsyncDisposable
{
    private readonly DeltaTransaction _transaction;
    private readonly DeltaTable.StreamedAppend _append;
    // The files this writer has written, each recorded before its first byte. They pass to the transaction's ledger
    // when they are staged; until then this writer deletes them if it is disposed unstaged.
    private readonly WrittenFileLedger _written = new();
    private readonly RollingDataFileWriter _files;
    private long _rows;
    private Exception? _fault;
    private bool _completed;
    private bool _disposed;

    internal DeltaDataFileWriter(DeltaTransaction transaction, DeltaTable.StreamedAppend append)
    {
        _transaction = transaction;
        _append = append;
        _files = append.NewFileWriter(_written);
    }

    /// <summary>The rows added so far.</summary>
    public long RowsWritten => _rows;

    /// <summary>
    /// Writes <paramref name="batch"/>'s rows, after those added before, and reports where they went. Rows may wait in
    /// the open row group (or, under a host writer, the open file) until later rows fill it, but their file and
    /// position are fixed when this returns.
    /// </summary>
    /// <returns>Runs of the batch's rows, in order, covering every row: one per file the batch's rows went to. Empty for
    /// an empty batch.</returns>
    /// <exception cref="InvalidOperationException">The writer was completed, an earlier write failed, or the
    /// transaction is no longer open.</exception>
    public async ValueTask<IReadOnlyList<DataFilePlacement>> AddAsync(
        RecordBatch batch, CancellationToken cancellationToken = default)
    {
        EnsureUsable();
        if (batch is null)
            throw new ArgumentNullException(nameof(batch));

        // Checked whole before anything is written: a refused batch leaves the writer as it was.
        var prepared = _append.Prepare(batch);
        if (prepared is not { } rows)
            return [];

        var placements = new List<DataFilePlacement>(1);
        try
        {
            await _files.AddAsync(rows.Write, rows.Stats, cancellationToken, placements: placements)
                .ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }
        _rows += batch.Length;
        return placements;
    }

    /// <summary>
    /// Closes the last file and stages the adds of every file written, on the transaction that opened this writer,
    /// which can then stage more or commit. Returns the files, in the order written.
    /// </summary>
    /// <exception cref="InvalidOperationException">The writer was completed already, an earlier write failed, or the
    /// transaction is no longer open; or the table has identity columns and rows were written, whose high-water marks
    /// must be given to the other overload.</exception>
    public ValueTask<IReadOnlyList<WrittenDataFile>> CompleteAsync(CancellationToken cancellationToken = default)
    {
        EnsureUsable();
        if (_append.HasIdentityColumns && _rows > 0)
        {
            throw new InvalidOperationException(
                "The table has identity columns, and the values written must advance their high-water marks or a "
                + "later write reuses them. Pass the marks GenerateIdentityValues returned to "
                + "CompleteAsync(identityHighWaterMarks).");
        }
        return CompleteCoreAsync(identityHighWaterMarks: null, cancellationToken);
    }

    /// <summary>
    /// As <see cref="CompleteAsync(CancellationToken)"/>, for a table with identity columns whose values the caller
    /// generated (<see cref="DeltaTable.GenerateIdentityValues"/>): also stages the marks those values leave, as the
    /// <c>metaData</c> action a committing write would, so a later write continues from them. A later append on the
    /// same transaction continues from them too.
    /// </summary>
    /// <param name="identityHighWaterMarks">Each identity column's high-water mark after the values written, by column
    /// name: the last marks <see cref="DeltaTable.GenerateIdentityValues"/> returned for them.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="ArgumentException">A mark names a column that is not an identity column, or the writer was
    /// not opened with <c>identityValuesPreGenerated</c>.</exception>
    public ValueTask<IReadOnlyList<WrittenDataFile>> CompleteAsync(
        IReadOnlyDictionary<string, long> identityHighWaterMarks, CancellationToken cancellationToken = default)
    {
        EnsureUsable();
        if (identityHighWaterMarks is null)
            throw new ArgumentNullException(nameof(identityHighWaterMarks));
        if (!_append.IdentityValuesPreGenerated)
        {
            throw new ArgumentException(
                "Identity high-water marks are for a writer opened with identityValuesPreGenerated.",
                nameof(identityHighWaterMarks));
        }
        _append.ThrowIfNotIdentityColumns(identityHighWaterMarks.Keys, nameof(identityHighWaterMarks));
        return CompleteCoreAsync(identityHighWaterMarks, cancellationToken);
    }

    private async ValueTask<IReadOnlyList<WrittenDataFile>> CompleteCoreAsync(
        IReadOnlyDictionary<string, long>? identityHighWaterMarks, CancellationToken cancellationToken)
    {
        IReadOnlyList<RolledDataFile> rolled;
        try
        {
            rolled = await _files.CompleteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }

        var files = new List<WrittenDataFile>(rolled.Count);
        foreach (var file in rolled)
            files.Add(new WrittenDataFile(file.FileName, file.Size, file.Rows, PartitionValues: null, file.Stats));

        // Refused staging leaves the files this writer's, which DisposeAsync then deletes.
        await _transaction.StageDataFileWriterAsync(this, _append, files, _written, identityHighWaterMarks, cancellationToken)
            .ConfigureAwait(false);
        _completed = true;
        return files;
    }

    /// <summary>
    /// Ends the writer. Without <see cref="CompleteAsync(CancellationToken)"/> its files are deleted, the open one abandoned unpublished,
    /// and nothing is staged; after it, this does nothing. Best-effort, like <see cref="DeltaTransaction.AbortAsync"/>:
    /// a delete that fails is not reported, and the file is left for VACUUM.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;
        _disposed = true;
        try
        {
            await _files.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            _transaction.DataFileWriterClosed(this);
            if (!_completed)
                await _append.DeleteWrittenFilesAsync(_written).ConfigureAwait(false);
        }
    }

    private void EnsureUsable()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(DeltaDataFileWriter));
        if (_completed)
            throw new InvalidOperationException("This data-file writer has been completed: its files are staged.");
        if (_fault is not null)
        {
            throw new InvalidOperationException(
                "An earlier write of this data-file writer failed, and its open file may not hold every row reported "
                + "for it. Dispose the writer to delete its files.", _fault);
        }
        _transaction.EnsureDataFileWriterUsable(this);
    }
}
