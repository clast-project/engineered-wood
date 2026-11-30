// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Arrow;
using EngineeredWood.IO;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Parquet;

/// <summary>One Parquet file a <see cref="RollingParquetWriter"/> wrote and closed.</summary>
/// <param name="Path">The path the file was created at, as the writer's path factory gave it.</param>
/// <param name="Size">The file's size in bytes.</param>
/// <param name="Rows">The rows written to the file.</param>
/// <param name="Schema">The Arrow schema of the batches the file holds.</param>
/// <param name="Metadata">The footer the writer wrote (<see cref="ParquetFileWriter.WrittenMetadata"/>): row groups and
/// per-column statistics, sizes and counts, from which a table format can derive its own file statistics.</param>
public sealed record RolledParquetFile(
    string Path, long Size, long Rows, Apache.Arrow.Schema Schema, FileMetaData Metadata);

/// <summary>
/// <para>Writes a stream of Arrow batches to as few Parquet files as a target file size allows, however the batches
/// happen to be sized. Table formats use it to write a partition's rows: Delta Lake, and Iceberg.</para>
///
/// <para>Each batch is handed to <see cref="ParquetFileWriter"/> as it comes, which encodes it into the open row
/// group's pages and cuts row groups itself, at <see cref="ParquetWriteOptions.RowGroupMaxRows"/> rows or
/// <see cref="ParquetWriteOptions.RowGroupMaxBytes"/> of estimated encoded bytes. Nothing of a batch is held once it
/// is written, only the open row group's compressed pages. After each row group the file's actual size is checked,
/// and at or past the target the file is closed and the next rows start a new one. A file can therefore overshoot the
/// target by up to one row group, as Spark's and delta-rs's can.</para>
///
/// <para>A batch whose Arrow layout (column names, order, types and nullability at every depth) differs from the open
/// file's starts a new file: a Parquet file has one schema. Field metadata may differ.</para>
///
/// <para>Each file's path comes from the path factory when its first rows are written, before its first byte, so a
/// caller that records paths there for cleanup finds a file whose write failed part-way. Disposing without
/// <see cref="CompleteAsync"/> abandons the open file, unpublished.</para>
///
/// <para>A failed write, flush or close <b>faults</b> the writer, including one that is cancelled or whose callback
/// throws. The Parquet writer discards the open row group on such a failure, rows of earlier batches included, so the
/// open file no longer holds every row reported for it. Every later call except <see cref="DisposeAsync"/> then throws
/// <see cref="InvalidOperationException"/>, and nothing more is published. Disposing abandons the open file. After
/// disposal every call throws <see cref="ObjectDisposedException"/>.</para>
///
/// <para>Not thread-safe: one caller writes at a time.</para>
/// </summary>
public sealed class RollingParquetWriter : IAsyncDisposable
{
    private readonly ITableFileSystem _fs;
    private readonly Func<string> _nextPath;
    private readonly ParquetWriteOptions _options;
    private readonly long _targetFileSize;
    private readonly Func<RolledParquetFile, CancellationToken, ValueTask>? _fileClosed;
    private readonly bool _retainFiles;
    private readonly List<RolledParquetFile> _files = new();

    // The file being filled. Its Parquet writer is opened by its first rows.
    private string? _path;
    private ISequentialFile? _file;
    private ParquetFileWriter? _writer;
    private Apache.Arrow.Schema? _fileSchema;
    private long _fileRows;

    private Exception? _fault;
    private bool _disposed;

    /// <summary>Creates a writer that has written nothing yet.</summary>
    /// <param name="fs">Where the files are created.</param>
    /// <param name="nextPath">Gives the path of each new file, called once per file before its first byte.</param>
    /// <param name="options">The Parquet writer's options, for every file; <see langword="null"/> for the defaults.</param>
    /// <param name="targetFileSize">The size in bytes at or past which a file is closed, checked between row groups.</param>
    /// <param name="fileClosed">Called with each file once it is closed and published, before any further rows are
    /// written; for a caller that finishes per-file statistics there.</param>
    /// <param name="retainFiles">Whether to keep each closed file, footer included, for <see cref="Files"/> and
    /// <see cref="CompleteAsync"/>. A caller that takes what it needs in <paramref name="fileClosed"/> passes
    /// <see langword="false"/>, so a long write does not hold every file's footer until it ends.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="targetFileSize"/> is not positive.</exception>
    public RollingParquetWriter(
        ITableFileSystem fs,
        Func<string> nextPath,
        ParquetWriteOptions? options,
        long targetFileSize,
        Func<RolledParquetFile, CancellationToken, ValueTask>? fileClosed = null,
        bool retainFiles = true)
    {
        if (targetFileSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(targetFileSize), targetFileSize, "The target file size must be positive.");
        _fs = fs ?? throw new ArgumentNullException(nameof(fs));
        _nextPath = nextPath ?? throw new ArgumentNullException(nameof(nextPath));
        _options = options ?? ParquetWriteOptions.Default;
        _targetFileSize = targetFileSize;
        _fileClosed = fileClosed;
        _retainFiles = retainFiles;
    }

    /// <summary>Every file written and closed so far, in order; empty when the writer was created not to retain
    /// them.</summary>
    public IReadOnlyList<RolledParquetFile> Files => _files;

    /// <summary>Whether a file is open: rows have been written to it and it is not yet closed.</summary>
    public bool HasOpenFile => _writer is not null && _fileRows > 0;

    /// <summary>The estimated encoded bytes of the open row group (<see cref="ParquetFileWriter.OpenRowGroupBytes"/>),
    /// which <see cref="FlushRowGroupAsync"/> writes out.</summary>
    public long OpenRowGroupBytes => _writer?.OpenRowGroupBytes ?? 0;

    /// <summary>Writes a batch to the open file, or to new files as the open one fills.</summary>
    public ValueTask WriteAsync(RecordBatch batch, CancellationToken cancellationToken = default) =>
        WriteAsync(batch, rowsWritten: null, cancellationToken);

    /// <summary>
    /// Writes a batch to the open file, or to new files as the open one fills, reporting which of its rows went into
    /// which file.
    /// </summary>
    /// <param name="batch">The rows to write.</param>
    /// <param name="rowsWritten">Called with each run of the batch's rows (offset, count) as it is written to the open
    /// file. Runs are reported in order, and a file is closed (and <c>fileClosed</c> called) only after every run
    /// written to it has been reported.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async ValueTask WriteAsync(
        RecordBatch batch, Action<int, int>? rowsWritten, CancellationToken cancellationToken = default)
    {
        if (batch is null) throw new ArgumentNullException(nameof(batch));
        ThrowIfUnusable();
        if (batch.Length == 0)
            return;

        try
        {
            if (_fileSchema is not null && !ArrowTypeEquality.SameLayout(_fileSchema.FieldsList, batch.Schema.FieldsList))
                await CloseFileCoreAsync(cancellationToken).ConfigureAwait(false);

            // The Parquet writer cuts row groups, by rows and by encoded bytes, splitting the batch where one fills; it
            // stops at each, so the file's size is checked between row groups and a full file is closed there.
            int offset = 0;
            while (offset < batch.Length)
            {
                var writer = await OpenWriterAsync(cancellationToken).ConfigureAwait(false);
                // The whole batch and where to go on from, not the rest as a slice: the writer prepares only the rows
                // each call takes, so a batch spanning many row groups is not prepared again for every one (#939 review).
                int rows = await writer.WriteBatchUntilRowGroupAsync(batch, offset, cancellationToken).ConfigureAwait(false);
                // None when rows the writer held from earlier batches filled a row group first (#941).
                if (rows > 0)
                {
                    _fileSchema ??= batch.Schema;
                    _fileRows += rows;
                    rowsWritten?.Invoke(offset, rows);
                }
                offset += rows;

                // Only between row groups: the file holds its header from the first rows on.
                if (writer.OpenRowGroupRows == 0 && _file!.Position >= _targetFileSize)
                    await CloseFileCoreAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }
    }

    /// <summary>
    /// Writes the open row group now, before it is full, and closes the file if that takes it to the target; for a
    /// caller that holds several writers and bounds the memory of all of them.
    /// </summary>
    public async ValueTask FlushRowGroupAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfUnusable();
        if (_writer is null || _writer.OpenRowGroupRows == 0)
            return;
        try
        {
            await _writer.FlushRowGroupAsync(cancellationToken).ConfigureAwait(false);
            if (_file!.Position >= _targetFileSize)
                await CloseFileCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }
    }

    /// <summary>
    /// Writes what is pending and closes the open file, so the next rows start a new one; also for a caller that
    /// bounds how many files its writers hold open.
    /// </summary>
    /// <returns>The file closed, or <see langword="null"/> when none was open.</returns>
    public async ValueTask<RolledParquetFile?> CloseFileAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfUnusable();
        try
        {
            return await CloseFileCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }
    }

    /// <summary>Writes what is pending and closes the last file. Returns every file written, in order: empty when the
    /// writer was created not to retain them.</summary>
    public async ValueTask<IReadOnlyList<RolledParquetFile>> CompleteAsync(CancellationToken cancellationToken = default)
    {
        await CloseFileAsync(cancellationToken).ConfigureAwait(false);
        return _files;
    }

    /// <summary>Abandons the open file, unpublished. Files already closed stay. Later calls throw
    /// <see cref="ObjectDisposedException"/>.</summary>
    public ValueTask DisposeAsync()
    {
        if (_disposed)
            return default;
        _disposed = true;
        _fileSchema = null;
        _fileRows = 0;
        return DisposeOpenFileAsync();
    }

    private void ThrowIfUnusable()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RollingParquetWriter));
        if (_fault is not null)
            throw new InvalidOperationException(
                "An earlier write, flush or close failed, and may have discarded rows of the open file; dispose the " +
                "writer to abandon it.", _fault);
    }

    private async ValueTask<RolledParquetFile?> CloseFileCoreAsync(CancellationToken cancellationToken)
    {
        // A writer opened by a write that then failed holds no rows: it is left to DisposeAsync, unpublished.
        if (_writer is null || _fileRows == 0)
            return null;

        // CloseAsync writes the open row group and the footer, and publishes the file before Position is read.
        await _writer.CloseAsync(cancellationToken).ConfigureAwait(false);
        var closed = new RolledParquetFile(
            _path!, _file!.Position, _fileRows, _fileSchema!,
            _writer.WrittenMetadata ?? throw new InvalidOperationException("The Parquet writer closed without a footer."));
        await DisposeOpenFileAsync().ConfigureAwait(false);
        _fileSchema = null;
        _fileRows = 0;

        if (_retainFiles)
            _files.Add(closed);
        if (_fileClosed is not null)
            await _fileClosed(closed, cancellationToken).ConfigureAwait(false);
        return closed;
    }

    private async ValueTask<ParquetFileWriter> OpenWriterAsync(CancellationToken cancellationToken)
    {
        if (_writer is null)
        {
            _path = _nextPath();
            _file = await _fs.CreateAsync(_path, cancellationToken: cancellationToken).ConfigureAwait(false);
            _writer = new ParquetFileWriter(_file, ownsFile: false, _options);
        }
        return _writer;
    }

    private async ValueTask DisposeOpenFileAsync()
    {
        var writer = _writer;
        var file = _file;
        _writer = null;
        _file = null;
        _path = null;
        if (writer is not null)
            await writer.DisposeAsync().ConfigureAwait(false);
        if (file is not null)
            await file.DisposeAsync().ConfigureAwait(false);
    }
}
