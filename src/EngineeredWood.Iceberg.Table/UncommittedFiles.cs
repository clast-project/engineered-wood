// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;
using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// The files an operation has written and not yet committed, to delete if it fails before its commit or its commit is
/// known to have failed (#1123), as Spark's <c>SparkWrite.abort</c> deletes a job's files after a
/// <c>CleanableFailure</c>.
/// </summary>
/// <remarks>
/// <para>Holds only what the operation's own writers returned: the data files an <see cref="IcebergDataFileWriter"/>
/// completed, and <see cref="DeleteWriteResult.DeleteFiles"/>. Never <see cref="DeleteWriteResult.RewrittenDeleteFiles"/>,
/// which are the table's live delete files that the commit replaces, nor the data files a delete file references. The
/// writers' results already tell new files from the table's, so this needs none of the provenance Delta's ledger
/// records. A Puffin file holding several deletion vectors is held once.</para>
/// <para>Files a writer wrote and never returned (because its write or completion failed) are its own to delete: see
/// <see cref="IcebergDataFileWriter.DisposeAsync"/>.</para>
/// </remarks>
internal sealed class UncommittedFiles
{
    private readonly ITableFileSystem _fs;
    private readonly List<string> _paths = new();
    private readonly HashSet<string> _seen = new(StringComparer.Ordinal);

    public UncommittedFiles(StorageResolver resolver)
    {
        _fs = new LocationFileSystem(resolver);
    }

    /// <summary>The locations held, in the order added.</summary>
    public IReadOnlyList<string> Paths => _paths;

    /// <summary>Holds files the operation's own writer returned.</summary>
    public void Add(IEnumerable<DataFile> files)
    {
        foreach (var file in files)
        {
            if (_seen.Add(file.FilePath))
                _paths.Add(file.FilePath);
        }
    }

    /// <summary>Holds the new delete files of <paramref name="written"/>, and not the ones they replace.</summary>
    public void Add(DeleteWriteResult written) => Add(written.DeleteFiles);

    /// <summary>Forgets every file: the commit succeeded, and they are the table's.</summary>
    public void Committed()
    {
        _paths.Clear();
        _seen.Clear();
    }

    /// <summary>
    /// After <paramref name="failure"/> ended the operation: deletes the files held unless the failure came from a
    /// commit through <paramref name="producer"/> that may have been written (see
    /// <see cref="CommitProgress.LeavesNothingCommitted"/>). Null when the operation failed before it had a commit.
    /// </summary>
    public ValueTask AbandonAsync(Exception failure, SnapshotProducer? producer) =>
        producer is null || producer.Progress.LeavesNothingCommitted(failure) ? DeleteAsync(_fs, Take()) : default;

    private List<string> Take()
    {
        var paths = _paths.ToList();
        Committed();
        return paths;
    }

    /// <summary>
    /// Deletes <paramref name="paths"/>, as Spark's <c>SparkCleanupUtil.deleteFiles</c>: best effort, one at a time, a
    /// failure ignored and the file left for orphan-file removal. It runs on failure paths, often a cancellation's, so it
    /// takes no cancellation token, and never throws: the exception that caused it is the one to report.
    /// </summary>
    internal static async ValueTask DeleteAsync(ITableFileSystem fs, IReadOnlyCollection<string> paths)
    {
        foreach (string path in paths)
        {
            try
            {
                await fs.DeleteAsync(path, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
            }
        }
    }
}
