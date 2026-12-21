// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Removes whole data files in one <c>delete</c> snapshot, as Iceberg Java's <c>DeleteFiles</c>: the files given
/// to <see cref="DeleteFile(DataFile)"/> or <see cref="DeleteFile(string)"/>, and the files whose rows all match
/// <see cref="DeleteFromRowFilter"/>. A data file the filter matches only in part is refused: deleting some of its rows
/// takes a rewrite (<see cref="OverwriteFiles"/>) or a deletion vector (<see cref="RowDelta"/>). Delete files go with
/// the rows they apply to, as in <see cref="OverwriteFiles"/>.</para>
///
/// <para>Every named file must still be in the table, or the commit fails with <see cref="CommitValidationException"/>
/// (Java's <c>validateFilesExist</c>, which is always on here). Otherwise nothing is checked against other writers'
/// commits, as in Java: a retry applies the delete to the newer table, and evaluates the filter again there, so a
/// matching file another writer appended meanwhile is deleted too.</para>
///
/// <para>A delete that was decided from rows it read can ask for the checks an <see cref="OverwriteFiles"/> runs:
/// <see cref="ValidateFromSnapshot"/>, <see cref="ConflictDetectionFilter"/> and <see cref="WithIsolation"/>. Java's
/// <c>DeleteFiles</c> has none; they are the checks of a Java overwrite that adds nothing, which is how Spark commits a
/// copy-on-write DELETE.</para>
/// </summary>
/// <example>
/// <code>
/// await new DeleteFiles(resolver).DeleteFromRowFilter(Expressions.Equal("day", "2026-11-30")).CommitAsync(catalog, identifier);
/// </code>
/// </example>
public sealed class DeleteFiles : SnapshotProducer
{
    private readonly List<DataFile> _removed = [];
    private readonly List<string> _removedPaths = [];
    private readonly OverwriteValidation _validation = new();
    private Predicate? _filter;

    /// <summary>Creates a delete that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public DeleteFiles(StorageResolver resolver) : base(resolver) { }

    private protected override string Operation => "delete";
    private protected override bool IsMerging => true;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => [];
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => [];
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;
    private protected override IReadOnlyList<string> RemovedDataPaths => _removedPaths;
    // A filter that folds to false deletes nothing and is no filter at all, as Java treats alwaysFalse(): the change
    // is then an append, and the conflict checks read every row rather than none.
    private protected override Predicate? DeleteFilter => _filter is FalsePredicate ? null : _filter;
    private protected override CommitValidation? Validation => _validation.IsActive ? _validation : null;

    /// <summary>Removes a data file the table holds, matched by its location.</summary>
    public DeleteFiles DeleteFile(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException(
                $"Cannot delete '{file.FilePath}': it is a {file.Content} file; remove delete files with {nameof(RowDelta)}.",
                nameof(file));
        _removed.Add(file);
        return this;
    }

    /// <summary>Removes the data file the table holds at <paramref name="location"/>.</summary>
    public DeleteFiles DeleteFile(string location)
    {
        ThrowIfApplied();
        if (string.IsNullOrEmpty(location))
            throw new ArgumentException("A file location must not be empty.", nameof(location));
        _removedPaths.Add(location);
        return this;
    }

    /// <summary>
    /// Removes every data file whose rows all match <paramref name="filter"/>, as its partition and column metrics
    /// prove, and every delete file whose rows all match. A data file the filter may match only in part fails the
    /// commit with <see cref="CommitValidationException"/>. The filter names columns of the table's current schema.
    /// Called again, the filters are ORed, as in Java.
    /// </summary>
    public DeleteFiles DeleteFromRowFilter(Predicate filter)
    {
        ThrowIfApplied();
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        _filter = _filter is null ? filter : EngineeredWood.Expressions.Expressions.Or(_filter, filter);
        return this;
    }

    /// <summary>
    /// Checks the delete against the snapshots committed after <paramref name="snapshotId"/>, the one it read, once
    /// <see cref="WithIsolation"/> turns the checks on (see <see cref="OverwriteFiles.ValidateFromSnapshot"/>).
    /// </summary>
    public DeleteFiles ValidateFromSnapshot(long snapshotId)
    {
        ThrowIfApplied();
        _validation.StartingSnapshotId = snapshotId;
        return this;
    }

    /// <summary>The rows the delete read, for the conflict checks (see
    /// <see cref="OverwriteFiles.ConflictDetectionFilter"/>).</summary>
    public DeleteFiles ConflictDetectionFilter(Predicate filter)
    {
        ThrowIfApplied();
        _validation.ConflictDetectionFilter = filter ?? throw new ArgumentNullException(nameof(filter));
        return this;
    }

    /// <summary>
    /// Turns on the checks of <paramref name="level"/>, as an <see cref="OverwriteFiles"/> that adds nothing runs them:
    /// at <see cref="IsolationLevel.Snapshot"/>, no other writer may have removed a file this delete removes or matches,
    /// nor added a delete file for one; at <see cref="IsolationLevel.Serializable"/>, nor added a data file that may
    /// hold a row the conflict filter (by default, the delete filter of a delete that names no files; else every row)
    /// matches.
    /// </summary>
    public DeleteFiles WithIsolation(IsolationLevel level)
    {
        ThrowIfApplied();
        _validation.SetIsolation(level);
        return this;
    }

    /// <summary>
    /// Binds the delete to <paramref name="table"/>, as loaded when it was decided: the delete is refused if the table is
    /// dropped and re-created meanwhile.
    /// </summary>
    public DeleteFiles BasedOn(TableMetadata table)
    {
        SetBase(table);
        return this;
    }

    /// <summary>Commits to <paramref name="branch"/> instead of <c>main</c>. A branch that does not exist is created
    /// from the current snapshot.</summary>
    public DeleteFiles ToBranch(string branch)
    {
        SetTargetBranch(branch);
        return this;
    }

    /// <summary>
    /// Commits the snapshot under <paramref name="snapshotId"/> instead of a random id. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// </summary>
    public DeleteFiles UseSnapshotId(long snapshotId)
    {
        SetSnapshotId(snapshotId);
        return this;
    }

    /// <summary>
    /// Commits the snapshot at sequence number <paramref name="sequenceNumber"/> instead of the table's
    /// <c>last-sequence-number</c> + 1. It must be above the table's last sequence number (or 0, for a first snapshot
    /// of a table at 0 that adds no delete files), in format version 2 or later; otherwise an attempt is refused with
    /// <see cref="CommitValidationException"/>, which is not retried.
    /// </summary>
    public DeleteFiles UseSequenceNumber(long sequenceNumber)
    {
        SetSequenceNumber(sequenceNumber);
        return this;
    }

    /// <summary>
    /// Sets a property in the snapshot's summary, in place of any value the host set for it in
    /// <see cref="IcebergEnvironment"/>.
    /// A property the commit computes, <c>iceberg-version</c> included, cannot be set.
    /// </summary>
    public DeleteFiles Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        if (_removed.Count == 0 && _removedPaths.Count == 0 && DeleteFilter is null)
            throw new InvalidOperationException("Nothing to delete: name at least one file, or delete by a filter.");
    }
}
