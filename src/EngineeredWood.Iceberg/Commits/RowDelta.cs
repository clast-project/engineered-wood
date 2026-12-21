// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>A row-level change in one snapshot, as Iceberg Java's <c>RowDelta</c>: adds data files (<see cref="AddRows(DataFile)"/>)
/// and delete files (<see cref="AddDeletes"/>: position deletes, deletion vectors or equality deletes), and removes
/// data files (<see cref="RemoveRows"/>) and delete files (<see cref="RemoveDeletes"/>), such as a deletion vector
/// that a new one replaces. The operation is <c>append</c> when it only adds data files, <c>delete</c> when it adds
/// delete files and no data files, and <c>overwrite</c> otherwise.</para>
///
/// <para>Every file to remove must still be in the table, or the commit fails with
/// <see cref="CommitValidationException"/>. (Java ignores a missing file unless <see cref="ValidateDeletedFiles"/> is
/// on.) As in Java, the commit also drops the deletion vectors of the data files it removes, and delete files older
/// than every data file it keeps.</para>
///
/// <para><b>One deletion vector per data file.</b> A deletion vector the change adds is refused if the table would be
/// left with another for the same data file, whether a concurrent writer added it or it was there all along: replace
/// one by merging its positions into the new one and removing it here (<see cref="RemoveDeletes"/>), as the
/// deletion-vector writer does. Two in one change are refused when added. This needs no option, and it reads every
/// delete manifest the table holds.</para>
///
/// <para><b>Conflicts.</b> A change computed from rows it read should say which snapshot it read
/// (<see cref="ValidateFromSnapshot"/>), which rows (<see cref="ConflictDetectionFilter"/>), which data files its
/// deletes apply to (<see cref="ValidateDataFilesExist"/>), and how strictly to check: <see cref="WithIsolation"/>, as
/// Spark's merge-on-read DELETE, UPDATE and MERGE do, or the checks one by one. They are Iceberg Java 1.12's
/// <c>BaseRowDelta</c> checks, with two differences: a deletion vector another writer added since the start conflicts
/// whatever the conflict filter (Java misses one outside it, apache/iceberg#15966); and an expired starting snapshot is
/// refused, as Java refuses it, although <see cref="OverwriteFiles"/> accepts one. A failed check throws
/// <see cref="CommitValidationException"/>, which is not retried.</para>
/// </summary>
/// <example>
/// A merge-on-read DELETE that a scan of snapshot <c>s</c> planned with the filter <c>f</c>, and whose deletion vector
/// writer returned <c>result</c>:
/// <code>
/// var delta = new RowDelta(resolver).BasedOn(table.Metadata)
///     .ValidateFromSnapshot(s).ConflictDetectionFilter(f)
///     .ValidateDataFilesExist(result.ReferencedDataFiles)
///     .WithIsolation(IsolationLevel.Serializable, RowLevelCommand.Delete);
/// foreach (var dv in result.DeleteFiles) delta.AddDeletes(dv);
/// foreach (var old in result.RewrittenDeleteFiles) delta.RemoveDeletes(old);
/// await delta.CommitAsync(catalog, identifier);
/// </code>
/// </example>
public sealed class RowDelta : SnapshotProducer
{
    private readonly List<DataFile> _addedRows = [];
    private readonly List<DataFile> _addedDeletes = [];
    // The deletion vectors among _addedDeletes, by the data file each applies to: at most one each.
    private readonly Dictionary<string, DataFile> _addedDvsByDataFile = new(StringComparer.Ordinal);
    private readonly List<DataFile> _removed = [];
    private readonly RowDeltaValidation _validation;
    private bool _removesRows;

    /// <summary>Creates a row delta that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public RowDelta(StorageResolver resolver) : base(resolver)
    {
        _validation = new RowDeltaValidation(_addedDeletes);
    }

    private protected override string Operation =>
        _addedRows.Count > 0 && _addedDeletes.Count == 0 && !_removesRows ? "append"
        : _addedDeletes.Count > 0 && _addedRows.Count == 0 ? "delete"
        : "overwrite";

    private protected override bool IsMerging => true;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _addedRows;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => _addedDeletes;
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;
    private protected override CommitValidation? Validation => _validation.IsActive ? _validation : null;

    /// <summary>Adds a data file. It goes under its own spec (<see cref="DataFile.SpecId"/>), or, with none, under the spec
    /// the change is bound to (see <c>BasedOn</c>).</summary>
    public RowDelta AddRows(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException($"Cannot add '{file.FilePath}' as rows: it is a {file.Content} file.", nameof(file));
        _addedRows.Add(file);
        return this;
    }

    /// <summary>
    /// Adds a delete file. It goes under its own spec (<see cref="DataFile.SpecId"/>): for a position delete or deletion
    /// vector, the spec of the data file it applies to, as Iceberg Java lists it. With none, it goes under the spec the
    /// change is bound to (see <c>BasedOn</c>).
    /// </summary>
    /// <exception cref="ArgumentException"><paramref name="file"/> is a data file, or a deletion vector for a data file
    /// the change already adds one for (Java merges the two; merge them before adding).</exception>
    public RowDelta AddDeletes(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content == FileContent.Data)
            throw new ArgumentException($"Expected a delete file but got data content: {file.FilePath}", nameof(file));
        if (IsDeletionVector(file))
        {
            if (_addedDvsByDataFile.TryGetValue(file.ReferencedDataFile!, out var other))
                throw new ArgumentException(
                    $"Cannot add two deletion vectors for {file.ReferencedDataFile} ({ConflictValidator.DvDescription(other)} " +
                    $"and {ConflictValidator.DvDescription(file)}): a data file has at most one, so merge them first.",
                    nameof(file));
            _addedDvsByDataFile.Add(file.ReferencedDataFile!, file);
        }
        _addedDeletes.Add(file);
        return this;
    }

    /// <summary>Removes a data file the table holds, matched by its location.</summary>
    public RowDelta RemoveRows(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException($"Cannot remove '{file.FilePath}' as rows: it is a {file.Content} file.", nameof(file));
        _removed.Add(file);
        _removesRows = true;
        return this;
    }

    /// <summary>Removes a delete file the table holds, matched by its location (and, for a deletion vector, its
    /// offset in the Puffin file).</summary>
    public RowDelta RemoveDeletes(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (file.Content == FileContent.Data)
            throw new ArgumentException($"Expected a delete file but got data content: {file.FilePath}", nameof(file));
        _removed.Add(file);
        return this;
    }

    /// <summary>
    /// Checks the change against the snapshots committed after <paramref name="snapshotId"/>, the one it read. The
    /// snapshot must be the branch head or an ancestor the table still holds: one that has expired, or that is not an
    /// ancestor, fails the commit. Without it, the checks turned on below read the branch's whole history.
    /// </summary>
    public RowDelta ValidateFromSnapshot(long snapshotId)
    {
        ThrowIfApplied();
        _validation.StartingSnapshotId = snapshotId;
        return this;
    }

    /// <summary>
    /// The rows the change read, for the conflict checks: another writer's data or delete file conflicts only if it may
    /// hold or apply to a matching row, and a removed referenced data file only if it may hold one. Without it, every
    /// row. It does not narrow the deletion-vector checks.
    /// </summary>
    public RowDelta ConflictDetectionFilter(Predicate filter)
    {
        ThrowIfApplied();
        _validation.ConflictDetectionFilter = filter ?? throw new ArgumentNullException(nameof(filter));
        return this;
    }

    /// <summary>
    /// Fails the commit if another writer removed one of <paramref name="dataFileLocations"/>, the data files the new
    /// deletes apply to, by an overwrite or a compaction, or, with <see cref="ValidateDeletedFiles"/>, by a delete too
    /// (Java's <c>validateDataFilesExist</c>). It also refuses a change that removes one of them itself. Called again,
    /// the locations add up.
    /// </summary>
    public RowDelta ValidateDataFilesExist(IEnumerable<string> dataFileLocations)
    {
        ThrowIfApplied();
        if (dataFileLocations is null) throw new ArgumentNullException(nameof(dataFileLocations));
        foreach (var location in dataFileLocations)
        {
            if (string.IsNullOrEmpty(location))
                throw new ArgumentException("A data file location must not be empty.", nameof(dataFileLocations));
            _validation.ReferencedDataFiles.Add(location);
        }
        return this;
    }

    /// <summary>
    /// Makes <see cref="ValidateDataFilesExist"/> count a delete of a referenced data file by another writer as a
    /// conflict too (Java's <c>validateDeletedFiles</c>), as an UPDATE or MERGE must: the rows it rewrote would come
    /// back. A DELETE need not: the rows are gone either way.
    /// </summary>
    public RowDelta ValidateDeletedFiles()
    {
        ThrowIfApplied();
        _validation.DeletedFiles = true;
        return this;
    }

    /// <summary>
    /// Fails the commit if another writer added a data file that may hold a row the conflict filter matches (Java's
    /// <c>validateNoConflictingDataFiles</c>): serializable isolation.
    /// </summary>
    public RowDelta ValidateNoConflictingDataFiles()
    {
        ThrowIfApplied();
        _validation.NoConflictingData = true;
        return this;
    }

    /// <summary>
    /// Fails the commit if another writer added a delete file that may apply to a row the conflict filter matches, or
    /// to a data file this change removes (Java's <c>validateNoConflictingDeleteFiles</c>).
    /// </summary>
    public RowDelta ValidateNoConflictingDeleteFiles()
    {
        ThrowIfApplied();
        _validation.NoConflictingDeletes = true;
        return this;
    }

    /// <summary>
    /// Turns on the checks Spark's merge-on-read write turns on for <paramref name="command"/> at
    /// <paramref name="level"/>: for an UPDATE or MERGE, <see cref="ValidateDeletedFiles"/> and
    /// <see cref="ValidateNoConflictingDeleteFiles"/>; at <see cref="IsolationLevel.Serializable"/>,
    /// <see cref="ValidateNoConflictingDataFiles"/>. A DELETE at <see cref="IsolationLevel.Snapshot"/> turns on none of
    /// them. Spark also sets <see cref="ValidateFromSnapshot"/>, <see cref="ConflictDetectionFilter"/> and
    /// <see cref="ValidateDataFilesExist"/> from its scan and writers; so should the caller.
    /// </summary>
    public RowDelta WithIsolation(IsolationLevel level, RowLevelCommand command)
    {
        ThrowIfApplied();
        _validation.SetIsolation(level, command);
        return this;
    }

    /// <summary>
    /// Adds a data file at data sequence number <paramref name="dataSequenceNumber"/> instead of the snapshot's, as
    /// Iceberg Java's <c>RewriteFiles.dataSequenceNumber</c> does: delete files apply to it as to a file committed then,
    /// and its rows' <c>_last_updated_sequence_number</c> (format version 3) inherits it. For a writer that keeps
    /// sequence numbers in step with another format's versions. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table is format version 1 or the snapshot's sequence number is
    /// below it.
    /// </summary>
    public RowDelta AddRows(DataFile file, long dataSequenceNumber)
    {
        ThrowIfInvalidDataSequenceNumber(file, dataSequenceNumber);
        AddRows(file);
        SetDataSequenceNumber(file, dataSequenceNumber);
        return this;
    }

    /// <summary>
    /// In a format-version 3 table, keeps the <see cref="DataFile.FirstRowId"/> each data file added carries instead of
    /// giving its rows new ids, so that rows keep the <c>_row_id</c> they have (a file listed again under its own
    /// location, or rows a converter carries from another format). A file without one takes new ids as usual. The
    /// table's <c>next-row-id</c> moves past every id kept; the caller answers for no two live files sharing one.
    /// </summary>
    public RowDelta KeepRowIds()
    {
        SetKeepRowIds();
        return this;
    }

    /// <summary>
    /// Binds the change to <paramref name="table"/>, as loaded before the change's files were written for it. New
    /// files with no <see cref="DataFile.SpecId"/> take its default partition spec, even if another writer changes the
    /// default before the commit, and the change is refused if the table is dropped and re-created meanwhile. Without
    /// it, both come from the table as the first attempt finds it. Once bound, each file's partition is checked against
    /// its spec in <paramref name="table"/> as the file is added, and those added before are checked now.
    /// </summary>
    /// <exception cref="ArgumentException">A file's spec is not in <paramref name="table"/>, or its partition does not
    /// fit that spec.</exception>
    public RowDelta BasedOn(TableMetadata table)
    {
        SetBase(table);
        return this;
    }

    /// <summary>Commits to <paramref name="branch"/> instead of <c>main</c>. A branch that does not exist is created
    /// from the current snapshot.</summary>
    public RowDelta ToBranch(string branch)
    {
        SetTargetBranch(branch);
        return this;
    }

    /// <summary>
    /// Commits the snapshot under <paramref name="snapshotId"/> instead of a random id. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// </summary>
    public RowDelta UseSnapshotId(long snapshotId)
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
    public RowDelta UseSequenceNumber(long sequenceNumber)
    {
        SetSequenceNumber(sequenceNumber);
        return this;
    }

    /// <summary>
    /// Sets a property in the snapshot's summary, in place of any value the host set for it in
    /// <see cref="IcebergEnvironment"/>.
    /// A property the commit computes, <c>iceberg-version</c> included, cannot be set.
    /// </summary>
    public RowDelta Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        if (_addedRows.Count == 0 && _addedDeletes.Count == 0 && _removed.Count == 0)
            throw new InvalidOperationException("Nothing to commit: add or remove at least one file.");
    }
}
