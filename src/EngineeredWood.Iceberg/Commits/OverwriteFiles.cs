// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Replaces data files in one snapshot, as Iceberg Java's <c>OverwriteFiles</c>: the files given to
/// <see cref="DeleteFile"/>, and the files whose rows all match <see cref="OverwriteByRowFilter"/>, are removed, and
/// those given to <see cref="AddFile(DataFile)"/> are added. The snapshot's operation is <c>delete</c> when files are only removed,
/// <c>append</c> when they are only added, and <c>overwrite</c> otherwise, a change of nothing included.</para>
///
/// <para>A manifest that holds a removed file is rewritten without it, and base manifests left with no live files are
/// dropped. Delete files go too: those whose rows all match the filter, the deletion vectors of removed files, and
/// those older than every data file left (Java's <c>MergingSnapshotProducer</c>). A data file the filter matches only
/// in part is refused, and so is a file to remove that the table no longer holds; both throw
/// <see cref="CommitValidationException"/>. (Java ignores a missing file unless one of the checks below is on.)</para>
///
/// <para><b>Conflicts.</b> By default nothing is checked against other writers' commits, as in Java: a retry applies
/// the change to the newer table, where the filter is evaluated again. A change computed from rows it read should say
/// which snapshot it read (<see cref="ValidateFromSnapshot"/>), which rows (<see cref="ConflictDetectionFilter"/>), and
/// how strictly to check (<see cref="WithIsolation"/>, or <see cref="ValidateNoConflictingDeletes"/> and
/// <see cref="ValidateNoConflictingData"/>). A failed check throws <see cref="CommitValidationException"/>, which is not
/// retried. Losing a race to another commit throws <see cref="CommitFailedException"/>, which is.</para>
/// </summary>
/// <example>
/// A copy-on-write rewrite of a file that a scan of snapshot <c>s</c> read with the filter <c>f</c>:
/// <code>
/// await new OverwriteFiles(resolver).BasedOn(table.Metadata)
///     .DeleteFile(old).AddFile(rewritten)
///     .ValidateFromSnapshot(s).ConflictDetectionFilter(f).WithIsolation(IsolationLevel.Serializable)
///     .CommitAsync(catalog, identifier);
/// </code>
/// </example>
public sealed class OverwriteFiles : SnapshotProducer
{
    private readonly List<DataFile> _added = [];
    private readonly List<DataFile> _removed = [];
    private readonly OverwriteValidation _validation = new();
    private Predicate? _filter;

    /// <summary>Creates an overwrite that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public OverwriteFiles(StorageResolver resolver) : base(resolver) { }

    // As Java's BaseOverwriteFiles: a change that only removes is a delete, one that only adds an append, and any other,
    // including one that does nothing (a row-level change that matched no row), an overwrite.
    private protected override string Operation
    {
        get
        {
            bool adds = _added.Count > 0, removes = _removed.Count > 0 || DeleteFilter is not null;
            return removes && !adds ? "delete" : adds && !removes ? "append" : "overwrite";
        }
    }

    private protected override bool IsMerging => true;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _added;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => [];
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;
    // A filter that folds to false deletes nothing and is no filter at all, as Java treats alwaysFalse(): the change
    // is then an append, and the conflict checks read every row rather than none.
    private protected override Predicate? DeleteFilter => _filter is FalsePredicate ? null : _filter;
    private protected override CommitValidation? Validation => _validation.IsActive ? _validation : null;

    /// <summary>Adds a data file. It goes under its own spec (<see cref="DataFile.SpecId"/>), or, with none, under the spec
    /// the change is bound to (see <c>BasedOn</c>).</summary>
    public OverwriteFiles AddFile(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException(
                $"Cannot add '{file.FilePath}': it is a {file.Content} file; add delete files with {nameof(RowDelta)}.",
                nameof(file));
        _added.Add(file);
        return this;
    }

    /// <summary>Removes a data file the table holds, matched by its location.</summary>
    public OverwriteFiles DeleteFile(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException(
                $"Cannot delete '{file.FilePath}' in an overwrite: it is a {file.Content} file; remove delete files " +
                $"with {nameof(RowDelta)}.", nameof(file));
        _removed.Add(file);
        return this;
    }

    /// <summary>
    /// Removes every data file whose rows all match <paramref name="filter"/>, as its partition and column metrics
    /// prove, and every delete file whose rows all match. A data file the filter may match only in part fails the
    /// commit with <see cref="CommitValidationException"/>: removing some of its rows would mean rewriting it. The
    /// filter names columns of the table's current schema. Called again, the filters are ORed, as in Java.
    /// </summary>
    public OverwriteFiles OverwriteByRowFilter(Predicate filter)
    {
        ThrowIfApplied();
        if (filter is null) throw new ArgumentNullException(nameof(filter));
        _filter = _filter is null ? filter : EngineeredWood.Expressions.Expressions.Or(_filter, filter);
        return this;
    }

    /// <summary>
    /// Checks the change against the snapshots committed after <paramref name="snapshotId"/>, the one it read. Without
    /// it, the checks turned on below read the branch's whole history. The history must reach the snapshot: a snapshot
    /// in between that has expired, or a start that is not an ancestor of the branch, fails the commit.
    /// </summary>
    public OverwriteFiles ValidateFromSnapshot(long snapshotId)
    {
        ThrowIfApplied();
        _validation.StartingSnapshotId = snapshotId;
        return this;
    }

    /// <summary>
    /// The rows the change read, for the conflict checks: another writer's data or delete file conflicts only if it may
    /// hold or apply to a matching row. Without it: the overwrite filter for a change that only deletes by filter, and
    /// every row for one that names files.
    /// </summary>
    public OverwriteFiles ConflictDetectionFilter(Predicate filter)
    {
        ThrowIfApplied();
        _validation.ConflictDetectionFilter = filter ?? throw new ArgumentNullException(nameof(filter));
        return this;
    }

    /// <summary>
    /// Fails the commit if another writer added a data file that may hold a row the conflict filter matches (Java's
    /// <c>validateNoConflictingData</c>): serializable isolation.
    /// </summary>
    public OverwriteFiles ValidateNoConflictingData()
    {
        ThrowIfApplied();
        _validation.NoConflictingData = true;
        return this;
    }

    /// <summary>
    /// Fails the commit if another writer removed a data file this change removes or deletes by filter, or added a
    /// delete file that applies to one (Java's <c>validateNoConflictingDeletes</c>): snapshot isolation.
    /// </summary>
    public OverwriteFiles ValidateNoConflictingDeletes()
    {
        ThrowIfApplied();
        _validation.NoConflictingDeletes = true;
        return this;
    }

    /// <summary>Turns on the checks of <paramref name="level"/>, as Spark does for a copy-on-write DELETE, UPDATE or
    /// MERGE: <see cref="ValidateNoConflictingDeletes"/>, and for <see cref="IsolationLevel.Serializable"/> also
    /// <see cref="ValidateNoConflictingData"/>.</summary>
    public OverwriteFiles WithIsolation(IsolationLevel level)
    {
        ThrowIfApplied();
        _validation.SetIsolation(level);
        return this;
    }

    /// <summary>
    /// Fails the commit if an added file may hold a row the overwrite filter does not match, as its partition and
    /// metrics show (Java's <c>validateAddedFilesMatchOverwriteFilter</c>). With no filter, every added file fails.
    /// </summary>
    public OverwriteFiles ValidateAddedFilesMatchOverwriteFilter()
    {
        ThrowIfApplied();
        _validation.AddedFilesMatchOverwriteFilter = true;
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
    public OverwriteFiles AddFile(DataFile file, long dataSequenceNumber)
    {
        ThrowIfInvalidDataSequenceNumber(file, dataSequenceNumber);
        AddFile(file);
        SetDataSequenceNumber(file, dataSequenceNumber);
        return this;
    }

    /// <summary>
    /// In a format-version 3 table, keeps the <see cref="DataFile.FirstRowId"/> each data file added carries instead of
    /// giving its rows new ids, so that rows keep the <c>_row_id</c> they have (a file listed again under its own
    /// location, or rows a converter carries from another format). A file without one takes new ids as usual. The
    /// table's <c>next-row-id</c> moves past every id kept; the caller answers for no two live files sharing one.
    /// </summary>
    public OverwriteFiles KeepRowIds()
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
    public OverwriteFiles BasedOn(TableMetadata table)
    {
        SetBase(table);
        return this;
    }

    /// <summary>Commits to <paramref name="branch"/> instead of <c>main</c>. A branch that does not exist is created
    /// from the current snapshot.</summary>
    public OverwriteFiles ToBranch(string branch)
    {
        SetTargetBranch(branch);
        return this;
    }

    /// <summary>
    /// Commits the snapshot under <paramref name="snapshotId"/> instead of a random id. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// </summary>
    public OverwriteFiles UseSnapshotId(long snapshotId)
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
    public OverwriteFiles UseSequenceNumber(long sequenceNumber)
    {
        SetSequenceNumber(sequenceNumber);
        return this;
    }

    /// <summary>
    /// Sets a property in the snapshot's summary, in place of any value the host set for it in
    /// <see cref="IcebergEnvironment"/>.
    /// A property the commit computes, <c>iceberg-version</c> included, cannot be set.
    /// </summary>
    public OverwriteFiles Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        if (_added.Count == 0 && _removed.Count == 0 && DeleteFilter is null)
            throw new InvalidOperationException("Nothing to overwrite: add or delete at least one file, or delete by a filter.");
    }
}
