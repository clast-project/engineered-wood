// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Replaces data files with others that hold the same rows, in one <c>replace</c> snapshot, as Iceberg Java's
/// <c>RewriteFiles</c>: a compaction, a re-sort, or the same file listed again with new metrics. Readers see no change
/// in the table's rows, and incremental readers skip the snapshot.</para>
///
/// <para>Every file given to <see cref="DeleteFile"/> must still be in the table, or the commit fails with
/// <see cref="CommitValidationException"/>. A file may be deleted and added again under the same location, which
/// replaces its manifest entry (and its metrics). As in Java, the change must delete at least one data file, and the
/// commit is refused if a delete file another writer added since <see cref="ValidateFromSnapshot"/> (by default, at any
/// time) applies to a file it deletes: those rows would come back in the files that replace it. The new files take the
/// snapshot's sequence number, or the one <see cref="DataSequenceNumber"/> gives them, in which case an equality delete
/// committed since still applies to them and does not refuse the commit. A rewrite that adds more data rows than it
/// removes is refused, as Java's <c>Invalid REPLACE operation</c> check refuses it.</para>
///
/// <para>Delete files can be rewritten too, as in Java: position deletes merged into a deletion vector, or a data file's
/// deletion vector listed again with the file. The delete files a rewrite adds must delete exactly the rows of those it
/// deletes: as in Java, other writers' conflict checks do not read <c>replace</c> snapshots for new delete files, so
/// rows must be deleted with <see cref="RowDelta"/>, <see cref="OverwriteFiles"/> or <see cref="DeleteFiles"/>. A data
/// file's deletion vector leaves the table with it, unless the
/// rewrite adds one for its replacement. As Java requires, a rewrite that adds data files must delete one, and one that
/// adds delete files must delete one. A new data file can keep an older data sequence number
/// (<see cref="AddFile(DataFile, long)"/>), so that delete files committed since still apply to it.</para>
/// </summary>
/// <example>
/// A compaction of two files that a scan of snapshot <c>s</c> read:
/// <code>
/// await new RewriteFiles(resolver).DeleteFile(a).DeleteFile(b).AddFile(compacted)
///     .ValidateFromSnapshot(s)
///     .CommitAsync(catalog, identifier);
/// </code>
/// </example>
public sealed class RewriteFiles : SnapshotProducer
{
    private readonly List<DataFile> _added = [];
    private readonly List<DataFile> _addedDeletes = [];
    private readonly Dictionary<string, DataFile> _addedDvsByDataFile = new(StringComparer.Ordinal);
    private readonly List<DataFile> _removed = [];
    private readonly RewriteValidation _validation = new();
    private long? _newDataSequenceNumber;
    private readonly HashSet<DataFile> _ownDataSequenceNumber = new(ReferenceEquality.Instance);

    /// <summary>Creates a rewrite that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public RewriteFiles(StorageResolver resolver) : base(resolver) { }

    private protected override string Operation => "replace";
    private protected override bool IsMerging => true;
    private protected override bool ChecksSuppliedColumns => false;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _added;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => _addedDeletes;
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;
    private protected override CommitValidation? Validation => _validation;

    /// <summary>Adds a data file or a delete file, at the snapshot's sequence number. It goes under its own spec
    /// (<see cref="DataFile.SpecId"/>; for a position delete or deletion vector, the spec of the data file it applies
    /// to), or, with none, under the spec the change is bound to (see <c>BasedOn</c>).</summary>
    /// <remarks>An equality delete added again here applies to every data file committed before this snapshot,
    /// including those committed after the delete it replaces, which it would then delete rows of; as in Iceberg Java,
    /// keep its data sequence number with <see cref="AddFile(DataFile, long)"/>. A position delete or deletion vector
    /// only applies to the files it names, so a newer sequence number changes nothing.</remarks>
    /// <exception cref="ArgumentException"><paramref name="file"/> is a deletion vector for a data file the rewrite
    /// already adds one for.</exception>
    public RewriteFiles AddFile(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content == FileContent.Data)
        {
            _added.Add(file);
            if (_newDataSequenceNumber is { } sequenceNumber)
                SetDataSequenceNumber(file, sequenceNumber);
            return this;
        }
        if (IsDeletionVector(file))
        {
            if (_addedDvsByDataFile.TryGetValue(file.ReferencedDataFile!, out var other))
                throw new ArgumentException(
                    $"Cannot add two deletion vectors for {file.ReferencedDataFile} ({ConflictValidator.DvDescription(other)} " +
                    $"and {ConflictValidator.DvDescription(file)}): a data file has at most one.", nameof(file));
            _addedDvsByDataFile.Add(file.ReferencedDataFile!, file);
        }
        _addedDeletes.Add(file);
        return this;
    }

    /// <summary>Removes a data file or delete file the table holds, matched by its location (and, for a deletion
    /// vector, its offset in the Puffin file).</summary>
    public RewriteFiles DeleteFile(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        _removed.Add(file);
        return this;
    }

    /// <summary>
    /// The snapshot the rewrite read: only delete files committed after it are checked against the files it deletes.
    /// Without it, every delete file in the table's history is checked, as in Java.
    /// </summary>
    public RewriteFiles ValidateFromSnapshot(long snapshotId)
    {
        ThrowIfApplied();
        _validation.StartingSnapshotId = snapshotId;
        return this;
    }

    /// <summary>
    /// Adds a data file or a delete file at data sequence number <paramref name="dataSequenceNumber"/> instead of the
    /// snapshot's, as Iceberg Java's <c>RewriteFiles.dataSequenceNumber</c> and <c>addFile(DeleteFile, long)</c> do.
    /// Delete files apply to a data file as to one committed then, and its rows' <c>_last_updated_sequence_number</c>
    /// (format version 3) inherits it. A delete file applies to the data files at or below it (an equality delete:
    /// strictly below), so an equality delete written again keeps the one it replaces. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table is format version 1 or the snapshot's sequence number is
    /// below it.
    /// </summary>
    public RewriteFiles AddFile(DataFile file, long dataSequenceNumber)
    {
        ThrowIfInvalidDataSequenceNumber(file, dataSequenceNumber);
        AddFile(file);
        SetDataSequenceNumber(file, dataSequenceNumber);
        _ownDataSequenceNumber.Add(file);
        return this;
    }

    /// <summary>
    /// Gives every data file the rewrite adds data sequence number <paramref name="dataSequenceNumber"/>, as Iceberg
    /// Java's <c>RewriteFiles.dataSequenceNumber</c> does: a compaction passes the sequence number of the snapshot it
    /// read, so delete files committed since still apply to the rows it moved. A file given its own with
    /// <see cref="AddFile(DataFile, long)"/> keeps that one. Called again, the last value wins for every other data
    /// file, added before or after, as in Java 1.12 (which keeps one value for all of them).
    /// </summary>
    /// <remarks>As in Java, the conflict check then allows equality deletes committed since
    /// <see cref="ValidateFromSnapshot"/>, which still apply to the new files, and refuses only a new position delete or
    /// deletion vector for a file the rewrite removes. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table is format version 1 or the snapshot's sequence number is
    /// below <paramref name="dataSequenceNumber"/>.</remarks>
    public RewriteFiles DataSequenceNumber(long dataSequenceNumber)
    {
        ThrowIfApplied();
        if (dataSequenceNumber < 0)
            throw new ArgumentOutOfRangeException(
                nameof(dataSequenceNumber), dataSequenceNumber, "A data sequence number cannot be negative.");
        _newDataSequenceNumber = dataSequenceNumber;
        _validation.IgnoreEqualityDeletes = true;
        foreach (var file in _added)
            if (!_ownDataSequenceNumber.Contains(file))
                SetDataSequenceNumber(file, dataSequenceNumber);
        return this;
    }

    /// <summary>
    /// In a format-version 3 table, keeps the <see cref="DataFile.FirstRowId"/> each data file added carries instead of
    /// giving its rows new ids, so that rows keep the <c>_row_id</c> they have (a file listed again under its own
    /// location, or rows a converter carries from another format). A file without one takes new ids as usual. The
    /// table's <c>next-row-id</c> moves past every id kept; the caller answers for no two live files sharing one.
    /// </summary>
    public RewriteFiles KeepRowIds()
    {
        SetKeepRowIds();
        return this;
    }

    /// <summary>
    /// Binds the rewrite to <paramref name="table"/>, as loaded when it was planned: new files with no spec id take its
    /// default spec, and the rewrite is refused if the table is dropped and re-created meanwhile.
    /// </summary>
    public RewriteFiles BasedOn(TableMetadata table)
    {
        SetBase(table);
        return this;
    }

    /// <summary>Refuses the commit unless the target branch's head is still <paramref name="snapshotId"/> (see
    /// <see cref="SnapshotProducer.SetRequiredBranchHead"/>).</summary>
    internal RewriteFiles RequireBranchHead(long snapshotId, Func<long?, string> message)
    {
        SetRequiredBranchHead(snapshotId, message);
        return this;
    }

    /// <summary>Commits to <paramref name="branch"/> instead of <c>main</c>. A branch that does not exist is created
    /// from the current snapshot.</summary>
    public RewriteFiles ToBranch(string branch)
    {
        SetTargetBranch(branch);
        return this;
    }

    /// <summary>
    /// Commits the snapshot under <paramref name="snapshotId"/> instead of a random id. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// </summary>
    public RewriteFiles UseSnapshotId(long snapshotId)
    {
        SetSnapshotId(snapshotId);
        return this;
    }

    /// <summary>
    /// Commits the snapshot at sequence number <paramref name="sequenceNumber"/> instead of the table's
    /// <c>last-sequence-number</c> + 1. It must be above the table's last sequence number, in format version 2 or later;
    /// otherwise an attempt is refused with <see cref="CommitValidationException"/>, which is not retried.
    /// </summary>
    public RewriteFiles UseSequenceNumber(long sequenceNumber)
    {
        SetSequenceNumber(sequenceNumber);
        return this;
    }

    /// <summary>
    /// Sets a property in the snapshot's summary, in place of any value the host set for it in
    /// <see cref="IcebergEnvironment"/>.
    /// A property the commit computes, <c>iceberg-version</c> included, cannot be set.
    /// </summary>
    public RewriteFiles Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        // Java's validateReplacedAndAddedFiles.
        if (_removed.Count == 0)
            throw new InvalidOperationException("Files to delete cannot be empty: a rewrite replaces at least one file.");
        if (_added.Count > 0 && !_removed.Any(f => f.Content == FileContent.Data))
            throw new InvalidOperationException(
                "Data files to add must be empty because there's no data file to be rewritten.");
        if (_addedDeletes.Count > 0 && _removed.All(f => f.Content == FileContent.Data))
            throw new InvalidOperationException(
                "Delete files to add must be empty because there's no delete file to be rewritten.");
    }

    /// <summary>Java's <c>BaseRewriteFiles.validate</c>: no new delete file may apply to a replaced data file.</summary>
    private sealed class RewriteValidation : CommitValidation
    {
        public override bool IsActive => true;

        /// <summary>Set with <see cref="DataSequenceNumber"/>, as Java passes <c>newDataFilesDataSequenceNumber != null</c>.</summary>
        public bool IgnoreEqualityDeletes { get; set; }

        public override ValueTask ValidateAsync(
            ConflictValidator validator, RowFilter? rowFilter, IReadOnlyList<TrackedFile> removed,
            IReadOnlyList<TrackedFile> added, CancellationToken ct) =>
            validator.ValidateNoNewDeletesForDataFilesAsync(conflictFilter: null, removed, ct, IgnoreEqualityDeletes);
    }
}
