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
/// snapshot's sequence number.</para>
///
/// <para>Only data files can be rewritten so far: Java's rewrite of delete files, and its <c>dataSequenceNumber</c>,
/// are not supported.</para>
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
    private readonly List<DataFile> _removed = [];
    private readonly RewriteValidation _validation = new();

    /// <summary>Creates a rewrite that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public RewriteFiles(StorageResolver resolver) : base(resolver) { }

    private protected override string Operation => "replace";
    private protected override bool IsMerging => true;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _added;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => [];
    private protected override IReadOnlyList<DataFile> RemovedFiles => _removed;
    private protected override CommitValidation? Validation => _validation;

    /// <summary>Adds a data file. It goes under its own spec (<see cref="DataFile.SpecId"/>), or, with none, under the spec
    /// the change is bound to (see <c>BasedOn</c>).</summary>
    public RewriteFiles AddFile(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        ThrowIfNotData(file);
        _added.Add(file);
        return this;
    }

    /// <summary>Removes a data file the table holds, matched by its location.</summary>
    public RewriteFiles DeleteFile(DataFile file)
    {
        ThrowIfApplied();
        if (file is null) throw new ArgumentNullException(nameof(file));
        ThrowIfNotData(file);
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
    /// Binds the rewrite to <paramref name="table"/>, as loaded when it was planned: new files with no spec id take its
    /// default spec, and the rewrite is refused if the table is dropped and re-created meanwhile.
    /// </summary>
    public RewriteFiles BasedOn(TableMetadata table)
    {
        SetBase(table);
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

    /// <summary>Sets a property in the snapshot's summary.</summary>
    public RewriteFiles Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        // Java's validateReplacedAndAddedFiles, for data files.
        if (_removed.Count == 0)
            throw new InvalidOperationException("Files to delete cannot be empty: a rewrite replaces at least one data file.");
    }

    private static void ThrowIfNotData(DataFile file)
    {
        if (file.Content != FileContent.Data)
            throw new ArgumentException(
                $"Cannot rewrite '{file.FilePath}': it is a {file.Content} file, and only data files can be rewritten.",
                nameof(file));
    }

    /// <summary>Java's <c>BaseRewriteFiles.validate</c>: no new delete file may apply to a replaced data file.</summary>
    private sealed class RewriteValidation : CommitValidation
    {
        public override bool IsActive => true;

        public override ValueTask ValidateAsync(
            ConflictValidator validator, RowFilter? rowFilter, IReadOnlyList<TrackedFile> removed,
            IReadOnlyList<TrackedFile> added, CancellationToken ct) =>
            validator.ValidateNoNewDeletesForDataFilesAsync(conflictFilter: null, removed, ct);
    }
}
