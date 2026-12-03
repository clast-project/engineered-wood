// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Planning;
using SharedExpressions = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The conflict checks a <see cref="RowDelta"/> may ask for, and Iceberg Java 1.12's <c>BaseRowDelta.validate</c>,
/// which runs them (read from its bytecode). One of Java's checks is not here: <c>validateAddedDVs</c> with no starting
/// snapshot walks the whole history, where EW checks the table instead (see <see cref="SnapshotProducer"/>); with a
/// starting snapshot, both run. And EW's check of concurrent deletion vectors ignores the conflict filter, which Java's
/// applies (apache/iceberg#15966): a deletion vector outside the filter would otherwise leave a data file with two.
/// </summary>
internal sealed class RowDeltaValidation(IReadOnlyList<DataFile> addedDeletes) : CommitValidation
{
    /// <summary>The data files the change's deletes were computed against (<c>validateDataFilesExist</c>).</summary>
    public HashSet<string> ReferencedDataFiles { get; } = new(StringComparer.Ordinal);

    /// <summary><c>validateDeletedFiles</c>: a concurrent <c>delete</c> of a referenced file conflicts too.</summary>
    public bool DeletedFiles { get; set; }

    /// <summary><c>validateNoConflictingDataFiles</c>.</summary>
    public bool NoConflictingData { get; set; }

    /// <summary><c>validateNoConflictingDeleteFiles</c>.</summary>
    public bool NoConflictingDeletes { get; set; }

    public override bool IsActive =>
        StartingSnapshotId is not null || ReferencedDataFiles.Count > 0 || DeletedFiles || NoConflictingData || NoConflictingDeletes;

    /// <summary>Turns on the checks Spark's merge-on-read write turns on for <paramref name="command"/> at
    /// <paramref name="level"/>.</summary>
    public void SetIsolation(IsolationLevel level, RowLevelCommand command)
    {
        if (level is not (IsolationLevel.Snapshot or IsolationLevel.Serializable))
            throw new ArgumentOutOfRangeException(nameof(level), level, "Unknown isolation level.");
        if (command is not (RowLevelCommand.Delete or RowLevelCommand.Update or RowLevelCommand.Merge))
            throw new ArgumentOutOfRangeException(nameof(command), command, "Unknown row-level command.");
        if (command != RowLevelCommand.Delete)
        {
            DeletedFiles = true;
            NoConflictingDeletes = true;
        }
        if (level == IsolationLevel.Serializable)
            NoConflictingData = true;
    }

    public override async ValueTask ValidateAsync(
        ConflictValidator validator, RowFilter? rowFilter, IReadOnlyList<TrackedFile> removed,
        IReadOnlyList<TrackedFile> added, CancellationToken ct)
    {
        // Java checks nothing on a branch with no snapshot yet.
        if (!validator.HasParent)
            return;

        if (StartingSnapshotId is not null)
            validator.ThrowIfStartNotAncestor();

        var filter = ConflictDetectionFilter ?? SharedExpressions.True;
        if (ReferencedDataFiles.Count > 0)
            await validator.ValidateDataFilesExistAsync(ReferencedDataFiles, DeletedFiles, filter, ct).ConfigureAwait(false);

        if (NoConflictingData)
            await validator.ValidateAddedDataFilesAsync(filter, ct).ConfigureAwait(false);

        if (NoConflictingDeletes)
        {
            if (removed.Count > 0)
                await validator.ValidateNoNewDeletesForDataFilesAsync(ConflictDetectionFilter, removed, ct).ConfigureAwait(false);
            await validator.ValidateNoNewDeleteFilesAsync(filter, ct).ConfigureAwait(false);
        }

        // A data file the change removes may not be one its new deletes were computed against. Java runs this check
        // (validateNoConflictingFileAndPositionDeletes) unconditionally, but against the locations given to
        // validateDataFilesExist only, not the data files delete files reference: with none given it never fires, and
        // giving any makes this validation active. So Java, and EW, commit a change that removes a data file and adds a
        // deletion vector for it when nothing was asked for (oracle: rd-remove-referenced at level none).
        var referencedAndRemoved = removed.Select(r => r.File.FilePath).Where(ReferencedDataFiles.Contains).ToList();
        if (referencedAndRemoved.Count > 0)
            throw new CommitValidationException(
                $"Cannot delete data files [{string.Join(", ", referencedAndRemoved)}] that are referenced by new delete files");

        if (StartingSnapshotId is not null)
        {
            var dvTargets = new HashSet<string>(
                addedDeletes.Where(SnapshotProducer.IsDeletionVector).Select(d => d.ReferencedDataFile!), StringComparer.Ordinal);
            if (dvTargets.Count > 0)
                await validator.ValidateAddedDVsAsync(dvTargets, ct).ConfigureAwait(false);
        }
    }
}
