// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Planning;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The conflict checks a change that removes data files may ask for, and Iceberg Java 1.12's
/// <c>BaseOverwriteFiles.validate</c>, which runs them. <see cref="OverwriteFiles"/> uses it, and so does
/// <see cref="DeleteFiles"/>, whose checks are an overwrite's with nothing added (as Spark's copy-on-write DELETE
/// commits one).
/// </summary>
internal sealed class OverwriteValidation
{
    /// <summary>The snapshot the change read (<c>validateFromSnapshot</c>); null checks the whole history.</summary>
    public long? StartingSnapshotId { get; set; }

    /// <summary>The rows the change read (<c>conflictDetectionFilter</c>).</summary>
    public Predicate? ConflictDetectionFilter { get; set; }

    /// <summary><c>validateNoConflictingData</c>.</summary>
    public bool NoConflictingData { get; set; }

    /// <summary><c>validateNoConflictingDeletes</c>.</summary>
    public bool NoConflictingDeletes { get; set; }

    /// <summary><c>validateAddedFilesMatchOverwriteFilter</c>.</summary>
    public bool AddedFilesMatchOverwriteFilter { get; set; }

    public void SetIsolation(IsolationLevel level)
    {
        NoConflictingDeletes = true;
        if (level == IsolationLevel.Serializable)
            NoConflictingData = true;
        else if (level != IsolationLevel.Snapshot)
            throw new ArgumentOutOfRangeException(nameof(level), level, "Unknown isolation level.");
    }

    /// <summary>Whether a check reads the history since the starting snapshot.</summary>
    public bool ChecksHistory => NoConflictingData || NoConflictingDeletes;

    /// <summary>
    /// Runs the checks asked for, in Java's order.
    /// </summary>
    /// <param name="validator">Reads the history since the starting snapshot.</param>
    /// <param name="rowFilter">The rows the change deletes by filter, bound to the table; null when it deletes none
    /// that way.</param>
    /// <param name="removed">The data files the change removes by name, as the table holds them.</param>
    /// <param name="added">The data files the change adds, each under its spec.</param>
    /// <param name="ct">Cancellation token.</param>
    public async ValueTask ValidateAsync(
        ConflictValidator validator, RowFilter? rowFilter, IReadOnlyList<TrackedFile> removed,
        IReadOnlyList<TrackedFile> added, CancellationToken ct)
    {
        if (AddedFilesMatchOverwriteFilter)
        {
            // Every row of an added file must match the overwrite filter; with no filter nothing does, as in Java.
            foreach (var file in added)
            {
                var decoded = rowFilter is null ? file : file with { File = rowFilter.Decode(file.File) };
                if (rowFilter is null || !rowFilter.MayMatch(decoded) || !rowFilter.AllRowsMatch(decoded))
                    throw new CommitValidationException(
                        $"Cannot append file with rows that do not match filter: {rowFilter?.Filter.ToString() ?? "false"}: " +
                        file.File.FilePath);
            }
        }

        if (NoConflictingData)
        {
            // The rows read: the conflict filter, or the overwrite filter of a change that names no files, or all.
            var filter = ConflictDetectionFilter
                ?? (rowFilter is not null && removed.Count == 0 ? rowFilter.Filter : EngineeredWood.Expressions.Expressions.True);
            await validator.ValidateAddedDataFilesAsync(filter, ct).ConfigureAwait(false);
        }

        if (NoConflictingDeletes)
        {
            if (rowFilter is not null)
            {
                var filter = ConflictDetectionFilter ?? rowFilter.Filter;
                await validator.ValidateNoNewDeleteFilesAsync(filter, ct).ConfigureAwait(false);
                await validator.ValidateDeletedDataFilesAsync(filter, ct).ConfigureAwait(false);
            }
            if (removed.Count > 0)
                await validator.ValidateNoNewDeletesForDataFilesAsync(ConflictDetectionFilter, removed, ct).ConfigureAwait(false);
        }
    }
}
