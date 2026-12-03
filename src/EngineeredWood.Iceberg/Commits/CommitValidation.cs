// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Planning;

namespace EngineeredWood.Iceberg;

/// <summary>
/// The conflict checks a change asked for, which <see cref="SnapshotProducer"/> runs once it knows which files the
/// change removes, before it refuses a file that only partly matches or is missing (Iceberg Java validates before it
/// filters manifests). <see cref="OverwriteValidation"/> holds an overwrite's and a delete's, and
/// <see cref="RowDeltaValidation"/> a row delta's.
/// </summary>
internal abstract class CommitValidation
{
    /// <summary>The snapshot the change read (<c>validateFromSnapshot</c>); null checks the whole history.</summary>
    public long? StartingSnapshotId { get; set; }

    /// <summary>The rows the change read (<c>conflictDetectionFilter</c>).</summary>
    public Predicate? ConflictDetectionFilter { get; set; }

    /// <summary>Whether any check is on: when not, the producer runs none.</summary>
    public abstract bool IsActive { get; }

    /// <summary>Runs the checks asked for, in Java's order.</summary>
    /// <param name="validator">Reads the history since the starting snapshot.</param>
    /// <param name="rowFilter">The rows the change deletes by filter, bound to the table; null when it deletes none
    /// that way.</param>
    /// <param name="removed">The data files the change removes by name, as the table holds them.</param>
    /// <param name="added">The data files the change adds, each under its spec.</param>
    /// <param name="ct">Cancellation token.</param>
    public abstract ValueTask ValidateAsync(
        ConflictValidator validator, RowFilter? rowFilter, IReadOnlyList<TrackedFile> removed,
        IReadOnlyList<TrackedFile> added, CancellationToken ct);
}
