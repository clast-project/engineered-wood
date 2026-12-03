// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>How strictly a change that removes rows is checked against the commits other writers made after the snapshot
/// it read (Iceberg Java's <c>IsolationLevel</c>). <see cref="OverwriteFiles.WithIsolation"/> and
/// <see cref="DeleteFiles.WithIsolation"/> turn on the checks as Spark does for a copy-on-write DELETE, UPDATE or
/// MERGE:</para>
/// <list type="bullet">
///   <item><see cref="Snapshot"/>: no other writer may have removed a file the change removes, nor added a delete file
///   that applies to its rows (<c>validateNoConflictingDeletes</c>).</item>
///   <item><see cref="Serializable"/>: also, no other writer may have added a data file that may hold a row the change
///   reads (<c>validateNoConflictingData</c>).</item>
/// </list>
/// <para><see cref="RowDelta.WithIsolation"/> turns on a row delta's checks as Spark does for a merge-on-read command
/// (see there).</para>
/// <para>Spark's defaults for <c>write.delete.isolation-level</c>, <c>write.update.isolation-level</c> and
/// <c>write.merge.isolation-level</c> are all <see cref="Serializable"/>.</para>
/// </summary>
public enum IsolationLevel
{
    /// <summary>Refuses concurrent deletes of the rows the change removes, but allows concurrent appends.</summary>
    Snapshot,

    /// <summary>Refuses concurrent deletes of the rows the change removes, and concurrent appends of rows it reads.</summary>
    Serializable,
}
