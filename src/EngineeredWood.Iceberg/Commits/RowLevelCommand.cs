// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// The SQL command a <see cref="RowDelta"/> commits, which decides the checks
/// <see cref="RowDelta.WithIsolation"/> turns on, as Spark's merge-on-read write decides them.
/// </summary>
public enum RowLevelCommand
{
    /// <summary>A DELETE: only removes rows, so a concurrent delete of the same rows is harmless.</summary>
    Delete,

    /// <summary>An UPDATE: writes new versions of the rows it deletes, so a concurrent delete of them conflicts.</summary>
    Update,

    /// <summary>A MERGE: checked as an <see cref="Update"/>.</summary>
    Merge,
}
