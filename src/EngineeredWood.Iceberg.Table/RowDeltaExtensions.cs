// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Data;

/// <summary>Adds what a delete-file writer wrote to a <see cref="RowDelta"/>.</summary>
public static class RowDeltaExtensions
{
    /// <summary>
    /// Adds <paramref name="written"/>'s delete files, removes the delete files they supersede, and checks at commit
    /// that the data files they delete from are still in the table (<see cref="RowDelta.ValidateDataFilesExist"/>), as
    /// Spark's merge-on-read write does with what its delete writers return.
    /// </summary>
    /// <param name="delta">The change.</param>
    /// <param name="written">What <see cref="IcebergDeletionVectorWriter"/> or <see cref="IcebergPositionDeleteWriter"/>
    /// wrote.</param>
    /// <returns><paramref name="delta"/>.</returns>
    public static RowDelta AddDeletes(this RowDelta delta, DeleteWriteResult written)
    {
        if (delta is null) throw new ArgumentNullException(nameof(delta));
        if (written is null) throw new ArgumentNullException(nameof(written));
        foreach (var file in written.DeleteFiles)
            delta.AddDeletes(file);
        foreach (var file in written.RewrittenDeleteFiles)
            delta.RemoveDeletes(file);
        if (written.ReferencedDataFiles.Count > 0)
            delta.ValidateDataFilesExist(written.ReferencedDataFiles);
        return delta;
    }
}
