// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.TableFormat;

/// <summary>
/// How a row-level DELETE or UPDATE removes the rows it changes from the data files that hold them. Both modes give the
/// same rows; they differ in what they write, and in what a reader must support.
/// </summary>
/// <remarks>
/// <para>In Delta Lake, see <c>DeltaTable.DeleteAsync</c> and <c>DeltaTable.UpdateAsync</c>. In Iceberg, see
/// <c>IcebergTable.DeleteAsync</c> and <c>IcebergTable.UpdateAsync</c>, where the modes are the table properties
/// <c>write.delete.mode</c> and <c>write.update.mode</c>: <see cref="DeletionVector"/> is <c>merge-on-read</c> and
/// <see cref="CopyOnWrite"/> is <c>copy-on-write</c>.</para>
/// </remarks>
public enum RowDeleteMode
{
    /// <summary>
    /// <para>Leave the data files as they are and record which of their rows are deleted (merge-on-read). An UPDATE
    /// writes the changed rows to new files.</para>
    /// <para>Delta Lake: a deletion vector, as <c>remove</c>(the old file and DV) and <c>add</c>(the same file with
    /// its new DV). No data is rewritten, and with <c>rowLevelRetry</c> it composes row by row with a concurrent
    /// delete of other rows in the same file. Needs <c>delta.enableDeletionVectors</c> and a reader that understands
    /// deletion vectors.</para>
    /// <para>Iceberg: a deletion vector in a format-version 3 table, and a position-delete file scoped to the data
    /// file in version 2. Version 1 has no delete files.</para>
    /// </summary>
    DeletionVector,

    /// <summary>
    /// <para>Rewrite each data file that holds a changed row: the new file holds its other rows, and for an UPDATE
    /// its changed rows; a file every row of which is deleted is removed without a replacement. Any reader can read
    /// the result. Row lineage is kept: a copied row keeps its id and the version or sequence number that last
    /// changed it.</para>
    /// <para>Delta Lake: plain <c>remove</c> and <c>add</c> actions, on any table. Iceberg: an <c>overwrite</c>
    /// snapshot, on any format version.</para>
    /// </summary>
    CopyOnWrite,
}
