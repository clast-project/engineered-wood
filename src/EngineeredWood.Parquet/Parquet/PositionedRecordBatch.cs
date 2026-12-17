// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.Parquet;

/// <summary>
/// A batch read from a Parquet file, with the position of its first row in the file: rows before it
/// that pruning skipped still count.
/// </summary>
/// <param name="Batch">The rows.</param>
/// <param name="FirstRow">The file position (counted from the file's first row) of the batch's first row;
/// its other rows follow contiguously.</param>
public readonly record struct PositionedRecordBatch(RecordBatch Batch, long FirstRow)
{
    /// <summary>
    /// Whether the next batch of the read is another view of the same decoded rows, sharing this one's buffers: the
    /// views of a nested row group decoded whole (#1210). A read's memory budget charges those buffers once, for the
    /// views together.
    /// </summary>
    internal bool SharesBuffersWithNext { get; init; }

    /// <summary>Whether <paramref name="other"/> is the same batch at the same position. The internal
    /// <see cref="SharesBuffersWithNext"/> is not part of it: equality is as it was before that was added.</summary>
    public bool Equals(PositionedRecordBatch other) =>
        EqualityComparer<RecordBatch>.Default.Equals(Batch, other.Batch) && FirstRow == other.FirstRow;

    /// <inheritdoc/>
    public override int GetHashCode() =>
        (EqualityComparer<RecordBatch>.Default.GetHashCode(Batch) * -1521134295) + FirstRow.GetHashCode();
}
