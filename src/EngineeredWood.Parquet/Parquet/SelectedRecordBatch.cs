// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.Parquet;

/// <summary>
/// A batch returned by <see cref="ParquetFileReader.ReadSelectedAsync"/>, with the file position of each of
/// its rows. Its rows need not be contiguous in the file: rows a filter dropped may lie between them.
/// </summary>
/// <param name="Batch">The rows.</param>
/// <param name="Positions">Where each row is in the file.</param>
public readonly record struct SelectedRecordBatch(RecordBatch Batch, RowPositions Positions) : IDisposable
{
    /// <summary>
    /// Whether the next batch of the read is another slice of the same decoded rows, sharing this one's buffers
    /// (#1193): a read's memory budget charges those buffers once, for the slices together.
    /// </summary>
    internal bool SharesBuffersWithNext { get; init; }

    /// <summary>
    /// Whether the next batch of the read is cut from the same view of a decode as this one (#1211 review): one of a
    /// few runs of its rows. What the view holds of its own is measured with its first slice, and its other slices
    /// hold it too.
    /// </summary>
    internal bool SameViewAsNext { get; init; }

    /// <summary>Disposes the batch and the positions.</summary>
    public void Dispose()
    {
        Batch?.Dispose();
        Positions.Explicit?.Dispose();
    }
}
