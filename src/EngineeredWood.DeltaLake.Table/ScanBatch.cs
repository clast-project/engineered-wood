// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Arrow;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// A batch one unit of a scan hands to <see cref="Scans.OrderedScan"/>, with what its memory budget needs to charge it
/// once (#1208): whether it shares its buffers with the unit's next batch (row slices of one decoded batch), and, when
/// the batch before it shares with it, the bytes it holds of its own beyond theirs (its metadata columns, say).
/// </summary>
internal readonly record struct ScanBatch(RecordBatch Batch, bool SharesWithNext, long OwnBytes)
{
    /// <summary>The first batch of a sharing run, or one that shares nothing: every buffer it holds.</summary>
    internal static long SizeOf(ScanBatch item) => ArrowSizes.EstimatedBytes(item.Batch);

    internal static bool Shares(ScanBatch item) => item.SharesWithNext;

    internal static long OwnBytesOf(ScanBatch item) => item.OwnBytes;

    internal static void Dispose(ScanBatch item) => item.Batch.Dispose();
}

/// <summary>
/// Marks the batches of one unit's read, in order, for <see cref="ScanBatch"/>: a batch after one that shares its
/// buffers with it is measured by the buffers it holds that none of the batches before it in their run holds. Compared
/// by buffer, so whatever a later step rebuilt for one slice alone (a widened column, a converted child, a metadata
/// column) is counted, and what it still shares is not.
/// </summary>
internal sealed class ScanBatchMarker(bool measure)
{
    // The buffers of the current sharing run's batches so far; null between runs.
    private HashSet<ReadOnlyMemory<byte>>? _run;

    internal ScanBatch Next(RecordBatch batch, bool sharesWithNext)
    {
        if (!measure)
            return new ScanBatch(batch, sharesWithNext, 0);

        long own = 0;
        if (_run is not null)
        {
            own = ArrowSizes.BytesBeyond(batch, _run);
        }
        else if (sharesWithNext)
        {
            _run = new HashSet<ReadOnlyMemory<byte>>();
            ArrowSizes.BytesBeyond(batch, _run);
        }

        if (!sharesWithNext)
            _run = null;
        return new ScanBatch(batch, sharesWithNext, own);
    }
}
