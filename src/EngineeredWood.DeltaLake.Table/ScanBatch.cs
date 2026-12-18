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
    /// <summary>Whether the next batch is cut from the same view of a decode (#1211 review): its other slices hold what
    /// this one's view holds of its own.</summary>
    internal bool SameViewAsNext { get; init; }

    internal static bool SameView(ScanBatch item) => item.SameViewAsNext;

    /// <summary>When the batch starts a sharing run, what the decode the run's later views read holds beyond it: a
    /// gather or a reshaping let its view's buffers go, but the decode stays allocated (#1211 review).</summary>
    internal long HeldBytes { get; init; }

    /// <summary>How many views of the batch's decode were dropped whole since the batch before it (#1211 review).</summary>
    internal int ViewsDroppedBefore { get; init; }

    internal static int DroppedBefore(ScanBatch item) => item.ViewsDroppedBefore;

    /// <summary>The first batch of a sharing run, or one that shares nothing: every buffer it holds, and the decode
    /// the run's later views read.</summary>
    internal static long SizeOf(ScanBatch item) => ArrowSizes.EstimatedBytes(item.Batch) + item.HeldBytes;

    internal static bool Shares(ScanBatch item) => item.SharesWithNext;

    internal static long OwnBytesOf(ScanBatch item) => item.OwnBytes;

    internal static void Dispose(ScanBatch item) => item.Batch.Dispose();
}

/// <summary>
/// Marks the batches of one unit's read, in order, for <see cref="ScanBatch"/>, measuring each as
/// <see cref="SharedRunMarker"/> does.
/// </summary>
internal sealed class ScanBatchMarker(bool measure)
{
    private readonly SharedRunMarker _marker = new(measure);

    /// <summary>The batch, marked: <paramref name="decode"/> is the buffers of the view it came from, when the next view
    /// goes on reading its decode; <paramref name="viewsDroppedBefore"/>, the views of that decode dropped whole since
    /// the batch before it.</summary>
    internal ScanBatch Next(
        RecordBatch batch, bool sharesWithNext, bool sameViewAsNext = false,
        IReadOnlyList<ReadOnlyMemory<byte>>? decode = null, int viewsDroppedBefore = 0)
    {
        var (own, held) = _marker.Mark(batch, sharesWithNext, decode, sameViewAsNext);
        return new(batch, sharesWithNext, own)
        {
            SameViewAsNext = sharesWithNext && sameViewAsNext,
            HeldBytes = held,
            ViewsDroppedBefore = viewsDroppedBefore,
        };
    }
}
