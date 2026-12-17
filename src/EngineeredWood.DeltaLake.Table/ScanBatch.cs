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

    /// <summary>The first batch of a sharing run, or one that shares nothing: every buffer it holds.</summary>
    internal static long SizeOf(ScanBatch item) => ArrowSizes.EstimatedBytes(item.Batch);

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

    internal ScanBatch Next(RecordBatch batch, bool sharesWithNext, bool sameViewAsNext = false) =>
        new(batch, sharesWithNext, _marker.Next(batch, sharesWithNext)) { SameViewAsNext = sharesWithNext && sameViewAsNext };
}
