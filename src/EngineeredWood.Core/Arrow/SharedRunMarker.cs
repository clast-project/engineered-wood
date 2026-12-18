// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.Arrow;

/// <summary>
/// Measures the batches of one unit of a scan, in order, for a budget that charges memory several batches share once
/// (<c>OrderedScan</c>'s <c>sharesWithNext</c> and <c>sharedSizeOf</c>, #1208): a batch after one that shares its
/// buffers with it holds of its own the buffers none of the batches before it in their run holds. Compared by buffer,
/// so whatever a later step rebuilt for one batch alone (a widened column, a copy, a metadata column) is counted, and
/// what it still shares is not. A run may span levels of sharing: the views of one decode, each cut into slices (#1210).
/// </summary>
internal sealed class SharedRunMarker(bool measure)
{
    // The buffers of the current sharing run's batches so far; null between runs.
    private HashSet<ReadOnlyMemory<byte>>? _run;

    /// <summary>What <paramref name="batch"/> holds beyond the run it continues (0 when it starts one, or when not
    /// measuring); <paramref name="sharesWithNext"/> says whether the run goes on past it.</summary>
    internal long Next(RecordBatch batch, bool sharesWithNext) => Mark(batch, sharesWithNext).Own;

    /// <summary>
    /// <see cref="Next"/>, and for a batch built from a view of a decode the next batches go on reading
    /// (<paramref name="decode"/>: the view's buffers as read, <see cref="ArrowSizes.BuffersOf"/>), what that decode
    /// holds beyond the batch (#1211 review). A step may have let the view's buffers go (a gather's copy, a widened
    /// column), but the decode stays allocated while a view of it is read: when the batch starts a run, that is
    /// <c>Held</c>, for the run's charge, and no later view counts it again. A run is one decode's, so a later batch's
    /// decode is the one the run's first counted, and is not asked about.
    /// </summary>
    internal (long Own, long Held) Mark(
        RecordBatch batch, bool sharesWithNext, IReadOnlyList<ReadOnlyMemory<byte>>? decode = null)
    {
        if (!measure)
            return (0, 0);

        long own = 0, held = 0;
        if (_run is not null)
        {
            own = ArrowSizes.BytesBeyond(batch, _run);
        }
        else if (sharesWithNext)
        {
            _run = new HashSet<ReadOnlyMemory<byte>>();
            ArrowSizes.BytesBeyond(batch, _run);
            if (decode is not null)
                held = ArrowSizes.BytesBeyond(decode, _run);
        }

        if (!sharesWithNext)
            _run = null;
        return (own, held);
    }
}
