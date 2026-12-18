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
/// <para>A later batch is compared only with buffers whose charge outlives it in the scan's queue (#1218 review): the
/// run's first batch's (and its decode's), charged until the run's last batch is taken, and those the earlier slices of
/// its own view hold of their own, charged until the view's last slice is taken. What an earlier view held of its own
/// is released when that view is taken, so a later view that shares it is charged it again: a host's views may share a
/// buffer the run's first does not (a dictionary two decodes share), and that is counted twice rather than not at all.</para>
/// </summary>
internal sealed class SharedRunMarker(bool measure)
{
    // The buffers charged until the current sharing run ends: its first batch's, and its decode's; null between runs.
    private HashSet<ReadOnlyMemory<byte>>? _run;

    // The run's buffers and those the current view's slices so far hold of their own, charged until the view's last
    // slice; null when the next batch starts a view.
    private HashSet<ReadOnlyMemory<byte>>? _view;

    /// <summary>What <paramref name="batch"/> holds beyond the run it continues (0 when it starts one, or when not
    /// measuring); <paramref name="sharesWithNext"/> says whether the run goes on past it, and
    /// <paramref name="sameViewAsNext"/> whether the next batch is cut from the same view.</summary>
    internal long Next(RecordBatch batch, bool sharesWithNext, bool sameViewAsNext = false) =>
        Mark(batch, sharesWithNext, sameViewAsNext: sameViewAsNext).Own;

    /// <summary>
    /// <see cref="Next"/>, and for a batch built from a view of a decode the next batches go on reading
    /// (<paramref name="decode"/>: the view's buffers as read, <see cref="ArrowSizes.BuffersOf"/>), what that decode
    /// holds beyond the batch (#1211 review). A step may have let the view's buffers go (a gather's copy, a widened
    /// column), but the decode stays allocated while a view of it is read: when the batch starts a run, that is
    /// <c>Held</c>, for the run's charge, and no later view counts it again. A run is one decode's, so a later batch's
    /// decode is the one the run's first counted, and is not asked about.
    /// </summary>
    internal (long Own, long Held) Mark(
        RecordBatch batch, bool sharesWithNext, IReadOnlyList<ReadOnlyMemory<byte>>? decode = null,
        bool sameViewAsNext = false)
    {
        if (!measure)
            return (0, 0);

        long own = 0, held = 0;
        if (_run is not null)
        {
            _view ??= new HashSet<ReadOnlyMemory<byte>>(_run);
            own = ArrowSizes.BytesBeyond(batch, _view);
        }
        else if (sharesWithNext)
        {
            // The run's first batch: its charge lasts the run, so its slices after it are compared with the run alone.
            _run = new HashSet<ReadOnlyMemory<byte>>();
            ArrowSizes.BytesBeyond(batch, _run);
            if (decode is not null)
                held = ArrowSizes.BytesBeyond(decode, _run);
        }

        if (!sharesWithNext)
            _run = null;
        if (!sharesWithNext || !sameViewAsNext)
            _view = null;
        return (own, held);
    }
}
