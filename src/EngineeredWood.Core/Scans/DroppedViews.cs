// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Scans;

/// <summary>
/// Counts, for a step between a read and its scan that may drop a view of a decode whole (every row of it deleted), the
/// views of the current decode dropped since the last one it handed on (#1211 review). The read reserved each view of
/// a decode after the first as it came (<see cref="ScanReservation.ReserveNextAsync(bool, long, long, CancellationToken)"/>);
/// the next view handed on says how many before it were dropped, and the scan releases their reservations
/// (<see cref="ScanReservation.ReleaseDropped"/>). Counted per decode: the read releases what is left of a decode's
/// reservations when it starts the next.
/// </summary>
internal struct DroppedViews
{
    private int _count;
    private bool _inDecode;

    /// <summary>A view of the read comes: <paramref name="sharesWithNext"/> says whether the decode goes on past it.</summary>
    internal void Next(bool sharesWithNext)
    {
        if (!_inDecode)
            _count = 0;
        _inDecode = sharesWithNext;
    }

    /// <summary>The view was dropped whole.</summary>
    internal void Dropped() => _count++;

    /// <summary>The view was handed on: the views dropped before it, which it carries to the scan.</summary>
    internal int HandedOn()
    {
        int count = _count;
        _count = 0;
        return count;
    }
}
