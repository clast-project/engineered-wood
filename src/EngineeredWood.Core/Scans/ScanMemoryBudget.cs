// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Memory;

namespace EngineeredWood.Scans;

/// <summary>
/// A unit's handle on the scan's <see cref="ScanMemoryBudget"/>: a unit is one file of a table scan, or one row
/// group of a Parquet file. The unit's read calls <see cref="ReserveNextAsync(CancellationToken)"/> before it DECODES
/// each item, so the memory a decode is about to use is counted before it is used; the pipeline then trues the
/// reservation up to the item's measured size (<see cref="Settle"/>). Not thread-safe: one unit's read uses it from
/// one logical flow.
/// </summary>
internal sealed class ScanReservation
{
    private readonly ScanMemoryBudget? _budget;
    private readonly int _unit;
    private long _pending;
    // What later views of a decode reserved (ReserveNextAsync with shared), oldest first: each is
    // settled by the item it was reserved for (SettleShared), which may be measured after the next view's is made.
    private Queue<long>? _sharedPending;
    // The most a later view of a decode has been seen to hold of its own (SettleShared), once one has been measured.
    private long _sharedEstimate;
    private bool _sharedSeen;
    private long _estimate;
    private long _held;

    internal ScanReservation(ScanMemoryBudget? budget, int unit)
    {
        _budget = budget;
        _unit = unit;
    }

    /// <summary>A reservation that reserves nothing, for a read that is not part of a parallel scan.</summary>
    internal static ScanReservation None { get; } = new(null, 0);

    /// <summary>The cap of the scan this reserves from, or null when it reserves from none.</summary>
    internal long? BudgetBytes => _budget?.MaxBytes;

    /// <summary>A lower bound for every reservation of this unit — for a Parquet file, its largest row
    /// group's uncompressed size over the projected columns; for one row group, that row group's, scaled by
    /// how far decoded batches have exceeded the footer so far.</summary>
    internal void SetInitialEstimate(long bytes) => Observe(bytes);

    /// <summary>
    /// Bytes the unit's HOST adds to each row of a decoded batch before handing it on: columns its read never
    /// decodes but the item the scan settles carries, such as a Delta table's partition values, the NULLs of a
    /// column a file predates, or a scan's metadata columns (#851). Set by the host before the read; the reader's
    /// first reservation adds them for the rows its first batch can hold (<see cref="SetInitialEstimate(long, long)"/>).
    /// Later reservations need not: they are the largest item measured, which carries them.
    /// </summary>
    internal long AddedBytesPerRow { get; set; }

    /// <summary>
    /// As <see cref="AddedBytesPerRow"/>, for bytes the host adds per row the reader DECODES rather than per row of
    /// the batch: what it adds per element of a list or map, whose elements per row the host knows only on average
    /// over a row group. A batch's elements may be the row group's in any share (#854 review), but never more than
    /// all of them, which this many decoded rows bound.
    /// </summary>
    internal long AddedBytesPerDecodedRow { get; set; }

    /// <summary>
    /// <see cref="SetInitialEstimate(long)"/> for a reader whose first batch decodes to <paramref name="bytes"/> and
    /// holds at most <paramref name="rows"/> rows, to which the host adds <see cref="AddedBytesPerRow"/> each.
    /// </summary>
    internal void SetInitialEstimate(long bytes, long rows) => SetInitialEstimate(bytes, rows, rows);

    /// <summary>
    /// <see cref="SetInitialEstimate(long, long)"/> for a first batch of at most <paramref name="rows"/> rows sliced from
    /// a decode of at most <paramref name="decodedRows"/>, to which the host adds <see cref="AddedBytesPerRow"/> and
    /// <see cref="AddedBytesPerDecodedRow"/>.
    /// </summary>
    internal void SetInitialEstimate(long bytes, long rows, long decodedRows) =>
        Observe(WithAddedBytes(WithAddedBytes(bytes, AddedBytesPerRow, rows), AddedBytesPerDecodedRow, decodedRows));

    /// <summary><paramref name="bytes"/> plus <paramref name="addedBytesPerRow"/> for each of <paramref name="rows"/>
    /// rows, saturating at <see cref="MemoryBudget.MaxCharge"/> as every estimate does rather than wrapping (#852
    /// review round 2).</summary>
    internal static long WithAddedBytes(long bytes, long addedBytesPerRow, long rows)
    {
        bytes = Math.Min(Math.Max(bytes, 0), MemoryBudget.MaxCharge);
        long added = addedBytesPerRow > 0 && rows > 0
            ? (rows > MemoryBudget.MaxCharge / addedBytesPerRow ? MemoryBudget.MaxCharge : addedBytesPerRow * rows)
            : 0;
        return added > MemoryBudget.MaxCharge - bytes ? MemoryBudget.MaxCharge : bytes + added;
    }

    /// <summary>
    /// A size this unit's reads have been seen to reach — a RAW decoded batch, before a deletion vector or a
    /// row selection shrinks it. Reservations are the LARGEST size seen, never the last one: reserving the
    /// last would let a small batch (a deletion vector's survivors, a short final row group) set up an
    /// underestimate of the full-size batch after it. So a reservation can only fall short on a unit's
    /// first batch, or on one larger than any before it.
    /// </summary>
    /// <summary>What this unit's next reservation will be, for tests.</summary>
    internal long Estimate => _estimate;

    internal void Observe(long bytes)
    {
        // An estimate past MaxCharge can only come from a corrupt footer; capped, so the totals cannot wrap.
        if (bytes > _estimate)
            _estimate = Math.Min(bytes, MemoryBudget.MaxCharge);
    }

    /// <summary>Waits until the budget can take the next item, then reserves for it. A reservation still
    /// pending from the previous call — its item was dropped before reaching the pipeline, e.g. a batch every
    /// row of which a deletion vector removed — is released first.</summary>
    internal ValueTask ReserveNextAsync(CancellationToken cancellationToken)
    {
        if (_budget is null)
            return default;
        ReleasePending();
        return ReserveCoreAsync(cancellationToken);
    }

    /// <summary>
    /// Whether the scan charges a run of items sharing memory once (<c>OrderedScan</c>'s <c>sharesWithNext</c>), with
    /// its first item: then a view of a decode already made is reserved as what it adds
    /// (<see cref="ReserveNextAsync(bool, long, long, CancellationToken)"/>). A scan that charges each item on its own (one
    /// whose items are copies of the rows a view holds) reserves each in full, the decode the views hold included.
    /// </summary>
    internal bool ChargesSharedRunsOnce { get; init; }

    /// <summary>
    /// <see cref="ReserveNextAsync(CancellationToken)"/>, unless <paramref name="shared"/> and the scan charges a run of
    /// items sharing memory once (<see cref="ChargesSharedRunsOnce"/>): the next item is another view of the decode the
    /// item before it is (#1210), which decodes nothing new, so the decode is not reserved again.
    /// Only what the host adds to the view is, its own: the largest a later view has been seen to hold of its own, and
    /// at least what the host adds to a batch of <paramref name="rows"/> rows (<see cref="AddedBytesPerRow"/>). Until a
    /// later view has been measured, what it adds per element (<see cref="AddedBytesPerDecodedRow"/>) is bounded by
    /// the decode's <paramref name="decodedRows"/> rows, as for a first batch: the view's rows may hold any share of
    /// the decode's elements. As every reservation, it can fall short only for the first later view, or for one larger
    /// than any before it. The view settles it (<see cref="SettleShared"/>), once. It is kept apart from
    /// the reservation still pending, which this leaves as it is: a step between the read and the scan may hold an item
    /// back until the next view has come (<see cref="SharedRunTail{T}"/>), so the item before may be settled after this
    /// one is reserved; or the item before was dropped (every row of it deleted), the decode its reservation covers has
    /// not been charged, and the next view, if it is the first a scan is handed, is charged the decode when it is
    /// measured (<see cref="Settle"/>).
    /// </summary>
    internal ValueTask ReserveNextAsync(bool shared, long rows, long decodedRows, CancellationToken cancellationToken)
    {
        if (!shared || !ChargesSharedRunsOnce)
            return ReserveNextAsync(cancellationToken);
        if (_budget is null)
            return default;
        long added = WithAddedBytes(0, AddedBytesPerRow, rows);
        if (!_sharedSeen)
            added = WithAddedBytes(added, AddedBytesPerDecodedRow, decodedRows);
        added = Math.Max(added, _sharedEstimate);
        if (added > 0)
            return ReserveSharedCoreAsync(added, cancellationToken);
        // Queued even when nothing is reserved: each view settles its own entry, in order.
        (_sharedPending ??= new()).Enqueue(0);
        return default;
    }

    private async ValueTask ReserveSharedCoreAsync(long bytes, CancellationToken cancellationToken)
    {
        await _budget!.ReserveAsync(_unit, bytes, cancellationToken).ConfigureAwait(false);
        (_sharedPending ??= new()).Enqueue(bytes);
    }

    private async ValueTask ReserveCoreAsync(CancellationToken cancellationToken)
    {
        if (SizedByScan)
        {
            _pending = await _budget!.ReserveSizedByScanAsync(_unit, _estimate, cancellationToken).ConfigureAwait(false);
            return;
        }
        await _budget!.ReserveAsync(_unit, _estimate, cancellationToken).ConfigureAwait(false);
        _pending = _estimate;
    }

    /// <summary>
    /// Whether this unit's read has no estimate of its own before its first decode (a file read through the codec seam,
    /// which has no footer to size one by, #1217): then each reservation is at least the largest decode any unit of the
    /// scan has measured (<see cref="MeasureDecode"/>), and until one has been measured, a unit other than the front one
    /// waits for it (<see cref="ScanMemoryBudget.ReserveSizedByScanAsync"/>). Reserving nothing, every unit of the
    /// window would decode at once, whatever the budget. Set by the read before its first reservation.
    /// </summary>
    internal bool SizedByScan { get; set; }

    /// <summary>
    /// A raw decoded batch of a unit <see cref="SizedByScan"/> measured <paramref name="bytes"/>: as
    /// <see cref="Observe"/>, and also charged at once, without waiting, past what was reserved for it
    /// (<see cref="Cover"/>), unless it is a later view of a decode (<paramref name="laterView"/>) reserved as what it
    /// adds; then told to the scan, for the units that have yet to measure a decode of their own. Charged before it is
    /// told: a unit that waited for the first measurement is woken by it, and must find the decode in the budget, not an
    /// empty budget that admits anything.
    /// </summary>
    internal void MeasureDecode(long bytes, bool laterView)
    {
        Observe(bytes);
        if (_budget is null || !SizedByScan)
            return;
        if (!laterView || !ChargesSharedRunsOnce)
            Cover(bytes);
        _budget.ObserveDecode(bytes);
    }

    /// <summary>
    /// Raises the pending reservation, part-way through an item's read, to <paramref name="bytes"/> plus what the host
    /// adds to a batch of at most <paramref name="rows"/> rows sliced from <paramref name="decodedRows"/>, waiting for
    /// room as <see cref="ReserveNextAsync(CancellationToken)"/> does. For a read that learns what its item needs only
    /// once it has begun: a two-pass read reserves its first pass, and its second once the first has said how many
    /// rows it keeps (#887).
    /// The raised reservation is the item's like any other: <see cref="Cover"/> charges only past it, and
    /// <see cref="Settle"/> or <see cref="ReleasePending"/> lets it go. It is also a lower bound for the unit's later
    /// reservations, as <see cref="SetInitialEstimate(long)"/> is.
    /// </summary>
    internal async ValueTask RaisePendingAsync(long bytes, long rows, long decodedRows, CancellationToken cancellationToken)
    {
        if (_budget is null)
            return;
        long target = WithAddedBytes(WithAddedBytes(bytes, AddedBytesPerRow, rows), AddedBytesPerDecodedRow, decodedRows);
        Observe(target);
        if (target <= _pending)
            return;
        await _budget.ReserveAsync(_unit, target - _pending, cancellationToken).ConfigureAwait(false);
        _pending = target;
    }

    /// <summary>The decoded item measured <paramref name="actual"/> bytes: its charge replaces the pending
    /// reservation. An item LARGER than its reservation is charged in full without waiting — it already
    /// exists — which is the one way the budget can be exceeded (see <see cref="ScanMemoryBudget"/>).</summary>
    internal void Settle(long actual)
    {
        if (_budget is null)
            return;
        _budget.Adjust(actual - _pending);
        _pending = 0;
        Observe(actual);
    }

    /// <summary>
    /// Replaces the oldest reservation of a later view of a decode (<see cref="ReserveNextAsync(bool, long, long,
    /// CancellationToken)"/>) with <paramref name="actual"/>, what an item after the first of a run of items sharing
    /// memory holds of its own (#1210): the first slice of a view after the run's first, which a view cut into slices
    /// settles once (<see cref="SettleSlice"/> charges its others). The pending reservation, which a run's first item
    /// settles, is left as it is; the estimate too, which own bytes alone never reach: they raise the estimate of later
    /// views' reservations instead.
    /// </summary>
    internal void SettleShared(long actual)
    {
        if (_budget is null)
            return;
        long reserved = _sharedPending is { Count: > 0 } ? _sharedPending.Dequeue() : 0;
        _budget.Adjust(actual - reserved);
        _sharedSeen = true;
        if (actual > _sharedEstimate)
            _sharedEstimate = Math.Min(actual, MemoryBudget.MaxCharge);
    }

    /// <summary>
    /// Charges <paramref name="actual"/>, what a slice of a view holds of its own after the view's first slice
    /// (<see cref="SettleShared"/>), which settled the view's reservation: a view cut into slices (a deletion vector's
    /// runs) was reserved once, as a whole (#1211 review).
    /// </summary>
    internal void SettleSlice(long actual)
    {
        if (_budget is null || actual == 0)
            return;
        _budget.Adjust(actual);
    }

    /// <summary>
    /// A raw batch the read is decoding now measured <paramref name="bytes"/>: the pending reservation is raised to
    /// cover it, charged at once without waiting (it already exists), as <see cref="Settle"/> charges an item larger
    /// than its reservation. For memory an item's read decodes but never yields, which no <see cref="Settle"/> would
    /// ever measure: a two-pass read's first pass (#848 review). <see cref="Settle"/> or <see cref="ReleasePending"/>
    /// lets it go with the rest of the reservation.</summary>
    internal void Cover(long bytes)
    {
        if (_budget is null)
            return;
        bytes = Math.Min(bytes, MemoryBudget.MaxCharge); // as in Observe
        if (bytes <= _pending)
            return;
        _budget.Adjust(bytes - _pending);
        Overdrawn += bytes - _pending;
        _pending = bytes;
    }

    /// <summary>What <see cref="Cover"/> has charged past the pending reservation, without waiting: for tests that a
    /// read's reservation covered every raw batch it decoded.</summary>
    internal long Overdrawn { get; private set; }

    /// <summary>
    /// Waits until the budget can take <paramref name="bytes"/> more, and holds them until
    /// <see cref="ReleaseHeld()"/>: memory the unit's read keeps for its whole life rather than per item — a
    /// Parquet row group's compressed column chunks, which its read holds across the batches it yields. Unlike
    /// a pending reservation, a hold is not replaced when an item is settled.
    /// </summary>
    internal async ValueTask HoldAsync(long bytes, CancellationToken cancellationToken)
    {
        if (_budget is null || bytes <= 0)
            return;
        bytes = Math.Min(bytes, MemoryBudget.MaxCharge); // as in Observe
        await _budget.ReserveAsync(_unit, bytes, cancellationToken).ConfigureAwait(false);
        _held += bytes;
        HeldPeak = Math.Max(HeldPeak, _held);
    }

    /// <summary>The most this reservation has held at once (<see cref="HoldAsync"/>, <see cref="TryHoldAhead"/>): for
    /// tests of what a read holds apart from its decodes.</summary>
    internal long HeldPeak { get; private set; }

    /// <summary>
    /// Holds <paramref name="bytes"/> as <see cref="HoldAsync"/> does, for bytes a read fetches AHEAD of the item it
    /// decodes next, without waiting: true if they are held. The front unit takes them even over the budget, as it
    /// does its decode — the consumer waits on it, so what it fetches ahead is wanted next — and its reader bounds
    /// how far ahead it reads. Any other unit takes them only if they fit now and no unit before it waits for room,
    /// so a read-ahead never delays an item the consumer wants sooner.
    /// </summary>
    internal bool TryHoldAhead(long bytes)
    {
        if (_budget is null || bytes <= 0)
            return true;
        bytes = Math.Min(bytes, MemoryBudget.MaxCharge); // as in Observe
        if (!_budget.TryReserveAhead(_unit, bytes))
            return false;
        _held += bytes;
        HeldPeak = Math.Max(HeldPeak, _held);
        return true;
    }

    /// <summary>Releases what <see cref="HoldAsync"/> and <see cref="TryHoldAhead"/> held. Safe to call more than
    /// once.</summary>
    internal void ReleaseHeld()
    {
        if (_budget is null || _held == 0)
            return;
        _budget.Adjust(-_held);
        _held = 0;
    }

    /// <summary>Releases <paramref name="bytes"/> of what <see cref="HoldAsync"/> and <see cref="TryHoldAhead"/>
    /// held: one row group's, of a read that holds several.</summary>
    internal void ReleaseHeld(long bytes)
    {
        if (_budget is null)
            return;
        bytes = Math.Min(Math.Min(bytes, MemoryBudget.MaxCharge), _held); // as held
        if (bytes <= 0)
            return;
        _budget.Adjust(-bytes);
        _held -= bytes;
    }

    /// <summary>
    /// Releases the oldest <paramref name="views"/> reservations of later views of a decode
    /// (<see cref="ReserveNextAsync(bool, long, long, CancellationToken)"/>), which no item will settle (#1211 review):
    /// views a step between the read and the scan dropped whole (every row of them deleted). A run's first item that is
    /// not its decode's first view counts its own too, as it settles the decode's reservation instead
    /// (<see cref="Settle"/>). Called before the item after them is settled, so that the reservations of dropped views
    /// do not add up until the decode's last view.
    /// </summary>
    internal void ReleaseDropped(int views)
    {
        if (_budget is null)
            return;
        long released = 0;
        int dequeued = 0;
        for (; views > 0 && _sharedPending is { Count: > 0 }; views--, dequeued++)
            released += _sharedPending.Dequeue();
        if (dequeued != 0)
            _budget.CountDroppedViews(dequeued);
        if (released != 0)
            _budget.Adjust(-released);
    }

    internal void ReleasePending()
    {
        if (_budget is null)
            return;
        long pending = _pending;
        while (_sharedPending is { Count: > 0 })
            pending += _sharedPending.Dequeue();
        if (pending == 0)
            return;
        _budget.Adjust(-pending);
        _pending = 0;
    }
}


/// <summary>
/// The bytes an <see cref="OrderedScan"/> may hold: reserved for items being decoded, plus items queued
/// for the consumer. They are charged to a <see cref="MemoryBudget"/> of the scan's own, capped at the scan's
/// limit — a root when the scan is given no budget, otherwise a child of the one it is given, so that the
/// scan's charges also count against that budget's total (#719). A reservation is admitted when it fits at
/// every level, and otherwise waits for some to be freed — with two exceptions that keep the scan moving:
/// <list type="bullet">
/// <item>A level that is EMPTY admits one item even if it alone is larger than that level's cap.</item>
/// <item>The unit is the FRONT unit and has nothing queued: the consumer is waiting on exactly this unit, so
/// making it wait for the units behind it to drain would deadlock (they drain only after it). It may run
/// over the budget by the one item it is decoding — over EVERY level, since a shared parent may be full of
/// other scans' items, and another scan's consumer may be waiting on this one.</item>
/// </list>
/// <para><b>Order.</b> Room goes to units in unit order: a unit is not admitted while one nearer the front of
/// this scan waits, even if its own reservation would fit (#829). Otherwise the units furthest back, of which
/// a wide window dispatches many, take the room as it frees: they decode items the consumer will not want for
/// a long time, and the units just behind the front cannot read until each in turn becomes the front — a wider
/// window then runs SLOWER than a narrow one. The ordering is within one scan; scans sharing a parent still
/// compete for the parent's room as before.</para>
/// <para><b>Underestimates.</b> A reservation is an estimate made before the decode, and an item that comes
/// out larger is charged in full without waiting (it already exists). Each unit reserves the largest size it
/// has seen (<see cref="ScanReservation.Observe"/>), so this happens only on a unit's first item — reserved
/// from the Parquet footer, which UNDERestimates dictionary-encoded strings — or on an item larger than any
/// before it. The peak is therefore about the budget, plus one item, plus each in-flight unit's shortfall on
/// its first item: up to the window's worth of first batches when every footer estimate is badly low.</para>
/// <para><b>No estimate.</b> A unit with no footer (<see cref="ScanReservation.SizedByScan"/>, a file read through the
/// codec seam) reserves at least the largest decode the scan has measured (<see cref="ObserveDecode"/>). Before any
/// has been, only the front unit reads; the others wait for its first decode, so a scan's first window is not
/// decoded all at once, unreserved (#1217).</para>
/// </summary>
internal sealed class ScanMemoryBudget
{
    private readonly MemoryBudget _memory;
    private readonly object _gate;
    private readonly Dictionary<int, int> _queued = [];
    // The units waiting for room, by ordinal, so the nearest the front is First(); the count is how many of a
    // unit's reservations wait (one, in practice: a unit reserves from one logical flow).
    private readonly SortedDictionary<int, int> _waiting = new();
    private int _head;
    private bool _cancelled;
    private bool _closed;

    /// <summary>A scan of its own, capped at <paramref name="maxBytes"/>, and also within
    /// <paramref name="parent"/> when one is given.</summary>
    internal ScanMemoryBudget(long maxBytes, MemoryBudget? parent = null)
    {
        _memory = parent?.CreateChild(maxBytes) ?? new MemoryBudget(maxBytes);
        _gate = _memory.Gate;
    }

    /// <summary>The cap the scan was given.</summary>
    internal long MaxBytes => _memory.MaxBytes;

    /// <summary>Bytes reserved or queued right now.</summary>
    internal long Used => _memory.UsedBytes;

    /// <summary>The most bytes ever reserved or queued at once.</summary>
    internal long Peak => _memory.PeakBytes;

    internal async ValueTask ReserveAsync(int unit, long bytes, CancellationToken cancellationToken) =>
        await ReserveCoreAsync(unit, bytes, sizedByScan: false, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// <see cref="ReserveAsync"/> for a unit with no estimate of its own before its first decode
    /// (<see cref="ScanReservation.SizedByScan"/>): reserves the larger of <paramref name="bytes"/>, the unit's own
    /// estimate, and the largest decode the scan has measured (<see cref="ObserveDecode"/>), read again each time the
    /// unit wakes, and returns what it reserved. While neither is known (<paramref name="bytes"/> is 0 and the scan has
    /// measured nothing), only the front unit is admitted, reserving nothing: the others wait for its first decode to
    /// be measured, or to become the front themselves (#1217).
    /// </summary>
    internal ValueTask<long> ReserveSizedByScanAsync(int unit, long bytes, CancellationToken cancellationToken) =>
        ReserveCoreAsync(unit, bytes, sizedByScan: true, cancellationToken);

    // The largest raw decode a unit sized by the scan has measured; -1 until one has. Under _gate.
    private long _largestDecode = -1;

    /// <summary>The largest decode measured for units with no estimate of their own (<see cref="ObserveDecode"/>), or
    /// null before one has been: for tests.</summary>
    internal long? LargestDecode
    {
        get
        {
            lock (_gate)
                return _largestDecode < 0 ? null : _largestDecode;
        }
    }

    /// <summary>
    /// A unit with no estimate of its own (<see cref="ScanReservation.SizedByScan"/>) measured a raw decode of
    /// <paramref name="bytes"/>: the least the scan's other such units reserve from now on. The first wakes the units
    /// waiting for it (<see cref="ReserveSizedByScanAsync"/>).
    /// </summary>
    internal void ObserveDecode(long bytes)
    {
        bytes = Math.Min(Math.Max(bytes, 0), MemoryBudget.MaxCharge); // as in ScanReservation.Observe
        lock (_gate)
        {
            if (bytes <= _largestDecode)
                return;
            bool first = _largestDecode < 0;
            _largestDecode = bytes;
            if (first)
                _memory.SignalLocked();
        }
    }

    private async ValueTask<long> ReserveCoreAsync(
        int unit, long bytes, bool sizedByScan, CancellationToken cancellationToken)
    {
        bool waiting = false;
        try
        {
            while (true)
            {
                Task changed;
                lock (_gate)
                {
                    if (_cancelled)
                        cancellationToken.ThrowIfCancellationRequested();
                    bool front = unit == _head && QueuedLocked(unit) == 0;
                    // In unit order: while a unit nearer the front waits, room that frees up is its, not this
                    // one's (#829). Taking it would decode this unit's item early, to sit in the budget until the
                    // consumer gets this far, while the units in between wait for room to read at all.
                    MemoryBudget? blocking = _memory;
                    long amount = bytes;
                    // Sized by the scan: no estimate yet unless one has been measured, which a waiting unit reads
                    // again each time it wakes. With none, only the front unit reads (#1217).
                    bool unknown = false;
                    if (sizedByScan)
                    {
                        if (_largestDecode >= 0)
                            amount = Math.Max(bytes, _largestDecode);
                        else
                            unknown = bytes == 0;
                    }
                    if ((front || (!unknown && !EarlierWaiterLocked(unit)))
                        && _memory.TryReserveLocked(amount, force: front, out blocking))
                    {
                        if (waiting)
                        {
                            StopWaitingLocked(unit);
                            waiting = false;
                        }
                        return amount;
                    }
                    if (!waiting)
                    {
                        _waiting[unit] = WaitingLocked(unit) + 1;
                        waiting = true;
                    }
                    // This scan's own budget signals releases, head changes, cancellation and an earlier unit
                    // ceasing to wait; a full parent signals only releases, so a wait on one also watches this
                    // scan's.
                    changed = ReferenceEquals(blocking, _memory)
                        ? _memory.ChangedLocked
                        : Task.WhenAny(blocking!.ChangedLocked, _memory.ChangedLocked);
                }
                await WaitAsync(changed, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (waiting)
            {
                lock (_gate)
                    StopWaitingLocked(unit);
            }
        }
    }

    /// <summary>Reserves <paramref name="bytes"/> for <paramref name="unit"/>'s read-ahead without waiting
    /// (<see cref="ScanReservation.TryHoldAhead"/>): forced for the head unit, otherwise only if they fit at every
    /// level and no unit nearer the front waits.</summary>
    internal bool TryReserveAhead(int unit, long bytes)
    {
        lock (_gate)
        {
            if (_cancelled)
                return false;
            if (unit == _head)
                return _memory.TryReserveLocked(bytes, force: true, out _);
            return !EarlierWaiterLocked(unit) && _memory.TryReserveLocked(bytes, force: false, out _);
        }
    }

    /// <summary>Whether a unit nearer the front than <paramref name="unit"/> is waiting for room.</summary>
    private bool EarlierWaiterLocked(int unit) => _waiting.Count != 0 && _waiting.Keys.First() < unit;

    private int WaitingLocked(int unit) => _waiting.TryGetValue(unit, out int n) ? n : 0;

    /// <summary>Takes one wait of <paramref name="unit"/> off the list, and wakes the waiters behind it: one of
    /// them may now be first in line.</summary>
    private void StopWaitingLocked(int unit)
    {
        int left = WaitingLocked(unit) - 1;
        if (left <= 0)
            _waiting.Remove(unit);
        else
            _waiting[unit] = left;
        _memory.SignalLocked();
    }

    internal void Adjust(long delta)
    {
        if (delta == 0)
            return;
        lock (_gate)
            _memory.AdjustLocked(delta);
    }

    internal void Enqueue(int unit)
    {
        lock (_gate)
            _queued[unit] = QueuedLocked(unit) + 1;
    }

    internal void Dequeue(int unit, long charge)
    {
        lock (_gate)
        {
            int left = QueuedLocked(unit) - 1;
            if (left <= 0)
                _queued.Remove(unit);
            else
                _queued[unit] = left;
            // A release wakes the waiters itself. With nothing charged they still need waking: the unit's queue
            // count changed, which can make it the front unit.
            if (charge != 0)
                _memory.AdjustLocked(-charge);
            else
                _memory.SignalLocked();
        }
    }

    internal void SetHead(int unit)
    {
        lock (_gate)
        {
            _head = unit;
            _memory.SignalLocked();
        }
    }

    /// <summary>Wakes every waiter so it can observe its own (now cancelled) token.</summary>
    internal void Cancel()
    {
        lock (_gate)
        {
            _cancelled = true;
            _memory.SignalLocked();
        }
    }

    /// <summary>
    /// The scan is over: hands back whatever is still charged to it. Once every producer has finished and every
    /// queued item has been dequeued, nothing should be; this guards a shared parent, which outlives the scan,
    /// against a charge the scan lost track of. Safe to call more than once.
    /// </summary>
    internal void Close()
    {
        lock (_gate)
        {
            if (_closed)
                return;
            _closed = true;
            long left = _memory.UsedLocked;
            LeftAtClose = left;
            if (left != 0)
                _memory.AdjustLocked(-left);
        }
    }

    /// <summary>What <see cref="Close"/> found still charged and handed back: for tests that every unit let go of what
    /// it charged, which <see cref="Used"/> after the scan cannot show, since Close zeroes it either way (#903).</summary>
    internal long LeftAtClose { get; private set; }

    private long _droppedViewsReleased;

    /// <summary>How many reservations of views dropped whole the scan has released before the view after them was
    /// settled (<see cref="ScanReservation.ReleaseDropped"/>), for tests.</summary>
    internal long DroppedViewsReleased => Interlocked.Read(ref _droppedViewsReleased);

    internal void CountDroppedViews(int views) => Interlocked.Add(ref _droppedViewsReleased, views);

    private int QueuedLocked(int unit) => _queued.TryGetValue(unit, out int n) ? n : 0;

    private static async Task WaitAsync(Task task, CancellationToken cancellationToken)
    {
#if NET8_0_OR_GREATER
        await task.WaitAsync(cancellationToken).ConfigureAwait(false);
#else
        if (!cancellationToken.CanBeCanceled)
        {
            await task.ConfigureAwait(false);
            return;
        }
        var cancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using (cancellationToken.Register(static s => ((TaskCompletionSource<bool>)s!).TrySetResult(true), cancelled))
        {
            await Task.WhenAny(task, cancelled.Task).ConfigureAwait(false);
        }
        cancellationToken.ThrowIfCancellationRequested();
#endif
    }
}
