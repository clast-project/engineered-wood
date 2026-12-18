// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;
using EngineeredWood.Scans;

namespace EngineeredWood.Core.Tests.Scans;

/// <summary>
/// #1210: the views of a nested row group's decode share its buffers. A step after the decode holds back the item that
/// says the next shares (<see cref="SharedRunTail{T}"/>), the reservation before a view of a decode already made reserves
/// only what the view adds (<see cref="ScanReservation.ReserveNextAsync(bool, long, CancellationToken)"/>), and a run of
/// items measured by buffer spans both levels of sharing, views and their slices (<see cref="SharedRunMarker"/>).
/// </summary>
public class NestedViewSharingTests
{
    // ───── SharedRunTail ─────

    [Fact]
    public void AnItemThatSharesNothingWithTheNext_GoesOutAtOnce()
    {
        var tail = new SharedRunTail<string>();
        Assert.True(tail.Hold("a", sharesWithNext: false));
        Assert.False(tail.Holding);
        Assert.False(tail.TryTake(out _));
    }

    [Fact]
    public void AnItemThatSharesWithTheNext_IsHeldUntilTaken()
    {
        var tail = new SharedRunTail<string>();
        Assert.False(tail.Hold("a", sharesWithNext: true));
        Assert.True(tail.Holding);
        Assert.True(tail.TryTake(out var taken));
        Assert.Equal("a", taken);
        Assert.False(tail.Holding);
        Assert.False(tail.TryTake(out _));
    }

    [Fact]
    public void HoldingASecondItem_IsRefused()
    {
        var tail = new SharedRunTail<string>();
        tail.Hold("a", sharesWithNext: true);
        Assert.Throws<InvalidOperationException>(() => tail.Hold("b", sharesWithNext: false));
    }

    [Fact]
    public void AnItemStillHeld_IsDisposedOnce()
    {
        var tail = new SharedRunTail<string>();
        var disposed = new List<string>();
        tail.DisposeHeld(disposed.Add);
        Assert.Empty(disposed);

        tail.Hold("a", sharesWithNext: true);
        tail.DisposeHeld(disposed.Add);
        tail.DisposeHeld(disposed.Add);
        Assert.Equal(["a"], disposed);
    }

    // ───── ScanReservation.ReserveNextAsync(shared, rows) ─────

    private const long Decode = 10_000;

    [Fact]
    public async Task AViewOfADecodeAlreadyMade_ReservesOnlyWhatTheHostAdds()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var reservation = new ScanReservation(budget, 0) { AddedBytesPerRow = 3, ChargesSharedRunsOnce = true };
        reservation.SetInitialEstimate(Decode);

        await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(Decode, budget.Used); // the decode
        reservation.Settle(Decode);
        Assert.Equal(Decode, budget.Used);

        await reservation.ReserveNextAsync(shared: true, rows: 100, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(Decode + 300, budget.Used); // the next view's own: what the host adds to its 100 rows
        reservation.SettleShared(40);
        Assert.Equal(Decode + 40, budget.Used);

        // Nothing added per row: nothing reserved at all.
        var bare = new ScanReservation(budget, 0) { ChargesSharedRunsOnce = true };
        bare.SetInitialEstimate(Decode);
        await bare.ReserveNextAsync(shared: true, rows: 100, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(Decode + 40, budget.Used);
    }

    /// <summary>
    /// A view dropped before the scan measured it (every row deleted) leaves its reservation pending: kept for the next
    /// view of the same decode, which the scan then charges the decode, rather than released and charged without
    /// waiting. What that view reserved as a later view stays reserved until the next decode's reservation.
    /// </summary>
    [Fact]
    public async Task ADroppedViewsReservation_IsKeptForTheNextView()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var reservation = new ScanReservation(budget, 0) { AddedBytesPerRow = 2, ChargesSharedRunsOnce = true };
        reservation.SetInitialEstimate(Decode);

        await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None);
        // The first view is dropped: never settled.
        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(Decode + 100, budget.Used);
        reservation.Settle(Decode + 100); // the first view the scan is handed: the decode, and what it adds
        Assert.Equal(Decode + 200, budget.Used); // its reservation as a later view is still held, for a view to come

        // The next decode reserves anew, releasing what is left: the last view was settled.
        await reservation.ReserveNextAsync(shared: false, rows: 50, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(Decode + 100 + reservation.Estimate, budget.Used);
        reservation.ReleasePending();
        Assert.Equal(Decode + 100, budget.Used);
    }

    /// <summary>
    /// A step that holds an item back until the next view has come (<see cref="SharedRunTail{T}"/>) has the read reserve
    /// a view before the one before it is settled: each item settles its own reservation, and the last view's is not
    /// taken by the one before it, to be charged without waiting.
    /// </summary>
    [Fact]
    public async Task AViewHeldBack_SettlesItsOwnReservation_NotTheNextOnes()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var reservation = new ScanReservation(budget, 0) { AddedBytesPerRow = 2, ChargesSharedRunsOnce = true };
        reservation.SetInitialEstimate(Decode);

        await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None); // view 1: the decode
        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None); // view 2, view 1 held
        Assert.Equal(Decode + 100, budget.Used);
        reservation.Settle(Decode); // view 1
        Assert.Equal(Decode + 100, budget.Used);
        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None); // view 3, view 2 held
        reservation.SettleShared(90); // view 2
        Assert.Equal(Decode + 90 + 100, budget.Used);
        reservation.SettleShared(80); // view 3, its decode's last
        Assert.Equal(Decode + 90 + 80, budget.Used);

        reservation.ReleasePending(); // nothing is left pending
        Assert.Equal(Decode + 90 + 80, budget.Used);
    }

    [Fact]
    public async Task ADecodesFirstView_ReleasesWhatAViewBeforeItLeftPending()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var reservation = new ScanReservation(budget, 0) { AddedBytesPerRow = 2, ChargesSharedRunsOnce = true };
        reservation.SetInitialEstimate(Decode);
        await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None);
        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);

        // Every view of the decode dropped: the next decode's reservation replaces what they left pending.
        await reservation.ReserveNextAsync(shared: false, rows: 50, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(reservation.Estimate, budget.Used);
    }

    /// <summary>A scan that charges each item on its own (its items copies of a view's rows) reserves each view in
    /// full: its charge of an item does not cover the decode the views hold.</summary>
    [Fact]
    public async Task AScanThatChargesEachItemOnItsOwn_ReservesEachViewInFull()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var reservation = new ScanReservation(budget, 0) { AddedBytesPerRow = 3 };
        reservation.SetInitialEstimate(Decode);
        await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None);
        reservation.Settle(500);
        await reservation.ReserveNextAsync(shared: true, rows: 100, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(500 + reservation.Estimate, budget.Used);
    }

    /// <summary>
    /// <see cref="OrderedScan"/> tells each unit's reservation whether it charges a run of items sharing memory once:
    /// exactly when it is given <c>sharesWithNext</c>.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AScansReservations_ChargeSharedRunsOnce_WhenItDoes(bool sharing)
    {
        var seen = new List<bool>();
        await foreach (var _ in OrderedScan.RunAsync(
                           OrderedScan.Range(2),
                           (unit, reservation, ct) => Read(reservation),
                           static _ => 1L,
                           static _ => { },
                           maxConcurrent: 2,
                           new ScanMemoryBudget(1 << 20),
                           sharesWithNext: sharing ? static _ => false : null))
        {
        }

        Assert.Equal([sharing, sharing], seen);

        async IAsyncEnumerable<int> Read(ScanReservation reservation)
        {
            lock (seen)
                seen.Add(reservation.ChargesSharedRunsOnce);
            await Task.Yield();
            yield return 1;
        }
    }

    private readonly record struct View(long Size, long Own, bool Shares);

    /// <summary>
    /// <see cref="OrderedScan"/> settles each view after a run's first against what the read reserved for that view,
    /// in the order a hold-back makes (the read reserves the next view before the scan has the one before it): once
    /// the read's last view is settled, the budget holds what the views were charged and nothing reserved besides.
    /// </summary>
    [Fact]
    public async Task AScan_SettlesEachLaterViewAgainstItsOwnReservation()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var readEnded = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        int taken = 0;
        await foreach (var _ in OrderedScan.RunAsync(
                           OrderedScan.Range(1),
                           (unit, reservation, ct) => Read(reservation),
                           static v => v.Size,
                           static _ => { },
                           maxConcurrent: 1,
                           budget,
                           sharesWithNext: static v => v.Shares,
                           sharedSizeOf: static v => v.Own))
        {
            if (taken++ == 0)
                Assert.Equal(Decode + 90 + 80, await readEnded.Task); // the decode, then each later view's own
        }

        Assert.Equal(3, taken);
        Assert.Equal(0, budget.Used);
        Assert.Equal(0, budget.LeftAtClose);

        async IAsyncEnumerable<View> Read(ScanReservation reservation)
        {
            reservation.AddedBytesPerRow = 2;
            reservation.SetInitialEstimate(Decode);
            await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None); // view 1: the decode
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None); // view 2, view 1 held
            yield return new View(Decode, 0, Shares: true);
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None); // view 3, view 2 held
            yield return new View(0, 90, Shares: true);
            yield return new View(0, 80, Shares: false);
            readEnded.SetResult(budget.Used); // the scan settled view 3 before asking for more
        }
    }

    private readonly record struct Slice(long Size, long Own, bool Shares, bool SameView);

    /// <summary>
    /// A later view cut into two slices (a deletion vector's runs, #1211 review), in the order a hold-back makes: the
    /// view's reservation is settled once, by its first slice, so its last slice does not take the next view's; and
    /// what the view holds of its own, measured with its first slice, stays charged until its last slice is taken.
    /// </summary>
    [Fact]
    public async Task AViewCutIntoSlices_IsSettledOnce_AndHoldsItsOwnUntilItsLastSlice()
    {
        const long viewOwn = 300, sliceOwn = 10, lastOwn = 80;
        var budget = new ScanMemoryBudget(1 << 20);
        var beforeLastView = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var readEnded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var used = new List<long>();
        await foreach (var _ in OrderedScan.RunAsync(
                           OrderedScan.Range(1),
                           (unit, reservation, ct) => Read(reservation),
                           static s => s.Size,
                           static _ => { },
                           maxConcurrent: 1,
                           budget,
                           sharesWithNext: static s => s.Shares,
                           sharedSizeOf: static s => s.Own,
                           sameViewAsNext: static s => s.SameView))
        {
            if (used.Count == 0)
                await readEnded.Task;
            used.Add(budget.Used);
        }

        // Before the last view: the second view's slices, and the last view's reservation (the largest own seen).
        Assert.Equal(Decode + viewOwn + sliceOwn + viewOwn, await beforeLastView.Task);
        Assert.Equal(
            [
                Decode + viewOwn + sliceOwn + lastOwn, // the first view taken: the run goes on
                Decode + viewOwn + sliceOwn + lastOwn, // the second view's first slice taken: its other slice holds its own
                Decode + lastOwn, // its last slice taken
                0, // the run's last item taken
            ],
            used);
        Assert.Equal(0, budget.LeftAtClose);

        async IAsyncEnumerable<Slice> Read(ScanReservation reservation)
        {
            reservation.AddedBytesPerRow = 2;
            reservation.SetInitialEstimate(Decode);
            await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None);
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            yield return new Slice(Decode, 0, Shares: true, SameView: false); // view 1, held until view 2 came
            yield return new Slice(0, viewOwn, Shares: true, SameView: true); // view 2's first slice
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            yield return new Slice(0, sliceOwn, Shares: true, SameView: false); // its last slice, held until view 3 came
            beforeLastView.SetResult(budget.Used);
            yield return new Slice(0, lastOwn, Shares: false, SameView: false); // view 3, the decode's last
            readEnded.SetResult(true);
        }
    }

    /// <summary>
    /// A later view reserves what the host adds per element too (#1211 review): until a later view has been measured,
    /// bounded by the decode's rows, as a first batch is; then the largest a later view has been seen to hold.
    /// </summary>
    [Fact]
    public async Task ALaterView_ReservesWhatItAddsPerElement_ThenTheLargestSeen()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var reservation = new ScanReservation(budget, 0)
        {
            AddedBytesPerRow = 2, AddedBytesPerDecodedRow = 5, ChargesSharedRunsOnce = true,
        };
        reservation.SetInitialEstimate(Decode);
        await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None);
        reservation.Settle(Decode);

        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(Decode + 2 * 50 + 5 * 1000, budget.Used);
        reservation.SettleShared(700);
        Assert.Equal(Decode + 700, budget.Used);

        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
        Assert.Equal(Decode + 700 + 700, budget.Used); // the largest seen, above what it adds per row
        reservation.SettleShared(650);
        Assert.Equal(Decode + 700 + 650, budget.Used);
    }

    /// <summary>
    /// A later view that reserves nothing (nothing added, none measured yet) still takes its place in the queue: in a
    /// hold-back's order, a view reserved before the estimate rose must not settle the reservation of one after it.
    /// </summary>
    [Fact]
    public async Task AViewThatReservesNothing_KeepsItsPlace()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var reservation = new ScanReservation(budget, 0) { ChargesSharedRunsOnce = true };
        reservation.SetInitialEstimate(Decode);
        await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None); // view 1
        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None); // view 2: 0
        reservation.Settle(Decode); // view 1
        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None); // view 3: 0
        reservation.SettleShared(50); // view 2: the estimate rises
        await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None); // view 4
        Assert.Equal(Decode + 50 + 50, budget.Used);
        reservation.SettleShared(40); // view 3, which reserved nothing: view 4's reservation stays
        Assert.Equal(Decode + 50 + 40 + 50, budget.Used);
        reservation.SettleShared(45); // view 4
        Assert.Equal(Decode + 50 + 40 + 45, budget.Used);
    }

    [Fact]
    public async Task WithoutABudget_ASharedReservationReservesNothing()
    {
        var reservation = ScanReservation.None;
        await reservation.ReserveNextAsync(shared: true, rows: 100, decodedRows: 1000, CancellationToken.None);
        await reservation.ReserveNextAsync(shared: false, rows: 100, decodedRows: 1000, CancellationToken.None);
        Assert.Null(reservation.BudgetBytes);
    }

    // ───── SharedRunMarker ─────

    private static RecordBatch Decoded(int rows)
    {
        var ids = new Int64Array.Builder();
        var names = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            ids.Append(i);
            if (i % 3 == 0) names.AppendNull(); else names.Append("name " + i);
        }

        var schema = new Apache.Arrow.Schema(
            [new Field("id", Int64Type.Default, false), new Field("name", StringType.Default, true)], null);
        return new RecordBatch(schema, [ids.Build(), names.Build()], rows);
    }

    /// <summary>
    /// A decode returned as views, a view cut into slices, another gathered: one run. Only the first item is measured
    /// whole (by the scan); after it, a slice of a view of the decode holds nothing of its own, and a gather holds its
    /// copy. The last view's last slice ends the run, and a batch after it starts a new one.
    /// </summary>
    [Fact]
    public void AViewsSlices_AndAGatheredView_AreOneRunWithTheDecode()
    {
        using var decoded = Decoded(400);
        var marker = new SharedRunMarker(measure: true);
        using var view0 = RowRuns.Slice(decoded, 0, 100);
        using var view1 = RowRuns.Slice(decoded, 100, 100);
        using var view2 = RowRuns.Slice(decoded, 200, 100);
        using var view3 = RowRuns.Slice(decoded, 300, 100);

        Assert.Equal(0, marker.Next(view0, sharesWithNext: true));

        // view1, cut into two slices: the first shares with the second, the second inherits the view's flag.
        using var slice1a = RowRuns.Slice(view1, 0, 40);
        using var slice1b = RowRuns.Slice(view1, 41, 59);
        Assert.Equal(0, marker.Next(slice1a, sharesWithNext: true));
        Assert.Equal(0, marker.Next(slice1b, sharesWithNext: true));

        // view2, gathered: its copy is its own.
        using var gathered = RowRuns.Gather(view2, [0, 2, 4, 6, 8]);
        Assert.Equal(ArrowSizes.EstimatedBytes(gathered), marker.Next(gathered, sharesWithNext: true));

        // view3, the decode's last: ends the run.
        Assert.Equal(0, marker.Next(view3, sharesWithNext: false));

        // A new decode: a new run, its first item measured by the scan, its second by what it shares with the first.
        using var next = Decoded(10);
        Assert.Equal(0, marker.Next(next, sharesWithNext: true));
        using var other = Decoded(10);
        Assert.Equal(ArrowSizes.EstimatedBytes(other), marker.Next(other, sharesWithNext: false));
    }

    /// <summary>
    /// A decode's first view gathered (#1211 review): its copy is the first item, and the gather let the view's buffers
    /// go, but the decode stays allocated while its later views are read. Given the view's buffers as read, the marker
    /// holds the decode with the run's first item, and no later view counts it again; without them, the decode is
    /// counted only with the first later view that is not a copy.
    /// </summary>
    [Fact]
    public void AGatheredFirstView_HoldsTheDecode_ForTheRun()
    {
        using var decoded = Decoded(400);
        using var view0 = RowRuns.Slice(decoded, 0, 100);
        using var view1 = RowRuns.Slice(decoded, 100, 100);
        using var gathered = RowRuns.Gather(view0, [0, 2, 4, 6, 8]);
        long decode = ArrowSizes.EstimatedBytes(decoded);

        var marker = new SharedRunMarker(measure: true);
        Assert.Equal((0, decode), marker.Mark(gathered, sharesWithNext: true, ArrowSizes.BuffersOf(view0)));
        Assert.Equal((0, 0), marker.Mark(view1, sharesWithNext: false, ArrowSizes.BuffersOf(view1)));

        // The decode's last view gathered holds nothing for a run it does not start: the decode goes with it.
        Assert.Equal((0, 0), marker.Mark(gathered, sharesWithNext: false, ArrowSizes.BuffersOf(view0)));

        var unaware = new SharedRunMarker(measure: true);
        Assert.Equal((0, 0), unaware.Mark(gathered, sharesWithNext: true));
        Assert.Equal((decode, 0), unaware.Mark(view1, sharesWithNext: false));
    }

    /// <summary>
    /// A later view is compared only with what stays charged while it is queued (#1218 review): the run's first batch,
    /// and the earlier slices of its own view. Views A = {X}, B = {X, Y}, C = {X, Y}: B holds Y of its own, and the scan
    /// releases B's charge when B is taken, with C still queued, so C is charged Y too. A view cut into slices is charged
    /// until its last slice is taken, so its later slices are not charged what its first holds.
    /// </summary>
    [Fact]
    public void ALaterView_IsChargedWhatAnEarlierViewHeldOfItsOwn_ButNotWhatItsOwnSlicesDo()
    {
        using var x = Decoded(100);
        using var y = Decoded(100);
        var schema = new Apache.Arrow.Schema(
            [.. x.Schema.FieldsList, .. y.Schema.FieldsList.Select(f => new Field("y_" + f.Name, f.DataType, f.IsNullable))],
            null);
        // Not disposed: their columns are x's and y's.
        var a = x;
        var b = new RecordBatch(schema, [x.Column(0), x.Column(1), y.Column(0), y.Column(1)], 100);
        var c = new RecordBatch(schema, [x.Column(0), x.Column(1), y.Column(0), y.Column(1)], 100);
        long ownY = ArrowSizes.EstimatedBytes(y);

        var marker = new SharedRunMarker(measure: true);
        Assert.Equal(0, marker.Next(a, sharesWithNext: true));
        Assert.Equal(ownY, marker.Next(b, sharesWithNext: true));
        Assert.Equal(ownY, marker.Next(c, sharesWithNext: false));

        // B cut into two slices: the second shares the view's charge, held until it is taken.
        using var b1 = RowRuns.Slice(b, 0, 40);
        using var b2 = RowRuns.Slice(b, 40, 60);
        var sliced = new SharedRunMarker(measure: true);
        Assert.Equal(0, sliced.Next(a, sharesWithNext: true));
        Assert.Equal(ownY, sliced.Next(b1, sharesWithNext: true, sameViewAsNext: true));
        Assert.Equal(0, sliced.Next(b2, sharesWithNext: true));
        Assert.Equal(ownY, sliced.Next(c, sharesWithNext: false));
    }

    /// <summary>The views dropped since the last one handed on, counted per decode (#1211 review).</summary>
    [Fact]
    public void DroppedViews_AreCountedPerDecode()
    {
        var dropped = new DroppedViews();
        dropped.Next(sharesWithNext: true); // decode 1, view 0: dropped
        dropped.Dropped();
        dropped.Next(sharesWithNext: true); // view 1: dropped
        dropped.Dropped();
        dropped.Next(sharesWithNext: true); // view 2: handed on
        Assert.Equal(2, dropped.HandedOn());
        dropped.Next(sharesWithNext: false); // view 3, the last: dropped
        dropped.Dropped();
        dropped.Next(sharesWithNext: true); // decode 2, view 0: the read released decode 1's reservations
        Assert.Equal(0, dropped.HandedOn());
        dropped.Next(sharesWithNext: false);
        Assert.Equal(0, dropped.HandedOn());
    }

    private readonly record struct Viewed(long Size, long Own, bool Shares, int Dropped = 0);

    /// <summary>
    /// Two later views of a decode dropped whole (#1211 review): the read reserved each, and the view after them says
    /// so; their reservations are released before it is settled, rather than kept until the decode's last view.
    /// </summary>
    [Fact]
    public async Task ADroppedViewsReservation_IsReleasedBeforeTheNextViewIsSettled()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var afterLastView = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        await foreach (var _ in OrderedScan.RunAsync(
                           OrderedScan.Range(1),
                           (unit, reservation, ct) => Read(reservation),
                           static v => v.Size,
                           static _ => { },
                           maxConcurrent: 1,
                           budget,
                           sharesWithNext: static v => v.Shares,
                           sharedSizeOf: static v => v.Own,
                           viewsDroppedBefore: static v => v.Dropped))
        {
        }

        Assert.Equal(Decode + 80, await afterLastView.Task); // the decode, and the last view's own
        Assert.Equal(0, budget.LeftAtClose);

        async IAsyncEnumerable<Viewed> Read(ScanReservation reservation)
        {
            reservation.AddedBytesPerRow = 2;
            reservation.SetInitialEstimate(Decode);
            await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None);
            yield return new Viewed(Decode, 0, Shares: true); // view 0
            for (int view = 1; view < 3; view++) // views 1 and 2, dropped
                await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            yield return new Viewed(0, 80, Shares: true, Dropped: 2); // view 3, settled when the scan moves on
            afterLastView.SetResult(budget.Used);
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            yield return new Viewed(0, 0, Shares: false); // view 4, the decode's last
        }
    }

    /// <summary>
    /// A decode's first view dropped whole (#1211 review): the view after it is the first the scan is handed, and
    /// settles the decode's reservation; the reservation the read made for that view as a later one is released.
    /// </summary>
    [Fact]
    public async Task AFirstViewDropped_TheNextSettlesTheDecode_AndItsOwnReservationIsReleased()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        var afterSecondView = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        await foreach (var _ in OrderedScan.RunAsync(
                           OrderedScan.Range(1),
                           (unit, reservation, ct) => Read(reservation),
                           static v => v.Size,
                           static _ => { },
                           maxConcurrent: 1,
                           budget,
                           sharesWithNext: static v => v.Shares,
                           sharedSizeOf: static v => v.Own,
                           viewsDroppedBefore: static v => v.Dropped))
        {
        }

        Assert.Equal(Decode + 80, await afterSecondView.Task);
        Assert.Equal(0, budget.LeftAtClose);

        async IAsyncEnumerable<Viewed> Read(ScanReservation reservation)
        {
            reservation.AddedBytesPerRow = 2;
            reservation.SetInitialEstimate(Decode);
            await reservation.ReserveNextAsync(shared: false, rows: 0, decodedRows: 1000, CancellationToken.None); // view 0, dropped
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            yield return new Viewed(Decode, 0, Shares: true, Dropped: 1); // view 1, the run's first
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            yield return new Viewed(0, 80, Shares: true); // view 2
            afterSecondView.SetResult(budget.Used);
            await reservation.ReserveNextAsync(shared: true, rows: 50, decodedRows: 1000, CancellationToken.None);
            yield return new Viewed(0, 0, Shares: false);
        }
    }
}
