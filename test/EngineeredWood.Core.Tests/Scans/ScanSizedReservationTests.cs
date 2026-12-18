// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Scans;

namespace EngineeredWood.Core.Tests.Scans;

/// <summary>
/// #1217: a unit with no estimate of its own before its first decode (a file read through the codec seam, which has no
/// footer) reserves the largest decode the scan has measured. Before one has been, only the front unit reads; the
/// others wait for its first decode, rather than reserving nothing and all decoding at once, whatever the budget.
/// </summary>
public class ScanSizedReservationTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    /// <summary>Long enough for a wrongly admitted reservation to complete.</summary>
    private static Task Settle() => Task.Delay(200);

    [Fact]
    public async Task BeforeADecodeIsMeasured_OnlyTheFrontReads_AndTheOthersReserveTheFirstMeasured()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        budget.SetHead(0);
        Assert.Equal(0, await budget.ReserveSizedByScanAsync(0, 0, CancellationToken.None)); // the front

        // Room for anything, but nothing to size the reservation by: they wait.
        var second = budget.ReserveSizedByScanAsync(1, 0, CancellationToken.None).AsTask();
        var third = budget.ReserveSizedByScanAsync(2, 0, CancellationToken.None).AsTask();
        await Settle();
        Assert.False(second.IsCompleted);
        Assert.False(third.IsCompleted);

        budget.Adjust(500); // the front's decode, charged before it is told
        budget.ObserveDecode(500);
        Assert.Equal(500, await second.WaitAsync(Timeout));
        Assert.Equal(500, await third.WaitAsync(Timeout));
        Assert.Equal(1_500, budget.Used);
        Assert.Equal(500, budget.LargestDecode);
    }

    [Fact]
    public async Task AUnitWaitingForAMeasurement_ReservesItWhereItFits_AndWaitsWhereItDoesNot()
    {
        var budget = new ScanMemoryBudget(1);
        budget.SetHead(0);
        await budget.ReserveSizedByScanAsync(0, 0, CancellationToken.None);
        var second = budget.ReserveSizedByScanAsync(1, 0, CancellationToken.None).AsTask();

        // A budget that admits one decode: measured, the front's decode fills it, and the next unit waits for room.
        budget.Adjust(500);
        budget.ObserveDecode(500);
        await Settle();
        Assert.False(second.IsCompleted);

        budget.Adjust(-500); // the consumer took it
        Assert.Equal(500, await second.WaitAsync(Timeout));
    }

    [Fact]
    public async Task AUnitWaitingForAMeasurement_ReadsWhenItBecomesTheFront_IfNoneCame()
    {
        // The front's file had no batches: nothing is measured, and the next unit must not wait for ever.
        var budget = new ScanMemoryBudget(1 << 20);
        budget.SetHead(0);
        await budget.ReserveSizedByScanAsync(0, 0, CancellationToken.None);
        var second = budget.ReserveSizedByScanAsync(1, 0, CancellationToken.None).AsTask();
        await Settle();
        Assert.False(second.IsCompleted);

        budget.SetHead(1);
        Assert.Equal(0, await second.WaitAsync(Timeout));
        Assert.Null(budget.LargestDecode);
    }

    [Fact]
    public async Task AReservation_IsTheLargerOfItsOwnEstimateAndTheScans()
    {
        var budget = new ScanMemoryBudget(1 << 20);
        budget.SetHead(0);
        budget.ObserveDecode(300);
        Assert.Equal(300, await budget.ReserveSizedByScanAsync(1, 100, CancellationToken.None));
        Assert.Equal(700, await budget.ReserveSizedByScanAsync(2, 700, CancellationToken.None));
        budget.ObserveDecode(200); // never lowered
        Assert.Equal(300, budget.LargestDecode);
    }

    [Fact]
    public async Task AUnitsReservation_IsSizedByTheScan_AndItsDecodeChargedBeforeItIsTold()
    {
        var budget = new ScanMemoryBudget(1);
        budget.SetHead(0);
        var front = new ScanReservation(budget, 0) { SizedByScan = true };
        var behind = new ScanReservation(budget, 1) { SizedByScan = true };

        await front.ReserveNextAsync(CancellationToken.None);
        var waiting = behind.ReserveNextAsync(CancellationToken.None).AsTask();
        await Settle();
        Assert.False(waiting.IsCompleted);

        // Measured: charged at once, so the unit it wakes finds the budget full rather than empty.
        front.MeasureDecode(500, laterView: false);
        Assert.Equal(500, budget.Used);
        await Settle();
        Assert.False(waiting.IsCompleted);

        front.Settle(400); // what the scan was handed, smaller: a deletion vector's survivors
        budget.Adjust(-400); // the consumer took it
        await waiting.WaitAsync(Timeout);
        Assert.Equal(500, budget.Used);
        behind.Settle(500);
        Assert.Equal(500, budget.Used);
    }
}
