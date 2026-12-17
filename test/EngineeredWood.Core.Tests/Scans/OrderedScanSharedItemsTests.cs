// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using EngineeredWood.Memory;
using EngineeredWood.Scans;

namespace EngineeredWood.Core.Tests.Scans;

/// <summary>
/// <see cref="OrderedScan"/>'s items that share memory with the next (#1193: the row slices of one decoded batch): the
/// first of them is measured and charged for all, and the charge stays until the consumer takes the last.
/// </summary>
public class OrderedScanSharedItemsTests
{
    private sealed class Slice(int file, int group, int index, bool sharesNext)
    {
        public int File { get; } = file;
        public int Group { get; } = group;
        public int Index { get; } = index;
        public bool SharesNext { get; } = sharesNext;
        public int Measured;
        public int MeasuredOwn;
        public int Disposals;
        public bool Delivered;
    }

    // A file of `groups` decoded batches of `bytes` each, every one returned as `slices` slices: one reservation per
    // decoded batch, as a selected read reserves before each decode.
    private static async IAsyncEnumerable<Slice> ReadAsync(
        int file, ScanReservation reservation, int groups, int slices, long bytes, List<Slice> produced,
        [EnumeratorCancellation] CancellationToken ct)
    {
        reservation.SetInitialEstimate(bytes);
        for (int g = 0; g < groups; g++)
        {
            await reservation.ReserveNextAsync(ct);
            await Task.Yield();
            for (int s = 0; s < slices; s++)
            {
                var slice = new Slice(file, g, s, sharesNext: s < slices - 1);
                lock (produced)
                    produced.Add(slice);
                yield return slice;
            }
        }
    }

    private static IAsyncEnumerable<Slice> Scan(
        ScanMemoryBudget memory, int files, int groups, int slices, long bytes, List<Slice> produced,
        CancellationToken ct = default, long own = -1) =>
        OrderedScan.RunAsync(
            OrderedScan.Range(files),
            (f, r, t) => ReadAsync(f, r, groups, slices, bytes, produced, t),
            s =>
            {
                Interlocked.Increment(ref s.Measured);
                return bytes;
            },
            s => Interlocked.Increment(ref s.Disposals),
            maxConcurrent: 3,
            memory,
            sharesWithNext: s => s.SharesNext,
            sharedSizeOf: Own(own),
            cancellationToken: ct);

    // What each slice after a batch's first adds of its own (#1208); -1: the scan is given no sharedSizeOf.
    private static Func<Slice, long>? Own(long own) => own < 0 ? null : s =>
    {
        Interlocked.Increment(ref s.MeasuredOwn);
        return own;
    };

    [Fact]
    public async Task ADecodedBatchIsChargedOnce_UntilItsLastSliceIsTaken()
    {
        const long bytes = 1000;
        var memory = new ScanMemoryBudget(1 << 20);
        var produced = new List<Slice>();
        int taken = 0;
        await foreach (var slice in Scan(memory, files: 4, groups: 5, slices: 4, bytes, produced).WithCancellation(default))
        {
            slice.Delivered = true;
            taken++;

            // The slices still to come of this batch are charged for: its whole decoded size, at least.
            if (slice.SharesNext)
                Assert.True(memory.Used >= bytes, $"{memory.Used} bytes charged while a batch's slices are out");
        }

        Assert.Equal(4 * 5 * 4, taken);
        Assert.Equal(0, memory.Used);
        Assert.Equal(0, memory.LeftAtClose);

        // Each batch's first slice measured, and nothing else: the batch was charged once, not once a slice.
        Assert.All(produced, s => Assert.Equal(s.Index == 0 ? 1 : 0, s.Measured));
    }

    /// <summary>
    /// A slice that cannot be queued (the scan is cancelled while the read waits on a full channel) returns only its
    /// own charge: the slices before it are still queued, and keep theirs until the scan ends (#1207 review). Whether
    /// it is the batch's last slice or one sharing with a next.
    /// </summary>
    [Theory]
    [InlineData(true, -1)]
    [InlineData(false, -1)]
    [InlineData(true, 100)]
    [InlineData(false, 100)]
    public async Task ASliceThatCannotBeQueued_LeavesTheQueuedSlicesCharged(bool last, long own)
    {
        const long bytes = 1000;
        var memory = new ScanMemoryBudget(1 << 20);
        var produced = new List<Slice>();
        var readEnded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();

        // One batch: the first slice taken, the next ChannelCapacity queued, and the one after waiting for room.
        int slices = OrderedScan.ChannelCapacity + (last ? 2 : 3);
        int waiting = OrderedScan.ChannelCapacity + 2;
        var items = OrderedScan.RunAsync(
            OrderedScan.Range(1),
            (f, r, t) => ReadAsync(f, r, groups: 1, slices, bytes, produced, t),
            _ => bytes,
            s => Interlocked.Increment(ref s.Disposals),
            maxConcurrent: 1,
            memory,
            releaseUnit: _ => readEnded.TrySetResult(true),
            sharesWithNext: s => s.SharesNext,
            sharedSizeOf: Own(own),
            cancellationToken: cts.Token);

        var e = items.GetAsyncEnumerator(default);
        try
        {
            Assert.True(await e.MoveNextAsync());
            e.Current.Delivered = true;
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (Count(produced) < waiting && DateTime.UtcNow < deadline)
                await Task.Delay(1);
            Assert.Equal(waiting, Count(produced));

            cts.Cancel();
            Assert.Same(readEnded.Task, await Task.WhenAny(readEnded.Task, Task.Delay(TimeSpan.FromSeconds(30))));
            Assert.True(memory.Used >= bytes, $"{memory.Used} bytes charged while a batch's slices are queued");

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await e.MoveNextAsync());
        }
        finally
        {
            await e.DisposeAsync();
        }

        Assert.Equal(0, memory.Used);
        Assert.Equal(0, memory.LeftAtClose);
        Assert.All(produced, s => Assert.True(s.Delivered ^ (s.Disposals == 1), $"slice {s.Index}"));
    }

    private static int Count(List<Slice> produced)
    {
        lock (produced)
            return produced.Count;
    }

    [Fact]
    public async Task OneFilesPeakIsTwoBatches_NotOneASlice()
    {
        // A batch's slices fill the file's channel; the next batch is decoded and its first slice waits to be queued.
        // Charged a slice at a time, the four queued would count four batches.
        const long bytes = 1000;
        var memory = new ScanMemoryBudget(1 << 20);
        var produced = new List<Slice>();
        await foreach (var _ in Scan(memory, files: 1, groups: 5, slices: OrderedScan.ChannelCapacity, bytes, produced)
                           .WithCancellation(default))
        {
            await Task.Yield();
        }

        Assert.InRange(memory.Peak, bytes, 2 * bytes);
        Assert.Equal(0, memory.Used);
    }

    [Theory]
    [InlineData("break mid-batch", -1)]
    [InlineData("cancel mid-batch", -1)]
    [InlineData("break mid-batch", 100)]
    [InlineData("cancel mid-batch", 100)]
    public async Task HoweverAScanEnds_TheChargeOfABatchPartlyTakenIsReturned(string ending, long own)
    {
        var parent = new MemoryBudget(1 << 20);
        var memory = new ScanMemoryBudget(1 << 20, parent);
        var produced = new List<Slice>();
        using var cts = new CancellationTokenSource();
        try
        {
            int n = 0;
            // Batches of more slices than a unit's channel holds, so the read is held up part-way through one, with
            // its charge carried, when the scan ends.
            await foreach (var slice in Scan(memory, files: 4, groups: 5, slices: 3 * OrderedScan.ChannelCapacity, 1000, produced, cts.Token, own)
                               .WithCancellation(default))
            {
                slice.Delivered = true;
                if (++n == 2) // the second slice of the first batch
                {
                    if (ending == "break mid-batch")
                        break;
                    cts.Cancel();
                }
            }

            Assert.Equal("break mid-batch", ending);
        }
        catch (OperationCanceledException) when (ending == "cancel mid-batch")
        {
        }

        Assert.True(parent.PeakBytes > 0);
        Assert.Equal(0, parent.UsedBytes);
        Assert.Equal(0, memory.Used);
        Assert.Equal(0, memory.LeftAtClose); // returned by the read, not swept up when the scan closed
        Assert.All(produced, s => Assert.True(s.Delivered ^ (s.Disposals == 1), $"file {s.File} batch {s.Group} slice {s.Index}"));
    }

    /// <summary>
    /// A read that fails part-way through a batch's slices leaves the ones it queued live in its channel: their charge
    /// stays until the scan ends, which the failure brings about, not only until the read ends (#1207 review).
    /// </summary>
    [Theory]
    [InlineData(-1)]
    [InlineData(100)]
    public async Task AReadThatFailsAmongABatchsSlices_KeepsTheirChargeUntilTheScanEnds(long own)
    {
        const long bytes = 1000;
        var memory = new ScanMemoryBudget(1 << 20);
        var produced = new List<Slice>();
        var readEnded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        async IAsyncEnumerable<Slice> FailingReadAsync(ScanReservation reservation, [EnumeratorCancellation] CancellationToken ct)
        {
            reservation.SetInitialEstimate(bytes);
            await reservation.ReserveNextAsync(ct);
            for (int s = 0; s < 2; s++) // two of a batch's three slices
            {
                var slice = new Slice(0, 0, s, sharesNext: true);
                produced.Add(slice);
                yield return slice;
            }
            throw new InvalidOperationException("the read failed");
        }

        var items = OrderedScan.RunAsync(
            OrderedScan.Range(1),
            (_, r, t) => FailingReadAsync(r, t),
            _ => bytes,
            s => Interlocked.Increment(ref s.Disposals),
            maxConcurrent: 1,
            memory,
            releaseUnit: _ => readEnded.TrySetResult(true),
            sharesWithNext: s => s.SharesNext,
            sharedSizeOf: Own(own));

        var e = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await foreach (var slice in items.WithCancellation(default))
            {
                slice.Delivered = true;
                if (slice.Index == 0)
                {
                    // The read has ended, and the second slice is still queued: its batch is still charged for.
                    Assert.Same(readEnded.Task, await Task.WhenAny(readEnded.Task, Task.Delay(TimeSpan.FromSeconds(30))));
                    Assert.True(memory.Used >= bytes, $"{memory.Used} bytes charged while a slice is queued");
                }
            }
        });

        Assert.Equal("the read failed", e.Message);
        Assert.Equal(0, memory.Used);
        Assert.Equal(0, memory.LeftAtClose);
        Assert.All(produced, s => Assert.True(s.Delivered ^ (s.Disposals == 1), $"slice {s.Index}"));
    }

    /// <summary>
    /// With <c>sharedSizeOf</c> (#1208), each slice after a batch's first is charged what it holds of its own: the first
    /// is measured whole, and its charge stays until the consumer takes the last slice; the rest are measured only for
    /// their own bytes, each released when the consumer takes that slice (#1210).
    /// </summary>
    [Fact]
    public async Task ASliceAfterTheFirst_IsChargedWhatItAdds()
    {
        const long bytes = 1000, own = 100;
        const int slices = 3; // within a channel, so the read queues them all while the first is out
        var memory = new ScanMemoryBudget(1 << 20);
        var produced = new List<Slice>();
        var readEnded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var items = OrderedScan.RunAsync(
            OrderedScan.Range(1),
            (f, r, t) => ReadAsync(f, r, groups: 1, slices, bytes, produced, t),
            s =>
            {
                Interlocked.Increment(ref s.Measured);
                return bytes;
            },
            s => Interlocked.Increment(ref s.Disposals),
            maxConcurrent: 1,
            memory,
            releaseUnit: _ => readEnded.TrySetResult(true),
            sharesWithNext: s => s.SharesNext,
            sharedSizeOf: Own(own));

        int taken = 0;
        await foreach (var slice in items.WithCancellation(default))
        {
            slice.Delivered = true;
            if (taken++ == 0)
            {
                Assert.Same(readEnded.Task, await Task.WhenAny(readEnded.Task, Task.Delay(TimeSpan.FromSeconds(30))));
                Assert.Equal(bytes + (slices - 1) * own, memory.Used);
            }
            else if (slice.SharesNext)
            {
                Assert.Equal(bytes + (slices - taken) * own, memory.Used);
            }
        }

        Assert.Equal(slices, taken);
        Assert.Equal(0, memory.Used);
        Assert.Equal(0, memory.LeftAtClose);
        Assert.All(produced, s => Assert.Equal((s.Index == 0 ? 1 : 0, s.Index == 0 ? 0 : 1), (s.Measured, s.MeasuredOwn)));
    }

    /// <summary>An item that shares nothing is measured whole even after a run that shared: sharedSizeOf is asked only
    /// about an item the one before it shares with.</summary>
    [Fact]
    public async Task AfterARun_TheNextBatchIsMeasuredWhole()
    {
        var memory = new ScanMemoryBudget(1 << 20);
        var produced = new List<Slice>();
        await foreach (var _ in Scan(memory, files: 2, groups: 3, slices: 2, bytes: 10, produced, own: 1)
                           .WithCancellation(default))
        {
        }

        Assert.All(produced, s => Assert.Equal((s.Index == 0 ? 1 : 0, s.Index == 0 ? 0 : 1), (s.Measured, s.MeasuredOwn)));
        Assert.Equal(0, memory.Used);
        Assert.Equal(0, memory.LeftAtClose);
    }

    [Fact]
    public async Task WithoutSharing_EveryItemIsMeasured()
    {
        var memory = new ScanMemoryBudget(1 << 20);
        var produced = new List<Slice>();
        var items = OrderedScan.RunAsync(
            OrderedScan.Range(2),
            (f, r, t) => ReadAsync(f, r, groups: 2, slices: 3, bytes: 10, produced, t),
            s =>
            {
                Interlocked.Increment(ref s.Measured);
                return 10L;
            },
            s => s.Disposals++,
            maxConcurrent: 2,
            memory);
        int count = 0;
        await foreach (var _ in items.WithCancellation(default))
            count++;

        Assert.Equal(12, count);
        Assert.All(produced, s => Assert.Equal(1, s.Measured));
        Assert.Equal(0, memory.Used);
    }
}
