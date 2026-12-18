// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using EngineeredWood.IO;

namespace EngineeredWood.Tests.IO;

public class CoalescingFileReaderTests
{
    [Fact]
    public async Task SingleRange_PassesThroughWithoutCoalescing()
    {
        var inner = new FakeRandomAccessFile(1000);
        var reader = new CoalescingFileReader(inner);

        using var result = await reader.ReadAsync(new FileRange(10, 20));
        Assert.Equal(20, result.Memory.Length);
        Assert.Equal(1, inner.ReadCallCount);
    }

    [Fact]
    public async Task CloseRanges_AreMergedIntoOneRequest()
    {
        var inner = new FakeRandomAccessFile(1000);
        var options = new CoalescingOptions { MaxGapBytes = 100 };
        var reader = new CoalescingFileReader(inner, options);

        // Two ranges 50 bytes apart — should be merged
        var ranges = new FileRange[]
        {
            new(0, 10),
            new(60, 10),
        };

        IReadOnlyList<IMemoryOwner<byte>> results = await reader.ReadRangesAsync(ranges);
        try
        {
            Assert.Equal(2, results.Count);

            // Inner should have received a single merged ReadAsync call
            Assert.Equal(1, inner.ReadCallCount);

            // Verify the merged range covers [0, 70)
            Assert.Equal(0, inner.LastReadRange!.Value.Offset);
            Assert.Equal(70, inner.LastReadRange!.Value.Length);
        }
        finally
        {
            foreach (var buf in results)
                buf.Dispose();
        }
    }

    [Fact]
    public async Task FarApartRanges_AreNotMerged()
    {
        var inner = new FakeRandomAccessFile(10000);
        var options = new CoalescingOptions { MaxGapBytes = 100 };
        var reader = new CoalescingFileReader(inner, options);

        // Two ranges 4890 bytes apart — should NOT be merged
        var ranges = new FileRange[]
        {
            new(0, 10),
            new(4900, 10),
        };

        IReadOnlyList<IMemoryOwner<byte>> results = await reader.ReadRangesAsync(ranges);
        try
        {
            Assert.Equal(2, results.Count);

            // Should have two separate ReadAsync calls (not merged)
            Assert.Equal(2, inner.ReadCallCount);
        }
        finally
        {
            foreach (var buf in results)
                buf.Dispose();
        }
    }

    [Fact]
    public async Task MergedResults_AreSlicedCorrectly()
    {
        var inner = new FakeRandomAccessFile(1000);
        var options = new CoalescingOptions { MaxGapBytes = 100 };
        var reader = new CoalescingFileReader(inner, options);

        var ranges = new FileRange[]
        {
            new(10, 5),
            new(20, 5),
        };

        IReadOnlyList<IMemoryOwner<byte>> results = await reader.ReadRangesAsync(ranges);
        try
        {
            Assert.Equal(2, results.Count);

            // FakeRandomAccessFile fills with (offset % 256) pattern
            Assert.Equal(5, results[0].Memory.Length);
            Assert.Equal(10, results[0].Memory.Span[0]);
            Assert.Equal(14, results[0].Memory.Span[4]);

            Assert.Equal(5, results[1].Memory.Length);
            Assert.Equal(20, results[1].Memory.Span[0]);
            Assert.Equal(24, results[1].Memory.Span[4]);
        }
        finally
        {
            foreach (var buf in results)
                buf.Dispose();
        }
    }

    [Fact]
    public async Task ResultOrder_MatchesInputOrder_NotSortedOrder()
    {
        var inner = new FakeRandomAccessFile(1000);
        var options = new CoalescingOptions { MaxGapBytes = 100 };
        var reader = new CoalescingFileReader(inner, options);

        // Provide ranges in reverse offset order
        var ranges = new FileRange[]
        {
            new(60, 5),
            new(10, 5),
        };

        IReadOnlyList<IMemoryOwner<byte>> results = await reader.ReadRangesAsync(ranges);
        try
        {
            // First result should correspond to offset 60, not 10
            Assert.Equal(60, results[0].Memory.Span[0]);
            Assert.Equal(10, results[1].Memory.Span[0]);
        }
        finally
        {
            foreach (var buf in results)
                buf.Dispose();
        }
    }

    [Fact]
    public async Task MaxRequestBytes_PreventsOversizedMerge()
    {
        var inner = new FakeRandomAccessFile(10000);
        var options = new CoalescingOptions
        {
            MaxGapBytes = 10000,
            MaxRequestBytes = 50, // very small limit
        };
        var reader = new CoalescingFileReader(inner, options);

        var ranges = new FileRange[]
        {
            new(0, 30),
            new(40, 30), // merged would be 70 bytes, exceeds MaxRequestBytes
        };

        IReadOnlyList<IMemoryOwner<byte>> results = await reader.ReadRangesAsync(ranges);
        try
        {
            Assert.Equal(2, results.Count);
            // Should not be merged due to MaxRequestBytes — two separate ReadAsync calls
            Assert.Equal(2, inner.ReadCallCount);
        }
        finally
        {
            foreach (var buf in results)
                buf.Dispose();
        }
    }

    [Fact]
    public async Task LoneMember_IsHandedOverWithoutCopy()
    {
        // #1219: a group with one member is its merged range; the coalescer must hand over the
        // buffer it read rather than copy it into a second one of the same size.
        var tracker = new TrackingAllocator();
        var inner = new FakeRandomAccessFile(100_000, tracker);
        var options = new CoalescingOptions { MaxGapBytes = 100 };
        var reader = new CoalescingFileReader(inner, options, tracker);

        var ranges = new FileRange[]
        {
            new(50_000, 4_000),
            new(0, 4_000),
        };

        IReadOnlyList<IMemoryOwner<byte>> results = await reader.ReadRangesAsync(ranges);
        try
        {
            Assert.Equal(2, inner.ReadCallCount);
            Assert.Equal(2, tracker.AllocationCount); // the two reads, no copies
            Assert.Equal(8_000, tracker.PeakLiveBytes);

            Assert.Equal(4_000, results[0].Memory.Length);
            Assert.Equal((byte)(50_000 % 256), results[0].Memory.Span[0]);
            Assert.Equal((byte)(53_999 % 256), results[0].Memory.Span[3_999]);
            Assert.Equal(4_000, results[1].Memory.Length);
            Assert.Equal(0, results[1].Memory.Span[0]);
        }
        finally
        {
            foreach (var buf in results)
                buf.Dispose();
        }

        Assert.Equal(0, tracker.LiveBytes);
        Assert.Equal(0, tracker.DoubleDisposeCount);
    }

    [Fact]
    public async Task MixedGroups_CopyOnlySharedMembers_AndReleaseEverything()
    {
        var tracker = new TrackingAllocator();
        var inner = new FakeRandomAccessFile(100_000, tracker);
        var options = new CoalescingOptions { MaxGapBytes = 100 };
        var reader = new CoalescingFileReader(inner, options, tracker);

        var ranges = new FileRange[]
        {
            new(60_000, 1_000), // alone
            new(0, 500),        // merged with the next: [0, 1_050)
            new(550, 500),
        };

        IReadOnlyList<IMemoryOwner<byte>> results = await reader.ReadRangesAsync(ranges);
        try
        {
            Assert.Equal(2, inner.ReadCallCount);
            Assert.Equal(4, tracker.AllocationCount); // two reads + the merged group's two slices
            Assert.Equal(2_000, tracker.LiveBytes);   // the lone buffer + two slices; the merged one released

            Assert.Equal((byte)(60_000 % 256), results[0].Memory.Span[0]);
            Assert.Equal(0, results[1].Memory.Span[0]);
            Assert.Equal((byte)(550 % 256), results[2].Memory.Span[0]);
            Assert.Equal(500, results[2].Memory.Length);
        }
        finally
        {
            foreach (var buf in results)
                buf.Dispose();
        }

        Assert.Equal(0, tracker.LiveBytes);
        Assert.Equal(0, tracker.DoubleDisposeCount);
    }

    [Fact]
    public async Task SliceAllocationFailure_AfterHandOver_ReleasesEveryBufferOnce()
    {
        // The lone member sorts first, so its read buffer has been handed over as a result when the
        // merged group's first slice allocation (the third allocation, after the two reads) throws.
        // The catch must release the handed-over buffer and the finally must skip it.
        var tracker = new TrackingAllocator { FailOnAllocation = 3 };
        var inner = new FakeRandomAccessFile(100_000, tracker);
        var options = new CoalescingOptions { MaxGapBytes = 100 };
        var reader = new CoalescingFileReader(inner, options, tracker);

        var ranges = new FileRange[]
        {
            new(0, 1_000),      // alone
            new(60_000, 500),   // merged with the next
            new(60_550, 500),
        };

        await Assert.ThrowsAsync<InsufficientMemoryException>(
            async () => await reader.ReadRangesAsync(ranges));

        Assert.Equal(3, tracker.AllocationCount);
        Assert.Equal(0, tracker.LiveBytes);
        Assert.Equal(0, tracker.DoubleDisposeCount);
    }

    /// <summary>
    /// Allocator that counts allocations and the bytes outstanding, live and at peak, and how often a buffer
    /// was disposed more than once.
    /// </summary>
    private sealed class TrackingAllocator : BufferAllocator
    {
        private long _liveBytes;
        private long _peakLiveBytes;
        private int _allocationCount;
        private int _doubleDisposeCount;

        public long LiveBytes => Interlocked.Read(ref _liveBytes);
        public long PeakLiveBytes => Interlocked.Read(ref _peakLiveBytes);
        public int AllocationCount => Volatile.Read(ref _allocationCount);
        public int DoubleDisposeCount => Volatile.Read(ref _doubleDisposeCount);

        /// <summary>The 1-based allocation that throws instead of allocating; 0 for none.</summary>
        public int FailOnAllocation { get; init; }

        public override IMemoryOwner<byte> Allocate(int size)
        {
            if (Interlocked.Increment(ref _allocationCount) == FailOnAllocation)
                throw new InsufficientMemoryException("Test allocation failure.");
            long live = Interlocked.Add(ref _liveBytes, size);
            long peak;
            while (live > (peak = Interlocked.Read(ref _peakLiveBytes)) &&
                   Interlocked.CompareExchange(ref _peakLiveBytes, live, peak) != peak)
            {
            }
            return new Owner(this, new byte[size]);
        }

        private sealed class Owner(TrackingAllocator allocator, byte[] array) : IMemoryOwner<byte>
        {
            private int _disposed;

            public Memory<byte> Memory => array;

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                    Interlocked.Add(ref allocator._liveBytes, -array.Length);
                else
                    Interlocked.Increment(ref allocator._doubleDisposeCount);
            }
        }
    }

    /// <summary>
    /// Fake implementation that fills buffers with an (offset % 256) pattern.
    /// Tracks call counts to verify coalescing behavior.
    /// </summary>
    private sealed class FakeRandomAccessFile : IRandomAccessFile
    {
        private readonly long _length;
        private readonly BufferAllocator _allocator;
        private int _readCallCount;

        public int ReadCallCount => _readCallCount;
        public FileRange? LastReadRange { get; private set; }

        public FakeRandomAccessFile(long length, BufferAllocator? allocator = null)
        {
            _length = length;
            _allocator = allocator ?? PooledBufferAllocator.Default;
        }

        public ValueTask<long> GetLengthAsync(CancellationToken cancellationToken = default) =>
            new(_length);

        public ValueTask<IMemoryOwner<byte>> ReadAsync(
            FileRange range, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _readCallCount);
            LastReadRange = range;
            return new(CreateBuffer(range));
        }

        public ValueTask<IReadOnlyList<IMemoryOwner<byte>>> ReadRangesAsync(
            IReadOnlyList<FileRange> ranges, CancellationToken cancellationToken = default)
        {
            var results = new IMemoryOwner<byte>[ranges.Count];
            for (int i = 0; i < ranges.Count; i++)
                results[i] = CreateBuffer(ranges[i]);

            return new(results);
        }

        private IMemoryOwner<byte> CreateBuffer(FileRange range)
        {
            var buffer = _allocator.Allocate(checked((int)range.Length));
            var span = buffer.Memory.Span;
            for (int i = 0; i < span.Length; i++)
                span[i] = (byte)((range.Offset + i) % 256);
            return buffer;
        }

        public void Dispose() { }
        public ValueTask DisposeAsync() => default;
    }
}
