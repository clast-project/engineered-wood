// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Rest;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// A clock for token refreshes that the test drives: time stands still unless set, each scheduled refresh waits for
/// <see cref="Fire"/>, and retries between failed refresh attempts do not wait. It records the waits asked for.
/// </summary>
internal sealed class TestAuthClock
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    private readonly SemaphoreSlim _fired = new(0);
    private readonly SemaphoreSlim _scheduled = new(0);
    private readonly SemaphoreSlim _refreshed = new(0);
    private readonly object _lock = new();
    private readonly List<TimeSpan> _refreshWaits = [];
    private readonly List<TimeSpan> _retryWaits = [];
    private long _now;
    private int _cancelled;

    public TestAuthClock(long nowMillis = 1_800_000_000_000)
    {
        _now = nowMillis;
        Clock = new RestAuthClock(() => Interlocked.Read(ref _now), RefreshDelayAsync, RetryDelayAsync)
        {
            Refreshed = () => _refreshed.Release(),
        };
    }

    public RestAuthClock Clock { get; }

    public long Now
    {
        get => Interlocked.Read(ref _now);
        set => Interlocked.Exchange(ref _now, value);
    }

    /// <summary>The waits each scheduled refresh asked for, in the order they were scheduled.</summary>
    public IReadOnlyList<TimeSpan> RefreshWaits
    {
        get { lock (_lock) return _refreshWaits.ToList(); }
    }

    /// <summary>The waits between the attempts of refreshes that failed.</summary>
    public IReadOnlyList<TimeSpan> RetryWaits
    {
        get { lock (_lock) return _retryWaits.ToList(); }
    }

    /// <summary>How many scheduled refreshes were cancelled while waiting (the catalog was disposed).</summary>
    public int Cancelled => Volatile.Read(ref _cancelled);

    /// <summary>Lets one waiting refresh run.</summary>
    public void Fire() => _fired.Release();

    /// <summary>Waits until a refresh has been scheduled (one more than were awaited before).</summary>
    public async Task ScheduledAsync() =>
        Assert.True(await _scheduled.WaitAsync(Patience), "No refresh was scheduled.");

    /// <summary>Waits until a scheduled refresh has finished.</summary>
    public async Task RefreshedAsync() =>
        Assert.True(await _refreshed.WaitAsync(Patience), "No scheduled refresh finished.");

    /// <summary>Fires the waiting refresh and waits for it to finish.</summary>
    public async Task FireAndWaitAsync()
    {
        Fire();
        await RefreshedAsync();
    }

    /// <summary>Whether a refresh is scheduled that was not awaited with <see cref="ScheduledAsync"/>.</summary>
    public bool HasUnawaitedSchedule => _scheduled.CurrentCount > 0;

    private async Task RefreshDelayAsync(TimeSpan wait, CancellationToken ct)
    {
        lock (_lock)
            _refreshWaits.Add(wait);
        _scheduled.Release();
        try
        {
            await _fired.WaitAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            Interlocked.Increment(ref _cancelled);
            throw;
        }
    }

    private Task RetryDelayAsync(TimeSpan wait, CancellationToken ct)
    {
        lock (_lock)
            _retryWaits.Add(wait);
        return Task.CompletedTask;
    }
}
