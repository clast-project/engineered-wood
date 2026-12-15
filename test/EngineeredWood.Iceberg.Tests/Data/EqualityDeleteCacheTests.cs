// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>The cache of loaded equality-delete rows (#1057 part 4): loads once, keeps what fits, forgets failures.</summary>
public sealed class EqualityDeleteCacheTests
{
    private sealed class Value;

    private static Func<CancellationToken, Task<(Value, long)>> Loaded(Value value, long bytes) =>
        _ => System.Threading.Tasks.Task.FromResult((value, bytes));

    [Fact]
    public async Task ConcurrentAsksLoadOnceAndShareTheValue()
    {
        var cache = new EqualityDeleteCache();
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var value = new Value();
        async Task<(Value, long)> Load(CancellationToken ct)
        {
            await release.Task;
            return (value, 10);
        }

        var asks = Enumerable.Range(0, 8).Select(_ => cache.GetOrLoadAsync("k", Load, CancellationToken.None)).ToList();
        Assert.All(asks, a => Assert.False(a.IsCompleted));
        release.SetResult(true);

        Assert.All(await System.Threading.Tasks.Task.WhenAll(asks), v => Assert.Same(value, v));
        Assert.Equal(1, cache.Loads);
        Assert.Same(value, await cache.GetOrLoadAsync("k", Loaded(new Value(), 10), CancellationToken.None));
        Assert.Equal(1, cache.Loads);
        Assert.Equal(10, cache.Bytes);
    }

    [Fact]
    public async Task AFailedLoadIsSharedWithItsWaitersAndNotKept()
    {
        var cache = new EqualityDeleteCache();
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<(Value, long)> Fail(CancellationToken ct)
        {
            await release.Task;
            throw new InvalidDataException("corrupt");
        }

        var first = cache.GetOrLoadAsync("k", Fail, CancellationToken.None);
        var waiter = cache.GetOrLoadAsync("k", Fail, CancellationToken.None);
        release.SetResult(true);

        await Assert.ThrowsAsync<InvalidDataException>(() => first);
        await Assert.ThrowsAsync<InvalidDataException>(() => waiter);
        var value = new Value();
        Assert.Same(value, await cache.GetOrLoadAsync("k", Loaded(value, 1), CancellationToken.None));
        Assert.Equal(2, cache.Loads);
    }

    [Fact]
    public async Task AWaiterLoadsAgainWhenTheLoadsOwnerIsCancelled()
    {
        var cache = new EqualityDeleteCache();
        using var cancel = new CancellationTokenSource();
        var owner = cache.GetOrLoadAsync<Value>("k", async ct =>
        {
            await System.Threading.Tasks.Task.Delay(Timeout.Infinite, ct);
            throw new InvalidOperationException("unreachable");
        }, cancel.Token);
        var value = new Value();
        var waiter = cache.GetOrLoadAsync("k", Loaded(value, 1), CancellationToken.None);
        Assert.False(waiter.IsCompleted);

        cancel.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => owner);
        Assert.Same(value, await waiter);
        Assert.Equal(2, cache.Loads);
        Assert.Equal(1, cache.Count);
    }

    [Fact]
    public async Task AWaiterCancelledOnItsOwnLeavesTheLoadRunning()
    {
        var cache = new EqualityDeleteCache();
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var value = new Value();
        var owner = cache.GetOrLoadAsync("k", async ct =>
        {
            await release.Task;
            return (value, 1L);
        }, CancellationToken.None);
        using var cancel = new CancellationTokenSource();
        var waiter = cache.GetOrLoadAsync("k", Loaded(new Value(), 1), cancel.Token);

        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter);
        release.SetResult(true);

        Assert.Same(value, await owner);
        Assert.Equal(1, cache.Loads);
    }

    [Fact]
    public async Task AValueLargerThanTheCapIsReturnedButNotKept()
    {
        var cache = new EqualityDeleteCache(maxBytes: 100);
        var large = new Value();

        Assert.Same(large, await cache.GetOrLoadAsync("k", Loaded(large, 101), CancellationToken.None));
        Assert.Equal(0, cache.Count);
        Assert.Equal(0, cache.Bytes);
        Assert.NotSame(large, await cache.GetOrLoadAsync("k", Loaded(new Value(), 101), CancellationToken.None));
        Assert.Equal(2, cache.Loads);
    }

    [Fact]
    public async Task TheLeastRecentlyUsedValuesAreDroppedToStayWithinTheCap()
    {
        var cache = new EqualityDeleteCache(maxBytes: 100);
        var a = new Value();
        await cache.GetOrLoadAsync("a", Loaded(a, 60), CancellationToken.None);
        await cache.GetOrLoadAsync("b", Loaded(new Value(), 30), CancellationToken.None);
        Assert.Same(a, await cache.GetOrLoadAsync("a", Loaded(new Value(), 60), CancellationToken.None)); // a is now the newest

        await cache.GetOrLoadAsync("c", Loaded(new Value(), 30), CancellationToken.None);

        Assert.Equal(2, cache.Count);
        Assert.Equal(90, cache.Bytes);
        Assert.Same(a, await cache.GetOrLoadAsync("a", Loaded(new Value(), 60), CancellationToken.None));
        Assert.Equal(3, cache.Loads); // a, b, c: b was dropped, a was not
        await cache.GetOrLoadAsync("b", Loaded(new Value(), 30), CancellationToken.None);
        Assert.Equal(4, cache.Loads);
    }
}
