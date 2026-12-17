// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Scans;

/// <summary>
/// For a step that turns each batch of a read into none, one or several items: holds back the last item it has
/// emitted while that item says the next shares its memory, so that a batch the step drops whole cannot leave a run of
/// items sharing memory open (#1210). A scan's budget charges such a run once and releases the charge with the run's
/// last item (<c>OrderedScan</c>'s <c>sharesWithNext</c>); the views of a nested row group's decode are one run, and a
/// view every row of which is deleted is dropped. Were the decode's last view dropped, the item before it would still
/// say the next shares, and the run would go on into the next decode's: in a unit of a whole file, to the file's end.
/// </summary>
/// <remarks>
/// For each item the step emits, in order: <see cref="TryTake"/>, and emit what it gives as it is (an item follows
/// it, so its run goes on); then <see cref="Hold"/> the item, and emit it if that returns true. Once a batch has given
/// all its items, if the batch was the last of its run (its decode's last view), <see cref="TryTake"/> and emit what it
/// gives with its flag cleared: the batches after it share nothing with it. Do the same when the read ends.
/// <see cref="DisposeHeld"/> in a <c>finally</c>: an item held when the enumeration stops early is still the step's.
/// </remarks>
internal sealed class SharedRunTail<T>
{
    private T _held = default!;
    private bool _holding;

    /// <summary>Whether an item is held back.</summary>
    internal bool Holding => _holding;

    /// <summary>Takes the item held back, if any.</summary>
    internal bool TryTake(out T item)
    {
        item = _held;
        if (!_holding)
            return false;
        _held = default!;
        _holding = false;
        return true;
    }

    /// <summary>
    /// Holds <paramref name="item"/> back when it shares its memory with the next (false); otherwise returns true, and
    /// the step emits it now. Nothing must be held: <see cref="TryTake"/> first.
    /// </summary>
    internal bool Hold(T item, bool sharesWithNext)
    {
        if (_holding)
            throw new InvalidOperationException("An item is already held back.");
        if (!sharesWithNext)
            return true;
        _held = item;
        _holding = true;
        return false;
    }

    /// <summary>Disposes the item held back, if any: the enumeration ended before it was emitted.</summary>
    internal void DisposeHeld(Action<T> dispose)
    {
        if (TryTake(out var item))
            dispose(item);
    }
}
