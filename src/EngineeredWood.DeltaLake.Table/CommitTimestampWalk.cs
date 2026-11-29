// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Log;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// Gives each commit its time, in one pass over the listed commits in ascending order, as time travel resolves it
/// and as <see cref="DeltaTable.GetHistoryAsync"/> reports it. The change data feed's <c>_commit_timestamp</c> uses
/// the same rule (#1032), so a version has one time everywhere.
/// </summary>
/// <remarks>
/// <para><b>In the in-commit-timestamp range</b> (from the index <c>InCommitTimestampRangeStartAsync</c> gives),
/// a commit's time is its own <c>inCommitTimestamp</c> as stored. The first commit there without one breaks the
/// range: from it on, every commit takes the walk's time, as a time-travel search that probes it does (#1031
/// review).</para>
///
/// <para><b>Elsewhere</b> it is the walk's time (<see cref="Walked"/>).</para>
///
/// <para>Each commit's time depends on the ones before it, so the commits must be given in order with none skipped.
/// The pass may start at any commit. One started after the first commit treats the commit it starts at as the
/// first, as Spark's change feed does when it starts its pass a fixed number of commits before the feed.</para>
/// </remarks>
internal sealed class CommitTimestampWalk
{
    private readonly int? _rangeStart;
    private long? _previous;
    private bool _rangeBroken;

    /// <param name="rangeStart">The listing index where the in-commit-timestamp range begins, or null when there is
    /// none.</param>
    public CommitTimestampWalk(int? rangeStart) => _rangeStart = rangeStart;

    /// <summary>The time of the commit at listing index <paramref name="index"/>, read as
    /// <paramref name="actions"/>, whose commit file was last modified at <paramref name="modified"/>.</summary>
    public long Next(int index, IReadOnlyList<DeltaAction> actions, long modified)
    {
        bool inRange = index >= _rangeStart;
        long? stamped = inRange && !_rangeBroken ? InCommitTimestamp.GetStrictTimestamp(actions) : null;
        if (inRange && stamped is null)
            _rangeBroken = true;
        long timestamp = stamped ?? Walked(actions, modified, _previous);
        _previous = timestamp;
        return timestamp;
    }

    /// <summary>
    /// One commit's time in the walk: the in-commit timestamp, else <c>commitInfo.timestamp</c>, else
    /// <paramref name="modified"/> (the commit file's modification time); raised to one past
    /// <paramref name="previous"/>, the previous commit's result, where it is not already later. Spark uses the
    /// modification time where this library uses <c>commitInfo.timestamp</c>. The two differ by the time the commit
    /// took to write, unless the log was copied, and preferring <c>commitInfo.timestamp</c> lets a copied log
    /// still resolve.
    /// </summary>
    public static long Walked(IReadOnlyList<DeltaAction> actions, long modified, long? previous)
    {
        long timestamp = InCommitTimestamp.GetTimestampFromActions(actions) ?? modified;
        return previous is { } p && timestamp <= p ? p + 1 : timestamp;
    }
}
