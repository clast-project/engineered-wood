// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using EngineeredWood.DeltaLake.Actions;

namespace EngineeredWood.DeltaLake.Log;

/// <summary>
/// Utilities for in-commit timestamp support.
/// When enabled, the <c>commitInfo</c> action must be the first action
/// in every commit and must include an <c>inCommitTimestamp</c> field
/// (milliseconds since epoch).
/// </summary>
public static class InCommitTimestamp
{
    /// <summary>Table configuration key to enable in-commit timestamps.</summary>
    public const string EnableKey = "delta.enableInCommitTimestamps";

    /// <summary>
    /// The version of the commit that turned in-commit timestamps on, when that was not the table's creation. Commits
    /// before it carry no <c>inCommitTimestamp</c>; without it a reader assumes every commit does.
    /// </summary>
    public const string EnablementVersionKey = "delta.inCommitTimestampEnablementVersion";

    /// <summary>The <c>inCommitTimestamp</c> of the commit named by <see cref="EnablementVersionKey"/>.</summary>
    public const string EnablementTimestampKey = "delta.inCommitTimestampEnablementTimestamp";

    /// <summary>
    /// The <c>commitInfo</c> key naming the transaction that wrote the commit: a random UUID, one per TRANSACTION
    /// (the same on every attempt of it), as delta-spark writes it (measured on 4.0.0 and 4.1.0; 4.4.1 assigns it
    /// once per <c>OptimisticTransactionImpl</c>).
    /// </summary>
    /// <remarks>
    /// <para>It makes every commit's bytes unique, so two commits are never mistaken for one object by a
    /// content-derived identity: S3's ETag is the MD5 of the content, and recognising a log replaced under a held
    /// snapshot compares those (#740, #749 review). Being stable across attempts is what would let a committer
    /// recognise its own commit after a lost reply, which is what delta-spark uses it for.</para>
    /// </remarks>
    public const string TxnIdKey = "txnId";

    /// <summary>A fresh transaction id for <see cref="TxnIdKey"/>, in the lower-case hyphenated form Spark writes.</summary>
    public static string NewTxnId() => Guid.NewGuid().ToString("D");

    /// <summary>A commitInfo's <see cref="TxnIdKey"/>, when it is a string; otherwise null.</summary>
    internal static string? GetTxnId(Actions.CommitInfo commitInfo) =>
        commitInfo.GetValue(TxnIdKey) is { ValueKind: System.Text.Json.JsonValueKind.String } id ? id.GetString() : null;

    /// <summary>The <see cref="TxnIdKey"/> of the commitInfo among <paramref name="actions"/>, or null.</summary>
    internal static string? GetTxnIdFromActions(IReadOnlyList<Actions.DeltaAction> actions)
    {
        foreach (var action in actions)
        {
            if (action is Actions.CommitInfo ci)
                return GetTxnId(ci);
        }
        return null;
    }

    // Written through Utf8JsonWriter, as the other helpers here are: no reflection-based serializer, for AOT.
    private static JsonElement TxnIdJson(string txnId)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
            writer.WriteStringValue(txnId);
        using var document = JsonDocument.Parse(stream.ToArray());
        return document.RootElement.Clone();
    }

    /// <summary>
    /// Returns true if in-commit timestamps are enabled for the table.
    /// </summary>
    public static bool IsEnabled(IReadOnlyDictionary<string, string>? configuration)
    {
        if (configuration is null)
            return false;

        return configuration.TryGetValue(EnableKey, out string? value) &&
               string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Creates a <see cref="CommitInfo"/> action with the <c>inCommitTimestamp</c> field
    /// set to the current time.
    /// </summary>
    public static CommitInfo CreateCommitInfo(
        string operation = "WRITE",
        IDictionary<string, JsonElement>? additionalValues = null)
    {
        long timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        return CreateCommitInfo(timestamp, operation, additionalValues);
    }

    /// <summary>
    /// Creates a <see cref="CommitInfo"/> action with the specified timestamp.
    /// </summary>
    public static CommitInfo CreateCommitInfo(
        long timestampMs,
        string operation = "WRITE",
        IDictionary<string, JsonElement>? additionalValues = null,
        bool includeInCommitTimestamp = true,
        CommitProperties? commitProperties = null,
        string? txnId = null)
    {
        var values = new Dictionary<string, JsonElement>();

        if (additionalValues is not null)
        {
            foreach (var kvp in additionalValues)
                values[kvp.Key] = kvp.Value;
        }

        // `timestamp` + `operation` are standard, feature-free commitInfo fields (every Spark/delta-rs commit
        // writes them) — safe on a plain (writer-v2) table. The `inCommitTimestamp` field is the opt-in
        // monotonic timestamp and is written ONLY when the inCommitTimestamps feature is declared (writing it
        // without the feature would imply a feature the protocol doesn't list).
        values["timestamp"] = JsonDocument.Parse(
            timestampMs.ToString()).RootElement.Clone();
        values["operation"] = JsonDocument.Parse(
            $"\"{operation}\"").RootElement.Clone();
        // Standard informational fields Spark/delta-rs write on every commit: engineInfo identifies the
        // writer (surfaced by history views); operationParameters must at least be an empty object for
        // history tooling that expects the key.
        if (!values.ContainsKey("engineInfo"))
        {
            values["engineInfo"] = JsonDocument.Parse(
                "\"EngineeredWood.DeltaLake\"").RootElement.Clone();
        }
        if (!values.ContainsKey("operationParameters"))
        {
            values["operationParameters"] = JsonDocument.Parse("{}").RootElement.Clone();
        }
        if (includeInCommitTimestamp)
        {
            values["inCommitTimestamp"] = JsonDocument.Parse(
                timestampMs.ToString()).RootElement.Clone();
        }
        if (!values.ContainsKey(TxnIdKey))
            values[TxnIdKey] = TxnIdJson(txnId ?? NewTxnId());

        // Last, so a collision with anything this layer wrote is refused rather than overwritten.
        commitProperties?.ApplyTo(values);

        return new CommitInfo { Values = values };
    }

    /// <summary>
    /// Extracts the <c>inCommitTimestamp</c> from a <see cref="CommitInfo"/> action.
    /// Returns null if not present.
    /// </summary>
    public static long? GetTimestamp(CommitInfo commitInfo)
    {
        // Prefer the in-protocol monotonic inCommitTimestamp (when the feature is enabled); otherwise
        // fall back to commitInfo's standard informational `timestamp` (always written by EnsureCommitInfo),
        // so CDF's _commit_timestamp is populated even without the inCommitTimestamps feature.
        var ts = commitInfo.GetValue("inCommitTimestamp");
        if (ts?.ValueKind == JsonValueKind.Number)
            return ts.Value.GetInt64();
        var legacy = commitInfo.GetValue("timestamp");
        return legacy?.ValueKind == JsonValueKind.Number ? legacy.Value.GetInt64() : null;
    }

    /// <summary>
    /// Extracts the <c>inCommitTimestamp</c> from a list of actions.
    /// The <c>commitInfo</c> should be the first action when in-commit timestamps are enabled.
    /// </summary>
    public static long? GetTimestampFromActions(IReadOnlyList<DeltaAction> actions)
    {
        foreach (var action in actions)
        {
            if (action is CommitInfo ci)
            {
                var ts = GetTimestamp(ci);
                if (ts.HasValue)
                    return ts;
            }
        }

        return null;
    }

    /// <summary>
    /// The enablement point recorded in <paramref name="configuration"/>, or null when it records none (in-commit
    /// timestamps were on from the table's creation, or are off). Both properties are required; one without the
    /// other, or a value that is not a number, reads as none.
    /// </summary>
    public static (long Version, long Timestamp)? GetEnablement(IReadOnlyDictionary<string, string>? configuration)
    {
        if (configuration is null
            || !configuration.TryGetValue(EnablementVersionKey, out string? version)
            || !configuration.TryGetValue(EnablementTimestampKey, out string? timestamp)
            || !long.TryParse(version, System.Globalization.NumberStyles.Integer,
                System.Globalization.CultureInfo.InvariantCulture, out long v)
            || !long.TryParse(timestamp, System.Globalization.NumberStyles.Integer,
                System.Globalization.CultureInfo.InvariantCulture, out long t))
        {
            return null;
        }
        return (v, t);
    }

    /// <summary>
    /// The commit's own <c>inCommitTimestamp</c>, or null when it carries none. Not <see cref="GetTimestampFromActions"/>,
    /// which falls back to commitInfo's informational <c>timestamp</c>: that one is not promised to increase, so a
    /// search over it is unsound.
    /// </summary>
    internal static long? GetStrictTimestamp(IReadOnlyList<DeltaAction> actions)
    {
        foreach (var action in actions)
        {
            if (action is CommitInfo commitInfo
                && commitInfo.GetValue("inCommitTimestamp") is { ValueKind: JsonValueKind.Number } ts)
            {
                return ts.GetInt64();
            }
        }
        return null;
    }

    /// <summary>
    /// Binary-searches <paramref name="versions"/> (commit versions, ascending, each with a commit file) for the
    /// greatest whose <c>inCommitTimestamp</c> is at or before <paramref name="maxTimestampMs"/>, reading O(log N)
    /// commits.
    /// </summary>
    /// <remarks>
    /// <para>Sound only where in-commit timestamps strictly increase over all of <paramref name="versions"/>, the
    /// property the feature provides from the version that last turned it on to the latest. ⚠ The caller must take
    /// that range from the table's CURRENT configuration: one wider than it can span an earlier stamped run, a gap
    /// where they were off, and a later run stamped by a clock set back, and the search can then skip the gap and
    /// answer from the wrong run (#690 review).</para>
    ///
    /// <para>A probe that carries no <c>inCommitTimestamp</c> (a commit from before the feature, after it was turned
    /// off, or from a writer that never stamped where it began) ends the search as
    /// <see cref="InCommitTimestampSearchOutcome.Unsearchable"/>, for the caller to fall back to reading every commit,
    /// rather than guessing. That catches only the gaps it lands on; it does not make a wrong range safe.</para>
    /// </remarks>
    internal static async ValueTask<InCommitTimestampSearch> SearchAsync(
        TransactionLog log, IReadOnlyList<long> versions, long maxTimestampMs, CancellationToken cancellationToken)
    {
        int found = -1;
        long foundTimestamp = 0;
        int lo = 0, hi = versions.Count - 1;
        while (lo <= hi)
        {
            int mid = lo + ((hi - lo) / 2);
            var actions = await log.ReadCommitAsync(versions[mid], cancellationToken).ConfigureAwait(false);
            if (GetStrictTimestamp(actions) is not { } timestamp)
                return InCommitTimestampSearch.Unsearchable;
            if (timestamp <= maxTimestampMs)
            {
                found = mid;
                foundTimestamp = timestamp;
                lo = mid + 1;
            }
            else
            {
                hi = mid - 1;
            }
        }
        return found < 0
            ? InCommitTimestampSearch.BeforeFirst
            : new InCommitTimestampSearch(InCommitTimestampSearchOutcome.Found, versions[found], foundTimestamp);
    }

    /// <summary>
    /// The timestamp a commit of <paramref name="actions"/> on <paramref name="baseSnapshot"/> must stay after: the
    /// snapshot's own, or, when it has none and the commit will be timestamped, read from the base version's commit.
    /// </summary>
    /// <remarks>
    /// <para>A snapshot that ends on a checkpoint has no timestamp unless the table already had in-commit timestamps
    /// (the snapshot builder reads one only then). A commit that turns them on is the case left. Read only when the
    /// commit will carry a timestamp, so no other commit pays for it. Null when it cannot be read; the timestamp is
    /// then the clock's alone.</para>
    ///
    /// <para><b>A commit that turns them on mid-life is floored at the previous commit's RAISED time</b> (#1033), the
    /// time time travel and history give it (<see cref="ReadRaisedTimestampAsync"/>), not its stored one. Below the
    /// enablement point those raise a tie or a backwards step to one past the commit before, so the raised time can
    /// be later than the stored one. Floored at the stored time, the enablement timestamp could reach the raised
    /// time, and time travel to that time answers from the in-commit-timestamp range: the earlier commit could not be
    /// reached by timestamp. Spark floors at <c>snapshot.timestamp</c>, the previous commit file's raw modification
    /// time, and keeps that boundary. This reads every listed commit, once, on a rare operation; where that fails the
    /// previous commit's stored time is used, as before.</para>
    /// </remarks>
    internal static async ValueTask<long?> ResolvePreviousTimestampAsync(
        TransactionLog log, Snapshot.Snapshot? baseSnapshot, IReadOnlyList<DeltaAction> actions,
        CancellationToken cancellationToken)
    {
        if (baseSnapshot is null)
            return null;
        MetadataAction? installed = null;
        foreach (var action in actions)
        {
            if (action is MetadataAction metadata)
                installed = metadata;
        }
        bool timestamped = IsEnabled(installed is null ? baseSnapshot.Metadata.Configuration : installed.Configuration);

        // Before the snapshot's own timestamp: on a table without in-commit timestamps that is the stored
        // commitInfo.timestamp, which is the floor this replaces.
        if (timestamped && !IsEnabled(baseSnapshot.Metadata.Configuration))
        {
            try
            {
                if (await ReadRaisedTimestampAsync(log, baseSnapshot.Version, cancellationToken).ConfigureAwait(false)
                    is { } raised)
                {
                    return raised;
                }
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                // Falls back to the previous commit's stored time below.
            }
        }

        if (baseSnapshot.InCommitTimestamp is { } known)
            return known;
        if (!timestamped)
            return null;

        try
        {
            var previous = await log.ReadCommitAsync(baseSnapshot.Version, cancellationToken).ConfigureAwait(false);
            return GetTimestampFromActions(previous);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    /// <summary>How many commit reads <see cref="ReadRaisedTimestampAsync"/> keeps in flight.</summary>
    private const int RaisedTimestampReadsInFlight = 16;

    /// <summary>
    /// The time of the commit at <paramref name="version"/> as the walk gives it (<see cref="WalkedTimestamp"/>),
    /// from the first listed commit: the time time travel and history report for a commit below the
    /// in-commit-timestamp range. Null when <paramref name="version"/>'s commit file is not listed.
    /// </summary>
    /// <remarks>
    /// The walk starts at the first commit still listed, as time travel's does, so on a log that cleanup has
    /// shortened it gives the time time travel will see. Each commit's time depends on every one before it, so every
    /// commit up to <paramref name="version"/> is read: a few at a time, applied in order.
    /// </remarks>
    internal static async ValueTask<long?> ReadRaisedTimestampAsync(
        TransactionLog log, long version, CancellationToken cancellationToken)
    {
        var modified = await ListCommitModificationTimesAsync(log, version, cancellationToken).ConfigureAwait(false);
        if (!modified.ContainsKey(version))
            return null;

        var commits = modified.ToList();
        long? previous = null;
        for (int start = 0; start < commits.Count; start += RaisedTimestampReadsInFlight)
        {
            var batch = commits.GetRange(start, Math.Min(RaisedTimestampReadsInFlight, commits.Count - start));
            var read = await Task.WhenAll(
                batch.Select(c => log.ReadCommitAsync(c.Key, cancellationToken).AsTask())).ConfigureAwait(false);
            for (int i = 0; i < batch.Count; i++)
                previous = WalkedTimestamp(read[i], batch[i].Value, previous);
        }
        return previous;
    }

    /// <summary>
    /// The modification time of each listed commit file up to <paramref name="maxVersion"/>, by version, ascending:
    /// the time the walk falls back to for a commit with no timestamp. One listing.
    /// </summary>
    internal static async ValueTask<SortedDictionary<long, long>> ListCommitModificationTimesAsync(
        TransactionLog log, long maxVersion, CancellationToken cancellationToken)
    {
        var modified = new SortedDictionary<long, long>();
        await foreach (var file in LogDirectory.ListAsync(log.FileSystem, cancellationToken).ConfigureAwait(false))
        {
            if (DeltaVersion.TryParseCommitVersion(Path.GetFileName(file.Path), out long v) && v <= maxVersion)
                modified[v] = file.LastModified.ToUnixTimeMilliseconds();
        }
        return modified;
    }

    /// <summary>
    /// One commit's time in the walk time travel and history use below the in-commit-timestamp range: the in-commit
    /// timestamp, else <c>commitInfo.timestamp</c>, else <paramref name="modified"/> (the commit file's modification
    /// time); raised to one past <paramref name="previous"/>, the previous commit's result, where it is not already
    /// later. Spark uses the modification time where this library uses <c>commitInfo.timestamp</c>. The two differ by
    /// the time the commit took to write, unless the log was copied, and preferring <c>commitInfo.timestamp</c> lets
    /// a copied log still resolve.
    /// </summary>
    internal static long WalkedTimestamp(IReadOnlyList<DeltaAction> actions, long modified, long? previous)
    {
        long timestamp = GetTimestampFromActions(actions) ?? modified;
        return previous is { } p && timestamp <= p ? p + 1 : timestamp;
    }

    /// <summary>
    /// <paramref name="previous"/>, the floor of a commit being rebased, moved past one concurrent commit of
    /// <paramref name="actions"/> that landed below it: to that commit's walked time (<see cref="WalkedTimestamp"/>).
    /// <paramref name="modified"/> is its commit file's modification time, which the walk uses when the commit
    /// carries no timestamp; the caller lists it only then (#1046 review). Without either, one past.
    /// </summary>
    internal static long? AdvancePastConcurrent(long? previous, IReadOnlyList<DeltaAction> actions, long? modified)
    {
        if ((GetTimestampFromActions(actions) ?? modified) is { } time)
            return WalkedTimestamp(actions, time, previous);
        return previous + 1;
    }

    /// <summary>
    /// Prepends a <see cref="CommitInfo"/> (the first action) to a commit, recording <c>operation</c> and a
    /// <c>timestamp</c> — standard, feature-free fields written on EVERY commit so the table has a usable
    /// history (the snapshots/versions view) even on a plain writer-v2 table.
    ///
    /// <para><b>In-commit timestamps follow the metadata the commit INSTALLS</b>, as delta-spark's do: a commit whose
    /// <c>metaData</c> enables them carries an <c>inCommitTimestamp</c> even though the table it is based on does
    /// not, and one whose <c>metaData</c> disables them carries none. A commit without <c>metaData</c> follows
    /// <paramref name="configuration"/>. The timestamp is the current time, raised where needed to one past
    /// <paramref name="previousCommitTimestamp"/> so the sequence never goes backwards.</para>
    ///
    /// <para><b>A mid-life enablement is stamped.</b> When the commit's <c>metaData</c> turns in-commit timestamps on,
    /// <paramref name="configuration"/> has them off, and <paramref name="version"/> is not 0, the metadata gets
    /// <see cref="EnablementVersionKey"/> = <paramref name="version"/> and <see cref="EnablementTimestampKey"/> = the
    /// commit's timestamp. Without them a reader assumes every earlier commit carries a timestamp, and Spark's
    /// history and time travel then fail with <c>DELTA_MISSING_COMMIT_TIMESTAMP</c>. Both depend on the version, so
    /// a commit retried at a later version must be prepared again from its staged actions.</para>
    ///
    /// <para>A commitInfo the actions already carry is kept, apart from the caller's properties, metrics and
    /// parameters, and, when in-commit timestamps apply, its <c>inCommitTimestamp</c>: one it lacks is added,
    /// and one at or before <paramref name="previousCommitTimestamp"/> is raised past it.</para>
    /// </summary>
    /// <param name="actions">The commit's actions.</param>
    /// <param name="configuration">The configuration of the table the commit is BASED on: null for a new table.
    /// Not the configuration the commit installs; that comes from its own <c>metaData</c>.</param>
    /// <param name="version">The version the commit is about to be attempted at.</param>
    /// <param name="operation">The commitInfo's <c>operation</c>.</param>
    /// <param name="isBlindAppend">The transaction's own claim about whether it READ anything — Delta's
    /// <c>commitInfo.isBlindAppend</c>. <c>null</c> writes NO field, which is not the same as <c>false</c>,
    /// and which readers do not all resolve the same way: delta-spark takes an absent flag as "not blind"
    /// and examines the commit, while this library's own <see cref="Concurrency.ConflictChecker"/> falls
    /// back to inferring from the commit's shape and reads an adds-only commit as blind. So silence is the
    /// honest answer for a caller that does not track its reads, but a caller that KNOWS it read should
    /// pass <c>false</c> — see <see cref="LogCommitRequest.IsBlindAppend"/>.</param>
    /// <param name="commitProperties">The caller's own commitInfo keys. Added to a commitInfo the actions
    /// already carry, too, since that is the commitInfo this commit will record.</param>
    /// <param name="operationParameters">Written as <c>commitInfo.operationParameters</c>, a map of strings as
    /// Spark writes it. Null writes the empty object every commit carries. A commitInfo the actions already carry
    /// keeps its own.</param>
    /// <param name="operationMetrics">Written as <c>commitInfo.operationMetrics</c>, a map of strings as Spark
    /// writes it. A commitInfo the actions already carry keeps its own if it has one.</param>
    /// <param name="previousCommitTimestamp">The timestamp of the commit at <paramref name="version"/> - 1, when
    /// known: its in-commit timestamp, or its <c>commitInfo.timestamp</c> if it has none; for a commit that turns
    /// in-commit timestamps on mid-life, the time time travel gives it (<see cref="ResolvePreviousTimestampAsync"/>).
    /// The in-commit timestamp written here is kept strictly after it.</param>
    /// <param name="txnId">The transaction's <see cref="TxnIdKey"/>, the same on every attempt of it; null mints one.
    /// A commitInfo the actions already carry keeps its own if it has one.</param>
    /// <exception cref="ArgumentException"><paramref name="commitProperties"/> names a key the commitInfo
    /// already records.</exception>
    public static IReadOnlyList<DeltaAction> EnsureCommitInfo(
        IReadOnlyList<DeltaAction> actions,
        IReadOnlyDictionary<string, string>? configuration,
        long version,
        string operation = "WRITE",
        bool? isBlindAppend = null,
        CommitProperties? commitProperties = null,
        IReadOnlyDictionary<string, string>? operationMetrics = null,
        IReadOnlyDictionary<string, string>? operationParameters = null,
        long? previousCommitTimestamp = null,
        string? txnId = null) =>
        EnsureCommitInfo(
            actions, configuration, version, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), operation,
            isBlindAppend, commitProperties, operationMetrics, operationParameters, previousCommitTimestamp, txnId);

    /// <summary>
    /// <see cref="EnsureCommitInfo(IReadOnlyList{DeltaAction}, IReadOnlyDictionary{string, string}?, long, string, bool?, CommitProperties?, IReadOnlyDictionary{string, string}?, IReadOnlyDictionary{string, string}?, long?, string?)"/>
    /// with the clock injected.
    /// </summary>
    internal static IReadOnlyList<DeltaAction> EnsureCommitInfo(
        IReadOnlyList<DeltaAction> actions,
        IReadOnlyDictionary<string, string>? configuration,
        long version,
        long nowMs,
        string operation = "WRITE",
        bool? isBlindAppend = null,
        CommitProperties? commitProperties = null,
        IReadOnlyDictionary<string, string>? operationMetrics = null,
        IReadOnlyDictionary<string, string>? operationParameters = null,
        long? previousCommitTimestamp = null,
        string? txnId = null)
    {
        // The metadata this commit installs, if any: it decides whether the commit is timestamped, not the base's.
        int metadataIndex = -1;
        for (int i = 0; i < actions.Count; i++)
        {
            if (actions[i] is MetadataAction)
                metadataIndex = i;
        }
        var installed = metadataIndex >= 0 ? (MetadataAction)actions[metadataIndex] : null;
        bool timestamped = IsEnabled(installed is null ? configuration : installed.Configuration);
        // Spark's InCommitTimestampUtils.didCurrentTransactionEnableICT, and its rule that the creating commit
        // (version 0) records no enablement point: every commit of such a table carries a timestamp.
        bool enables = timestamped && installed is not null && !IsEnabled(configuration) && version != 0;

        long Floor(long candidate) =>
            previousCommitTimestamp is { } previous && candidate <= previous ? previous + 1 : candidate;

        // Already has a commitInfo (any kind): keep it, apart from the caller's additions and the timestamp.
        for (int i = 0; i < actions.Count; i++)
        {
            if (actions[i] is not CommitInfo existing)
                continue;
            // Every commit this library writes names its transaction, a caller's own commitInfo included.
            bool needsTxnId = !existing.Values.ContainsKey(TxnIdKey);
            bool additions = commitProperties is not null || operationMetrics is not null
                || operationParameters is not null || needsTxnId;
            if (!timestamped && !additions)
                return actions;

            var values = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
            foreach (var kvp in existing.Values)
                values[kvp.Key] = kvp.Value;
            if (needsTxnId)
                values[TxnIdKey] = TxnIdJson(txnId ?? NewTxnId());
            if (operationMetrics is not null && !values.ContainsKey("operationMetrics"))
                values["operationMetrics"] = StringMapJson(operationMetrics);
            if (operationParameters is not null && !values.ContainsKey("operationParameters"))
                values["operationParameters"] = StringMapJson(operationParameters);
            commitProperties?.ApplyTo(values);

            var replaced = new List<DeltaAction>(actions);
            bool changed = additions;
            if (timestamped)
            {
                long? given = values.TryGetValue("inCommitTimestamp", out var raw) && raw.ValueKind == JsonValueKind.Number
                    ? raw.GetInt64()
                    : null;
                long timestamp = Floor(given ?? nowMs);
                if (given != timestamp)
                {
                    values["inCommitTimestamp"] = NumberJson(timestamp);
                    changed = true;
                }
                changed |= ApplyMetadataStamp(
                    replaced, metadataIndex, installed, configuration, enables, version, timestamp);
            }
            // With in-commit timestamps the commitInfo must be the commit's FIRST action: a reader may look for the
            // timestamp there and nowhere else.
            bool move = timestamped && i != 0;
            if (!changed && !move)
                return actions;
            var updated = changed ? existing with { Values = values } : existing;
            if (move)
            {
                replaced.RemoveAt(i);
                replaced.Insert(0, updated);
            }
            else
            {
                replaced[i] = updated;
            }
            return replaced;
        }

        var stamped = new List<DeltaAction>(actions);
        long commitTimestamp = timestamped ? Floor(nowMs) : nowMs;
        if (timestamped)
            ApplyMetadataStamp(stamped, metadataIndex, installed, configuration, enables, version, commitTimestamp);

        Dictionary<string, JsonElement>? extra = null;
        if (isBlindAppend is { } blind)
        {
            extra = new Dictionary<string, JsonElement>(StringComparer.Ordinal)
            {
                ["isBlindAppend"] = JsonDocument.Parse(blind ? "true" : "false").RootElement.Clone(),
            };
        }
        if (operationMetrics is not null)
        {
            extra ??= new Dictionary<string, JsonElement>(StringComparer.Ordinal);
            extra["operationMetrics"] = StringMapJson(operationMetrics);
        }
        if (operationParameters is not null)
        {
            extra ??= new Dictionary<string, JsonElement>(StringComparer.Ordinal);
            extra["operationParameters"] = StringMapJson(operationParameters);
        }

        var result = new List<DeltaAction>(actions.Count + 1);
        result.Add(CreateCommitInfo(
            commitTimestamp, operation,
            additionalValues: extra, includeInCommitTimestamp: timestamped,
            commitProperties: commitProperties, txnId: txnId));
        result.AddRange(stamped);
        return result;
    }

    // The enablement pair on the installed metadata. A commit that enables in-commit timestamps names itself, over
    // whatever pair its metadata brought along (RESTORE brings back an older version's). A commit that keeps them on
    // and installs metadata without the pair keeps the base's: the commits before the enablement still have no
    // timestamp, and replacing the metadata does not give them one.
    // Returns whether it changed the metadata.
    private static bool ApplyMetadataStamp(
        List<DeltaAction> actions, int metadataIndex, MetadataAction? installed,
        IReadOnlyDictionary<string, string>? baseConfiguration, bool enables, long version, long timestamp)
    {
        if (installed is null)
            return false;

        (long Version, long Timestamp)? pair;
        if (enables)
            pair = (version, timestamp);
        else if (GetEnablement(installed.Configuration) is null && GetEnablement(baseConfiguration) is { } kept)
            pair = kept;
        else
            return false;
        if (GetEnablement(installed.Configuration) == pair)
            return false;

        var configuration = new Dictionary<string, string>(StringComparer.Ordinal);
        if (installed.Configuration is not null)
        {
            foreach (var kvp in installed.Configuration)
                configuration[kvp.Key] = kvp.Value;
        }
        configuration[EnablementVersionKey] =
            pair.Value.Version.ToString(System.Globalization.CultureInfo.InvariantCulture);
        configuration[EnablementTimestampKey] =
            pair.Value.Timestamp.ToString(System.Globalization.CultureInfo.InvariantCulture);
        actions[metadataIndex] = installed with { Configuration = configuration };
        return true;
    }

    private static JsonElement NumberJson(long value)
    {
        using var document = JsonDocument.Parse(value.ToString(System.Globalization.CultureInfo.InvariantCulture));
        return document.RootElement.Clone();
    }

    // A JSON object of string values, which is how Spark writes operationMetrics and operationParameters (each a
    // Map[String, String]).
    private static JsonElement StringMapJson(IReadOnlyDictionary<string, string> metrics)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();
            foreach (var kvp in metrics)
                writer.WriteString(kvp.Key, kvp.Value);
            writer.WriteEndObject();
        }
        using var document = JsonDocument.Parse(stream.ToArray());
        return document.RootElement.Clone();
    }
}

/// <summary>How an <see cref="InCommitTimestamp.SearchAsync"/> ended.</summary>
internal enum InCommitTimestampSearchOutcome
{
    /// <summary>The greatest version at or before the limit was found.</summary>
    Found,

    /// <summary>Every version searched (possibly none) is after the limit.</summary>
    BeforeFirst,

    /// <summary>A probed commit carries no <c>inCommitTimestamp</c>, so the search cannot answer.</summary>
    Unsearchable,
}

/// <summary>The result of <see cref="InCommitTimestamp.SearchAsync"/>: for <see cref="InCommitTimestampSearchOutcome.Found"/>,
/// the version and its <c>inCommitTimestamp</c>.</summary>
internal readonly record struct InCommitTimestampSearch(
    InCommitTimestampSearchOutcome Outcome, long Version, long Timestamp)
{
    internal static InCommitTimestampSearch BeforeFirst => new(InCommitTimestampSearchOutcome.BeforeFirst, 0, 0);

    internal static InCommitTimestampSearch Unsearchable => new(InCommitTimestampSearchOutcome.Unsearchable, 0, 0);
}
