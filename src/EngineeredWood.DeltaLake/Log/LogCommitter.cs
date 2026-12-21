// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Checkpoint;
using EngineeredWood.DeltaLake.Concurrency;
using EngineeredWood.DeltaLake.Snapshot;

namespace EngineeredWood.DeltaLake.Log;

/// <summary>
/// The Delta optimistic-concurrency commit loop: attempt, and on a collision decide whether the commit is
/// still valid at the version a concurrent writer just took.
///
/// <para><see cref="TransactionLog.WriteCommitAsync"/> gives the primitive underneath — one writer creates
/// version N and everyone else fails — but a writer that stops there can only ever report "someone beat
/// me". This is the layer that turns that into an answer: read the commits that landed since, ask the
/// <see cref="ConflictChecker"/> whether any of them invalidated what this transaction read or removed,
/// and either abort (first committer wins) or rebase onto the newer version and retry. A commit that
/// rebases is committing the SAME work at a later version, which is sound precisely because the check
/// found nothing it depended on had moved.</para>
///
/// <para><b>What it owns.</b> Protocol gating before the first write, the retry loop, the conflict verdict,
/// the post-commit snapshot refresh, the version checksum, the registered UniForm converters, and
/// checkpoint-on-interval, and the one rule the protocol sets on a commit's file actions as a whole: its
/// <c>add</c> and <c>remove</c> actions share one <c>dataChange</c> value (#1201). What it deliberately
/// does NOT own is the meaning of the actions: it never inspects them further than that, so a
/// caller with a data plane of its own — its own parquet, its own statistics, its own deletion vectors —
/// can use this without bringing one along.</para>
///
/// <para><b>What a caller must still do.</b> Actions whose CONTENT depends on the version they land at
/// cannot simply be re-committed. Either mark the request <see cref="LogCommitRequest.RebaseSafe"/> false,
/// so a collision aborts rather than writes something quietly wrong, or supply an
/// <see cref="ICommitRebaseHandler"/> that re-derives them. Row tracking and deletion vectors are the two
/// cases in practice; the table layer implements both.</para>
///
/// <para>Stateless and reusable across commits. Safe to share between callers that do not otherwise
/// interfere — the loop's only mutable state is per-call.</para>
/// </summary>
public sealed class LogCommitter
{
    private readonly TransactionLog _log;
    private readonly LogCommitOptions _options;
    private readonly CheckpointWriter? _checkpointWriter;
    private readonly VersionChecksumWriter? _checksumWriter;

    /// <param name="log">The log to commit to.</param>
    /// <param name="options">Checkpoint interval, checksum production, protocol gating, statistics
    /// preference. Null takes <see cref="LogCommitOptions.Default"/>.</param>
    public LogCommitter(TransactionLog log, LogCommitOptions? options = null)
    {
        _log = log ?? throw new ArgumentNullException(nameof(log));
        _options = options ?? LogCommitOptions.Default;
        UniversalFormatConversion.ValidateConverters(_options.UniversalFormatConverters, nameof(options));
        if (_options.CheckpointInterval > 0)
            _checkpointWriter = _options.CheckpointWriter ?? new CheckpointWriter(log.FileSystem);
        if (_options.WriteVersionChecksums)
            _checksumWriter = new VersionChecksumWriter(log.FileSystem);
    }

    /// <summary>
    /// Commits <paramref name="request"/>'s actions, rebasing past non-conflicting concurrent commits.
    /// </summary>
    /// <returns>The version it landed at and the table state there — or the base version with
    /// <see cref="LogCommitResult.Committed"/> false when there was nothing to commit.</returns>
    /// <exception cref="DeltaConflictException">A concurrent commit invalidated this one (the message names
    /// the version and the rule), or the request is not rebase-safe and the version was taken, or the
    /// attempt budget ran out.</exception>
    /// <exception cref="DeltaFormatException">The table declares writer features this library does not
    /// implement, and <see cref="LogCommitOptions.ValidateWriteProtocol"/> is on.</exception>
    /// <exception cref="DeltaCommitStateUnknownException">The commit's write failed without saying whether it
    /// landed, and reading the version back did not settle it (#1178). Re-read the table before retrying.
    /// <see cref="LogCommitRequest.OnCommitOutcomeUnknown"/> has run.</exception>
    public async ValueTask<LogCommitResult> CommitAsync(
        LogCommitRequest request, CancellationToken cancellationToken = default)
    {
        if (request is null)
            throw new ArgumentNullException(nameof(request));
        if (request.MaxAttempts < 1)
            throw new ArgumentOutOfRangeException(
                nameof(request), request.MaxAttempts,
                $"{nameof(LogCommitRequest.MaxAttempts)} must be at least 1 — a commit has to be tried once.");

        var baseSnapshot = request.BaseSnapshot;
        var stagedActions = request.Actions;

        // Before anything is written: a table whose writer features we do not implement must not be
        // committed to at all. See LogCommitOptions.ValidateWriteProtocol for why this lives here.
        if (_options.ValidateWriteProtocol)
            ProtocolVersions.ValidateWriteSupport(baseSnapshot.Protocol);

        // Once against the base version, before anything is attempted: a precondition already false is
        // worth reporting before burning an attempt.
        request.Precondition?.Invoke(baseSnapshot, null);

        if (stagedActions.Count == 0)
            return new LogCommitResult(baseSnapshot.Version, baseSnapshot, Committed: false);

        // Before anything is read or written: a commit that mixes dataChange values is refused whatever the base.
        EnsureUniformDataChange(stagedActions);

        // Before anything is written: a base whose log was replaced (the table dropped and re-created, #750) would
        // put this commit into another table's log, and one that log cleanup has overtaken would put it below the
        // checkpoint, invisible (#697). One single-file listing; see the guard. The cleanup half is also why the refresh after the commit
        // below stays the strict SnapshotBuilder.UpdateAsync, never the checkpoint fallback readers use: a gap
        // there means a commit no reader will see, and jumping over it would report that lost write as a success.
        await CleanedBaseGuard.EnsureCommittableBaseAsync(_log, baseSnapshot, cancellationToken)
            .ConfigureAwait(false);

        // The actions actually written this attempt. Starts as the staged actions; a rebase replaces it
        // with the handler's re-derivation against the latest snapshot. Always sourced from the ORIGINAL
        // staged actions (the handler is given both), never from a prior rebase, so each retry rebases the
        // stable staged work onto whatever the newest version holds.
        var currentActions = stagedActions;

        // Built on the first collision only, and only because the checker may need it: a commit that never
        // collides pays nothing for it, and its construction walks the whole table schema.
        var pruner = request.Pruner;

        long attemptVersion = baseSnapshot.Version + 1;
        // One per TRANSACTION, not per attempt, as delta-spark's: every attempt is the same transaction. It also makes
        // each commit's bytes unique, which is what lets WriteCommitAsync recognise its own commit after a lost reply.
        string txnId = InCommitTimestamp.NewTxnId();
        // The timestamp of the commit just below `attemptVersion`, which an in-commit timestamp must come after.
        // Moves with each rebase past the concurrent commits, as Spark's resolveTimestampOrderingConflicts does.
        long? previousTimestamp = await InCommitTimestamp.ResolvePreviousTimestampAsync(
            _log, baseSnapshot, stagedActions, cancellationToken).ConfigureAwait(false);
        for (int attempt = 0; ; attempt++)
        {
            // A rebase handler's re-derivation is held to the same rule as the staged actions.
            if (!ReferenceEquals(currentActions, stagedActions))
                EnsureUniformDataChange(currentActions);

            // Prepared again on every attempt, from the actions as staged or rebased: the in-commit timestamp and a
            // mid-life enablement point both depend on the version this attempt lands at.
            var finalActions = InCommitTimestamp.EnsureCommitInfo(
                currentActions, baseSnapshot.Metadata.Configuration, attemptVersion, request.Operation,
                request.IsBlindAppend, request.CommitProperties,
                request.OperationMetrics?.Invoke(currentActions), request.OperationParameters,
                previousTimestamp, txnId);
            try
            {
                try
                {
                    await _log.WriteCommitAsync(attemptVersion, finalActions, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (TransactionLog.LeavesOutcomeUnknown(ex))
                {
                    // The write itself settles a lost reply by reading the version back, so what is left unsettled
                    // may have landed (#1178): the files it names are no longer the caller's to delete. A conflict,
                    // or a failure to serialize before anything was sent, leaves them the caller's.
                    request.OnCommitOutcomeUnknown?.Invoke();
                    throw;
                }

                // Durable. Everything the commit names is the table's data now, readable by everyone —
                // signalled HERE rather than after the refresh below, because the refresh reads the log and
                // a token cancelled between the two lines is enough to make it throw. A caller that learned
                // of the commit only from a return value would then be cleaning up live files.
                request.OnCommitDurable?.Invoke();

                var snapshot = await SnapshotBuilder.UpdateAsync(
                    request.RefreshFrom ?? baseSnapshot, _log, cancellationToken).ConfigureAwait(false);

                // Before the checkpoint, which is what delta-kernel-rs's post-commit pattern recommends and
                // is the order that matters if only one of the two gets to happen: the checksum is a small
                // create-if-absent write describing a version that already exists, while the checkpoint
                // rewrites the whole state and can take a while on a large table.
                //
                // Named for the SNAPSHOT's version, not `attemptVersion`. A concurrent writer can land
                // between the commit above and this refresh, in which case the snapshot is at a later
                // version — and a checksum must describe the version it is named for. Writing
                // `attemptVersion.crc` from a snapshot that has moved past it is precisely the wrong
                // checksum this feature must never produce; writing the later version's is correct, since
                // the snapshot is a genuine reconciliation at that version. The next commit's checksum
                // covers `attemptVersion` no better and no worse than an absent one already does.
                var onFailure = _options.OnPostCommitMaintenanceFailure;
                if (_checksumWriter is not null)
                {
                    await _checksumWriter.TryWriteAsync(
                        snapshot,
                        onFailure is null ? null : ex => PostCommitMaintenanceFailure.Report(
                            onFailure, PostCommitMaintenanceStep.VersionChecksum, snapshot.Version, ex),
                        cancellationToken).ConfigureAwait(false);
                }

                // UniForm next, before the checkpoint: its readers are waiting on it, and the checkpoint block
                // below returns early on a failure. Reports rather than throws, as the checksum does.
                await UniversalFormatConversion.RunAsync(
                    _options.UniversalFormatConverters, _log, attemptVersion, snapshot, onFailure,
                    cancellationToken).ConfigureAwait(false);

                if (request.WriteCheckpointOnInterval
                    && _checkpointWriter is not null
                    && attemptVersion % _options.CheckpointInterval == 0)
                {
                    // Swallowed, like the checksum above and the cleanup below, and for the same reason: the
                    // commit is durable, a checkpoint is an optimisation, and the next commit on the interval
                    // writes one anyway. delta-spark runs its checkpoint hook inside the same kind of catch.
                    // Cancellation still throws, and the cleanup is SKIPPED — it may delete only what a
                    // durable checkpoint covers.
                    try
                    {
                        await _checkpointWriter.WriteCheckpointAsync(snapshot, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                    {
                        PostCommitMaintenanceFailure.Report(
                            onFailure, PostCommitMaintenanceStep.Checkpoint, snapshot.Version, ex);
                        return new LogCommitResult(attemptVersion, snapshot, Committed: true);
                    }

                    // Cleanup runs ONLY here, immediately after a checkpoint, for two reasons that both
                    // matter: this is the moment older commits become redundant, so it is the earliest
                    // point the work is legitimate; and it bounds the cost, since a listing per COMMIT
                    // would put an O(log) scan on the hot path for something that can only change every
                    // CheckpointInterval versions. Delta triggers it the same way.
                    //
                    // Ordering is not incidental either — the checkpoint must be DURABLE before anything
                    // is deleted, or a failure between the two leaves commits removed with nothing
                    // covering them.
                    await LogCleanup.RunAsync(
                        _log, snapshot.Metadata.Configuration, attemptVersion, DateTimeOffset.UtcNow,
                        onFailure is null ? null : ex => PostCommitMaintenanceFailure.Report(
                            onFailure, PostCommitMaintenanceStep.LogCleanup, attemptVersion, ex),
                        cancellationToken).ConfigureAwait(false);
                }

                return new LogCommitResult(attemptVersion, snapshot, Committed: true);
            }
            catch (DeltaConflictException) when (attempt + 1 < request.MaxAttempts)
            {
                // A collision is also what a table dropped and re-created since the check above produces, when its
                // new log reaches past the base. Checked again before reading the commits to rebase over, which would
                // then be the other table's (#755 review).
                await CleanedBaseGuard.EnsureLogNotReplacedAsync(_log, baseSnapshot, cancellationToken)
                    .ConfigureAwait(false);

                // A rebase that needs the concurrent files' current state (their deletion vectors, the
                // advanced row-id high-water mark) has to replay the log into a snapshot; one that only
                // needs somewhere to land asks for the version, which is a listing rather than a replay.
                long latest;
                Snapshot.Snapshot? latestSnapshot = null;
                if (request.Rebase is { NeedsLatestSnapshot: true })
                {
                    latestSnapshot = await SnapshotBuilder.UpdateAsync(
                        baseSnapshot, _log, cancellationToken).ConfigureAwait(false);
                    latest = latestSnapshot.Version;
                }
                else
                {
                    latest = await _log.GetLatestVersionAsync(cancellationToken).ConfigureAwait(false);
                }

                var concurrent = new List<(long, IReadOnlyList<DeltaAction>)>();
                for (long v = baseSnapshot.Version + 1; v <= latest; v++)
                {
                    concurrent.Add((v,
                        await _log.ReadCommitAsync(v, cancellationToken).ConfigureAwait(false)));
                }

                // The rebase runs BEFORE the verdict so the verdict can ignore what it reconciled. With no
                // handler there is nothing to do: currentActions is still the staged list, and re-committing
                // it verbatim at a later version is exactly what a passing conflict check licenses.
                ISet<string>? resolvedPaths = null;
                if (request.Rebase is { } rebase)
                {
                    var rebased = await rebase.RebaseAsync(
                        new CommitRebaseContext(
                            baseSnapshot, latestSnapshot, latest, concurrent,
                            stagedActions, currentActions, request.Isolation, attempt),
                        cancellationToken).ConfigureAwait(false);
                    currentActions = rebased.Actions;
                    resolvedPaths = rebased.RowLevelResolvedPaths;
                }

                // Before the conflict verdict: a violated precondition is not a conflict and must not be
                // reported as one, whatever the checker would have said.
                request.Precondition?.Invoke(baseSnapshot, concurrent);

                pruner ??= new DeltaFilePruner(
                    baseSnapshot.Schema, baseSnapshot.Metadata.PartitionColumns,
                    _options.PreferTypedCheckpointStats);

                var verdict = ConflictChecker.Check(
                    request.Reads, pruner, request.Isolation,
                    currentActions, concurrent, resolvedPaths);
                if (verdict.HasConflict)
                {
                    throw new DeltaConflictException(
                        verdict.ErrorCode, verdict.Message!, ConflictRecovery.Replan,
                        conflictingVersion: verdict.ConflictingVersion,
                        attemptedVersion: attemptVersion);
                }

                if (!request.RebaseSafe)
                {
                    // Replan rather than Replay, and the distinction is the whole reason this throws:
                    // the checker found nothing wrong, so the WORK is fine — it is these particular
                    // actions that cannot move version. Rebuilding them against the newer snapshot is
                    // exactly what would fix it.
                    throw new DeltaConflictException(
                        DeltaErrorCodes.RebaseUnsafe,
                        "A concurrent commit landed and this operation cannot be safely rebased onto it; "
                        + "retry the operation.",
                        ConflictRecovery.Replan,
                        conflictingVersion: latest,
                        attemptedVersion: attemptVersion);
                }

                // Past each concurrent commit in turn, as the walk dates them (#1033): one tied with the floor, or
                // stepped back below it, still moves the floor one past. Only those from this attempt's version on:
                // `concurrent` starts at the base on every collision, and an earlier rebase already moved the floor
                // past the ones below (#1046 review).
                SortedDictionary<long, long>? modified = null;
                foreach (var (version, concurrentActions) in concurrent)
                {
                    if (version < attemptVersion)
                        continue;
                    long? fileTime = null;
                    if (InCommitTimestamp.GetTimestampFromActions(concurrentActions) is null)
                    {
                        // The walk dates a commit without a timestamp by its file's modification time. Listed once,
                        // and only for such a commit, which this library never writes.
                        modified ??= await ListModificationTimesOrEmptyAsync(latest, cancellationToken)
                            .ConfigureAwait(false);
                        fileTime = modified.TryGetValue(version, out long m) ? m : null;
                    }
                    previousTimestamp = InCommitTimestamp.AdvancePastConcurrent(
                        previousTimestamp, concurrentActions, fileTime);
                }
                attemptVersion = latest + 1; // no conflict — rebase and retry
            }
        }
    }

    // The commit files' modification times up to `maxVersion`; empty when the listing fails, which leaves the floor
    // one past a commit without a timestamp rather than failing the commit.
    private async ValueTask<SortedDictionary<long, long>> ListModificationTimesOrEmptyAsync(
        long maxVersion, CancellationToken cancellationToken)
    {
        try
        {
            return await InCommitTimestamp.ListCommitModificationTimesAsync(_log, maxVersion, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return new SortedDictionary<long, long>();
        }
    }

    /// <summary>
    /// Refuses a commit whose <c>add</c> and <c>remove</c> actions do not all carry the same <c>dataChange</c>
    /// value, as PROTOCOL.md requires (delta-io/delta#8395, #1201). <c>cdc</c> actions are outside the rule: they
    /// are always <c>dataChange=false</c>, beside data-changing adds and removes. Only writes are refused; a mixed
    /// commit another writer made is still read.
    /// </summary>
    /// <exception cref="DeltaFormatException"><see cref="DeltaErrorCodes.MixedDataChange"/>.</exception>
    internal static void EnsureUniformDataChange(IReadOnlyList<DeltaAction> actions)
    {
        string? changing = null, rewriting = null;
        foreach (var action in actions)
        {
            (string? path, bool dataChange) = action switch
            {
                AddFile add => (add.Path, add.DataChange),
                RemoveFile remove => (remove.Path, remove.DataChange),
                _ => (null, false),
            };
            if (path is null)
                continue;
            if (dataChange)
                changing ??= path;
            else
                rewriting ??= path;
            if (changing is not null && rewriting is not null)
                throw new DeltaFormatException(
                    DeltaErrorCodes.MixedDataChange,
                    $"A commit's add and remove actions must all carry the same dataChange value, but '{changing}' "
                    + $"has dataChange=true and '{rewriting}' has dataChange=false. Commit the data change and the "
                    + "rewrite separately.");
        }
    }
}
