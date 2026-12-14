// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.IO;

namespace EngineeredWood.DeltaLake.Log;

/// <summary>
/// Reads and writes Delta Lake transaction log files from the
/// <c>_delta_log/</c> directory of a table.
/// </summary>
public sealed class TransactionLog
{
    private readonly ITableFileSystem _fs;

    /// <summary>Gets the underlying filesystem.</summary>
    internal ITableFileSystem FileSystem => _fs;

    /// <summary>
    /// Creates a new <see cref="TransactionLog"/> for the table at the given root.
    /// The <paramref name="fileSystem"/> should be rooted at the table directory.
    /// </summary>
    public TransactionLog(ITableFileSystem fileSystem)
    {
        _fs = fileSystem;
    }

    /// <summary>
    /// Reads all actions from a single commit file (NDJSON).
    /// </summary>
    public async ValueTask<IReadOnlyList<DeltaAction>> ReadCommitAsync(
        long version, CancellationToken cancellationToken = default)
    {
        string path = DeltaVersion.CommitPath(version);
        byte[] data = await _fs.ReadAllBytesAsync(path, cancellationToken)
            .ConfigureAwait(false);
        return ActionSerializer.Deserialize(data);
    }

    /// <summary>
    /// Whether <paramref name="failure"/>, thrown by <see cref="WriteCommitAsync"/>, leaves the commit's outcome
    /// unknown: a <see cref="DeltaCommitStateUnknownException"/>, or a cancellation, which can only come from the write
    /// or its read-back. Anything else (a conflict, or a failure to serialize the actions before anything was sent)
    /// leaves nothing written.
    /// </summary>
    internal static bool LeavesOutcomeUnknown(Exception failure) =>
        failure is DeltaCommitStateUnknownException or OperationCanceledException;

    /// <summary>
    /// Atomically creates a commit file with its complete contents.
    /// </summary>
    /// <remarks>
    /// <para><b>A reply that does not say what happened is settled by reading the version back (#1178).</b> The
    /// create-if-absent write can land and still report a failure. It can throw, as a dropped connection or a client
    /// timeout does once the request was sent. It can also report "already exists", as S3's and Azure's SDKs do when
    /// they retry a PUT whose first reply was lost and the retry finds the object there (measured; see
    /// <c>ConditionalPutLostReplyTests</c>). So after either, the version is read back and compared byte for byte
    /// with what was sent. The same bytes mean this commit landed: the commit id inside every commit this library
    /// writes makes them its own. Other bytes mean another writer holds the version, and since the write creates
    /// only if absent, this one can never land there.</para>
    /// <para>No attempt is made to write again: the file system's own client has already retried by then.</para>
    /// </remarks>
    /// <exception cref="DeltaConflictException">Another writer created the version: this commit was not written.
    /// </exception>
    /// <exception cref="DeltaCommitStateUnknownException">The write failed without saying whether it landed, and the
    /// version was then absent (a request already sent can still land) or could not be read. Files this commit
    /// names may be referenced by the table: do not delete them.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> was cancelled. Thrown out
    /// of the write itself, the commit's outcome is unknown, as with <see cref="DeltaCommitStateUnknownException"/>.
    /// </exception>
    public async ValueTask WriteCommitAsync(
        long version, IReadOnlyList<DeltaAction> actions,
        CancellationToken cancellationToken = default)
    {
        string targetPath = DeltaVersion.CommitPath(version);
        byte[] data = ActionSerializer.Serialize(actions);

        bool written;
        try
        {
            written = await _fs.TryWriteAllBytesAsync(targetPath, data, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The caller asked to stop, so nothing more is sent, and there is no read-back to settle it with.
            throw;
        }
        catch (Exception writeFailure)
        {
            await SettleAsync(writeFailure, "the write failed").ConfigureAwait(false);
            return;
        }

        if (!written)
            await SettleAsync(null, "the write reported the version already exists").ConfigureAwait(false);

        // Returns when the version holds this commit's bytes; throws otherwise.
        async ValueTask SettleAsync(Exception? writeFailure, string what)
        {
            byte[] landed;
            try
            {
                landed = await _fs.ReadAllBytesAsync(targetPath, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception readFailure)
            {
                // After "already exists", a version that is now gone was another writer's: the object was there when
                // this write was refused, and only log cleanup removes a commit, once a checkpoint covers it. So it is
                // the conflict it always was, and the commit loop's guards deal with the cleaned log. After a throw, a
                // missing version settles nothing: the request may still land.
                if (writeFailure is null && await IsAbsentAsync().ConfigureAwait(false))
                    throw new DeltaConflictException(version);

                throw new DeltaCommitStateUnknownException(
                    version, $"{what}, and reading the version back failed ({readFailure.Message})",
                    writeFailure ?? readFailure);
            }

            if (landed.AsSpan().SequenceEqual(data))
                return; // this commit's own bytes: it landed

            throw new DeltaConflictException(version);
        }

        async ValueTask<bool> IsAbsentAsync()
        {
            try
            {
                return !await _fs.ExistsAsync(targetPath, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception)
            {
                return false; // unsettled
            }
        }
    }

    /// <summary>
    /// Lists versions with a COMMIT FILE in the log directory, starting from
    /// <paramref name="startVersion"/>, in ASCENDING order.
    /// </summary>
    /// <remarks>
    /// <para>This is a statement about which <c>&lt;n&gt;.json</c> files exist, and it is NOT the set of
    /// versions the table can be read at. A checkpoint names a version just as a commit does, and log
    /// cleanup deletes commit files while keeping the checkpoint that subsumes them — so on a cleaned
    /// table this omits versions that are perfectly readable, and includes versions that nothing can
    /// reconstruct because their predecessors are gone. It can therefore disagree with
    /// <see cref="GetLatestVersionAsync"/>, which counts checkpoints.</para>
    /// <para>Use <see cref="ReadVersionsAsync"/> for the readable set. This method remains for callers
    /// that specifically want the commit files.</para>
    /// <para>The underlying directory listing's order is filesystem-dependent (Windows/S3/ADLS list
    /// sorted; Linux readdir returns inode-hash order), and the callers depend on ascending replay —
    /// snapshot reconciliation's latest-wins metadata/protocol, timestamp resolution's monotonic
    /// early-break, the history view — so the versions are materialized and sorted here (the log
    /// directory is bounded by the checkpoint interval).</para>
    /// </remarks>
    public async IAsyncEnumerable<long> ListVersionsAsync(
        long startVersion = 0,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var versions = new List<long>();
        await foreach (var file in LogDirectory.ListAsync(_fs, cancellationToken)
            .ConfigureAwait(false))
        {
            string fileName = file.Path;
            if (DeltaVersion.TryParseCommitVersion(
                    Path.GetFileName(fileName), out long version) &&
                version >= startVersion)
            {
                versions.Add(version);
            }
        }
        versions.Sort();
        foreach (long version in versions)
        {
            yield return version;
        }
    }

    /// <summary>
    /// Gets the latest version number, or <c>-1</c> if the table does not exist.
    /// </summary>
    /// <remarks>
    /// A CHECKPOINT names a version just as a commit does, and metadata cleanup deletes commit files
    /// while keeping the checkpoint that subsumes them. On a table left idle longer than
    /// <c>delta.logRetentionDuration</c> that can remove every commit file, and reading only those would
    /// report a table with no versions at all — for a table that is perfectly readable from its
    /// checkpoint. So the newest of both kinds wins.
    /// </remarks>
    public async ValueTask<long> GetLatestVersionAsync(
        CancellationToken cancellationToken = default) =>
        (await LogListing.ReadAsync(_fs, cancellationToken).ConfigureAwait(false)).LatestVersion;

    /// <summary>
    /// What versions this log holds — commit files, usable checkpoints, and the versions a snapshot
    /// can actually be built at — from ONE pass over <c>_delta_log</c>.
    /// </summary>
    /// <remarks>
    /// This is the version question answered honestly, and the one to prefer over
    /// <see cref="ListVersionsAsync"/>: a checkpoint names a version just as a commit does, so neither
    /// the commit files nor the checkpoints alone describe what the table can be opened at. Answering
    /// all three views from a single listing also keeps them consistent with each other — separate
    /// listings could disagree about a commit that landed between them.
    /// </remarks>
    public async ValueTask<LogVersions> ReadVersionsAsync(
        CancellationToken cancellationToken = default) =>
        LogVersions.FromListing(
            await LogListing.ReadAsync(_fs, cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// One classified pass over <c>_delta_log</c>, for callers that need more than one view of it.
    /// </summary>
    internal ValueTask<LogListing> ReadListingAsync(CancellationToken cancellationToken = default) =>
        LogListing.ReadAsync(_fs, cancellationToken);
}
