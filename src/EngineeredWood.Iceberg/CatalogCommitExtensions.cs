// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;

namespace EngineeredWood.Iceberg;

/// <summary>
/// How <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/> retries a commit that lost a race. The
/// defaults, and the table properties <see cref="FromProperties"/> reads, are Iceberg Java's.
/// </summary>
/// <param name="NumRetries">Retries after the first attempt (<c>commit.retry.num-retries</c>, default 4).</param>
/// <param name="MinWait">The first retry's wait (<c>commit.retry.min-wait-ms</c>, default 100 ms).</param>
/// <param name="MaxWait">The longest wait between attempts (<c>commit.retry.max-wait-ms</c>, default 60 s).</param>
/// <param name="TotalTimeout">No retry starts after this long (<c>commit.retry.total-timeout-ms</c>, default 30 min).</param>
public sealed record CommitRetryOptions(
    int NumRetries,
    TimeSpan MinWait,
    TimeSpan MaxWait,
    TimeSpan TotalTimeout)
{
    /// <summary>Iceberg Java's defaults.</summary>
    public static CommitRetryOptions Default { get; } = new(
        4, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(60), TimeSpan.FromMinutes(30));

    /// <summary>
    /// The options a table's <c>commit.retry.*</c> properties give, with <see cref="Default"/>'s for any
    /// property that is missing or not a non-negative integer.
    /// </summary>
    public static CommitRetryOptions FromProperties(IReadOnlyDictionary<string, string> properties)
    {
        // NumberStyles.None admits no sign, so a negative value falls back like any other unparseable one.
        // Large values are clamped to int.MaxValue (about 24.8 days in milliseconds), which keeps every wait
        // within what TimeSpan and Task.Delay accept.
        long? Read(string key) =>
            properties.TryGetValue(key, out var text) &&
            long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var value)
                ? Math.Min(value, int.MaxValue)
                : null;

        var d = Default;
        return new CommitRetryOptions(
            Read("commit.retry.num-retries") is { } n ? (int)Math.Min(n, int.MaxValue) : d.NumRetries,
            Read("commit.retry.min-wait-ms") is { } min ? TimeSpan.FromMilliseconds(min) : d.MinWait,
            Read("commit.retry.max-wait-ms") is { } max ? TimeSpan.FromMilliseconds(max) : d.MaxWait,
            Read("commit.retry.total-timeout-ms") is { } total ? TimeSpan.FromMilliseconds(total) : d.TotalTimeout);
    }
}

/// <summary>Optimistic-concurrency commits with retry, over any <see cref="ICatalog"/>.</summary>
public static class CatalogCommitExtensions
{
    /// <summary>
    /// <para>Loads the table, applies <paramref name="update"/> to its metadata and commits the result. When
    /// another writer commits first (<see cref="CommitFailedException"/>), waits, reloads and applies
    /// <paramref name="update"/> again to the newer metadata, up to the retry limit.</para>
    /// <para><paramref name="update"/> must therefore derive everything from the metadata it is given (as
    /// <see cref="SnapshotProducer.ApplyAsync"/> does: parent snapshot, sequence number, row ids and carried-forward
    /// manifests all come from it), and may run more than once. It should throw
    /// <see cref="CommitValidationException"/> when the change no longer applies, which is not retried.
    /// This loop does not know what <paramref name="update"/> wrote, so the manifests and manifest lists of attempts that
    /// lost or failed are left in place, for orphan-file removal. A producer's own <c>CommitAsync</c> deletes them
    /// (#1176).</para>
    /// </summary>
    /// <param name="catalog">The catalog holding the table.</param>
    /// <param name="identifier">The table.</param>
    /// <param name="update">Computes the new metadata from the current metadata.</param>
    /// <param name="options">Retry limits; by default, the table's <c>commit.retry.*</c> properties.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The committed table.</returns>
    /// <exception cref="CommitFailedException">Every attempt lost a race, or the time limit passed.</exception>
    /// <exception cref="CommitValidationException"><paramref name="update"/> refused the change, or the table was
    /// dropped and re-created between attempts.</exception>
    public static async Task<Table> CommitWithRetryAsync(
        this ICatalog catalog,
        TableIdentifier identifier,
        Func<TableMetadata, CancellationToken, ValueTask<TableMetadata>> update,
        CommitRetryOptions? options = null,
        CancellationToken ct = default)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        if (update is null) throw new ArgumentNullException(nameof(update));
        return await CommitWithRetryCoreAsync(
            identifier,
            token => catalog.LoadTableAsync(identifier, token),
            catalog.CommitTableAsync,
            update, options, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// <see cref="CommitWithRetryAsync"/> for an operation that also names what its change was decided from: each
    /// attempt's <paramref name="update"/> gives the requirements its commit carries
    /// (<see cref="ICatalog.CommitTableAsync(Table, TableMetadata, IReadOnlyList{TableRequirement}, CancellationToken)"/>).
    /// </summary>
    internal static Task<Table> CommitWithRequirementsRetryAsync(
        this ICatalog catalog,
        TableIdentifier identifier,
        Func<TableMetadata, CancellationToken, ValueTask<PendingCommit>> update,
        CommitRetryOptions? options,
        CancellationToken ct)
    {
        if (catalog is null) throw new ArgumentNullException(nameof(catalog));
        if (update is null) throw new ArgumentNullException(nameof(update));
        return CommitWithRetryCoreAsync(
            identifier,
            token => catalog.LoadTableAsync(identifier, token),
            (table, pending, token) => pending.Requirements.Count == 0
                ? catalog.CommitTableAsync(table, pending.Metadata, token)
                : catalog.CommitTableAsync(table, pending.Metadata, pending.Requirements, token),
            update, options, ct);
    }

    /// <summary>
    /// The retry loop of <see cref="CommitWithRetryAsync"/>,
    /// over any way of loading and committing one table (a catalog, or <see cref="FileSystemTables"/>).
    /// </summary>
    internal static Task<Table> CommitWithRetryCoreAsync(
        TableIdentifier identifier,
        Func<CancellationToken, Task<Table>> load,
        Func<Table, TableMetadata, CancellationToken, Task<Table>> commit,
        Func<TableMetadata, CancellationToken, ValueTask<TableMetadata>> update,
        CommitRetryOptions? options,
        CancellationToken ct,
        CommitProgress? progress = null) =>
        CommitWithRetryCoreAsync(
            identifier, load,
            (table, pending, token) => commit(table, pending.Metadata, token),
            async (metadata, token) => new PendingCommit(await update(metadata, token).ConfigureAwait(false), []),
            options, ct, progress);

    /// <summary>The retry loop, for changes that carry requirements.</summary>
    internal static async Task<Table> CommitWithRetryCoreAsync(
        TableIdentifier identifier,
        Func<CancellationToken, Task<Table>> load,
        Func<Table, PendingCommit, CancellationToken, Task<Table>> commit,
        Func<TableMetadata, CancellationToken, ValueTask<PendingCommit>> update,
        CommitRetryOptions? options,
        CancellationToken ct,
        CommitProgress? progress = null)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var random = new Random();
        string? tableUuid = null;
        // A progress reused from an earlier commit (the same change committed again) may still say it was in a call.
        if (progress is not null)
            progress.InCatalogCall = false;
        for (var attempt = 0; ; attempt++)
        {
            var table = await load(ct).ConfigureAwait(false);
            options ??= CommitRetryOptions.FromProperties(table.Metadata.Properties);

            // A retry re-applies the change to newer versions of the SAME table. If the name now holds a
            // different table (dropped and re-created since the first attempt), the change was meant for one
            // that no longer exists: fail rather than apply it to an unrelated table.
            tableUuid ??= table.Metadata.TableUuid;
            if (table.Metadata.TableUuid != tableUuid)
                throw new CommitValidationException(
                    $"{identifier} was dropped and re-created (table {tableUuid} is now {table.Metadata.TableUuid}) " +
                    "while the commit was being retried; the change was not applied to the new table.");

            var pending = await update(table.Metadata, ct).ConfigureAwait(false);
            try
            {
                if (progress is not null)
                    progress.InCatalogCall = true;
                return await commit(table, pending, ct).ConfigureAwait(false);
            }
            catch (CommitFailedException)
            {
                // The catalog refused the attempt: nothing of it was written, so what follows (a wait, a reload, the
                // next attempt's own preparation) is again outside a catalog call.
                if (progress is not null)
                    progress.InCatalogCall = false;
                var remaining = options.TotalTimeout - clock.Elapsed;
                if (attempt >= options.NumRetries || remaining <= TimeSpan.Zero)
                    throw;

                // Exponential backoff with +-10% jitter, as Iceberg Java waits, but never past the deadline:
                // no attempt starts once TotalTimeout has passed.
                var scaled = options.MinWait.TotalMilliseconds * Math.Pow(2, attempt);
                var wait = Math.Min(scaled, options.MaxWait.TotalMilliseconds) * (0.9 + 0.2 * random.NextDouble());
                // Options built directly (not FromProperties) may hold any TimeSpan: keep the wait to what
                // Task.Delay accepts.
                wait = Math.Max(0, Math.Min(wait, int.MaxValue));
                // A wait cut short to the remaining budget ends at the deadline by construction; deciding that
                // from the clock instead would let a timer that fires a fraction early start one more attempt.
                var reachesDeadline = wait >= remaining.TotalMilliseconds;
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(wait, remaining.TotalMilliseconds)), ct)
                    .ConfigureAwait(false);

                if (reachesDeadline || clock.Elapsed >= options.TotalTimeout)
                    throw;
            }
        }
    }
}

/// <summary>
/// Where a commit with retry has got to, for an operation that deletes the files it wrote when the commit fails: whether
/// a catalog commit call is running, or threw something other than a refusal (<see cref="CommitFailedException"/>).
/// </summary>
internal sealed class CommitProgress
{
    /// <summary>
    /// Whether the last catalog commit call is running or failed without a refusal. False before the first call, and
    /// again once the catalog refuses an attempt: every earlier attempt was then refused, so an exception thrown while
    /// it is false (from preparing an attempt, reloading the table or waiting to retry) leaves nothing written.
    /// </summary>
    public bool InCatalogCall { get; set; }

    /// <summary>
    /// Whether <paramref name="failure"/>, which ended the commit, leaves the table without anything the commit
    /// wrote, so that the operation may delete its files: it was thrown outside a catalog call, or it is an
    /// <see cref="ICleanableFailure"/>. Anything else from inside a catalog call (<see cref="CommitStateUnknownException"/>,
    /// a cancellation or an I/O error while the request was out) may have been written.
    /// </summary>
    public bool LeavesNothingCommitted(Exception failure) => !InCatalogCall || failure is ICleanableFailure;
}

/// <summary>One attempt's change: the metadata to commit, and what must still hold of the table for it to be written.</summary>
internal sealed record PendingCommit(TableMetadata Metadata, IReadOnlyList<TableRequirement> Requirements);
