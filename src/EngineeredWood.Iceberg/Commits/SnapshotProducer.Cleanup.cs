// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>The manifests and manifest lists a change's attempts write, and what is deleted once its commit ends (#1176), as
/// Iceberg Java's <c>SnapshotProducer.commit</c> deletes them (<c>cleanAll</c>, <c>cleanUncommitted</c>):</para>
/// <list type="bullet">
///   <item><b>Committed:</b> everything written except the committed snapshot's manifest list and the manifests it
///   names. The committed list is the one the committed metadata's snapshot names: every attempt shares the snapshot id,
///   so this holds whichever attempt landed, a REST commit reconciled after a lost reply included.</item>
///   <item><b>Known not to be written</b> (a failure before the catalog call, or an <see cref="ICleanableFailure"/> from
///   it, as #1123 decided): everything written.</item>
///   <item><b>Unknown:</b> everything but the final attempt's manifest list and the manifests it names. That attempt may
///   have been written; every earlier one was refused. Java deletes nothing here.</item>
/// </list>
/// <para>Only what this change wrote is recorded: never a base manifest it carries, nor a manifest a caller gave
/// <see cref="RewriteManifests.AddManifest"/>, which is copied. Deleting is best effort, and never changes the commit's
/// result or exception. Once a commit ends the record is forgotten, so a later commit of the same change cannot delete
/// what an earlier one may have committed. For the same reason a commit deletes only what its own attempts wrote: what
/// <see cref="ApplyAsync"/> wrote before it, called directly, is forgotten when the commit starts, since the caller may
/// have committed it. A caller that commits <see cref="ApplyAsync"/> through its own loop gets no cleanup: the producer
/// never learns the outcome, and orphan-file removal finds the files.</para>
/// </summary>
public abstract partial class SnapshotProducer
{
    // Every manifest and manifest list this change has written (or begun to), in order.
    private readonly List<string> _written = [];
    private readonly HashSet<string> _writtenSet = new(StringComparer.Ordinal);
    // The manifests each attempt's list names, by the list's location.
    private readonly Dictionary<string, IReadOnlyList<string>> _attempts = new(StringComparer.Ordinal);
    // The last attempt's manifest list.
    private string? _lastManifestList;
    // Whether the last attempt committed no new snapshot (a cherry-pick's fast-forward), and so wrote nothing.
    private bool _lastAttemptAddedNoSnapshot;

    /// <summary>Records <paramref name="path"/> as written by this change: before the write, as Java records a list,
    /// so that a write that fails part way is deleted too.</summary>
    private void RecordWritten(string path)
    {
        if (_writtenSet.Add(path))
            _written.Add(path);
    }

    /// <summary>Writes a manifest this change made, and records it.</summary>
    private protected async ValueTask WriteManifestAsync(string path, byte[] data, CancellationToken ct)
    {
        RecordWritten(path);
        await FileSystem.WriteAllBytesAsync(path, data, ct).ConfigureAwait(false);
    }

    /// <summary>Records an attempt's manifest list, before it is written, and the manifests it names.</summary>
    private void RecordAttempt(string manifestList, IEnumerable<string> manifests)
    {
        RecordWritten(manifestList);
        _attempts[manifestList] = manifests.ToList();
        _lastManifestList = manifestList;
    }

    /// <summary>The locations this change has written and not yet forgotten, for tests.</summary>
    internal IReadOnlyList<string> WrittenMetadata => _written;

    /// <summary>
    /// Runs <paramref name="commit"/>, a commit of this change with retry, then deletes what its attempts wrote and the
    /// table does not use (see the class remarks).
    /// </summary>
    private async Task<Table> CommitAndCleanUpAsync(Func<Task<Table>> commit)
    {
        // What ApplyAsync wrote when called directly is not this commit's to delete: the caller may have committed it.
        Forget();
        Table committed;
        try
        {
            committed = await commit().ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            await (Progress.LeavesNothingCommitted(failure)
                ? CleanUpAsync(keep: null)
                : CleanUpAsync(keep: _lastManifestList)).ConfigureAwait(false);
            throw;
        }

        // The snapshot is missing only from a catalog that does not return what it committed: keep everything, as Java
        // does when it cannot load the committed snapshot.
        var snapshot = committed.Metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == _snapshotId);
        if (snapshot is not null && _attempts.ContainsKey(snapshot.ManifestList))
            await CleanUpAsync(keep: snapshot.ManifestList).ConfigureAwait(false);
        else if (_lastAttemptAddedNoSnapshot)
            // The committed attempt moved a ref and wrote nothing; every earlier attempt was refused.
            await CleanUpAsync(keep: null).ConfigureAwait(false);
        else
            Forget();
        return committed;
    }

    /// <summary>
    /// Deletes everything written except the manifest list <paramref name="keep"/> and the manifests it names (all of
    /// it when null), then forgets the record. Best effort: a delete that fails is ignored, and nothing is thrown.
    /// </summary>
    private async ValueTask CleanUpAsync(string? keep)
    {
        var kept = new HashSet<string>(StringComparer.Ordinal);
        if (keep is not null)
        {
            kept.Add(keep);
            if (_attempts.TryGetValue(keep, out var manifests))
                kept.UnionWith(manifests);
        }
        var doomed = _written.Where(p => !kept.Contains(p)).ToList();
        Forget();
        if (doomed.Count == 0)
            return;

        // A deleted manifest must not be reused by a later commit of this change: it encodes everything again.
        ForgetWrittenManifests();
        foreach (string path in doomed)
        {
            try
            {
                await FileSystem.DeleteAsync(path, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                // Left for orphan-file removal; the commit's own result or exception is the one to report.
            }
        }
    }

    private void Forget()
    {
        _written.Clear();
        _writtenSet.Clear();
        _attempts.Clear();
        _lastManifestList = null;
        _lastAttemptAddedNoSnapshot = false;
    }

    /// <summary>Drops every manifest this change cached for reuse by a later attempt.</summary>
    private void ForgetWrittenManifests()
    {
        _newManifests.Clear();
        _staged.Clear();
        _ownEntries.Clear();
        _merges.Clear();
        foreach (var rewrite in _rewrites.Values)
            rewrite.Written = null;
        OnWrittenManifestsForgotten();
    }

    /// <summary>Drops a subclass's cache of the manifests it wrote (see <see cref="ForgetWrittenManifests"/>).</summary>
    private protected virtual void OnWrittenManifestsForgotten()
    {
    }
}
