// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Regroups a table's data manifests in a <c>replace</c> snapshot, as Iceberg Java's <c>RewriteManifests</c>
/// does. It adds and removes no file: readers see the same files, and planning reads fewer manifests that are better
/// clustered.</para>
///
/// <para><b>Rewriting.</b> With <see cref="ClusterBy"/>, every data manifest of the current snapshot that
/// <see cref="RewriteIf"/> accepts (by default, every one) is read, and its live files are written to new manifests,
/// one group per cluster key and partition spec. A group rolls to a new manifest at
/// <c>commit.manifest.target-size-bytes</c> (8 MB by default). Delete manifests are never rewritten, nor are data
/// manifests that <see cref="RewriteIf"/> rejects. Without <see cref="ClusterBy"/>, only the manifests given to
/// <see cref="DeleteManifest"/> and <see cref="AddManifest"/> change.</para>
///
/// <para><b>Entries.</b> Each file is carried as EXISTING, with the snapshot id, sequence numbers and (format
/// version 3) first row id it had, written out, so no row's <c>_row_id</c> or <c>_last_updated_sequence_number</c>
/// changes. DELETED entries are not carried. A manifest this change writes takes a new <c>first_row_id</c> range in
/// a v3 table, as in Java, so the table's <c>next-row-id</c> moves on by the rows it holds; files that had no row id
/// (from a manifest written before an upgrade to v3) take theirs from it.</para>
///
/// <para><b>Checks.</b> As in Java, a commit is refused when a manifest given to <see cref="DeleteManifest"/> is not
/// in the current snapshot, or when the manifests written and added hold a different number of live files than those
/// they replace.</para>
///
/// <para><b>Retries.</b> After losing a race, the manifests already written are reused when every manifest they
/// replace is still in the table; the ones another writer added meanwhile are kept as they are. Otherwise the
/// rewrite is planned again from the new snapshot, as Java's <c>requiresRewrite</c> decides.</para>
///
/// <para>Like Java's, it rewrites the current snapshot, on <c>main</c>.</para>
/// </summary>
/// <example>
/// Group the data files of a table partitioned by day into one set of manifests per day:
/// <code>
/// await new RewriteManifests(resolver)
///     .ClusterBy(file => file.Partition)
///     .CommitAsync(catalog, identifier);
/// </code>
/// </example>
public sealed class RewriteManifests : SnapshotProducer
{
    /// <summary>Java's <c>commit.manifest.target-size-bytes</c>.</summary>
    internal const string TargetSizeProperty = "commit.manifest.target-size-bytes";

    /// <summary>Java's default for <see cref="TargetSizeProperty"/>: 8 MB.</summary>
    internal const long DefaultTargetSizeBytes = 8L * 1024 * 1024;

    private readonly List<ManifestListEntry> _deleted = [];
    private readonly List<ManifestListEntry> _added = [];
    private Func<DataFile, object?>? _clusterBy;
    private Func<ManifestListEntry, bool>? _rewriteIf;

    // The manifests an earlier attempt wrote, reused while everything they replace is still in the table.
    private Plan? _plan;

    /// <summary>Creates a rewrite that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public RewriteManifests(StorageResolver resolver) : base(resolver) { }

    private protected override string Operation => "replace";
    private protected override bool IsMerging => false;
    private protected override IReadOnlyList<DataFile> AddedDataFiles => [];
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => [];
    private protected override IReadOnlyList<DataFile> RemovedFiles => [];

    /// <summary>
    /// Rewrites the data manifests, grouping their files by <paramref name="clusterKey"/>: files with equal keys (by
    /// <see cref="object.Equals(object)"/>) and the same partition spec share manifests. A file's
    /// <see cref="DataFile.Partition"/> is a common key. The key must not be null.
    /// </summary>
    public RewriteManifests ClusterBy(Func<DataFile, object?> clusterKey)
    {
        ThrowIfApplied();
        _clusterBy = clusterKey ?? throw new ArgumentNullException(nameof(clusterKey));
        return this;
    }

    /// <summary>
    /// Rewrites only the data manifests <paramref name="predicate"/> accepts; the others are kept as they are. Has no
    /// effect without <see cref="ClusterBy"/>.
    /// </summary>
    public RewriteManifests RewriteIf(Func<ManifestListEntry, bool> predicate)
    {
        ThrowIfApplied();
        _rewriteIf = predicate ?? throw new ArgumentNullException(nameof(predicate));
        return this;
    }

    /// <summary>
    /// Removes a manifest of the current snapshot, matched by its location. The files it holds must be added back in
    /// a manifest given to <see cref="AddManifest"/>, or the commit is refused.
    /// </summary>
    public RewriteManifests DeleteManifest(ManifestListEntry manifest)
    {
        ThrowIfApplied();
        if (manifest is null) throw new ArgumentNullException(nameof(manifest));
        _deleted.Add(manifest);
        return this;
    }

    /// <summary>
    /// <para>Adds a manifest written elsewhere, which this change copies into the table's metadata directory, as Java
    /// copies one. Every entry must be EXISTING: a manifest's ADDED and DELETED entries belong to the snapshot that
    /// wrote it.</para>
    /// <para>As in Java, the manifest must not be in a snapshot yet: its <see cref="ManifestListEntry.AddedSnapshotId"/>
    /// and <see cref="ManifestListEntry.SequenceNumber"/> must be <see cref="ManifestListEntry.Unassigned"/>, for this
    /// commit to assign. To move a manifest the table already lists, write its entries to a new manifest first.</para>
    /// <para>The copy keeps each entry's snapshot id, sequence numbers and first row id. Its file counts must be known
    /// (an entry from a v1 manifest list may leave them out), and <paramref name="manifest"/>'s
    /// <see cref="ManifestListEntry.FirstRowId"/>, if any, gives row ids to files without their own, as it would in a
    /// table.</para>
    /// </summary>
    /// <exception cref="ArgumentException">The manifest has ADDED or DELETED files, does not say how many, or already has
    /// a snapshot id or sequence number.</exception>
    public RewriteManifests AddManifest(ManifestListEntry manifest)
    {
        ThrowIfApplied();
        if (manifest is null) throw new ArgumentNullException(nameof(manifest));
        if (manifest.AddedDataFilesCount is null || manifest.DeletedDataFilesCount is null || manifest.ExistingDataFilesCount is null)
            throw new ArgumentException($"Missing file counts in {manifest.ManifestPath}", nameof(manifest));
        if (manifest.AddedDataFilesCount > 0)
            throw new ArgumentException("Cannot add manifest with added files", nameof(manifest));
        if (manifest.DeletedDataFilesCount > 0)
            throw new ArgumentException("Cannot add manifest with deleted files", nameof(manifest));
        // Java's messages: the snapshot id and sequence number "must be assigned during commit", so not before.
        if (manifest.AddedSnapshotId != ManifestListEntry.Unassigned)
            throw new ArgumentException("Snapshot id must be assigned during commit", nameof(manifest));
        if (manifest.SequenceNumber != ManifestListEntry.Unassigned)
            throw new ArgumentException("Sequence must be assigned during commit", nameof(manifest));
        if (manifest.KeyMetadata is not null)
            throw new UnsupportedTableFeatureException(
                $"Cannot add manifest '{manifest.ManifestPath}': it is encrypted (it has key metadata), and table " +
                "encryption is not supported.");
        _added.Add(manifest);
        return this;
    }

    /// <summary>
    /// Sets a property in the snapshot's summary, in place of any value the host set for it in
    /// <see cref="IcebergEnvironment"/>.
    /// A property the commit computes, <c>iceberg-version</c> included, cannot be set.
    /// </summary>
    public RewriteManifests Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    /// <summary>
    /// Commits the snapshot under <paramref name="snapshotId"/> instead of a random id. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// </summary>
    public RewriteManifests UseSnapshotId(long snapshotId)
    {
        SetSnapshotId(snapshotId);
        return this;
    }

    // Java commits a rewrite that changes nothing: an empty replace snapshot.
    private protected override void ValidateInputs() { }

    private protected override async ValueTask<ManifestReplacement?> ReplaceManifestsAsync(
        TableMetadata current, Snapshot? parent, IReadOnlyList<ManifestListEntry> baseManifests, string metadataDir,
        CancellationToken ct)
    {
        var present = new HashSet<string>(baseManifests.Select(m => m.ManifestPath), StringComparer.Ordinal);

        // Java's validateDeletedManifests.
        foreach (var manifest in _deleted)
        {
            if (!present.Contains(manifest.ManifestPath))
                throw new CommitValidationException(
                    $"Deleted manifest {manifest.ManifestPath} could not be found in the latest snapshot " +
                    $"{(parent is null ? "(none)" : parent.SnapshotId.ToString(CultureInfo.InvariantCulture))}");
        }

        // Java's requiresRewrite: plan again only when a manifest an earlier attempt rewrote has gone. A manifest is
        // its path and first_row_id: after an upgrade to v3, a concurrent commit gives a manifest written before it a
        // first_row_id under the same path, and its files row ids that a plan made before that does not hold. A table
        // upgraded since needs its manifests in the new format, so they are written again too.
        var sources = new HashSet<(string, long?)>(baseManifests.Select(m => (m.ManifestPath, m.FirstRowId)));
        if (_plan is null || _plan.FormatVersion != current.FormatVersion || !_plan.Rewritten.All(sources.Contains))
            _plan = await PlanAsync(current, parent, baseManifests, metadataDir, ct).ConfigureAwait(false);

        var replaced = new HashSet<string>(_plan.Rewritten.Select(r => r.Path), StringComparer.Ordinal);
        foreach (var manifest in _deleted)
            replaced.Add(manifest.ManifestPath);

        // Java's validateFilesCounts: the manifests written and added hold the live files of those they replace.
        long before = 0;
        foreach (var manifest in baseManifests)
        {
            if (replaced.Contains(manifest.ManifestPath))
                before += ActiveFiles(manifest);
        }
        long after = _plan.Created.Sum(c => ActiveFiles(c.Entry));
        if (after != before)
            throw new CommitValidationException(
                $"Replaced and created manifests must have the same number of active files: {after} (new), {before} (old)");

        return new ManifestReplacement(_plan.Created, replaced, _plan.EntriesProcessed);
    }

    // The plan's manifests were deleted: the next commit plans again.
    private protected override void OnWrittenManifestsForgotten() => _plan = null;

    private static long ActiveFiles(ManifestListEntry manifest)
    {
        if (manifest.AddedDataFilesCount is not { } added || manifest.ExistingDataFilesCount is not { } existing)
            throw new CommitValidationException($"Missing file counts in {manifest.ManifestPath}");
        return (long)added + existing;
    }

    /// <summary>Reads what the rewrite replaces and writes the manifests that replace it. Java's <c>performRewrite</c>,
    /// followed by the copies of the manifests given to <see cref="AddManifest"/>.</summary>
    private async ValueTask<Plan> PlanAsync(
        TableMetadata current, Snapshot? parent, IReadOnlyList<ManifestListEntry> baseManifests, string metadataDir,
        CancellationToken ct)
    {
        var created = new List<WrittenManifest>();
        var rewritten = new List<(string Path, long? FirstRowId)>();
        long processed = 0;

        if (_clusterBy is { } clusterBy && parent is not null)
        {
            var deleted = new HashSet<string>(_deleted.Select(m => m.ManifestPath), StringComparer.Ordinal);
            // Groups in the order their first file is met, so the result does not depend on hashing.
            var groups = new Dictionary<(object Key, int SpecId), List<ManifestEntry>>();
            var order = new List<(object Key, int SpecId)>();
            foreach (var manifest in baseManifests)
            {
                if (manifest.Content != ManifestContent.Data || deleted.Contains(manifest.ManifestPath)
                    || (_rewriteIf is { } predicate && !predicate(manifest)))
                    continue;

                var read = await ReadForRewriteAsync(current, parent, manifest, ct).ConfigureAwait(false);
                // Rewrite only if every field the manifest holds survives: a field the codec does not model would be
                // silently dropped from another engine's metadata.
                if (read.UnmodelledFields.Count > 0)
                    throw new NotSupportedException(
                        $"Cannot rewrite manifest '{manifest.ManifestPath}': it holds fields this library does not " +
                        $"model ({string.Join(", ", read.UnmodelledFields)}), and rewriting it would drop them.");
                rewritten.Add((manifest.ManifestPath, manifest.FirstRowId));

                foreach (var entry in read.Entries)
                {
                    if (entry.Status == ManifestEntryStatus.Deleted)
                        continue;
                    object key = clusterBy(entry.DataFile)
                        ?? throw new InvalidOperationException(
                            $"The cluster key of '{entry.DataFile.FilePath}' is null: every file needs a key.");
                    var groupKey = (key, manifest.PartitionSpecId);
                    if (!groups.TryGetValue(groupKey, out var entries))
                    {
                        groups[groupKey] = entries = [];
                        order.Add(groupKey);
                    }
                    entries.Add(entry with { Status = ManifestEntryStatus.Existing });
                    processed++;
                }
            }

            long targetSize = TargetSizeBytes(current);
            foreach (var groupKey in order)
            {
                created.AddRange(await WriteRollingAsync(
                    current, groupKey.SpecId, groups[groupKey], targetSize, metadataDir, ct).ConfigureAwait(false));
            }
        }

        foreach (var manifest in _added)
            created.Add(await CopyAsync(current, parent, manifest, metadataDir, ct).ConfigureAwait(false));

        return new Plan(created, rewritten, processed, current.FormatVersion);
    }

    /// <summary>Entries encoded to estimate an entry's size, so that a large group is never encoded whole.</summary>
    private const int SampleEntries = 1024;

    /// <summary>
    /// Writes <paramref name="entries"/> to as few manifests as keep each near <paramref name="targetSize"/> bytes. Java
    /// rolls to a new manifest once one reaches the target. This estimates an entry's encoded size from the first
    /// <see cref="SampleEntries"/> entries and splits the group evenly by it, so no more than one output manifest is
    /// encoded at a time; manifests come out near the target, at or under it when the sample is typical.
    /// </summary>
    private async ValueTask<List<WrittenManifest>> WriteRollingAsync(
        TableMetadata current, int specId, List<ManifestEntry> entries, long targetSize, string metadataDir,
        CancellationToken ct)
    {
        var options = ManifestWriteOptions.For(current, specId, ManifestContent.Data) with { RewritesExistingManifest = true };
        var sample = entries.Count <= SampleEntries ? entries : entries.GetRange(0, SampleEntries);
        byte[] sampled = Encode(sample, options);
        if (sample.Count == entries.Count && sampled.Length <= targetSize)
            return [await WriteAsync(entries, sampled, options, metadataDir, ct).ConfigureAwait(false)];

        // Every manifest repeats the header (the schemas, a few KB), so it is measured apart and counted once each. A
        // target below the header gives one entry per manifest, as Java's writer, past the target after one, rolls.
        long header = Encode([], options).Length;
        double perEntry = Math.Max(1.0, (double)(sampled.Length - header) / sample.Count);
        long perManifest = Math.Max(1, (long)((targetSize - header) / perEntry));
        int parts = (int)Math.Min(entries.Count, (entries.Count + perManifest - 1) / perManifest);
        var written = new List<WrittenManifest>(parts);
        int from = 0;
        for (int part = 0; part < parts; part++)
        {
            int to = (int)((long)entries.Count * (part + 1) / parts);
            var slice = entries.GetRange(from, to - from);
            written.Add(await WriteAsync(slice, Encode(slice, options), options, metadataDir, ct).ConfigureAwait(false));
            from = to;
        }
        return written;
    }

    private static byte[] Encode(IReadOnlyList<ManifestEntry> entries, ManifestWriteOptions options) =>
        ManifestCodec.EncodeManifest(
            entries, options.FormatVersion, options.Content, options.ResolvePartitionType(entries), options.HeaderMetadata());

    private async ValueTask<WrittenManifest> WriteAsync(
        IReadOnlyList<ManifestEntry> entries, byte[] data, ManifestWriteOptions options, string metadataDir, CancellationToken ct)
    {
        string path = NewManifestPath(metadataDir);
        await WriteManifestAsync(path, data, ct).ConfigureAwait(false);
        var files = entries.Select(e => e.DataFile).ToList();
        var entry = new ManifestListEntry
        {
            ManifestPath = path,
            ManifestLength = data.Length,
            PartitionSpecId = options.PartitionSpec.SpecId,
            Content = options.Content,
            AddedSnapshotId = SnapshotId,
            AddedDataFilesCount = 0,
            ExistingDataFilesCount = entries.Count,
            DeletedDataFilesCount = 0,
            AddedRowsCount = 0,
            ExistingRowsCount = files.Sum(f => f.RecordCount),
            DeletedRowsCount = 0,
            Partitions = PartitionSummaries.Build(options.ResolvePartitionType(entries), files, ManifestValues.EncodeBound),
        };
        long? min = entries.Select(e => e.SequenceNumber).Where(s => s is not null).Min();
        return new WrittenManifest(entry, min);
    }

    /// <summary>
    /// Copies a manifest given to <see cref="AddManifest"/> into the table's metadata directory, with every inherited
    /// value written out, as Java's <c>ManifestFiles.copyRewriteManifest</c> copies one.
    /// </summary>
    private async ValueTask<WrittenManifest> CopyAsync(
        TableMetadata current, Snapshot? parent, ManifestListEntry manifest, string metadataDir, CancellationToken ct)
    {
        if (!current.PartitionSpecs.Any(s => s.SpecId == manifest.PartitionSpecId))
            throw new CommitValidationException(
                $"Cannot add manifest '{manifest.ManifestPath}': it is written for partition spec " +
                $"{manifest.PartitionSpecId}, which table {current.TableUuid} does not have.");

        var read = parent is null
            ? throw new CommitValidationException(
                $"Cannot add manifest '{manifest.ManifestPath}': table {current.TableUuid} has no snapshot, so it has " +
                "no files for the manifest to hold.")
            : await ReadForRewriteAsync(current, parent, manifest, ct).ConfigureAwait(false);
        if (read.UnmodelledFields.Count > 0)
            throw new NotSupportedException(
                $"Cannot add manifest '{manifest.ManifestPath}': it holds fields this library does not model " +
                $"({string.Join(", ", read.UnmodelledFields)}), and copying it would drop them.");
        var odd = read.Entries.FirstOrDefault(e => e.Status != ManifestEntryStatus.Existing);
        if (odd is not null)
            throw new CommitValidationException(
                $"Cannot add manifest '{manifest.ManifestPath}': its entry for '{odd.DataFile.FilePath}' is " +
                $"{odd.Status}, and only EXISTING entries can be added.");
        // The spec: an existing file written to a new manifest keeps its data and file sequence numbers, non-null. (A
        // v1 manifest's are read as 0.)
        // An entry without its own snapshot id inherits the manifest's, which is unassigned (negative) here.
        var missing = read.Entries.FirstOrDefault(e =>
            e.SnapshotId is null or < 0 || e.SequenceNumber is null || e.FileSequenceNumber is null);
        if (missing is not null)
            throw new CommitValidationException(
                $"Cannot add manifest '{manifest.ManifestPath}': its entry for '{missing.DataFile.FilePath}' has no " +
                "snapshot id, data sequence number or file sequence number, which an EXISTING entry must carry.");

        var options = ManifestWriteOptions.For(current, manifest.PartitionSpecId, manifest.Content) with { RewritesExistingManifest = true };
        return await WriteAsync(read.Entries, Encode(read.Entries, options), options, metadataDir, ct).ConfigureAwait(false);
    }

    /// <summary>Java's <c>commit.manifest.target-size-bytes</c>, or its default when unset or not a positive number.</summary>
    private static long TargetSizeBytes(TableMetadata table) =>
        table.Properties.TryGetValue(TargetSizeProperty, out var text)
        && long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out long value) && value > 0
            ? value
            : DefaultTargetSizeBytes;

    private sealed record Plan(
        IReadOnlyList<WrittenManifest> Created, IReadOnlyList<(string Path, long? FirstRowId)> Rewritten, long EntriesProcessed,
        int FormatVersion);
}
