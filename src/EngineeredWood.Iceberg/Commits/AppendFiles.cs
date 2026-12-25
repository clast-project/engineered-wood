// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Appends data files to a table as a new <c>append</c> snapshot: Iceberg Java's fast append. The new files
/// go into one new manifest per partition spec (see <see cref="DataFile.SpecId"/>), and every manifest of the base
/// snapshot is carried over as it is. So each append adds a manifest; <see cref="MergeManifests"/> makes it Java's
/// merging append instead, which merges small manifests as it commits.</para>
/// <para>An append conflicts with no other writer's files, so a retry after a concurrent commit succeeds unless a
/// column the new files were given values for was dropped and added again. See
/// <see cref="SnapshotProducer"/> for what a retry recomputes and for row lineage.</para>
/// </summary>
/// <example>
/// <code>
/// var table = await new AppendFiles(resolver).AppendFile(file).CommitAsync(catalog, identifier);
/// </code>
/// </example>
public sealed class AppendFiles : SnapshotProducer
{
    private readonly List<DataFile> _files = [];

    /// <summary>Creates an append that reads and writes manifests through <paramref name="resolver"/>.</summary>
    public AppendFiles(StorageResolver resolver) : base(resolver) { }

    private protected override string Operation => "append";
    private protected override bool IsMerging => Merging;

    /// <summary>Whether this is Iceberg Java's merging append (see <see cref="MergeManifests"/>). A MERGE that only
    /// inserts commits through one.</summary>
    internal bool Merging { get; private set; }
    private protected override IReadOnlyList<DataFile> AddedDataFiles => _files;
    private protected override IReadOnlyList<DataFile> AddedDeleteFiles => [];
    private protected override IReadOnlyList<DataFile> RemovedFiles => [];

    /// <summary>Adds a data file to append. It goes under its own spec (<see cref="DataFile.SpecId"/>), or, with none, under the spec
    /// the change is bound to (see <c>BasedOn</c>).</summary>
    public AppendFiles AppendFile(DataFile file)
    {
        ThrowIfApplied();
        ValidateNewFile(file, nameof(file));
        if (file.Content != FileContent.Data)
            throw new ArgumentException(
                $"Cannot append '{file.FilePath}': it is a {file.Content} file; add delete files with {nameof(RowDelta)}.",
                nameof(file));
        _files.Add(file);
        return this;
    }

    /// <summary>
    /// Adds a data file at data sequence number <paramref name="dataSequenceNumber"/> instead of the snapshot's, as
    /// Iceberg Java's <c>RewriteFiles.dataSequenceNumber</c> does: delete files apply to it as to a file committed then,
    /// and its rows' <c>_last_updated_sequence_number</c> (format version 3) inherits it. For a writer that keeps
    /// sequence numbers in step with another format's versions. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table is format version 1 or the snapshot's sequence number is
    /// below it.
    /// </summary>
    public AppendFiles AppendFile(DataFile file, long dataSequenceNumber)
    {
        ThrowIfInvalidDataSequenceNumber(file, dataSequenceNumber);
        AppendFile(file);
        SetDataSequenceNumber(file, dataSequenceNumber);
        return this;
    }

    /// <summary>
    /// <para>Makes this Iceberg Java's merging append (<c>Table.newAppend()</c>, which Spark's appends use) instead of its
    /// fast append (<c>newFastAppend()</c>). A merging append merges small manifests as it commits, as Java's
    /// <c>ManifestMergeManager</c> does. Within each partition spec, manifests are packed into bins of up to
    /// <c>commit.manifest.target-size-bytes</c> (8 MB). A bin is merged into one manifest once it holds two or more
    /// manifests, except the bin with the append's own new manifest: that one waits until it holds
    /// <c>commit.manifest.min-count-to-merge</c> (100). With <c>commit.manifest-merge.enabled</c> set to false nothing
    /// is merged.</para>
    /// <para>It also drops base manifests left with only DELETED entries, and lists manifests as a merging change lists
    /// them (see <see cref="SnapshotProducer"/>). An append merges no files with others, so it still conflicts with
    /// nothing, but a retry merges again against the new base, which costs more than a fast append's retry.</para>
    /// </summary>
    public AppendFiles MergeManifests()
    {
        ThrowIfApplied();
        Merging = true;
        return this;
    }

    /// <summary>
    /// In a format-version 3 table, keeps the <see cref="DataFile.FirstRowId"/> each data file added carries instead of
    /// giving its rows new ids, so that rows keep the <c>_row_id</c> they have (a file listed again under its own
    /// location, or rows a converter carries from another format). A file without one takes new ids as usual. The
    /// table's <c>next-row-id</c> moves past every id kept; the caller answers for no two live files sharing one.
    /// </summary>
    public AppendFiles KeepRowIds()
    {
        SetKeepRowIds();
        return this;
    }

    /// <summary>
    /// Binds the change to <paramref name="table"/>, as loaded before the change's files were written for it. New
    /// files with no <see cref="DataFile.SpecId"/> take its default partition spec, even if another writer changes the
    /// default before the commit, and the change is refused if the table is dropped and re-created meanwhile. Without
    /// it, both come from the table as the first attempt finds it. Once bound, each file's partition is checked against
    /// its spec in <paramref name="table"/> as the file is added, and those added before are checked now.
    /// </summary>
    /// <exception cref="ArgumentException">A file's spec is not in <paramref name="table"/>, or its partition does not
    /// fit that spec.</exception>
    public AppendFiles BasedOn(TableMetadata table)
    {
        SetBase(table);
        return this;
    }

    /// <summary>Commits to <paramref name="branch"/> instead of <c>main</c>. A branch that does not exist is created
    /// from the current snapshot.</summary>
    public AppendFiles ToBranch(string branch)
    {
        SetTargetBranch(branch);
        return this;
    }

    /// <summary>
    /// Commits the snapshot under <paramref name="snapshotId"/> instead of a random id. An attempt is refused with
    /// <see cref="CommitValidationException"/> if the table already holds a snapshot with that id.
    /// </summary>
    public AppendFiles UseSnapshotId(long snapshotId)
    {
        SetSnapshotId(snapshotId);
        return this;
    }

    /// <summary>
    /// Commits the snapshot at sequence number <paramref name="sequenceNumber"/> instead of the table's
    /// <c>last-sequence-number</c> + 1. It must be above the table's last sequence number (or 0, for a first snapshot
    /// of a table at 0 that adds no delete files), in format version 2 or later; otherwise an attempt is refused with
    /// <see cref="CommitValidationException"/>, which is not retried.
    /// </summary>
    public AppendFiles UseSequenceNumber(long sequenceNumber)
    {
        SetSequenceNumber(sequenceNumber);
        return this;
    }

    /// <summary>
    /// Sets a property in the snapshot's summary, in place of any value the host set for it in
    /// <see cref="IcebergEnvironment"/>.
    /// A property the commit computes, <c>iceberg-version</c> included, cannot be set.
    /// </summary>
    public AppendFiles Set(string property, string value)
    {
        SetProperty(property, value);
        return this;
    }

    private protected override void ValidateInputs()
    {
        if (_files.Count == 0)
            throw new InvalidOperationException("Nothing to append: add at least one data file.");
    }
}
