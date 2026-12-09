// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

using EngineeredWood.DeltaLake.Actions;

/// <summary>The Iceberg snapshot a replayed Delta commit becomes.</summary>
internal enum IcebergCommitOperation
{
    /// <summary>No snapshot: the commit changes no data file Iceberg lists.</summary>
    None,

    /// <summary><c>append</c>: files added, none removed.</summary>
    Append,

    /// <summary><c>delete</c>: files removed, none added.</summary>
    Delete,

    /// <summary><c>overwrite</c>: files added and removed, changing the table's rows.</summary>
    Overwrite,

    /// <summary><c>replace</c>: files added and removed without changing the rows (OPTIMIZE, REORG, a file listed again
    /// with new statistics).</summary>
    Rewrite,

    /// <summary>A row delta: data files and deletion vectors added and removed (a Delta DELETE, UPDATE or MERGE with
    /// deletion vectors).</summary>
    RowDelta,
}

/// <summary>Whether a commit's <c>add</c> and <c>remove</c> actions change data, as delta-spark reduces them.</summary>
internal enum DataChangeKind
{
    /// <summary>No add or remove.</summary>
    NoFiles,

    /// <summary>Every add and remove has <c>dataChange</c> true.</summary>
    All,

    /// <summary>Every add and remove has <c>dataChange</c> false.</summary>
    None,

    /// <summary>Both values.</summary>
    Mixed,
}

/// <summary>
/// One Delta commit to replay: the data files it adds and removes, as Iceberg locations, the metadata it sets, and,
/// once <see cref="Apply"/> has run, what the Iceberg snapshot it becomes adds and removes.
/// </summary>
internal sealed class IcebergCommitReplay
{
    private IcebergCommitReplay(long version, MetadataAction? metadata, Dictionary<string, AddFile> adds,
        HashSet<string> removes, DataChangeKind dataChange)
    {
        Version = version;
        Metadata = metadata;
        Adds = adds;
        Removes = removes;
        DataChange = dataChange;
    }

    /// <summary>The commit's version.</summary>
    public long Version { get; }

    /// <summary>The <c>metaData</c> action the commit sets, if any.</summary>
    public MetadataAction? Metadata { get; }

    /// <summary>The files the commit adds, by Iceberg location; a location added twice keeps its last action.</summary>
    public IReadOnlyDictionary<string, AddFile> Adds { get; }

    /// <summary>The files the commit removes, by Iceberg location.</summary>
    public IReadOnlyCollection<string> Removes { get; }

    /// <summary>Whether its adds and removes change data.</summary>
    public DataChangeKind DataChange { get; }

    /// <summary>The data files Iceberg lists and the snapshot removes: removed, or listed again.</summary>
    public List<string> Deleted { get; } = [];

    /// <summary>The data files the snapshot adds: new, or listed again (with their new statistics).</summary>
    public List<string> Added { get; } = [];

    /// <summary>The data files whose deletion vector the snapshot adds: a new file's, or a listed file's new one.</summary>
    public List<string> AddedVectors { get; } = [];

    /// <summary>The data files, still listed, whose deletion vector the snapshot removes, replaced or not. (A removed
    /// data file's vector leaves with it.)</summary>
    public List<string> RemovedVectors { get; } = [];

    /// <summary>The data files listed again whose deletion vector is listed again with them, unchanged.</summary>
    public List<string> RelistedVectors { get; } = [];

    /// <summary>The rows the deletion vectors removed from Iceberg (<see cref="RemovedVectors"/>) delete.</summary>
    public long RemovedCardinality { get; private set; }

    /// <summary>Reads the commit's actions. Change-data files, transactions and the rest have no Iceberg counterpart.</summary>
    public static IcebergCommitReplay From(long version, IReadOnlyList<DeltaAction> actions, Func<string, string> location)
    {
        MetadataAction? metadata = null;
        var adds = new Dictionary<string, AddFile>(StringComparer.Ordinal);
        var removes = new HashSet<string>(StringComparer.Ordinal);
        bool sawTrue = false, sawFalse = false;
        foreach (var action in actions)
        {
            switch (action)
            {
                case MetadataAction m:
                    metadata = m;
                    break;
                case AddFile add:
                    adds[location(add.Path)] = add;
                    (sawTrue, sawFalse) = (sawTrue || add.DataChange, sawFalse || !add.DataChange);
                    break;
                case RemoveFile remove:
                    removes.Add(location(remove.Path));
                    (sawTrue, sawFalse) = (sawTrue || remove.DataChange, sawFalse || !remove.DataChange);
                    break;
            }
        }
        var dataChange = (sawTrue, sawFalse) switch
        {
            (false, false) => DataChangeKind.NoFiles,
            (true, false) => DataChangeKind.All,
            (false, true) => DataChangeKind.None,
            _ => DataChangeKind.Mixed,
        };
        return new IcebergCommitReplay(version, metadata, adds, removes, dataChange);
    }

    /// <summary>
    /// Applies the commit to <paramref name="live"/>, the data files Iceberg lists with the Delta deletion vector each
    /// one's Iceberg vector holds (null for none), and records what the snapshot adds and removes. A removed file
    /// Iceberg does not list is passed over. A file added where Iceberg lists it, with another deletion vector, keeps
    /// its Iceberg entry and only its vector changes, as delta-spark converts a Delta DELETE or UPDATE with deletion
    /// vectors (its rows keep their data sequence number); with the same vector, it is listed again (new statistics).
    /// Vectors are told apart by their Delta id: two of a data file's can delete as many rows (a RESTORE to before a
    /// DELETE, then another DELETE).
    /// </summary>
    public void Apply(Dictionary<string, DeletionVector?> live)
    {
        Deleted.Clear();
        Added.Clear();
        AddedVectors.Clear();
        RemovedVectors.Clear();
        RelistedVectors.Clear();
        RemovedCardinality = 0;
        foreach (string path in Removes.Where(p => !Adds.ContainsKey(p)))
        {
            if (live.Remove(path))
                Deleted.Add(path);
        }
        foreach (var entry in Adds)
        {
            string path = entry.Key;
            var vector = entry.Value.DeletionVector;
            if (live.TryGetValue(path, out var listed))
            {
                if (vector?.UniqueId != listed?.UniqueId)
                {
                    if (listed is not null)
                    {
                        RemovedVectors.Add(path);
                        RemovedCardinality += listed.Cardinality;
                    }
                    if (vector is not null)
                        AddedVectors.Add(path);
                }
                else
                {
                    Deleted.Add(path);
                    Added.Add(path);
                    if (vector is not null)
                        RelistedVectors.Add(path);
                }
            }
            else
            {
                Added.Add(path);
                if (vector is not null)
                    AddedVectors.Add(path);
            }
            live[path] = vector;
        }
    }

    /// <summary>
    /// <para>The Iceberg snapshot the commit becomes, once <see cref="Apply"/> has found what it replaces. As delta-spark
    /// classifies it (<c>IcebergConverter.runIcebergConversionForActions</c>, 4.4.1), with two differences. A commit that
    /// mixes <c>dataChange</c> values is refused by delta-spark unless it only removes files (a delete, whatever the
    /// flags); here, one that adds and removes is an overwrite, and one that only adds is an append, as it only adds
    /// new files (a file added again where Iceberg lists it counts as replaced). And a file added again where Iceberg
    /// lists it is a rewrite, so its new statistics reach Iceberg, where delta-spark commits nothing for an add without
    /// a data change (and for <c>COMPUTE STATS</c>).</para>
    /// <para>A commit that adds or removes deletion vectors is a row delta, as in delta-spark, except one without a data
    /// change whose new vectors delete no more rows than those it removes, which is a rewrite.</para>
    /// </summary>
    public IcebergCommitOperation Operation
    {
        get
        {
            if (AddedVectors.Count > 0 || RemovedVectors.Count > 0)
            {
                return DataChange == DataChangeKind.None && AddedCardinality <= RemovedCardinality && FitsRewrite
                    ? IcebergCommitOperation.Rewrite
                    : IcebergCommitOperation.RowDelta;
            }
            bool adds = Added.Count > 0, deletes = Deleted.Count > 0;
            if (!adds && !deletes)
                return IcebergCommitOperation.None;
            if (!deletes)
                return RelistedVectors.Count > 0 ? IcebergCommitOperation.RowDelta : IcebergCommitOperation.Append;
            if (!adds)
                return IcebergCommitOperation.Delete;
            if (DataChange == DataChangeKind.None)
                return IcebergCommitOperation.Rewrite;
            return RelistedVectors.Count > 0 ? IcebergCommitOperation.RowDelta : IcebergCommitOperation.Overwrite;
        }
    }

    /// <summary>The rows the new deletion vectors delete.</summary>
    private long AddedCardinality => AddedVectors.Sum(p => Adds[p].DeletionVector!.Cardinality);

    // Iceberg's rewrite (as Java's) must remove a data file to add one, and a delete file to add one.
    private bool FitsRewrite =>
        (Added.Count == 0 || Deleted.Count > 0) && (AddedVectors.Count == 0 || RemovedVectors.Count > 0);
}
