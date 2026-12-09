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
/// One Delta commit to replay: the data files it adds and removes, as Iceberg locations, and the metadata it sets.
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

    /// <summary>The Iceberg locations Iceberg lists and the commit replaces: removed, or added again.</summary>
    public List<string> Deleted { get; } = [];

    /// <summary>Reads the commit's actions. Change-data files, transactions and the rest have no Iceberg counterpart.</summary>
    /// <exception cref="NotSupportedException">An add or remove carries a deletion vector (#1130).</exception>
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
                    ThrowIfDeletionVector(version, add.Path, add.DeletionVector);
                    adds[location(add.Path)] = add;
                    (sawTrue, sawFalse) = (sawTrue || add.DataChange, sawFalse || !add.DataChange);
                    break;
                case RemoveFile remove:
                    ThrowIfDeletionVector(version, remove.Path, remove.DeletionVector);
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
    /// Applies the commit to <paramref name="live"/>, the locations Iceberg lists, and records in <see cref="Deleted"/>
    /// those it replaces. A removed file Iceberg does not list is passed over.
    /// </summary>
    public void Apply(HashSet<string> live)
    {
        Deleted.Clear();
        foreach (string path in Removes.Concat(Adds.Keys))
        {
            if (live.Remove(path))
                Deleted.Add(path);
        }
        foreach (string path in Adds.Keys)
            live.Add(path);
    }

    /// <summary>
    /// The Iceberg snapshot the commit becomes, once <see cref="Apply"/> has found what it replaces. As delta-spark
    /// classifies it (<c>IcebergConverter.runIcebergConversionForActions</c>, 4.4.1), with two differences. A commit that
    /// mixes <c>dataChange</c> values is refused by delta-spark unless it only removes files (a delete, whatever the
    /// flags); here, one that adds and removes is an overwrite, and one that only adds is an append, as it only adds
    /// new files (a file added again where Iceberg lists it counts as replaced). And a file added again where Iceberg
    /// lists it is a rewrite, so its new statistics reach Iceberg, where delta-spark commits nothing for an add without
    /// a data change (and for <c>COMPUTE STATS</c>).
    /// </summary>
    public IcebergCommitOperation Operation
    {
        get
        {
            bool adds = Adds.Count > 0, deletes = Deleted.Count > 0;
            if (!adds && !deletes)
                return IcebergCommitOperation.None;
            if (!deletes)
                return IcebergCommitOperation.Append;
            if (!adds)
                return IcebergCommitOperation.Delete;
            return DataChange == DataChangeKind.None ? IcebergCommitOperation.Rewrite : IcebergCommitOperation.Overwrite;
        }
    }

    private static void ThrowIfDeletionVector(long version, string path, DeletionVector? dv)
    {
        if (dv is not null)
        {
            throw new NotSupportedException(
                $"Version {version} gives data file '{path}' a deletion vector. Converting deletion vectors to Iceberg " +
                "arrives with IcebergCompatV3 (#1130); IcebergCompatV1 and V2 tables cannot have them.");
        }
    }
}
