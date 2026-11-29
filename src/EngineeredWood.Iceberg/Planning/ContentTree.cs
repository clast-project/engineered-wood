// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Planning;

// The planner walks a snapshot's metadata as a tree of nodes, each holding child nodes, files, or both, and
// never sees a manifest list or an Avro manifest. In v1 to v3 the tree has two levels: the manifest list is
// the root, its manifests are leaf nodes holding only files. A v4 root manifest (the adaptive metadata tree)
// can mix files and child manifests in one node, and is meant to slot in as another IContentNode.

/// <summary>A node of a snapshot's metadata tree: a manifest, or anything else that lists files.</summary>
internal interface IContentNode
{
    /// <summary>Where the node is stored, for messages.</summary>
    string Location { get; }

    /// <summary>Whether the node's files are data files or delete files.</summary>
    ManifestContent Content { get; }

    /// <summary>
    /// False when the node is known to hold no live file (only DELETED entries): the planner then skips it
    /// without reading it, as Iceberg Java does, and counts it as skipped.
    /// </summary>
    bool MayHaveLiveFiles { get; }

    /// <summary>Reads the node: its child nodes and its live files.</summary>
    ValueTask<NodeContents> LoadAsync(CancellationToken ct);
}

/// <summary>What a node holds: child nodes to visit, and live files.</summary>
internal sealed record NodeContents(IReadOnlyList<IContentNode> Children, IReadOnlyList<TrackedFile> Files);

/// <summary>
/// A live data or delete file of the snapshot, with what it inherits from the metadata that tracks it.
/// </summary>
/// <param name="File">The file, its bounds decoded against the scan's schema.</param>
/// <param name="SpecId">The partition spec the file was written with.</param>
/// <param name="DataSequenceNumber">The data sequence number, after inheritance.</param>
internal sealed record TrackedFile(DataFile File, int SpecId, long DataSequenceNumber);

/// <summary>The v1 to v3 root: a snapshot's manifest list.</summary>
internal sealed class ManifestListNode : IContentNode
{
    private readonly ITableFileSystem _fs;
    private readonly TableMetadata _metadata;
    private readonly Snapshot _snapshot;
    private readonly ScanSchema _schema;

    public ManifestListNode(ITableFileSystem fs, TableMetadata metadata, Snapshot snapshot, ScanSchema schema)
    {
        _fs = fs;
        _metadata = metadata;
        _snapshot = snapshot;
        _schema = schema;
    }

    public string Location => _snapshot.ManifestList;

    // The root holds manifests of both kinds; the planner reads only its children's.
    public ManifestContent Content => ManifestContent.Data;

    public bool MayHaveLiveFiles => true;

    public async ValueTask<NodeContents> LoadAsync(CancellationToken ct)
    {
        var entries = await ManifestIO.ReadSnapshotManifestListAsync(_fs, _metadata, _snapshot, ct).ConfigureAwait(false);
        return new NodeContents(
            entries.Select(e => (IContentNode)new ManifestNode(_fs, _metadata, _snapshot, e, _schema)).ToList(),
            []);
    }
}

/// <summary>A v1 to v3 manifest: a leaf node holding files.</summary>
internal sealed class ManifestNode : IContentNode
{
    private readonly ITableFileSystem _fs;
    private readonly TableMetadata _metadata;
    private readonly Snapshot _snapshot;
    private readonly ScanSchema _schema;

    public ManifestNode(ITableFileSystem fs, TableMetadata metadata, Snapshot snapshot, ManifestListEntry entry, ScanSchema schema)
    {
        _fs = fs;
        _metadata = metadata;
        _snapshot = snapshot;
        Entry = entry;
        _schema = schema;
    }

    /// <summary>The manifest's entry in the manifest list.</summary>
    public ManifestListEntry Entry { get; }

    public string Location => Entry.ManifestPath;

    public ManifestContent Content => Entry.Content;

    // A count a v1 manifest list leaves out is unknown, not zero, so the manifest must be read.
    public bool MayHaveLiveFiles => Entry.AddedDataFilesCount is not 0 || Entry.ExistingDataFilesCount is not 0;

    public async ValueTask<NodeContents> LoadAsync(CancellationToken ct)
    {
        var entries = await ManifestIO.ReadSnapshotManifestAsync(_fs, _metadata, _snapshot, Entry, _schema.Schema, ct)
            .ConfigureAwait(false);
        var files = new List<TrackedFile>(entries.Count);
        foreach (var entry in entries)
        {
            if (entry.Status == ManifestEntryStatus.Deleted)
                continue;
            long sequenceNumber = entry.SequenceNumber ?? throw new InvalidDataException(
                $"Manifest '{Entry.ManifestPath}' of snapshot {_snapshot.SnapshotId} lists live file " +
                $"'{entry.DataFile.FilePath}' with no data sequence number, which only an ADDED entry may inherit.");
            files.Add(new TrackedFile(entry.DataFile, Entry.PartitionSpecId, sequenceNumber));
        }
        return new NodeContents([], files);
    }
}
