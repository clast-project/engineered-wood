// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Puffin;

/// <summary>What a Puffin file's footer says: its blobs and its properties.</summary>
/// <param name="Blobs">The file's blobs, in the footer's order.</param>
/// <param name="Properties">The file's properties (<c>created-by</c>, for one); empty when the footer has none.</param>
/// <param name="FooterSize">
/// The footer's size in bytes, magic to magic: what a statistics file's <c>file-footer-size-in-bytes</c> records.
/// </param>
public sealed record PuffinFile(
    IReadOnlyList<PuffinBlob> Blobs, IReadOnlyDictionary<string, string> Properties, long FooterSize);

/// <summary>One blob of a Puffin file, as the footer describes it.</summary>
/// <param name="Type">The blob type: <c>apache-datasketches-theta-v1</c> or <c>deletion-vector-v1</c>, for two.</param>
/// <param name="Fields">The ids of the fields the blob was computed from, in order.</param>
/// <param name="SnapshotId">The snapshot the blob was computed for, or -1 when it was written before one existed.</param>
/// <param name="SequenceNumber">That snapshot's sequence number, or -1 likewise.</param>
/// <param name="Offset">Where the blob's stored bytes start in the file.</param>
/// <param name="Length">How many bytes the blob stores (compressed, when it is).</param>
/// <param name="CompressionCodec">The codec the blob is stored with: null when it is not compressed, or <c>lz4</c> or <c>zstd</c>.</param>
/// <param name="Properties">The blob's properties; empty when it has none.</param>
public sealed record PuffinBlob(
    string Type,
    IReadOnlyList<int> Fields,
    long SnapshotId,
    long SequenceNumber,
    long Offset,
    long Length,
    string? CompressionCodec,
    IReadOnlyDictionary<string, string> Properties);
