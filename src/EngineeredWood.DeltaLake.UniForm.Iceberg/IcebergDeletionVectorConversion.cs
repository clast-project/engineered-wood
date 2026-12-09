// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

using System.Globalization;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.DeletionVectors;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;
using Ice = global::EngineeredWood.Iceberg;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;

/// <summary>
/// Delta deletion vectors as Iceberg ones: each copied into a Puffin file under the table's <c>metadata/</c>
/// directory, as a <c>deletion-vector-v1</c> blob, and listed as a delete file that references its data file.
/// </summary>
/// <remarks>
/// <para>delta-spark (4.4.1) instead lists the Delta <c>.bin</c> file in place, as a Puffin delete file. A Delta DV file
/// is not a Puffin file (it starts with a version byte, and has no footer), and pyiceberg, rightly, refuses it; so here
/// every vector is copied, inline ones too (delta-spark refuses those). The blob's bytes are what Delta stores after
/// the version byte: Delta's DVs and Iceberg's <c>deletion-vector-v1</c> share a layout.</para>
/// <para>The files a conversion writes are named <c>delta-dv-&lt;version&gt;-&lt;uuid&gt;.puffin</c>. A conversion
/// tells its own vectors from another writer's by that name. Each blob records the Delta vector it was copied from
/// (<see cref="DeltaVectorProperty"/>): two of a data file's vectors can delete as many rows (a RESTORE to before a
/// DELETE, then another DELETE), so only that id tells them apart.</para>
/// </remarks>
internal static class IcebergDeletionVectorConversion
{
    /// <summary>The name every Puffin file of a conversion starts with.</summary>
    public const string FilePrefix = "delta-dv-";

    /// <summary>The blob property holding the id of the Delta deletion vector the blob was copied from
    /// (<see cref="DeletionVector.UniqueId"/>).</summary>
    public const string DeltaVectorProperty = "delta-deletion-vector";

    private const string BlobType = "deletion-vector-v1";

    /// <summary>The field a DV blob lists: <c>_pos</c>, as Iceberg Java's DV writer lists it.</summary>
    private const int RowPositionFieldId = int.MaxValue - 2;

    /// <summary>Whether <paramref name="file"/> is a deletion vector a conversion wrote under
    /// <paramref name="metadataDirectory"/> (with its trailing <c>/</c>).</summary>
    public static bool IsOwn(IceManifest.DataFile file, string metadataDirectory) =>
        file.Content == IceManifest.FileContent.PositionDeletes
        && file.FileFormat == IceManifest.FileFormat.Puffin
        && file.ReferencedDataFile is not null
        && file.ContentOffset is not null
        && file.FilePath.StartsWith(metadataDirectory + FilePrefix, StringComparison.Ordinal);

    /// <summary>
    /// Writes the deletion vectors of <paramref name="vectors"/> (each a data file as Iceberg lists it and the Delta
    /// <c>add</c> carrying the vector) into one Puffin file under <paramref name="metadataDirectory"/>, and returns
    /// each one's Iceberg delete file, by data file location.
    /// </summary>
    public static async ValueTask<Dictionary<string, IceManifest.DataFile>> WriteAsync(
        IReadOnlyList<(IceManifest.DataFile Data, AddFile Add)> vectors,
        long version,
        DeletionVectorReader reader,
        StorageResolver resolver,
        string metadataDirectory,
        CancellationToken cancellationToken)
    {
        var result = new Dictionary<string, IceManifest.DataFile>(StringComparer.Ordinal);
        if (vectors.Count == 0)
            return result;

        string location = metadataDirectory + FilePrefix
            + version.ToString("D20", CultureInfo.InvariantCulture) + "-" + Guid.NewGuid().ToString("D") + ".puffin";
        var resolved = resolver.Resolve(location);
        var written = new List<(IceManifest.DataFile Data, Ice.Puffin.PuffinBlob Blob, long Cardinality)>(vectors.Count);
        var file = await resolved.FileSystem.CreateAsync(resolved.Path, overwrite: false, cancellationToken)
            .ConfigureAwait(false);
        long size;
        await using (var puffin = new Ice.Puffin.PuffinWriter(file))
        {
            foreach (var (data, add) in vectors)
            {
                var dv = add.DeletionVector!;
                var bitmap = await reader.ReadAsync(dv, cancellationToken).ConfigureAwait(false);
                if (bitmap.Count != dv.Cardinality)
                {
                    throw new InvalidDataException(
                        $"The deletion vector of '{add.Path}' deletes {bitmap.Count} rows, but its descriptor says " +
                        $"{dv.Cardinality}.");
                }
                var blob = await puffin.WriteBlobAsync(
                        BlobType,
                        [RowPositionFieldId],
                        DeletionVectorBlob.Encode(bitmap),
                        new Dictionary<string, string>
                        {
                            ["referenced-data-file"] = data.FilePath,
                            ["cardinality"] = dv.Cardinality.ToString(CultureInfo.InvariantCulture),
                            [DeltaVectorProperty] = dv.UniqueId,
                        },
                        cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                written.Add((data, blob, dv.Cardinality));
            }
            await puffin.CompleteAsync(
                    new Dictionary<string, string> { ["created-by"] = "EngineeredWood UniForm" }, cancellationToken)
                .ConfigureAwait(false);
            size = file.Position;
        }

        foreach (var (data, blob, cardinality) in written)
        {
            result[data.FilePath] = new IceManifest.DataFile
            {
                Content = IceManifest.FileContent.PositionDeletes,
                FilePath = location,
                FileFormat = IceManifest.FileFormat.Puffin,
                RecordCount = cardinality,
                FileSizeInBytes = size,
                ReferencedDataFile = data.FilePath,
                ContentOffset = blob.Offset,
                ContentSizeInBytes = blob.Length,
                SpecId = data.SpecId,
                Partition = data.Partition,
            };
        }
        return result;
    }
}
