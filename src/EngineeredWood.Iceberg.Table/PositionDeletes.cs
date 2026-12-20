// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Encodings;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Data;

/// <summary>Reads v2 position-delete files: the rows of one data file they delete.</summary>
/// <remarks>
/// <para>As Iceberg Java 1.12 reads them (<c>BaseDeleteLoader.readPosDeletes</c>, <c>Deletes.toPositionIndex</c>): a
/// delete file's rows are <c>(file_path, pos)</c> pairs, and the rows that delete from a data file are those whose
/// <c>file_path</c> is the data file's location as its manifest entry spells it. That holds for a file-scoped delete
/// file as for a partition-scoped one. Row groups whose <c>file_path</c> statistics rule the location out are not
/// read, as Java pushes <c>file_path = location</c> into its read; an Avro or ORC delete file, having no such statistics
/// here, is read whole. The optional <c>row</c> column is not read.</para>
/// <para>A position Java's bitmap refuses (below 0 or past <see cref="RoaringPositionBitmap.MaxPosition"/>) is refused
/// here too, as is a null <c>file_path</c> or <c>pos</c>, which the spec makes required. Only the row groups read are
/// checked: one the statistics rule out is skipped unread, as Java skips it.</para>
/// </remarks>
internal static class PositionDeletes
{
    /// <summary>The reserved field id of a position-delete file's <c>file_path</c> column.</summary>
    internal const int FilePathFieldId = 2147483546;

    /// <summary>The reserved field id of a position-delete file's <c>pos</c> column.</summary>
    internal const int PositionFieldId = 2147483545;

    internal const string FilePathName = "file_path";
    internal const string PositionName = "pos";

    /// <summary>
    /// The positions <paramref name="deleteFiles"/> delete from <paramref name="dataFile"/> (its location as its
    /// manifest entry gives it), or null when they delete none.
    /// </summary>
    /// <exception cref="NotSupportedException">A delete file is not Parquet, Avro or ORC.</exception>
    /// <exception cref="UnsupportedTableFeatureException">A delete file is encrypted (it has key metadata).</exception>
    /// <exception cref="InvalidDataException">A delete file is not a valid position-delete file.</exception>
    internal static async ValueTask<RoaringPositionBitmap?> ReadAsync(
        IReadOnlyList<DataFile> deleteFiles, string dataFile, StorageResolver resolver, CancellationToken cancellationToken)
    {
        var positions = new List<long>();
        foreach (var deleteFile in deleteFiles)
            await ReadAsync(deleteFile, dataFile, resolver, positions, cancellationToken).ConfigureAwait(false);
        return positions.Count == 0 ? null : RoaringPositionBitmap.FromPositions(positions);
    }

    private static async ValueTask ReadAsync(
        DataFile deleteFile, string dataFile, StorageResolver resolver, List<long> positions,
        CancellationToken cancellationToken)
    {
        string what = $"Position-delete file {deleteFile.FilePath} (for {dataFile})";
        if (deleteFile.KeyMetadata is not null)
            throw new UnsupportedTableFeatureException(
                $"{what} is encrypted (it has key metadata); table encryption is not supported.");
        if (deleteFile.FileFormat is not (FileFormat.Parquet or FileFormat.Avro or FileFormat.Orc))
            throw new NotSupportedException(
                $"{what} is {deleteFile.FileFormat}; only Parquet, Avro and ORC position-delete files are read.");

        var resolved = resolver.Resolve(deleteFile.FilePath);
        var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
        byte[] wanted = System.Text.Encoding.UTF8.GetBytes(dataFile);
        if (deleteFile.FileFormat != FileFormat.Parquet)
        {
            // Avro and ORC: no statistics to prune by, so every row is read and compared.
            var rowFile = await RowDataFiles.OpenAsync(file, deleteFile.FileFormat, deleteFile.FilePath, cancellationToken)
                .ConfigureAwait(false);
            await using (rowFile.ConfigureAwait(false))
            {
                var fileSchema = DataFileSchema.Of(rowFile.Schema);
                var (rowPath, rowPosition) = Columns(fileSchema.Columns, fileSchema.HasIds, what);
                await foreach (var batch in rowFile.ReadAsync([rowPath, rowPosition], cancellationToken).ConfigureAwait(false))
                {
                    using var conformed = rowFile.Conform(batch);
                    int pathAt = conformed.Schema.GetFieldIndex(rowPath);
                    Add(conformed.Column(pathAt), conformed.Column(1 - pathAt), conformed.Length);
                }
            }
            return;
        }

        using var reader = new ParquetFileReader(file, ownsFile: true);
        var schema = await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
        var (pathColumn, positionColumn) = Columns(
            schema.Root.Children.Select(c => (c.Name, c.FieldId)).ToList(), schema.Root.Children.Any(c => c.FieldId is not null),
            what);
        var scan = new ParquetScan
        {
            Columns = [pathColumn, positionColumn],
            // Statistics prune; the rows are still compared one by one below.
            Prune = EngineeredWood.Expressions.Expressions.Equal(pathColumn, LiteralValue.Of(dataFile)),
        };

        await foreach (var selected in reader.ReadSelectedAsync(scan, cancellationToken).ConfigureAwait(false))
        {
            selected.Positions.Explicit?.Dispose();
            using (var batch = selected.Batch)
                Add(batch.Column(0), batch.Column(1), batch.Length);
        }

        void Add(IArrowArray pathArray, IArrowArray positionArray, int length)
        {
            if (pathArray is not BinaryArray paths || positionArray is not Int64Array pos)
                throw new InvalidDataException(
                    $"{what}: its {FilePathName} column must be a string and its {PositionName} column a long; " +
                    $"they read as {pathArray.Data.DataType.Name} and {positionArray.Data.DataType.Name}.");
            for (int i = 0; i < length; i++)
            {
                if (paths.IsNull(i))
                    throw new InvalidDataException($"{what} has a null {FilePathName}.");
                if (!paths.GetBytes(i).SequenceEqual(wanted))
                    continue;
                if (pos.GetValue(i) is not { } position)
                    throw new InvalidDataException($"{what} has a null {PositionName}.");
                if (position < 0 || position > RoaringPositionBitmap.MaxPosition)
                    throw new InvalidDataException(
                        $"{what} deletes position {position}; a position must be in [0, {RoaringPositionBitmap.MaxPosition}].");
                positions.Add(position);
            }
            // GetBytes reads paths' buffer: keep the array alive past the last read (doc/arrow-span-lifetime.md).
            GC.KeepAlive(paths);
        }
    }

    /// <summary>
    /// The names of the file's <c>file_path</c> and <c>pos</c> columns: the top-level columns with their reserved
    /// field ids, or, in a file written without field ids, the columns with their reserved names.
    /// </summary>
    private static (string Path, string Position) Columns(
        IReadOnlyList<(string Name, int? FieldId)> top, bool hasIds, string what)
    {
        string? Find(int id, string name) => hasIds
            ? top.FirstOrDefault(c => c.FieldId == id).Name
            : top.FirstOrDefault(c => c.Name == name).Name;

        string path = Find(FilePathFieldId, FilePathName) ?? throw new InvalidDataException(
            $"{what} has no {FilePathName} column (field id {FilePathFieldId}).");
        string position = Find(PositionFieldId, PositionName) ?? throw new InvalidDataException(
            $"{what} has no {PositionName} column (field id {PositionFieldId}).");
        return (path, position);
    }
}
