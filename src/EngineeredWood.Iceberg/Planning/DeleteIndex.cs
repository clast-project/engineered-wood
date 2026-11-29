// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Planning;

/// <summary>
/// The live delete files of a snapshot, indexed to find the ones that apply to a data file. The rules are Iceberg
/// Java 1.12's <c>DeleteFileIndex</c> (read from its bytecode):
/// <list type="bullet">
/// <item>An equality delete applies to data files with a smaller data sequence number. Under a spec with no
/// non-void field it applies to every partition of every spec; otherwise only to files of its own spec and
/// partition tuple.</item>
/// <item>A position delete applies to data files with a smaller or equal data sequence number. It is scoped to
/// one data file when it names one: its <c>referenced_data_file</c>, or else equal lower and upper bounds of its
/// <c>file_path</c> column. Otherwise it is scoped to its own spec and partition tuple.</item>
/// <item>A deletion vector (a position delete in Puffin) names its data file and replaces every other position
/// delete of it: a data file with a DV gets the DV and its equality deletes only.</item>
/// </list>
/// </summary>
/// <remarks>
/// What Java treats as corrupt metadata is refused here too: two DVs for one data file, a DV older than its data
/// file, and a file-scoped delete whose spec or partition differs from its data file's.
/// </remarks>
internal sealed class DeleteIndex
{
    /// <summary>The reserved field id of a position-delete file's <c>file_path</c> column.</summary>
    internal const int DeleteFilePathFieldId = 2147483546;

    private readonly Func<int, PartitionSpec?> _specs;
    private readonly List<TrackedFile> _globalEqualityDeletes = [];
    private readonly Dictionary<(int SpecId, PartitionData Partition), List<TrackedFile>> _equalityByPartition = new();
    private readonly Dictionary<(int SpecId, PartitionData Partition), List<TrackedFile>> _positionByPartition = new();
    private readonly Dictionary<string, List<TrackedFile>> _positionByPath = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TrackedFile> _dvByPath = new(StringComparer.Ordinal);

    public DeleteIndex(Func<int, PartitionSpec?> specs)
    {
        _specs = specs;
    }

    /// <summary>Indexed deletion vectors.</summary>
    public int DeletionVectors { get; private set; }

    /// <summary>Indexed position-delete files that are not deletion vectors.</summary>
    public int PositionDeleteFiles { get; private set; }

    /// <summary>Indexed equality-delete files.</summary>
    public int EqualityDeleteFiles { get; private set; }

    /// <summary>Every indexed delete file.</summary>
    public int Count => DeletionVectors + PositionDeleteFiles + EqualityDeleteFiles;

    public void Add(TrackedFile delete)
    {
        var file = delete.File;
        switch (file.Content)
        {
            case FileContent.PositionDeletes when file.FileFormat == FileFormat.Puffin:
            {
                string path = file.ReferencedDataFile ?? throw new InvalidDataException(
                    $"Deletion vector '{file.FilePath}' names no referenced_data_file.");
                if (_dvByPath.TryGetValue(path, out var other))
                    throw new InvalidDataException(
                        $"Data file '{path}' has two deletion vectors, in '{other.File.FilePath}' (offset " +
                        $"{other.File.ContentOffset}) and '{file.FilePath}' (offset {file.ContentOffset}); a snapshot " +
                        "holds at most one per data file.");
                _dvByPath[path] = delete;
                DeletionVectors++;
                break;
            }

            case FileContent.PositionDeletes:
                if (ReferencedDataFile(file) is { } referenced)
                    Add(_positionByPath, referenced, delete);
                else
                    Add(_positionByPartition, Key(delete), delete);
                PositionDeleteFiles++;
                break;

            case FileContent.EqualityDeletes:
                if (IsUnpartitioned(delete.SpecId))
                    _globalEqualityDeletes.Add(delete);
                else
                    Add(_equalityByPartition, Key(delete), delete);
                EqualityDeleteFiles++;
                break;

            default:
                throw new ArgumentException($"'{file.FilePath}' is a data file, not a delete file.", nameof(delete));
        }
    }

    /// <summary>
    /// The delete files that apply to <paramref name="data"/>: global equality deletes, then the partition's
    /// equality deletes, then its DV or else its position deletes.
    /// </summary>
    public List<TrackedFile> For(TrackedFile data)
    {
        long seq = data.DataSequenceNumber;
        var key = Key(data);
        var result = new List<TrackedFile>();

        foreach (var d in _globalEqualityDeletes)
        {
            if (d.DataSequenceNumber > seq)
                result.Add(d);
        }
        if (_equalityByPartition.TryGetValue(key, out var equality))
        {
            foreach (var d in equality)
            {
                if (d.DataSequenceNumber > seq)
                    result.Add(d);
            }
        }

        if (_dvByPath.TryGetValue(data.File.FilePath, out var dv))
        {
            if (dv.DataSequenceNumber < seq)
                throw new InvalidDataException(
                    $"Deletion vector '{dv.File.FilePath}' (offset {dv.File.ContentOffset}) of data file " +
                    $"'{data.File.FilePath}' has data sequence number {dv.DataSequenceNumber}, below the data file's {seq}.");
            ValidatePartitionMatch(dv, data);
            result.Add(dv);
            return result;
        }

        if (_positionByPartition.TryGetValue(key, out var position))
        {
            foreach (var d in position)
            {
                if (d.DataSequenceNumber >= seq)
                    result.Add(d);
            }
        }
        if (_positionByPath.TryGetValue(data.File.FilePath, out var byPath))
        {
            foreach (var d in byPath)
            {
                if (d.DataSequenceNumber < seq)
                    continue;
                ValidatePartitionMatch(d, data);
                result.Add(d);
            }
        }
        return result;
    }

    /// <summary>
    /// The one data file a position-delete file names: its <c>referenced_data_file</c>, or the value of its
    /// <c>file_path</c> column when the lower and upper bounds are equal, as Java's
    /// <c>ContentFileUtil.referencedDataFile</c> derives it.
    /// </summary>
    internal static string? ReferencedDataFile(DataFile file)
    {
        if (file.ReferencedDataFile is { } referenced)
            return referenced;
        if (file.LowerBounds is { } lower && lower.TryGetValue(DeleteFilePathFieldId, out var l)
            && file.UpperBounds is { } upper && upper.TryGetValue(DeleteFilePathFieldId, out var u)
            && l.AsSpan().SequenceEqual(u))
            return System.Text.Encoding.UTF8.GetString(l);
        return null;
    }

    private bool IsUnpartitioned(int specId) => Spec(specId).Fields.All(f => f.Transform is VoidTransform);

    private PartitionSpec Spec(int specId) => _specs(specId) ?? throw new InvalidDataException(
        $"A file names partition spec {specId}, which the table does not have.");

    /// <summary>
    /// The file's spec and its partition tuple in that spec's field order, named by the spec, with the types left
    /// out and an int widened to a long. Two manifests of one spec need not lay the tuple out alike: one with a
    /// transform this library cannot type is decoded in its writer's field order, under the writer's names, and
    /// with the writer's Avro type, so one writer's int can be another's long. Within one spec field the two can
    /// only be the same partition.
    /// </summary>
    private (int SpecId, PartitionData Partition) Key(TrackedFile file)
    {
        var tuple = file.File.Partition ?? PartitionData.Empty;
        var spec = Spec(file.SpecId);
        if (spec.Fields.Count == 0 && tuple.Values.Count == 0)
            return (file.SpecId, PartitionData.Empty);
        if (tuple.Values.Count != spec.Fields.Count)
            throw new InvalidDataException(
                $"File '{file.File.FilePath}' has partition {tuple}, which does not fit spec {file.SpecId}'s " +
                $"{spec.Fields.Count} field(s).");
        var values = new PartitionValue[spec.Fields.Count];
        for (int i = 0; i < values.Length; i++)
        {
            var field = spec.Fields[i];
            if (!tuple.TryGetValue(field.FieldId, out var value))
                throw new InvalidDataException(
                    $"File '{file.File.FilePath}' has partition {tuple}, which lacks spec {file.SpecId}'s field " +
                    $"'{field.Name}' ({field.FieldId}).");
            values[i] = new PartitionValue(field.FieldId, field.Name, IcebergType.Unknown, value is int n ? (long)n : value);
        }
        return (file.SpecId, new PartitionData(values));
    }

    private void ValidatePartitionMatch(TrackedFile delete, TrackedFile data)
    {
        if (delete.SpecId != data.SpecId)
            throw new InvalidDataException(
                $"Delete file '{delete.File.FilePath}' (spec {delete.SpecId}) applies to data file " +
                $"'{data.File.FilePath}' (spec {data.SpecId}): a file-scoped delete must share its data file's spec.");
        var a = Key(delete).Partition;
        var b = Key(data).Partition;
        if (!a.Equals(b))
            throw new InvalidDataException(
                $"Delete file '{delete.File.FilePath}' (partition {a}) applies to data file '{data.File.FilePath}' " +
                $"(partition {b}): a file-scoped delete must share its data file's partition.");
    }

    private static void Add<TKey>(Dictionary<TKey, List<TrackedFile>> map, TKey key, TrackedFile file)
        where TKey : notnull
    {
        if (!map.TryGetValue(key, out var list))
            map[key] = list = [];
        list.Add(file);
    }
}
