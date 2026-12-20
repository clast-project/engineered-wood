// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.Parquet;

namespace EngineeredWood.Iceberg.Data;

/// <summary>Applies a data file's equality-delete files: the rows whose equality fields match a delete row.</summary>
/// <remarks>
/// <para>As Iceberg Java 1.12 applies them (<c>DeleteFilter.applyEqDeletes</c>, <c>BaseDeleteLoader.readEqDeletes</c>):
/// the delete files are grouped by their set of <c>equality_ids</c>, each group's rows are read as those fields, and a
/// data row is deleted when its values of one group's fields equal one of that group's delete rows. Values are
/// compared as Java's <c>StructLikeSet</c> compares them: a null equals a null, a float or double NaN equals any NaN,
/// and <c>-0.0</c> does not equal <c>0.0</c>.</para>
/// <para>A delete file's columns are matched to the fields by field id and read at the fields' types (a column written
/// before its type was promoted reads at the promoted type); a field the delete file does not hold reads as its
/// <c>initial-default</c> or null. Java consults no name mapping for a delete file, and assigns positional ids to one
/// written without ids, which the spec does not; such a file is refused here.</para>
/// <para>Equality fields must be top-level primitive fields; a field nested in a struct, and geometry, geography,
/// variant and unknown fields, are refused.</para>
/// <para>A group's rows are an <see cref="EqualityDeleteSet"/>: typed for a group of one field, probed straight off the
/// column's buffers (#1057 part 3).</para>
/// </remarks>
internal sealed class EqualityDeletes
{
    private static readonly ParquetReadOptions ReadOptions = new() { DecimalOutput = DecimalOutputKind.Decimal128 };

    private readonly List<(int[] FieldIds, EqualityDeleteSet Rows)> _groups;

    private EqualityDeletes(IReadOnlyList<NestedField> fields, List<(int[] FieldIds, EqualityDeleteSet Rows)> groups)
    {
        Fields = fields;
        _groups = groups;
    }

    /// <summary>The fields the delete rows are matched on, in all groups together, each once.</summary>
    public IReadOnlyList<NestedField> Fields { get; }

    /// <summary>How many groups of delete files there are: one per distinct set of <c>equality_ids</c>.</summary>
    public int GroupCount => _groups.Count;

    /// <summary>The fields group <paramref name="group"/> matches rows on, by ascending field id.</summary>
    public IReadOnlyList<NestedField> GroupFields(int group) =>
        _groups[group].FieldIds.Select(id => Fields.First(f => f.Id == id)).ToList();

    /// <summary>Group <paramref name="group"/>'s set of delete rows, for tests to see which are shared.</summary>
    internal EqualityDeleteSet GroupRows(int group) => _groups[group].Rows;

    /// <summary>
    /// For each of the <paramref name="length"/> rows of <paramref name="columns"/>, the values of group
    /// <paramref name="group"/>'s fields in <see cref="GroupFields"/>' order: true when no delete row of the group
    /// matches the row, false when one does. Never null. Safe to call concurrently.
    /// </summary>
    public BooleanArray Keeps(int group, IReadOnlyList<IArrowArray> columns, int length)
    {
        var bits = AllSet(length);
        _groups[group].Rows.ClearDeleted(columns, length, bits);
        return new BooleanArray(new ArrowBuffer(bits), ArrowBuffer.Empty, length, 0, 0);
    }

    /// <summary>
    /// Reads <paramref name="deleteFiles"/>, the equality-delete files of <paramref name="dataFile"/>, or returns null when
    /// there are none or they hold no rows.
    /// </summary>
    /// <param name="deleteFiles">The equality-delete files.</param>
    /// <param name="dataFile">The data file's location, for messages.</param>
    /// <param name="findField">
    /// The top-level field with an id, at the type the rows are read as, or null when there is none. It throws
    /// <see cref="NotSupportedException"/> for a field nested in a struct.
    /// </param>
    /// <param name="resolver">Resolves the delete files' locations.</param>
    /// <param name="cache">
    /// Where the rows of delete files already read are kept, to be shared with other data files' reads; null to read
    /// every file. A group's rows read from one file are that file's entry; from several, an entry of their own made from
    /// theirs, so a probe looks in one set either way.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="typed">
    /// Whether a group of one field gets a typed set (#1057 part 3); false keeps every group's rows as byte keys, for the
    /// tests to compare the two.
    /// </param>
    /// <exception cref="NotSupportedException">
    /// A delete file is not Parquet, Avro or ORC, or lacks field ids, or a field is not supported.
    /// </exception>
    /// <exception cref="UnsupportedTableFeatureException">A delete file is encrypted.</exception>
    /// <exception cref="InvalidDataException">A delete file is not a valid equality-delete file.</exception>
    public static async ValueTask<EqualityDeletes?> ReadAsync(
        IReadOnlyList<DataFile> deleteFiles,
        string dataFile,
        Func<int, NestedField?> findField,
        StorageResolver resolver,
        EqualityDeleteCache? cache,
        CancellationToken cancellationToken,
        bool typed = true)
    {
        var fields = new Dictionary<int, NestedField>();
        var groups = new Dictionary<string, (int[] FieldIds, NestedField[] Fields, List<DataFile> Files)>();
        foreach (var deleteFile in deleteFiles)
        {
            // Checked for every data file, before any cache is consulted: an entry kept for a file's location must not
            // stand in for an entry that would be refused.
            string what = $"Equality-delete file {deleteFile.FilePath} (for {dataFile})";
            if (deleteFile.EqualityIds is not { Count: > 0 } equalityIds)
                throw new InvalidDataException($"{what} has no equality_ids.");
            int[] ids = equalityIds.Distinct().OrderBy(id => id).ToArray();
            var groupFields = new NestedField[ids.Length];
            for (int i = 0; i < ids.Length; i++)
            {
                if (!fields.TryGetValue(ids[i], out var field))
                    fields[ids[i]] = field = Field(ids[i], findField, what);
                groupFields[i] = field;
            }
            if (deleteFile.KeyMetadata is not null)
                throw new UnsupportedTableFeatureException(
                    $"{what} is encrypted (it has key metadata); table encryption is not supported.");
            if (deleteFile.FileFormat is not (FileFormat.Parquet or FileFormat.Avro or FileFormat.Orc))
                throw new NotSupportedException(
                    $"{what} is {deleteFile.FileFormat}; only Parquet, Avro and ORC equality-delete files are read.");

            string groupKey = string.Join(",", ids);
            if (!groups.TryGetValue(groupKey, out var group))
                groups[groupKey] = group = (ids, groupFields, new List<DataFile>());
            group.Files.Add(deleteFile);
        }

        var nonEmpty = new List<(int[] FieldIds, EqualityDeleteSet Rows)>();
        foreach (var group in groups.Values)
        {
            var rows = await GroupRowsAsync(group.Fields, group.Files, dataFile, resolver, cache, typed, cancellationToken)
                .ConfigureAwait(false);
            if (rows.Count > 0)
                nonEmpty.Add((group.FieldIds, rows));
        }
        if (nonEmpty.Count == 0)
            return null;
        var used = new HashSet<int>(nonEmpty.SelectMany(g => g.FieldIds));
        return new EqualityDeletes(fields.Values.Where(f => used.Contains(f.Id)).ToList(), nonEmpty);
    }

    /// <summary>The rows of one group's delete files, read through <paramref name="cache"/> when there is one.</summary>
    private static async Task<EqualityDeleteSet> GroupRowsAsync(
        NestedField[] fields, List<DataFile> files, string dataFile, StorageResolver resolver, EqualityDeleteCache? cache,
        bool typed, CancellationToken cancellationToken)
    {
        if (cache is null)
        {
            var rows = EqualityDeleteSet.Create(fields, typed);
            foreach (var file in files)
                await ReadAsync(file, fields, dataFile, resolver, rows, cancellationToken).ConfigureAwait(false);
            rows.Seal();
            return rows;
        }

        // Rows are read at the fields' types, defaults and requiredness (a file lacking a required field with no default
        // is refused): the same file read for another schema's fields, an int field promoted to long say, is another
        // entry. The data file does not matter: its rows are promoted to the fields' types before they are probed.
        string signature = string.Join(
            ";", fields.Select(f => $"{f.Id}:{f.Type}:{(f.IsRequired ? "required" : "optional")}:{f.InitialDefault?.GetRawText()}"));
        if (!typed)
            signature += ";bytes";
        var locations = files.Select(f => f.FilePath).Distinct(StringComparer.Ordinal).OrderBy(l => l, StringComparer.Ordinal).ToList();
        if (locations.Count == 1)
            return await FileRowsAsync(files[0]).ConfigureAwait(false);

        // Several files: their union, kept as an entry of its own, so a probe looks in one set.
        return await cache.GetOrLoadAsync(
            "group\n" + signature + "\n" + string.Join("\n", locations),
            async ct =>
            {
                var union = EqualityDeleteSet.Create(fields, typed);
                foreach (string location in locations)
                    union.UnionWith(await FileRowsAsync(files.First(f => f.FilePath == location)).ConfigureAwait(false));
                union.Seal();
                return (union, union.EstimatedBytes);
            },
            cancellationToken).ConfigureAwait(false);

        Task<EqualityDeleteSet> FileRowsAsync(DataFile file) =>
            cache.GetOrLoadAsync(
                "file\n" + signature + "\n" + file.FilePath,
                async ct =>
                {
                    var rows = EqualityDeleteSet.Create(fields, typed);
                    await ReadAsync(file, fields, dataFile, resolver, rows, ct).ConfigureAwait(false);
                    rows.Seal();
                    return (rows, rows.EstimatedBytes);
                },
                cancellationToken);
    }

    /// <summary>
    /// The indices of the rows of <paramref name="batch"/> no delete row matches. <paramref name="columnOf"/> gives the
    /// column of the batch that holds a field, by id.
    /// </summary>
    public int[] Kept(RecordBatch batch, Func<int, int> columnOf)
    {
        int length = batch.Length;
        var bits = AllSet(length);
        foreach (var (fieldIds, rows) in _groups)
            rows.ClearDeleted(fieldIds.Select(id => batch.Column(columnOf(id))).ToArray(), length, bits);
        int count = BitUtility.CountBits(bits, 0, length);
        var kept = new int[count];
        for (int row = 0, next = 0; next < count; row++)
        {
            if (BitUtility.GetBit(bits, row))
                kept[next++] = row;
        }
        return kept;
    }

    /// <summary>A bitmap of <paramref name="length"/> rows, every one set.</summary>
    private static byte[] AllSet(int length)
    {
        var bits = new byte[(length + 7) / 8];
        bits.AsSpan().Fill(0xFF);
        if (length % 8 != 0)
            bits[bits.Length - 1] = (byte)((1 << (length % 8)) - 1);
        return bits;
    }

    private static NotSupportedException WithoutIds(string what) =>
        new($"{what} was written without field ids; its columns cannot be matched to the equality fields.");

    private static NestedField Field(int id, Func<int, NestedField?> findField, string what)
    {
        var field = findField(id) ?? throw new InvalidDataException(
            $"{what} names equality field id {id}, which the table's schema does not have.");
        if (field.Type is not PrimitiveType || field.Type is GeometryType or GeographyType or VariantType or UnknownType)
            throw new NotSupportedException(
                $"{what} names equality field '{field.Name}' (id {id}) of type {field.Type}; deleting by a value of " +
                "that type is not supported.");
        return field;
    }

    /// <summary>Adds the rows of <paramref name="deleteFile"/>, as <paramref name="fields"/>, to <paramref name="rows"/>.</summary>
    private static async ValueTask ReadAsync(
        DataFile deleteFile, NestedField[] fields, string dataFile, StorageResolver resolver, EqualityDeleteSet rows,
        CancellationToken cancellationToken)
    {
        // The file may be shared by many data files' reads: a message names the one that read it.
        string what = $"Equality-delete file {deleteFile.FilePath} (read for {dataFile})";
        var resolved = resolver.Resolve(deleteFile.FilePath);
        var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);

        void Add(RecordBatch batch)
        {
            using (batch)
                rows.Add(Enumerable.Range(0, fields.Length).Select(batch.Column).ToArray(), batch.Length);
        }

        if (deleteFile.FileFormat != FileFormat.Parquet)
        {
            // Avro and ORC: decoded, conformed to the file's Iceberg types, then projected (and promoted) as Parquet is.
            var rowFile = await RowDataFiles.OpenAsync(file, deleteFile.FileFormat, deleteFile.FilePath, cancellationToken)
                .ConfigureAwait(false);
            await using (rowFile.ConfigureAwait(false))
            {
                var rowSchema = DataFileSchema.Of(rowFile.Schema);
                if (!rowSchema.HasIds)
                    throw WithoutIds(what);
                var rowProjection = new FileProjection(fields, new Dictionary<int, PartitionValue>(), rowSchema, mapping: null);
                if (rowProjection.ReadColumns.Count == 0)
                {
                    // As below: one row of the fields' defaults stands for every row, if there is one.
                    await foreach (var batch in rowFile.ReadAsync([], cancellationToken).ConfigureAwait(false))
                    {
                        int length = batch.Length;
                        batch.Dispose();
                        if (length > 0)
                        {
                            Add(rowProjection.Project(new RecordBatch(new Apache.Arrow.Schema([], metadata: null), [], 1)));
                            break;
                        }
                    }
                    return;
                }
                await foreach (var batch in rowFile.ReadAsync(rowProjection.ReadColumns, cancellationToken).ConfigureAwait(false))
                    Add(rowProjection.Project(rowFile.Conform(batch)));
            }
            return;
        }

        using var reader = new ParquetFileReader(file, ownsFile: true, ReadOptions);
        var fileSchema = await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
        if (!fileSchema.Root.Children.Any(c => c.FieldId is not null))
            throw WithoutIds(what);
        var projection = new FileProjection(fields, new Dictionary<int, PartitionValue>(), fileSchema, mapping: null);

        if (projection.ReadColumns.Count == 0)
        {
            // The file holds none of the fields: every row is the fields' defaults, so one row stands for them all.
            var metadata = await reader.ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
            if (metadata.RowGroups.Any(g => g.NumRows > 0))
                Add(projection.Project(new RecordBatch(new Apache.Arrow.Schema([], metadata: null), [], 1)));
            return;
        }

        await foreach (var batch in reader.ReadAllAsync(
                           ColumnSelection.ByNames(projection.ReadColumns), cancellationToken).ConfigureAwait(false))
            Add(projection.Project(batch));
    }
}
