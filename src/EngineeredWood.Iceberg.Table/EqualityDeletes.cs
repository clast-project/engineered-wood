// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using Apache.Arrow;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using EngineeredWood.Parquet;
using A = Apache.Arrow.Types;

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
/// </remarks>
internal sealed class EqualityDeletes
{
    private static readonly ParquetReadOptions ReadOptions = new() { DecimalOutput = DecimalOutputKind.Decimal128 };

    private readonly List<(int[] FieldIds, HashSet<Key> Rows)> _groups;

    private EqualityDeletes(IReadOnlyList<NestedField> fields, List<(int[] FieldIds, HashSet<Key> Rows)> groups)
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

    /// <summary>
    /// For each of the <paramref name="length"/> rows of <paramref name="columns"/>, the values of group
    /// <paramref name="group"/>'s fields in <see cref="GroupFields"/>' order: true when no delete row of the group
    /// matches the row, false when one does. Never null. Safe to call concurrently.
    /// </summary>
    public BooleanArray Keeps(int group, IReadOnlyList<IArrowArray> columns, int length)
    {
        var rows = _groups[group].Rows;
        var bits = new byte[(length + 7) / 8];
        var probe = new KeyWriter();
        for (int row = 0; row < length; row++)
        {
            probe.Reset();
            // By index: a foreach over the list would allocate an enumerator for every row.
            for (int i = 0; i < columns.Count; i++)
                probe.Append(columns[i], row);
            if (!rows.Contains(probe.View))
                BitUtility.SetBit(bits, row);
        }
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
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <exception cref="NotSupportedException">A delete file is not Parquet or lacks field ids, or a field is not supported.</exception>
    /// <exception cref="UnsupportedTableFeatureException">A delete file is encrypted.</exception>
    /// <exception cref="InvalidDataException">A delete file is not a valid equality-delete file.</exception>
    public static async ValueTask<EqualityDeletes?> ReadAsync(
        IReadOnlyList<DataFile> deleteFiles,
        string dataFile,
        Func<int, NestedField?> findField,
        StorageResolver resolver,
        CancellationToken cancellationToken)
    {
        var fields = new Dictionary<int, NestedField>();
        var groups = new Dictionary<string, (int[] FieldIds, HashSet<Key> Rows)>();
        foreach (var deleteFile in deleteFiles)
        {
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

            string groupKey = string.Join(",", ids);
            if (!groups.TryGetValue(groupKey, out var group))
                groups[groupKey] = group = (ids, new HashSet<Key>());
            await ReadAsync(deleteFile, what, groupFields, resolver, group.Rows, cancellationToken).ConfigureAwait(false);
        }

        var nonEmpty = groups.Values.Where(g => g.Rows.Count > 0).ToList();
        if (nonEmpty.Count == 0)
            return null;
        var used = new HashSet<int>(nonEmpty.SelectMany(g => g.FieldIds));
        return new EqualityDeletes(fields.Values.Where(f => used.Contains(f.Id)).ToList(), nonEmpty);
    }

    /// <summary>
    /// The indices of the rows of <paramref name="batch"/> no delete row matches. <paramref name="columnOf"/> gives the
    /// column of the batch that holds a field, by id.
    /// </summary>
    public int[] Kept(RecordBatch batch, Func<int, int> columnOf)
    {
        var groups = _groups.Select(g => (Columns: g.FieldIds.Select(id => batch.Column(columnOf(id))).ToArray(), g.Rows))
            .ToList();
        var kept = new List<int>(batch.Length);
        var probe = new KeyWriter();
        for (int row = 0; row < batch.Length; row++)
        {
            bool deleted = false;
            foreach (var (columns, rows) in groups)
            {
                probe.Reset();
                foreach (var column in columns)
                    probe.Append(column, row);
                if (rows.Contains(probe.View))
                {
                    deleted = true;
                    break;
                }
            }
            if (!deleted)
                kept.Add(row);
        }
        return kept.ToArray();
    }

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

    private static async ValueTask ReadAsync(
        DataFile deleteFile, string what, NestedField[] fields, StorageResolver resolver, HashSet<Key> rows,
        CancellationToken cancellationToken)
    {
        if (deleteFile.KeyMetadata is not null)
            throw new UnsupportedTableFeatureException(
                $"{what} is encrypted (it has key metadata); table encryption is not supported.");
        if (deleteFile.FileFormat != FileFormat.Parquet)
            throw new NotSupportedException(
                $"{what} is {deleteFile.FileFormat}; only Parquet equality-delete files are read.");

        var resolved = resolver.Resolve(deleteFile.FilePath);
        var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
        using var reader = new ParquetFileReader(file, ownsFile: true, ReadOptions);
        var fileSchema = await reader.GetSchemaAsync(cancellationToken).ConfigureAwait(false);
        if (!fileSchema.Root.Children.Any(c => c.FieldId is not null))
            throw new NotSupportedException(
                $"{what} was written without field ids; its columns cannot be matched to the equality fields.");
        var projection = new FileProjection(fields, new Dictionary<int, PartitionValue>(), fileSchema, mapping: null);

        var writer = new KeyWriter();
        void Add(RecordBatch batch)
        {
            using (batch)
            {
                for (int row = 0; row < batch.Length; row++)
                {
                    writer.Reset();
                    for (int i = 0; i < fields.Length; i++)
                        writer.Append(batch.Column(i), row);
                    rows.Add(writer.ToKey());
                }
            }
        }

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

    /// <summary>A row's values of a group's fields, encoded so that equal values (as Java compares them) are equal bytes.</summary>
    private readonly struct Key : IEquatable<Key>
    {
        private readonly byte[] _bytes;
        private readonly int _length;
        private readonly int _hash;

        public Key(byte[] bytes, int length)
        {
            _bytes = bytes;
            _length = length;
            unchecked
            {
                int hash = (int)2166136261;
                for (int i = 0; i < length; i++)
                    hash = (hash ^ bytes[i]) * 16777619;
                _hash = hash;
            }
        }

        public bool Equals(Key other) =>
            _hash == other._hash && _bytes.AsSpan(0, _length).SequenceEqual(other._bytes.AsSpan(0, other._length));

        public override bool Equals(object? obj) => obj is Key other && Equals(other);

        public override int GetHashCode() => _hash;
    }

    private sealed class KeyWriter
    {
        private byte[] _buffer = new byte[64];
        private int _length;

        /// <summary>The key written so far, over the writer's buffer: valid until the next write.</summary>
        public Key View => new(_buffer, _length);

        public Key ToKey() => new(_buffer.AsSpan(0, _length).ToArray(), _length);

        public void Reset() => _length = 0;

        public void Append(IArrowArray array, int row)
        {
            if (array.IsNull(row))
            {
                Write(0);
                return;
            }
            Write(1);
            switch (array)
            {
                case BooleanArray booleans:
                    Write(booleans.GetValue(row) == true ? (byte)1 : (byte)0);
                    break;
                case FloatArray floats:
                    // Widening to double is exact, so a float's key is its double's.
                    WriteDouble(floats.GetValue(row)!.Value);
                    break;
                case DoubleArray doubles:
                    WriteDouble(doubles.GetValue(row)!.Value);
                    break;
                case BinaryArray binary: // string too
                {
                    var bytes = binary.GetBytes(row);
                    BinaryPrimitives.WriteInt32LittleEndian(Reserve(4), bytes.Length);
                    bytes.CopyTo(Reserve(bytes.Length));
                    break;
                }
                case Apache.Arrow.Arrays.FixedSizeBinaryArray fixedBytes: // decimal, uuid, fixed
                {
                    var bytes = fixedBytes.GetBytes(row);
                    bytes.CopyTo(Reserve(bytes.Length));
                    break;
                }
                case { Data.DataType: A.FixedWidthType { BitWidth: var bits } } when bits % 8 == 0:
                {
                    // int, long, date, time, timestamp: the value's bytes.
                    int width = bits / 8;
                    var data = array.Data;
                    data.Buffers[1].Span.Slice((data.Offset + row) * width, width).CopyTo(Reserve(width));
                    break;
                }
                default:
                    throw new NotSupportedException(
                        $"Equality deletes cannot compare values of Arrow type {array.Data.DataType.Name}.");
            }
        }

        private void Write(byte value) => Reserve(1)[0] = value;

        // Java's Double.compareTo: every NaN equals every NaN, and -0.0 is not 0.0, as their bits differ.
        private void WriteDouble(double value) =>
            BinaryPrimitives.WriteInt64LittleEndian(
                Reserve(8), BitConverter.DoubleToInt64Bits(double.IsNaN(value) ? double.NaN : value));

        private Span<byte> Reserve(int count)
        {
            if (_length + count > _buffer.Length)
                System.Array.Resize(ref _buffer, Math.Max(_buffer.Length * 2, _length + count));
            var span = _buffer.AsSpan(_length, count);
            _length += count;
            return span;
        }
    }
}
