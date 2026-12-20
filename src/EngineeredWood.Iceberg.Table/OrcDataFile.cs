// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using EngineeredWood.IO;
using EngineeredWood.Orc;
using A = Apache.Arrow.Types;
using Kind = EngineeredWood.Orc.Proto.Type.Types.Kind;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// An ORC data file as Iceberg Java writes one (<c>ORCSchemaUtil</c>): each type carries its field id in the
/// <c>iceberg.id</c> attribute, and attributes say which Iceberg type an ORC type stands for where ORC has none of its
/// own.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>A <c>timestamp</c> or <c>timestamp with local time zone</c> reads in microseconds, or in nanoseconds when
/// <c>iceberg.timestamp-unit</c> is <c>NANOS</c>; the ORC reader decodes nanoseconds, so microseconds are floored.</item>
/// <item>A <c>bigint</c> whose <c>iceberg.long-type</c> is <c>TIME</c> reads as a time in microseconds.</item>
/// <item>A <c>binary</c> whose <c>iceberg.binary-type</c> is <c>UUID</c> reads as 16 fixed bytes, and one whose type is
/// <c>FIXED</c> as <c>iceberg.length</c> fixed bytes; a value of another length is an error.</item>
/// </list>
/// <para>Whether a timestamp is adjusted to UTC is the table's to say, as Iceberg Java's ORC reader lets it.</para>
/// </remarks>
internal sealed class OrcDataFile : IRowDataFile
{
    /// <summary>Rows per batch.</summary>
    internal const int BatchSize = 8192;

    private const string IdAttribute = "iceberg.id";
    private const string LongTypeAttribute = "iceberg.long-type";
    private const string BinaryTypeAttribute = "iceberg.binary-type";
    private const string LengthAttribute = "iceberg.length";
    private const string TimestampUnitAttribute = "iceberg.timestamp-unit";

    private readonly OrcReader _reader;
    private readonly string _path;
    private readonly IReadOnlyList<OrcSchema> _columns;

    private OrcDataFile(OrcReader reader, string path)
    {
        _reader = reader;
        _path = path;
        if (reader.Schema.Kind != Kind.Struct)
            throw new InvalidDataException($"ORC data file '{path}' does not hold a struct of columns.");
        _columns = reader.Schema.Children;
        Schema = new Apache.Arrow.Schema(
            _columns.Select(c => Field(c.Name ?? $"col_{c.ColumnId}", c, path)).ToList(), metadata: null);
    }

    public Apache.Arrow.Schema Schema { get; }

    /// <summary>Opens the ORC data file <paramref name="file"/>, which the result takes over.</summary>
    public static async Task<OrcDataFile> OpenAsync(IRandomAccessFile file, string path, CancellationToken cancellationToken)
    {
        OrcReader reader;
        try
        {
            reader = await OrcReader.OpenAsync(file, ownsReader: true, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            file.Dispose();
            throw;
        }
        try
        {
            return new OrcDataFile(reader, path);
        }
        catch
        {
            await reader.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public async IAsyncEnumerable<RecordBatch> ReadAsync(
        IReadOnlyList<string> columns, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (columns.Count == 0)
        {
            // Nothing to decode: the footer says how many rows each stripe holds.
            var empty = new Apache.Arrow.Schema([], metadata: null);
            for (int stripe = 0; stripe < _reader.NumberOfStripes; stripe++)
            {
                for (long left = (long)_reader.GetStripe(stripe).NumberOfRows; left > 0; left -= BatchSize)
                    yield return new RecordBatch(empty, [], (int)Math.Min(left, BatchSize));
            }
            yield break;
        }

        // The ORC reader finds a column by its name ignoring case: two names that differ only in case cannot be told
        // apart there.
        foreach (var name in columns)
        {
            if (_columns.Count(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase)) > 1)
                throw new NotSupportedException(
                    $"ORC data file '{_path}' has several columns named '{name}' but for case; it cannot be read.");
        }

        var nodes = columns.Select(n => _columns.First(c => c.Name == n)).ToList();
        var schema = new Apache.Arrow.Schema(columns.Select(n => Schema.FieldsList[Schema.GetFieldIndex(n)]).ToList(), metadata: null);
        var rows = _reader.CreateRowReader(new OrcReaderOptions { Columns = [.. columns], BatchSize = BatchSize });
        // The row reader gives the columns in the file's order.
        var order = rows.ArrowSchema.FieldsList.Select(f => columns.ToList().IndexOf(f.Name)).ToArray();
        await foreach (var batch in rows.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            var converted = new IArrowArray[columns.Count];
            try
            {
                for (int i = 0; i < order.Length; i++)
                {
                    int at = order[i];
                    converted[at] = ArrowArrayFactory.BuildArray(
                        Convert(batch.Column(i).Data, nodes[at], schema.FieldsList[at].DataType, _path + "." + columns[at]));
                }
            }
            catch
            {
                batch.Dispose();
                foreach (var done in converted)
                    done?.Dispose();
                throw;
            }
            yield return new RecordBatch(schema, converted, batch.Length);
        }
    }

    public ValueTask DisposeAsync() => _reader.DisposeAsync();

    private static Field Field(string name, OrcSchema node, string path) =>
        RowDataFiles.WithId(new Field(name, Type(node, path + "." + name), nullable: true), Id(node, path + "." + name));

    /// <summary>The Arrow type a column of <paramref name="node"/> reads as.</summary>
    private static A.IArrowType Type(OrcSchema node, string path)
    {
        switch (node.Kind)
        {
            case Kind.Struct:
                return new A.StructType(node.Children.Select(c => Field(c.Name ?? $"col_{c.ColumnId}", c, path)).ToList());
            case Kind.List:
                return new A.ListType(Field("element", node.Children[0], path));
            case Kind.Map:
            {
                var key = node.Children[0];
                return new A.MapType(
                    RowDataFiles.WithId(new Field("key", Type(key, path + ".key"), nullable: false), Id(key, path + ".key")),
                    Field("value", node.Children[1], path));
            }
            case Kind.Timestamp or Kind.TimestampInstant:
            {
                var unit = Attribute(node, TimestampUnitAttribute) == "NANOS" ? A.TimeUnit.Nanosecond : A.TimeUnit.Microsecond;
                return new A.TimestampType(unit, node.Kind == Kind.TimestampInstant ? "UTC" : null);
            }
            case Kind.Long when Attribute(node, LongTypeAttribute) == "TIME":
                return new A.Time64Type(A.TimeUnit.Microsecond);
            case Kind.Binary when Attribute(node, BinaryTypeAttribute) == "UUID":
                return new A.FixedSizeBinaryType(16);
            case Kind.Binary when Attribute(node, BinaryTypeAttribute) == "FIXED":
                return Attribute(node, LengthAttribute) is { } text
                    && int.TryParse(text, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int length)
                    && length > 0
                    ? new A.FixedSizeBinaryType(length)
                    : throw new InvalidDataException(
                        $"Column '{path}' is a fixed binary in an ORC data file, but its {LengthAttribute} attribute is not a length.");
            default:
                return node.ToArrowType();
        }
    }

    private static string? Attribute(OrcSchema node, string name) =>
        node.Attributes.TryGetValue(name, out var value) ? value : null;

    private static int? Id(OrcSchema node, string path)
    {
        if (Attribute(node, IdAttribute) is not { } text)
            return null;
        return int.TryParse(text, System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out int id)
            ? id
            : throw new InvalidDataException($"Column '{path}' of an ORC data file has {IdAttribute} '{text}', which is not an id.");
    }

    /// <summary>
    /// A column the ORC reader decoded, as <paramref name="type"/> (<see cref="Type"/>'s for <paramref name="node"/>). Takes
    /// over <paramref name="data"/>'s buffers: those it converts are disposed, the others move to the result.
    /// </summary>
    private static ArrayData Convert(ArrayData data, OrcSchema node, A.IArrowType type, string path)
    {
        switch (type)
        {
            case A.StructType st:
            {
                var children = new ArrayData[st.Fields.Count];
                for (int i = 0; i < children.Length; i++)
                    children[i] = Convert(data.Children[i], node.Children[i], st.Fields[i].DataType, path + "." + st.Fields[i].Name);
                return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers, children);
            }
            case A.MapType mt:
            {
                var entries = data.Children[0];
                var key = Convert(entries.Children[0], node.Children[0], mt.KeyField.DataType, path + ".key");
                var value = Convert(entries.Children[1], node.Children[1], mt.ValueField.DataType, path + ".value");
                var converted = new ArrayData(
                    mt.KeyValueType, entries.Length, entries.NullCount, entries.Offset, entries.Buffers, [key, value]);
                return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers, [converted]);
            }
            // After the map: Arrow's MapType is a ListType.
            case A.ListType lt:
                return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers,
                    [Convert(data.Children[0], node.Children[0], lt.ValueDataType, path + ".element")]);
            case A.TimestampType { Unit: A.TimeUnit.Microsecond } when data.DataType is A.TimestampType { Unit: A.TimeUnit.Nanosecond }:
                return Micros(type, data);
            case A.FixedSizeBinaryType fixedType when data.DataType is A.BinaryType:
                return Fixed(fixedType, data, path);
            default:
                return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers, data.Children, data.Dictionary);
        }
    }

    /// <summary>Nanoseconds from the epoch as microseconds, floored.</summary>
    private static ArrayData Micros(A.IArrowType type, ArrayData data)
    {
        int end = data.Offset + data.Length;
        var nanos = MemoryMarshal.Cast<byte, long>(data.Buffers[1].Span);
        var bytes = new byte[checked(end * sizeof(long))];
        var micros = MemoryMarshal.Cast<byte, long>(bytes.AsSpan());
        for (int i = 0; i < end; i++)
        {
            long value = nanos[i];
            long quotient = value / 1000;
            micros[i] = value % 1000 < 0 ? quotient - 1 : quotient;
        }
        data.Buffers[1].Dispose();
        return new ArrayData(type, data.Length, data.NullCount, data.Offset, [data.Buffers[0], new ArrowBuffer(bytes)], [], null);
    }

    /// <summary>Variable-length binary values as fixed-length ones; a non-null value of another length is an error.</summary>
    private static ArrayData Fixed(A.FixedSizeBinaryType type, ArrayData data, string path)
    {
        int width = type.ByteWidth;
        int end = data.Offset + data.Length;
        var offsets = MemoryMarshal.Cast<byte, int>(data.Buffers[1].Span);
        var values = data.Buffers[2].Span;
        var validity = data.Buffers[0];
        var bytes = new byte[checked(end * width)];
        for (int i = data.Offset; i < end; i++)
        {
            if (!validity.IsEmpty && !BitUtility.GetBit(validity.Span, i))
                continue;
            int start = offsets[i], length = offsets[i + 1] - start;
            if (length != width)
                throw new InvalidDataException(
                    $"Column '{path}' holds {width}-byte values, but an ORC data file holds one of {length} bytes.");
            values.Slice(start, width).CopyTo(bytes.AsSpan(i * width));
        }
        data.Buffers[1].Dispose();
        data.Buffers[2].Dispose();
        return new ArrayData(type, data.Length, data.NullCount, data.Offset, [validity, new ArrowBuffer(bytes)], [], null);
    }
}
