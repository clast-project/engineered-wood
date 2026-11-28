// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;
using EngineeredWood.Lance.Proto;
using EngineeredWood.Lance.Proto.Encodings.V20;
using EngineeredWood.Lance.Proto.V2;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using V20Buffer = EngineeredWood.Lance.Proto.Encodings.V20.Buffer;
using V20Flat = EngineeredWood.Lance.Proto.Encodings.V20.Flat;
using V20List = EngineeredWood.Lance.Proto.Encodings.V20.List;
using V20Nullable = EngineeredWood.Lance.Proto.Encodings.V20.Nullable;

namespace EngineeredWood.Lance;

/// <summary>
/// The Lance v2.0 write path (#1000). v2.0 predates the v2.1 structural
/// layouts: every schema field, struct and list parents included, gets its own
/// column, and each page carries one v2.0 <see cref="ArrayEncoding"/> tree.
///
/// <para>The layout mirrors what pylance 14.0.3 writes with
/// <c>version="2.0"</c> (measured field by field):</para>
/// <list type="bullet">
///   <item>Fixed-width leaves (integers, floats, dates, times, timestamps,
///   durations, decimals, fixed-size binary, bool): <c>Nullable</c> around a
///   <c>Flat</c> of the value width (bool is 1 bit), <c>NoNulls</c>,
///   <c>SomeNulls</c> with a 1-bit validity buffer first, or <c>AllNulls</c>
///   with no buffers.</item>
///   <item>String and binary: <c>Binary</c> with u64 end offsets (one per row,
///   no leading zero), the value bytes, and <c>null_adjustment</c> = total
///   bytes + 1; a null row's offset is the previous end plus the
///   adjustment.</item>
///   <item>Struct: a header column with one <c>SimpleStruct</c> page of the
///   struct's row count and no buffers, then the children's columns. v2.0 has
///   no struct validity, so a struct with nulls is refused, as pylance
///   refuses it.</item>
///   <item>List: an offsets column (<c>List</c> with u64 end offsets,
///   <c>null_offset_adjustment</c> = item count + 1 and <c>num_items</c>),
///   then the item column(s). A null row's offset is the previous end plus
///   the adjustment, and it holds no items.</item>
///   <item>Fixed-size list of fixed-width items: one column,
///   <c>Nullable(FixedSizeList(Nullable(Flat)))</c>, with the items of a null
///   row marked null.</item>
/// </list>
/// <para>Each buffer starts on a 64-byte boundary. The footer carries the
/// legacy (0, 3) version numbers, as lance writes for 2.0. Map columns (2.2
/// only), dictionary arrays, fixed-size lists of non-fixed-width items (which
/// pylance's own 2.0 encoder cannot write) and compression are refused.</para>
/// </summary>
public sealed partial class LanceFileWriter
{
    private const string ArrayEncodingTypeUrl = "/lance.encodings.ArrayEncoding";

    /// <summary>One page of a planned v2.0 column: its encoding, row count and buffers in buffer-index order.</summary>
    private sealed record V20Page(ArrayEncoding Encoding, long Length, byte[][] Buffers);

    /// <summary>A planned v2.0 column and the schema field it carries.</summary>
    private sealed record V20Column(Proto.Field Field, List<V20Page> Pages);

    private async Task WriteV20ColumnAsync(string name, IArrowArray array, CancellationToken cancellationToken)
    {
        if (name is null) throw new ArgumentNullException(nameof(name));
        if (array is null) throw new ArgumentNullException(nameof(array));
        ThrowIfFinalized();
        CheckV20RowCount(name, array.Length);

        // Plan every column before writing any byte, so an unsupported nested
        // child leaves the writer as it was.
        var planned = new List<V20Column>();
        PlanV20Field(name, parentId: -1, array, planned);

        await WriteV20ColumnsAsync(planned, cancellationToken).ConfigureAwait(false);
        _totalRows = array.Length;
    }

    private async Task WriteV20PagedColumnAsync(
        string name, IReadOnlyList<IArrowArray> pageArrays, CancellationToken cancellationToken)
    {
        if (name is null) throw new ArgumentNullException(nameof(name));
        ThrowIfFinalized();
        long totalRows = 0;
        foreach (var a in pageArrays) totalRows = checked(totalRows + a.Length);
        CheckV20RowCount(name, totalRows);

        V20Column? column = null;
        foreach (var array in pageArrays)
        {
            var (field, page) = PlanV20Leaf(name, parentId: -1, _fields.Count, array);
            column ??= new V20Column(field, new List<V20Page>());
            column.Pages.Add(page);
        }

        await WriteV20ColumnsAsync(new[] { column! }, cancellationToken).ConfigureAwait(false);
        _totalRows = totalRows;
    }

    /// <summary>A fixed-width column given as raw little-endian values (the typed <c>Write*ColumnAsync</c> overloads).</summary>
    private async Task WriteV20FlatColumnAsync(
        string name, string logicalType, int bytesPerValue, int numItems, byte[] valueBytes,
        CancellationToken cancellationToken)
    {
        if (name is null) throw new ArgumentNullException(nameof(name));
        ThrowIfFinalized();
        CheckV20RowCount(name, numItems);
        var field = V20Field(name, _fields.Count, -1, logicalType, Proto.Encoding.Plain);
        var page = new V20Page(NoNulls(FlatAt(bytesPerValue * 8, 0)), numItems, new[] { valueBytes });
        await WriteV20ColumnsAsync(
            new[] { new V20Column(field, new List<V20Page> { page }) }, cancellationToken).ConfigureAwait(false);
        _totalRows = numItems;
    }

    private void CheckV20RowCount(string name, long rows)
    {
        if (_totalRows >= 0 && _totalRows != rows)
            throw new ArgumentException(
                $"Column '{name}' has {rows} rows but earlier columns have {_totalRows}.", nameof(name));
    }

    private async Task WriteV20ColumnsAsync(IReadOnlyList<V20Column> columns, CancellationToken cancellationToken)
    {
        foreach (var column in columns)
        {
            var meta = new ColumnMetadata { Encoding = ValuesColumnEncoding() };
            long priority = 0;
            foreach (var planned in column.Pages)
            {
                var page = new ColumnMetadata.Types.Page
                {
                    Length = checked((ulong)planned.Length),
                    Encoding = WrapV20Encoding(planned.Encoding),
                    Priority = checked((ulong)priority),
                };
                foreach (byte[] buffer in planned.Buffers)
                {
                    await PadToAlignmentAsync(PageBufferAlignment, cancellationToken).ConfigureAwait(false);
                    page.BufferOffsets.Add(checked((ulong)_file.Position));
                    page.BufferSizes.Add(checked((ulong)buffer.Length));
                    await _file.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
                }
                meta.Pages.Add(page);
                priority += planned.Length;
            }
            _columns.Add(meta);
            _fields.Add(column.Field);
        }
    }

    /// <summary>
    /// Plans <paramref name="array"/>'s columns, appending them to <paramref name="planned"/>
    /// in schema order. Field ids continue from the fields already written.
    /// </summary>
    private void PlanV20Field(string name, int parentId, IArrowArray array, List<V20Column> planned)
    {
        int id = _fields.Count + planned.Count;
        switch (array)
        {
            case MapArray:
                throw new NotSupportedException(
                    $"Column '{name}' is a Map, which Lance 2.0 files cannot hold; Map columns need Lance 2.2.");

            case StructArray structArray:
            {
                if (structArray.NullCount > 0)
                    throw new NotSupportedException(
                        $"Struct column '{name}' has {structArray.NullCount} null value(s), but Lance 2.0 files do "
                        + "not encode struct validity; use Lance 2.1 or later.");
                // pylance leaves a struct field's (deprecated) encoding unset.
                var field = V20Field(name, id, parentId, "struct", Proto.Encoding.None);
                var page = new V20Page(new ArrayEncoding { Struct = new SimpleStruct() }, structArray.Length, System.Array.Empty<byte[]>());
                planned.Add(new V20Column(field, new List<V20Page> { page }));
                var structType = (StructType)structArray.Data.DataType;
                for (int i = 0; i < structType.Fields.Count; i++)
                    PlanV20Field(structType.Fields[i].Name, id, structArray.Fields[i], planned);
                return;
            }

            case ListArray list:
                PlanV20List(name, id, parentId, list, list.Length, i => list.ValueOffsets[i], list.Values,
                    ((Apache.Arrow.Types.ListType)list.Data.DataType).ValueField, "list", planned);
                return;

            case LargeListArray largeList:
                PlanV20List(name, id, parentId, largeList, largeList.Length, i => largeList.ValueOffsets[i],
                    largeList.Values, ((LargeListType)largeList.Data.DataType).ValueField, "large_list", planned);
                return;

            default:
            {
                var (field, page) = PlanV20Leaf(name, parentId, id, array);
                planned.Add(new V20Column(field, new List<V20Page> { page }));
                return;
            }
        }
    }

    private void PlanV20List(
        string name, int id, int parentId, IArrowArray list, int rows, Func<int, long> offsetAt,
        IArrowArray values, Apache.Arrow.Field valueField, string kind, List<V20Column> planned)
    {
        // A null row holds no items in Lance, so items under a null slot are dropped.
        long first = rows == 0 ? 0 : offsetAt(0);
        long last = rows == 0 ? 0 : offsetAt(rows);
        bool dropItems = false;
        long numItems = 0;
        for (int i = 0; i < rows; i++)
        {
            long length = offsetAt(i + 1) - offsetAt(i);
            if (list.IsValid(i)) numItems += length;
            else if (length != 0) dropItems = true;
        }

        IArrowArray items;
        if (!dropItems)
        {
            items = ArrowArrayFactory.Slice(values, checked((int)first), checked((int)(last - first)));
        }
        else
        {
            var indices = new int[checked((int)numItems)];
            int n = 0;
            for (int i = 0; i < rows; i++)
            {
                if (!list.IsValid(i)) continue;
                for (long j = offsetAt(i); j < offsetAt(i + 1); j++) indices[n++] = checked((int)j);
            }
            items = ArrowCompute.Take(values, indices);
        }

        ulong adjustment = checked((ulong)numItems + 1);
        var offsets = new byte[checked(rows * 8)];
        ulong end = 0;
        for (int i = 0; i < rows; i++)
        {
            ulong disk;
            if (list.IsValid(i))
            {
                end += checked((ulong)(offsetAt(i + 1) - offsetAt(i)));
                disk = end;
            }
            else
            {
                disk = end + adjustment;
            }
            BinaryPrimitives.WriteUInt64LittleEndian(offsets.AsSpan(i * 8, 8), disk);
        }

        // pylance names a list of structs "list.struct" (and "large_list.struct").
        string logical = valueField.DataType is StructType ? kind + ".struct" : kind;
        var field = V20Field(name, id, parentId, logical, Proto.Encoding.Plain);
        var encoding = new ArrayEncoding
        {
            List = new V20List
            {
                Offsets = NoNulls(FlatAt(64, 0)),
                NullOffsetAdjustment = adjustment,
                NumItems = checked((ulong)numItems),
            },
        };
        planned.Add(new V20Column(field, new List<V20Page> { new V20Page(encoding, rows, new[] { offsets }) }));
        PlanV20Field(valueField.Name, id, items, planned);
    }

    /// <summary>Plans a single-column field: a fixed-width or bool leaf, string/binary, or fixed-size list.</summary>
    private static (Proto.Field Field, V20Page Page) PlanV20Leaf(string name, int parentId, int id, IArrowArray array)
    {
        int rows = array.Length;
        switch (array)
        {
            case MapArray or StructArray or ListArray or LargeListArray:
                throw new NotSupportedException(
                    $"Column '{name}' ({array.Data.DataType}) cannot be written as pages of a single Lance column.");

            case DictionaryArray:
                throw new NotSupportedException(
                    $"Column '{name}' is dictionary-encoded, which the Lance 2.0 writer does not support.");

            case BinaryArray binary: // StringArray derives from BinaryArray
            {
                string logical = array is StringArray ? "string" : "binary";
                var field = V20Field(name, id, parentId, logical, Proto.Encoding.VarBinary);
                return (field, BinaryPage(array, rows, i => binary.ValueOffsets[i]));
            }

            case LargeBinaryArray largeBinary: // LargeStringArray derives from LargeBinaryArray
            {
                string logical = array is LargeStringArray ? "large_string" : "large_binary";
                var field = V20Field(name, id, parentId, logical, Proto.Encoding.VarBinary);
                return (field, BinaryPage(array, rows, i => largeBinary.ValueOffsets[i]));
            }

            case FixedSizeListArray fsl:
            {
                var fslType = (FixedSizeListType)fsl.Data.DataType;
                int dim = fslType.ListSize;
                IArrowType itemType = fslType.ValueDataType;
                if (LeafLogicalType(itemType) is not { } itemLeaf)
                    throw new NotSupportedException(
                        $"Fixed-size list column '{name}' has {itemType} items; the Lance 2.0 writer supports "
                        + "only fixed-width items.");
                var (itemLogical, itemBits) = itemLeaf;
                IArrowArray items = ArrowArrayFactory.Slice(fsl.Values, checked(fsl.Offset * dim), checked(rows * dim));

                // A null row's items are null too, as pylance writes them.
                int itemCount = checked(rows * dim);
                byte[]? itemValidity = null;
                if (fsl.NullCount > 0 || items.NullCount > 0)
                {
                    itemValidity = new byte[(itemCount + 7) / 8];
                    for (int i = 0; i < itemCount; i++)
                        if (fsl.IsValid(i / dim) && items.IsValid(i))
                            itemValidity[i >> 3] |= (byte)(1 << (i & 7));
                    if (CountSet(itemValidity, itemCount) == itemCount) itemValidity = null;
                }

                byte[]? rowValidity = fsl.NullCount > 0 ? ValidityBits(fsl) : null;
                var buffers = new List<byte[]>(3);
                if (rowValidity is not null) buffers.Add(rowValidity);
                ArrayEncoding itemEncoding;
                if (itemValidity is not null)
                {
                    uint validityIndex = (uint)buffers.Count;
                    buffers.Add(itemValidity);
                    itemEncoding = SomeNulls(FlatAt(1, validityIndex), FlatAt(itemBits, (uint)buffers.Count));
                }
                else
                {
                    itemEncoding = NoNulls(FlatAt(itemBits, (uint)buffers.Count));
                }
                buffers.Add(FixedWidthValues(items, itemBits));

                var fslEncoding = new ArrayEncoding
                {
                    FixedSizeList = new FixedSizeList { Dimension = checked((uint)dim), Items = itemEncoding },
                };
                ArrayEncoding encoding = rowValidity is not null
                    ? SomeNulls(FlatAt(1, 0), fslEncoding)
                    : NoNulls(fslEncoding);
                var field = V20Field(name, id, parentId, $"fixed_size_list:{itemLogical}:{dim}", Proto.Encoding.Plain);
                return (field, new V20Page(encoding, rows, buffers.ToArray()));
            }

            default:
            {
                if (LeafLogicalType(array.Data.DataType) is not { } leaf)
                    throw new NotSupportedException(
                        $"LanceFileWriter doesn't yet support Arrow array type '{array.GetType().Name}' "
                        + "in Lance 2.0 files.");
                var (logical, bits) = leaf;
                var field = V20Field(name, id, parentId, logical, Proto.Encoding.Plain);
                V20Page page;
                if (array.NullCount == rows)
                    page = new V20Page(
                        new ArrayEncoding { Nullable = new V20Nullable { AllNulls = new V20Nullable.Types.AllNull() } },
                        rows, System.Array.Empty<byte[]>());
                else if (array.NullCount > 0)
                    page = new V20Page(
                        SomeNulls(FlatAt(1, 0), FlatAt(bits, 1)), rows,
                        new[] { ValidityBits(array), FixedWidthValues(array, bits) });
                else
                    page = new V20Page(NoNulls(FlatAt(bits, 0)), rows, new[] { FixedWidthValues(array, bits) });
                return (field, page);
            }
        }
    }

    /// <summary>A <c>Binary</c> page: u64 end offsets (a null row adds the adjustment) and the valid rows' bytes.</summary>
    private static V20Page BinaryPage(IArrowArray array, int rows, Func<int, long> offsetAt)
    {
        var data = array.Data.Buffers[2].Span;
        long total = 0;
        for (int i = 0; i < rows; i++)
            if (array.IsValid(i)) total += offsetAt(i + 1) - offsetAt(i);

        var bytes = new byte[checked((int)total)];
        var offsets = new byte[checked(rows * 8)];
        ulong adjustment = checked((ulong)total + 1);
        int end = 0;
        for (int i = 0; i < rows; i++)
        {
            ulong disk;
            if (array.IsValid(i))
            {
                int start = checked((int)offsetAt(i));
                int length = checked((int)(offsetAt(i + 1) - offsetAt(i)));
                data.Slice(start, length).CopyTo(bytes.AsSpan(end));
                end += length;
                disk = (ulong)end;
            }
            else
            {
                disk = (ulong)end + adjustment;
            }
            BinaryPrimitives.WriteUInt64LittleEndian(offsets.AsSpan(i * 8, 8), disk);
        }
        GC.KeepAlive(array);   // roots the source buffer across the copy; doc/arrow-span-lifetime.md

        var encoding = new ArrayEncoding
        {
            Binary = new Binary
            {
                Indices = NoNulls(FlatAt(64, 0)),
                Bytes = FlatAt(8, 1),
                NullAdjustment = adjustment,
            },
        };
        return new V20Page(encoding, rows, new[] { offsets, bytes });
    }

    /// <summary>The logical type string and bit width of a fixed-width or bool leaf, or null for any other type.</summary>
    private static (string Logical, int Bits)? LeafLogicalType(IArrowType type) => type switch
    {
        BooleanType => ("bool", 1),
        Int8Type => ("int8", 8),
        UInt8Type => ("uint8", 8),
        Int16Type => ("int16", 16),
        UInt16Type => ("uint16", 16),
        Int32Type => ("int32", 32),
        UInt32Type => ("uint32", 32),
        Int64Type => ("int64", 64),
        UInt64Type => ("uint64", 64),
        FloatType => ("float", 32),
        DoubleType => ("double", 64),
        Date32Type => ("date32:day", 32),
        Date64Type => ("date64:ms", 64),
        Time32Type t => ($"time:{TimeUnitToString(t.Unit)}", 32),
        Time64Type t => ($"time:{TimeUnitToString(t.Unit)}", 64),
        TimestampType t => (TimestampLogicalType(t), 64),
        DurationType t => ($"duration:{TimeUnitToString(t.Unit)}", 64),
        // Decimal128/256 derive from FixedSizeBinaryType: match them first.
        Decimal128Type t => ($"decimal:128:{t.Precision}:{t.Scale}", 128),
        Decimal256Type t => ($"decimal:256:{t.Precision}:{t.Scale}", 256),
        FixedSizeBinaryType t => ($"fixed_size_binary:{t.ByteWidth}", checked(t.ByteWidth * 8)),
        _ => null,
    };

    /// <summary>The array's values as packed little-endian bytes (bits for bool), honouring its offset.</summary>
    private static byte[] FixedWidthValues(IArrowArray array, int bits)
    {
        var source = array.Data.Buffers[1].Span;
        byte[] result = bits == 1
            ? CopyBits(source, array.Offset, array.Length)
            : source.Slice(checked(array.Offset * (bits / 8)), checked(array.Length * (bits / 8))).ToArray();
        GC.KeepAlive(array);   // roots the source buffer across the copy; doc/arrow-span-lifetime.md
        return result;
    }

    /// <summary>The array's validity bits, starting at bit 0, honouring its offset.</summary>
    private static byte[] ValidityBits(IArrowArray array)
    {
        var source = array.Data.Buffers[0].Span;
        byte[] result;
        if (source.IsEmpty)
        {
            result = new byte[(array.Length + 7) / 8];
            for (int i = 0; i < array.Length; i++)
                if (array.IsValid(i)) result[i >> 3] |= (byte)(1 << (i & 7));
        }
        else
        {
            result = CopyBits(source, array.Offset, array.Length);
        }
        GC.KeepAlive(array);   // roots the source buffer across the copy; doc/arrow-span-lifetime.md
        return result;
    }

    private static byte[] CopyBits(ReadOnlySpan<byte> source, int bitOffset, int length)
    {
        var result = new byte[(length + 7) / 8];
        if ((bitOffset & 7) == 0)
        {
            source.Slice(bitOffset >> 3, result.Length).CopyTo(result);
            int tail = length & 7;
            if (tail != 0) result[result.Length - 1] &= (byte)((1 << tail) - 1);
            return result;
        }
        for (int i = 0; i < length; i++)
        {
            int bit = bitOffset + i;
            if ((source[bit >> 3] & (1 << (bit & 7))) != 0)
                result[i >> 3] |= (byte)(1 << (i & 7));
        }
        return result;
    }

    private static int CountSet(byte[] bits, int length)
    {
        int count = 0;
        for (int i = 0; i < length; i++)
            if ((bits[i >> 3] & (1 << (i & 7))) != 0) count++;
        return count;
    }

    private static Proto.Field V20Field(string name, int id, int parentId, string logicalType, Proto.Encoding encoding) =>
        new()
        {
            Name = name,
            Id = id,
            ParentId = parentId,
            LogicalType = logicalType,
            Nullable = true,
            Encoding = encoding,
        };

    private static ArrayEncoding FlatAt(int bitsPerValue, uint bufferIndex) => new()
    {
        Flat = new V20Flat
        {
            BitsPerValue = checked((ulong)bitsPerValue),
            Buffer = new V20Buffer { BufferIndex = bufferIndex, BufferType = V20Buffer.Types.BufferType.Page },
        },
    };

    private static ArrayEncoding NoNulls(ArrayEncoding values) => new()
    {
        Nullable = new V20Nullable { NoNulls = new V20Nullable.Types.NoNull { Values = values } },
    };

    private static ArrayEncoding SomeNulls(ArrayEncoding validity, ArrayEncoding values) => new()
    {
        Nullable = new V20Nullable
        {
            SomeNulls = new V20Nullable.Types.SomeNull { Validity = validity, Values = values },
        },
    };

    private static Proto.V2.Encoding WrapV20Encoding(ArrayEncoding encoding)
    {
        var any = new Any { TypeUrl = ArrayEncodingTypeUrl, Value = encoding.ToByteString() };
        return new Proto.V2.Encoding { Direct = new DirectEncoding { Encoding = any.ToByteString() } };
    }
}
