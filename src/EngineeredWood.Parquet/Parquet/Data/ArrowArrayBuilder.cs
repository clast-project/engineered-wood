// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using EngineeredWood.Arrow;

namespace EngineeredWood.Parquet.Data;

/// <summary>
/// Builds Apache Arrow arrays from decoded Parquet column data, inserting nulls
/// based on definition levels. Uses native memory buffers to avoid managed heap copies.
/// </summary>
internal static class ArrowArrayBuilder
{
    /// <summary>
    /// Builds a dense flat array for repeated columns. Elements where defLevel &lt; maxDefLevel
    /// are null; all others are present. Used by the list/map assembler to get the inner element array.
    /// </summary>
    public static IArrowArray BuildDense(ColumnBuildState state, Field field, int numValues)
    {
        // For repeated columns, the leaf field type may be wrapped in ListType/MapType.
        // We need the element type for building the flat array.
        var arrowType = field.DataType;
        MaybeConvertInt96(state, arrowType);

        // The number of non-null values is state.ValueCount.
        // If there are no def levels (required leaf), all values are present — build directly.
        if (!state.IsNullable)
        {
            return BuildNonNullableDense(state, arrowType, numValues);
        }

        // Nullable: build array of numValues length, inserting nulls for elements
        // where defLevel < maxDefLevel
        return arrowType switch
        {
            BooleanType => BuildDenseBooleanArray(state, numValues),
            Int8Type => Narrow(state, arrowType, static (s, t, n) => BuildDenseNarrowIntArray<sbyte>(s, t, n), numValues),
            UInt8Type => Narrow(state, arrowType, static (s, t, n) => BuildDenseNarrowIntArray<byte>(s, t, n), numValues),
            Int16Type => Narrow(state, arrowType, static (s, t, n) => BuildDenseNarrowIntArray<short>(s, t, n), numValues),
            UInt16Type => Narrow(state, arrowType, static (s, t, n) => BuildDenseNarrowIntArray<ushort>(s, t, n), numValues),
            Int32Type or Date32Type or Time32Type => BuildDenseFixedArray<int>(state, arrowType, numValues),
            UInt32Type => BuildDenseFixedArray<uint>(state, arrowType, numValues),
            Int64Type or TimestampType or Time64Type => BuildDenseFixedArray<long>(state, arrowType, numValues),
            UInt64Type => BuildDenseFixedArray<ulong>(state, arrowType, numValues),
#if NET6_0_OR_GREATER
            HalfFloatType => BuildDenseFixedArray<Half>(state, arrowType, numValues),
#endif
            FloatType => BuildDenseFixedArray<float>(state, arrowType, numValues),
            DoubleType => BuildDenseFixedArray<double>(state, arrowType, numValues),
            StringType => BuildDenseVarBinaryArray(state, arrowType, numValues),
            BinaryType => BuildDenseVarBinaryArray(state, arrowType, numValues),
            StringViewType => BuildDenseStringViewArray(state, arrowType, numValues),
            BinaryViewType => BuildDenseStringViewArray(state, arrowType, numValues),
            LargeStringType => BuildDenseLargeVarBinaryArray(state, arrowType, numValues),
            LargeBinaryType => BuildDenseLargeVarBinaryArray(state, arrowType, numValues),
            Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type
                => BuildDecimalArray(state, arrowType, numValues, dense: true),
            // Any ExtensionType whose storage is FixedSizeBinary (e.g. GuidType
            // wrapping FixedSizeBinaryType(16)): build the storage array with the
            // existing FLBA path, then wrap it via the extension's CreateArray.
            ExtensionType ext when ext.StorageType is FixedSizeBinaryType fsbStorage
                => ext.CreateArray(BuildDenseFixedSizeBinaryArray(state, numValues, fsbStorage)),
            FixedSizeBinaryType fsb => BuildDenseFixedSizeBinaryArray(state, numValues, fsb),
            NullType => BuildNullArray(numValues),
            _ => throw new NotSupportedException(
                $"Arrow type '{arrowType.Name}' is not supported for dense array building."),
        };
    }

    private static IArrowArray BuildNonNullableDense(ColumnBuildState state, IArrowType arrowType, int numValues)
    {
        // Int8/UInt8/Int16/UInt16 decode as INT32 and must be narrowed: handing the 4-byte buffer to a 1- or 2-byte
        // array read [1, -2, 3] back as [1, 0, 0, 0] (#1084 review; reached through the fixed-list fast path).
        switch (arrowType)
        {
            case Int8Type:
                return Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<sbyte>(s, t, n), numValues);
            case UInt8Type:
                return Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<byte>(s, t, n), numValues);
            case Int16Type:
                return Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<short>(s, t, n), numValues);
            case UInt16Type:
                return Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<ushort>(s, t, n), numValues);
        }

        // Non-nullable: all numValues values are present, buffer is already dense
        if (arrowType is BooleanType)
        {
            var valueBuffer = state.BuildValueBuffer();
            var arrayData = new ArrayData(BooleanType.Default, numValues, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, valueBuffer });
            return new BooleanArray(arrayData);
        }

        if (arrowType is StringType or BinaryType)
        {
            var offsetsBuffer = state.BuildOffsetsBuffer();
            var dataBuffer = state.BuildDataBuffer();
            var arrayData = new ArrayData(arrowType, numValues, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, offsetsBuffer, dataBuffer });
            return ArrowArrayFactory.BuildArray(arrayData);
        }

        if (arrowType is LargeStringType or LargeBinaryType)
        {
            var offsetsBuffer = state.BuildLargeOffsetsBuffer();
            var dataBuffer = state.BuildDataBuffer();
            var arrayData = new ArrayData(arrowType, numValues, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, offsetsBuffer, dataBuffer });
            return ArrowArrayFactory.BuildArray(arrayData);
        }

        {
            var valueBuffer = state.BuildValueBuffer();
            var arrayData = new ArrayData(arrowType, numValues, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, valueBuffer });
            return ArrowArrayFactory.BuildArray(arrayData);
        }
    }

    private static IArrowArray BuildDenseFixedArray<T>(ColumnBuildState state, IArrowType arrowType, int numValues)
        where T : unmanaged
    {
        var defLevels = state.DefLevelSpan;
        int nullCount = numValues - state.ValueCount;
        int nonNullCount = state.ValueCount;

        int bitmapBytes = (numValues + 7) / 8;
        using var bitmapBuf = new NativeBuffer<byte>(bitmapBytes);
        var bitmap = bitmapBuf.ByteSpan;

        // In-place reverse scatter: reuse the dense buffer, the values moving up to their rows.
        BuildBitmapFromDefLevels(defLevels, bitmap, numValues, (byte)state.MaxDefLevel);
        PresentValues.Scatter(state.GetWritableValueSpan<T>(), bitmap, numValues, nonNullCount);

        var valueArrow = state.BuildValueBuffer();
        var bitmapArrow = bitmapBuf.Build();

        var data = new ArrayData(arrowType, numValues, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildDenseNarrowIntArray<TNarrow>(ColumnBuildState state, IArrowType arrowType, int numValues)
        where TNarrow : unmanaged
    {
        var sourceValues = state.GetValueSpan<int>();
        var defLevels = state.DefLevelSpan;
        int nullCount = numValues - state.ValueCount;

        using var scatteredBuf = new NativeBuffer<TNarrow>(numValues, zeroFill: false);
        using var bitmapBuf = new NativeBuffer<byte>((numValues + 7) / 8);

        var scattered = scatteredBuf.Span;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < numValues; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                scattered[i] = CastNarrow<TNarrow>(sourceValues[valueIdx++]);
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
            }
        }

        var valueArrow = scatteredBuf.Build();
        var bitmapArrow = bitmapBuf.Build();
        state.DisposeValueBuffer();

        var data = new ArrayData(arrowType, numValues, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildDenseBooleanArray(ColumnBuildState state, int numValues)
    {
        var defLevels = state.DefLevelSpan;
        var denseBits = state.ValueByteSpan;
        int nullCount = numValues - state.ValueCount;

        using var scatteredBuf = new NativeBuffer<byte>((numValues + 7) / 8);
        using var bitmapBuf = new NativeBuffer<byte>((numValues + 7) / 8);

        var scattered = scatteredBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < numValues; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                bool val = ((denseBits[valueIdx >> 3] >> (valueIdx & 7)) & 1) == 1;
                if (val)
                    scattered[i >> 3] |= (byte)(1 << (i & 7));
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
        }

        var valueArrow = scatteredBuf.Build();
        var bitmapArrow = bitmapBuf.Build();
        state.DisposeValueBuffer();

        var data = new ArrayData(BooleanType.Default, numValues, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return new BooleanArray(data);
    }

    private static IArrowArray BuildDenseVarBinaryArray(ColumnBuildState state, IArrowType arrowType, int numValues)
    {
        var defLevels = state.DefLevelSpan;
        var denseOffsets = state.GetOffsetsSpan();
        int nonNullCount = state.ValueCount;
        int nullCount = numValues - nonNullCount;

        using var scatteredOffsets = new NativeBuffer<int>(numValues + 1, zeroFill: false);
        using var bitmapBuf = new NativeBuffer<byte>((numValues + 7) / 8);

        var offsets = scatteredOffsets.Span;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < numValues; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                offsets[i] = denseOffsets[valueIdx];
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
            else
            {
                offsets[i] = valueIdx < denseOffsets.Length ? denseOffsets[valueIdx] : (nonNullCount > 0 ? denseOffsets[nonNullCount] : 0);
            }
        }
        offsets[numValues] = nonNullCount > 0 ? denseOffsets[nonNullCount] : 0;

        var offsetsArrow = scatteredOffsets.Build();
        var bitmapArrow = bitmapBuf.Build();
        var dataArrow = state.BuildDataBuffer();
        state.DisposeOffsetsBuffer();

        var data = new ArrayData(arrowType, numValues, nullCount, offset: 0,
            new[] { bitmapArrow, offsetsArrow, dataArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildDenseFixedSizeBinaryArray(
        ColumnBuildState state, int numValues, FixedSizeBinaryType fixedType)
    {
        int byteWidth = fixedType.ByteWidth;
        var defLevels = state.DefLevelSpan;
        var denseBytes = state.ValueByteSpan;
        int nullCount = numValues - state.ValueCount;

        using var scatteredBuf = new NativeBuffer<byte>(numValues * byteWidth, zeroFill: false);
        using var bitmapBuf = new NativeBuffer<byte>((numValues + 7) / 8);

        var scattered = scatteredBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < numValues; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                denseBytes.Slice(valueIdx * byteWidth, byteWidth)
                    .CopyTo(scattered.Slice(i * byteWidth, byteWidth));
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
        }

        var valueArrow = scatteredBuf.Build();
        var bitmapArrow = bitmapBuf.Build();
        state.DisposeValueBuffer();

        var data = new ArrayData(fixedType, numValues, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return new FixedSizeBinaryArray(data);
    }

    /// <summary>
    /// Creates an Arrow <see cref="IArrowArray"/> from accumulated column data.
    /// </summary>
    public static IArrowArray Build(ColumnBuildState state, Field field, int rowCount)
    {
        var arrowType = field.DataType;
        MaybeConvertInt96(state, arrowType);

        return arrowType switch
        {
            BooleanType => BuildBooleanArray(state, rowCount),
            Int8Type => Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<sbyte>(s, t, n), rowCount),
            UInt8Type => Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<byte>(s, t, n), rowCount),
            Int16Type => Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<short>(s, t, n), rowCount),
            UInt16Type => Narrow(state, arrowType, static (s, t, n) => BuildNarrowIntArray<ushort>(s, t, n), rowCount),
            Int32Type or Date32Type or Time32Type => BuildFixedArray<int>(state, arrowType, rowCount),
            UInt32Type => BuildFixedArray<uint>(state, arrowType, rowCount),
            Int64Type or TimestampType or Time64Type => BuildFixedArray<long>(state, arrowType, rowCount),
            UInt64Type => BuildFixedArray<ulong>(state, arrowType, rowCount),
#if NET6_0_OR_GREATER
            HalfFloatType => BuildFixedArray<Half>(state, arrowType, rowCount),
#endif
            FloatType => BuildFixedArray<float>(state, arrowType, rowCount),
            DoubleType => BuildFixedArray<double>(state, arrowType, rowCount),
            StringType => BuildStringArray(state, rowCount),
            BinaryType => BuildBinaryArray(state, rowCount),
            StringViewType => BuildStringViewArray(state, rowCount),
            BinaryViewType => BuildBinaryViewArray(state, rowCount),
            LargeStringType => BuildLargeStringArray(state, rowCount),
            LargeBinaryType => BuildLargeBinaryArray(state, rowCount),
            Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type
                => BuildDecimalArray(state, arrowType, rowCount, dense: false),
            ExtensionType ext when ext.StorageType is FixedSizeBinaryType fsbStorage
                => ext.CreateArray(BuildFixedSizeBinaryArray(state, rowCount, fsbStorage)),
            FixedSizeBinaryType fsb => BuildFixedSizeBinaryArray(state, rowCount, fsb),
            NullType => BuildNullArray(rowCount),
            _ => throw new NotSupportedException(
                $"Arrow type '{arrowType.Name}' is not supported for array building."),
        };
    }

    /// <summary>
    /// Narrows an accumulated 12-byte timestamp carrier to 64-bit values when the column's Arrow type
    /// asks for one. A no-op for every other physical type, and for either carrier left as raw bytes.
    /// </summary>
    /// <remarks>
    /// Both carriers are written into the value buffer as 12 opaque bytes by the decoders, so the
    /// conversion happens once here rather than in each of the plain/dictionary/page paths that fill it.
    /// A column is INT96 or an extended-precision FIXED_LEN_BYTE_ARRAY(12), never both.
    /// </remarks>
    private static void MaybeConvertInt96(ColumnBuildState state, IArrowType arrowType)
    {
        if (arrowType is not TimestampType ts)
            return;

        if (state.PhysicalType == PhysicalType.Int96)
            state.ConvertInt96ToTimestamp(ts.Unit);
        else if (state.ExtendedTimestampUnit is { } declared)
            state.ConvertExtendedTimestamp(declared, ts.Unit);
    }

    private static IArrowArray BuildNullArray(int length)
    {
        return new NullArray(length);
    }

    /// <summary>
    /// Builds a validity bitmap from byte definition levels using SIMD where available.
    /// Bit i is set if defLevels[i] == maxDefLevel.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void BuildBitmapFromDefLevels(
        ReadOnlySpan<byte> defLevels, Span<byte> bitmap, int count, byte maxDefLevel)
    {
        BitmapHelper.BuildFromEquality(defLevels, bitmap, count, maxDefLevel);
    }

    private static IArrowArray BuildFixedArray<T>(ColumnBuildState state, IArrowType arrowType, int rowCount)
        where T : unmanaged
    {
        if (!state.IsNullable)
        {
            // Non-nullable: the value buffer is already dense and complete
            var valueBuffer = state.BuildValueBuffer();
            var arrayData = new ArrayData(arrowType, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, valueBuffer });
            return ArrowArrayFactory.BuildArray(arrayData);
        }

        int nonNullCount = state.ValueCount;
        int nullCount = rowCount - nonNullCount;
        var defLevels = state.DefLevelSpan;

        int bitmapBytes = (rowCount + 7) / 8;
        using var bitmapBuf = new NativeBuffer<byte>(bitmapBytes);
        var bitmap = bitmapBuf.ByteSpan;

        // Build bitmap using SIMD, then scatter values using the bitmap
        BuildBitmapFromDefLevels(defLevels, bitmap, rowCount, (byte)state.MaxDefLevel);
        PresentValues.Scatter(state.GetWritableValueSpan<T>(), bitmap, rowCount, nonNullCount);

        var valueArrow = state.BuildValueBuffer();
        var bitmapArrow = bitmapBuf.Build();

        var data = new ArrayData(arrowType, rowCount, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    /// <summary>
    /// Builds arrays for types narrower than their Parquet physical type (Int8/UInt8/Int16/UInt16
    /// are stored as Int32 in Parquet).
    /// </summary>
    private static IArrowArray BuildNarrowIntArray<TNarrow>(ColumnBuildState state, IArrowType arrowType, int rowCount)
        where TNarrow : unmanaged
    {
        var sourceValues = state.GetValueSpan<int>();
        int nonNullCount = state.ValueCount;

        if (!state.IsNullable)
        {
            using var narrowBuf = new NativeBuffer<TNarrow>(rowCount, zeroFill: false);
            var dest = narrowBuf.Span;
            for (int i = 0; i < nonNullCount; i++)
                dest[i] = CastNarrow<TNarrow>(sourceValues[i]);

            var valueBuffer = narrowBuf.Build();
            state.DisposeValueBuffer();
            var arrayData = new ArrayData(arrowType, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, valueBuffer });
            return ArrowArrayFactory.BuildArray(arrayData);
        }

        // Nullable narrow
        int nullCount = rowCount - nonNullCount;
        var defLevels = state.DefLevelSpan;

        using var scatteredBuf = new NativeBuffer<TNarrow>(rowCount, zeroFill: false);
        using var bitmapBuf = new NativeBuffer<byte>((rowCount + 7) / 8);

        var scattered = scatteredBuf.Span;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < rowCount; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                scattered[i] = CastNarrow<TNarrow>(sourceValues[valueIdx++]);
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
            }
        }

        var valueArrow = scatteredBuf.Build();
        var bitmapArrow = bitmapBuf.Build();
        state.DisposeValueBuffer();

        var data = new ArrayData(arrowType, rowCount, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    /// <summary>
    /// Builds an Int8/UInt8/Int16/UInt16 column, refusing an INT32 value outside the narrow type's range as the
    /// malformed data it is (#1080): the per-value cast is checked, and its OverflowException named nothing. Caught
    /// once per column, so the loop stays as it was.
    /// </summary>
    private static IArrowArray Narrow(
        ColumnBuildState state, IArrowType arrowType, Func<ColumnBuildState, IArrowType, int, IArrowArray> build,
        int count)
    {
        try
        {
            return build(state, arrowType, count);
        }
        catch (OverflowException e)
        {
            string column = state.ColumnPath is { } path ? $"Column '{path}'" : "A column";
            throw new ParquetFormatException(
                $"{column} is declared {arrowType.Name}, but holds a value outside its range. The file is malformed: "
                + "an INT(8) or INT(16) annotated INT32 column's values must fit the annotated width.", e);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static TNarrow CastNarrow<TNarrow>(int value) where TNarrow : unmanaged
    {
        if (typeof(TNarrow) == typeof(sbyte)) return (TNarrow)(object)checked((sbyte)value);
        if (typeof(TNarrow) == typeof(byte)) return (TNarrow)(object)checked((byte)value);
        if (typeof(TNarrow) == typeof(short)) return (TNarrow)(object)checked((short)value);
        if (typeof(TNarrow) == typeof(ushort)) return (TNarrow)(object)checked((ushort)value);
        throw new NotSupportedException($"CastNarrow does not support {typeof(TNarrow).Name}");
    }

    private static IArrowArray BuildBooleanArray(ColumnBuildState state, int rowCount)
    {
        // Boolean values are already bit-packed in the value buffer
        if (!state.IsNullable)
        {
            var valueBuffer = state.BuildValueBuffer();
            var arrayData = new ArrayData(BooleanType.Default, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, valueBuffer });
            return new BooleanArray(arrayData);
        }

        // Nullable: scatter bits and build bitmap
        int nonNullCount = state.ValueCount;
        int nullCount = rowCount - nonNullCount;
        var defLevels = state.DefLevelSpan;
        var denseBits = state.ValueByteSpan;

        // Both buffers need zeroing: bits are set via |=
        using var scatteredBuf = new NativeBuffer<byte>((rowCount + 7) / 8);
        using var bitmapBuf = new NativeBuffer<byte>((rowCount + 7) / 8);

        var scattered = scatteredBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < rowCount; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                // Read bit from dense packed buffer
                bool val = ((denseBits[valueIdx >> 3] >> (valueIdx & 7)) & 1) == 1;
                if (val)
                    scattered[i >> 3] |= (byte)(1 << (i & 7));
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
        }

        var valueArrow = scatteredBuf.Build();
        var bitmapArrow = bitmapBuf.Build();
        state.DisposeValueBuffer();

        var data = new ArrayData(BooleanType.Default, rowCount, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return new BooleanArray(data);
    }

    private static IArrowArray BuildStringArray(ColumnBuildState state, int rowCount)
    {
        if (!state.IsNullable)
        {
            var offsetsBuffer = state.BuildOffsetsBuffer();
            var dataBuffer = state.BuildDataBuffer();
            var arrayData = new ArrayData(Apache.Arrow.Types.StringType.Default, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, offsetsBuffer, dataBuffer });
            return new StringArray(arrayData);
        }

        // Nullable: scatter offsets with null gaps, build bitmap
        return BuildNullableVarBinaryArray(state, Apache.Arrow.Types.StringType.Default, rowCount);
    }

    private static IArrowArray BuildBinaryArray(ColumnBuildState state, int rowCount)
    {
        if (!state.IsNullable)
        {
            var offsetsBuffer = state.BuildOffsetsBuffer();
            var dataBuffer = state.BuildDataBuffer();
            var arrayData = new ArrayData(BinaryType.Default, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, offsetsBuffer, dataBuffer });
            return new BinaryArray(arrayData);
        }

        return BuildNullableVarBinaryArray(state, BinaryType.Default, rowCount);
    }

    private static IArrowArray BuildNullableVarBinaryArray(ColumnBuildState state, IArrowType arrowType, int rowCount)
    {
        int nonNullCount = state.ValueCount;
        int nullCount = rowCount - nonNullCount;
        var defLevels = state.DefLevelSpan;
        var denseOffsets = state.GetOffsetsSpan();
        var denseData = state.GetDataSpan();

        using var scatteredOffsets = new NativeBuffer<int>(rowCount + 1, zeroFill: false);
        int bitmapBytes = (rowCount + 7) / 8;
        using var bitmapBuf = new NativeBuffer<byte>(bitmapBytes);

        var offsets = scatteredOffsets.Span;
        var bitmap = bitmapBuf.ByteSpan;

        BuildBitmapFromDefLevels(defLevels, bitmap, rowCount, (byte)state.MaxDefLevel);

        int valueIdx = 0;
        for (int i = 0; i < rowCount; i++)
        {
            if ((bitmap[i >> 3] & (1 << (i & 7))) != 0)
            {
                offsets[i] = denseOffsets[valueIdx++];
            }
            else
            {
                offsets[i] = valueIdx < denseOffsets.Length ? denseOffsets[valueIdx] : (nonNullCount > 0 ? denseOffsets[nonNullCount] : 0);
            }
        }
        offsets[rowCount] = nonNullCount > 0 ? denseOffsets[nonNullCount] : 0;

        var offsetsArrow = scatteredOffsets.Build();
        var bitmapArrow = bitmapBuf.Build();
        var dataArrow = state.BuildDataBuffer();
        state.DisposeOffsetsBuffer();

        var data = new ArrayData(arrowType, rowCount, nullCount, offset: 0,
            new[] { bitmapArrow, offsetsArrow, dataArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildStringViewArray(ColumnBuildState state, int rowCount) =>
        BuildVarViewArray(state, StringViewType.Default, rowCount);

    private static IArrowArray BuildBinaryViewArray(ColumnBuildState state, int rowCount) =>
        BuildVarViewArray(state, BinaryViewType.Default, rowCount);

    private static IArrowArray BuildVarViewArray(ColumnBuildState state, IArrowType arrowType, int rowCount)
    {
        int nonNullCount = state.ValueCount;

        if (!state.IsNullable)
        {
            var viewsArrow = state.BuildViewsBuffer();
            var dataArrow = state.BuildDataBuffer();
            var arrayData = new ArrayData(arrowType, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, viewsArrow, dataArrow });
            return ArrowArrayFactory.BuildArray(arrayData);
        }

        int nullCount = rowCount - nonNullCount;
        var defLevels = state.DefLevelSpan;
        var denseViews = state.GetDenseViewsSpan();

        // Scatter dense views → sparse views; null rows get 16 zero bytes (valid null view)
        using var sparseViews = new NativeBuffer<byte>(
            rowCount * ColumnBuildState.ViewEntrySize, zeroFill: true);
        using var bitmapBuf = new NativeBuffer<byte>((rowCount + 7) / 8);

        var outViews = sparseViews.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < rowCount; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                denseViews.Slice(valueIdx * ColumnBuildState.ViewEntrySize, ColumnBuildState.ViewEntrySize)
                    .CopyTo(outViews.Slice(i * ColumnBuildState.ViewEntrySize));
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
            // null row: 16 zero bytes already there from zeroFill
        }

        var viewsArrowBuf = sparseViews.Build();
        var bitmapArrow = bitmapBuf.Build();
        var dataArrowBuf = state.BuildDataBuffer();

        var data = new ArrayData(arrowType, rowCount, nullCount, offset: 0,
            new[] { bitmapArrow, viewsArrowBuf, dataArrowBuf });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildDenseStringViewArray(
        ColumnBuildState state, IArrowType arrowType, int numValues)
    {
        // Dense view arrays (repeated columns): all numValues entries present, no nulls/scatter
        int nonNullCount = state.ValueCount;

        if (!state.IsNullable)
        {
            var viewsArrow = state.BuildViewsBuffer();
            var dataArrow = state.BuildDataBuffer();
            var arrayData = new ArrayData(arrowType, numValues, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, viewsArrow, dataArrow });
            return ArrowArrayFactory.BuildArray(arrayData);
        }

        // Nullable dense: same scatter logic
        int nullCount = numValues - nonNullCount;
        var defLevels = state.DefLevelSpan;
        var denseViews = state.GetDenseViewsSpan();

        using var sparseViews = new NativeBuffer<byte>(
            numValues * ColumnBuildState.ViewEntrySize, zeroFill: true);
        using var bitmapBuf = new NativeBuffer<byte>((numValues + 7) / 8);

        var outViews = sparseViews.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < numValues; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                denseViews.Slice(valueIdx * ColumnBuildState.ViewEntrySize, ColumnBuildState.ViewEntrySize)
                    .CopyTo(outViews.Slice(i * ColumnBuildState.ViewEntrySize));
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
        }

        var viewsArrowBuf = sparseViews.Build();
        var bitmapArrow = bitmapBuf.Build();
        var dataArrowBuf = state.BuildDataBuffer();

        var data = new ArrayData(arrowType, numValues, nullCount, offset: 0,
            new[] { bitmapArrow, viewsArrowBuf, dataArrowBuf });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildLargeStringArray(ColumnBuildState state, int rowCount) =>
        BuildLargeVarBinaryArray(state, LargeStringType.Default, rowCount);

    private static IArrowArray BuildLargeBinaryArray(ColumnBuildState state, int rowCount) =>
        BuildLargeVarBinaryArray(state, LargeBinaryType.Default, rowCount);

    private static IArrowArray BuildLargeVarBinaryArray(ColumnBuildState state, IArrowType arrowType, int rowCount)
    {
        if (!state.IsNullable)
        {
            var offsetsBuffer = state.BuildLargeOffsetsBuffer();
            var dataBuffer = state.BuildDataBuffer();
            var arrayData = new ArrayData(arrowType, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, offsetsBuffer, dataBuffer });
            return ArrowArrayFactory.BuildArray(arrayData);
        }

        return BuildNullableLargeVarBinaryArray(state, arrowType, rowCount);
    }

    private static IArrowArray BuildNullableLargeVarBinaryArray(
        ColumnBuildState state, IArrowType arrowType, int rowCount)
    {
        int nonNullCount = state.ValueCount;
        int nullCount = rowCount - nonNullCount;
        var defLevels = state.DefLevelSpan;
        var denseOffsets = state.GetLargeOffsetsSpan();
        var denseData = state.GetDataSpan();

        using var scatteredOffsets = new NativeBuffer<long>(rowCount + 1, zeroFill: false);
        using var bitmapBuf = new NativeBuffer<byte>((rowCount + 7) / 8);

        var offsets = scatteredOffsets.Span;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < rowCount; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                offsets[i] = denseOffsets[valueIdx];
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
            else
            {
                offsets[i] = valueIdx < denseOffsets.Length ? denseOffsets[valueIdx] : (nonNullCount > 0 ? denseOffsets[nonNullCount] : 0L);
            }
        }
        offsets[rowCount] = nonNullCount > 0 ? denseOffsets[nonNullCount] : 0L;

        var offsetsArrow = scatteredOffsets.Build();
        var bitmapArrow = bitmapBuf.Build();
        var dataArrow = state.BuildDataBuffer();
        state.DisposeLargeOffsetsBuffer();

        var data = new ArrayData(arrowType, rowCount, nullCount, offset: 0,
            new[] { bitmapArrow, offsetsArrow, dataArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildDenseLargeVarBinaryArray(
        ColumnBuildState state, IArrowType arrowType, int numValues)
    {
        var defLevels = state.DefLevelSpan;
        var denseOffsets = state.GetLargeOffsetsSpan();
        int nonNullCount = state.ValueCount;
        int nullCount = numValues - nonNullCount;

        using var scatteredOffsets = new NativeBuffer<long>(numValues + 1, zeroFill: false);
        using var bitmapBuf = new NativeBuffer<byte>((numValues + 7) / 8);

        var offsets = scatteredOffsets.Span;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < numValues; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                offsets[i] = denseOffsets[valueIdx];
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
            else
            {
                offsets[i] = valueIdx < denseOffsets.Length ? denseOffsets[valueIdx] : (nonNullCount > 0 ? denseOffsets[nonNullCount] : 0L);
            }
        }
        offsets[numValues] = nonNullCount > 0 ? denseOffsets[nonNullCount] : 0L;

        var offsetsArrow = scatteredOffsets.Build();
        var bitmapArrow = bitmapBuf.Build();
        var dataArrow = state.BuildDataBuffer();
        state.DisposeLargeOffsetsBuffer();

        var data = new ArrayData(arrowType, numValues, nullCount, offset: 0,
            new[] { bitmapArrow, offsetsArrow, dataArrow });
        return ArrowArrayFactory.BuildArray(data);
    }

    private static IArrowArray BuildFixedSizeBinaryArray(
        ColumnBuildState state, int rowCount, FixedSizeBinaryType fixedType)
    {
        int byteWidth = fixedType.ByteWidth;

        if (!state.IsNullable)
        {
            var valueBuffer = state.BuildValueBuffer();
            var arrayData = new ArrayData(fixedType, rowCount, nullCount: 0, offset: 0,
                new[] { ArrowBuffer.Empty, valueBuffer });
            return new FixedSizeBinaryArray(arrayData);
        }

        // Nullable: scatter fixed-size values
        int nonNullCount = state.ValueCount;
        int nullCount = rowCount - nonNullCount;
        var defLevels = state.DefLevelSpan;
        var denseBytes = state.ValueByteSpan;

        using var scatteredBuf = new NativeBuffer<byte>(rowCount * byteWidth, zeroFill: false);
        using var bitmapBuf = new NativeBuffer<byte>((rowCount + 7) / 8);

        var scattered = scatteredBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < rowCount; i++)
        {
            if (defLevels[i] == state.MaxDefLevel)
            {
                denseBytes.Slice(valueIdx * byteWidth, byteWidth)
                    .CopyTo(scattered.Slice(i * byteWidth, byteWidth));
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
        }

        var valueArrow = scatteredBuf.Build();
        var bitmapArrow = bitmapBuf.Build();
        state.DisposeValueBuffer();

        var data = new ArrayData(fixedType, rowCount, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return new FixedSizeBinaryArray(data);
    }

    /// <summary>
    /// Builds a decimal Arrow array from column data. Handles all physical type sources:
    /// INT32/INT64 (reinterpret as little-endian bytes) and FLBA/ByteArray (reverse from big-endian + sign-extend).
    /// </summary>
    private static IArrowArray BuildDecimalArray(ColumnBuildState state, IArrowType arrowType, int count, bool dense)
    {
        int byteWidth = arrowType switch
        {
            Decimal32Type => 4,
            Decimal64Type => 8,
            Decimal128Type => 16,
            Decimal256Type => 32,
            _ => throw new NotSupportedException($"Unexpected decimal type: {arrowType.Name}"),
        };

        var physicalType = state.PhysicalType;

        if (physicalType == PhysicalType.Int32)
            return BuildDecimalFromInt32(state, arrowType, count, byteWidth, dense);
        if (physicalType == PhysicalType.Int64)
            return BuildDecimalFromInt64(state, arrowType, count, byteWidth, dense);

        // FLBA or ByteArray: raw bytes, big-endian → little-endian + sign-extend to target width
        return BuildDecimalFromBytes(state, arrowType, count, byteWidth, dense);
    }

    private static IArrowArray BuildDecimalFromInt32(
        ColumnBuildState state, IArrowType arrowType, int count, int byteWidth, bool dense)
    {
        var denseValues = state.GetValueSpan<int>();
        var defLevels = state.IsNullable ? state.DefLevelSpan : default;
        int nullCount = state.IsNullable ? count - state.ValueCount : 0;

        using var valueBuf = new NativeBuffer<byte>(count * byteWidth);
        using var bitmapBuf = new NativeBuffer<byte>((count + 7) / 8);

        var values = valueBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < count; i++)
        {
            if (!state.IsNullable || defLevels[i] == state.MaxDefLevel)
            {
                int val = denseValues[valueIdx++];
                var slot = values.Slice(i * byteWidth, byteWidth);
                byte fill = val < 0 ? (byte)0xFF : (byte)0x00;
                slot.Fill(fill);
                System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(slot, val);
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
            }
        }

        var valueArrow = valueBuf.Build();
        var bitmapArrow = state.IsNullable ? bitmapBuf.Build() : ArrowBuffer.Empty;
        state.DisposeValueBuffer();

        var data = new ArrayData(arrowType, count, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return BuildDecimalArrayFromData(data);
    }

    private static IArrowArray BuildDecimalFromInt64(
        ColumnBuildState state, IArrowType arrowType, int count, int byteWidth, bool dense)
    {
        var denseValues = state.GetValueSpan<long>();
        var defLevels = state.IsNullable ? state.DefLevelSpan : default;
        int nullCount = state.IsNullable ? count - state.ValueCount : 0;

        using var valueBuf = new NativeBuffer<byte>(count * byteWidth);
        using var bitmapBuf = new NativeBuffer<byte>((count + 7) / 8);

        var values = valueBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < count; i++)
        {
            if (!state.IsNullable || defLevels[i] == state.MaxDefLevel)
            {
                long val = denseValues[valueIdx++];
                var slot = values.Slice(i * byteWidth, byteWidth);
                byte fill = val < 0 ? (byte)0xFF : (byte)0x00;
                slot.Fill(fill);
                System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(slot, val);
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
            }
        }

        var valueArrow = valueBuf.Build();
        var bitmapArrow = state.IsNullable ? bitmapBuf.Build() : ArrowBuffer.Empty;
        state.DisposeValueBuffer();

        var data = new ArrayData(arrowType, count, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return BuildDecimalArrayFromData(data);
    }

    private static IArrowArray BuildDecimalFromBytes(
        ColumnBuildState state, IArrowType arrowType, int count, int byteWidth, bool dense)
    {
        if (state.PhysicalType == PhysicalType.ByteArray)
            return BuildDecimalFromVarBytes(state, arrowType, count, byteWidth, dense);

        // FLBA: fixed source width
        var denseBytes = state.ValueByteSpan;
        int sourceByteWidth = state.ValueCount > 0 ? denseBytes.Length / state.ValueCount : 0;

        var defLevels = state.IsNullable ? state.DefLevelSpan : default;
        int nullCount = state.IsNullable ? count - state.ValueCount : 0;

        using var valueBuf = new NativeBuffer<byte>(count * byteWidth);
        using var bitmapBuf = new NativeBuffer<byte>((count + 7) / 8);

        var values = valueBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < count; i++)
        {
            if (!state.IsNullable || defLevels[i] == state.MaxDefLevel)
            {
                var src = denseBytes.Slice(valueIdx * sourceByteWidth, sourceByteWidth);
                var dst = values.Slice(i * byteWidth, byteWidth);
                ReverseAndSignExtend(src, dst);
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
        }

        var valueArrow = valueBuf.Build();
        var bitmapArrow = state.IsNullable ? bitmapBuf.Build() : ArrowBuffer.Empty;
        state.DisposeValueBuffer();

        var data = new ArrayData(arrowType, count, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return BuildDecimalArrayFromData(data);
    }

    private static IArrowArray BuildDecimalFromVarBytes(
        ColumnBuildState state, IArrowType arrowType, int count, int byteWidth, bool dense)
    {
        var offsets = state.GetOffsetsSpan();
        var dataSpan = state.GetDataSpan();
        var defLevels = state.IsNullable ? state.DefLevelSpan : default;
        int nullCount = state.IsNullable ? count - state.ValueCount : 0;

        using var valueBuf = new NativeBuffer<byte>(count * byteWidth);
        using var bitmapBuf = new NativeBuffer<byte>((count + 7) / 8);

        var values = valueBuf.ByteSpan;
        var bitmap = bitmapBuf.ByteSpan;

        int valueIdx = 0;
        for (int i = 0; i < count; i++)
        {
            if (!state.IsNullable || defLevels[i] == state.MaxDefLevel)
            {
                int start = offsets[valueIdx];
                int end = offsets[valueIdx + 1];
                var src = dataSpan.Slice(start, end - start);
                var dst = values.Slice(i * byteWidth, byteWidth);
                ReverseAndSignExtend(src, dst);
                bitmap[i >> 3] |= (byte)(1 << (i & 7));
                valueIdx++;
            }
        }

        var valueArrow = valueBuf.Build();
        var bitmapArrow = state.IsNullable ? bitmapBuf.Build() : ArrowBuffer.Empty;
        state.DisposeOffsetsBuffer();

        var data = new ArrayData(arrowType, count, nullCount, offset: 0,
            new[] { bitmapArrow, valueArrow });
        return BuildDecimalArrayFromData(data);
    }

    /// <summary>
    /// Reverses big-endian Parquet decimal bytes to little-endian and sign-extends to the target width.
    /// </summary>
    private static void ReverseAndSignExtend(ReadOnlySpan<byte> source, Span<byte> target)
    {
        // Sign-extend: fill with 0xFF if negative (high bit of big-endian first byte), else 0x00
        byte fill = (source.Length > 0 && (source[0] & 0x80) != 0) ? (byte)0xFF : (byte)0x00;
        target.Fill(fill);

        // Reverse big-endian source into little-endian target
        int len = Math.Min(source.Length, target.Length);
        for (int j = 0; j < len; j++)
            target[j] = source[source.Length - 1 - j];
    }

    private static IArrowArray BuildDecimalArrayFromData(ArrayData data) =>
        data.DataType switch
        {
            Decimal32Type => new Decimal32Array(data),
            Decimal64Type => new Decimal64Array(data),
            Decimal128Type => new Decimal128Array(data),
            Decimal256Type => new Decimal256Array(data),
            _ => throw new NotSupportedException($"Unexpected decimal type: {data.DataType.Name}"),
        };
}

/// <summary>
/// Accumulates decoded values and definition levels across multiple data pages for one column,
/// using native memory buffers to avoid managed heap allocations.
/// </summary>
internal sealed class ColumnBuildState : IDisposable
{
    private readonly PhysicalType _physicalType;
    internal readonly int MaxDefLevel;
    internal readonly int MaxRepLevel;

    // Definition levels (nullable columns only) — pooled managed array, never transferred to Arrow
    private byte[]? _defLevels;
    private int _defLevelCount;

    // Repetition levels (repeated columns only) — pooled managed array, never transferred to Arrow
    private byte[]? _repLevels;
    private int _repLevelCount;

    // Value buffer: stores dense non-null values for fixed-width types and fixed-len byte arrays
    private NativeBuffer<byte>? _valueBuffer;
    private int _valueByteOffset;
    private int _valueCount;

    // For Boolean: track bit offset since values are bit-packed
    private int _boolBitOffset;

    // For ByteArray/String (offset mode): separate offsets and data buffers
    private NativeBuffer<int>? _offsetsBuffer;
    private NativeBuffer<long>? _largeOffsetsBuffer; // used when ByteArrayOutput == LargeOffsets
    private int _offsetsCount; // number of offset entries written (= _valueCount + 1 after first page)
    private NativeBuffer<byte>? _dataBuffer;
    private int _dataByteOffset;
    // The most the string data buffer grows to before falling back to doubling: the chunk's estimate, exact or an
    // upper bound (#888). 0 means no cap.
    private long _expectedDataBytes;

    // Dotted column path, for the diagnostics in ByteArrayCapacity. Null when the caller had none to give.
    private readonly string? _columnPath;

    /// <summary>The column's dotted path, for messages; null when the caller gave none.</summary>
    internal string? ColumnPath => _columnPath;

    // For ByteArray/String (view mode): 16-byte views buffer + overflow data buffer
    private readonly ByteArrayOutputKind _byteArrayOutput;
    private NativeBuffer<byte>? _viewsBuffer;   // 16 bytes per non-null value (dense)
    private int _viewsCount;

    // Set once a 12-byte carrier has been narrowed to 8, so a second Build cannot redo it. Shared by the
    // INT96 and extended-precision-timestamp paths -- a column is only ever one of the two.
    private bool _int96Converted;

    // The TimeUnit a TIMESTAMP-annotated FIXED_LEN_BYTE_ARRAY(12) column declares, or null for anything
    // else. Carried on the state because narrowing happens at Build time, where the column descriptor is
    // long out of scope, and the target Arrow unit alone does not say what to rescale FROM.
    private readonly Metadata.TimeUnit? _extendedTimestampUnit;

    private int _capacity;
    private int _fixedLength; // a FIXED_LEN_BYTE_ARRAY value's bytes, once its buffer is allocated
    private int _elementSize; // bytes per element for fixed-width types (12 → 8 once INT96 is narrowed)

    // View entry layout (16 bytes):
    //   [0..3]  int32 Length
    //   Short (Length <= 12): [4..15] inline data (padded with 0s)
    //   Long  (Length >  12): [4..7] 4-byte prefix, [8..11] int32 buf_index=0, [12..15] int32 buf_offset
    private const int MaxInlineLength = 12;
    internal const int ViewEntrySize = 16;

    /// <summary>The Parquet physical type for this column.</summary>
    public PhysicalType PhysicalType => _physicalType;

    // A DELTA_BYTE_ARRAY value takes its prefix from the value BEFORE it, and parquet-mr before
    // 1.8.0 let that reference cross a page boundary (PARQUET-246), so such a page cannot be
    // decoded on its own. Holding the chunk's last decoded value here lets the next page resolve
    // that prefix instead of silently reading zeros out of its own empty output buffer. One
    // value-sized copy per page, and a conforming writer never consults it: it restarts the prefix
    // at every page, so the first value's prefix length is zero.
    private byte[]? _deltaByteArrayCarry;
    private int _deltaByteArrayCarryLength;

    /// <summary>
    /// The last DELTA_BYTE_ARRAY value decoded into this state, or empty when no page has been
    /// decoded into it yet.
    /// </summary>
    /// <remarks>
    /// Nothing here invalidates the carry, so it is only meaningful under the invariant every
    /// caller currently holds: a fresh state per read, decoded from a CONTIGUOUS run of pages
    /// (<c>for p = startPage..endPage</c> in both page-map paths, and the whole chunk otherwise).
    /// Skipping a page mid-run would leave this holding a non-adjacent value, and a cross-page
    /// prefix would then resolve against the wrong bytes silently -- which is the failure the carry
    /// exists to prevent. A caller that ever needs to skip must decode into a new state, or clear
    /// this first. Starting a run PAST the chunk's first page is safe and needs nothing: the state
    /// is new, so the carry is empty and the decoder refuses a page that depends on a predecessor
    /// it does not have.
    /// </remarks>
    public ReadOnlySpan<byte> DeltaByteArrayCarry =>
        _deltaByteArrayCarry is null ? default : _deltaByteArrayCarry.AsSpan(0, _deltaByteArrayCarryLength);

    /// <summary>Records this page's last value so the next page can build a prefix on it.</summary>
    public void SetDeltaByteArrayCarry(ReadOnlySpan<byte> value)
    {
        if (_deltaByteArrayCarry is null || _deltaByteArrayCarry.Length < value.Length)
            _deltaByteArrayCarry = new byte[Math.Max(value.Length, 64)];

        value.CopyTo(_deltaByteArrayCarry);
        _deltaByteArrayCarryLength = value.Length;
    }

    /// <summary>
    /// The declared <c>TimeUnit</c> when this column is an extended-precision timestamp carrier,
    /// otherwise <see langword="null"/>.
    /// </summary>
    public Metadata.TimeUnit? ExtendedTimestampUnit => _extendedTimestampUnit;

    /// <summary>Whether this column is nullable (has def levels).</summary>
    public bool IsNullable => MaxDefLevel > 0;

    /// <summary>Number of non-null values accumulated.</summary>
    public int ValueCount => _valueCount;

    /// <summary>Whether this column is in view mode (produces StringViewArray/BinaryViewArray).</summary>
    public bool IsViewMode => _byteArrayOutput == ByteArrayOutputKind.ViewType;

    /// <summary>
    /// True when the state collects a dictionary-encoded chunk's indices, as INT32 values, rather than its values
    /// (a dictionary answer, #502 phase 4b). The state is then an INT32 one.
    /// </summary>
    public bool DictionaryIndices { get; init; }

    /// <summary>
    /// A second, INT32 state that collects each dictionary-encoded value's index as the value itself is written
    /// (#502 phase 4d): a returned column answered from its dictionary is decoded once, to its values and to the
    /// indices its answers are mapped from. Disposed with this state.
    /// </summary>
    public ColumnBuildState? IndexSink { get; init; }

    /// <summary>
    /// The dictionary answer this state's indices are for, when <see cref="DictionaryIndices"/> or
    /// <see cref="IndexSink"/> is set. It answers the pages that fell back from the dictionary (#804).
    /// </summary>
    public DictionaryAnswer? Answerer { get; init; }

    /// <summary>
    /// Creates a new column build state.
    /// </summary>
    /// <param name="physicalType">Parquet physical type.</param>
    /// <param name="maxDefLevel">Maximum definition level.</param>
    /// <param name="maxRepLevel">Maximum repetition level (0 for flat/struct-only columns).</param>
    /// <param name="capacity">Buffer capacity: rowCount for flat columns, numValues for repeated.</param>
    /// <param name="byteArrayOutput">Controls the Arrow output type for BYTE_ARRAY columns.</param>
    /// <param name="dataSlots">The values a BYTE_ARRAY column's string data is first sized for, at
    /// <see cref="ByteArrayStartingBytesPerValue"/> each, when not <paramref name="capacity"/>: a selected read's kept
    /// rows, since its decoders append only those (#897).</param>
    public ColumnBuildState(PhysicalType physicalType, int maxDefLevel, int maxRepLevel, int capacity,
        ByteArrayOutputKind byteArrayOutput = ByteArrayOutputKind.Default, string? columnPath = null,
        Metadata.TimeUnit? extendedTimestampUnit = null, long? expectedDataBytes = null, int? dataSlots = null)
    {
        _physicalType = physicalType;
        _extendedTimestampUnit = extendedTimestampUnit;
        MaxDefLevel = maxDefLevel;
        MaxRepLevel = maxRepLevel;
        _capacity = capacity;
        _byteArrayOutput = byteArrayOutput;
        _columnPath = columnPath;
        _expectedDataBytes = Math.Min(Math.Max(expectedDataBytes ?? 0, 0), ByteArrayCapacity.MaxBytes);
        // With an estimate (#888), the string buffer starts at it, which is empty for a recorded 0 (#889 review
        // round 3); without one, at the per-value guess. Nothing checks a footer's estimate before the pages decode,
        // so the starting size is capped at MaxExpectedStartingBytes, or the guess if that is larger: a footer that
        // claims 2 GiB cannot allocate it before any value is read (#889 review round 4). Beyond the cap the buffer
        // grows toward the estimate, never past it, as values arrive.
        int guessedDataBytes = (dataSlots ?? capacity) * ByteArrayStartingBytesPerValue;
        int startingDataBytes = expectedDataBytes.HasValue
            ? (int)Math.Min(_expectedDataBytes, Math.Max(guessedDataBytes, MaxExpectedStartingBytes))
            : guessedDataBytes;

        if (maxDefLevel > 0)
        {
            _defLevels = ArrayPool<byte>.Shared.Rent(capacity);
            _defLevelCount = 0;
        }

        if (maxRepLevel > 0)
        {
            _repLevels = ArrayPool<byte>.Shared.Rent(capacity);
            _repLevelCount = 0;
        }

        switch (physicalType)
        {
            case PhysicalType.Boolean:
                _elementSize = 0; // bit-packed, special handling
                // Boolean bits are set via |=, so buffer must start zeroed
                _valueBuffer = new NativeBuffer<byte>((capacity + 7) / 8, zeroFill: true);
                break;
            case PhysicalType.Int32:
                _elementSize = sizeof(int);
                _valueBuffer = new NativeBuffer<byte>(capacity * _elementSize, zeroFill: false);
                break;
            case PhysicalType.Int64:
                _elementSize = sizeof(long);
                _valueBuffer = new NativeBuffer<byte>(capacity * _elementSize, zeroFill: false);
                break;
            case PhysicalType.Float:
                _elementSize = sizeof(float);
                _valueBuffer = new NativeBuffer<byte>(capacity * _elementSize, zeroFill: false);
                break;
            case PhysicalType.Double:
                _elementSize = sizeof(double);
                _valueBuffer = new NativeBuffer<byte>(capacity * _elementSize, zeroFill: false);
                break;
            case PhysicalType.Int96:
                _elementSize = 12;
                _valueBuffer = new NativeBuffer<byte>(capacity * 12, zeroFill: false);
                break;
            case PhysicalType.FixedLenByteArray:
                // elementSize will be set on first decode (needs TypeLength from column)
                _elementSize = 0;
                break;
            case PhysicalType.ByteArray:
                _elementSize = 0;
                if (byteArrayOutput == ByteArrayOutputKind.ViewType)
                {
                    _viewsBuffer = new NativeBuffer<byte>(capacity * ViewEntrySize, zeroFill: false);
                    _dataBuffer = new NativeBuffer<byte>(startingDataBytes, zeroFill: false); // overflow
                }
                else if (byteArrayOutput == ByteArrayOutputKind.LargeOffsets)
                {
                    _largeOffsetsBuffer = new NativeBuffer<long>(capacity + 1, zeroFill: false);
                    _largeOffsetsBuffer.Span[0] = 0;
                    _offsetsCount = 1;
                    _dataBuffer = new NativeBuffer<byte>(startingDataBytes, zeroFill: false);
                }
                else
                {
                    _offsetsBuffer = new NativeBuffer<int>(capacity + 1, zeroFill: false);
                    _offsetsBuffer.Span[0] = 0;
                    _offsetsCount = 1;
                    _dataBuffer = new NativeBuffer<byte>(startingDataBytes, zeroFill: false);
                }
                break;
        }
    }

    /// <summary>
    /// Caps the growth of the string data buffer at <paramref name="expectedBytes"/>, the chunk's estimate of its
    /// decoded strings (exact or an upper bound), for a read whose buffer starts smaller than that, such as one that
    /// keeps only some rows (#888). A grow then stops at the estimate rather than doubling past it; a grow the
    /// estimate cannot hold doubles as usual. A whole-chunk read passes the estimate to the constructor instead.
    /// Null or 0 sets no cap.
    /// </summary>
    internal void ExpectStringData(long? expectedBytes)
    {
        if (_dataBuffer is not null && expectedBytes is > 0)
            _expectedDataBytes = Math.Min(expectedBytes.Value, ByteArrayCapacity.MaxBytes);
    }

    /// <summary>Grows the string data buffer to hold at least <paramref name="needed"/> bytes. Within the cap
    /// (<c>_expectedDataBytes</c>) it doubles but stops at the cap; past the cap it doubles as usual.</summary>
    private void GrowData(int needed)
    {
        if (needed <= _expectedDataBytes)
            _dataBuffer!.GrowExact((int)Math.Min(_expectedDataBytes, Math.Max(needed, 2L * _dataBuffer.Length)));
        else
            _dataBuffer!.Grow(needed);
    }

    /// <summary>
    /// The most string data a state allocates up front from a chunk's estimate
    /// (<see cref="ColumnChunkReader.ExpectedStringBytes"/>), unless the per-value guess is larger. The estimate comes
    /// from the footer and is unchecked until the values decode; a larger chunk grows the rest of the way.
    /// </summary>
    internal const int MaxExpectedStartingBytes = 64 << 20;

    /// <summary>The data bytes a BYTE_ARRAY state starts with per value, before any value is decoded.</summary>
    internal const int ByteArrayStartingBytesPerValue = 32;

    /// <summary>
    /// What a new state of <paramref name="capacity"/> slots allocates before it decodes anything: its levels, and
    /// its value, offset, view and string data buffers. A budget that holds for a decode holds at least this, which
    /// for short strings is more than the decoded column (#886 review round 2).
    /// </summary>
    internal static long StartingBytes(
        PhysicalType physicalType, int maxDefLevel, int capacity, ByteArrayOutputKind byteArrayOutput, int typeLength)
    {
        long slots = capacity;
        long levels = maxDefLevel > 0 ? slots : 0;
        return levels + physicalType switch
        {
            PhysicalType.Boolean => (slots + 7) / 8,
            PhysicalType.Int32 or PhysicalType.Float => slots * 4,
            PhysicalType.Int64 or PhysicalType.Double => slots * 8,
            PhysicalType.Int96 => slots * 12,
            PhysicalType.FixedLenByteArray => slots * typeLength,
            PhysicalType.ByteArray => slots * ByteArrayStartingBytesPerValue + byteArrayOutput switch
            {
                ByteArrayOutputKind.ViewType => slots * ViewEntrySize,
                ByteArrayOutputKind.LargeOffsets => (slots + 1) * sizeof(long),
                _ => (slots + 1) * sizeof(int),
            },
            _ => 0,
        };
    }

    // ---- A row selection, applied page by page as the column decodes (#502 phase 2) ----------------------------

    private byte[]? _keepRows;        // one byte per row of the chunk, 1 to keep; may be longer (pooled)
    private int _selectionRows;       // the chunk's rows: how much of _keepRows is meaningful
    private int _selectionCursor;     // rows the pages so far covered
    private int _keptRows;            // rows of those kept
    private byte[]? _pageMask;        // the current page's values, 1 to keep (one spare slot, see BeginPage)
    private int _pageValues;
    private int _pageKept;
    private bool _pageHasDrops;

    /// <summary>
    /// Builds only the rows whose <paramref name="keep"/> byte is 1 (one byte per row of a flat column chunk): each
    /// page's dropped rows are removed as the page decodes (<see cref="BeginPage"/>), so the built arrays hold only
    /// the kept rows. A selected read's second pass, which knows its rows before it decodes (#502 phase 2).
    /// </summary>
    /// <param name="rows">The chunk's rows, of which <paramref name="keep"/> (rented, perhaps longer) has one byte
    /// each; all of <paramref name="keep"/> when null.</param>
    internal void SetRowSelection(byte[] keep, int? rows = null)
    {
        if (MaxRepLevel > 0)
            throw new InvalidOperationException("A row selection applies only to a flat column.");
        if (rows is < 0 || rows > keep.Length)
            throw new ArgumentOutOfRangeException(nameof(rows));
        _keepRows = keep;
        _selectionRows = rows ?? keep.Length;
    }

    /// <summary>Whether a row selection is set.</summary>
    internal bool HasRowSelection => _keepRows is not null;

    /// <summary>The rows the pages decoded so far covered, kept or not.</summary>
    internal int SelectionRowsSeen => _selectionCursor;

    /// <summary>The rows kept so far: the built arrays' length.</summary>
    internal int KeptRows => _keptRows;

    /// <summary>Whether the page begun last drops any of its values, so they must be skipped or compacted.</summary>
    internal bool PageHasDrops => _pageHasDrops;

    /// <summary>The page's values, one byte each, 1 to keep; meaningful while <see cref="PageHasDrops"/>.</summary>
    internal ReadOnlySpan<byte> PageValueMask => _pageMask.AsSpan(0, _pageValues);

    /// <summary>How many of the page's values are kept.</summary>
    internal int PageKeptValues => _pageKept;

    /// <summary>
    /// Applies the selection to the page whose <paramref name="rows"/> definition levels were just reserved (one
    /// per row; a flat column's levels are its rows) and which holds <paramref name="nonNullCount"/> values: drops
    /// the deselected rows' levels and sets <see cref="PageValueMask"/> for its values. Without a selection, nothing.
    /// </summary>
    internal void BeginPage(int rows, int nonNullCount)
    {
        if (_keepRows is null)
            return;
        if (rows > _selectionRows - _selectionCursor)
            throw new ParquetFormatException("A data page holds more rows than its row group.");

        var keep = _keepRows.AsSpan(_selectionCursor, rows);
        _selectionCursor += rows;
        if (_pageMask is null || _pageMask.Length < nonNullCount + 1)
        {
            if (_pageMask is not null)
                ArrayPool<byte>.Shared.Return(_pageMask);
            _pageMask = ArrayPool<byte>.Shared.Rent(nonNullCount + 1);
        }

        var mask = _pageMask.AsSpan(0, nonNullCount + 1);
        int keptRows, keptValues;
        if (MaxDefLevel == 0)
        {
            keep.CopyTo(mask);
            keptRows = 0;
            for (int r = 0; r < rows; r++)
                keptRows += keep[r];
            keptValues = keptRows;
        }
        else
        {
            // Branch-free: nulls and dropped rows are interleaved at random (the 10-22 prototype measured a branchy
            // loop 30-70% slower at 50% kept). The mask is written at every row and advanced past values only, so a
            // null's write is overwritten by the next value's; hence the spare slot.
            var defs = _defLevels.AsSpan(_defLevelCount - rows, rows);
            byte max = (byte)MaxDefLevel;
            int write = 0, value = 0;
            keptValues = 0;
            for (int r = 0; r < rows; r++)
            {
                byte d = defs[r];
                int k = keep[r];
                int isValue = d == max ? 1 : 0;
                mask[value] = (byte)k;
                value += isValue;
                keptValues += k & isValue;
                defs[write] = d;
                write += k;
            }

            _defLevelCount -= rows - write;
            keptRows = write;
        }

        _keptRows += keptRows;
        _pageValues = nonNullCount;
        _pageKept = keptValues;
        _pageHasDrops = keptValues < nonNullCount;
    }

    /// <summary>
    /// Makes room for a page of <paramref name="pageRows"/> rows before its levels are reserved: a selected read
    /// starts at the rows it keeps and a page's room, not the whole group's (#880), and each page writes all its
    /// levels, and some decoders all its values, before <see cref="BeginPage"/> drops rows. Grows every buffer,
    /// keeping what it holds, to at least twice its size, but not past the chunk's rows. The capacity a selected decode
    /// starts with already fits its largest page (<see cref="ColumnChunkReader.KeepRowsCapacity"/>), so a sound chunk
    /// never grows; this guards against one whose headers disagree with what the pages hold.
    /// </summary>
    internal void EnsurePageRoom(int pageRows)
    {
        long needed = (long)Math.Max(Math.Max(_defLevelCount, _repLevelCount), _valueCount) + pageRows;
        if (needed <= _capacity)
            return;

        long doubled = Math.Min(2L * _capacity, _keepRows is null ? int.MaxValue : _selectionRows);
        int target = checked((int)Math.Max(needed, doubled));

        _defLevels = GrowLevels(_defLevels, _defLevelCount, target);
        _repLevels = GrowLevels(_repLevels, _repLevelCount, target);

        if (_physicalType == PhysicalType.Boolean)
        {
            // AddBoolValues sets bits with |=, and Grow leaves the new bytes as they were.
            int old = _valueBuffer!.Length;
            _valueBuffer.GrowExact((target + 7) / 8);
            _valueBuffer.ByteSpan.Slice(old).Clear();
        }
        else if (_physicalType == PhysicalType.FixedLenByteArray)
        {
            _valueBuffer?.GrowExact(checked(target * _fixedLength));
        }
        else if (_valueBuffer is not null)
        {
            _valueBuffer.GrowExact(checked(target * _elementSize));
        }

        _viewsBuffer?.GrowExact(checked(target * ViewEntrySize));
        _offsetsBuffer?.GrowExact(target + 1);
        _largeOffsetsBuffer?.GrowExact(target + 1);
        _capacity = target;
    }

    private static byte[]? GrowLevels(byte[]? levels, int count, int target)
    {
        if (levels is null || levels.Length >= target)
            return levels;
        var grown = ArrayPool<byte>.Shared.Rent(target);
        levels.AsSpan(0, count).CopyTo(grown);
        ArrayPool<byte>.Shared.Return(levels);
        return grown;
    }

    /// <summary>Ends the page begun last.</summary>
    internal void EndPage()
    {
        _pageHasDrops = false;
        _pageValues = 0;
        _pageKept = 0;
    }

    /// <summary>
    /// Drops the values <see cref="PageValueMask"/> does not keep from those the page just decoded whole, in place:
    /// for an encoding no decoder skips values of.
    /// </summary>
    internal void CompactPage() => CompactValues(_valueCount - _pageValues, PageValueMask, _pageKept);

    /// <summary>
    /// Appends the kept values of a page's BYTE_ARRAY values, which lie in <paramref name="source"/> with value
    /// <c>i</c> at <c>stride * (i + 1) + offsets[i]</c> (stride 4 for PLAIN's length prefixes, 0 for
    /// DELTA_LENGTH_BYTE_ARRAY's contiguous data) and <c>offsets[i + 1] - offsets[i]</c> bytes long: the decoders'
    /// own measured offsets, so their validation of every value stands, and only the kept ones are copied.
    /// </summary>
    internal void AddSelectedByteArrayValues(ReadOnlySpan<int> offsets, ReadOnlySpan<byte> source, int stride)
    {
        var mask = PageValueMask;
        int count = mask.Length, kept = _pageKept;
        if (_byteArrayOutput == ByteArrayOutputKind.ViewType)
        {
            for (int i = 0; i < count; i++)
            {
                if (mask[i] != 0)
                    WriteOneStringView(source.Slice(stride * (i + 1) + offsets[i], offsets[i + 1] - offsets[i]));
            }

            return;
        }

        int[] keptOffsets = ArrayPool<int>.Shared.Rent(kept + 1);
        try
        {
            int total = 0, write = 0;
            keptOffsets[0] = 0;
            for (int i = 0; i < count; i++)
            {
                if (mask[i] == 0)
                    continue;
                total += offsets[i + 1] - offsets[i];
                keptOffsets[++write] = total;
            }

            var dest = ReserveByteArrayData(total);
            write = 0;
            for (int i = 0; i < count; i++)
            {
                if (mask[i] == 0)
                    continue;
                int length = offsets[i + 1] - offsets[i];
                source.Slice(stride * (i + 1) + offsets[i], length).CopyTo(dest.Slice(keptOffsets[write++]));
            }

            CommitByteArrayData(keptOffsets.AsSpan(0, kept + 1), kept, total);
        }
        finally
        {
            ArrayPool<int>.Shared.Return(keptOffsets);
        }
    }

    // Compacts the decoded values [first, first + mask.Length) to those `mask` keeps (1 keep, 0 drop), in place, in
    // their layout; the values before `first` stay as they are.
    private void CompactValues(int first, ReadOnlySpan<byte> mask, int kept)
    {
        int count = mask.Length;
        if (count == 0 || kept == count)
            return;

        if (_physicalType == PhysicalType.Boolean)
        {
            // In place: bit `write` is never past bit `i`, and bit i is read before bit `write` is written.
            var bits = _valueBuffer!.ByteSpan;
            int write = first;
            for (int i = 0; i < count; i++)
            {
                if (mask[i] == 0)
                    continue;
                int from = first + i;
                bool set = (bits[from >> 3] & (1 << (from & 7))) != 0;
                if (set)
                    bits[write >> 3] |= (byte)(1 << (write & 7));
                else
                    bits[write >> 3] &= (byte)~(1 << (write & 7));
                write++;
            }

            // AddBoolValues sets bits with |=, so the ones past the kept values must not be left set.
            for (int b = write; b < first + count; b++)
                bits[b >> 3] &= (byte)~(1 << (b & 7));
            _boolBitOffset = write;
        }
        else if (_physicalType == PhysicalType.ByteArray && _byteArrayOutput == ByteArrayOutputKind.ViewType)
        {
            // A view is self-describing (length, then inline bytes or a prefix and an offset into the data
            // buffer), so a view moves as 16 bytes and its data stays put.
            var views = _viewsBuffer!.ByteSpan;
            int write = first;
            for (int i = 0; i < count; i++)
            {
                if (mask[i] == 0)
                    continue;
                int from = first + i;
                if (write != from)
                    views.Slice(from * ViewEntrySize, ViewEntrySize).CopyTo(views.Slice(write * ViewEntrySize));
                write++;
            }

            _viewsCount = write;
        }
        else if (_physicalType == PhysicalType.ByteArray)
        {
            // Offsets [first, first + count], each value's bytes moved down to follow the last kept value's.
            var data = _dataBuffer!.ByteSpan;
            if (_byteArrayOutput == ByteArrayOutputKind.LargeOffsets)
            {
                var offsets = _largeOffsetsBuffer!.Span;
                long writeData = offsets[first], previous = offsets[first];
                int writeOffset = first + 1;
                for (int i = 0; i < count; i++)
                {
                    long start = previous, end = offsets[first + i + 1];
                    previous = end;
                    if (mask[i] == 0)
                        continue;
                    int length = checked((int)(end - start));
                    if (writeData != start)
                        data.Slice(checked((int)start), length).CopyTo(data.Slice(checked((int)writeData)));
                    writeData += length;
                    offsets[writeOffset++] = writeData;
                }

                _offsetsCount = writeOffset;
                _dataByteOffset = checked((int)writeData);
            }
            else
            {
                var offsets = _offsetsBuffer!.Span;
                int writeData = offsets[first], previous = offsets[first];
                int writeOffset = first + 1;
                for (int i = 0; i < count; i++)
                {
                    int start = previous, end = offsets[first + i + 1];
                    previous = end;
                    if (mask[i] == 0)
                        continue;
                    int length = end - start;
                    if (writeData != start)
                        data.Slice(start, length).CopyTo(data.Slice(writeData));
                    writeData += length;
                    offsets[writeOffset++] = writeData;
                }

                _offsetsCount = writeOffset;
                _dataByteOffset = writeData;
            }
        }
        else
        {
            // Fixed width: INT32/INT64/FLOAT/DOUBLE, INT96 (12), FIXED_LEN_BYTE_ARRAY (its length).
            int width = _valueByteOffset / _valueCount;
            var bytes = _valueBuffer!.ByteSpan.Slice(first * width);
            int write = 0;
            switch (width)
            {
                case 4:
                {
                    var values = MemoryMarshal.Cast<byte, int>(bytes.Slice(0, count * 4));
                    for (int i = 0; i < count; i++)
                    {
                        values[write] = values[i];
                        write += mask[i];
                    }

                    break;
                }

                case 8:
                {
                    var values = MemoryMarshal.Cast<byte, long>(bytes.Slice(0, count * 8));
                    for (int i = 0; i < count; i++)
                    {
                        values[write] = values[i];
                        write += mask[i];
                    }

                    break;
                }

                default:
                    for (int i = 0; i < count; i++)
                    {
                        if (mask[i] == 0)
                            continue;
                        if (write != i)
                            bytes.Slice(i * width, width).CopyTo(bytes.Slice(write * width));
                        write++;
                    }

                    break;
            }

            _valueByteOffset = (first + write) * width;
        }

        _valueCount = first + kept;
    }

    /// <summary>Returns true if the value at position <paramref name="rowIndex"/> is null.</summary>
    public bool IsNull(int rowIndex) =>
        MaxDefLevel > 0 && _defLevels![rowIndex] < (byte)MaxDefLevel;

    /// <summary>Gets the definition levels span (for the build phase).</summary>
    public ReadOnlySpan<byte> DefLevelSpan => _defLevels.AsSpan(0, _defLevelCount);

    /// <summary>Gets the repetition levels span (for the build phase).</summary>
    public ReadOnlySpan<byte> RepLevelSpan => _repLevels.AsSpan(0, _repLevelCount);

    /// <summary>
    /// Reserves space for <paramref name="count"/> definition levels and returns a writable span.
    /// </summary>
    public Span<byte> ReserveDefLevels(int count)
    {
        if (_defLevels == null) return Span<byte>.Empty;
        var span = _defLevels.AsSpan(_defLevelCount, count);
        _defLevelCount += count;
        return span;
    }

    /// <summary>
    /// Reserves space for <paramref name="count"/> repetition levels and returns a writable span.
    /// </summary>
    public Span<byte> ReserveRepLevels(int count)
    {
        if (_repLevels == null) return Span<byte>.Empty;
        var span = _repLevels.AsSpan(_repLevelCount, count);
        _repLevelCount += count;
        return span;
    }

    /// <summary>
    /// Reserves space for <paramref name="count"/> values of type <typeparamref name="T"/>
    /// and returns a writable span into the native value buffer.
    /// </summary>
    public Span<T> ReserveValues<T>(int count) where T : unmanaged
    {
        int byteSize = count * Unsafe.SizeOf<T>();
        var byteSpan = _valueBuffer!.ByteSpan.Slice(_valueByteOffset, byteSize);
        _valueByteOffset += byteSize;
        _valueCount += count;
        return MemoryMarshal.Cast<byte, T>(byteSpan);
    }

    /// <summary>
    /// Appends the dense non-null values of <paramref name="source"/>, a state of the same physical type that has not
    /// been built, as if they had been decoded into this one. A page that fell back from the dictionary is decoded
    /// once, apart, and its values are both answered and returned (#804). False, having changed nothing, for a BOOLEAN
    /// column or a BYTE_ARRAY source not in offset mode; the caller then decodes the page again.
    /// </summary>
    public bool TryAppendValuesOf(ColumnBuildState source)
    {
        if (source._physicalType != _physicalType || source._int96Converted)
            return false;

        int count = source._valueCount;
        switch (_physicalType)
        {
            case PhysicalType.Boolean:
                return false;

            case PhysicalType.ByteArray:
                if (source._byteArrayOutput != ByteArrayOutputKind.Default)
                    return false;
                if (count > 0)
                    AddByteArrayValues(source.GetOffsetsSpan(), source.GetDataSpan(), count);
                return true;

            default:
                if (count > 0)
                {
                    var bytes = source._valueBuffer!.ByteSpan.Slice(0, source._valueByteOffset);
                    bytes.CopyTo(ReserveFixedBytes(count, bytes.Length / count));
                }

                return true;
        }
    }

    /// <summary>
    /// Reserves space for every element of <paramref name="values"/> (bit-packed).
    /// Writes the decoded booleans into the native bit buffer.
    /// </summary>
    public void AddBoolValues(ReadOnlySpan<bool> values)
    {
        var buf = _valueBuffer!.ByteSpan;
        for (int i = 0; i < values.Length; i++)
        {
            int bitPos = _boolBitOffset + i;
            if (values[i])
                buf[bitPos >> 3] |= (byte)(1 << (bitPos & 7));
        }
        _boolBitOffset += values.Length;
        _valueCount += values.Length;
    }

    /// <summary>
    /// Reserves space for <paramref name="count"/> fixed-length byte values and returns a writable span.
    /// </summary>
    public Span<byte> ReserveFixedBytes(int count, int typeLength)
    {
        // Lazy init for FixedLenByteArray (needs typeLength from column descriptor)
        if (_valueBuffer == null)
        {
            _valueBuffer = new NativeBuffer<byte>(_capacity * typeLength, zeroFill: false);
            _fixedLength = typeLength;
        }

        int byteSize = count * typeLength;
        var span = _valueBuffer.ByteSpan.Slice(_valueByteOffset, byteSize);
        _valueByteOffset += byteSize;
        _valueCount += count;
        return span;
    }

    /// <summary>
    /// Adds BYTE_ARRAY values: writes offsets and copies data into native buffers,
    /// or writes view/large-offset entries when in the appropriate mode.
    /// </summary>
    public void AddByteArrayValues(ReadOnlySpan<int> sourceOffsets, ReadOnlySpan<byte> sourceData, int count)
    {
        if (_byteArrayOutput == ByteArrayOutputKind.ViewType)
        {
            for (int i = 0; i < count; i++)
            {
                int start = sourceOffsets[i];
                int end = sourceOffsets[i + 1];
                WriteOneStringView(sourceData.Slice(start, end - start));
            }

            // WriteOneStringView counts each value itself; adding `count` here as well counted every value twice.
            return;
        }

        // Ensure data buffer has enough space
        int dataNeeded = CheckedDataBytes(sourceData.Length);
        if (dataNeeded > _dataBuffer!.ByteSpan.Length)
            GrowData(dataNeeded);

        // Copy data
        sourceData.CopyTo(_dataBuffer.ByteSpan.Slice(_dataByteOffset));

        // Write offsets (shifted by current data offset)
        if (_byteArrayOutput == ByteArrayOutputKind.LargeOffsets)
        {
            var largeOffsets = _largeOffsetsBuffer!.Span;
            for (int i = 0; i < count; i++)
                largeOffsets[_offsetsCount + i] = _dataByteOffset + sourceOffsets[i + 1];
        }
        else
        {
            var offsets = _offsetsBuffer!.Span;
            for (int i = 0; i < count; i++)
                offsets[_offsetsCount + i] = _dataByteOffset + sourceOffsets[i + 1];
        }
        _offsetsCount += count;
        _dataByteOffset += sourceData.Length;
        _valueCount += count;
    }

    /// <summary>
    /// Reserves <paramref name="byteCount"/> bytes in the data buffer and returns a writable
    /// span for the caller to fill directly. Must be followed by
    /// <see cref="CommitByteArrayData"/> to write offsets and advance counters.
    /// </summary>
    internal Span<byte> ReserveByteArrayData(int byteCount)
    {
        int needed = CheckedDataBytes(byteCount);
        if (needed > _dataBuffer!.ByteSpan.Length)
            GrowData(needed);
        return _dataBuffer.ByteSpan.Slice(_dataByteOffset, byteCount);
    }

    /// <summary>
    /// The data-buffer write position after <paramref name="byteCount"/> more bytes, refusing rather than
    /// wrapping when that exceeds what one Arrow array can address.
    /// </summary>
    /// <remarks>
    /// The backstop for every decode path. The PLAIN decoder catches its own overflow earlier and more
    /// precisely — it can still see the individual value lengths — but the dictionary, delta and FSST paths
    /// all arrive here, and this is the one place they share. See <see cref="ByteArrayCapacity"/>.
    /// </remarks>
    private int CheckedDataBytes(int byteCount)
    {
        long needed = (long)_dataByteOffset + byteCount;
        if (needed > ByteArrayCapacity.MaxBytes)
            throw ByteArrayCapacity.ChunkTooLarge(_columnPath, needed);
        return (int)needed;
    }

    /// <summary>
    /// Commits <paramref name="count"/> byte-array offsets and advances the data write
    /// position by <paramref name="byteCount"/>. Call after filling the span returned
    /// by <see cref="ReserveByteArrayData"/>.
    /// </summary>
    internal void CommitByteArrayData(ReadOnlySpan<int> valueOffsets, int count, int byteCount)
    {
        if (_byteArrayOutput == ByteArrayOutputKind.LargeOffsets)
        {
            var largeOffsets = _largeOffsetsBuffer!.Span;
            for (int i = 0; i < count; i++)
                largeOffsets[_offsetsCount + i] = _dataByteOffset + valueOffsets[i + 1];
        }
        else
        {
            var offsets = _offsetsBuffer!.Span;
            for (int i = 0; i < count; i++)
                offsets[_offsetsCount + i] = _dataByteOffset + valueOffsets[i + 1];
        }
        _offsetsCount += count;
        _dataByteOffset += byteCount;
        _valueCount += count;
    }

    /// <summary>
    /// Writes a single string/binary view entry into the views buffer.
    /// Values ≤12 bytes are stored inline; longer values are appended to the
    /// overflow data buffer and referenced by (buffer_index=0, buffer_offset).
    /// Call only when <see cref="IsViewMode"/> is true.
    /// </summary>
    internal void WriteOneStringView(ReadOnlySpan<byte> value)
    {
        int len = value.Length;
        Span<byte> viewsBuf = _viewsBuffer!.ByteSpan;
        int viewBase = _viewsCount * ViewEntrySize;


#if NET8_0_OR_GREATER
        MemoryMarshal.Write(viewsBuf.Slice(viewBase), in len);
#else
        MemoryMarshal.Write(viewsBuf.Slice(viewBase), ref len);
#endif

        if (len <= MaxInlineLength)
        {
            // Inline: zero the 12-byte data area then copy value bytes
            viewsBuf.Slice(viewBase + 4, MaxInlineLength).Clear();
            value.CopyTo(viewsBuf.Slice(viewBase + 4));
        }
        else
        {
            // Reference: write 4-byte prefix, then buf_index=0, buf_offset
            value.Slice(0, 4).CopyTo(viewsBuf.Slice(viewBase + 4));
            int bufIdx = 0;
#if NET8_0_OR_GREATER
            MemoryMarshal.Write(viewsBuf.Slice(viewBase + 8), in bufIdx);
#else
            MemoryMarshal.Write(viewsBuf.Slice(viewBase + 8), ref bufIdx);
#endif
            int bufOff = _dataByteOffset;
#if NET8_0_OR_GREATER
            MemoryMarshal.Write(viewsBuf.Slice(viewBase + 12), in bufOff);
#else
            MemoryMarshal.Write(viewsBuf.Slice(viewBase + 12), ref bufOff);
#endif

            // Append to overflow buffer
            int needed = CheckedDataBytes(len);
            if (needed > _dataBuffer!.ByteSpan.Length)
                GrowData(needed);
            value.CopyTo(_dataBuffer.ByteSpan.Slice(_dataByteOffset));
            _dataByteOffset += len;
        }

        _viewsCount++;
        _valueCount++;
    }

    /// <summary>
    /// Batch-writes PLAIN-encoded BYTE_ARRAY values as string/binary views.
    /// Pre-reserves overflow space to avoid per-value growth checks.
    /// </summary>
    internal void WritePlainByteArrayViews(ReadOnlySpan<byte> data, int count)
    {
        // First pass: measure total overflow (values > 12 bytes)
        int totalOverflow = 0;
        int srcPos = 0;
        for (int i = 0; i < count; i++)
        {
            int len = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(srcPos));
            srcPos += 4 + len;
            if (len > MaxInlineLength)
                totalOverflow += len;
        }

        // Pre-reserve overflow space once
        if (totalOverflow > 0)
        {
            int needed = _dataByteOffset + totalOverflow;
            if (needed > _dataBuffer!.ByteSpan.Length)
                GrowData(needed);
        }

        // Second pass: write views with no growth checks
        Span<byte> viewsBuf = _viewsBuffer!.ByteSpan;
        Span<byte> dataBuf = totalOverflow > 0 ? _dataBuffer!.ByteSpan : Span<byte>.Empty;
        srcPos = 0;
        for (int i = 0; i < count; i++)
        {
            int len = BinaryPrimitives.ReadInt32LittleEndian(data.Slice(srcPos));
            srcPos += 4;
            var value = data.Slice(srcPos, len);
            srcPos += len;

            int viewBase = _viewsCount * ViewEntrySize;
#if NET8_0_OR_GREATER
            MemoryMarshal.Write(viewsBuf.Slice(viewBase), in len);
#else
            MemoryMarshal.Write(viewsBuf.Slice(viewBase), ref len);
#endif

            if (len <= MaxInlineLength)
            {
                viewsBuf.Slice(viewBase + 4, MaxInlineLength).Clear();
                value.CopyTo(viewsBuf.Slice(viewBase + 4));
            }
            else
            {
                value.Slice(0, 4).CopyTo(viewsBuf.Slice(viewBase + 4));
                int bufIdx = 0;
#if NET8_0_OR_GREATER
                MemoryMarshal.Write(viewsBuf.Slice(viewBase + 8), in bufIdx);
#else
                MemoryMarshal.Write(viewsBuf.Slice(viewBase + 8), ref bufIdx);
#endif
                int bufOff = _dataByteOffset;
#if NET8_0_OR_GREATER
                MemoryMarshal.Write(viewsBuf.Slice(viewBase + 12), in bufOff);
#else
                MemoryMarshal.Write(viewsBuf.Slice(viewBase + 12), ref bufOff);
#endif
                value.CopyTo(dataBuf.Slice(_dataByteOffset));
                _dataByteOffset += len;
            }

            _viewsCount++;
            _valueCount++;
        }
    }

    /// <summary>Gets the dense views buffer as a read-only byte span (for the build phase).</summary>
    internal ReadOnlySpan<byte> GetDenseViewsSpan() =>
        _viewsBuffer!.ByteSpan.Slice(0, _viewsCount * ViewEntrySize);

    /// <summary>Transfers the views buffer to an ArrowBuffer.</summary>
    internal ArrowBuffer BuildViewsBuffer() => _viewsBuffer!.Build();

    // --- Build methods: transfer ownership to ArrowBuffer ---

    /// <summary>Gets a typed span over the dense value data (for the build phase).</summary>
    public ReadOnlySpan<T> GetValueSpan<T>() where T : unmanaged
    {
        if (_valueBuffer == null) return ReadOnlySpan<T>.Empty;
        var bytes = _valueBuffer.ByteSpan.Slice(0, _valueByteOffset);
        return MemoryMarshal.Cast<byte, T>(bytes);
    }

    /// <summary>
    /// Gets a writable span over the FULL value buffer capacity (rowCount elements).
    /// Used for in-place scatter during nullable array assembly — the dense values
    /// at [0, ValueCount) are scattered rightward into their sparse row positions.
    /// </summary>
    internal Span<T> GetWritableValueSpan<T>() where T : unmanaged
    {
        if (_valueBuffer == null) return Span<T>.Empty;
        return MemoryMarshal.Cast<byte, T>(_valueBuffer.ByteSpan);
    }

    /// <summary>Gets a span over the raw value bytes (for boolean and fixed-size binary build).</summary>
    public ReadOnlySpan<byte> ValueByteSpan =>
        _valueBuffer == null ? ReadOnlySpan<byte>.Empty
        : _valueBuffer.ByteSpan.Slice(0, _physicalType == PhysicalType.Boolean
            ? (_boolBitOffset + 7) / 8
            : _valueByteOffset);

    /// <summary>
    /// Rewrites the accumulated INT96 values in place as 64-bit timestamps of <paramref name="unit"/>.
    /// </summary>
    /// <remarks>
    /// <para>An INT96 is 8 bytes of nanoseconds-within-day followed by a 4-byte Julian day, both
    /// little-endian. The rewrite runs forward over the same buffer: element <c>i</c> is read from
    /// <c>[12i, 12i+12)</c> into locals before its 8 bytes are written at <c>[8i, 8i+8)</c>, and
    /// that write always ends at or before <c>12(i+1)</c>, so it can never clobber a value still to
    /// be read.</para>
    /// <para>The day is read as a <em>signed</em> int32 and the microsecond arithmetic is allowed to
    /// wrap, which together are what make a Spark-written file round-trip. Spark forms an INT96 as
    /// <c>micros + 2440588 * MICROS_PER_DAY</c>, which overflows for a date far enough out and
    /// stores a negative day; reading it back with the same modular arithmetic is the exact inverse
    /// and recovers the microseconds Spark started from. parquet-testing's
    /// <c>int96_from_spark.parquet</c> is the case in point — its year-290000 value comes back
    /// exactly, where a reader that treats the day as unsigned (Arrow C++ does) returns garbage for
    /// it. Nothing a non-overflowed writer can produce comes anywhere near the microsecond range,
    /// so the wrap costs nothing elsewhere.</para>
    /// <para>Nanoseconds are different: <c>timestamp[ns]</c> stops around 1677 and 2262, well
    /// inside the range of dates a correct writer emits — 9999-12-31 is a Spark commonplace. There
    /// the loss would be ours rather than the file's, and there is a remedy to point at, so an
    /// out-of-range value is reported instead of wrapped into a plausible-looking date.</para>
    /// </remarks>
    public void ConvertInt96ToTimestamp(Apache.Arrow.Types.TimeUnit unit)
    {
        if (_int96Converted || _valueBuffer == null)
            return;
        _int96Converted = true;

        const long JulianDayOfUnixEpoch = 2_440_588;
        const long NanosPerDay = 86_400_000_000_000;
        const long MicrosPerDay = 86_400_000_000;

        bool nanoseconds = unit == Apache.Arrow.Types.TimeUnit.Nanosecond;
        var bytes = _valueBuffer.ByteSpan;
        for (int i = 0; i < _valueCount; i++)
        {
            var source = bytes.Slice(i * 12, 12);
            long nanosOfDay = BinaryPrimitives.ReadInt64LittleEndian(source);
            long julianDay = BinaryPrimitives.ReadInt32LittleEndian(source.Slice(8));
            long day = julianDay - JulianDayOfUnixEpoch;

            long value;
            if (nanoseconds)
            {
                try
                {
                    value = checked(day * NanosPerDay + nanosOfDay);
                }
                catch (OverflowException)
                {
                    throw new ParquetFormatException(Int96NanosecondRangeMessage(i, julianDay, nanosOfDay));
                }
            }
            else
            {
                // Floor, not truncate-toward-zero: the negative part of a pre-1970 timestamp lives
                // entirely in `day`, so flooring the (normally non-negative) intra-day remainder
                // keeps the result monotonic in the value it came from.
                long micros = nanosOfDay / 1000;
                if (nanosOfDay < 0 && nanosOfDay % 1000 != 0)
                    micros--;
                value = unchecked(day * MicrosPerDay + micros);
            }

            BinaryPrimitives.WriteInt64LittleEndian(bytes.Slice(i * 8, 8), value);
        }

        _elementSize = sizeof(long);
        _valueByteOffset = _valueCount * sizeof(long);
    }

    /// <summary>
    /// Narrows an extended-precision timestamp column's 12-byte little-endian values to 64-bit counts in
    /// <paramref name="target"/>, rescaling from the unit the file declared.
    /// </summary>
    /// <remarks>
    /// <para>The narrowing is in place: eight bytes is less than twelve, so the values move down over
    /// themselves and no second buffer is needed. Idempotent, because Build and BuildDense both call the
    /// hook and a repeated pass would re-read already-narrowed values.</para>
    ///
    /// <para>Out of range is the ORDINARY case here, not evidence of a corrupt file -- year 9999 in
    /// nanoseconds is exactly what the wider carrier exists to hold, and Arrow timestamps are int64. So it
    /// is reported, with a remedy named, rather than wrapped into a plausible-looking date.</para>
    /// </remarks>
    public void ConvertExtendedTimestamp(Metadata.TimeUnit declared, Apache.Arrow.Types.TimeUnit target)
    {
        if (_int96Converted || _valueBuffer == null)
            return;
        _int96Converted = true;

        long fromScale = ExtendedTimestamp.ScaleOf(declared);
        long toScale = ExtendedTimestamp.ScaleOf(target);

        var bytes = _valueBuffer.ByteSpan;
        for (int i = 0; i < _valueCount; i++)
        {
            var source = bytes.Slice(i * ExtendedTimestamp.ByteWidth, ExtendedTimestamp.ByteWidth);
            var rescaled = ExtendedTimestamp.Rescale(ExtendedTimestamp.Read(source), fromScale, toScale);

            if (!ExtendedTimestamp.TryToInt64(rescaled, out long value))
                throw new ParquetFormatException(ExtendedTimestampRangeMessage(i, rescaled, target));

            BinaryPrimitives.WriteInt64LittleEndian(bytes.Slice(i * sizeof(long), sizeof(long)), value);
        }

        _elementSize = sizeof(long);
        _valueByteOffset = _valueCount * sizeof(long);
    }

    private string ExtendedTimestampRangeMessage(
        int index, Int128 value, Apache.Arrow.Types.TimeUnit target)
    {
        string where = _columnPath == null ? string.Empty : $" of column '{_columnPath}'";
        // Microseconds already span +/-292,000 years, so a value that overflows THAT is past anything a
        // date can mean and only the raw bytes are left to offer.
        string remedy = target == Apache.Arrow.Types.TimeUnit.Microsecond
            ? "Read the file with ParquetReadOptions { ExtendedTimestampOutput = " +
              "ExtendedTimestampOutputKind.FixedSizeBinary } for the raw bytes."
            : "This is the ExtendedTimestampOutputKind.Timestamp mode, which keeps the file's declared " +
              "unit. Drop back to the default ExtendedTimestampOutputKind.TimestampMicroseconds to read " +
              "the column at microsecond precision, or ExtendedTimestampOutputKind.FixedSizeBinary for " +
              "the raw bytes.";

        return $"Extended-precision timestamp at index {index}{where} is {value} {target} since the " +
            $"epoch, which is outside the range of a 64-bit Arrow timestamp. {remedy}";
    }

    private string Int96NanosecondRangeMessage(int index, long julianDay, long nanosOfDay)
    {
        string where = _columnPath == null ? string.Empty : $" of column '{_columnPath}'";
        return $"INT96 value at index {index}{where} (Julian day {julianDay}, {nanosOfDay} ns into " +
            "the day) is outside the range of timestamp[ns] (1677-09-21 to 2262-04-11). Read the " +
            "file with ParquetReadOptions { Int96Output = Int96OutputKind.TimestampMicroseconds } " +
            "for a timestamp, or Int96OutputKind.FixedSizeBinary for the raw bytes.";
    }

    /// <summary>Transfers the value buffer to an ArrowBuffer.</summary>
    public ArrowBuffer BuildValueBuffer()
    {
        return _valueBuffer?.Build() ?? ArrowBuffer.Empty;
    }

    /// <summary>Disposes the value buffer (after data has been copied elsewhere).</summary>
    public void DisposeValueBuffer()
    {
        _valueBuffer?.Dispose();
        _valueBuffer = null;
    }

    /// <summary>Gets the offsets span (for byte array build).</summary>
    public ReadOnlySpan<int> GetOffsetsSpan() =>
        _offsetsBuffer!.Span.Slice(0, _offsetsCount);

    /// <summary>Gets the large offsets span (for large byte array build).</summary>
    public ReadOnlySpan<long> GetLargeOffsetsSpan() =>
        _largeOffsetsBuffer!.Span.Slice(0, _offsetsCount);

    /// <summary>Gets the data span (for byte array build).</summary>
    public ReadOnlySpan<byte> GetDataSpan() =>
        _dataBuffer!.ByteSpan.Slice(0, _dataByteOffset);

    /// <summary>Transfers the offsets buffer to an ArrowBuffer.</summary>
    public ArrowBuffer BuildOffsetsBuffer()
    {
        return _offsetsBuffer!.Build();
    }

    /// <summary>Disposes the offsets buffer.</summary>
    public void DisposeOffsetsBuffer()
    {
        _offsetsBuffer?.Dispose();
        _offsetsBuffer = null;
    }

    /// <summary>Transfers the large offsets buffer to an ArrowBuffer.</summary>
    public ArrowBuffer BuildLargeOffsetsBuffer()
    {
        return _largeOffsetsBuffer!.Build();
    }

    /// <summary>Disposes the large offsets buffer.</summary>
    public void DisposeLargeOffsetsBuffer()
    {
        _largeOffsetsBuffer?.Dispose();
        _largeOffsetsBuffer = null;
    }

    /// <summary>Transfers the data buffer to an ArrowBuffer.</summary>
    public ArrowBuffer BuildDataBuffer()
    {
        // Only the bytes written: the buffer was sized at 32 bytes a value, which short strings come nowhere near.
        return _dataBuffer!.Build(_dataByteOffset);
    }

    /// <summary>
    /// Trims the accumulated state so that only the first <paramref name="maxRows"/> rows
    /// are retained. For flat columns (MaxRepLevel == 0) this limits def levels to
    /// <paramref name="maxRows"/> entries. For repeated columns it scans rep levels to
    /// find the value cutoff corresponding to <paramref name="maxRows"/> row boundaries.
    /// </summary>
    internal void LimitToRows(int maxRows)
    {
        if (MaxRepLevel > 0)
        {
            // Repeated: find value count for maxRows rows by counting rep-level-zero entries.
            var reps = _repLevels.AsSpan(0, _repLevelCount);
            int rowsSeen = 0;
            int valueCutoff = 0;
            for (int i = 0; i < reps.Length; i++)
            {
                if (reps[i] == 0)
                    rowsSeen++;
                if (rowsSeen > maxRows)
                    break;
                valueCutoff = i + 1;
            }
            _repLevelCount = valueCutoff;
            LimitValues(valueCutoff);
        }
        else
        {
            LimitValues(maxRows);
        }
    }

    /// <summary>
    /// Trims def levels and value counters to exactly <paramref name="count"/> entries.
    /// </summary>
    private void LimitValues(int count)
    {
        if (_defLevels != null && _defLevelCount > count)
        {
            // Nullable: recount non-nulls from the first 'count' def levels.
            int nonNulls = 0;
            for (int i = 0; i < count; i++)
            {
                if (_defLevels[i] == MaxDefLevel)
                    nonNulls++;
            }
            _defLevelCount = count;
            _valueCount = nonNulls;
            AdjustValueCounters(nonNulls);
        }
        else if (_defLevels == null && _valueCount > count)
        {
            // Non-nullable: value count == row count.
            _valueCount = count;
            AdjustValueCounters(count);
        }
    }

    private void AdjustValueCounters(int newValueCount)
    {
        switch (_physicalType)
        {
            case PhysicalType.Boolean:
                _boolBitOffset = newValueCount;
                break;
            case PhysicalType.ByteArray:
                if (_byteArrayOutput == ByteArrayOutputKind.ViewType)
                    _viewsCount = newValueCount;
                else
                    _offsetsCount = newValueCount + 1;
                // _dataByteOffset is left unchanged — extra data bytes are harmless.
                break;
            default:
                _valueByteOffset = newValueCount * _elementSize;
                break;
        }
    }

    public void Dispose()
    {
        IndexSink?.Dispose();
        if (_pageMask != null)
        {
            ArrayPool<byte>.Shared.Return(_pageMask);
            _pageMask = null;
        }

        if (_defLevels != null)
        {
            ArrayPool<byte>.Shared.Return(_defLevels);
            _defLevels = null;
        }
        if (_repLevels != null)
        {
            ArrayPool<byte>.Shared.Return(_repLevels);
            _repLevels = null;
        }
        _valueBuffer?.Dispose();
        _offsetsBuffer?.Dispose();
        _largeOffsetsBuffer?.Dispose();
        _viewsBuffer?.Dispose();
        _dataBuffer?.Dispose();
    }

}

/// <summary>
/// Factory to construct the correct Arrow array type from <see cref="ArrayData"/>.
/// </summary>
internal static class ArrowArrayFactory
{
    public static IArrowArray BuildArray(ArrayData data) =>
        data.DataType switch
        {
            BooleanType => new BooleanArray(data),
            Int8Type => new Int8Array(data),
            UInt8Type => new UInt8Array(data),
            Int16Type => new Int16Array(data),
            UInt16Type => new UInt16Array(data),
            Int32Type => new Int32Array(data),
            UInt32Type => new UInt32Array(data),
            Int64Type => new Int64Array(data),
            UInt64Type => new UInt64Array(data),
#if NET6_0_OR_GREATER
            HalfFloatType => new HalfFloatArray(data),
#endif
            FloatType => new FloatArray(data),
            DoubleType => new DoubleArray(data),
            Date32Type => new Date32Array(data),
            Time32Type => new Time32Array(data),
            Time64Type => new Time64Array(data),
            TimestampType => new TimestampArray(data),
            Apache.Arrow.Types.StringType => new StringArray(data),
            BinaryType => new BinaryArray(data),
            StringViewType => new StringViewArray(data),
            BinaryViewType => new BinaryViewArray(data),
            LargeStringType => new LargeStringArray(data),
            LargeBinaryType => new LargeBinaryArray(data),
            Decimal32Type => new Decimal32Array(data),
            Decimal64Type => new Decimal64Array(data),
            Decimal128Type => new Decimal128Array(data),
            Decimal256Type => new Decimal256Array(data),
            FixedSizeBinaryType => new FixedSizeBinaryArray(data),
            // A column of the null logical type (pyarrow's pa.null()). The batched read slices every
            // leaf through here, so without this case such a column could be read whole but not in batches.
            NullType => new NullArray(data),
            // ExtensionType: rebuild the storage array with the inner storage
            // type, then wrap via CreateArray. This covers GuidType today and
            // any future extension whose storage type we already know how to
            // build.
            ExtensionType ext => ext.CreateArray(
                BuildArray(new ArrayData(ext.StorageType, data.Length, data.NullCount, data.Offset, data.Buffers, data.Children, data.Dictionary))),
            _ => throw new NotSupportedException($"Cannot construct Arrow array for type '{data.DataType.Name}'."),
        };
}
