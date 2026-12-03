// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Parquet.Metadata;

namespace EngineeredWood.Parquet.Data;

/// <summary>
/// Converts an Arrow <see cref="Schema"/> to a flat list of Parquet <see cref="SchemaElement"/>s.
/// Reverse of <see cref="ArrowSchemaConverter"/>.
/// </summary>
internal static class ArrowToSchemaConverter
{
    /// <summary>
    /// Converts an Arrow schema to a flat list of Parquet schema elements
    /// (pre-order traversal with root "schema" element).
    /// </summary>
    public static IReadOnlyList<SchemaElement> Convert(
        Apache.Arrow.Schema arrowSchema, ParquetWriteOptions? options = null)
    {
        var elements = new List<SchemaElement>();

        // Root schema element
        elements.Add(new SchemaElement
        {
            Name = "schema",
            NumChildren = arrowSchema.FieldsList.Count,
        });

        foreach (var field in arrowSchema.FieldsList)
            AddField(elements, field, parentPath: string.Empty, options);

        return elements;
    }

    /// <summary>
    /// The root's children in a pre-order schema such as <see cref="Convert"/> returns: element <c>i</c> describes
    /// top-level field <c>i</c>. Each child's subtree is skipped by its <c>NumChildren</c>, so a nested element that
    /// shares a top-level field's name is never mistaken for it.
    /// </summary>
    internal static SchemaElement[] TopLevelElements(IReadOnlyList<SchemaElement> schema)
    {
        int count = schema.Count == 0 ? 0 : schema[0].NumChildren ?? 0;
        var topLevel = new SchemaElement[count];
        int next = 1;
        for (int i = 0; i < count; i++)
        {
            topLevel[i] = schema[next];
            next = SkipSubtree(schema, next);
        }
        return topLevel;
    }

    /// <summary>The index just past the subtree rooted at <paramref name="index"/>.</summary>
    private static int SkipSubtree(IReadOnlyList<SchemaElement> schema, int index)
    {
        int children = schema[index].NumChildren ?? 0;
        index++;
        for (int c = 0; c < children; c++)
            index = SkipSubtree(schema, index);
        return index;
    }

    /// <summary>
    /// The schema element of flat top-level field <paramref name="column"/>, taken from
    /// <see cref="TopLevelElements"/> by position, never by name.
    /// </summary>
    internal static SchemaElement FlatLeafElement(SchemaElement[] topLevel, int column, Field field)
    {
        if ((uint)column < (uint)topLevel.Length
            && topLevel[column] is { Type: not null } element
            && string.Equals(element.Name, field.Name, StringComparison.Ordinal))
        {
            return element;
        }

        throw new InvalidOperationException($"Schema element not found for field '{field.Name}'.");
    }

    private static void AddField(
        List<SchemaElement> elements, Field field, string parentPath, ParquetWriteOptions? options)
    {
        string path = parentPath.Length == 0 ? field.Name : parentPath + "." + field.Name;
        var repetition = field.IsNullable
            ? FieldRepetitionType.Optional
            : FieldRepetitionType.Required;

        int? fieldId = GetFieldId(field);

        switch (field.DataType)
        {
            case StructType structType:
                AddStructField(elements, field.Name, repetition, structType, path, options, fieldId);
                return;

            case ListType listType:
                AddListField(elements, field.Name, repetition, listType.ValueField, path, options, fieldId);
                return;

            // Parquet has no fixed-size list, so it writes as an ordinary LIST — the same thing
            // PyArrow, Polars, and DuckDB put on disk. The width lives only in Arrow, and is lost.
            case FixedSizeListType fixedListType:
                AddListField(elements, field.Name, repetition, fixedListType.ValueField, path, options, fieldId);
                return;

            case MapType mapType:
                AddMapField(elements, field.Name, repetition, mapType, path, options, fieldId);
                return;

            // ExtensionType over a nested storage type: emit the storage as a
            // group, with the matching Parquet logical-type annotation. The
            // VARIANT extension takes this path.
            case ExtensionType ext when ext.StorageType is StructType extStruct:
                AddStructField(elements, field.Name, repetition, extStruct, path, options, fieldId,
                    logicalType: GetExtensionLogicalType(ext));
                return;

            // Over a list, fixed-size list or map storage, the extension is written as that storage, as one over a
            // flat storage is: no extension annotates any of them. Every writer already decomposes such a column as
            // nested (ParquetFileWriter.IsNestedType, NestedLevelWriter), so only the schema refused it, as "type
            // 'list' is not supported": while ext<list<large_string>> was written, because ByteArrayLayoutNormalizer
            // unwraps the extension when it converts the strings (sibling-divergence audit finding #9).
            case ExtensionType ext when ParquetFileWriter.IsNestedType(ext.StorageType):
                AddField(elements, new Field(field.Name, ext.StorageType, field.IsNullable, field.Metadata),
                    parentPath, options);
                return;
        }

        var (physicalType, typeLength, logicalType, convertedType, scale, precision) =
            MapArrowType(field.DataType, ExtendedTimestampRequested(field, path, parentPath, options));

        elements.Add(new SchemaElement
        {
            Name = field.Name,
            Type = physicalType,
            TypeLength = typeLength,
            RepetitionType = repetition,
            LogicalType = logicalType,
            ConvertedType = convertedType,
            Scale = scale,
            Precision = precision,
            FieldId = fieldId,
        });
    }

    /// <summary>
    /// Extracts Parquet field_id from Arrow Field metadata.
    /// Looks for <c>PARQUET:field_id</c> or <c>field_id</c> keys.
    /// </summary>
    private static int? GetFieldId(Field field)
    {
        if (field.Metadata is null)
            return null;

        if (field.Metadata.TryGetValue("PARQUET:field_id", out string? id1) &&
            int.TryParse(id1, out int fid1))
            return fid1;

        if (field.Metadata.TryGetValue("field_id", out string? id2) &&
            int.TryParse(id2, out int fid2))
            return fid2;

        return null;
    }

    /// <summary>
    /// Whether this leaf was named in <see cref="ParquetWriteOptions.ExtendedTimestampColumns"/>.
    /// </summary>
    /// <remarks>
    /// Nested paths are REFUSED rather than ignored. The schema is built here, but the physical type the
    /// data is actually written with is decided independently by NestedLevelWriter, which does not see
    /// these options -- so honouring a nested request here would produce a file whose footer says
    /// FIXED_LEN_BYTE_ARRAY(12) over pages holding INT64. Silently ignoring it would be almost as bad: the
    /// caller asked for a carrier and would get an ordinary column with no indication.
    /// </remarks>
    private static bool ExtendedTimestampRequested(
        Field field, string path, string parentPath, ParquetWriteOptions? options)
    {
        if (options is null || !options.IsExtendedTimestampColumn(path))
            return false;

        if (field.DataType is not TimestampType)
        {
            throw new NotSupportedException(
                $"Column '{path}' is named in ParquetWriteOptions.ExtendedTimestampColumns but is " +
                $"'{field.DataType.Name}', not a timestamp. Only a timestamp column has an " +
                "extended-precision carrier to be written as.");
        }

        if (parentPath.Length != 0)
        {
            throw new NotSupportedException(
                $"Column '{path}' is named in ParquetWriteOptions.ExtendedTimestampColumns but is nested. " +
                "The extended-precision timestamp carrier is supported for top-level columns only.");
        }

        return true;
    }

    private static void AddStructField(
        List<SchemaElement> elements, string name,
        FieldRepetitionType repetition, StructType structType, string path, ParquetWriteOptions? options,
        int? fieldId = null, LogicalType? logicalType = null)
    {
        elements.Add(new SchemaElement
        {
            Name = name,
            RepetitionType = repetition,
            NumChildren = structType.Fields.Count,
            FieldId = fieldId,
            LogicalType = logicalType,
        });

        foreach (var child in structType.Fields)
            AddField(elements, child, path, options);
    }

    /// <summary>
    /// Whether the written schema carries an annotation for <paramref name="ext"/>, from
    /// <see cref="GetExtensionLogicalType"/> or <see cref="MapExtensionType"/>. Every other extension
    /// is written as its bare storage.
    /// </summary>
    internal static bool AnnotatesExtension(ExtensionType ext) =>
        ext.Name is "arrow.parquet.variant" or "arrow.uuid";

    /// <summary>
    /// Maps an Arrow <see cref="ExtensionType"/> name to the Parquet logical
    /// type annotation that should ride with the storage layout. Returns null
    /// for any extension we don't have a specialised mapping for; callers
    /// then write the bare storage with no annotation.
    /// </summary>
    private static LogicalType? GetExtensionLogicalType(ExtensionType ext) => ext.Name switch
    {
        "arrow.parquet.variant" => new LogicalType.VariantType(),
        _ => null,
    };

    private static void AddListField(
        List<SchemaElement> elements, string name,
        FieldRepetitionType repetition, Field elementField, string path, ParquetWriteOptions? options,
        int? fieldId = null)
    {
        // 3-level encoding: optional/required group (LIST) → repeated group "list" → element
        elements.Add(new SchemaElement
        {
            Name = name,
            RepetitionType = repetition,
            NumChildren = 1,
            LogicalType = new LogicalType.ListType(),
            ConvertedType = ConvertedType.List,
            FieldId = fieldId,
        });

        // Repeated group "list" with one child
        elements.Add(new SchemaElement
        {
            Name = "list",
            RepetitionType = FieldRepetitionType.Repeated,
            NumChildren = 1,
        });

        // Element field
        AddField(elements, elementField, path + ".list", options);
    }

    private static void AddMapField(
        List<SchemaElement> elements, string name,
        FieldRepetitionType repetition, MapType mapType, string path, ParquetWriteOptions? options,
        int? fieldId = null)
    {
        // optional/required group (MAP) → repeated group "key_value" → key + value
        elements.Add(new SchemaElement
        {
            Name = name,
            RepetitionType = repetition,
            NumChildren = 1,
            LogicalType = new LogicalType.MapType(),
            ConvertedType = ConvertedType.Map,
            FieldId = fieldId,
        });

        // Repeated group "key_value" with 2 children
        elements.Add(new SchemaElement
        {
            Name = "key_value",
            RepetitionType = FieldRepetitionType.Repeated,
            NumChildren = 2,
        });

        // Key field (always required)
        var keyField = new Field(
            mapType.KeyField.Name, mapType.KeyField.DataType, nullable: false, mapType.KeyField.Metadata);
        AddField(elements, keyField, path + ".key_value", options);

        // Value field
        AddField(elements, mapType.ValueField, path + ".key_value", options);
    }

    /// <summary>
    /// Maps an Arrow type to Parquet physical type and annotations.
    /// </summary>
    internal static (
        PhysicalType PhysicalType,
        int? TypeLength,
        LogicalType? LogicalType,
        ConvertedType? ConvertedType,
        int? Scale,
        int? Precision)
        MapArrowType(IArrowType arrowType, bool extendedTimestamp = false)
    {
        var mapped = arrowType switch
        {
            BooleanType => (PhysicalType.Boolean, null, null, null, null, null),

            Int8Type => (PhysicalType.Int32, null,
                new LogicalType.IntType(8, true), ConvertedType.Int8, null, null),
            Int16Type => (PhysicalType.Int32, null,
                new LogicalType.IntType(16, true), ConvertedType.Int16, null, null),
            Int32Type => (PhysicalType.Int32, null, null, null, null, null),
            Int64Type => (PhysicalType.Int64, null, null, null, null, null),

            UInt8Type => (PhysicalType.Int32, null,
                new LogicalType.IntType(8, false), ConvertedType.Uint8, null, null),
            UInt16Type => (PhysicalType.Int32, null,
                new LogicalType.IntType(16, false), ConvertedType.Uint16, null, null),
            UInt32Type => (PhysicalType.Int32, null,
                new LogicalType.IntType(32, false), ConvertedType.Uint32, null, null),
            UInt64Type => (PhysicalType.Int64, null,
                new LogicalType.IntType(64, false), ConvertedType.Uint64, null, null),

            FloatType => (PhysicalType.Float, null, null, null, null, null),
            DoubleType => (PhysicalType.Double, null, null, null, null, null),

            Apache.Arrow.Types.StringType => (PhysicalType.ByteArray, null,
                new LogicalType.StringType(), ConvertedType.Utf8, null, null),
            LargeStringType => (PhysicalType.ByteArray, null,
                new LogicalType.StringType(), ConvertedType.Utf8, null, null),
            StringViewType => (PhysicalType.ByteArray, null,
                new LogicalType.StringType(), ConvertedType.Utf8, null, null),
            BinaryType => (PhysicalType.ByteArray, null, null, null, null, null),
            LargeBinaryType => (PhysicalType.ByteArray, null, null, null, null, null),
            BinaryViewType => (PhysicalType.ByteArray, null, null, null, null, null),

            Date32Type => (PhysicalType.Int32, null,
                new LogicalType.DateType(), ConvertedType.Date, null, null),

            // The extended-precision carrier (apache/parquet-format#600). converted_type is deliberately
            // OMITTED: TIMESTAMP_MILLIS and TIMESTAMP_MICROS are defined for INT64 only, so a reader that
            // understands converted types but not the new logical-type carrier would decode twelve bytes
            // as eight. parquet-java suppresses it for the same reason.
            TimestampType extended when extendedTimestamp => (
                PhysicalType.FixedLenByteArray, ExtendedTimestamp.ByteWidth,
                new LogicalType.TimestampType(extended.Timezone != null, MapTimeUnit(extended.Unit)),
                null, null, null),

            TimestampType ts => (PhysicalType.Int64, null,
                new LogicalType.TimestampType(
                    ts.Timezone != null,
                    MapTimeUnit(ts.Unit)),
                // The deprecated converted_type has NO nanosecond variant — labeling ns as micros makes
                // converted_type-trusting readers misinterpret the values 1000x. Omit it for ns (per spec:
                // only the inline LogicalType describes nanoseconds).
                ts.Unit switch
                {
                    Apache.Arrow.Types.TimeUnit.Millisecond => ConvertedType.TimestampMillis,
                    Apache.Arrow.Types.TimeUnit.Nanosecond => (ConvertedType?)null,
                    _ => ConvertedType.TimestampMicros,
                },
                null, null),

            Time32Type t32 => (PhysicalType.Int32, null,
                new LogicalType.TimeType(false, MapTimeUnit(t32.Unit)),
                ConvertedType.TimeMillis,
                null, null),

            Time64Type t64 => (PhysicalType.Int64, null,
                new LogicalType.TimeType(false, MapTimeUnit(t64.Unit)),
                // No converted_type nanosecond variant exists — omit for ns (see the timestamp note above).
                t64.Unit == Apache.Arrow.Types.TimeUnit.Nanosecond ? (ConvertedType?)null : ConvertedType.TimeMicros,
                null, null),

            HalfFloatType => (PhysicalType.FixedLenByteArray, 2,
                new LogicalType.Float16Type(), null, null, null),

            // Decimal types: order matters — more specific before FixedSizeBinaryType
            Decimal32Type d32 => (PhysicalType.Int32, null,
                new LogicalType.DecimalType(d32.Scale, d32.Precision),
                ConvertedType.Decimal, d32.Scale, d32.Precision),
            Decimal64Type d64 => (PhysicalType.Int64, null,
                new LogicalType.DecimalType(d64.Scale, d64.Precision),
                ConvertedType.Decimal, d64.Scale, d64.Precision),
            // The wide decimals take their layout from the PRECISION, not the Arrow type (#504): INT32 to 9
            // digits, INT64 to 18, then the narrowest FIXED_LEN_BYTE_ARRAY — what Spark writes. Every
            // producer, and Delta's write normalization, hands over Decimal128 whatever the precision.
            Decimal128Type d128 => MapWideDecimal(d128.Precision, d128.Scale),
            Decimal256Type d256 => MapWideDecimal(d256.Precision, d256.Scale),

            FixedSizeBinaryType fsb => (PhysicalType.FixedLenByteArray, fsb.ByteWidth,
                null, null, null, null),

            // Run-end encoding is a write-side memory layout, not a type: no Parquet file holds runs, so
            // the column writes as its VALUE type and a reader cannot tell the difference. Nested value
            // types are refused rather than unwrapped — a group is decomposed into leaves by
            // NestedLevelWriter, which walks rows and has no run-aware path.
            RunEndEncodedType ree => ree.ValuesDataType is StructType or ListType or MapType
                    or LargeListType or FixedSizeListType
                ? throw new NotSupportedException(
                    $"A run-end encoded column of '{ree.ValuesDataType.Name}' is not supported for Parquet "
                    + "writing; only flat value types are.")
                : MapArrowType(ree.ValuesDataType),

            // ExtensionType: encode using the storage type's physical layout,
            // and emit the matching logical-type annotation when we recognise
            // the extension by name. arrow.uuid -> UuidType + FLBA(16). Any
            // other extension over a supported storage type round-trips as the
            // raw storage (no annotation), which still preserves the data.
            ExtensionType ext => MapExtensionType(ext),

            _ => throw new NotSupportedException(
                $"Arrow type '{arrowType.Name}' is not supported for Parquet writing."),
        };

        // Arrow allows a negative scale, or one above the precision; Parquet's DECIMAL does not, and
        // readers drop such an annotation and read the bare integers (parquet-format 2.14, GH-606). arrow
        // C++ and parquet-java refuse to write one, and so does this: a file that silently loses its
        // decimal type is worse than an error.
        if (mapped.LogicalType is LogicalType.DecimalType { Scale: var scale, Precision: var precision }
            && (scale < 0 || scale > precision))
        {
            throw new NotSupportedException(
                $"Arrow type '{arrowType}' has scale {scale} and precision {precision}; Parquet's DECIMAL "
                + "requires 0 <= scale <= precision. Cast the column to a decimal type that satisfies it.");
        }

        return mapped;
    }

    private static (
        PhysicalType PhysicalType,
        int? TypeLength,
        LogicalType? LogicalType,
        ConvertedType? ConvertedType,
        int? Scale,
        int? Precision)
        MapWideDecimal(int precision, int scale)
    {
        var (physicalType, typeLength) = DecimalNarrowing.PhysicalTypeFor(precision);
        return (physicalType, typeLength, new LogicalType.DecimalType(scale, precision),
            ConvertedType.Decimal, scale, precision);
    }

    private static (
        PhysicalType PhysicalType,
        int? TypeLength,
        LogicalType? LogicalType,
        ConvertedType? ConvertedType,
        int? Scale,
        int? Precision)
        MapExtensionType(ExtensionType ext)
    {
        // An extension the writer does not annotate is written as its bare storage, logical type and all. Keeping
        // only the converted type left a UINT_64 column without INT(64, false), so a reader that goes by the logical
        // type decoded its unsigned statistics as signed and pruned rows it held; and a storage with no converted
        // type (TIMESTAMP(NANOS), FLOAT16) went out with no annotation at all.
        var (phys, len, storageLogical, conv, scale, prec) = MapArrowType(ext.StorageType);
        LogicalType? logical = ext.Name switch
        {
            "arrow.uuid" => new LogicalType.UuidType(),
            _ => storageLogical,
        };
        return (phys, len, logical, conv, scale, prec);
    }

    private static Metadata.TimeUnit MapTimeUnit(Apache.Arrow.Types.TimeUnit unit) => unit switch
    {
        Apache.Arrow.Types.TimeUnit.Millisecond => Metadata.TimeUnit.Millis,
        Apache.Arrow.Types.TimeUnit.Microsecond => Metadata.TimeUnit.Micros,
        Apache.Arrow.Types.TimeUnit.Nanosecond => Metadata.TimeUnit.Nanos,

        // Parquet's TIMESTAMP and TIME annotations have only MILLIS, MICROS and NANOS — there is no
        // SECOND unit to map onto. The original `_ => Micros` fallback relabelled the values without
        // rescaling them, which was silent corruption; refusing outright made a whole Arrow type
        // unwritable. Both are now moot: TimeUnitRescaler has already multiplied a second-precision
        // column into milliseconds by the time any schema is derived from it, and the caller's
        // original unit is preserved in ARROW:schema. Reaching this arm therefore means a unit that
        // pass does not know about, which is a mapping bug rather than a caller error.
        _ => throw new NotSupportedException(
            $"Parquet timestamps and times have no {unit}-precision unit (only milliseconds, "
            + "microseconds and nanoseconds), and it was not rescaled before the schema was built."),
    };
}
