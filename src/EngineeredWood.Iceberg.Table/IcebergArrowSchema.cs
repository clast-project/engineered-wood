// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using Apache.Arrow;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>The Arrow schema an Iceberg schema's rows are read as.</summary>
/// <remarks>
/// <para>Each Iceberg type has one Arrow type, whatever the files hold:</para>
/// <list type="table">
/// <listheader><term>Iceberg type</term><description>Arrow type</description></listheader>
/// <item><term>boolean, int, long, float, double</term><description>bool, int32, int64, float32, float64</description></item>
/// <item><term>decimal(P, S)</term><description>decimal128(P, S)</description></item>
/// <item><term>date, time</term><description>date32, time64[us]</description></item>
/// <item><term>timestamp, timestamp_ns</term><description>timestamp[us] and timestamp[ns], with no zone</description></item>
/// <item><term>timestamptz, timestamptz_ns</term><description>timestamp[us, UTC] and timestamp[ns, UTC]</description></item>
/// <item><term>string, binary</term><description>utf8, binary</description></item>
/// <item><term>uuid, fixed(L)</term><description>fixed_size_binary(16), fixed_size_binary(L)</description></item>
/// <item><term>geometry, geography</term><description>binary (WKB)</description></item>
/// <item><term>variant</term><description>the <c>arrow.parquet.variant</c> extension over
/// <c>struct&lt;metadata: binary, value: binary&gt;</c>, a shredded variant reassembled into that form</description></item>
/// <item><term>unknown</term><description>null</description></item>
/// <item><term>struct, list, map</term><description>struct, list (element <c>element</c>), map (<c>key</c>, <c>value</c>)</description></item>
/// <item><term>struct with no fields</term><description>null: an Arrow struct must have a field. Such a struct is
/// read only where it is null in every row, as <c>_partition</c> of an unpartitioned table is; a reader refuses a
/// non-null one.</description></item>
/// </list>
/// <para>A field is nullable unless it is required, and carries its id under <c>PARQUET:field_id</c>, as PyArrow and
/// arrow-rs spell it.</para>
/// </remarks>
public static class IcebergArrowSchema
{
    /// <summary>The Arrow field-metadata key that carries a field's Iceberg id.</summary>
    public const string FieldIdKey = "PARQUET:field_id";

    /// <summary>The Arrow schema rows of <paramref name="schema"/> are read as.</summary>
    /// <exception cref="NotSupportedException">The schema holds a type with no Arrow type here.</exception>
    public static Apache.Arrow.Schema ToArrowSchema(Schema schema)
    {
        if (schema is null)
            throw new ArgumentNullException(nameof(schema));
        var builder = new Apache.Arrow.Schema.Builder();
        foreach (var field in schema.Fields)
            builder.Field(ToArrowField(field));
        return builder.Build();
    }

    /// <summary>The Arrow field <paramref name="field"/> is read as.</summary>
    /// <exception cref="NotSupportedException">The field's type has no Arrow type here.</exception>
    public static Field ToArrowField(NestedField field)
    {
        if (field is null)
            throw new ArgumentNullException(nameof(field));
        return Field(field.Id, field.Name, field.Type, nullable: !field.IsRequired);
    }

    /// <summary>The Arrow type values of <paramref name="type"/> are read as.</summary>
    /// <exception cref="NotSupportedException">The type has no Arrow type here.</exception>
    public static A.IArrowType ToArrowType(IcebergType type) => type switch
    {
        BooleanType => A.BooleanType.Default,
        IntegerType => A.Int32Type.Default,
        LongType => A.Int64Type.Default,
        FloatType => A.FloatType.Default,
        DoubleType => A.DoubleType.Default,
        DecimalType d => new A.Decimal128Type(d.Precision, d.Scale),
        DateType => A.Date32Type.Default,
        TimeType => new A.Time64Type(A.TimeUnit.Microsecond),
        TimestampType => new A.TimestampType(A.TimeUnit.Microsecond, (string?)null),
        TimestamptzType => new A.TimestampType(A.TimeUnit.Microsecond, "UTC"),
        TimestampNsType => new A.TimestampType(A.TimeUnit.Nanosecond, (string?)null),
        TimestamptzNsType => new A.TimestampType(A.TimeUnit.Nanosecond, "UTC"),
        StringType => A.StringType.Default,
        BinaryType or GeometryType or GeographyType => A.BinaryType.Default,
        UuidType => new A.FixedSizeBinaryType(16),
        FixedType f => new A.FixedSizeBinaryType(f.Length),
        VariantType => Apache.Arrow.VariantType.Default,
        UnknownType => A.NullType.Default,
        StructType { Fields.Count: 0 } => A.NullType.Default,
        StructType s => new A.StructType(s.Fields.Select(ToArrowField).ToList()),
        ListType l => new A.ListType(Field(l.ElementId, "element", l.ElementType, !l.ElementRequired)),
        MapType m => new A.MapType(
            Field(m.KeyId, "key", m.KeyType, nullable: false),
            Field(m.ValueId, "value", m.ValueType, !m.ValueRequired)),
        _ => throw new NotSupportedException($"Iceberg type {type} has no Arrow type in this reader yet."),
    };

    private static Field Field(int id, string name, IcebergType type, bool nullable) =>
        new(name, ToArrowType(type), nullable,
            [new KeyValuePair<string, string>(FieldIdKey, id.ToString(CultureInfo.InvariantCulture))]);
}
