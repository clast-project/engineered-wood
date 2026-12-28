// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.Schema;

/// <summary>
/// The <c>void</c> primitive (Spark's <c>NullType</c>), whose every value is NULL: PROTOCOL.md, "Void Type". Spark
/// created such columns (<c>CREATE TABLE t (v VOID)</c>, <c>SELECT NULL AS v</c>) long before the protocol described
/// them, so no table feature gates the type. Delta Kernel reads them from 4.5 (delta-io/delta#8369). No data file
/// stores one: a writer must leave the column out of the Parquet schema, though Spark's statistics still give it a
/// <c>nullCount</c>.
/// </summary>
internal static class VoidType
{
    public const string TypeName = "void";

    public static bool Is(DeltaDataType type) => type is PrimitiveType { TypeName: TypeName };

    /// <summary>Whether <paramref name="type"/> is <c>void</c>, or holds one at any depth.</summary>
    public static bool IsIn(DeltaDataType type) => PathIn(type) is not null;

    /// <summary>The dotted path below <paramref name="type"/> of its first <c>void</c>, empty when it is one itself,
    /// null when it holds none.</summary>
    public static string? PathIn(DeltaDataType type)
    {
        switch (type)
        {
            case PrimitiveType:
                return Is(type) ? "" : null;
            case StructType st:
                foreach (var field in st.Fields)
                {
                    if (PathIn(field.Type) is { } path)
                        return Join(field.Name, path);
                }
                return null;
            case ArrayType at:
                return PathIn(at.ElementType) is { } element ? Join("element", element) : null;
            case MapType mt:
                return PathIn(mt.KeyType) is { } key ? Join("key", key)
                    : PathIn(mt.ValueType) is { } value ? Join("value", value)
                    : null;
            default:
                return null;
        }
    }

    /// <summary>Whether <paramref name="type"/> holds, at any depth, a map whose keys are <c>void</c>.</summary>
    public static bool IsMapKeyIn(DeltaDataType type) => type switch
    {
        StructType st => st.Fields.Any(f => IsMapKeyIn(f.Type)),
        ArrayType at => IsMapKeyIn(at.ElementType),
        MapType mt => Is(mt.KeyType) || IsMapKeyIn(mt.KeyType) || IsMapKeyIn(mt.ValueType),
        _ => false,
    };

    private static string Join(string step, string path) => path.Length == 0 ? step : step + "." + path;
}
