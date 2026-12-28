// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Schema;

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// Checks a schema this library is about to COMMIT, on every path that commits one.
/// </summary>
/// <remarks>
/// <para>Two checks, and both must run BEFORE the commit:</para>
/// <list type="bullet">
/// <item>The schema must convert to Arrow. That conversion is what building the next snapshot does,
/// so a schema it refuses (a decimal precision above 38, say) would otherwise be committed and then
/// leave the table unopenable. The callers that take a Delta schema directly
/// (<c>preAssignedSchema</c>, <c>AddColumnAsync(StructField)</c>) never pass through the
/// Arrow-to-Delta conversion that refuses such types on the way in.</item>
/// <item>No two fields of one struct may differ only in case. Delta column names are
/// case-insensitive: Spark refuses such a schema (<c>DELTA_DUPLICATE_COLUMNS_FOUND</c>) and cannot
/// read a table that has one. Checked at every depth, including structs inside array elements and
/// map keys/values.</item>
/// </list>
/// <para>Reading a table that already breaks either rule is left alone; the point is not to
/// produce one.</para>
/// </remarks>
internal static class CommitSchemaValidation
{
    public static void EnsureValid(StructType schema)
    {
        SchemaConverter.ToArrowSchema(schema);
        CheckNames(schema.Fields, prefix: "");
    }

    /// <summary>Refuses a data or change file for a table with a <c>void</c> column at any depth, as Delta Kernel does
    /// (#1195). Called where a file is about to be written or committed, so an operation that needs none, a metadata
    /// change or a deletion-vector DELETE, still runs.</summary>
    public static void EnsureNoVoidForDataWrite(StructType schema)
    {
        if (VoidType.PathIn(schema) is { } path)
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.VoidTypeDataWriteNotSupported,
                $"Writing data files to a table with a void column ('{path}') is not supported. Drop the column or "
                + "give it another type first.");
        }
    }

    /// <summary>
    /// Whether an operation on a table with <paramref name="schema"/> and <paramref name="configuration"/> writes
    /// change files. Not with a <c>void</c> column, which no change file may hold (#1195): what such a table still
    /// takes, a delete that writes no data file, a reader infers in full from the removes and deletion vectors.
    /// </summary>
    public static bool WritesChangeFiles(StructType schema, IReadOnlyDictionary<string, string>? configuration) =>
        DeltaLake.ChangeDataFeed.CdfConfig.IsEnabled(configuration) && !VoidType.IsIn(schema);

    /// <summary>Refuses a <c>void</c> partition column, as Spark does (<c>INVALID_PARTITION_COLUMN_DATA_TYPE</c>).</summary>
    public static void EnsureNoVoidPartition(StructType schema, IReadOnlyList<string>? partitionColumns)
    {
        foreach (var field in schema.Fields)
        {
            if (VoidType.Is(field.Type) && partitionColumns?.Contains(field.Name) == true)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.InvalidPartitionColumn,
                    $"Column '{field.Name}' is void, which a partition column cannot be.");
            }
        }
    }

    /// <summary>The same for the <c>metaData</c> a commit carries, whether it retypes a partition column or partitions
    /// by a void one. A table that has such a column already, from another writer, is left alone.</summary>
    public static void EnsureNoVoidPartitionIntroduced(
        StructType current, IReadOnlyList<string> currentPartitionColumns, IEnumerable<DeltaAction> actions)
    {
        foreach (var metadata in actions.OfType<MetadataAction>())
        {
            // Parsed only for a schema that may hold one: most commits' do not.
            if (metadata.PartitionColumns.Count == 0
                || metadata.SchemaString.IndexOf(VoidType.TypeName, StringComparison.OrdinalIgnoreCase) < 0)
            {
                continue;
            }
            bool HadIt(string column) => currentPartitionColumns.Contains(column)
                && current.Fields.Any(f => f.Name == column && VoidType.Is(f.Type));
            EnsureNoVoidPartition(
                DeltaSchemaSerializer.Parse(metadata.SchemaString),
                metadata.PartitionColumns.Where(c => !HadIt(c)).ToList());
        }
    }

    private static void CheckNames(IReadOnlyList<StructField> fields, string prefix)
    {
        var seen = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var field in fields)
        {
            if (seen.TryGetValue(field.Name, out var first))
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.DuplicateColumnsFound,
                    $"Columns '{prefix}{first}' and '{prefix}{field.Name}' differ only in case. Delta column "
                    + "names are case-insensitive, so a schema cannot hold both.");
            }
            seen.Add(field.Name, field.Name);
            CheckNames(field.Type, prefix + field.Name);
        }
    }

    private static void CheckNames(DeltaDataType type, string path)
    {
        switch (type)
        {
            case StructType st:
                CheckNames(st.Fields, path + ".");
                break;
            case ArrayType at:
                CheckNames(at.ElementType, path + ".element");
                break;
            case MapType mt:
                CheckNames(mt.KeyType, path + ".key");
                CheckNames(mt.ValueType, path + ".value");
                break;
        }
    }
}
