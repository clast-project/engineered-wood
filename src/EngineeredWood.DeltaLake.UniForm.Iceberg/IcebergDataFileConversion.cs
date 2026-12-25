// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

using System.Buffers.Binary;
using EngineeredWood.DeltaLake;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.Expressions;
using EngineeredWood.IO;
using EngineeredWood.Parquet;
using Delta = global::EngineeredWood.DeltaLake.Schema;
using Ice = global::EngineeredWood.Iceberg;
using IceManifest = global::EngineeredWood.Iceberg.Manifest;
using IceValues = global::EngineeredWood.Iceberg.Values;

/// <summary>
/// An <c>add</c> as an Iceberg data file: its location, size, record count, partition tuple and column metrics.
/// </summary>
/// <remarks>
/// <para><b>Metrics.</b> delta-spark's <c>IcebergStatsConverter</c> (read from <c>delta-iceberg_2.13:4.4.1</c>)
/// carries the record count, the null counts and the bounds, keyed by column-mapping id, recursing into structs, and
/// writes neither value counts nor column sizes. This conversion carries the same, with four differences, each of
/// which makes a bound valid or keeps one delta-spark drops:</para>
/// <list type="bullet">
/// <item><description><b>BIGINT bounds.</b> delta-spark writes none for a <c>long</c> column; they are written
/// here.</description></item>
/// <item><description><b>Timestamp maxima.</b> Delta's statistics hold timestamps to the millisecond, truncated, so a
/// maximum on a millisecond boundary can sit up to 999µs below the column's true maximum, and an Iceberg reader would
/// prune a file that holds a match. Such a maximum is raised by 999µs. delta-spark passes it through.</description>
/// </item>
/// <item><description><b>NaN and signed zero.</b> Iceberg bounds exclude NaN and order -0.0 below +0.0. A NaN bound
/// is dropped, a lower bound of +0.0 is written as -0.0 and an upper bound of -0.0 as +0.0, since Delta's statistics
/// do not tell the two zeros apart.</description></item>
/// <item><description><b>A missing record count</b> is read from the file's Parquet footer. delta-spark writes
/// -1.</description></item>
/// </list>
/// <para>A truncated string maximum passes through unchanged: delta-spark's (the prefix plus U+007F or U+10FFFF) and
/// this library's (the prefix with its last character raised) are both above every string with that prefix, which
/// is what an Iceberg upper bound must be. A bound that cannot be encoded for its Iceberg type is left out, which
/// costs pruning and never correctness.</para>
/// <para><b>Variants.</b> Delta's statistics bound a variant per shredded path, under the keys Iceberg's bounds use
/// (<c>$['a']['b']</c>) and with the same condition (every value at the path has one type). They are carried over,
/// as delta-spark 4.4.1 carries them, re-encoded as Iceberg Java lays a bound out. A file whose Delta statistics hold
/// no variant bounds gets none: its footer is not read for them.</para>
/// <para>Partition columns get no bounds; Delta's statistics hold none for them.</para>
/// </remarks>
internal static class IcebergDataFileConversion
{
    private const long TicksPerMillisecond = TimeSpan.TicksPerMillisecond;

    /// <summary>The Iceberg data file for <paramref name="add"/>, at <paramref name="location"/>. Its record count is
    /// the file's, rows its deletion vector deletes included, as Iceberg counts a data file's records.</summary>
    public static async ValueTask<IceManifest.DataFile> ConvertAsync(
        AddFile add,
        string location,
        IcebergSchemaConversion schema,
        Ice.PartitionSpec spec,
        IReadOnlyList<string> partitionColumns,
        StorageResolver resolver,
        CancellationToken cancellationToken)
    {
        var stats = ColumnStats.Parse(add.GetStatsJson());
        long recordCount = add.GetNumRecords()
            ?? await FooterRowCountAsync(location, resolver, cancellationToken).ConfigureAwait(false);

        var lowerBounds = Bounds(stats?.MinValues, schema, upper: false);
        var upperBounds = Bounds(stats?.MaxValues, schema, upper: true);
        AddVariantBounds(stats, schema, ref lowerBounds, ref upperBounds);

        return new IceManifest.DataFile
        {
            Content = IceManifest.FileContent.Data,
            FilePath = location,
            FileFormat = IceManifest.FileFormat.Parquet,
            RecordCount = recordCount,
            FileSizeInBytes = add.Size,
            Partition = spec.Fields.Count == 0 ? null : Partition(add, schema, spec, partitionColumns),
            SpecId = spec.SpecId,
            NullValueCounts = NullCounts(stats, schema),
            LowerBounds = lowerBounds,
            UpperBounds = upperBounds,
        };
    }

    // ── Metrics ──

    private static Dictionary<int, long>? NullCounts(ColumnStats? stats, IcebergSchemaConversion schema)
    {
        if (stats?.NullCount is not { Count: > 0 } counts)
            return null;
        Dictionary<int, long>? result = null;
        foreach (var entry in counts)
        {
            if (entry.Value >= 0 && schema.TryGetByPhysicalPath(entry.Key, out var column))
                (result ??= [])[column.Id] = entry.Value;
        }
        return result;
    }

    private static Dictionary<int, byte[]>? Bounds(
        IReadOnlyDictionary<string, System.Text.Json.JsonElement>? values, IcebergSchemaConversion schema, bool upper)
    {
        if (values is not { Count: > 0 })
            return null;
        Dictionary<int, byte[]>? result = null;
        foreach (var entry in values)
        {
            if (!schema.TryGetByPhysicalPath(entry.Key, out var column) || column.Type is Ice.VariantType)
                continue;
            if (Delta.DeltaLiteralDecoder.FromJson(entry.Value, column.DeltaTypeName) is not { } literal)
                continue;
            if (Bound(column.Type, literal, upper) is { } bytes)
                (result ??= [])[column.Id] = bytes;
        }
        return result;
    }

    /// <summary>Adds the bounds of the variant columns, whose lower and upper bound are encoded together.</summary>
    private static void AddVariantBounds(
        ColumnStats? stats, IcebergSchemaConversion schema,
        ref Dictionary<int, byte[]>? lower, ref Dictionary<int, byte[]>? upper)
    {
        if (stats?.MinValues is not { } minimums || stats.MaxValues is not { } maximums)
            return;
        foreach (var entry in minimums)
        {
            if (!schema.TryGetByPhysicalPath(entry.Key, out var column) || column.Type is not Ice.VariantType
                || !maximums.TryGetValue(entry.Key, out var maximum)
                || VariantPaths(entry.Value, upper: false) is not { } min || VariantPaths(maximum, upper: true) is not { } max
                || IceValues.VariantBounds.Encode(min, max) is not var (lowerBytes, upperBytes))
            {
                continue;
            }
            (lower ??= [])[column.Id] = lowerBytes;
            (upper ??= [])[column.Id] = upperBytes;
        }
    }

    /// <summary>The encoded bound of each path in a variant column's Delta statistic (<see cref="VariantStatsEncoding"/>),
    /// or null when it is not one. As for a plain column, a NaN bounds nothing, and a zero is widened to cover both
    /// zeros.</summary>
    private static Dictionary<string, byte[]>? VariantPaths(System.Text.Json.JsonElement statistic, bool upper)
    {
        if (statistic.ValueKind != System.Text.Json.JsonValueKind.String
            || !VariantStatsEncoding.TryDecode(statistic.GetString()!, out byte[] metadata, out byte[] value)
            || !IceValues.VariantBounds.TryGetBounds([.. metadata, .. value], out var paths))
        {
            return null;
        }

        var result = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        foreach (var path in paths)
        {
            result[path.Key] = path.Value.Bound switch
            {
                { Kind: VariantBoundKind.Float } f when f.AsReal == 0d => IceValues.VariantBounds.EncodeFloat(upper ? 0f : -0f),
                { Kind: VariantBoundKind.Double } d when d.AsReal == 0d => IceValues.VariantBounds.EncodeDouble(upper ? 0d : -0d),
                _ => path.Value.Encoded,
            };
        }
        return result;
    }

    /// <summary>The Iceberg bound for one Delta statistic, or <see langword="null"/> when it has none.</summary>
    internal static byte[]? Bound(Ice.IcebergType type, LiteralValue value, bool upper)
    {
        if (value.IsNull)
            return null;

        switch (type)
        {
            // delta-spark converts no binary bounds, and Delta writers keep none.
            case Ice.BinaryType:
                return null;
            case Ice.FloatType when value.Type == LiteralValue.Kind.Float:
            {
                float f = value.AsFloat;
                if (float.IsNaN(f))
                    return null;
                if (f == 0f)
                    value = LiteralValue.Of(upper ? 0f : -0f);
                break;
            }
            case Ice.DoubleType when value.Type == LiteralValue.Kind.Double:
            {
                double d = value.AsDouble;
                if (double.IsNaN(d))
                    return null;
                if (d == 0d)
                    value = LiteralValue.Of(upper ? 0d : -0d);
                break;
            }
            case Ice.TimestampType or Ice.TimestamptzType when upper && value.Type == LiteralValue.Kind.DateTimeOffset:
            {
                // Delta's statistics truncate a timestamp to the millisecond. One on a millisecond boundary may be
                // such a truncation; raising it to the last microsecond of that millisecond bounds what it stands
                // for. One with microseconds of its own was not truncated.
                var ts = value.AsDateTimeOffset;
                // DateTimeOffset.MaxValue is the last tick of its millisecond, so this never passes it.
                if (ts.UtcTicks % TicksPerMillisecond == 0)
                    value = LiteralValue.Of(ts.AddTicks(TicksPerMillisecond - 10));
                break;
            }
        }

        try
        {
            return IceValues.SingleValueBinary.Encode(type, value);
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or OverflowException
                                       or FormatException or InvalidOperationException)
        {
            // A bound this column's Iceberg type cannot hold (a decimal past its precision, a string with an unpaired
            // surrogate, a date outside what .NET holds) is an unknown bound.
            return null;
        }
    }

    // ── The partition tuple ──

    private static IceManifest.PartitionData Partition(
        AddFile add, IcebergSchemaConversion schema, Ice.PartitionSpec spec, IReadOnlyList<string> partitionColumns)
    {
        var columns = new IcebergSchemaConversion.Column[partitionColumns.Count];
        var logicalToPhysical = new Dictionary<string, string>(StringComparer.Ordinal);
        for (int i = 0; i < partitionColumns.Count; i++)
        {
            if (!schema.TryGetTopLevel(partitionColumns[i], out columns[i]))
                throw new InvalidOperationException($"Partition column '{partitionColumns[i]}' is not a top-level column.");
            logicalToPhysical[partitionColumns[i]] = columns[i].PhysicalName;
        }

        var values = new IceManifest.PartitionValue[spec.Fields.Count];
        for (int i = 0; i < spec.Fields.Count; i++)
        {
            var field = spec.Fields[i];
            var column = columns[i];

            // The spec keys partition values by physical name; engineered-wood commits before 2026-07 keyed them by
            // logical name. The map's spelling is decided from all its keys, as the Delta reader decides it.
            PartitionValueKeys.TryGet(add.PartitionValues, partitionColumns[i], partitionColumns, logicalToPhysical, out string? text);
            values[i] = new IceManifest.PartitionValue(
                field.FieldId, field.Name, column.Type, PartitionValue(text, column, add.Path));
        }
        return new IceManifest.PartitionData(values);
    }

    /// <summary>
    /// A Delta partition value in Iceberg's physical form (<see cref="IceManifest.PartitionData"/>): days for a
    /// date, microseconds for a timestamp, the unscaled integer for a decimal.
    /// </summary>
    internal static object? PartitionValue(string? text, IcebergSchemaConversion.Column column, string path)
    {
        // What the Delta reader reads as NULL: a missing or null value, an empty string for every type, and Hive's
        // __HIVE_DEFAULT_PARTITION__ for a column that is not a string.
        if (text is null || PartitionNulls.IsNull(text, isString: column.Type is Ice.StringType))
            return null;

        // delta-spark's stringToIcebergPartitionValue takes a binary value's UTF-8 bytes.
        if (column.Type is Ice.BinaryType)
            return System.Text.Encoding.UTF8.GetBytes(text);

        var literal = Delta.DeltaLiteralDecoder.FromPartitionString(text, column.DeltaTypeName);
        if (literal is not { IsNull: false } value)
        {
            throw new FormatException(
                $"Data file '{path}' has the partition value '{text}' for column '{column.Name}', which is not a " +
                $"{column.DeltaTypeName}.");
        }

        var coerced = Ice.Values.IcebergLiterals.Coerce(column.Type, value);
        return column.Type switch
        {
            Ice.BooleanType => coerced.AsBoolean,
            Ice.IntegerType => coerced.AsInt32,
            Ice.LongType => coerced.AsInt64,
            Ice.FloatType => coerced.AsFloat,
            Ice.DoubleType => coerced.AsDouble,
            Ice.StringType => coerced.AsString,
            Ice.DecimalType => coerced.AsHighPrecisionDecimal.UnscaledValue,
            Ice.DateType => BinaryPrimitives.ReadInt32LittleEndian(IceValues.SingleValueBinary.Encode(column.Type, coerced)),
            Ice.TimestampType or Ice.TimestamptzType =>
                BinaryPrimitives.ReadInt64LittleEndian(IceValues.SingleValueBinary.Encode(column.Type, coerced)),
            _ => throw new NotSupportedException(
                $"Column '{column.Name}' has a type ({column.Type}) this converter does not partition by."),
        };
    }

    // ── The footer fallback ──

    private static async ValueTask<long> FooterRowCountAsync(
        string location, StorageResolver resolver, CancellationToken cancellationToken)
    {
        var resolved = resolver.Resolve(location);
        var file = await resolved.FileSystem.OpenReadAsync(resolved.Path, cancellationToken).ConfigureAwait(false);
        using var reader = new ParquetFileReader(file, ownsFile: true);
        var footer = await reader.ReadMetadataAsync(cancellationToken).ConfigureAwait(false);
        return footer.NumRows;
    }
}
