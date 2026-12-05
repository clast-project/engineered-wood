// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

/// <summary>
/// The Iceberg snapshot id a Delta version converts to: delta-spark's reversible hash of the version and the table
/// id (<c>IcebergSnapshotIdGenerator.encode</c>, read from <c>delta-iceberg_2.13:4.4.1</c>).
/// </summary>
/// <remarks>
/// <c>((version &lt;&lt; 20 | uuid.lsb &amp; 0xFFFFF) * 11400714819323198485 mod 2^64) &amp; Long.MAX_VALUE</c>,
/// for 0 ≤ version &lt; 2^44. The multiplier is odd, so the mapping can be undone, and the low 20 bits of the table
/// id keep two tables' snapshots apart. OSS delta-spark 4.4.1 has the generator but never calls it (its snapshot ids
/// are Iceberg's random ones), so this library's ids cannot be compared with delta-spark's: they are chosen this
/// way so that a re-run of one conversion picks the same id, and one Delta version always maps to one snapshot.
/// </remarks>
internal static class IcebergSnapshotIds
{
    private const ulong GoldenRatio = 11400714819323198485UL;

    /// <summary>The highest version the hash takes: it keeps 44 bits of the version.</summary>
    public const long MaxVersion = (1L << 44) - 1;

    /// <summary>
    /// The snapshot id for <paramref name="version"/> of the table <paramref name="tableId"/>, or
    /// <see langword="null"/> when the hash has none (a version past <see cref="MaxVersion"/>, or a hash of 0, which
    /// is no valid snapshot id): the commit then takes a random id, as Iceberg does.
    /// </summary>
    public static long? For(long version, Guid tableId)
    {
        if (version < 0 || version > MaxVersion)
            return null;

        // Java's UUID.getLeastSignificantBits() & 0xFFFFF: the last five hex digits of the canonical form, whatever
        // byte order Guid keeps them in.
        string hex = tableId.ToString("N");
        ulong low = ulong.Parse(hex.Substring(hex.Length - 5), System.Globalization.NumberStyles.HexNumber,
            System.Globalization.CultureInfo.InvariantCulture);

        ulong id = unchecked((((ulong)version << 20) | low) * GoldenRatio) & long.MaxValue;
        return id == 0 ? null : (long)id;
    }
}
