// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;

namespace EngineeredWood.Parquet;

/// <summary>
/// The file positions (counted from the file's first row) of a batch's rows: contiguous from
/// <see cref="FirstRow"/>, or listed in <see cref="Explicit"/> when rows were dropped from among them, unless the
/// scan asked for no list (<see cref="Omitted"/>).
/// </summary>
public readonly struct RowPositions
{
    internal RowPositions(long firstRow, Int64Array? explicitPositions)
    {
        FirstRow = firstRow;
        Explicit = explicitPositions;
    }

    private RowPositions(long firstRow, bool omitted)
    {
        FirstRow = firstRow;
        Omitted = omitted;
    }

    /// <summary>
    /// The positions of the rows at <paramref name="keptIndices"/> (ascending, at least one) of a batch whose first row
    /// is at <paramref name="firstRow"/>, for a scan that lists none: contiguous ones are still known, others omitted.
    /// </summary>
    internal static RowPositions Without(long firstRow, ReadOnlySpan<int> keptIndices)
    {
        int kept = keptIndices.Length;
        bool contiguous = keptIndices[kept - 1] - keptIndices[0] + 1 == kept;
        return new RowPositions(firstRow + keptIndices[0], omitted: !contiguous);
    }

    /// <summary>The position of the batch's first row.</summary>
    public long FirstRow { get; }

    /// <summary>Every row's position, ascending; null when the rows are contiguous, or when they are not and
    /// <see cref="Omitted"/>.</summary>
    public Int64Array? Explicit { get; }

    /// <summary>
    /// True when the batch's rows are not contiguous and the scan asked for no list of their positions
    /// (<see cref="ParquetScan.ExplicitPositions"/> false): only <see cref="FirstRow"/> is known.
    /// </summary>
    public bool Omitted { get; }

    /// <summary>True when row <c>i</c> is at <see cref="FirstRow"/> + <c>i</c>.</summary>
    public bool IsContiguous => Explicit is null && !Omitted;

    /// <summary>The position of row <paramref name="row"/> of the batch.</summary>
    /// <exception cref="InvalidOperationException">The positions were <see cref="Omitted"/>.</exception>
    public long this[int row] => Explicit is { } positions
        ? positions.GetValue(row)!.Value
        : Omitted
            ? throw new InvalidOperationException(
                "The batch's rows are not contiguous and the scan asked for no list of their positions " +
                "(ParquetScan.ExplicitPositions).")
            : FirstRow + row;
}
