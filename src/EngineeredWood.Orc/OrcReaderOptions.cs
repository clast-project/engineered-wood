// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Orc;

/// <summary>
/// Options for configuring the ORC row reader.
/// </summary>
public sealed class OrcReaderOptions
{
    /// <summary>
    /// The columns to read, by name. If null or empty, all columns are read.
    /// </summary>
    public IReadOnlyList<string>? Columns { get; set; }

    /// <summary>
    /// The number of rows to read per batch. Default is 1024.
    /// </summary>
    public int BatchSize { get; set; } = 1024;

    /// <summary>
    /// The ids (<see cref="OrcSchema.ColumnId"/>) of timestamp columns to read in microseconds rather than
    /// nanoseconds, floored. Nanoseconds since the epoch hold only the years 1677 to 2262; microseconds hold any
    /// timestamp ORC can store to within the 64 bits a microsecond count has. Null or empty: every timestamp is read
    /// in nanoseconds.
    /// </summary>
    public IReadOnlyCollection<int>? MicrosecondTimestampColumns { get; set; }
}
