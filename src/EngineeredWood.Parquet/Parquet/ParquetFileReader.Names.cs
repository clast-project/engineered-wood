// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;
using EngineeredWood.Parquet.Metadata;
using EngineeredWood.Parquet.Schema;
using EngineeredWood.Scans;

namespace EngineeredWood.Parquet;

// The internal entry points that take a ColumnSelection, with the columns named instead: what the two-pass read (whose
// columns are flat top-level names) and the tests call. Null names every column, as ColumnSelection.All does.
public sealed partial class ParquetFileReader
{
    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal IAsyncEnumerable<RowGroupPlan> PlanRowGroupsAsync(
        EngineeredWood.Expressions.Predicate? filter,
        IReadOnlyList<string>? columnNames,
        RowSkipPredicate? skipRows,
        CancellationToken cancellationToken,
        int firstRowGroup = 0,
        int endRowGroup = int.MaxValue,
        Func<int, IReadOnlyList<string>?>? stringIndexColumns = null) =>
        PlanRowGroupsAsync(filter, ColumnSelection.FromNames(columnNames), skipRows, cancellationToken,
            firstRowGroup, endRowGroup, stringIndexColumns);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal IAsyncEnumerable<RowGroupPlan> PlanRowGroupsAsync(
        FileMetaData metadata,
        EngineeredWood.Expressions.Predicate? filter,
        IReadOnlyList<string>? columnNames,
        RowSkipPredicate? skipRows,
        CancellationToken cancellationToken,
        int firstRowGroup = 0,
        int endRowGroup = int.MaxValue,
        Func<int, IReadOnlyList<string>?>? stringIndexColumns = null) =>
        PlanRowGroupsAsync(metadata, filter, ColumnSelection.FromNames(columnNames), skipRows, cancellationToken,
            firstRowGroup, endRowGroup, stringIndexColumns);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal IAsyncEnumerable<PositionedRecordBatch> ReadPlannedAsync(
        RowGroupPlan plan,
        IReadOnlyList<string>? columnNames,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, AnswerPlan>? answers = null,
        IRandomAccessFile? io = null) =>
        ReadPlannedAsync(plan, ColumnSelection.FromNames(columnNames), cancellationToken, answers, io);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal IAsyncEnumerable<PositionedRecordBatch> ReadPlannedAsync(
        RowGroupPlan plan,
        IReadOnlyList<string>? columnNames,
        ScanReservation reservation,
        DecodedGrowth growth,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, AnswerPlan>? answers = null) =>
        ReadPlannedAsync(plan, ColumnSelection.FromNames(columnNames), reservation, growth, cancellationToken, answers);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal static (long Uncompressed, long Compressed) PlannedBytes(
        RowGroup rowGroup, SchemaDescriptor schema, IReadOnlyList<string>? columnNames, IReadOnlyList<RowRange>? ranges) =>
        PlannedBytes(rowGroup, schema, ColumnSelection.FromNames(columnNames), ranges);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal long DecodedBytes(
        RowGroup rowGroup, SchemaDescriptor schema, IReadOnlyList<string>? columnNames, IReadOnlyList<RowRange>? ranges) =>
        DecodedBytes(rowGroup, schema, ColumnSelection.FromNames(columnNames), ranges);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal ValueTask<long> LargestFirstBatchBytesAsync(
        IReadOnlyList<string>? columnNames, Func<long, long, bool>? skipped, CancellationToken cancellationToken,
        long addedBytesPerRow = 0, long addedBytesPerDecodedRow = 0) =>
        LargestFirstBatchBytesAsync(ColumnSelection.FromNames(columnNames), skipped, cancellationToken,
            addedBytesPerRow, addedBytesPerDecodedRow);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal ValueTask<FirstBatchEstimate> FirstBatchReservationAsync(
        RowGroupPlan plan, IReadOnlyList<string>? columnNames, DecodedGrowth growth, CancellationToken cancellationToken) =>
        FirstBatchReservationAsync(plan, ColumnSelection.FromNames(columnNames), growth, cancellationToken);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal long FirstBatchBytes(
        long groupBytes, long footerBytes, RowGroup rowGroup, SchemaDescriptor schema,
        IReadOnlyList<string>? columnNames, IReadOnlyList<RowRange>? ranges) =>
        FirstBatchBytes(groupBytes, footerBytes, rowGroup, schema, ColumnSelection.FromNames(columnNames), ranges);

    [System.Runtime.CompilerServices.OverloadResolutionPriority(1)]
    internal IAsyncEnumerable<PositionedRecordBatch> ReadFileReservingAsync(
        IReadOnlyList<string>? columnNames,
        RowSkipPredicate? skipRows,
        ScanReservation reservation,
        int readAhead,
        CancellationToken cancellationToken) =>
        ReadFileReservingAsync(ColumnSelection.FromNames(columnNames), skipRows, reservation, readAhead, cancellationToken);
}
