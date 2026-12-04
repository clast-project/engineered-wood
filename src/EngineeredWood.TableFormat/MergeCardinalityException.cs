// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.TableFormat;

/// <summary>
/// A MERGE matched one target row with more than one source row, so which source row's clause applies is undefined.
/// Spark refuses such a MERGE whatever the clause conditions say: it counts the ON matches alone. Make the source's keys
/// unique. Nothing is committed, but the violation is found while the target is read, so data files the MERGE had
/// already closed are left behind, uncommitted, for orphan-file removal, as after any other failed write.
/// </summary>
/// <remarks>
/// Which MERGEs may match a row more than once is each format's own, as Spark's MERGE into it decides (see
/// <see cref="MergeOptions"/>): every format exempts a MERGE whose only matched clause is one unconditional delete.
/// </remarks>
public sealed class MergeCardinalityException : InvalidOperationException
{
    /// <summary>A MERGE cardinality violation, with the error class Spark reports it under.</summary>
    /// <param name="errorClass">Spark's error class: <c>DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE</c> for
    /// Delta Lake, <c>MERGE_CARDINALITY_VIOLATION</c> for Iceberg.</param>
    /// <param name="message">The message.</param>
    public MergeCardinalityException(string errorClass, string message)
        : base(message)
    {
        ErrorClass = errorClass ?? throw new ArgumentNullException(nameof(errorClass));
    }

    /// <summary>The error class Spark reports the violation under for this table format.</summary>
    public string ErrorClass { get; }
}
