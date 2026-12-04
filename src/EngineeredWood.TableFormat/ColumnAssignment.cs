// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;

namespace EngineeredWood.TableFormat;

/// <summary>
/// One assignment of an UPDATE, or of a MERGE's update or insert: the table column <see cref="Column"/> gets the value
/// of <see cref="Value"/>.
/// </summary>
/// <remarks>
/// <para>Every assignment of one change reads the row as it was before the change: <c>SET a = b, b = a</c> swaps
/// them. How a column is named, what the value may refer to, and how a value of another type is converted are each
/// table format's own; see the method that takes the assignment (Delta Lake's MERGE, and Iceberg's
/// <c>IcebergTable.UpdateAsync</c>).</para>
/// </remarks>
public sealed class ColumnAssignment
{
    /// <summary>Assigns <paramref name="value"/> to the table column <paramref name="column"/>.</summary>
    public ColumnAssignment(string column, Expression value)
    {
        if (string.IsNullOrEmpty(column))
            throw new ArgumentException("A column name cannot be null or empty.", nameof(column));
        Column = column;
        Value = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>The table column assigned: a top-level column, by name.</summary>
    public string Column { get; }

    /// <summary>The value assigned to it.</summary>
    public Expression Value { get; }

    /// <summary>Lets an assignment be written as a tuple: <c>("count", expression)</c>.</summary>
    public static implicit operator ColumnAssignment((string Column, Expression Value) assignment) =>
        new(assignment.Column, assignment.Value);

    /// <inheritdoc/>
    public override string ToString() => $"{Column} = {Value}";
}
