// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.TableFormat;

/// <summary>What a <see cref="MergeAction"/> does to the row its clause applies to.</summary>
public enum MergeActionKind
{
    /// <summary>Change the target row's columns (<c>UPDATE SET</c>).</summary>
    Update,

    /// <summary>Delete the target row (<c>DELETE</c>).</summary>
    Delete,

    /// <summary>Insert a row built from the source row (<c>INSERT</c>).</summary>
    Insert,
}

/// <summary>
/// A clause of a MERGE: the action it takes and an optional condition (<see cref="When"/>); see
/// <see cref="MergeOptions"/>. Built from the static members, which correspond to Spark's <c>UPDATE SET *</c>,
/// <c>UPDATE SET c = source.c, ...</c>, <c>UPDATE SET c = expression, ...</c>, <c>DELETE</c>, <c>INSERT *</c>,
/// <c>INSERT (c, ...) VALUES (source.c, ...)</c> and <c>INSERT (c, ...) VALUES (expression, ...)</c>.
/// </summary>
/// <remarks>
/// <para>An assignment (<see cref="ColumnAssignment"/>) names a top-level column, compared ignoring case as Spark
/// does. Its value names the target row's columns as <c>target.c</c> and the source row's as <c>source.c</c>,
/// as a clause condition does (see <see cref="MergeOptions"/>). An insert sees only the source row, and a
/// not-matched-by-source update only the target row. Every assignment of an action reads the row as it was
/// before the action: <c>SET a = b, b = a</c> swaps them.</para>
/// <para>The value is converted to the column's type as Spark's MERGE converts it, with an ANSI <c>CAST</c>:
/// <c>'42'</c> into an <c>int</c> column is 42, <c>'abc'</c> is an error (<c>CAST_INVALID_INPUT</c>), and a value
/// the column cannot hold is <c>DELTA_CAST_OVERFLOW_IN_TABLE_WRITE</c>. A <c>timestamp_ntz</c>, struct, array or
/// map column takes only a value already of its type.</para>
/// </remarks>
public sealed class MergeAction
{
    private MergeAction(
        MergeActionKind kind, IReadOnlyList<string>? columns, IReadOnlyList<ColumnAssignment>? assignments,
        Expressions.Predicate? condition)
    {
        Kind = kind;
        Columns = columns;
        Assignments = assignments;
        Condition = condition;
    }

    /// <summary>What the action does.</summary>
    public MergeActionKind Kind { get; }

    /// <summary>For an update or insert that copies source columns, the columns it copies, or null for every column
    /// of the table (<c>*</c>). Null for a delete and for an action with <see cref="Assignments"/>.</summary>
    public IReadOnlyList<string>? Columns { get; }

    /// <summary>For an <see cref="UpdateSet"/> or <see cref="InsertValues"/>, its assignments, in order; null
    /// otherwise.</summary>
    public IReadOnlyList<ColumnAssignment>? Assignments { get; }

    /// <summary>The condition that must be TRUE for this clause to apply, or null for an unconditional clause.
    /// Set with <see cref="When"/>.</summary>
    public Expressions.Predicate? Condition { get; }

    /// <summary>
    /// This action, applied only to the rows for which <paramref name="condition"/> is TRUE
    /// (<c>WHEN MATCHED AND condition THEN ...</c>). A row it does not apply to goes on to the next clause of the
    /// same kind.
    /// </summary>
    /// <exception cref="InvalidOperationException">The action already has a condition.</exception>
    public MergeAction When(Expressions.Predicate condition)
    {
        if (condition is null)
            throw new ArgumentNullException(nameof(condition));
        if (Condition is not null)
        {
            throw new InvalidOperationException(
                $"This MERGE action already has the condition {Condition}; combine the two with AND instead.");
        }
        return new MergeAction(Kind, Columns, Assignments, condition);
    }

    /// <summary>
    /// Sets every column from the source row (<c>UPDATE SET *</c>). As in Spark, the source must carry every
    /// column of the table; <see cref="UpdateColumns"/> sets fewer.
    /// </summary>
    public static MergeAction Update { get; } = new(MergeActionKind.Update, null, null, null);

    /// <summary>Sets only <paramref name="columns"/> from the source row
    /// (<c>UPDATE SET c = source.c, ...</c>); the others keep the target row's values. Each must be a table
    /// column the source carries.</summary>
    public static MergeAction UpdateColumns(params string[] columns) =>
        new(MergeActionKind.Update, CheckColumns(columns, "An update must set"), null, null);

    /// <summary>
    /// Sets each assignment's column to its value (<c>UPDATE SET c = expression, ...</c>); the other columns keep
    /// the target row's values. A matched update's values may read both rows, a not-matched-by-source update's only
    /// the target row. See <see cref="ColumnAssignment"/>.
    /// </summary>
    public static MergeAction UpdateSet(params ColumnAssignment[] assignments) =>
        new(MergeActionKind.Update, null, CheckAssignments(assignments, "An update must set",
            "The update sets"), null);

    /// <summary>Deletes the target row.</summary>
    public static MergeAction Delete { get; } = new(MergeActionKind.Delete, null, null, null);

    /// <summary>
    /// Inserts the source row (<c>INSERT *</c>). As in Spark, the source must carry every column of the table;
    /// <see cref="InsertColumns"/> inserts fewer.
    /// </summary>
    public static MergeAction Insert { get; } = new(MergeActionKind.Insert, null, null, null);

    /// <summary>
    /// Inserts only <paramref name="columns"/> of the source row (<c>INSERT (c, ...) VALUES (source.c, ...)</c>).
    /// The other columns are written as an append writes a column it omits: NULL, or the generated or identity
    /// value. Each must be a table column the source carries.
    /// </summary>
    public static MergeAction InsertColumns(params string[] columns) =>
        new(MergeActionKind.Insert, CheckColumns(columns, "An insert must write"), null, null);

    /// <summary>
    /// Inserts a row whose columns are the assignments' values (<c>INSERT (c, ...) VALUES (expression, ...)</c>),
    /// which may read only the source row. The other columns are written as an append writes a column it omits:
    /// NULL, or the generated or identity value. See <see cref="ColumnAssignment"/>.
    /// </summary>
    public static MergeAction InsertValues(params ColumnAssignment[] assignments) =>
        new(MergeActionKind.Insert, null, CheckAssignments(assignments, "An insert must write",
            "The insert writes"), null);

    private static string[] CheckColumns(string[] columns, string what)
    {
        if (columns is null)
            throw new ArgumentNullException(nameof(columns));
        if (columns.Length == 0)
            throw new ArgumentException($"{what} at least one column.", nameof(columns));
        foreach (string column in columns)
        {
            if (string.IsNullOrEmpty(column))
                throw new ArgumentException("A column name cannot be null or empty.", nameof(columns));
        }
        if (columns.Distinct(StringComparer.Ordinal).Count() != columns.Length)
            throw new ArgumentException("A column is named twice.", nameof(columns));
        return columns.ToArray();
    }

    // Column names compare ignoring case, as Spark resolves them: SET a = 1, A = 2 sets one column twice.
    private static ColumnAssignment[] CheckAssignments(ColumnAssignment[] assignments, string what, string twice)
    {
        if (assignments is null)
            throw new ArgumentNullException(nameof(assignments));
        if (assignments.Length == 0)
            throw new ArgumentException($"{what} at least one column.", nameof(assignments));
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var assignment in assignments)
        {
            if (assignment is null)
                throw new ArgumentException("An assignment is null.", nameof(assignments));
            if (!seen.Add(assignment.Column))
                throw new ArgumentException($"{twice} column '{assignment.Column}' twice.", nameof(assignments));
        }
        return assignments.ToArray();
    }

    /// <inheritdoc/>
    public override string ToString()
    {
        string action = Assignments is not null
            ? $"{Kind}({string.Join(", ", Assignments)})"
            : Columns is null ? Kind.ToString() : $"{Kind}({string.Join(", ", Columns)})";
        return Condition is null ? action : $"{action} when {Condition}";
    }
}

/// <summary>
/// A key-based MERGE: <c>MERGE INTO target USING source ON target.k1 = source.k1 AND ...</c> followed by its
/// clauses. See Delta Lake's <c>DeltaTable.MergeAsync</c> and Iceberg's <c>IcebergTable.MergeAsync</c>.
/// </summary>
/// <remarks>
/// <para><b>Clauses.</b> Each of <see cref="WhenMatched"/>, <see cref="WhenNotMatched"/> and
/// <see cref="WhenNotMatchedBySource"/> holds any number of clauses, tried in order: a row takes the first clause
/// of its kind whose condition is TRUE (<see cref="MergeAction.When"/>), and a row no clause takes is left alone
/// (a matched or not-matched-by-source target row is kept as it is, an unmatched source row is not inserted).
/// As in Spark, only the last clause of a kind may be unconditional.</para>
///
/// <para><b>Conditions and values.</b> A condition, or an assigned value (<see cref="ColumnAssignment"/>), names
/// the target row's columns as <c>target.c</c> and the source row's as <c>source.c</c> (references with those two
/// parts, as <see cref="Expressions.UnboundReference.FromParts"/> builds them or the SQL parser parses
/// <c>source.c</c>). A column name only one side has may also be written bare. A not-matched clause sees only the
/// source row and a not-matched-by-source clause only the target row. As in SQL, a row is acted on only when its
/// condition is TRUE: NULL is not.</para>
///
/// <para><b>Matching.</b> A target row matches a source row when every key is equal on both, and a NULL key
/// matches nothing (SQL <c>=</c>, not <c>&lt;=&gt;</c>). A source row matched by any target row is never
/// inserted, whether or not any matched clause applies to it. A target row whose keys two source rows equal is a
/// <see cref="MergeCardinalityException"/>, whatever the clause conditions say (Spark counts the ON matches alone),
/// unless the only matched clause is one unconditional delete. Which other MERGEs are exempt is the format's own, as
/// Spark's MERGE into it decides: see the format's <c>MergeAsync</c>.</para>
/// </remarks>
public sealed class MergeOptions
{
    /// <summary>
    /// The columns the ON condition equates: <c>target.k = source.k</c> for each. Each must be a top-level
    /// column of the table with a primitive type, carried by the source under the same name.
    /// </summary>
    public IReadOnlyList<string> Keys { get; init; } = [];

    /// <summary>The clauses for a target row a source row matches, in order: <see cref="MergeAction.Update"/>,
    /// <see cref="MergeAction.UpdateColumns"/>, <see cref="MergeAction.UpdateSet"/> or
    /// <see cref="MergeAction.Delete"/>, each with an optional condition over the matched pair. Empty leaves
    /// matched rows alone (an insert-only MERGE).</summary>
    public IReadOnlyList<MergeAction> WhenMatched { get; init; } = [];

    /// <summary>The clauses for a source row no target row matches, in order: <see cref="MergeAction.Insert"/>,
    /// <see cref="MergeAction.InsertColumns"/> or <see cref="MergeAction.InsertValues"/>, each with an optional
    /// condition over the source row. Empty inserts nothing.</summary>
    public IReadOnlyList<MergeAction> WhenNotMatched { get; init; } = [];

    /// <summary>The clauses for a target row no source row matches, in order: <see cref="MergeAction.UpdateSet"/>
    /// or <see cref="MergeAction.Delete"/>, each with an optional condition over the target row. Any clause here
    /// makes the MERGE read every file of the table, since any row may be unmatched.</summary>
    public IReadOnlyList<MergeAction> WhenNotMatchedBySource { get; init; } = [];

    /// <summary>
    /// Evolves the table's schema to take the source columns the MERGE writes, in the same commit, as Spark's
    /// <c>MERGE WITH SCHEMA EVOLUTION</c> does. Off by default, as in Spark: a typo in a column name should not
    /// silently add a column. Which columns evolve, and how, is the format's own: see Delta Lake's
    /// <c>DeltaTable.MergeAsync</c>. Iceberg does not support it yet, and refuses it.
    /// </summary>
    public bool MergeSchema { get; init; }

    /// <summary>
    /// How a data file holding a row the MERGE updates or deletes is changed: rewritten with its changed rows applied
    /// and the rest copied (<see cref="RowDeleteMode.CopyOnWrite"/>), or left in place with the changed rows masked by
    /// a deletion vector or position delete and the updated rows written to a new file
    /// (<see cref="RowDeleteMode.DeletionVector"/>, merge-on-read). Null (the default) lets the table decide: Delta
    /// Lake's <c>delta.enableDeletionVectors</c>, and Iceberg's <c>write.merge.mode</c>. See the format's
    /// <c>MergeAsync</c>.
    /// </summary>
    public RowDeleteMode? DeleteMode { get; init; }
}

/// <summary>
/// What a MERGE did, named as Spark names the MERGE's <c>operationMetrics</c>.
/// </summary>
/// <param name="NumSourceRows">The rows the source held.</param>
/// <param name="NumTargetRowsInserted">Source rows inserted by a not-matched clause.</param>
/// <param name="NumTargetRowsMatchedUpdated">Target rows a matched clause updated.</param>
/// <param name="NumTargetRowsNotMatchedBySourceUpdated">Target rows a not-matched-by-source clause updated.</param>
/// <param name="NumTargetRowsMatchedDeleted">Target rows a matched clause deleted.</param>
/// <param name="NumTargetRowsNotMatchedBySourceDeleted">Target rows a not-matched-by-source clause deleted.</param>
/// <param name="NumTargetRowsCopied">Unchanged target rows rewritten because their file held a changed row.</param>
/// <param name="NumTargetFilesAdded">Data files the MERGE added: rewrites, post-images and inserts. A file given a
/// deletion vector is not counted, as Spark does not count it.</param>
/// <param name="NumTargetFilesRemoved">Data files the MERGE removed. A file given a deletion vector is not counted,
/// as Spark does not count it.</param>
public sealed record MergeMetrics(
    long NumSourceRows,
    long NumTargetRowsInserted,
    long NumTargetRowsMatchedUpdated,
    long NumTargetRowsNotMatchedBySourceUpdated,
    long NumTargetRowsMatchedDeleted,
    long NumTargetRowsNotMatchedBySourceDeleted,
    long NumTargetRowsCopied,
    long NumTargetFilesAdded,
    long NumTargetFilesRemoved)
{
    /// <summary>Target rows updated by any clause.</summary>
    public long NumTargetRowsUpdated => NumTargetRowsMatchedUpdated + NumTargetRowsNotMatchedBySourceUpdated;

    /// <summary>Target rows deleted by any clause.</summary>
    public long NumTargetRowsDeleted => NumTargetRowsMatchedDeleted + NumTargetRowsNotMatchedBySourceDeleted;

    /// <summary>The rows the MERGE wrote to data files: updated, copied and inserted.</summary>
    public long NumOutputRows => NumTargetRowsUpdated + NumTargetRowsCopied + NumTargetRowsInserted;
}
