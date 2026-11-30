// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Parquet.Schema;

namespace EngineeredWood.Parquet;

/// <summary>
/// The columns a read decodes: every column (<see cref="All"/>, the default), columns by name
/// (<see cref="ByNames"/>), or columns by Parquet <c>field_id</c> (<see cref="ByFieldIds"/>).
/// </summary>
/// <remarks>
/// <para>A selection by name takes the names every read method's <c>columnNames</c> takes: a top-level column (a leaf, or
/// a group, which selects all its leaves), or else a nested leaf by its dotted path. A name with a dot in it can say
/// either, and the top-level column wins.</para>
/// <para>A selection by field id has no such ambiguity, and is resolved against each file's own schema, so one selection
/// reads every file of a table whose columns were renamed. An id selects the schema element that carries it, and with
/// it everything below: a leaf, a struct (all its fields), a list or a map. An id under a struct alone reads just that
/// part of the struct, which comes back holding only what was selected; an id under a list, a map or another repeated
/// group reads the whole of the outermost one, as a dotted path does. An id the file does not have is skipped, since
/// a table format adds columns without rewriting the files that predate them. An id two elements of the file carry
/// cannot be resolved, and the read throws <see cref="ParquetFormatException"/>. The top-level columns come back in
/// the order the ids first reach them, each once.</para>
/// </remarks>
public readonly struct ColumnSelection
{
    private ColumnSelection(IReadOnlyList<int>? fieldIds, IReadOnlyList<string>? names)
    {
        FieldIds = fieldIds;
        Names = names;
    }

    /// <summary>Every column of the file.</summary>
    public static ColumnSelection All => default;

    /// <summary>The columns <paramref name="names"/> names, as a read's <c>columnNames</c> does.</summary>
    /// <exception cref="ArgumentNullException"><paramref name="names"/> is null.</exception>
    public static ColumnSelection ByNames(IReadOnlyList<string> names) =>
        new(null, names ?? throw new ArgumentNullException(nameof(names)));

    /// <summary>The columns that carry the Parquet <c>field_id</c>s <paramref name="fieldIds"/>.</summary>
    /// <exception cref="ArgumentNullException"><paramref name="fieldIds"/> is null.</exception>
    public static ColumnSelection ByFieldIds(IReadOnlyList<int> fieldIds) =>
        new(fieldIds ?? throw new ArgumentNullException(nameof(fieldIds)), null);

    /// <summary>Whether this selects every column.</summary>
    public bool IsAll => FieldIds is null && Names is null;

    /// <summary>The field ids selected, or null for a selection that is not by field id.</summary>
    public IReadOnlyList<int>? FieldIds { get; }

    /// <summary>The names selected, or null for a selection that is not by name.</summary>
    public IReadOnlyList<string>? Names { get; }

    /// <summary>The selection a read's <c>columnNames</c> make: <see cref="All"/> for null.</summary>
    internal static ColumnSelection FromNames(IReadOnlyList<string>? names) => names is null ? All : new(null, names);

    /// <summary>
    /// This selection and the columns <paramref name="names"/> names after it, as a selected read adds the predicate
    /// columns a projection leaves out. Not for <see cref="All"/>, which has them already.
    /// </summary>
    internal ColumnSelection WithNames(IReadOnlyList<string> names)
    {
        if (names.Count == 0)
            return this;
        var all = new List<string>(Names ?? []);
        all.AddRange(names);
        return new(FieldIds, all);
    }

    /// <summary>
    /// The schema nodes the field ids select in <paramref name="schema"/>, each once, in the order the ids name them;
    /// an id the schema does not have is skipped. Empty for a selection that is not by field id.
    /// </summary>
    internal List<SchemaNode> FieldIdNodes(SchemaDescriptor schema)
    {
        var nodes = new List<SchemaNode>();
        if (FieldIds is null)
            return nodes;
        var seen = new HashSet<SchemaNode>();
        foreach (int id in FieldIds)
        {
            if (schema.FindFieldId(id) is { } node && seen.Add(node))
                nodes.Add(node);
        }
        return nodes;
    }

    /// <summary>
    /// The selection as the names of whole top-level columns, which resolve to nothing else: null when it selects a
    /// field id below the top level. A name is taken as it is. For <see cref="All"/>, every top-level column.
    /// </summary>
    internal List<string>? TopLevelNames(SchemaDescriptor schema)
    {
        if (IsAll)
            return schema.Root.Children.Select(c => c.Name).ToList();

        var names = new List<string>();
        foreach (var node in FieldIdNodes(schema))
        {
            if (!ReferenceEquals(node.Parent, schema.Root))
                return null;
            if (!names.Contains(node.Name))
                names.Add(node.Name);
        }
        if (Names is not null)
            names.AddRange(Names);
        return names;
    }
}
