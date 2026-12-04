// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;

namespace EngineeredWood.Iceberg.Planning;

/// <summary>
/// Resolves a caller's <see cref="BoundReference"/> (<see cref="Expressions.Expressions.Ref(int, string)"/>) against a
/// schema, as planning, reads, DELETE and UPDATE all must.
/// </summary>
/// <remarks>
/// <para>A bound reference is resolved by its field id, through struct fields only, as a path is: a field inside a list
/// or map has no single value per row. Its <see cref="BoundReference.Name"/> must be that field's full name (dotted
/// through its structs, compared case-sensitively). Planning once read the two halves separately (metrics pruning by
/// name, partition pruning by id), so a reference whose halves named different columns pruned the files of both and
/// could drop matching rows (#1118); one that disagrees with itself is refused instead. The name is only checked,
/// never used to find the field: a full name need not be unique (#771).</para>
/// </remarks>
internal static class BoundReferences
{
    /// <summary>
    /// The fields from the top of <paramref name="schema"/> down to the field <paramref name="reference"/> names,
    /// each with its position in its struct.
    /// </summary>
    /// <exception cref="UnboundReferenceException">The schema has no struct-reachable field of the reference's id.</exception>
    /// <exception cref="ArgumentException">The reference's name is not its field's full name.</exception>
    public static IReadOnlyList<(NestedField Field, int Position)> Resolve(BoundReference reference, StructType schema)
    {
        var path = new List<(NestedField, int)>();
        if (!Find(schema, reference.FieldId, path))
        {
            throw new UnboundReferenceException(
                reference.ToString(),
                $"Column reference '{reference.Name}' is bound to field id {reference.FieldId}, which is not a field of " +
                "the schema (fields inside a list or map are not columns a row expression can name).");
        }
        string fullName = string.Join(".", path.Select(p => p.Item1.Name));
        if (!string.Equals(fullName, reference.Name, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"Column reference '{reference.Name}' is bound to field id {reference.FieldId}, which is '{fullName}' " +
                "in the schema: a bound reference's name must be its field's full name (compared case-sensitively).");
        }
        return path;
    }

    private static bool Find(StructType type, int fieldId, List<(NestedField, int)> path)
    {
        for (int i = 0; i < type.Fields.Count; i++)
        {
            var field = type.Fields[i];
            path.Add((field, i));
            if (field.Id == fieldId || (field.Type is StructType inner && Find(inner, fieldId, path)))
                return true;
            path.RemoveAt(path.Count - 1);
        }
        return false;
    }

    /// <summary>
    /// Checks every bound reference in <paramref name="expression"/> against <paramref name="schema"/>, as
    /// <see cref="Resolve"/> does.
    /// </summary>
    public static void Check(Expression expression, StructType schema) =>
        Map(expression, r =>
        {
            Resolve(r, schema);
            return r;
        });

    /// <summary><paramref name="predicate"/> with each bound reference replaced by <paramref name="map"/>'s result.</summary>
    public static Predicate Map(Predicate predicate, Func<BoundReference, Expression> map) =>
        (Predicate)Map((Expression)predicate, map);

    /// <summary><paramref name="expression"/> with each bound reference replaced by <paramref name="map"/>'s result.</summary>
    public static Expression Map(Expression expression, Func<BoundReference, Expression> map) => expression switch
    {
        BoundReference r => map(r),
        FunctionCall f => f with { Arguments = f.Arguments.Select(a => Map(a, map)).ToList() },
        AndPredicate a => new AndPredicate(a.Children.Select(c => Map(c, map)).ToList()),
        OrPredicate o => new OrPredicate(o.Children.Select(c => Map(c, map)).ToList()),
        NotPredicate n => new NotPredicate(Map(n.Child, map)),
        ComparisonPredicate c => c with { Left = Map(c.Left, map), Right = Map(c.Right, map) },
        UnaryPredicate u => u with { Operand = Map(u.Operand, map) },
        SetPredicate s => s with { Operand = Map(s.Operand, map), Values = s.Values.Select(v => Map(v, map)).ToList() },
        _ => expression,
    };
}
