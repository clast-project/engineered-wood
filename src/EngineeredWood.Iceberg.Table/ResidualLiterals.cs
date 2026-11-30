// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A residual's literals as the row evaluator must see them to compare them with the arrays
/// <see cref="IcebergArrowSchema"/> reads.
/// </summary>
/// <remarks>
/// <para>Only a uuid column needs this. It reads as its 16 RFC 4122 bytes (a <c>fixed_size_binary(16)</c>), which
/// the evaluator compares as binary, so a literal compared with it becomes those bytes too. Spark, whose answers the
/// reader is held to, reads a uuid as its canonical text, and Iceberg Java binds a string literal to a UUID; the two
/// agree on a canonical (lower-case, hyphenated) literal, and so does comparing the bytes, because the canonical
/// text orders as the unsigned bytes do. A UUID literal is taken as its bytes as well. Anything else compared with a
/// uuid column (another spelling, another kind of literal, a prefix match, a function over it) is refused, since
/// the engines read it differently.</para>
/// <para>Java orders UUIDs by their signed halves (#978); the bytes order unsigned, as Spark's text, Parquet's
/// statistics and the other Iceberg engines do.</para>
/// </remarks>
internal static class ResidualLiterals
{
    /// <summary><paramref name="residual"/>, its references resolved against <paramref name="schema"/>, ready for the evaluator.</summary>
    /// <exception cref="NotSupportedException">The residual compares a uuid column in a way the engines read differently.</exception>
    public static Predicate ForArrow(Predicate residual, StructType schema) => Rewrite(residual, schema);

    private static Predicate Rewrite(Predicate p, StructType schema)
    {
        switch (p)
        {
            case AndPredicate a:
                return new AndPredicate(a.Children.Select(c => Rewrite(c, schema)).ToList());
            case OrPredicate o:
                return new OrPredicate(o.Children.Select(c => Rewrite(c, schema)).ToList());
            case NotPredicate n:
                return new NotPredicate(Rewrite(n.Child, schema));
            case UnaryPredicate { Operand: UnboundReference, Op: UnaryOperator.IsNull or UnaryOperator.IsNotNull }:
                return p;
            case ComparisonPredicate c
                when c.Op is not (ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith):
                if (IsUuid(c.Left, schema) && c.Right is LiteralExpression right)
                    return c with { Right = UuidLiteral(right, p) };
                if (IsUuid(c.Right, schema) && c.Left is LiteralExpression left)
                    return c with { Left = UuidLiteral(left, p) };
                break;
            case SetPredicate s when IsUuid(s.Operand, schema):
                return s with
                {
                    Values = s.Values
                        .Select(v => v is LiteralExpression l ? UuidLiteral(l, p) : throw Refusal(p))
                        .ToList(),
                };
        }

        if (NamesUuid(p, schema))
            throw Refusal(p);
        return p;
    }

    private static Expression UuidLiteral(LiteralExpression literal, Predicate where)
    {
        var value = literal.Value;
        if (value.IsNull)
            return literal;
        if (value.Type == LiteralValue.Kind.Guid)
            return new LiteralExpression(LiteralValue.Of(SingleValueBinary.UuidBytes(value.AsGuid)));
        if (value.Type == LiteralValue.Kind.String && IsCanonical(value.AsString) && Guid.TryParse(value.AsString, out var g))
            return new LiteralExpression(LiteralValue.Of(SingleValueBinary.UuidBytes(g)));
        throw Refusal(where);
    }

    /// <summary>36 characters, lower-case hex in 8-4-4-4-12 groups: the text Spark holds for a uuid.</summary>
    private static bool IsCanonical(string text)
    {
        if (text.Length != 36)
            return false;
        for (int i = 0; i < text.Length; i++)
        {
            char ch = text[i];
            bool ok = i is 8 or 13 or 18 or 23 ? ch == '-' : ch is (>= '0' and <= '9') or (>= 'a' and <= 'f');
            if (!ok)
                return false;
        }
        return true;
    }

    private static NotSupportedException Refusal(Predicate p) => new(
        $"The residual {p} compares a uuid column other than with a canonical UUID literal (lower-case, hyphenated) " +
        "or a UUID; Spark and Iceberg Java read that differently, so it is not evaluated.");

    private static bool IsUuid(Expression e, StructType schema) =>
        e is UnboundReference r && Field(r.NameParts, schema)?.Type is UuidType;

    private static bool NamesUuid(Expression e, StructType schema) => e switch
    {
        UnboundReference r => Field(r.NameParts, schema)?.Type is UuidType,
        ComparisonPredicate c => NamesUuid(c.Left, schema) || NamesUuid(c.Right, schema),
        UnaryPredicate u => NamesUuid(u.Operand, schema),
        SetPredicate s => NamesUuid(s.Operand, schema) || s.Values.Any(v => NamesUuid(v, schema)),
        FunctionCall f => f.Arguments.Any(a => NamesUuid(a, schema)),
        AndPredicate a => a.Children.Any(c => NamesUuid(c, schema)),
        OrPredicate o => o.Children.Any(c => NamesUuid(c, schema)),
        NotPredicate n => NamesUuid(n.Child, schema),
        _ => false,
    };

    /// <summary>The field <paramref name="path"/> names, through struct fields only; null when there is none.</summary>
    internal static NestedField? Field(IReadOnlyList<string> path, StructType schema)
    {
        NestedField? field = null;
        var type = schema;
        for (int i = 0; i < path.Count; i++)
        {
            if (i > 0)
            {
                if (field!.Type is not StructType inner)
                    return null;
                type = inner;
            }
            field = type.Fields.FirstOrDefault(f => string.Equals(f.Name, path[i], StringComparison.Ordinal));
            if (field is null)
                return null;
        }
        return field;
    }
}
