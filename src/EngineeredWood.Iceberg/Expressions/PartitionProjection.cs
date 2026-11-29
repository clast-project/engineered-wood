// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;
using Shared = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Expressions;

/// <summary>
/// Projects a row filter onto a partition spec, as Iceberg Java's <c>Projections</c> does (checked against
/// <c>TestData/transforms/projection-vectors.json</c>, which Java generated).
/// <list type="bullet">
/// <item><b>Inclusive:</b> a predicate over the partition tuple that is true for every partition that may
/// hold a matching row. A partition it rejects can be skipped.</item>
/// <item><b>Strict:</b> a predicate over the partition tuple that is true only for partitions in which every
/// row matches.</item>
/// </list>
/// </summary>
/// <remarks>
/// <para>The filter's column references must be bound (<see cref="BoundReference"/>, by field id) to the
/// schema the spec's source ids name. The result references partition fields as
/// <see cref="BoundReference"/>s of their partition field id and name. An unbound reference, an operand that
/// is not a column, a literal that is not a value of the column's type, an <see cref="UnknownTransform"/>
/// and a multi-argument field all project to nothing: <c>true</c> inclusively, <c>false</c> strictly.</para>
/// <para>NOTs are pushed down to the leaves first. A leaf over a column with several partition fields
/// projects to the AND of its fields' projections (inclusive) or their OR (strict).</para>
/// <para>Temporal transforms widen a negative projected value by one, as Java does, so that tables written
/// by Iceberg versions whose temporal transforms rounded pre-1970 values towards zero still prune
/// correctly.</para>
/// </remarks>
internal static class PartitionProjection
{
    public static Predicate Inclusive(Predicate filter, PartitionSpec spec, Schema schema) =>
        Project(RewriteNot(filter), spec, schema, inclusive: true);

    public static Predicate Strict(Predicate filter, PartitionSpec spec, Schema schema) =>
        Project(RewriteNot(filter), spec, schema, inclusive: false);

    // ── NOT push-down ──

    internal static Predicate RewriteNot(Predicate p) => p switch
    {
        AndPredicate a => Shared.And(a.Children.Select(RewriteNot).ToArray()),
        OrPredicate o => Shared.Or(o.Children.Select(RewriteNot).ToArray()),
        NotPredicate n => Negate(n.Child),
        _ => p,
    };

    private static Predicate Negate(Predicate p) => p switch
    {
        TruePredicate => Shared.False,
        FalsePredicate => Shared.True,
        NotPredicate n => RewriteNot(n.Child),
        AndPredicate a => Shared.Or(a.Children.Select(Negate).ToArray()),
        OrPredicate o => Shared.And(o.Children.Select(Negate).ToArray()),
        ComparisonPredicate c when Inverse(c.Op) is { } inverse => c with { Op = inverse },
        // The shared evaluator answers false for a null IS NAN but null for a null IS NOT NAN, so NOT (x IS NAN)
        // keeps a null row that x IS NOT NAN drops. (Java's notNaN is true for null, so Java's rewrite is exact
        // there.) The other way, NOT (x IS NOT NAN) is null for a null row, which selects what x IS NAN selects.
        UnaryPredicate { Op: UnaryOperator.IsNaN } u => Shared.Or(
            u with { Op = UnaryOperator.IsNull }, u with { Op = UnaryOperator.IsNotNaN }),
        UnaryPredicate u => u with
        {
            Op = u.Op switch
            {
                UnaryOperator.IsNull => UnaryOperator.IsNotNull,
                UnaryOperator.IsNotNull => UnaryOperator.IsNull,
                _ => UnaryOperator.IsNaN, // IS NOT NAN
            },
        },
        SetPredicate s => s with { Op = s.Op == SetOperator.In ? SetOperator.NotIn : SetOperator.In },
        _ => new NotPredicate(p), // NOT of what cannot be inverted (null-safe equality): projects to nothing
    };

    private static ComparisonOperator? Inverse(ComparisonOperator op) => op switch
    {
        ComparisonOperator.Equal => ComparisonOperator.NotEqual,
        ComparisonOperator.NotEqual => ComparisonOperator.Equal,
        ComparisonOperator.LessThan => ComparisonOperator.GreaterThanOrEqual,
        ComparisonOperator.LessThanOrEqual => ComparisonOperator.GreaterThan,
        ComparisonOperator.GreaterThan => ComparisonOperator.LessThanOrEqual,
        ComparisonOperator.GreaterThanOrEqual => ComparisonOperator.LessThan,
        ComparisonOperator.StartsWith => ComparisonOperator.NotStartsWith,
        ComparisonOperator.NotStartsWith => ComparisonOperator.StartsWith,
        _ => null,
    };

    // ── Projection ──

    private enum Op { Lt, LtEq, Gt, GtEq, Eq, NotEq, StartsWith, NotStartsWith, In, NotIn, IsNull, NotNull, IsNaN, NotNaN }

    /// <summary>A leaf over one column: the operator and its literals, coerced to the column's type.</summary>
    private readonly record struct Leaf(int FieldId, Op Op, IReadOnlyList<LiteralValue> Values)
    {
        public LiteralValue Value => Values[0];
    }

    private static Predicate Project(Predicate p, PartitionSpec spec, Schema schema, bool inclusive)
    {
        switch (p)
        {
            case TruePredicate or FalsePredicate:
                return p;
            case AndPredicate a:
                return Shared.And(a.Children.Select(c => Project(c, spec, schema, inclusive)).ToArray());
            case OrPredicate o:
                return Shared.Or(o.Children.Select(c => Project(c, spec, schema, inclusive)).ToArray());
        }

        var nothing = inclusive ? Shared.True : Shared.False;
        if (ToLeaf(p, schema) is not { } leaf)
            return nothing;

        var source = PartitionTypes.FindField(schema.Fields, leaf.FieldId)!.Type;
        var projected = new List<Predicate>();
        foreach (var field in spec.Fields)
        {
            if (field.SourceId != leaf.FieldId || field.SourceIds is { Count: > 1 })
                continue;
            projected.Add(ProjectField(leaf, field, source, inclusive) ?? nothing);
        }

        if (projected.Count == 0)
            return nothing;
        return inclusive ? Shared.And(projected.ToArray()) : Shared.Or(projected.ToArray());
    }

    private static Leaf? ToLeaf(Predicate p, Schema schema)
    {
        switch (p)
        {
            case UnaryPredicate { Operand: BoundReference r } u when Source(schema, r.FieldId) is not null:
                return new Leaf(r.FieldId, u.Op switch
                {
                    UnaryOperator.IsNull => Op.IsNull,
                    UnaryOperator.IsNotNull => Op.NotNull,
                    UnaryOperator.IsNaN => Op.IsNaN,
                    _ => Op.NotNaN,
                }, []);

            case ComparisonPredicate c:
            {
                BoundReference? reference;
                LiteralValue literal;
                ComparisonOperator op = c.Op;
                if (c is { Left: BoundReference l, Right: LiteralExpression lr })
                {
                    (reference, literal) = (l, lr.Value);
                }
                else if (c is { Left: LiteralExpression ll, Right: BoundReference r2 } && Flip(op) is { } flipped)
                {
                    (reference, literal, op) = (r2, ll.Value, flipped);
                }
                else
                {
                    return null;
                }

                var leafOp = op switch
                {
                    ComparisonOperator.LessThan => Op.Lt,
                    ComparisonOperator.LessThanOrEqual => Op.LtEq,
                    ComparisonOperator.GreaterThan => Op.Gt,
                    ComparisonOperator.GreaterThanOrEqual => Op.GtEq,
                    // x <=> v with a non-null v selects exactly the rows x = v selects.
                    ComparisonOperator.Equal or ComparisonOperator.NullSafeEqual => Op.Eq,
                    ComparisonOperator.NotEqual => Op.NotEq,
                    ComparisonOperator.StartsWith => Op.StartsWith,
                    ComparisonOperator.NotStartsWith => Op.NotStartsWith,
                    _ => (Op?)null,
                };
                if (leafOp is null || Source(schema, reference.FieldId) is not { } type
                    || SparkRounds(type, literal, setMember: false) || Coerce(type, literal) is not { } value)
                    return null;
                if (leafOp is Op.StartsWith or Op.NotStartsWith && type is not StringType)
                    return null;
                return new Leaf(reference.FieldId, leafOp.Value, [value]);
            }

            case SetPredicate { Operand: BoundReference r } s when Source(schema, r.FieldId) is { } setType:
            {
                if (!s.TryGetLiteralValues(out var literals) || literals.Count == 0)
                    return null;
                var values = new List<LiteralValue>(literals.Count);
                foreach (var literal in literals)
                {
                    if (SparkRounds(setType, literal, setMember: true) || Coerce(setType, literal) is not { } value)
                        return null;
                    values.Add(value);
                }
                return new Leaf(r.FieldId, s.Op == SetOperator.In ? Op.In : Op.NotIn, values);
            }
        }

        return null;
    }

    private static ComparisonOperator? Flip(ComparisonOperator op) => op switch
    {
        ComparisonOperator.LessThan => ComparisonOperator.GreaterThan,
        ComparisonOperator.LessThanOrEqual => ComparisonOperator.GreaterThanOrEqual,
        ComparisonOperator.GreaterThan => ComparisonOperator.LessThan,
        ComparisonOperator.GreaterThanOrEqual => ComparisonOperator.LessThanOrEqual,
        ComparisonOperator.Equal or ComparisonOperator.NotEqual or ComparisonOperator.NullSafeEqual => op,
        _ => null, // a literal STARTS WITH a column is not a column predicate
    };

    private static PrimitiveType? Source(Schema schema, int fieldId) =>
        PartitionTypes.FindField(schema.Fields, fieldId)?.Type as PrimitiveType;

    /// <summary>
    /// Whether Spark, comparing a <paramref name="source"/> decimal column with <paramref name="literal"/>, compares
    /// rounded values: it casts both to their least common type, and when that needs more than 38 digits it keeps
    /// the integral ones and gives up scale. <c>d = 0</c> over a <c>decimal(38,38)</c> holding <c>1e-38</c> is then
    /// true. The projection compares the real values, so it would prune that row's partition, or prove the leaf
    /// for a partition whose rows do not all match; such a leaf projects to nothing instead.
    /// </summary>
    /// <remarks>
    /// The common type of <c>decimal(p1, s1)</c> and <c>decimal(p2, s2)</c> has scale <c>max(s1, s2)</c> and
    /// <c>max(p1 - s1, p2 - s2)</c> integral digits. A literal's integral digits are counted as its digits, as Spark
    /// types a comparison's literal; a set member resolves through its type, so an integral one counts as a long's
    /// twenty, and a decimal one is overcounted by its digits, which is conservative.
    /// </remarks>
    private static bool SparkRounds(IcebergType source, LiteralValue literal, bool setMember)
    {
        if (source is not DecimalType d)
            return false;
        BigInteger unscaled;
        int scale;
        switch (literal.Type)
        {
            case LiteralValue.Kind.Decimal:
            {
                int[] bits = decimal.GetBits(literal.AsDecimal);
                unscaled = new BigInteger((uint)bits[0]) | (new BigInteger((uint)bits[1]) << 32) | (new BigInteger((uint)bits[2]) << 64);
                scale = (bits[3] >> 16) & 0xFF;
                break;
            }
            case LiteralValue.Kind.HighPrecisionDecimal:
                (unscaled, scale) = literal.AsHighPrecisionDecimal;
                break;
            case LiteralValue.Kind.Int32 or LiteralValue.Kind.Int64:
                unscaled = literal.Type == LiteralValue.Kind.Int32 ? literal.AsInt32 : literal.AsInt64;
                scale = 0;
                if (setMember)
                    return 20 + d.Scale > 38;
                break;
            default:
                return false; // not an exact numeric: no decimal unification
        }
        if (scale < 0)
            return true;
        int digits = BigInteger.Abs(unscaled).ToString(System.Globalization.CultureInfo.InvariantCulture).Length;
        long literalIntegral = setMember ? digits : Math.Max(digits - scale, 1);
        long integral = Math.Max(literalIntegral, d.Precision - d.Scale);
        return integral + Math.Max(scale, d.Scale) > 38;
    }

    /// <summary>The literal as a value of <paramref name="type"/>, or null when it is not one (or is null).</summary>
    private static LiteralValue? Coerce(IcebergType type, LiteralValue literal)
    {
        if (literal.IsNull)
            return null;
        // An int column compared with a long literal that fits: what a filter built from a C# long looks like.
        if (type is IntegerType && literal.Type == LiteralValue.Kind.Int64)
            return literal.AsInt64 is >= int.MinValue and <= int.MaxValue ? LiteralValue.Of((int)literal.AsInt64) : (LiteralValue?)null;
        try
        {
            return IcebergLiterals.Coerce(type, literal);
        }
        catch (Exception e) when (e is ArgumentException or NotSupportedException)
        {
            return null;
        }
    }

    // ── One partition field ──

    /// <summary>The leaf's projection onto one field, or null when the field says nothing about it.</summary>
    private static Predicate? ProjectField(Leaf leaf, PartitionField field, IcebergType source, bool inclusive)
    {
        var transform = field.Transform;
        if (transform is UnknownTransform or VoidTransform || !transform.CanTransform(source))
            return null;
        var target = new BoundReference(field.FieldId, field.Name);

        if (leaf.Op is Op.IsNull or Op.NotNull)
            return new UnaryPredicate(target, leaf.Op == Op.IsNull ? UnaryOperator.IsNull : UnaryOperator.IsNotNull);
        if (transform is IdentityTransform)
            return Same(target, leaf);
        if (leaf.Op is Op.IsNaN or Op.NotNaN)
            return null;

        try
        {
            return transform switch
            {
                BucketTransform => inclusive ? BucketInclusive(target, transform, source, leaf) : BucketStrict(target, transform, source, leaf),
                TruncateTransform t when source is StringType or BinaryType =>
                    inclusive ? TruncateArrayInclusive(target, t, source, leaf) : TruncateArrayStrict(target, t, source, leaf),
                TruncateTransform t when source is IntegerType or LongType && !RangeBoundIsOrdered(t, source, leaf) => null,
                TruncateTransform t when source is IntegerType or LongType => inclusive
                    ? AdmitWrapped(OrderedInclusive(target, transform, source, leaf), target, t, source, leaf)
                    : ExcludeWrapped(OrderedStrict(target, transform, source, leaf), target, t, source, leaf),
                TruncateTransform => inclusive ? OrderedInclusive(target, transform, source, leaf) : OrderedStrict(target, transform, source, leaf),
                // day of a date is the date itself, which no writer got wrong, so it is not widened (as in Java)
                DayTransform when source is DateType =>
                    inclusive ? OrderedInclusive(target, transform, source, leaf) : OrderedStrict(target, transform, source, leaf),
                // year, month, day, hour
                _ => inclusive
                    ? FixInclusiveTime(OrderedInclusive(target, transform, source, leaf))
                    : FixStrictTime(OrderedStrict(target, transform, source, leaf)),
            };
        }
        catch (Exception e) when (e is NotSupportedException or ArgumentException or OverflowException)
        {
            // v ± 1 is no value of the source type (a decimal one step past its precision, a nanosecond timestamp
            // past a long's range), or v ± 1 or its transform is outside what .NET's date types hold. Projecting
            // nothing is always sound.
            return null;
        }
    }

    // ── truncate of an int or long that wraps (Java's arithmetic, which Transform.Apply keeps) ──

    /// <summary>
    /// The one partition a truncate of an int or long can wrap into: the values just above the type's minimum
    /// floor below it, and Java's arithmetic wraps that to near the maximum (truncate[10] of int.MinValue is
    /// 2147483646). Null when the minimum is itself a multiple of the width, so nothing wraps.
    /// </summary>
    private static LiteralValue? WrappedPartition(TruncateTransform t, IcebergType source)
    {
        var lowest = source is IntegerType ? LiteralValue.Of(int.MinValue) : LiteralValue.Of(long.MinValue);
        var p = t.Apply(source, lowest);
        bool wrapped = source is IntegerType ? p.AsInt32 > 0 : p.AsInt64 > 0;
        return wrapped ? p : (LiteralValue?)null;
    }

    /// <summary>
    /// Whether a range bound projects in order: the width keeps Java's arithmetic from overflowing in general,
    /// and <c>v</c>, <c>v - 1</c> and <c>v + 1</c> neither overflow nor fall
    /// in the wrapped partition, whose value says nothing about order (strict <c>x &lt; int.MinValue</c> would
    /// otherwise become <c>p &lt; 2147483646</c>). Equalities need no such care: the transform is still a function.
    /// </summary>
    private static bool RangeBoundIsOrdered(TruncateTransform t, IcebergType source, Leaf leaf)
    {
        if (leaf.Op is not (Op.Lt or Op.LtEq or Op.Gt or Op.GtEq))
            return true;
        // Past 2^30, an int truncate's (v % W) + W itself overflows for ordinary values (truncate[2147483647] of 9
        // is -2147483647), so its order means nothing. A long's cannot: W is an int.
        if (source is IntegerType && t.Width > int.MaxValue / 2)
            return false;
        long v = source is IntegerType ? leaf.Value.AsInt32 : leaf.Value.AsInt64;
        long min = source is IntegerType ? int.MinValue : long.MinValue;
        long max = source is IntegerType ? int.MaxValue : long.MaxValue;
        if (v == min || v == max)
            return false;
        if (WrappedPartition(t, source) is not { } wrapped)
            return true;
        foreach (long bound in new[] { v - 1, v, v + 1 })
        {
            var value = source is IntegerType ? LiteralValue.Of((int)bound) : LiteralValue.Of(bound);
            if (t.Apply(source, value).Equals(wrapped))
                return false;
        }
        return true;
    }

    /// <summary>
    /// An inclusive range below a bound must keep the wrapped partition, whose rows are the type's lowest
    /// values. Java's projection skips it, so Java can lose those rows; EW does not follow it there.
    /// </summary>
    private static Predicate? AdmitWrapped(Predicate? projected, BoundReference target, TruncateTransform t, IcebergType source, Leaf leaf) =>
        projected is not null && leaf.Op is Op.Lt or Op.LtEq && WrappedPartition(t, source) is { } wrapped
            ? Shared.Or(projected, Compare(target, Op.Eq, wrapped))
            : projected;

    /// <summary>A strict range above a bound must not certify the wrapped partition, whose rows are the lowest values.</summary>
    private static Predicate? ExcludeWrapped(Predicate? projected, BoundReference target, TruncateTransform t, IcebergType source, Leaf leaf) =>
        projected is not null && leaf.Op is Op.Gt or Op.GtEq && WrappedPartition(t, source) is { } wrapped
            ? Shared.And(projected, Compare(target, Op.NotEq, wrapped))
            : projected;

    private static Predicate Same(BoundReference target, Leaf leaf) => leaf.Op switch
    {
        Op.IsNaN => new UnaryPredicate(target, UnaryOperator.IsNaN),
        Op.NotNaN => new UnaryPredicate(target, UnaryOperator.IsNotNaN),
        Op.In => new SetPredicate(target, leaf.Values, SetOperator.In),
        Op.NotIn => new SetPredicate(target, leaf.Values, SetOperator.NotIn),
        _ => Compare(target, leaf.Op, leaf.Value),
    };

    private static Predicate? BucketInclusive(BoundReference target, Transform t, IcebergType source, Leaf leaf) => leaf.Op switch
    {
        Op.Eq => Compare(target, Op.Eq, t.Apply(source, leaf.Value)),
        Op.In => Set(target, Op.In, leaf.Values.Select(v => t.Apply(source, v))),
        _ => null,
    };

    private static Predicate? BucketStrict(BoundReference target, Transform t, IcebergType source, Leaf leaf) => leaf.Op switch
    {
        Op.NotEq => Compare(target, Op.NotEq, t.Apply(source, leaf.Value)),
        Op.NotIn => Set(target, Op.NotIn, leaf.Values.Select(v => t.Apply(source, v))),
        _ => null,
    };

    /// <summary>
    /// A transform that preserves order, so a range on the source is a range on the partition value: truncate
    /// of a number, and the temporal transforms. <c>v - 1</c> and <c>v + 1</c> step by the source's unit.
    /// </summary>
    private static Predicate? OrderedInclusive(BoundReference target, Transform t, IcebergType source, Leaf leaf) => leaf.Op switch
    {
        Op.Lt => Compare(target, Op.LtEq, t.Apply(source, Step(source, leaf.Value, -1))),
        Op.LtEq => Compare(target, Op.LtEq, t.Apply(source, leaf.Value)),
        Op.Gt => Compare(target, Op.GtEq, t.Apply(source, Step(source, leaf.Value, 1))),
        Op.GtEq => Compare(target, Op.GtEq, t.Apply(source, leaf.Value)),
        Op.Eq => Compare(target, Op.Eq, t.Apply(source, leaf.Value)),
        Op.In => Set(target, Op.In, leaf.Values.Select(v => t.Apply(source, v))),
        _ => null,
    };

    private static Predicate? OrderedStrict(BoundReference target, Transform t, IcebergType source, Leaf leaf) => leaf.Op switch
    {
        Op.Lt => Compare(target, Op.Lt, t.Apply(source, leaf.Value)),
        Op.LtEq => Compare(target, Op.Lt, t.Apply(source, Step(source, leaf.Value, 1))),
        Op.Gt => Compare(target, Op.Gt, t.Apply(source, leaf.Value)),
        Op.GtEq => Compare(target, Op.Gt, t.Apply(source, Step(source, leaf.Value, -1))),
        Op.NotEq => Compare(target, Op.NotEq, t.Apply(source, leaf.Value)),
        Op.NotIn => Set(target, Op.NotIn, leaf.Values.Select(v => t.Apply(source, v))),
        _ => null,
    };

    /// <summary>truncate of a string (by code point) or binary (by byte): ranges keep their ends inclusive.</summary>
    private static Predicate? TruncateArrayInclusive(BoundReference target, TruncateTransform t, IcebergType source, Leaf leaf)
    {
        switch (leaf.Op)
        {
            case Op.Lt or Op.LtEq:
                return Compare(target, Op.LtEq, t.Apply(source, leaf.Value));
            case Op.Gt or Op.GtEq:
                return Compare(target, Op.GtEq, t.Apply(source, leaf.Value));
            case Op.Eq:
                return Compare(target, Op.Eq, t.Apply(source, leaf.Value));
            case Op.In:
                return Set(target, Op.In, leaf.Values.Select(v => t.Apply(source, v)));
            case Op.StartsWith:
            {
                int length = CodePoints(leaf.Value.AsString);
                // A prefix at least as long as the width fixes the whole partition value.
                return length < t.Width ? Compare(target, Op.StartsWith, leaf.Value)
                    : length == t.Width ? Compare(target, Op.Eq, leaf.Value)
                    : Compare(target, Op.StartsWith, t.Apply(source, leaf.Value));
            }
            case Op.NotStartsWith:
            {
                int length = CodePoints(leaf.Value.AsString);
                return length < t.Width ? Compare(target, Op.NotStartsWith, leaf.Value)
                    : length == t.Width ? Compare(target, Op.NotEq, leaf.Value)
                    : null;
            }
        }

        return null;
    }

    private static Predicate? TruncateArrayStrict(BoundReference target, TruncateTransform t, IcebergType source, Leaf leaf)
    {
        switch (leaf.Op)
        {
            case Op.Lt or Op.LtEq:
                return Compare(target, Op.Lt, t.Apply(source, leaf.Value));
            case Op.Gt or Op.GtEq:
                return Compare(target, Op.Gt, t.Apply(source, leaf.Value));
            case Op.NotEq:
                return Compare(target, Op.NotEq, t.Apply(source, leaf.Value));
            case Op.NotIn:
                return Set(target, Op.NotIn, leaf.Values.Select(v => t.Apply(source, v)));
            case Op.StartsWith:
            {
                int length = CodePoints(leaf.Value.AsString);
                return length < t.Width ? Compare(target, Op.StartsWith, leaf.Value)
                    : length == t.Width ? Compare(target, Op.Eq, leaf.Value)
                    : null;
            }
            case Op.NotStartsWith:
            {
                int length = CodePoints(leaf.Value.AsString);
                return length < t.Width ? Compare(target, Op.NotStartsWith, leaf.Value)
                    : length == t.Width ? Compare(target, Op.NotEq, leaf.Value)
                    : Compare(target, Op.NotStartsWith, t.Apply(source, leaf.Value));
            }
        }

        return null;
    }

    // ── Pre-1970 compensation for the temporal transforms (Java's ProjectionUtil.fix*TimeProjection) ──

    /// <summary>
    /// Old writers' temporal transforms rounded a pre-epoch value towards zero, one above the floored value.
    /// An inclusive bound that is negative must admit that value too.
    /// </summary>
    private static Predicate? FixInclusiveTime(Predicate? projected) => projected switch
    {
        ComparisonPredicate { Op: ComparisonOperator.LessThan or ComparisonOperator.LessThanOrEqual } c
            when Negative(c) is { } v => c with { Right = new LiteralExpression(Plus(v, 1)) },
        ComparisonPredicate { Op: ComparisonOperator.Equal, Left: BoundReference r } c when Negative(c) is { } v =>
            new SetPredicate(r, [v, Plus(v, 1)], SetOperator.In),
        SetPredicate { Op: SetOperator.In } s => WithSuccessorsOfNegatives(s),
        _ => projected,
    };

    /// <summary>
    /// A strict bound that is negative must exclude the value an old writer may have stored. Java widens a lower
    /// bound at zero too (<c>&gt; 0</c> becomes <c>&gt; 1</c>), which only gives up some pruning; EW matches it.
    /// </summary>
    private static Predicate? FixStrictTime(Predicate? projected) => projected switch
    {
        ComparisonPredicate { Op: ComparisonOperator.GreaterThan or ComparisonOperator.GreaterThanOrEqual, Right: LiteralExpression l } c
            when Ordinal(l.Value) <= 0 => c with { Right = new LiteralExpression(Plus(l.Value, 1)) },
        ComparisonPredicate { Op: ComparisonOperator.NotEqual, Left: BoundReference r } c when Negative(c) is { } v =>
            new SetPredicate(r, [v, Plus(v, 1)], SetOperator.NotIn),
        SetPredicate { Op: SetOperator.NotIn } s => WithSuccessorsOfNegatives(s),
        _ => projected,
    };

    private static LiteralValue? Negative(ComparisonPredicate c) =>
        c.Right is LiteralExpression { Value: var v } && Ordinal(v) < 0 ? v : (LiteralValue?)null;

    private static Predicate WithSuccessorsOfNegatives(SetPredicate s)
    {
        s.TryGetLiteralValues(out var values);
        if (!values.Any(v => Ordinal(v) < 0))
            return s;
        var widened = values.Concat(values.Where(v => Ordinal(v) < 0).Select(v => Plus(v, 1))).Distinct().ToList();
        return new SetPredicate(s.Operand, widened, s.Op);
    }

    /// <summary>A temporal result as a number: an int for year, month and hour, days for day.</summary>
    private static long Ordinal(LiteralValue v) => v.Type == LiteralValue.Kind.Int32
        ? v.AsInt32
        : IcebergLiterals.ToEpochDays(IcebergType.Date, v);

    private static LiteralValue Plus(LiteralValue v, int delta) => v.Type == LiteralValue.Kind.Int32
        ? LiteralValue.Of(v.AsInt32 + delta)
        : IcebergLiterals.DateLiteral(IcebergLiterals.ToEpochDays(IcebergType.Date, v) + delta);

    // ── Helpers ──

    /// <summary><paramref name="value"/> plus <paramref name="delta"/> of the source's unit, wrapping as Java's arithmetic does.</summary>
    private static LiteralValue Step(IcebergType source, LiteralValue value, int delta) => source switch
    {
        IntegerType => LiteralValue.Of(unchecked(value.AsInt32 + delta)),
        LongType => LiteralValue.Of(unchecked(value.AsInt64 + delta)),
        DecimalType => LiteralValue.HighPrecisionDecimalOf(
            value.AsHighPrecisionDecimal.UnscaledValue + delta, value.AsHighPrecisionDecimal.Scale),
        DateType => IcebergLiterals.DateLiteral(IcebergLiterals.ToEpochDays(source, value) + delta),
        TimestampType or TimestamptzType => IcebergLiterals.MicrosLiteral(IcebergLiterals.ToEpochMicros(source, value) + delta),
        // Checked: v + 1 past long.MaxValue (or v - 1 past MinValue) would wrap to the other end. Those bounds are
        // trivial (x <= MaxValue holds for every non-null row), so an overflow projects to nothing.
        TimestampNsType or TimestamptzNsType => LiteralValue.TimestampNanosOf(checked(IcebergLiterals.ToEpochNanos(source, value) + delta)),
        _ => throw new NotSupportedException($"A {IcebergLiterals.TypeName(source)} value has no successor."),
    };

    private static Predicate Compare(BoundReference target, Op op, LiteralValue value) =>
        new ComparisonPredicate(target, op switch
        {
            Op.Lt => ComparisonOperator.LessThan,
            Op.LtEq => ComparisonOperator.LessThanOrEqual,
            Op.Gt => ComparisonOperator.GreaterThan,
            Op.GtEq => ComparisonOperator.GreaterThanOrEqual,
            Op.Eq => ComparisonOperator.Equal,
            Op.NotEq => ComparisonOperator.NotEqual,
            Op.StartsWith => ComparisonOperator.StartsWith,
            _ => ComparisonOperator.NotStartsWith,
        }, new LiteralExpression(value));

    /// <summary>A set of transformed values. Two values can transform to one; like Java, the list keeps both.</summary>
    private static Predicate Set(BoundReference target, Op op, IEnumerable<LiteralValue> values) =>
        new SetPredicate(target, values.ToList(), op == Op.In ? SetOperator.In : SetOperator.NotIn);

    private static int CodePoints(string s)
    {
        int count = 0;
        for (int i = 0; i < s.Length; i++, count++)
        {
            if (char.IsHighSurrogate(s[i]) && i + 1 < s.Length)
                i++;
        }
        return count;
    }
}
