// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Expressions;

/// <summary>
/// Evaluates <see cref="Predicate"/> trees against aggregated column
/// statistics, producing three-valued <see cref="FilterResult"/> answers
/// suitable for skipping files / row groups / stripes that provably contain
/// no matching rows.
/// </summary>
/// <remarks>
/// The evaluator is generic over the statistics carrier — each format plugs
/// in an <see cref="IStatisticsAccessor{TStats}"/> for its own metadata
/// representation. The evaluator itself contains no format-specific logic.
///
/// Conservative: when statistics are missing or the predicate references
/// expressions that statistics can't evaluate (e.g. function calls, two-column
/// comparisons), the result is <see cref="FilterResult.Unknown"/>. Callers
/// should not skip data on Unknown.
/// </remarks>
public static partial class StatisticsEvaluator
{
    /// <summary>
    /// Evaluates a predicate against statistics for a unit of data.
    /// </summary>
    public static FilterResult Evaluate<TStats>(
        Predicate predicate,
        TStats stats,
        IStatisticsAccessor<TStats> accessor)
    {
        return EvaluatePredicate(predicate, stats, accessor);
    }

    private static FilterResult EvaluatePredicate<TStats>(
        Predicate predicate,
        TStats stats,
        IStatisticsAccessor<TStats> accessor)
    {
        return predicate switch
        {
            TruePredicate => FilterResult.AlwaysTrue,
            FalsePredicate => FilterResult.AlwaysFalse,
            AndPredicate and => EvaluateAnd(and, stats, accessor),
            OrPredicate or => EvaluateOr(or, stats, accessor),
            NotPredicate not => EvaluateNot(not, stats, accessor),
            ComparisonPredicate cmp => EvaluateComparison(cmp, stats, accessor),
            UnaryPredicate unary => EvaluateUnary(unary, stats, accessor),
            SetPredicate set => EvaluateSet(set, stats, accessor),
            _ => FilterResult.Unknown,
        };
    }

    // ── And / Or / Not ──

    private static FilterResult EvaluateAnd<TStats>(
        AndPredicate and, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        bool allTrue = true;
        foreach (var child in and.Children)
        {
            var r = EvaluatePredicate(child, stats, accessor);
            if (r == FilterResult.AlwaysFalse) return FilterResult.AlwaysFalse;
            if (r != FilterResult.AlwaysTrue) allTrue = false;
        }
        return allTrue ? FilterResult.AlwaysTrue : FilterResult.Unknown;
    }

    private static FilterResult EvaluateOr<TStats>(
        OrPredicate or, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        bool allFalse = true;
        foreach (var child in or.Children)
        {
            var r = EvaluatePredicate(child, stats, accessor);
            if (r == FilterResult.AlwaysTrue) return FilterResult.AlwaysTrue;
            if (r != FilterResult.AlwaysFalse) allFalse = false;
        }
        return allFalse ? FilterResult.AlwaysFalse : FilterResult.Unknown;
    }

    private static FilterResult EvaluateNot<TStats>(
        NotPredicate not, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        return EvaluatePredicate(not.Child, stats, accessor) switch
        {
            FilterResult.AlwaysTrue => FilterResult.AlwaysFalse,
            FilterResult.AlwaysFalse => FilterResult.AlwaysTrue,
            _ => FilterResult.Unknown,
        };
    }

    // ── Comparison predicates ──

    private static FilterResult EvaluateComparison<TStats>(
        ComparisonPredicate cmp, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        // Try to extract (column, op, value). The value may be on either side.
        if (TryExtractColumnAndLiteral(cmp.Left, cmp.Right, cmp.Op, accessor,
                out IReadOnlyList<string>? column, out LiteralValue value, out var op, out var columnAccessor))
        {
            return EvaluateColumnComparison(column!, op, value, stats, columnAccessor);
        }

        // Two literals — evaluate directly, when this comparison is the one a row evaluator makes.
        if (cmp.Left is LiteralExpression la && cmp.Right is LiteralExpression lb)
        {
            if (!FoldsAsTheRowEvaluatorDoes(la.Value, lb.Value))
                return FilterResult.Unknown;

            return CompareLiterals(la.Value, cmp.Op, lb.Value)
                ? FilterResult.AlwaysTrue
                : FilterResult.AlwaysFalse;
        }

        // Anything else (function call, column op column, etc.) — can't decide.
        return FilterResult.Unknown;
    }

    private static FilterResult EvaluateColumnComparison<TStats>(
        IReadOnlyList<string> column,
        ComparisonOperator op,
        LiteralValue value,
        TStats stats,
        IStatisticsAccessor<TStats> accessor)
    {
        // Comparing against null? With Spark semantics, normal comparisons against
        // null produce null (treated as Unknown). Only NullSafeEqual handles null, and
        // `x <=> NULL` is `x IS NULL`: a question for the null count, which the bounds
        // cannot answer. Read through them, NULL sorts below every minimum, and a file
        // holding NULL rows beside its bounded values was skipped (#680 review).
        if (value.IsNull)
        {
            return op == ComparisonOperator.NullSafeEqual
                ? EvaluateIsNull(column, stats, accessor)
                : FilterResult.Unknown;
        }

        var min = accessor.GetMinValue(stats, column);
        var max = accessor.GetMaxValue(stats, column);
        long? nullCount = accessor.GetNullCount(stats, column);
        long? valueCount = accessor.GetValueCount(stats, column);

        // All-null column: every comparison is NULL, so no row matches -- except
        // NullSafeEqual against NULL, which every row matches.
        bool allNull = nullCount.HasValue && valueCount.HasValue && nullCount == valueCount;
        if (allNull)
        {
            return op == ComparisonOperator.NullSafeEqual && value.IsNull
                ? FilterResult.AlwaysTrue
                : FilterResult.AlwaysFalse;
        }

        if (min is null || max is null || IsInverted(min.Value, max.Value))
            return FilterResult.Unknown;

        bool minExact = accessor.IsMinExact(stats, column);
        bool maxExact = accessor.IsMaxExact(stats, column);

        var result = op switch
        {
            ComparisonOperator.Equal or ComparisonOperator.NullSafeEqual =>
                EvaluateEqual(min.Value, max.Value, value, minExact, maxExact, nullCount),
            ComparisonOperator.NotEqual =>
                EvaluateNotEqual(min.Value, max.Value, value, minExact, maxExact, nullCount),
            ComparisonOperator.LessThan =>
                EvaluateLessThan(min.Value, max.Value, value, nullCount),
            ComparisonOperator.LessThanOrEqual =>
                EvaluateLessThanOrEqual(min.Value, max.Value, value, nullCount),
            ComparisonOperator.GreaterThan =>
                EvaluateGreaterThan(min.Value, max.Value, value, nullCount),
            ComparisonOperator.GreaterThanOrEqual =>
                EvaluateGreaterThanOrEqual(min.Value, max.Value, value, nullCount),
            ComparisonOperator.StartsWith =>
                EvaluateStartsWith(min.Value, max.Value, value, minExact, maxExact),
            ComparisonOperator.NotStartsWith => FilterResult.Unknown,
            _ => FilterResult.Unknown,
        };

        // Everything above reasons about the rows the bounds describe. On a floating column the
        // bounds may not describe all of them, so a definite answer has to survive the row they miss.
        if (result != FilterResult.Unknown
            && MayContainNaN(min.Value, max.Value, stats, accessor, column)
            && NaNRowAnswer(op, value) != result)
        {
            return FilterResult.Unknown;
        }

        return result;
    }

    /// <summary>
    /// Whether a NaN may sit in this column outside what its bounds say.
    /// </summary>
    /// <remarks>
    /// The bounds of a floating column do not settle the question, because producers disagree
    /// about what they mean. Parquet's spec says NaN must not be written to min/max, and Vortex
    /// does the same, so <c>[1.0, NaN]</c> presents as <c>min = max = 1.0</c>. Spark's Delta
    /// writer records the NaN as the maximum (the JSON string <c>"NaN"</c>), while delta-rs,
    /// writing the same format, drops it and leaves the finite bound.
    /// <para>
    /// Only a separate count settles it, which is what <see cref="INanCountAccessor{TStats}"/>
    /// carries. Absent one, assume a NaN may be there.
    /// </para>
    /// </remarks>
    private static bool MayContainNaN<TStats>(
        LiteralValue min, LiteralValue max, TStats stats,
        IStatisticsAccessor<TStats> accessor, IReadOnlyList<string> column)
    {
        if (!min.IsFloatingPoint && !max.IsFloatingPoint)
            return false;

        return accessor is not INanCountAccessor<TStats> nanAccessor
            || nanAccessor.GetNanCount(stats, column) is not 0;
    }

    /// <summary>
    /// What the predicate answers for a row holding NaN, as a <see cref="FilterResult"/> so it can
    /// be compared against the answer the bounds gave.
    /// </summary>
    /// <remarks>
    /// NaN sits at the top of SQL's order, which makes this asymmetric rather than fatal to
    /// pruning. <c>col &gt; 5.0</c> is true of a NaN row, so an AlwaysFalse derived from a finite
    /// maximum is wrong and the row group must be kept; <c>col &lt; 5.0</c> is false of it, so the
    /// same AlwaysFalse survives. Equality survives too -- a NaN equals nothing but another NaN --
    /// which keeps <c>=</c> and <c>IN</c> pruning on float columns.
    /// <para>
    /// The order comes from <see cref="LiteralValue.CompareTo(LiteralValue, out bool)"/> rather
    /// than being restated here, so a NaN in the predicate and a NaN in the column follow one rule.
    /// </para>
    /// </remarks>
    private static FilterResult NaNRowAnswer(ComparisonOperator op, LiteralValue value)
    {
        int c = SafeCompare(s_nan, value);
        if (c == int.MinValue)
            return FilterResult.Unknown;

        return op switch
        {
            ComparisonOperator.Equal or ComparisonOperator.NullSafeEqual => Of(c == 0),
            ComparisonOperator.NotEqual => Of(c != 0),
            ComparisonOperator.LessThan => Of(c < 0),
            ComparisonOperator.LessThanOrEqual => Of(c <= 0),
            ComparisonOperator.GreaterThan => Of(c > 0),
            ComparisonOperator.GreaterThanOrEqual => Of(c >= 0),
            // STARTS WITH is a string operator; a float column never reaches it with an answer.
            _ => FilterResult.Unknown,
        };

        static FilterResult Of(bool answer) =>
            answer ? FilterResult.AlwaysTrue : FilterResult.AlwaysFalse;
    }

    /// <summary>
    /// The NaN a hidden row would hold. Kind <c>Double</c> for every float width: the comparison
    /// widens to double, and NaN's place in the order does not depend on how many bits it took.
    /// </summary>
    private static readonly LiteralValue s_nan = LiteralValue.Of(double.NaN);

    private static FilterResult EvaluateEqual(
        LiteralValue min, LiteralValue max, LiteralValue v,
        bool minExact, bool maxExact, long? nullCount)
    {
        // AlwaysFalse: v outside [min, max]. Truncated bounds are still safe
        // (stored_min ≤ actual_min, stored_max ≥ actual_max), so v < stored_min
        // implies v < actual_min.
        int cmpVMin = SafeCompare(v, min);
        int cmpVMax = SafeCompare(v, max);
        if (cmpVMin == int.MinValue || cmpVMax == int.MinValue)
            return FilterResult.Unknown;

        if (cmpVMin < 0 || cmpVMax > 0)
            return FilterResult.AlwaysFalse;

        // AlwaysTrue requires: every value equals v. That means min == max == v
        // AND no nulls AND bounds are exact.
        if (minExact && maxExact && cmpVMin == 0 && cmpVMax == 0
            && nullCount.HasValue && nullCount.Value == 0)
        {
            return FilterResult.AlwaysTrue;
        }

        return FilterResult.Unknown;
    }

    private static FilterResult EvaluateNotEqual(
        LiteralValue min, LiteralValue max, LiteralValue v,
        bool minExact, bool maxExact, long? nullCount)
    {
        // AlwaysFalse: every value equals v (min == max == v exact, no nulls).
        int cmpVMin = SafeCompare(v, min);
        int cmpVMax = SafeCompare(v, max);
        if (cmpVMin == int.MinValue || cmpVMax == int.MinValue)
            return FilterResult.Unknown;

        if (minExact && maxExact && cmpVMin == 0 && cmpVMax == 0
            && nullCount.HasValue && nullCount.Value == 0)
        {
            return FilterResult.AlwaysFalse;
        }

        // AlwaysTrue: no value equals v. v must be strictly outside [min, max]
        // AND no nulls (because v != null is null in SQL, treated as Unknown).
        if (nullCount.HasValue && nullCount.Value == 0
            && (cmpVMin < 0 || cmpVMax > 0))
        {
            return FilterResult.AlwaysTrue;
        }

        return FilterResult.Unknown;
    }

    private static FilterResult EvaluateLessThan(
        LiteralValue min, LiteralValue max, LiteralValue v, long? nullCount)
    {
        int cmpVMin = SafeCompare(v, min);
        int cmpVMax = SafeCompare(v, max);
        if (cmpVMin == int.MinValue || cmpVMax == int.MinValue)
            return FilterResult.Unknown;

        // AlwaysFalse: min >= v (no value can be < v).
        if (cmpVMin <= 0)
            return FilterResult.AlwaysFalse;

        // AlwaysTrue: max < v AND no nulls.
        if (cmpVMax > 0 && nullCount.HasValue && nullCount.Value == 0)
            return FilterResult.AlwaysTrue;

        return FilterResult.Unknown;
    }

    private static FilterResult EvaluateLessThanOrEqual(
        LiteralValue min, LiteralValue max, LiteralValue v, long? nullCount)
    {
        int cmpVMin = SafeCompare(v, min);
        int cmpVMax = SafeCompare(v, max);
        if (cmpVMin == int.MinValue || cmpVMax == int.MinValue)
            return FilterResult.Unknown;

        // AlwaysFalse: min > v.
        if (cmpVMin < 0)
            return FilterResult.AlwaysFalse;

        // AlwaysTrue: max <= v AND no nulls.
        if (cmpVMax >= 0 && nullCount.HasValue && nullCount.Value == 0)
            return FilterResult.AlwaysTrue;

        return FilterResult.Unknown;
    }

    private static FilterResult EvaluateGreaterThan(
        LiteralValue min, LiteralValue max, LiteralValue v, long? nullCount)
    {
        int cmpVMin = SafeCompare(v, min);
        int cmpVMax = SafeCompare(v, max);
        if (cmpVMin == int.MinValue || cmpVMax == int.MinValue)
            return FilterResult.Unknown;

        // AlwaysFalse: max <= v.
        if (cmpVMax >= 0)
            return FilterResult.AlwaysFalse;

        // AlwaysTrue: min > v AND no nulls.
        if (cmpVMin < 0 && nullCount.HasValue && nullCount.Value == 0)
            return FilterResult.AlwaysTrue;

        return FilterResult.Unknown;
    }

    private static FilterResult EvaluateGreaterThanOrEqual(
        LiteralValue min, LiteralValue max, LiteralValue v, long? nullCount)
    {
        int cmpVMin = SafeCompare(v, min);
        int cmpVMax = SafeCompare(v, max);
        if (cmpVMin == int.MinValue || cmpVMax == int.MinValue)
            return FilterResult.Unknown;

        // AlwaysFalse: max < v.
        if (cmpVMax > 0)
            return FilterResult.AlwaysFalse;

        // AlwaysTrue: min >= v AND no nulls.
        if (cmpVMin <= 0 && nullCount.HasValue && nullCount.Value == 0)
            return FilterResult.AlwaysTrue;

        return FilterResult.Unknown;
    }

    private static FilterResult EvaluateStartsWith(
        LiteralValue min, LiteralValue max, LiteralValue prefix,
        bool minExact, bool maxExact)
    {
        // Only meaningful for strings. Iceberg Java's rule (InclusiveEvalVisitor.startsWith): cut each
        // bound to the prefix's length; a cut lower bound above the prefix, or a cut upper bound below
        // it, leaves no value that starts with the prefix. It needs no "prefix + 1", and it holds for
        // inexact bounds as well (#1048): a truncated minimum is still at most every value, and a
        // truncated maximum, rounded up, still at least every value. Cutting is monotone, so a value
        // with the prefix would cut to the prefix itself, between the two cut bounds.
        if (prefix.Type != LiteralValue.Kind.String
            || min.Type != LiteralValue.Kind.String
            || max.Type != LiteralValue.Kind.String)
        {
            return FilterResult.Unknown;
        }

        string p = prefix.AsString;
        string mn = min.AsString;
        string mx = max.AsString;

        // The cuts are not built. Ordered over code points to match the UTF-8 byte order the bounds
        // were written in (see StringOrdering), which compares char by char:
        // - the cut upper bound sorts below the prefix exactly when the upper bound itself does
        //   (one that starts with the prefix cuts to it; one that differs earlier keeps the
        //   difference; a shorter one is a proper prefix of the prefix);
        // - the cut lower bound sorts above the prefix exactly when the lower bound does and does
        //   not start with it.
        // Not cutting also never splits a surrogate pair.
        if (StringOrdering.Compare(mx, p) < 0)
            return FilterResult.AlwaysFalse;

        if (StringOrdering.Compare(mn, p) > 0 && !mn.StartsWith(p, StringComparison.Ordinal))
            return FilterResult.AlwaysFalse;

        // AlwaysTrue: every value starts with the prefix. Requires both bounds
        // exact and both starting with the prefix.
        if (minExact && maxExact
            && mn.StartsWith(p, StringComparison.Ordinal)
            && mx.StartsWith(p, StringComparison.Ordinal))
        {
            return FilterResult.AlwaysTrue;
        }

        return FilterResult.Unknown;
    }

    // ── Unary predicates ──

    private static FilterResult EvaluateUnary<TStats>(
        UnaryPredicate unary, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        if (!TryResolveColumn(unary.Operand, accessor, out IReadOnlyList<string>? column, out accessor))
            return FilterResult.Unknown;

        switch (unary.Op)
        {
            case UnaryOperator.IsNull:
                return EvaluateIsNull(column!, stats, accessor);
            case UnaryOperator.IsNotNull:
            {
                long? nullCount = accessor.GetNullCount(stats, column!);
                long? valueCount = accessor.GetValueCount(stats, column!);
                if (nullCount.HasValue && nullCount.Value == 0)
                    return FilterResult.AlwaysTrue;
                if (nullCount.HasValue && valueCount.HasValue
                    && nullCount.Value == valueCount.Value)
                    return FilterResult.AlwaysFalse;
                return FilterResult.Unknown;
            }
            case UnaryOperator.IsNaN:
            case UnaryOperator.IsNotNaN:
                return EvaluateNaN(unary.Op, column!, stats, accessor);
            default:
                return FilterResult.Unknown;
        }
    }

    private static FilterResult EvaluateIsNull<TStats>(
        IReadOnlyList<string> column, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        long? nullCount = accessor.GetNullCount(stats, column);
        long? valueCount = accessor.GetValueCount(stats, column);
        if (nullCount.HasValue && nullCount.Value == 0)
            return FilterResult.AlwaysFalse;
        if (nullCount.HasValue && valueCount.HasValue
            && nullCount.Value == valueCount.Value)
            return FilterResult.AlwaysTrue;
        return FilterResult.Unknown;
    }

    /// <summary>
    /// Resolves IsNaN / IsNotNaN using a NaN count when the accessor exposes one
    /// (<see cref="INanCountAccessor{TStats}"/>). NaN values are non-null, so a
    /// definitive AlwaysTrue/AlwaysFalse also requires the absence of nulls.
    /// </summary>
    private static FilterResult EvaluateNaN<TStats>(
        UnaryOperator op, IReadOnlyList<string> column, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        if (accessor is not INanCountAccessor<TStats> nanAccessor)
            return FilterResult.Unknown;

        long? nanCount = nanAccessor.GetNanCount(stats, column);
        if (!nanCount.HasValue)
            return FilterResult.Unknown; // unknown ⇒ NaNs may be present

        long? nullCount = accessor.GetNullCount(stats, column);
        long? valueCount = accessor.GetValueCount(stats, column);

        bool noNaN = nanCount.Value == 0;
        bool noNull = nullCount is 0;
        // Every non-null value is NaN (only decidable when both counts are known).
        bool allNaN = nullCount.HasValue && valueCount.HasValue && nanCount.Value > 0
            && nanCount.Value == valueCount.Value - nullCount.Value;

        if (op == UnaryOperator.IsNaN)
        {
            if (noNaN) return FilterResult.AlwaysFalse;
            if (allNaN && noNull) return FilterResult.AlwaysTrue;
            return FilterResult.Unknown;
        }
        else // IsNotNaN
        {
            if (noNaN && noNull) return FilterResult.AlwaysTrue;
            if (allNaN && noNull) return FilterResult.AlwaysFalse;
            return FilterResult.Unknown;
        }
    }

    // ── Set predicates ──

    private static FilterResult EvaluateSet<TStats>(
        SetPredicate set, TStats stats, IStatisticsAccessor<TStats> accessor)
    {
        if (!TryResolveColumn(set.Operand, accessor, out IReadOnlyList<string>? column, out accessor))
            return FilterResult.Unknown;

        if (set.Values.Count == 0)
        {
            return set.Op == SetOperator.In
                ? FilterResult.AlwaysFalse
                : FilterResult.AlwaysTrue;
        }

        // A list holding anything but literals says nothing about a file: `x IN (a, b)` is a
        // claim about two other columns, whose values statistics do not pair up with x's.
        if (!set.TryGetLiteralValues(out var values))
            return FilterResult.Unknown;

        var min = accessor.GetMinValue(stats, column!);
        var max = accessor.GetMaxValue(stats, column!);
        if (min is null || max is null || IsInverted(min.Value, max.Value))
            return FilterResult.Unknown;

        // A hidden NaN matches nothing but a NaN, so an IN list of ordinary numbers still prunes a
        // float column -- unlike `>`, which a NaN row satisfies. Only a NaN in the list can be
        // matched by the row the bounds do not describe.
        bool mayBeNaN = MayContainNaN(min.Value, max.Value, stats, accessor, column!);

        // For IN: AlwaysFalse if every value in the set is outside [min, max].
        // For NOT IN: complement.
        bool allOutside = true;
        foreach (var v in values)
        {
            // A set member is widened by its type, not its digits. Spark resolves one type over
            // all the members before the comparison rule runs, so `d IN (1)` goes through bigint
            // -- decimal(20,0) -- where `d = 1` goes through decimal(1,0). Twenty integral digits
            // against a high-scale column can force a scale clamp that one digit does not.
            int cmpVMin = SafeCompare(v, min.Value, setMembership: true);
            int cmpVMax = SafeCompare(v, max.Value, setMembership: true);
            if (cmpVMin == int.MinValue || cmpVMax == int.MinValue)
                return FilterResult.Unknown;

            if (cmpVMin >= 0 && cmpVMax <= 0)
            {
                allOutside = false;
                break;
            }

            if (mayBeNaN && SafeCompare(s_nan, v) is 0 or int.MinValue)
            {
                allOutside = false;
                break;
            }
        }

        if (allOutside)
        {
            return set.Op == SetOperator.In
                ? FilterResult.AlwaysFalse
                : FilterResult.Unknown; // NOT IN being true requires no nulls
        }

        return FilterResult.Unknown;
    }

    // ── Helpers ──

    /// <summary>
    /// Returns true if the comparison can be reduced to (column, op, value),
    /// flipping the operator if the value is on the left.
    /// </summary>
    private static bool TryExtractColumnAndLiteral<TStats>(
        Expression left, Expression right, ComparisonOperator op, IStatisticsAccessor<TStats> accessor,
        out IReadOnlyList<string>? column, out LiteralValue value, out ComparisonOperator effectiveOp,
        out IStatisticsAccessor<TStats> columnAccessor)
    {
        if (right is LiteralExpression rl && TryResolveColumn(left, accessor, out column, out columnAccessor))
        {
            value = rl.Value;
            effectiveOp = op;
            return true;
        }

        // A prefix test has no mirror image: 'ab' STARTS WITH name asks whether name is a prefix of 'ab', which
        // the bounds of name do not answer. Read as name STARTS WITH 'ab', a file holding 'a' was pruned.
        if (left is LiteralExpression ll
            && op is not (ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith)
            && TryResolveColumn(right, accessor, out column, out columnAccessor))
        {
            value = ll.Value;
            effectiveOp = FlipOperator(op);
            return true;
        }

        column = null;
        value = LiteralValue.Null;
        effectiveOp = op;
        columnAccessor = accessor;
        return false;
    }

    /// <summary>
    /// The column an operand's statistics are read under, and the accessor to read them with: the operand's
    /// own for a reference, and for a variant extraction (<see cref="VariantGetCall"/>) the one the accessor
    /// gives for that path, when it implements <see cref="IVariantStatisticsAccessor{TStats}"/> and has one.
    /// </summary>
    private static bool TryResolveColumn<TStats>(
        Expression expr, IStatisticsAccessor<TStats> accessor,
        out IReadOnlyList<string>? column, out IStatisticsAccessor<TStats> columnAccessor)
    {
        columnAccessor = accessor;
        if (TryGetColumnName(expr, out column))
            return true;

        if (accessor is IVariantStatisticsAccessor<TStats> variants
            && VariantGetCall.TryMatch(expr, out var call)
            && variants.ForVariantGet(call) is { } pathAccessor)
        {
            column = call.Column.NameParts;
            columnAccessor = pathAccessor;
            return true;
        }

        column = null;
        return false;
    }

    /// <summary>
    /// The path a reference names, as the row evaluator resolves it: an unbound reference's
    /// <see cref="UnboundReference.NameParts"/>, never its dotted <see cref="UnboundReference.Name"/>, which cannot tell
    /// field <c>x</c> of struct <c>s</c> from a top-level column named <c>s.x</c> (#771). A bound reference names
    /// one top-level column.
    /// </summary>
    private static bool TryGetColumnName(Expression expr, out IReadOnlyList<string>? name)
    {
        switch (expr)
        {
            case UnboundReference u:
                name = u.NameParts;
                return true;
            case BoundReference b:
                name = [b.Name];
                return true;
            default:
                name = null;
                return false;
        }
    }

    private static ComparisonOperator FlipOperator(ComparisonOperator op) => op switch
    {
        ComparisonOperator.LessThan => ComparisonOperator.GreaterThan,
        ComparisonOperator.LessThanOrEqual => ComparisonOperator.GreaterThanOrEqual,
        ComparisonOperator.GreaterThan => ComparisonOperator.LessThan,
        ComparisonOperator.GreaterThanOrEqual => ComparisonOperator.LessThanOrEqual,
        // Symmetric ops are unchanged.
        _ => op,
    };

    /// <summary>
    /// Returns the comparison result, or <c>int.MinValue</c> when the answer may not be trusted
    /// to skip data — sentinel for "treat as Unknown." For comparing a value against a column's
    /// statistics; constant folding uses <see cref="ConstantCompare"/> instead.
    /// </summary>
    /// <remarks>
    /// A pair that cannot be compared at all throws, which is caught. One that compares lossily
    /// does not — it returns a confident answer about the rounded values, which can be the
    /// opposite of the answer about the real ones, and acting on it skips row groups that contain
    /// matching rows. For example, a row group holding exactly 9007199254740993 (2^53+1) against
    /// <c>&gt; 9007199254740992.0</c> would compare AlwaysFalse in a double that cannot hold the
    /// odd value.
    /// </remarks>
    private static int SafeCompare(LiteralValue value, LiteralValue bound, bool setMembership = false)
    {
        // A third way an answer cannot be trusted: the comparison here is exact and Spark's is
        // not. Two exact numerics meet in their least common type and are compared there, so once
        // that type gives up scale Spark answers about the rounded values, and the exact answer can
        // be its opposite. See SparkDecimalRounding for why this needs neither the unification
        // itself nor the column's declared width.
        if (SparkDecimalRounding.Rounds(value, bound, setMembership))
            return int.MinValue;

        try
        {
            var result = value.CompareTo(bound, out bool exact);
            return exact ? result : int.MinValue;
        }
        catch (InvalidOperationException)
        {
            return int.MinValue;
        }
    }

    /// <summary>
    /// Whether a unit's minimum lies above its maximum, so that the pair describes no value at all.
    /// </summary>
    /// <remarks>
    /// Taken at face value, such a pair makes every range test answer AlwaysFalse, and the unit is
    /// skipped whatever it holds. Correct statistics are never inverted, but statistics ordered in
    /// the wrong type are, and in exactly the case where they are wrong. EngineeredWood before
    /// #398 (every release to 0.3.0) ordered FIXED_LEN_BYTE_ARRAY decimals as unsigned bytes and
    /// unsigned integers as signed. Both orders agree with the true one on either side of a single
    /// break (zero for the decimals, 2^31 or 2^63 for the integers) and put everything above the
    /// break first. A chunk with values on both sides therefore recorded a minimum from above the
    /// break and a maximum from below it, which is inverted. That is the one shape of those files
    /// whose bounds are wrong, and every query against such a chunk skipped it.
    /// <para>
    /// Only an exact comparison declares a pair inverted. A pair that cannot be compared, or only
    /// lossily, is left to the checks that follow, as before. Refusing a pair costs only pruning, so
    /// a false positive (bounds in an order this comparison does not share) is safe.
    /// </para>
    /// </remarks>
    private static bool IsInverted(LiteralValue min, LiteralValue max)
    {
        try
        {
            return min.CompareTo(max, out bool exact) > 0 && exact;
        }
        catch (InvalidOperationException)
        {
            return false;
        }
    }

    /// <summary>
    /// Compares two constants, or <c>int.MinValue</c> when they cannot be compared at all.
    /// </summary>
    /// <remarks>
    /// Deliberately not <see cref="SafeCompare"/>. This folds a constant expression, where no row
    /// group is skipped on the strength of a range, so the answer must be whatever the row-level
    /// evaluator produces for the same two constants -- lossy widening included, since that is the
    /// dialect's semantics. Refusing a lossy answer here would not be conservative: the fold goes
    /// straight to AlwaysTrue or AlwaysFalse either way.
    /// </remarks>
    private static int ConstantCompare(LiteralValue a, LiteralValue b)
    {
        try
        {
            return a.CompareTo(b);
        }
        catch (InvalidOperationException)
        {
            return int.MinValue;
        }
    }

    /// <summary>
    /// Whether two literals compare here exactly as a row evaluator compares them, so the answer may be
    /// folded into a prune.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A NULL folds: every comparison with one is NULL, or false under <c>&lt;=&gt;</c>, whatever the other
    /// type. Two values of one kind fold, except decimals, whose common type can give up scale and round
    /// (<c>1.005 = 1</c> compares at the rounded value in Spark).
    /// </para>
    /// <para>
    /// So do two integers, compared exactly by both, and an integer against a double, which Spark compares
    /// as doubles in either dialect as <see cref="LiteralValue.CompareTo(LiteralValue)"/> does. (Not a float:
    /// the legacy dialect compares an integer against one as a float.)
    /// </para>
    /// <para>
    /// No other pair of kinds does. A Spark-configured evaluator casts across them -- <c>'5' = 5</c> is
    /// TRUE -- or refuses, or raises on the value, while this compares the kinds as they stand and answers
    /// false for a pair it cannot order. Folding that false skips every file of a DELETE that matches every
    /// row (#589).
    /// </para>
    /// </remarks>
    private static bool FoldsAsTheRowEvaluatorDoes(LiteralValue a, LiteralValue b)
    {
        if (a.IsNull || b.IsNull)
            return true;

        // Not a Guid, a TimeOnly or a nanosecond timestamp either: a Spark-configured evaluator cannot type
        // one and throws, which a fold would replace with an answer.
        if (a.Type == b.Type)
            return a.Type is not (LiteralValue.Kind.Decimal or LiteralValue.Kind.HighPrecisionDecimal
                or LiteralValue.Kind.Guid or LiteralValue.Kind.TimeOnly or LiteralValue.Kind.TimestampNanos);

        bool aIntegral = IsIntegral(a.Type), bIntegral = IsIntegral(b.Type);
        return (aIntegral && bIntegral)
            || (aIntegral && b.Type == LiteralValue.Kind.Double)
            || (bIntegral && a.Type == LiteralValue.Kind.Double);

        static bool IsIntegral(LiteralValue.Kind kind) => kind is
            LiteralValue.Kind.Int32 or LiteralValue.Kind.Int64 or LiteralValue.Kind.UInt32 or LiteralValue.Kind.UInt64;
    }

    private static bool CompareLiterals(LiteralValue a, ComparisonOperator op, LiteralValue b)
    {
        // Spark's <=>, which is SQL equality plus NULL <=> NULL. It uses the comparison, not
        // Equals: equality is representation-based and would answer false for 1 <=> 1.0d,
        // diverging from the row evaluator, which reaches CompareTo through ValueEqual.
        //
        // No null branch of its own -- CompareTo orders null before every value and gives two
        // nulls 0, so <=>'s contract falls out of == 0, and ConstantCompare's int.MinValue turns
        // an incomparable pair into false rather than an exception.
        if (op == ComparisonOperator.NullSafeEqual)
            return ConstantCompare(a, b) == 0;

        if (a.IsNull || b.IsNull)
            return false; // SQL: comparison with NULL is NULL, treat as false

        int c = ConstantCompare(a, b);
        if (c == int.MinValue) return false;

        return op switch
        {
            ComparisonOperator.Equal => c == 0,
            ComparisonOperator.NotEqual => c != 0,
            ComparisonOperator.LessThan => c < 0,
            ComparisonOperator.LessThanOrEqual => c <= 0,
            ComparisonOperator.GreaterThan => c > 0,
            ComparisonOperator.GreaterThanOrEqual => c >= 0,
            ComparisonOperator.StartsWith =>
                a.Type == LiteralValue.Kind.String && b.Type == LiteralValue.Kind.String
                && a.AsString.StartsWith(b.AsString, StringComparison.Ordinal),
            ComparisonOperator.NotStartsWith =>
                a.Type == LiteralValue.Kind.String && b.Type == LiteralValue.Kind.String
                && !a.AsString.StartsWith(b.AsString, StringComparison.Ordinal),
            _ => false,
        };
    }
}
