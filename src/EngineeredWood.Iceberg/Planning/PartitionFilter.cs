// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;
using Shared = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Planning;

/// <summary>
/// A scan's filter projected onto the table's partition specs: it prunes manifests by their partition
/// summaries (Iceberg Java's <c>ManifestEvaluator</c>), prunes data files by their partition tuples (Java's
/// <c>Evaluator</c> over the inclusive projection), and gives each partition its residual (Java's
/// <c>ResidualEvaluator</c>).
/// </summary>
/// <remarks>
/// <para>Partition values and summary bounds become <see cref="LiteralValue"/>s of the partition field's
/// type and are compared with the projected literals; a projected literal is never encoded, since a
/// truncated decimal can be one digit wider than its precision.</para>
/// <para>Comparisons follow the row evaluator's order, in which NaN sorts above every number: a partition
/// or manifest that may hold NaN is kept for <c>x &gt; 5</c>, which Java's evaluators prune. A comparison
/// that cannot be made exactly (two kinds that do not meet, a lossy widening) proves nothing.</para>
/// </remarks>
internal sealed class PartitionFilter
{
    private readonly Schema _schema;
    private readonly Predicate _bound;
    private readonly Predicate _unbound;
    private readonly Predicate _rewrittenBound;
    private readonly Predicate _rewrittenUnbound;
    private readonly Func<int, PartitionSpec?> _specs;
    private readonly Dictionary<int, SpecFilter?> _bySpec = new();

    /// <param name="schema">The scan's schema.</param>
    /// <param name="unbound">The filter as the caller wrote it (column paths).</param>
    /// <param name="bound">The same filter bound by field id to <paramref name="schema"/>.</param>
    /// <param name="bind">Binds a filter as <paramref name="bound"/> was bound.</param>
    /// <param name="specs">The table's partition specs, by id.</param>
    public PartitionFilter(
        Schema schema, Predicate unbound, Predicate bound, Func<Predicate, Predicate> bind, Func<int, PartitionSpec?> specs)
    {
        _schema = schema;
        _unbound = unbound;
        _bound = bound;
        _specs = specs;
        // A residual is simplified with NOTs pushed to the leaves: a leaf no row of the partition matches is
        // false, which a NOT above it would turn into true even for the rows where the leaf is null. The binder
        // keeps the tree's shape, so the bound tree mirrors the unbound one node for node.
        _rewrittenUnbound = PartitionProjection.RewriteNot(unbound);
        _rewrittenBound = bind(_rewrittenUnbound);
    }

    /// <summary>
    /// False when no data file the manifest lists can hold a matching row, from its partition summaries.
    /// </summary>
    public bool MayMatch(ManifestListEntry manifest) =>
        Spec(manifest.PartitionSpecId) is not { } spec || spec.MayMatch(manifest.Partitions);

    /// <summary>False when no row of a file in the partition can match.</summary>
    public bool MayMatch(TrackedFile file) =>
        Spec(file.SpecId) is not { } spec || spec.MayMatch(file.File.Partition);

    /// <summary>
    /// The filter the rows of a file in this file's partition must still be checked against, in the unbound
    /// form the caller wrote it: each leaf the partition proves becomes <c>true</c> or <c>false</c>.
    /// </summary>
    public Predicate Residual(TrackedFile file) =>
        Spec(file.SpecId) is { } spec ? spec.Residual(file.File.Partition) : _unbound;

    private SpecFilter? Spec(int specId)
    {
        if (!_bySpec.TryGetValue(specId, out var filter))
        {
            // A spec the metadata lacks says nothing: the delete index refuses what it cannot match.
            filter = _specs(specId) is { } spec ? SpecFilter.Create(this, spec) : null;
            _bySpec[specId] = filter;
        }
        return filter;
    }

    /// <summary>The filter projected onto one spec.</summary>
    private sealed class SpecFilter
    {
        private readonly PartitionFilter _owner;
        private readonly PartitionSpec _spec;
        private readonly Predicate _inclusive;
        private readonly Dictionary<int, IcebergType> _types;
        private readonly Node _residual;
        private readonly Dictionary<PartitionData, Predicate> _residuals = new();

        private SpecFilter(PartitionFilter owner, PartitionSpec spec, Predicate inclusive, Dictionary<int, IcebergType> types)
        {
            _owner = owner;
            _spec = spec;
            _inclusive = inclusive;
            _types = types;
            _residual = Build(owner._rewrittenUnbound, owner._rewrittenBound);
        }

        /// <summary>The spec's filter, or null when no field of the spec can say anything about it.</summary>
        public static SpecFilter? Create(PartitionFilter owner, PartitionSpec spec)
        {
            // The result type of each field a projection can name: one transform of one source column the scan's
            // schema has. Every other field projects to nothing.
            var types = new Dictionary<int, IcebergType>();
            foreach (var field in spec.Fields)
            {
                if (field.SourceIds is { Count: > 1 } || field.Transform is UnknownTransform or VoidTransform)
                    continue;
                if (PartitionTypes.FindField(owner._schema.Fields, field.SourceId)?.Type is not PrimitiveType source
                    || !field.Transform.CanTransform(source))
                    continue;
                types[field.FieldId] = PartitionTypes.ResultType(field.Transform, source);
            }
            if (types.Count == 0)
                return null;
            return new SpecFilter(owner, spec, PartitionProjection.Inclusive(owner._bound, spec, owner._schema), types);
        }

        public bool MayMatch(IReadOnlyList<PartitionFieldSummary>? summaries)
        {
            // A manifest list without summaries (or with a different number of them) says nothing.
            if (_inclusive is TruePredicate || summaries is null || summaries.Count != _spec.Fields.Count)
                return true;
            var fields = new Dictionary<int, FieldSummary>(_types.Count);
            for (int i = 0; i < _spec.Fields.Count; i++)
            {
                if (_types.TryGetValue(_spec.Fields[i].FieldId, out var type))
                    fields[_spec.Fields[i].FieldId] = new FieldSummary(type, summaries[i]);
            }
            return Evaluate(_inclusive, leaf => SummaryLeaf(leaf, fields)) != FilterResult.AlwaysFalse;
        }

        public bool MayMatch(PartitionData? partition)
        {
            if (_inclusive is TruePredicate)
                return true;
            var values = Values(partition);
            return Evaluate(_inclusive, leaf => TupleLeaf(leaf, values)) != FilterResult.AlwaysFalse;
        }

        public Predicate Residual(PartitionData? partition)
        {
            var key = partition ?? PartitionData.Empty;
            if (_residuals.TryGetValue(key, out var residual))
                return residual;
            var values = Values(partition);
            bool changed = false;
            residual = Simplify(_residual, values, ref changed);
            // A filter the partition proves nothing about is handed back as the caller wrote it.
            if (!changed)
                residual = _owner._unbound;
            _residuals[key] = residual;
            return residual;
        }

        /// <summary>The partition's values the projections can name, by partition field id.</summary>
        private Dictionary<int, LiteralValue?> Values(PartitionData? partition)
        {
            var values = new Dictionary<int, LiteralValue?>(_types.Count);
            foreach (var (fieldId, type) in _types)
            {
                // A value that is missing or has no literal of the field's type is unknown, and proves nothing.
                values[fieldId] = partition is not null && partition.TryGetValue(fieldId, out var raw)
                    ? ToLiteral(type, raw)
                    : null;
            }
            return values;
        }

        private static LiteralValue? ToLiteral(IcebergType type, object? raw)
        {
            if (raw is null)
                return LiteralValue.Null;
            // A tuple written before its source column was promoted holds the narrower value.
            raw = (type, raw) switch
            {
                (LongType, int i) => (long)i,
                (DoubleType, float f) => (double)f,
                _ => raw,
            };
            try
            {
                return ManifestValues.ToLiteral(type, raw);
            }
            catch (Exception e) when (e is ArgumentException or NotSupportedException or FormatException)
            {
                return null;
            }
        }

        // ── Residuals ──

        private abstract record Node;

        private sealed record AndNode(IReadOnlyList<Node> Children) : Node;

        private sealed record OrNode(IReadOnlyList<Node> Children) : Node;

        /// <summary>A leaf, with its projections onto the spec.</summary>
        private sealed record LeafNode(Predicate Unbound, Predicate Strict, Predicate Inclusive) : Node;

        /// <summary>Kept as written: a constant, or what the partition cannot simplify (a NOT left in place).</summary>
        private sealed record KeptNode(Predicate Unbound) : Node;

        private Node Build(Predicate unbound, Predicate bound)
        {
            switch (unbound, bound)
            {
                case (AndPredicate ua, AndPredicate ba) when ua.Children.Count == ba.Children.Count:
                    return new AndNode(ua.Children.Select((c, i) => Build(c, ba.Children[i])).ToList());
                case (OrPredicate uo, OrPredicate bo) when uo.Children.Count == bo.Children.Count:
                    return new OrNode(uo.Children.Select((c, i) => Build(c, bo.Children[i])).ToList());
                case (AndPredicate or OrPredicate or NotPredicate or TruePredicate or FalsePredicate, _):
                    return new KeptNode(unbound);
                default:
                    var schema = _owner._schema;
                    return new LeafNode(
                        unbound,
                        PartitionProjection.Strict(bound, _spec, schema),
                        PartitionProjection.Inclusive(bound, _spec, schema));
            }
        }

        private Predicate Simplify(Node node, Dictionary<int, LiteralValue?> values, ref bool changed)
        {
            switch (node)
            {
                case AndNode a:
                {
                    var children = new Predicate[a.Children.Count];
                    for (int i = 0; i < children.Length; i++)
                        children[i] = Simplify(a.Children[i], values, ref changed);
                    return Shared.And(children);
                }
                case OrNode o:
                {
                    var children = new Predicate[o.Children.Count];
                    for (int i = 0; i < children.Length; i++)
                        children[i] = Simplify(o.Children[i], values, ref changed);
                    return Shared.Or(children);
                }
                case LeafNode leaf:
                    // Every row of the partition matches the leaf, or none does (it is false or null for each).
                    if (Evaluate(leaf.Strict, l => TupleLeaf(l, values)) == FilterResult.AlwaysTrue)
                    {
                        changed = true;
                        return Shared.True;
                    }
                    if (Evaluate(leaf.Inclusive, l => TupleLeaf(l, values)) == FilterResult.AlwaysFalse)
                    {
                        changed = true;
                        return Shared.False;
                    }
                    return leaf.Unbound;
                default:
                    return ((KeptNode)node).Unbound;
            }
        }
    }

    // ── Evaluation of a projected filter ──
    //
    // A projection is NOT-free (NOTs are pushed down before projecting, and what cannot be pushed projects to a
    // constant), so its truth can be tracked as AlwaysTrue (true for every row), AlwaysFalse (false or null for
    // every row: not selected) and Unknown. AND and OR are monotone in that order.

    private static FilterResult Evaluate(Predicate p, Func<Predicate, FilterResult> leaf)
    {
        switch (p)
        {
            case TruePredicate:
                return FilterResult.AlwaysTrue;
            case FalsePredicate:
                return FilterResult.AlwaysFalse;
            case AndPredicate a:
            {
                var result = FilterResult.AlwaysTrue;
                foreach (var c in a.Children)
                {
                    var r = Evaluate(c, leaf);
                    if (r == FilterResult.AlwaysFalse)
                        return r;
                    if (r == FilterResult.Unknown)
                        result = r;
                }
                return result;
            }
            case OrPredicate o:
            {
                var result = FilterResult.AlwaysFalse;
                foreach (var c in o.Children)
                {
                    var r = Evaluate(c, leaf);
                    if (r == FilterResult.AlwaysTrue)
                        return r;
                    if (r == FilterResult.Unknown)
                        result = r;
                }
                return result;
            }
            case NotPredicate:
                return FilterResult.Unknown;
            default:
                return leaf(p);
        }
    }

    private static FilterResult Of(bool selected) => selected ? FilterResult.AlwaysTrue : FilterResult.AlwaysFalse;

    /// <summary>The partition field a projected leaf names.</summary>
    private static bool TryParse(Predicate p, out int fieldId)
    {
        fieldId = p switch
        {
            UnaryPredicate { Operand: BoundReference r } => r.FieldId,
            ComparisonPredicate { Left: BoundReference r, Right: LiteralExpression } => r.FieldId,
            SetPredicate { Operand: BoundReference r } => r.FieldId,
            _ => -1,
        };
        return fieldId >= 0;
    }

    /// <summary>
    /// <paramref name="a"/> compared with <paramref name="b"/>, or null when the two cannot be compared exactly.
    /// </summary>
    private static int? Compare(LiteralValue a, LiteralValue b)
    {
        try
        {
            int c = a.CompareTo(b, out bool exact);
            return exact ? c : null;
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    private static bool IsNaN(LiteralValue v) => v.Type switch
    {
        LiteralValue.Kind.Float => float.IsNaN(v.AsFloat),
        LiteralValue.Kind.Double => double.IsNaN(v.AsDouble),
        _ => false,
    };

    // ── One partition tuple (Java's Evaluator) ──

    private static FilterResult TupleLeaf(Predicate p, Dictionary<int, LiteralValue?> values)
    {
        if (!TryParse(p, out int fieldId) || !values.TryGetValue(fieldId, out var known) || known is not { } v)
            return FilterResult.Unknown;

        switch (p)
        {
            case UnaryPredicate u:
                return u.Op switch
                {
                    UnaryOperator.IsNull => Of(v.IsNull),
                    UnaryOperator.IsNotNull => Of(!v.IsNull),
                    UnaryOperator.IsNaN => Of(!v.IsNull && IsNaN(v)),
                    // null IS NOT NAN is null, as the row evaluator answers it
                    _ => Of(!v.IsNull && !IsNaN(v)),
                };

            case ComparisonPredicate { Right: LiteralExpression { Value: var literal } } c:
            {
                if (v.IsNull || literal.IsNull)
                    return FilterResult.AlwaysFalse;
                if (c.Op is ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith)
                {
                    if (v.Type != LiteralValue.Kind.String || literal.Type != LiteralValue.Kind.String)
                        return FilterResult.Unknown;
                    bool starts = v.AsString.StartsWith(literal.AsString, StringComparison.Ordinal);
                    return Of(c.Op == ComparisonOperator.StartsWith ? starts : !starts);
                }
                if (Compare(v, literal) is not { } cmp)
                    return FilterResult.Unknown;
                // UUIDs have no order the engines agree on (Java compares signed halves), and Guid's own is not the
                // row evaluator's, so only equality is decided for one.
                if (v.Type == LiteralValue.Kind.Guid
                    && c.Op is not (ComparisonOperator.Equal or ComparisonOperator.NullSafeEqual or ComparisonOperator.NotEqual))
                    return FilterResult.Unknown;
                return c.Op switch
                {
                    ComparisonOperator.Equal or ComparisonOperator.NullSafeEqual => Of(cmp == 0),
                    ComparisonOperator.NotEqual => Of(cmp != 0),
                    ComparisonOperator.LessThan => Of(cmp < 0),
                    ComparisonOperator.LessThanOrEqual => Of(cmp <= 0),
                    ComparisonOperator.GreaterThan => Of(cmp > 0),
                    ComparisonOperator.GreaterThanOrEqual => Of(cmp >= 0),
                    _ => FilterResult.Unknown,
                };
            }

            case SetPredicate s:
            {
                if (!s.TryGetLiteralValues(out var literals))
                    return FilterResult.Unknown;
                if (v.IsNull)
                    return FilterResult.AlwaysFalse;
                bool uncertain = false, hasNull = false;
                foreach (var literal in literals)
                {
                    if (literal.IsNull)
                    {
                        hasNull = true;
                        continue;
                    }
                    switch (Compare(v, literal))
                    {
                        case 0:
                            return Of(s.Op == SetOperator.In);
                        case null:
                            uncertain = true;
                            break;
                    }
                }
                if (uncertain)
                    return FilterResult.Unknown;
                // No member equals the value: IN is false, NOT IN true unless a member is null.
                return Of(s.Op == SetOperator.NotIn && !hasNull);
            }
        }

        return FilterResult.Unknown;
    }

    // ── A manifest's partition summaries (Java's ManifestEvaluator) ──

    /// <summary>One field's summary, its bounds decoded for the field's type.</summary>
    private readonly struct FieldSummary
    {
        public FieldSummary(IcebergType type, PartitionFieldSummary summary)
        {
            Summary = summary;
            MayHoldNaN = type is FloatType or DoubleType && summary.ContainsNan != false;
            // Java orders UUIDs by their signed halves when it writes a summary, which is not the order compared
            // here, so a UUID summary bounds nothing. A bound this library cannot decode bounds nothing either.
            NoBounds = summary.LowerBound is null && summary.UpperBound is null;
            if (summary.LowerBound is not null && summary.UpperBound is not null && type is PrimitiveType and not UuidType
                && SingleValueBinary.TryDecodeBound(type, summary.LowerBound, out var lower)
                && SingleValueBinary.TryDecodeBound(type, summary.UpperBound, out var upper))
            {
                Lower = lower;
                Upper = upper;
            }
        }

        public PartitionFieldSummary Summary { get; }

        /// <summary>Whether a value may be NaN, which no bound describes.</summary>
        public bool MayHoldNaN { get; }

        /// <summary>
        /// Whether the summary has neither bound: the field's values are then all null or NaN, as Java reads a
        /// summary. A summary with one bound (which no writer should produce) is unknown, not this.
        /// </summary>
        public bool NoBounds { get; }

        /// <summary>
        /// The decoded bounds, or null when either is missing or cannot be used. Null proves nothing unless
        /// <see cref="NoBounds"/> holds.
        /// </summary>
        public LiteralValue? Lower { get; }

        public LiteralValue? Upper { get; }
    }

    private static FilterResult SummaryLeaf(Predicate p, Dictionary<int, FieldSummary> fields)
    {
        // A summary never proves that every row matches: only AlwaysFalse (no row can match) or Unknown.
        if (!TryParse(p, out int fieldId) || !fields.TryGetValue(fieldId, out var f))
            return FilterResult.Unknown;
        var s = f.Summary;
        bool mayMatch = p switch
        {
            UnaryPredicate { Op: UnaryOperator.IsNull } => s.ContainsNull,
            // Java's allValuesAreNull: nulls and no bounds (nor NaN, which has none).
            UnaryPredicate { Op: UnaryOperator.IsNotNull } => !(s.ContainsNull && f.NoBounds && !f.MayHoldNaN),
            UnaryPredicate { Op: UnaryOperator.IsNaN } => f.MayHoldNaN,
            // A null or a NaN is not selected; without bounds, the values are only those.
            UnaryPredicate => !f.NoBounds || !(s.ContainsNull || s.ContainsNan == true),
            ComparisonPredicate { Right: LiteralExpression { Value: var literal } } c =>
                ComparisonMayMatch(c.Op, literal, f),
            SetPredicate set => SetMayMatch(set, f),
            _ => true,
        };
        return mayMatch ? FilterResult.Unknown : FilterResult.AlwaysFalse;
    }

    private static bool ComparisonMayMatch(ComparisonOperator op, LiteralValue literal, FieldSummary f)
    {
        if (literal.IsNull)
            return false;
        // A NaN matches as a NaN row does in the row evaluator's order, where it sorts above every number.
        if (f.MayHoldNaN && op is not (ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith)
            && (Compare(LiteralValue.Of(double.NaN), literal) is not { } n || OpHolds(op, n)))
            return true;
        if (f.NoBounds)
            return false; // every value is null (or NaN, decided above)
        if (f.Lower is not { } lower || f.Upper is not { } upper)
            return true;

        switch (op)
        {
            case ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith:
            {
                if (lower.Type != LiteralValue.Kind.String || upper.Type != LiteralValue.Kind.String
                    || literal.Type != LiteralValue.Kind.String)
                    return true;
                var prefix = Encoding.UTF8.GetBytes(literal.AsString);
                var lo = Encoding.UTF8.GetBytes(lower.AsString);
                var hi = Encoding.UTF8.GetBytes(upper.AsString);
                if (op == ComparisonOperator.StartsWith)
                {
                    // Java's rule, over UTF-8 bytes: the bounds cut to the prefix's length must bracket it.
                    return ComparePrefix(lo, prefix) <= 0 && ComparePrefix(hi, prefix) >= 0;
                }
                // Every value lies between two strings that start with the prefix, so every value does too.
                return !(StartsWith(lo, prefix) && StartsWith(hi, prefix));
            }
            case ComparisonOperator.NotEqual:
                // Java's uniqueValue: every value of the manifest is the literal (a NaN row was answered above).
                return UniqueValue(f) is not { } unique || Compare(unique, literal) is not 0;
        }

        if (Compare(lower, literal) is not { } lo2 || Compare(upper, literal) is not { } hi2)
            return true;
        return op switch
        {
            ComparisonOperator.LessThan => lo2 < 0,
            ComparisonOperator.LessThanOrEqual => lo2 <= 0,
            ComparisonOperator.GreaterThan => hi2 > 0,
            ComparisonOperator.GreaterThanOrEqual => hi2 >= 0,
            ComparisonOperator.Equal or ComparisonOperator.NullSafeEqual => lo2 <= 0 && hi2 >= 0,
            _ => true,
        };
    }

    private static bool SetMayMatch(SetPredicate set, FieldSummary f)
    {
        if (!set.TryGetLiteralValues(out var literals))
            return true;
        if (set.Op == SetOperator.NotIn)
        {
            // Java's uniqueValue again: the manifest's one value is in the list. A NaN NOT IN numbers is true.
            if (f.MayHoldNaN || UniqueValue(f) is not { } unique)
                return true;
            foreach (var literal in literals)
            {
                if (!literal.IsNull && Compare(unique, literal) is 0)
                    return false;
            }
            return true;
        }
        foreach (var literal in literals)
        {
            if (ComparisonMayMatch(ComparisonOperator.Equal, literal, f))
                return true;
        }
        return false;
    }

    /// <summary>
    /// The one value every row of the manifest holds, as Java's <c>uniqueValue</c> finds it: no nulls, no NaN that
    /// may hide outside the bounds, and equal bounds. Null otherwise.
    /// </summary>
    private static LiteralValue? UniqueValue(FieldSummary f) =>
        !f.Summary.ContainsNull && !f.MayHoldNaN && f.Lower is { } lower && f.Upper is { } upper
            && Compare(lower, upper) is 0
            ? lower
            : (LiteralValue?)null;

    private static bool OpHolds(ComparisonOperator op, int c) => op switch
    {
        ComparisonOperator.Equal or ComparisonOperator.NullSafeEqual => c == 0,
        ComparisonOperator.NotEqual => c != 0,
        ComparisonOperator.LessThan => c < 0,
        ComparisonOperator.LessThanOrEqual => c <= 0,
        ComparisonOperator.GreaterThan => c > 0,
        ComparisonOperator.GreaterThanOrEqual => c >= 0,
        _ => true,
    };

    /// <summary>The first <c>prefix.Length</c> bytes of <paramref name="value"/> compared with the prefix.</summary>
    private static int ComparePrefix(byte[] value, byte[] prefix)
    {
        int n = Math.Min(value.Length, prefix.Length);
        for (int i = 0; i < n; i++)
        {
            if (value[i] != prefix[i])
                return value[i].CompareTo(prefix[i]);
        }
        // A shorter value is a proper prefix of the prefix, and sorts below it.
        return value.Length < prefix.Length ? -1 : 0;
    }

    private static bool StartsWith(byte[] value, byte[] prefix) =>
        value.Length >= prefix.Length && ComparePrefix(value, prefix) == 0;
}
