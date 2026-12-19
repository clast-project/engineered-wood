// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Tests;

namespace EngineeredWood.Expressions.Tests;

public class StatisticsEvaluatorTests
{
    /// <summary>
    /// Test accessor backed by a dictionary of column → stats. Allows
    /// independently setting min, max, null count, value count, and the exact
    /// flags for each column.
    /// </summary>
    private sealed class TestStats
    {
        public Dictionary<string, ColumnStats> Columns { get; } = new();

        public TestStats With(
            string col,
            LiteralValue? min = null, LiteralValue? max = null,
            long? nullCount = null, long? valueCount = null,
            bool minExact = true, bool maxExact = true,
            long? nanCount = null)
        {
            Columns[col] = new ColumnStats(min, max, nullCount, valueCount, minExact, maxExact, nanCount);
            return this;
        }
    }

    private sealed record ColumnStats(
        LiteralValue? Min, LiteralValue? Max,
        long? NullCount, long? ValueCount,
        bool MinExact, bool MaxExact,
        long? NanCount);

    private sealed class TestAccessor
        : IStatisticsAccessor<TestStats>, INanCountAccessor<TestStats>
    {
        // Statistics are kept for top-level columns, by name: a longer path names none of them.
        private static string Key(IReadOnlyList<string> c) => c.Count == 1 ? c[0] : "\0path";

        public LiteralValue? GetMinValue(TestStats s, IReadOnlyList<string> c) =>
            s.Columns.TryGetValue(Key(c), out var v) ? v.Min : null;
        public LiteralValue? GetMaxValue(TestStats s, IReadOnlyList<string> c) =>
            s.Columns.TryGetValue(Key(c), out var v) ? v.Max : null;
        public long? GetNullCount(TestStats s, IReadOnlyList<string> c) =>
            s.Columns.TryGetValue(Key(c), out var v) ? v.NullCount : null;
        public long? GetValueCount(TestStats s, IReadOnlyList<string> c) =>
            s.Columns.TryGetValue(Key(c), out var v) ? v.ValueCount : null;
        public bool IsMinExact(TestStats s, IReadOnlyList<string> c) =>
            !s.Columns.TryGetValue(Key(c), out var v) || v.MinExact;
        public bool IsMaxExact(TestStats s, IReadOnlyList<string> c) =>
            !s.Columns.TryGetValue(Key(c), out var v) || v.MaxExact;
        public long? GetNanCount(TestStats s, IReadOnlyList<string> c) =>
            s.Columns.TryGetValue(Key(c), out var v) ? v.NanCount : null;
    }

    private static readonly TestAccessor Accessor = new();

    private static FilterResult Eval(Predicate p, TestStats s) =>
        StatisticsEvaluator.Evaluate(p, s, Accessor);

    // ── Constants ──

    [Fact]
    public void True_AlwaysTrue()
    {
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.True, new TestStats()));
    }

    [Fact]
    public void False_AlwaysFalse()
    {
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.False, new TestStats()));
    }

    // ── Equal ──

    [Fact]
    public void Equal_ValueOutsideRange_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 10, max: 20);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("x", 5), stats));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("x", 25), stats));
    }

    [Fact]
    public void Equal_ValueInRange_Unknown()
    {
        var stats = new TestStats().With("x", min: 10, max: 20);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("x", 15), stats));
    }

    [Fact]
    public void Equal_MinEqMaxEqValue_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 7, max: 7, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.Equal("x", 7), stats));
    }

    [Fact]
    public void Equal_MinEqMaxEqValue_WithNulls_Unknown()
    {
        var stats = new TestStats().With("x", min: 7, max: 7, nullCount: 1);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("x", 7), stats));
    }

    [Fact]
    public void Equal_MinEqMaxEqValue_TruncatedMin_Unknown()
    {
        var stats = new TestStats().With("x", min: 7, max: 7, nullCount: 0, minExact: false);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("x", 7), stats));
    }

    [Fact]
    public void Equal_NullValue_Unknown()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(
            new ComparisonPredicate(new UnboundReference("x"), ComparisonOperator.Equal,
                new LiteralExpression(LiteralValue.Null)),
            stats));
    }

    // ── NotEqual ──

    [Fact]
    public void NotEqual_AllValuesEqualV_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 5, max: 5, nullCount: 0);
        var p = new ComparisonPredicate(
            new UnboundReference("x"), ComparisonOperator.NotEqual,
            new LiteralExpression(5));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(p, stats));
    }

    [Fact]
    public void NotEqual_VOutsideRange_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        var p = new ComparisonPredicate(
            new UnboundReference("x"), ComparisonOperator.NotEqual,
            new LiteralExpression(20));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(p, stats));
    }

    [Fact]
    public void NotEqual_VOutsideRange_WithNulls_Unknown()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 5);
        var p = new ComparisonPredicate(
            new UnboundReference("x"), ComparisonOperator.NotEqual,
            new LiteralExpression(20));
        Assert.Equal(FilterResult.Unknown, Eval(p, stats));
    }

    // ── LessThan / LessThanOrEqual ──

    [Fact]
    public void LessThan_MinGreaterThanOrEqualV_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 10, max: 20);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.LessThan("x", 10), stats));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.LessThan("x", 5), stats));
    }

    [Fact]
    public void LessThan_MaxLessThanV_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.LessThan("x", 100), stats));
    }

    [Fact]
    public void LessThan_VInRange_Unknown()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.LessThan("x", 5), stats));
    }

    [Fact]
    public void LessThanOrEqual_MaxEqV_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.LessThanOrEqual("x", 10), stats));
    }

    // ── GreaterThan / GreaterThanOrEqual ──

    [Fact]
    public void GreaterThan_MaxLessThanOrEqualV_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 1, max: 10);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.GreaterThan("x", 10), stats));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.GreaterThan("x", 100), stats));
    }

    [Fact]
    public void GreaterThan_MinGreaterThanV_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 10, max: 20, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.GreaterThan("x", 5), stats));
    }

    [Fact]
    public void GreaterThanOrEqual_MinEqV_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 10, max: 20, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.GreaterThanOrEqual("x", 10), stats));
    }

    // ── IS NULL / IS NOT NULL ──

    [Fact]
    public void IsNull_NullCountZero_AlwaysFalse()
    {
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 100);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.IsNull("x"), stats));
    }

    [Fact]
    public void IsNull_AllNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", nullCount: 50, valueCount: 50);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.IsNull("x"), stats));
    }

    [Fact]
    public void IsNull_SomeNulls_Unknown()
    {
        var stats = new TestStats().With("x", nullCount: 10, valueCount: 100);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.IsNull("x"), stats));
    }

    [Fact]
    public void IsNotNull_NullCountZero_AlwaysTrue()
    {
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 100);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.IsNotNull("x"), stats));
    }

    [Fact]
    public void IsNotNull_AllNulls_AlwaysFalse()
    {
        var stats = new TestStats().With("x", nullCount: 50, valueCount: 50);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.IsNotNull("x"), stats));
    }

    // ── IS NaN / IS NOT NaN ──

    private static UnaryPredicate IsNaN(string col) =>
        Expressions.IsNaN(new UnboundReference(col));

    private static UnaryPredicate IsNotNaN(string col) =>
        Expressions.IsNotNaN(new UnboundReference(col));

    [Fact]
    public void IsNaN_NanCountZero_AlwaysFalse()
    {
        var stats = new TestStats().With("x", nanCount: 0);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(IsNaN("x"), stats));
    }

    [Fact]
    public void IsNaN_AllValuesNaN_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 10, nanCount: 10);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(IsNaN("x"), stats));
    }

    [Fact]
    public void IsNaN_SomeNaN_Unknown()
    {
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 10, nanCount: 3);
        Assert.Equal(FilterResult.Unknown, Eval(IsNaN("x"), stats));
    }

    [Fact]
    public void IsNaN_AllNaNButHasNulls_Unknown()
    {
        // NaNs cover every non-null value, but the nulls make IsNaN not provably all-true.
        var stats = new TestStats().With("x", nullCount: 2, valueCount: 12, nanCount: 10);
        Assert.Equal(FilterResult.Unknown, Eval(IsNaN("x"), stats));
    }

    [Fact]
    public void IsNaN_UnknownNanCount_Unknown()
    {
        // No nan_count recorded ⇒ NaNs may be present.
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 10);
        Assert.Equal(FilterResult.Unknown, Eval(IsNaN("x"), stats));
    }

    [Fact]
    public void IsNotNaN_NanCountZero_NoNulls_AlwaysTrue()
    {
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 10, nanCount: 0);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(IsNotNaN("x"), stats));
    }

    [Fact]
    public void IsNotNaN_AllValuesNaN_NoNulls_AlwaysFalse()
    {
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 10, nanCount: 10);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(IsNotNaN("x"), stats));
    }

    [Fact]
    public void IsNotNaN_NanCountZeroButHasNulls_Unknown()
    {
        var stats = new TestStats().With("x", nullCount: 2, valueCount: 12, nanCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(IsNotNaN("x"), stats));
    }

    // ── In / NotIn ──

    [Fact]
    public void In_AllValuesOutsideRange_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 10, max: 20);
        var p = Expressions.In("x", 1, 5, 30, 100);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(p, stats));
    }

    [Fact]
    public void In_SomeValuesInRange_Unknown()
    {
        var stats = new TestStats().With("x", min: 10, max: 20);
        var p = Expressions.In("x", 1, 15, 100);
        Assert.Equal(FilterResult.Unknown, Eval(p, stats));
    }

    [Fact]
    public void In_ListHoldingAnExpression_Unknown()
    {
        // `x IN (y, 5)` is partly a claim about ANOTHER column, and statistics do not pair rows
        // of x with rows of y -- min/max says nothing about whether any single row matches. The
        // list carries expressions now (#261), so this is the shape pruning has to decline.
        var stats = new TestStats().With("x", min: 10, max: 20);
        var p = Expressions.In(
            Expressions.Ref("x"),
            new Expression[] { Expressions.Ref("y"), new LiteralExpression(5) });

        Assert.Equal(FilterResult.Unknown, Eval(p, stats));

        // A list of literals still prunes, which is what most of them are.
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.In("x", 1, 5), stats));
    }

    [Fact]
    public void In_EmptyValues_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 10, max: 20);
        var p = new SetPredicate(new UnboundReference("x"),
            Array.Empty<LiteralValue>(), SetOperator.In);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(p, stats));
    }

    [Fact]
    public void NotIn_EmptyValues_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 10, max: 20);
        var p = new SetPredicate(new UnboundReference("x"),
            Array.Empty<LiteralValue>(), SetOperator.NotIn);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(p, stats));
    }

    // ── And / Or / Not ──

    [Fact]
    public void And_AnyAlwaysFalse_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 1, max: 10);
        var p = Expressions.And(
            Expressions.Equal("x", 100),  // AlwaysFalse
            Expressions.LessThan("x", 50)); // Unknown
        Assert.Equal(FilterResult.AlwaysFalse, Eval(p, stats));
    }

    [Fact]
    public void And_AllAlwaysTrue_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        var p = Expressions.And(
            Expressions.LessThan("x", 100),
            Expressions.GreaterThan("x", 0));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(p, stats));
    }

    [Fact]
    public void And_SomeUnknown_Unknown()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        var p = Expressions.And(
            Expressions.Equal("x", 5),     // Unknown
            Expressions.LessThan("x", 100)); // AlwaysTrue
        Assert.Equal(FilterResult.Unknown, Eval(p, stats));
    }

    [Fact]
    public void Or_AnyAlwaysTrue_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        var p = Expressions.Or(
            Expressions.Equal("x", 100),   // AlwaysFalse
            Expressions.LessThan("x", 100)); // AlwaysTrue
        Assert.Equal(FilterResult.AlwaysTrue, Eval(p, stats));
    }

    [Fact]
    public void Or_AllAlwaysFalse_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 1, max: 10);
        var p = Expressions.Or(
            Expressions.Equal("x", 100),
            Expressions.Equal("x", 200));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(p, stats));
    }

    [Fact]
    public void Not_AlwaysFalse_AlwaysTrue()
    {
        var stats = new TestStats().With("x", min: 1, max: 10);
        var p = Expressions.Not(Expressions.Equal("x", 100));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(p, stats));
    }

    [Fact]
    public void Not_AlwaysTrue_AlwaysFalse()
    {
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        var p = Expressions.Not(Expressions.LessThan("x", 100));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(p, stats));
    }

    // ── Missing stats ──

    [Fact]
    public void MissingColumn_Unknown()
    {
        var stats = new TestStats();
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("nonexistent", 5), stats));
    }

    [Fact]
    public void MissingMinMax_Unknown()
    {
        var stats = new TestStats().With("x", nullCount: 0, valueCount: 100);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("x", 5), stats));
    }

    // ── Operator flipping (literal on left) ──

    [Fact]
    public void Comparison_LiteralOnLeft_FlipsOperator()
    {
        // 100 > x  ≡  x < 100
        var stats = new TestStats().With("x", min: 1, max: 10, nullCount: 0);
        var p = new ComparisonPredicate(
            new LiteralExpression(100),
            ComparisonOperator.GreaterThan,
            new UnboundReference("x"));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(p, stats));
    }

    // ── Two literals (constant folding) ──

    [Fact]
    public void Comparison_TwoLiterals_FoldsToConstant()
    {
        var stats = new TestStats();
        var pTrue = new ComparisonPredicate(
            new LiteralExpression(5), ComparisonOperator.LessThan,
            new LiteralExpression(10));
        var pFalse = new ComparisonPredicate(
            new LiteralExpression(5), ComparisonOperator.GreaterThan,
            new LiteralExpression(10));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(pTrue, stats));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(pFalse, stats));
    }

    // ── String comparisons ──

    [Fact]
    public void StringComparison_OutsideRange_AlwaysFalse()
    {
        var stats = new TestStats().With("name", min: "alice", max: "frank");
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("name", "zoe"), stats));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("name", "alex"), stats));
    }

    // ── StartsWith ──

    [Fact]
    public void StartsWith_BothBoundsHavePrefix_AlwaysTrue()
    {
        var stats = new TestStats().With("name", min: "alpha", max: "alpine");
        Assert.Equal(FilterResult.AlwaysTrue,
            Eval(Expressions.StartsWith("name", "alp"), stats));
    }

    [Fact]
    public void StartsWith_MaxBeforePrefix_AlwaysFalse()
    {
        var stats = new TestStats().With("name", min: "alice", max: "bob");
        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Expressions.StartsWith("name", "zebra"), stats));
    }

    [Fact]
    public void StartsWith_MinAfterPrefix_AlwaysFalse()
    {
        var stats = new TestStats().With("name", min: "carol", max: "dave");
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.StartsWith("name", "bob"), stats));
        // "ab" sorts below "abc"; a shorter min is a prefix of the prefix, not past it.
        Assert.Equal(FilterResult.Unknown,
            Eval(Expressions.StartsWith("name", "abc"), new TestStats().With("name", min: "ab", max: "dave")));
    }

    /// <summary>
    /// A min that starts with the prefix sorts above it, yet values with the prefix may follow: Java cuts the
    /// bound to the prefix's length before comparing (#1048).
    /// </summary>
    [Fact]
    public void StartsWith_MinWithThePrefixAndMore_IsUnknown()
    {
        var stats = new TestStats().With("name", min: "bobby", max: "dave");
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.StartsWith("name", "bob"), stats));
    }

    /// <summary>
    /// Iceberg truncates string bounds (a prefix for the lower one, rounded up for the upper one), so they
    /// are never exact. Both still bound every value, which is all the AlwaysFalse rule needs (#1048).
    /// </summary>
    [Fact]
    public void StartsWith_InexactBounds_StillPruneButNeverProveTrue()
    {
        static TestStats Inexact(string min, string max) =>
            new TestStats().With("s", min: min, max: max, nullCount: 0, valueCount: 10, minExact: false, maxExact: false);

        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.StartsWith("s", "zebra"), Inexact("alice", "bob")));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.StartsWith("s", "prefix"), Inexact("row0", "row9")));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.StartsWith("s", "prefix"), Inexact("prefix-long-stri", "prefix-long-strj")));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.StartsWith("s", "row"), Inexact("prefix-long-stri", "row9")));
    }

    /// <summary>
    /// Bounds compare in code-point (UTF-8 byte) order: an emoji (a surrogate pair) sorts above U+FFFD, though
    /// its UTF-16 code units sort below it. A min of the emoji is past a U+FFFD prefix; ordinal order says not.
    /// </summary>
    [Fact]
    public void StartsWith_ComparesBoundsInCodePointOrder()
    {
        const string emoji = "\U0001F600";
        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Expressions.StartsWith("s", "�"), new TestStats().With("s", min: emoji, max: emoji + "z")));
        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Expressions.StartsWith("s", emoji), new TestStats().With("s", min: "a", max: "�")));
    }

    /// <summary>
    /// <c>'ab' STARTS WITH name</c> is not <c>name STARTS WITH 'ab'</c>: it holds for a name <c>a</c>, which the
    /// turned-round test rules out. The bounds of name say nothing about which names prefix a literal.
    /// </summary>
    [Fact]
    public void StartsWith_LiteralOnTheLeft_IsUnknown()
    {
        var stats = new TestStats().With("name", min: "a", max: "a", nullCount: 0, valueCount: 1);
        var prefixOfLiteral = new ComparisonPredicate(
            new LiteralExpression(LiteralValue.Of("ab")), ComparisonOperator.StartsWith, new UnboundReference("name"));
        var notPrefixOfLiteral = prefixOfLiteral with { Op = ComparisonOperator.NotStartsWith };

        Assert.Equal(FilterResult.Unknown, Eval(prefixOfLiteral, stats));
        Assert.Equal(FilterResult.Unknown, Eval(notPrefixOfLiteral, stats));
    }

    // ── NullSafeEqual ──

    [Fact]
    public void NullSafeEqual_NullValue_AllNullColumn_AlwaysTrue()
    {
        var stats = new TestStats().With("x", nullCount: 10, valueCount: 10);
        var p = new ComparisonPredicate(
            new UnboundReference("x"), ComparisonOperator.NullSafeEqual,
            new LiteralExpression(LiteralValue.Null));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(p, stats));
    }

    /// <summary>
    /// <c>x &lt;=&gt; NULL</c> is <c>x IS NULL</c>, which the bounds cannot answer: read through them, NULL sorted
    /// below the minimum and a file with NULL rows beside its values was skipped (#680 review).
    /// </summary>
    [Theory]
    [InlineData(3L, FilterResult.Unknown)]
    [InlineData(null, FilterResult.Unknown)]
    [InlineData(0L, FilterResult.AlwaysFalse)]
    public void NullSafeEqual_NullValue_BoundedColumn_FollowsTheNullCount(long? nullCount, FilterResult expected)
    {
        var stats = new TestStats().With("x", min: 1, max: 5, nullCount: nullCount, valueCount: 10);
        var p = new ComparisonPredicate(
            new UnboundReference("x"), ComparisonOperator.NullSafeEqual,
            new LiteralExpression(LiteralValue.Null));
        Assert.Equal(expected, Eval(p, stats));
        var flipped = new ComparisonPredicate(
            new LiteralExpression(LiteralValue.Null), ComparisonOperator.NullSafeEqual,
            new UnboundReference("x"));
        Assert.Equal(expected, Eval(flipped, stats));
    }

    [Fact]
    public void NullSafeEqual_NonNullValue_AllNullColumn_AlwaysFalse()
    {
        var stats = new TestStats().With("x", nullCount: 10, valueCount: 10);
        var p = new ComparisonPredicate(
            new UnboundReference("x"), ComparisonOperator.NullSafeEqual,
            new LiteralExpression(5));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(p, stats));
    }

    /// <summary>
    /// Folding two literals under <c>&lt;=&gt;</c> asks the SQL comparison, so it keeps matching
    /// across numeric kinds after #206 made <c>Equals</c> representation-based.
    /// </summary>
    /// <remarks>
    /// This path read <c>a.Equals(b)</c>, which was SQL's relation until #206 and is not any more.
    /// Left alone it would have answered <c>AlwaysFalse</c> for <c>1 &lt;=&gt; 1.0d</c> -- a wrong
    /// prune, and a divergence from the row evaluator, which reaches <c>CompareTo</c>.
    /// </remarks>
    [Theory]
    [InlineData(1, 1.0d, true)]
    [InlineData(1, 2.0d, false)]
    public void NullSafeEqual_TwoLiterals_MatchesAcrossNumericKinds(int left, double right, bool expected)
    {
        Assert.Equal(
            expected ? FilterResult.AlwaysTrue : FilterResult.AlwaysFalse,
            EvalLiterals(LiteralValue.Of(left), LiteralValue.Of(right)));

        Assert.Equal(
            expected ? FilterResult.AlwaysTrue : FilterResult.AlwaysFalse,
            EvalLiterals(LiteralValue.Of(left), LiteralValue.Of((long)right)));
    }

    /// <summary>
    /// <c>&lt;=&gt;</c> over two literals answers for every pair instead of throwing out of a
    /// pruning entry point.
    /// </summary>
    /// <remarks>
    /// Measured before #206, all three of these raised <c>InvalidOperationException</c> from
    /// <c>Equals</c> and escaped <c>StatisticsEvaluator.Evaluate</c> -- the null handling lives in
    /// <c>CompareTo</c>, which this path did not reach, and <c>ConstantCompare</c>'s try/catch was
    /// bypassed. A caller pruning row groups got an exception for <c>x &lt;=&gt; NULL</c>.
    /// </remarks>
    [Fact]
    public void NullSafeEqual_TwoLiterals_DoesNotThrow_ForNullOrIncomparableKinds()
    {
        Assert.Equal(FilterResult.AlwaysTrue, EvalLiterals(LiteralValue.Null, LiteralValue.Null));
        Assert.Equal(FilterResult.AlwaysFalse, EvalLiterals(LiteralValue.Of(1), LiteralValue.Null));
        Assert.Equal(FilterResult.AlwaysFalse, EvalLiterals(LiteralValue.Null, LiteralValue.Of(1)));

        // Not folded at all (#589): Spark casts 'x' to an int, which raises under ANSI, so false was a
        // wrong answer; see the next test.
        Assert.Equal(FilterResult.Unknown, EvalLiterals(LiteralValue.Of("x"), LiteralValue.Of(1)));
    }

    /// <summary>
    /// Two literals of kinds a Spark-configured evaluator would cast between are not folded: this compares
    /// the kinds as they stand, and a false here prunes rows the evaluator matches.
    /// </summary>
    /// <remarks>
    /// <c>'5' = 5</c> is TRUE to Spark. Folded, it was <c>AlwaysFalse</c>, and a DELETE of it skipped every
    /// file (#589). A decimal pair is not folded either, since its common type can round.
    /// </remarks>
    [Fact]
    public void Comparison_TwoLiteralsSparkWouldCast_AreUnknown()
    {
        var stats = new TestStats();
        Assert.Equal(FilterResult.Unknown, Eval(new ComparisonPredicate(
            new LiteralExpression(LiteralValue.Of("5")), ComparisonOperator.Equal, new LiteralExpression(5)), stats));
        Assert.Equal(FilterResult.Unknown, Eval(new ComparisonPredicate(
            new LiteralExpression(LiteralValue.Of(1.5f)), ComparisonOperator.Equal, new LiteralExpression(1)), stats));
        Assert.Equal(FilterResult.Unknown, Eval(new ComparisonPredicate(
            new LiteralExpression(LiteralValue.Of(1.005m)), ComparisonOperator.Equal,
            new LiteralExpression(LiteralValue.Of(1m))), stats));
    }

    /// <summary>
    /// A decimal bound is compared the way Spark compares it, which is ROUNDED to the common type.
    /// </summary>
    /// <remarks>
    /// #323. Spark casts both sides of an exact comparison to their least common type and compares
    /// the rounded values (#280); this evaluator compared the stored bound against the literal
    /// EXACTLY. Once the common type gives up scale the two disagree — and they disagree in the
    /// direction that DROPS rows, because pruning says the file cannot match while Spark says it
    /// does.
    /// <para>
    /// Measured against Spark 4.0.3 / JDK 17 with <c>spark.sql.ansi.enabled=true</c>, over a
    /// <c>decimal(38,38)</c> column holding 38 nines. The comparison resolves to
    /// <c>decimal(38,37)</c>, where that value rounds up to exactly 1 — so the row matches, and
    /// an exact comparison that sees <c>max &lt; 1</c> prunes the file holding it.
    /// </para>
    /// </remarks>
    [Fact]
    public void DecimalBoundsAreComparedRoundedToTheCommonType()
    {
        var nines = LiteralValue.HighPrecisionDecimalOf(
            System.Numerics.BigInteger.Parse(new string('9', 38)), 38);

        var stats = new TestStats().With("d5", min: nines, max: nines, nullCount: 0);

        // Spark answers true, true, false. Anything but AlwaysFalse on the first two is sound;
        // AlwaysFalse is the answer that loses the row.
        Assert.NotEqual(FilterResult.AlwaysFalse, Eval(Expressions.Equal("d5", 1), stats));
        Assert.NotEqual(FilterResult.AlwaysFalse, Eval(Expressions.GreaterThanOrEqual("d5", 1), stats));
        Assert.NotEqual(FilterResult.AlwaysTrue, Eval(Expressions.LessThan("d5", 1), stats));
    }

    /// <summary>
    /// An <c>IN</c> set coerces by its members' TYPE, so it rounds where the same literal on the
    /// left of <c>=</c> does not.
    /// </summary>
    /// <remarks>
    /// #323, found in review of the first fix for it. Spark resolves one type over all of a set's
    /// members before the comparison rule runs, so <c>d IN (1)</c> goes through bigint --
    /// <c>decimal(20,0)</c> -- where <c>d = 1</c> goes through <c>decimal(1,0)</c> (#281). Against
    /// a <c>decimal(38,29)</c> column those twenty integral digits force the clamp and round the
    /// bound up to 1, so Spark matches the row; one digit does not, and the exact comparison is
    /// right there. The same pair of values, two answers, and the set half was pruning the row.
    /// </remarks>
    [Fact]
    public void ASetPredicateCoercesByTypeAndDoesNotPruneWhatSparkMatches()
    {
        var nines = LiteralValue.HighPrecisionDecimalOf(
            System.Numerics.BigInteger.Parse(new string('9', 29)), 29);

        var stats = new TestStats().With("d", min: nines, max: nines, nullCount: 0);

        Assert.NotEqual(FilterResult.AlwaysFalse, Eval(Expressions.In("d", 1), stats));

        // The binary comparison is decided exactly, and that is correct rather than a concession:
        // decimal(38,29) against decimal(1,0) unifies to decimal(38,29) and rounds nothing.
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("d", 1), stats));
    }

    /// <summary>An ordinary decimal column still prunes exactly, which is what must not be lost.</summary>
    /// <remarks>
    /// The control for <see cref="DecimalBoundsAreComparedRoundedToTheCommonType"/>: a
    /// <c>decimal(10,2)</c> against an integral literal unifies without giving up scale, so
    /// nothing rounds and the exact answer stands.
    /// </remarks>
    [Fact]
    public void AnOrdinaryDecimalColumnStillPrunesExactly()
    {
        var stats = new TestStats().With(
            "d",
            min: LiteralValue.HighPrecisionDecimalOf(new System.Numerics.BigInteger(250), 2),
            max: LiteralValue.HighPrecisionDecimalOf(new System.Numerics.BigInteger(375), 2),
            nullCount: 0);

        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("d", 1), stats));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.GreaterThan("d", 4), stats));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.LessThan("d", 4), stats));
    }

    /// <summary>
    /// A predicate literal's size does not set the cost of the rounding check that runs before
    /// every exact comparison. #902.
    /// </summary>
    /// <remarks>
    /// <c>HighPrecisionDecimalOf</c> is public and takes any scale. The check counted digits by
    /// dividing by ten once per digit, and lined the literal and the bound up at the literal's
    /// scale, so <c>(1, 4_000_000)</c> took 13 s for one row group. Literals Spark could not type
    /// at all are refused (Unknown) where they could round, and decided exactly where not.
    /// </remarks>
    [Theory]
    [InlineData(10000, 0, FilterResult.Unknown)] // 10^10000: far more integral digits than 38
    [InlineData(40000, 0, FilterResult.Unknown)]
    [InlineData(0, 1_000_000, FilterResult.AlwaysFalse)] // 10^-1000000, far below the min
    [InlineData(0, 4_000_000, FilterResult.AlwaysFalse)]
    [InlineData(0, int.MaxValue, FilterResult.AlwaysFalse)]
    [InlineData(0, int.MinValue, FilterResult.Unknown)] // 10^2147483648
    public void AHugeLiteralIsCheckedForRoundingAtOnce(int exponent, int scale, FilterResult expected)
    {
        var stats = new TestStats().With(
            "d",
            min: LiteralValue.HighPrecisionDecimalOf(new System.Numerics.BigInteger(125), 2),
            max: LiteralValue.HighPrecisionDecimalOf(new System.Numerics.BigInteger(975), 2),
            nullCount: 0);
        var literal = LiteralValue.HighPrecisionDecimalOf(System.Numerics.BigInteger.Pow(10, exponent), scale);

        Timing.AssertQuick(() => Assert.Equal(expected, Eval(Compare("d", ComparisonOperator.Equal, literal), stats)));
    }

    /// <summary>
    /// A literal written with a long tail of zeros is the same value, and is checked as one without
    /// building a power as long as its scale. #902.
    /// </summary>
    [Fact]
    public void ALiteralWithAHugeScaleButAnOrdinaryValueIsCheckedAtOnce()
    {
        var stats = new TestStats().With(
            "d",
            min: LiteralValue.HighPrecisionDecimalOf(new System.Numerics.BigInteger(125), 2),
            max: LiteralValue.HighPrecisionDecimalOf(new System.Numerics.BigInteger(975), 2),
            nullCount: 0);

        // 5.5 and 1.25, each followed by 20000 zeros, and 1.25 plus a unit in the last of them.
        var tail = System.Numerics.BigInteger.Pow(10, 20_000);
        var inside = LiteralValue.HighPrecisionDecimalOf(55 * tail, 20_001);
        var atMin = LiteralValue.HighPrecisionDecimalOf(125 * tail, 20_002);
        var justPastMin = LiteralValue.HighPrecisionDecimalOf((125 * tail) + 1, 20_002);
        var below = LiteralValue.HighPrecisionDecimalOf(5 * tail, 20_001); // 0.5

        // The check is a few divisions by a power of ten as long as the literal, and costs 2-5
        // times this reference on net472, .NET 10 and .NET 11. The pre-#902 check counted digits
        // one division by ten at a time, and cost over 200 times it (2.2 s against 9 ms on
        // net472). A busy CI runner slows both alike, which the 1 s budget alone did not allow
        // for (#1216).
        var dividend = 55 * tail;
        Timing.AssertQuickRelativeTo(
            () =>
            {
                for (var i = 0; i < 10; i++)
                    System.Numerics.BigInteger.DivRem(dividend, System.Numerics.BigInteger.Pow(10, 20_000), out _);
            },
            multiple: 25,
            () =>
        {
            // Far from both bounds, so rounding cannot reach them and the answer is exact.
            Assert.Equal(FilterResult.AlwaysFalse, Eval(Compare("d", ComparisonOperator.LessThan, below), stats));
            Assert.Equal(FilterResult.Unknown, Eval(Compare("d", ComparisonOperator.Equal, inside), stats));
            Assert.Equal(FilterResult.AlwaysTrue, Eval(Compare("d", ComparisonOperator.GreaterThan, below), stats));

            // Within half a unit of the min, where rounding could move the literal onto it: refused.
            Assert.NotEqual(FilterResult.AlwaysFalse, Eval(Compare("d", ComparisonOperator.Equal, atMin), stats));
            Assert.NotEqual(FilterResult.AlwaysFalse, Eval(Compare("d", ComparisonOperator.Equal, justPastMin), stats));
        });
    }

    private static FilterResult EvalLiterals(LiteralValue a, LiteralValue b) =>
        Eval(
            new ComparisonPredicate(
                new LiteralExpression(a), ComparisonOperator.NullSafeEqual, new LiteralExpression(b)),
            new TestStats());

    // ── Function calls (not supported) ──

    [Fact]
    public void FunctionCallInComparison_Unknown()
    {
        var stats = new TestStats().With("ts", min: 1000, max: 2000);
        var p = new ComparisonPredicate(
            new FunctionCall("YEAR", new[] { (Expression)new UnboundReference("ts") }),
            ComparisonOperator.Equal,
            new LiteralExpression(2024));
        Assert.Equal(FilterResult.Unknown, Eval(p, stats));
    }

    // ── Lossy comparisons must not skip data (#208) ──

    private static Predicate Compare(string column, ComparisonOperator op, LiteralValue value) =>
        new ComparisonPredicate(new UnboundReference(column), op, new LiteralExpression(value));

    [Fact]
    public void BigintAgainstDouble_PastTwoToTheFiftyThree_IsUnknownRatherThanSkipping()
    {
        // The row group holds exactly 9007199254740993, which is 2^53+1 and has no double form.
        // Widening both sides to compare makes the column value look like 9007199254740992, and
        // the answer to `> 9007199254740992.0` flips from true to false. Acting on that skips the
        // row group and loses a row that matches.
        var v = LiteralValue.Of(9007199254740993L);
        var stats = new TestStats().With("b", min: v, max: v);
        var literal = LiteralValue.Of(9007199254740992d);

        Assert.Equal(FilterResult.Unknown, Eval(Compare("b", ComparisonOperator.GreaterThan, literal), stats));

        // And the other direction: the rounded values look equal, so equality claimed certainty
        // about a row that does not match.
        Assert.Equal(FilterResult.Unknown, Eval(Compare("b", ComparisonOperator.Equal, literal), stats));
    }

    [Fact]
    public void DecimalAgainstDouble_IsUnknownRatherThanSkipping()
    {
        // Same shape carried by a wide decimal, which is how #171 introduced it here: that
        // comparison used to throw, and throwing was safe because it produced Unknown.
        var v = LiteralValue.HighPrecisionDecimalOf(
            System.Numerics.BigInteger.Parse("9007199254740993"), 0);
        var stats = new TestStats().With("d", min: v, max: v);
        var literal = LiteralValue.Of(9007199254740992d);

        Assert.Equal(FilterResult.Unknown, Eval(Compare("d", ComparisonOperator.GreaterThan, literal), stats));
        Assert.Equal(FilterResult.Unknown, Eval(Compare("d", ComparisonOperator.Equal, literal), stats));
    }

    [Fact]
    public void OrdinaryIntegerAgainstDouble_StillPrunes()
    {
        // The cost of the rule has to stay proportional. Values inside 2^53 convert exactly, so
        // the ordinary predicate keeps its pruning -- only the values that genuinely cannot
        // round-trip give it up.
        var stats = new TestStats().With(
            "x", min: LiteralValue.Of(10L), max: LiteralValue.Of(20L), nullCount: 0);

        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Compare("x", ComparisonOperator.GreaterThan, LiteralValue.Of(25.5d)), stats));
        Assert.Equal(FilterResult.AlwaysTrue,
            Eval(Compare("x", ComparisonOperator.LessThan, LiteralValue.Of(25.5d)), stats));
        Assert.Equal(FilterResult.Unknown,
            Eval(Compare("x", ComparisonOperator.GreaterThan, LiteralValue.Of(15.5d)), stats));
    }

    [Fact]
    public void FloatAgainstDouble_StillPrunes()
    {
        // A float widens to double exactly, so nothing is given up here either. The nan_count says
        // no NaN hides above the maximum, which is what leaves the widening as the only question
        // this test is asking (#214).
        var stats = new TestStats().With(
            "f", min: LiteralValue.Of(1.5f), max: LiteralValue.Of(2.5f), nanCount: 0);

        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Compare("f", ComparisonOperator.GreaterThan, LiteralValue.Of(10d)), stats));
    }

    [Fact]
    public void ConstantComparison_KeepsTheDialectsAnswer_EvenWhenLossy()
    {
        // Folding two constants is NOT pruning: nothing is being skipped on the strength of a
        // column's range, so the answer has to be whatever the row-level evaluator produces for
        // the same two constants -- which widens them to double and calls them equal.
        //
        // Refusing the lossy answer here is not conservative, it is wrong in the dangerous
        // direction: a constant folds straight to AlwaysTrue or AlwaysFalse, so the "safe" sentinel
        // becomes AlwaysFalse and skips EVERYTHING. Review feedback on #209 caught this.
        var big = LiteralValue.Of(9007199254740993L);      // 2^53+1
        var dbl = LiteralValue.Of(9007199254740992d);

        Assert.Equal(FilterResult.AlwaysTrue, Eval(
            new ComparisonPredicate(
                new LiteralExpression(big), ComparisonOperator.Equal, new LiteralExpression(dbl)),
            new TestStats()));

        Assert.Equal(FilterResult.AlwaysFalse, Eval(
            new ComparisonPredicate(
                new LiteralExpression(big), ComparisonOperator.NotEqual, new LiteralExpression(dbl)),
            new TestStats()));

        Assert.Equal(FilterResult.AlwaysFalse, Eval(
            new ComparisonPredicate(
                new LiteralExpression(big), ComparisonOperator.GreaterThan, new LiteralExpression(dbl)),
            new TestStats()));
    }

    [Fact]
    public void NaNInTheMaximum_DoesNotSkipARowGroupThatMayMatch()
    {
        // Why the ordering matters beyond a scalar answer. A column whose maximum is NaN sits at
        // the TOP of Spark's order, so `col > 5.0` may well match. Ordering NaN at the bottom made
        // the maximum look smaller than the predicate and folded to AlwaysFalse -- the row group
        // skipped, and any NaN row lost.
        var stats = new TestStats().With(
            "g", min: LiteralValue.Of(1.0d), max: LiteralValue.Of(double.NaN), nullCount: 0);

        Assert.NotEqual(FilterResult.AlwaysFalse,
            Eval(new ComparisonPredicate(
                new UnboundReference("g"), ComparisonOperator.GreaterThan,
                new LiteralExpression(LiteralValue.Of(5.0d))), stats));

        // And a finite maximum still prunes, so the rule has not been blunted -- as long as the NaN
        // count says there is no NaN hiding behind it (#214; the nanCount: 0 is load-bearing).
        var finite = new TestStats().With(
            "h", min: LiteralValue.Of(1.0d), max: LiteralValue.Of(4.0d), nullCount: 0, nanCount: 0);
        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(new ComparisonPredicate(
                new UnboundReference("h"), ComparisonOperator.GreaterThan,
                new LiteralExpression(LiteralValue.Of(5.0d))), finite));
    }

    // ── A NaN the bounds do not mention (#214) ──
    //
    // Formats that follow Parquet's spec never write a NaN to min/max, so a file holding
    // [1.0, NaN] presents as an ordinary min = max = 1.0. Every conclusion below is checked
    // against the row those bounds do not describe.

    private static readonly LiteralValue Five = LiteralValue.Of(5.0d);
    private static readonly LiteralValue NaN = LiteralValue.Of(double.NaN);

    /// <summary>A float column whose bounds are finite and whose NaN count is not recorded.</summary>
    private static TestStats HiddenNaN(double min = 1.0, double max = 4.0, long? nullCount = 0) =>
        new TestStats().With("g",
            min: LiteralValue.Of(min), max: LiteralValue.Of(max), nullCount: nullCount);

    /// <summary>The same bounds, with the count that proves no NaN is there.</summary>
    private static TestStats NoNaN(double min = 1.0, double max = 4.0, long? nullCount = 0) =>
        new TestStats().With("g",
            min: LiteralValue.Of(min), max: LiteralValue.Of(max), nullCount: nullCount, nanCount: 0);

    [Fact]
    public void GreaterThan_HiddenNaNAboveTheMaximum_CannotPrune()
    {
        // The headline case. `NaN > 5.0` is TRUE, so a file whose maximum is 4.0 may still hold a
        // matching row. Pruning it on the strength of the maximum loses that row silently.
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.GreaterThan("g", Five), HiddenNaN()));
        Assert.Equal(FilterResult.Unknown,
            Eval(Expressions.GreaterThanOrEqual("g", Five), HiddenNaN()));

        // A recorded zero is what turns the pruning back on.
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.GreaterThan("g", Five), NoNaN()));
        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Expressions.GreaterThanOrEqual("g", Five), NoNaN()));
    }

    [Fact]
    public void LessThan_HiddenNaNIsBelowNothing_StillPrunes()
    {
        // The other direction survives untouched, which is the point of answering per operator
        // rather than refusing to prune float columns at all: `NaN < 5.0` is FALSE, so a minimum
        // above the predicate still proves the file cannot match.
        var above = HiddenNaN(min: 6.0, max: 8.0);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.LessThan("g", Five), above));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.LessThanOrEqual("g", Five), above));

        // And AlwaysTrue is the half that goes: every value being under 5.0 says nothing about a NaN.
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.LessThan("g", Five), HiddenNaN()));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.LessThan("g", Five), NoNaN()));
    }

    [Fact]
    public void GreaterThan_AlwaysTrueSurvivesAHiddenNaN()
    {
        // Mirror image: a NaN row satisfies `> 5.0` too, so an AlwaysTrue drawn from a minimum
        // above the predicate needs no NaN count.
        Assert.Equal(FilterResult.AlwaysTrue,
            Eval(Expressions.GreaterThan("g", Five), HiddenNaN(min: 6.0, max: 8.0)));
    }

    [Fact]
    public void Equal_HiddenNaNMatchesNothing_StillPrunes()
    {
        // Equality keeps its pruning, which matters -- it is the commonest predicate there is.
        // A NaN equals nothing but another NaN, so a value outside finite bounds is still absent.
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("g", Five), HiddenNaN()));

        // `g = NaN` is the mirror: the bounds cannot rule the NaN row in either, so it stays open.
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("g", NaN), HiddenNaN()));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("g", NaN), NoNaN()));

        // And `g <> NaN` is TRUE of every value the bounds describe and FALSE of the one they do
        // not, which is exactly when a definite answer has to be given up.
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.NotEqual("g", NaN), HiddenNaN()));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.NotEqual("g", NaN), NoNaN()));
    }

    [Fact]
    public void Equal_AlwaysTrueNeedsTheNaNRuledOut()
    {
        // The one equality conclusion a hidden NaN breaks: min == max == 5.0 says every value the
        // bounds cover is 5.0, and a NaN row is not covered.
        var pinned = new TestStats().With(
            "g", min: Five, max: Five, nullCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("g", Five), pinned));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.NotEqual("g", Five), pinned));

        var counted = new TestStats().With(
            "g", min: Five, max: Five, nullCount: 0, nanCount: 0);
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.Equal("g", Five), counted));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.NotEqual("g", Five), counted));
    }

    [Fact]
    public void In_HiddenNaN_PrunesUnlessTheListNamesANaN()
    {
        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Expressions.In("g", Five, LiteralValue.Of(6.0d)), HiddenNaN()));

        // ...but a NaN in the list is a value the hidden row could match.
        Assert.Equal(FilterResult.Unknown,
            Eval(Expressions.In("g", Five, NaN), HiddenNaN()));
        Assert.Equal(FilterResult.AlwaysFalse,
            Eval(Expressions.In("g", Five, NaN), NoNaN()));
    }

    [Fact]
    public void HiddenNaN_AppliesToEveryFloatWidthAndNoOthers()
    {
        // Float32 gets the same treatment as Float64...
        var f32 = new TestStats().With(
            "g", min: LiteralValue.Of(1.0f), max: LiteralValue.Of(4.0f), nullCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.GreaterThan("g", Five), f32));

        // ...and an integer column is untouched, because its order has no NaN in it. Without this
        // the guard would cost every ordinary column its pruning.
        var ints = new TestStats().With("x", min: 10, max: 20, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.GreaterThan("x", 25), ints));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.GreaterThan("x", 5), ints));
    }

    [Fact]
    public void NaNInTheMaximum_NeedsNoNaNCount()
    {
        // A format that DOES record the NaN -- Spark's Delta writer puts it in maxValues -- already
        // says everything the guard would add, so nothing is lost by not knowing a count. An all-NaN
        // column still proves `g < 5.0` cannot match.
        var allNaN = new TestStats().With("g", min: NaN, max: NaN, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.LessThan("g", Five), allNaN));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.GreaterThan("g", Five), allNaN));
    }

    // ── Inverted bounds ──
    //
    // A minimum above the maximum describes no value, so every range test would answer
    // AlwaysFalse and skip the unit. EngineeredWood before #398 wrote exactly that for a chunk of
    // decimals with both signs, or of unsigned integers either side of 2^31/2^63, so a pair the
    // wrong way round is not evidence.

    [Fact]
    public void InvertedBounds_AreUnknown_ForEveryComparison()
    {
        // As a pre-#398 file recorded -500..499: min 0 (smallest non-negative), max -1 (largest negative)
        var stats = new TestStats().With("d", min: 0m, max: -1m, nullCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("d", -250m), stats));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.LessThan("d", 0m), stats));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.GreaterThan("d", 400m), stats));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.NotEqual("d", 5m), stats));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.In("d", -250m, 7m), stats));

        // unsigned, recorded as signed: min 2^63 + 500, max 499
        var unsigned = new TestStats().With("u", min: 9_223_372_036_854_776_308UL, max: 499UL, nullCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("u", 100UL), unsigned));
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.GreaterThan("u", 9_223_372_036_854_775_808UL), unsigned));
    }

    [Fact]
    public void OrderedBounds_StillPrune()
    {
        var stats = new TestStats().With("d", min: -500m, max: 499m, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.LessThan("d", -500m), stats));
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.In("d", 600m, 700m), stats));

        // A single-value unit: min equal to max is not inverted.
        var single = new TestStats().With("d", min: 7m, max: 7m, nullCount: 0);
        Assert.Equal(FilterResult.AlwaysFalse, Eval(Expressions.Equal("d", 8m), single));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(Expressions.Equal("d", 7m), single));
    }

    [Fact]
    public void IncomparableBounds_AreNotTreatedAsInverted()
    {
        // A string minimum against a numeric maximum cannot be ordered; that is not evidence of
        // inversion, and the pair is left to the comparisons that follow, which answer Unknown.
        var stats = new TestStats().With("x", min: "b", max: 1, nullCount: 0);
        Assert.Equal(FilterResult.Unknown, Eval(Expressions.Equal("x", 5), stats));
    }

    // ── Proofs that every row is TRUE (#502 phase 5c) ──

    private static bool Proves(Predicate p, TestStats s) => StatisticsEvaluator.ProvesEveryRowTrue(p, s, Accessor);

    [Fact]
    public void Proof_ALeafWithNoNullsIsProven()
    {
        var stats = new TestStats().With("x", min: 10, max: 20, nullCount: 0, valueCount: 100);
        Assert.True(Proves(Expressions.GreaterThanOrEqual("x", 10), stats));
        Assert.True(Proves(Expressions.LessThan("x", 21), stats));
        Assert.True(Proves(Expressions.IsNotNull("x"), stats));
    }

    [Fact]
    public void Proof_NullsBlockEveryLeafButIsNull()
    {
        var stats = new TestStats().With("x", min: 10, max: 20, nullCount: 3, valueCount: 100);
        Assert.False(Proves(Expressions.GreaterThanOrEqual("x", 10), stats));
        var allNull = new TestStats().With("x", nullCount: 100, valueCount: 100);
        Assert.True(Proves(Expressions.IsNull("x"), allNull));
    }

    /// <summary>
    /// A prefix test is the leaf the evaluator answers AlwaysTrue without the null count: the proof adds it.
    /// </summary>
    [Fact]
    public void Proof_APrefixTestNeedsNoNulls()
    {
        var withNulls = new TestStats().With("s", min: "abc", max: "abd", nullCount: 3, valueCount: 100);
        var startsWith = Expressions.StartsWith("s", "ab");
        Assert.Equal(FilterResult.AlwaysTrue, Eval(startsWith, withNulls)); // the pruning answer this must not follow
        Assert.False(Proves(startsWith, withNulls));
        Assert.True(Proves(startsWith, new TestStats().With("s", min: "abc", max: "abd", nullCount: 0, valueCount: 100)));
    }

    /// <summary>
    /// The evaluator's AlwaysFalse ignores NULL rows (they are not TRUE either), so NOT of it would claim every row
    /// TRUE: <c>NOT (x &lt; 5)</c> over [10, 20] with NULLs. A proof never goes through NOT.
    /// </summary>
    [Fact]
    public void Proof_NotIsNeverProven()
    {
        var stats = new TestStats().With("x", min: 10, max: 20, nullCount: 3, valueCount: 100);
        var not = new NotPredicate(Expressions.LessThan("x", 5));
        Assert.Equal(FilterResult.AlwaysTrue, Eval(not, stats)); // the pruning answer this must not follow
        Assert.False(Proves(not, stats));
    }

    [Fact]
    public void Proof_AndNeedsEveryChildAndOrAny()
    {
        var stats = new TestStats()
            .With("x", min: 10, max: 20, nullCount: 0, valueCount: 100)
            .With("y", min: 0, max: 50, nullCount: 0, valueCount: 100);
        var provenX = Expressions.GreaterThanOrEqual("x", 10);
        var unknownY = Expressions.LessThan("y", 25);
        Assert.False(Proves(Expressions.And(provenX, unknownY), stats));
        Assert.True(Proves(Expressions.Or(unknownY, provenX), stats));
        Assert.True(Proves(Expressions.And(provenX, Expressions.LessThan("y", 51)), stats));
    }

    [Fact]
    public void Proof_OtherLeavesAreNotProven()
    {
        var stats = new TestStats().With("x", min: 10, max: 10, nullCount: 0, valueCount: 100)
            .With("s", min: "ab", max: "ab", nullCount: 0, valueCount: 100);
        Assert.False(Proves(Expressions.In("x", 10), stats));                  // IN: write =
        Assert.False(Proves(Expressions.GreaterThanOrEqual("x", 10L), stats));  // a literal of another type
        Assert.False(Proves(new ComparisonPredicate(Expressions.Lit("a"), ComparisonOperator.StartsWith, Expressions.Ref("s")), stats));
        Assert.True(Proves(Expressions.Equal("x", 10), stats));
    }

    /// <summary>
    /// #808: an INT literal over a BIGINT column is proven, as SQL types <c>id &gt;= 2500</c>: the literal widens to
    /// the column's type exactly, and Spark compares there too. Bounds still decide.
    /// </summary>
    [Fact]
    public void Proof_AnIntLiteralOverABigintColumn()
    {
        var stats = new TestStats().With("id", min: 2500L, max: 4999L, nullCount: 0, valueCount: 100);
        Assert.True(Proves(Expressions.GreaterThanOrEqual("id", 2500), stats));
        Assert.True(Proves(Expressions.LessThan("id", 5000), stats));
        Assert.True(Proves(Expressions.NotEqual("id", 100), stats));
        Assert.False(Proves(Expressions.GreaterThanOrEqual("id", 2501), stats)); // outside the bounds
        Assert.False(Proves(Expressions.LessThan("id", 4999), stats));
        Assert.True(Proves(Expressions.Equal("id", 7), new TestStats().With("id", min: 7L, max: 7L, nullCount: 0, valueCount: 3)));

        // Bounds past the INT range: the comparison is exact all the same.
        var wide = new TestStats().With("id", min: 3_000_000_000L, max: 4_000_000_000L, nullCount: 0, valueCount: 100);
        Assert.True(Proves(Expressions.GreaterThan("id", int.MaxValue), wide));
        Assert.False(Proves(Expressions.LessThan("id", int.MaxValue), wide));
    }

    /// <summary>
    /// #808: a FLOAT literal over a DOUBLE column proves exactly what the DOUBLE literal of the same value does, NaN,
    /// -0.0 and the infinities included: the widening keeps every float's value.
    /// </summary>
    [Theory]
    [InlineData(1.5f)]
    [InlineData(0.1f)]
    [InlineData(-0.0f)]
    [InlineData(0.0f)]
    [InlineData(float.NaN)]
    [InlineData(float.PositiveInfinity)]
    [InlineData(float.NegativeInfinity)]
    public void Proof_AFloatLiteralOverADoubleColumnProvesAsItsDouble(float value)
    {
        double widened = value;
        foreach (var stats in new[]
        {
            new TestStats().With("d", min: 0.0, max: 2.5, nullCount: 0, valueCount: 10),
            new TestStats().With("d", min: -0.0, max: 0.0, nullCount: 0, valueCount: 10),
            new TestStats().With("d", min: (double)0.1f, max: (double)0.1f, nullCount: 0, valueCount: 10),
            new TestStats().With("d", min: -1.0, max: double.PositiveInfinity, nullCount: 0, valueCount: 10),
        })
        {
            foreach (var op in new[]
            {
                ComparisonOperator.Equal, ComparisonOperator.NotEqual, ComparisonOperator.LessThan,
                ComparisonOperator.LessThanOrEqual, ComparisonOperator.GreaterThan, ComparisonOperator.GreaterThanOrEqual,
            })
            {
                var asFloat = new ComparisonPredicate(Expressions.Ref("d"), op, Expressions.Lit(LiteralValue.Of(value)));
                var asDouble = new ComparisonPredicate(Expressions.Ref("d"), op, Expressions.Lit(LiteralValue.Of(widened)));
                Assert.Equal(Proves(asDouble, stats), Proves(asFloat, stats));
            }
        }

        // Not vacuous: a float literal is proven somewhere.
        var bounded = new TestStats().With("d", min: 1.5, max: 2.5, nullCount: 0, valueCount: 10);
        Assert.True(Proves(Expressions.GreaterThanOrEqual("d", 1.5f), bounded));
    }

    /// <summary>#808: only those two widenings. A literal wider than the column, an unsigned one, a double over a float
    /// column or an integer over a floating one stays unproven.</summary>
    [Fact]
    public void Proof_OtherConversionsStayUnproven()
    {
        var ints = new TestStats().With("x", min: 10, max: 20, nullCount: 0, valueCount: 100);
        Assert.False(Proves(Expressions.GreaterThanOrEqual("x", 10L), ints));                     // BIGINT over INT
        var unsigned = new TestStats().With("u", min: 10UL, max: 20UL, nullCount: 0, valueCount: 100);
        Assert.False(Proves(Expressions.GreaterThanOrEqual("u", 10U), unsigned));                 // UINT over UBIGINT
        var floats = new TestStats().With("f", min: 1.5f, max: 2.5f, nullCount: 0, valueCount: 100);
        Assert.False(Proves(Expressions.GreaterThanOrEqual("f", 1.5), floats));                   // DOUBLE over FLOAT
        var doubles = new TestStats().With("d", min: 1.0, max: 2.0, nullCount: 0, valueCount: 100);
        Assert.False(Proves(Expressions.GreaterThanOrEqual("d", 1), doubles));                    // INT over DOUBLE
        var decimals = new TestStats().With("m", min: 1.50m, max: 2.50m, nullCount: 0, valueCount: 100);
        Assert.False(Proves(Expressions.GreaterThanOrEqual("m", 1), decimals));                   // INT over DECIMAL
    }
}
