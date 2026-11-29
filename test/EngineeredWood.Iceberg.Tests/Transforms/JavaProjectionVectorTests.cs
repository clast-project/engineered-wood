// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.Iceberg.Values;
using static EngineeredWood.Iceberg.Tests.Values.JavaSingleValueVectorTests;
using Shared = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.Iceberg.Tests.Transforms;

/// <summary>
/// Inclusive and strict projection against Iceberg Java 1.12's <c>Projections</c>, recorded in
/// <c>TestData/transforms/projection-vectors.json</c> by <c>ProjectionOracle.java</c>. Each case is a one-column
/// table, a spec over it and a filter; both projections must print as Java's do in the oracle's canonical form.
/// </summary>
public class JavaProjectionVectorTests
{
    private const int SourceId = 1;
    private static JsonDocument? s_vectors;

    private static JsonDocument Vectors() =>
        s_vectors ??= JsonDocument.Parse(File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "TestData", "transforms", "projection-vectors.json")));

    public static TheoryData<string> Cases()
    {
        var data = new TheoryData<string>();
        int i = 0;
        foreach (var c in Vectors().RootElement.GetProperty("cases").EnumerateArray())
        {
            string spec = string.Join("+", c.GetProperty("spec").EnumerateArray().Select(f => f[1].GetString()));
            data.Add($"{i++}: {c.GetProperty("type").GetString()} {spec} {c.GetProperty("filter").GetRawText()}");
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void ProjectionsMatchJava(string id)
    {
        var c = Vectors().RootElement.GetProperty("cases")[int.Parse(id.Substring(0, id.IndexOf(':')), CultureInfo.InvariantCulture)];
        var type = ParseType(c.GetProperty("type").GetString()!);
        var schema = new Schema(0, [new NestedField(SourceId, "x", type, IsRequired: false)]);
        int fieldId = 1000;
        var spec = new PartitionSpec(0, c.GetProperty("spec").EnumerateArray()
            .Select(f => new PartitionField(SourceId, fieldId++, f[0].GetString()!, TransformConverter.Parse(f[1].GetString())))
            .ToList());
        var filter = Filter(type, c.GetProperty("filter"));

        Assert.Equal(c.GetProperty("inclusive").GetString(), Canon(spec, type, WithoutWrapClauses(spec, type, PartitionProjection.Inclusive(filter, spec, schema))));
        Assert.Equal(c.GetProperty("strict").GetString(), Canon(spec, type, WithoutWrapClauses(spec, type, PartitionProjection.Strict(filter, spec, schema))));
    }

    /// <summary>
    /// The one place EW departs from Java on purpose. A truncate of an int or long wraps the type's lowest values
    /// into a partition near its maximum, and Java's range projections ignore that partition: inclusive
    /// <c>x &lt; v</c> skips it and loses its rows, and strict <c>x &gt; v</c> certifies it. EW adds
    /// <c>OR p = wrapped</c> and <c>AND p != wrapped</c> there (see <see cref="TruncateRangesAreSound"/>). This
    /// removes exactly those clauses so the rest compares with Java. No vector's filter names a value near the
    /// minimum, so Java's own output never holds the wrapped partition.
    /// </summary>
    private static Predicate WithoutWrapClauses(PartitionSpec spec, IcebergType source, Predicate p)
    {
        bool IsWrapClause(Predicate child, ComparisonOperator op)
        {
            if (child is not ComparisonPredicate { Left: BoundReference r, Right: LiteralExpression l } c || c.Op != op
                || source is not (IntegerType or LongType)
                || spec.Fields.Single(f => f.FieldId == r.FieldId).Transform is not TruncateTransform t)
                return false;
            var w = t.Apply(source, source is IntegerType ? LiteralValue.Of(int.MinValue) : LiteralValue.Of(long.MinValue));
            return (source is IntegerType ? w.AsInt32 > 0 : w.AsInt64 > 0) && w.Equals(l.Value);
        }

        return p switch
        {
            OrPredicate o => Shared.Or(o.Children.Where(ch => !IsWrapClause(ch, ComparisonOperator.Equal))
                .Select(ch => WithoutWrapClauses(spec, source, ch)).ToArray()),
            AndPredicate a => Shared.And(a.Children.Where(ch => !IsWrapClause(ch, ComparisonOperator.NotEqual))
                .Select(ch => WithoutWrapClauses(spec, source, ch)).ToArray()),
            _ => p,
        };
    }

    /// <summary>
    /// Soundness by brute force, independently of Java, for truncate of ints and longs at widths that wrap and
    /// widths that do not: a row matching the filter lies in a partition the inclusive projection keeps, and a
    /// partition the strict projection keeps holds only matching rows. Literals and rows sit at both ends of the
    /// type, where truncate wraps and where v +- 1 overflows.
    /// </summary>
    [Theory]
    [InlineData("int", 10)]
    [InlineData("int", 3)]
    [InlineData("int", 16)] // divides 2^31: nothing wraps
    [InlineData("int", int.MaxValue)]
    [InlineData("long", 10)]
    [InlineData("long", 7)]
    [InlineData("long", 1024)]
    public void TruncateRangesAreSound(string typeName, int width)
    {
        var type = ParseType(typeName);
        bool isInt = type is IntegerType;
        long min = isInt ? int.MinValue : long.MinValue, max = isInt ? int.MaxValue : long.MaxValue;
        long[] points = [min, min + 1, min + 2, min + 7, min + 8, min + 9, min + 10, min + width - 1,
            -11, -10, -1, 0, 1, 9, 10, max - 9, max - 1, max];
        LiteralValue Lit(long v) => isInt ? LiteralValue.Of((int)v) : LiteralValue.Of(v);

        var schema = new Schema(0, [new NestedField(SourceId, "x", type, IsRequired: false)]);
        var transform = Transform.Truncate(width);
        var spec = new PartitionSpec(0, [new PartitionField(SourceId, 1000, "x_trunc", transform)]);
        var x = new BoundReference(SourceId, "x");

        var filters = new List<Predicate>();
        foreach (long v in points)
        {
            foreach (var op in new[] { ComparisonOperator.LessThan, ComparisonOperator.LessThanOrEqual, ComparisonOperator.GreaterThan,
                         ComparisonOperator.GreaterThanOrEqual, ComparisonOperator.Equal, ComparisonOperator.NotEqual })
                filters.Add(new ComparisonPredicate(x, op, new LiteralExpression(Lit(v))));
        }
        filters.Add(new SetPredicate(x, [Lit(min), Lit(0), Lit(max)], SetOperator.In));
        filters.Add(new SetPredicate(x, [Lit(min), Lit(0), Lit(max)], SetOperator.NotIn));

        foreach (var filter in filters)
        {
            var inclusive = PartitionProjection.Inclusive(filter, spec, schema);
            var strict = PartitionProjection.Strict(filter, spec, schema);
            foreach (long row in points)
            {
                var t = transform.Apply(type, Lit(row));
                long partition = isInt ? t.AsInt32 : t.AsInt64;
                bool matches = Eval(filter, SourceId, row);
                Assert.True(!matches || Eval(inclusive, 1000, partition),
                    $"inclusive {inclusive} drops row {row} (partition {partition}) of {filter}");
                Assert.True(!Eval(strict, 1000, partition) || matches,
                    $"strict {strict} certifies partition {partition}, whose row {row} fails {filter}");
            }
        }
    }

    /// <summary>A bound predicate over one non-null integer column, evaluated exactly.</summary>
    private static bool Eval(Predicate p, int fieldId, long value)
    {
        long Of(LiteralValue v) => v.Type == LiteralValue.Kind.Int32 ? v.AsInt32 : v.AsInt64;
        switch (p)
        {
            case TruePredicate: return true;
            case FalsePredicate: return false;
            case AndPredicate a: return a.Children.All(c => Eval(c, fieldId, value));
            case OrPredicate o: return o.Children.Any(c => Eval(c, fieldId, value));
            case ComparisonPredicate { Left: BoundReference r, Right: LiteralExpression l } c when r.FieldId == fieldId:
                return c.Op switch
                {
                    ComparisonOperator.LessThan => value < Of(l.Value),
                    ComparisonOperator.LessThanOrEqual => value <= Of(l.Value),
                    ComparisonOperator.GreaterThan => value > Of(l.Value),
                    ComparisonOperator.GreaterThanOrEqual => value >= Of(l.Value),
                    ComparisonOperator.Equal => value == Of(l.Value),
                    ComparisonOperator.NotEqual => value != Of(l.Value),
                    _ => throw new InvalidOperationException(c.ToString()),
                };
            case SetPredicate { Operand: BoundReference r } s when r.FieldId == fieldId && s.TryGetLiteralValues(out var vs):
                return s.Op == SetOperator.In ? vs.Any(v => Of(v) == value) : vs.All(v => Of(v) != value);
        }

        throw new InvalidOperationException(p.ToString());
    }

    /// <summary>
    /// NOT (x IS NAN) keeps a null row in the shared evaluator (IS NAN of null is false), where x IS NOT NAN does
    /// not (it is null), so the push-down writes x IS NULL OR x IS NOT NAN.
    /// </summary>
    [Fact]
    public void NotIsNaNKeepsNulls()
    {
        var schema = new Schema(0, [new NestedField(SourceId, "x", IcebergType.Float, IsRequired: false)]);
        var spec = new PartitionSpec(0, [new PartitionField(SourceId, 1000, "x", Transform.Identity)]);
        var x = new BoundReference(SourceId, "x");
        var p = new BoundReference(1000, "x");
        var expected = Shared.Or(new UnaryPredicate(p, UnaryOperator.IsNull), new UnaryPredicate(p, UnaryOperator.IsNotNaN));
        var filter = new NotPredicate(new UnaryPredicate(x, UnaryOperator.IsNaN));

        Assert.Equal(expected, PartitionProjection.Inclusive(filter, spec, schema));
        Assert.Equal(expected, PartitionProjection.Strict(filter, spec, schema));
        // The other way round needs no rewrite: NOT (x IS NOT NAN) selects what x IS NAN selects.
        Assert.Equal(new UnaryPredicate(p, UnaryOperator.IsNaN),
            PartitionProjection.Inclusive(new NotPredicate(new UnaryPredicate(x, UnaryOperator.IsNotNaN)), spec, schema));
    }

    /// <summary>
    /// A nanosecond bound at a long's end: v + 1 past long.MaxValue (or v - 1 past MinValue) would wrap to the
    /// other end. Such a bound is trivial, so it projects to nothing rather than to a wrapped temporal bound.
    /// </summary>
    [Theory]
    [InlineData("timestamp_ns", "year", long.MaxValue, "lt_eq", "strict")]
    [InlineData("timestamp_ns", "day", long.MaxValue, "gt", "inclusive")]
    [InlineData("timestamp_ns", "hour", long.MinValue, "lt", "inclusive")]
    [InlineData("timestamp_ns", "month", long.MinValue, "gt_eq", "strict")]
    [InlineData("timestamptz_ns", "year", long.MaxValue, "lt_eq", "strict")]
    [InlineData("timestamptz_ns", "day", long.MaxValue, "gt", "inclusive")]
    [InlineData("timestamptz_ns", "hour", long.MinValue, "lt", "inclusive")]
    [InlineData("timestamptz_ns", "month", long.MinValue, "gt_eq", "strict")]
    public void ANanosecondStepPastALongProjectsToNothing(string typeName, string transform, long nanos, string op, string mode)
    {
        var type = ParseType(typeName);
        var schema = new Schema(0, [new NestedField(SourceId, "x", type, IsRequired: false)]);
        var spec = new PartitionSpec(0, [new PartitionField(SourceId, 1000, "x_t", TransformConverter.Parse(transform))]);
        var filter = new ComparisonPredicate(new BoundReference(SourceId, "x"), op switch
        {
            "lt" => ComparisonOperator.LessThan,
            "lt_eq" => ComparisonOperator.LessThanOrEqual,
            "gt" => ComparisonOperator.GreaterThan,
            _ => ComparisonOperator.GreaterThanOrEqual,
        }, new LiteralExpression(LiteralValue.TimestampNanosOf(nanos)));

        var projected = mode == "inclusive"
            ? PartitionProjection.Inclusive(filter, spec, schema)
            : PartitionProjection.Strict(filter, spec, schema);
        Assert.Equal(mode == "inclusive" ? Shared.True : Shared.False, projected);
    }

    /// <summary>
    /// A bound at the edge of a decimal's precision: stepping it by one unit leaves the type, which projects to
    /// nothing rather than throwing.
    /// </summary>
    [Theory]
    [InlineData("9999999.99", "lt_eq", "strict")]
    [InlineData("9999999.99", "gt", "inclusive")]
    [InlineData("-9999999.99", "lt", "inclusive")]
    [InlineData("-9999999.99", "gt_eq", "strict")]
    public void ADecimalStepPastThePrecisionProjectsToNothing(string text, string op, string mode)
    {
        var type = IcebergType.Decimal(9, 2);
        var schema = new Schema(0, [new NestedField(SourceId, "x", type, IsRequired: false)]);
        var spec = new PartitionSpec(0, [new PartitionField(SourceId, 1000, "x_trunc", Transform.Truncate(10))]);
        using var doc = JsonDocument.Parse(JsonSerializer.Serialize(text));
        var filter = new ComparisonPredicate(new BoundReference(SourceId, "x"), op switch
        {
            "lt" => ComparisonOperator.LessThan,
            "lt_eq" => ComparisonOperator.LessThanOrEqual,
            "gt" => ComparisonOperator.GreaterThan,
            _ => ComparisonOperator.GreaterThanOrEqual,
        }, new LiteralExpression(SingleValueJson.Parse(type, doc.RootElement)));

        var projected = mode == "inclusive"
            ? PartitionProjection.Inclusive(filter, spec, schema)
            : PartitionProjection.Strict(filter, spec, schema);
        Assert.Equal(mode == "inclusive" ? Shared.True : Shared.False, projected);
    }

    [Fact]
    public void WhatCannotBeProjectedProjectsToNothing()
    {
        var schema = new Schema(0, [new NestedField(SourceId, "x", IcebergType.Int, IsRequired: false)]);
        var spec = new PartitionSpec(0, [new PartitionField(SourceId, 1000, "x_bucket", Transform.Bucket(16))]);
        var x = new BoundReference(SourceId, "x");

        foreach (var filter in new Predicate[]
        {
            Shared.Equal(Shared.Ref("x"), Shared.Lit(LiteralValue.Of(1))),                       // unbound
            new ComparisonPredicate(x, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of("1"))), // wrong type
            new ComparisonPredicate(x, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Null)),
            new ComparisonPredicate(x, ComparisonOperator.Equal, new FunctionCall("abs", [x])),
            new ComparisonPredicate(x, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(1L << 40))), // no int
        })
        {
            Assert.Equal(Shared.True, PartitionProjection.Inclusive(filter, spec, schema));
            Assert.Equal(Shared.False, PartitionProjection.Strict(filter, spec, schema));
        }

        var unknown = new PartitionSpec(0, [new PartitionField(SourceId, 1000, "x_z", new UnknownTransform("zorder"))]);
        var eq = new ComparisonPredicate(x, ComparisonOperator.Equal, new LiteralExpression(LiteralValue.Of(1)));
        Assert.Equal(Shared.True, PartitionProjection.Inclusive(eq, unknown, schema));
        Assert.Equal(Shared.False, PartitionProjection.Strict(eq, unknown, schema));
    }

    [Fact]
    public void ALiteralOnTheLeftIsFlippedAndALongFittingAnIntIsTaken()
    {
        var schema = new Schema(0, [new NestedField(SourceId, "x", IcebergType.Int, IsRequired: false)]);
        var spec = new PartitionSpec(0, [new PartitionField(SourceId, 1000, "x", Transform.Identity)]);
        var x = new BoundReference(SourceId, "x");
        // 5 > x is x < 5.
        var flipped = new ComparisonPredicate(new LiteralExpression(LiteralValue.Of(5L)), ComparisonOperator.GreaterThan, x);
        Assert.Equal(
            new ComparisonPredicate(new BoundReference(1000, "x"), ComparisonOperator.LessThan, new LiteralExpression(LiteralValue.Of(5))),
            PartitionProjection.Inclusive(flipped, spec, schema));
    }

    // ── The filter tree, from the oracle's JSON ──

    private static Predicate Filter(IcebergType type, JsonElement node)
    {
        string op = node.GetProperty("op").GetString()!;
        var x = new BoundReference(SourceId, "x");
        Predicate Child(int i) => Filter(type, node.GetProperty("children")[i]);
        LiteralValue Value(int i)
        {
            using var doc = JsonDocument.Parse(node.GetProperty("values")[i].GetString()!);
            return SingleValueJson.Parse(type, doc.RootElement);
        }
        IReadOnlyList<LiteralValue> Values() => Enumerable.Range(0, node.GetProperty("values").GetArrayLength()).Select(Value).ToList();
        Predicate Cmp(ComparisonOperator o) => new ComparisonPredicate(x, o, new LiteralExpression(Value(0)));

        return op switch
        {
            "and" => Shared.And(Child(0), Child(1)),
            "or" => Shared.Or(Child(0), Child(1)),
            "not" => new NotPredicate(Child(0)),
            "lt" => Cmp(ComparisonOperator.LessThan),
            "lt_eq" => Cmp(ComparisonOperator.LessThanOrEqual),
            "gt" => Cmp(ComparisonOperator.GreaterThan),
            "gt_eq" => Cmp(ComparisonOperator.GreaterThanOrEqual),
            "eq" => Cmp(ComparisonOperator.Equal),
            "not_eq" => Cmp(ComparisonOperator.NotEqual),
            "starts_with" => Cmp(ComparisonOperator.StartsWith),
            "not_starts_with" => Cmp(ComparisonOperator.NotStartsWith),
            "is_null" => new UnaryPredicate(x, UnaryOperator.IsNull),
            "not_null" => new UnaryPredicate(x, UnaryOperator.IsNotNull),
            "is_nan" => new UnaryPredicate(x, UnaryOperator.IsNaN),
            "not_nan" => new UnaryPredicate(x, UnaryOperator.IsNotNaN),
            "in" => new SetPredicate(x, Values(), SetOperator.In),
            "not_in" => new SetPredicate(x, Values(), SetOperator.NotIn),
            _ => throw new InvalidOperationException(op),
        };
    }

    // ── The oracle's canonical text ──

    private static string Canon(PartitionSpec spec, IcebergType source, Predicate p)
    {
        switch (p)
        {
            case TruePredicate: return "true";
            case FalsePredicate: return "false";
            case AndPredicate a: return "and(" + string.Join(", ", a.Children.Select(ch => Canon(spec, source, ch)).OrderBy(s => s, StringComparer.Ordinal)) + ")";
            case OrPredicate o: return "or(" + string.Join(", ", o.Children.Select(ch => Canon(spec, source, ch)).OrderBy(s => s, StringComparer.Ordinal)) + ")";
            case NotPredicate n: return "not(" + Canon(spec, source, n.Child) + ")";
            case UnaryPredicate { Operand: BoundReference r } u:
                return u.Op switch
                {
                    UnaryOperator.IsNull => "is_null",
                    UnaryOperator.IsNotNull => "not_null",
                    UnaryOperator.IsNaN => "is_nan",
                    _ => "not_nan",
                } + "(" + r.Name + ")";
            case SetPredicate { Operand: BoundReference r } s:
                s.TryGetLiteralValues(out var values);
                var type = ResultType(spec, source, r);
                return (s.Op == SetOperator.In ? "in" : "not_in") + "(" + r.Name + ", ["
                    + string.Join(", ", values.Select(v => Hex(type, v)).OrderBy(h => h, StringComparer.Ordinal)) + "])";
            case ComparisonPredicate { Left: BoundReference r, Right: LiteralExpression l } c:
                string op = c.Op switch
                {
                    ComparisonOperator.LessThan => "lt",
                    ComparisonOperator.LessThanOrEqual => "lt_eq",
                    ComparisonOperator.GreaterThan => "gt",
                    ComparisonOperator.GreaterThanOrEqual => "gt_eq",
                    ComparisonOperator.Equal => "eq",
                    ComparisonOperator.NotEqual => "not_eq",
                    ComparisonOperator.StartsWith => "starts_with",
                    ComparisonOperator.NotStartsWith => "not_starts_with",
                    _ => c.Op.ToString(),
                };
                return op + "(" + r.Name + ", " + Hex(ResultType(spec, source, r), l.Value) + ")";
        }

        throw new InvalidOperationException($"Not a projected predicate: {p}");
    }

    private static IcebergType ResultType(PartitionSpec spec, IcebergType source, BoundReference r) =>
        PartitionTypes.ResultType(spec.Fields.Single(f => f.FieldId == r.FieldId).Transform, source);

    /// <summary>The binary single value, lowercase hex. A decimal is its unscaled bytes, so a truncate result one
    /// digit wider than the precision still prints.</summary>
    private static string Hex(IcebergType type, LiteralValue v) =>
        BitConverter.ToString(type is DecimalType
            ? SingleValueBinary.UnscaledBigEndian(v.AsHighPrecisionDecimal.UnscaledValue)
            : SingleValueBinary.Encode(type, v)).Replace("-", "").ToLowerInvariant();
}
