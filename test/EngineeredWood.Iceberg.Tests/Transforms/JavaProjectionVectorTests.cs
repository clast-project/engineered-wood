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

        Assert.Equal(c.GetProperty("inclusive").GetString(), Canon(spec, type, PartitionProjection.Inclusive(filter, spec, schema)));
        Assert.Equal(c.GetProperty("strict").GetString(), Canon(spec, type, PartitionProjection.Strict(filter, spec, schema)));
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
