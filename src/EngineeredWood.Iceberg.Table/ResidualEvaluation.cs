// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Values;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Data;

/// <summary>
/// A task's residual, made ready for the row evaluator, and the view of a batch it is evaluated over.
/// </summary>
/// <remarks>
/// <para>The evaluator resolves names as Spark does, case-insensitively, and refuses a name that differs from another
/// only in case. Iceberg's are case-sensitive, and a schema may hold both <c>a</c> and <c>A</c>. So the residual is
/// resolved here, against the Iceberg schema and exactly as written (the planner bound it so), and each reference is
/// rewritten to positional names (<c>c0</c>, <c>c1</c>, ... at each level of structs), which the view's columns and
/// struct fields carry.</para>
/// <para>The view also shows a <c>fixed</c> or <c>uuid</c> column, which reads as a <c>fixed_size_binary</c>, as a
/// <c>binary</c> one (the same value bytes, with offsets alongside), since Spark reads an Iceberg fixed as binary
/// and the evaluator's comparison and cast rules are Spark's. A uuid is binary to the evaluator, its 16 RFC 4122
/// bytes, so a literal compared with it becomes those bytes too. Spark reads a uuid as its canonical text, and
/// Iceberg Java binds a string literal to a UUID; the two agree on a canonical (lower-case, hyphenated) literal, and
/// so does comparing the bytes, because the canonical text orders as the unsigned bytes do. A UUID literal is taken
/// as its bytes as well. Java orders UUIDs by their signed halves (#978); the bytes order unsigned, as Spark's
/// text, Parquet's statistics and the other Iceberg engines do. Anything else compared with a uuid (another
/// spelling, another kind of literal, a prefix match, a function over it) is refused, since the engines read it
/// differently.</para>
/// <para>A <c>time</c>, <c>timestamp_ns</c> or <c>timestamptz_ns</c> column may only be tested for null: the
/// evaluator has no time values, and reads a timestamp to 100 ns ticks, which would drop or keep a row by its last
/// two digits. Spark has neither type, so there is no reference to hold an evaluation of them to yet.</para>
/// </remarks>
internal sealed class ResidualEvaluation
{
    private readonly StructType _schema;

    private ResidualEvaluation(Predicate predicate, StructType schema)
    {
        Predicate = predicate;
        _schema = schema;
    }

    /// <summary>The residual, its references positional and its uuid literals bytes.</summary>
    public Predicate Predicate { get; }

    /// <summary><paramref name="residual"/>, resolved against <paramref name="schema"/>, which must hold every path it names.</summary>
    /// <exception cref="NotSupportedException">The residual uses a column in a way that is not evaluated; see the remarks.</exception>
    public static ResidualEvaluation Create(Predicate residual, StructType schema) =>
        new(new Rewriter(schema, residual).Predicate(residual), schema);

    /// <summary>
    /// <paramref name="value"/>, an expression over the schema's columns (such as an UPDATE's assigned value), resolved
    /// as the residual is, for the evaluator to compute over <see cref="View"/>.
    /// </summary>
    /// <exception cref="UnboundReferenceException">The value names a path the schema does not have.</exception>
    /// <exception cref="NotSupportedException">The value uses a column in a way that is not evaluated; see the remarks.</exception>
    public Expression Value(Expression value)
    {
        new ExpressionBinder(path => Field(path, _schema) is { } field
            ? new BoundReference(field.Id, string.Join(".", path))
            : null).Bind(value);
        return new Rewriter(_schema, value).Value(value);
    }

    /// <summary>
    /// <paramref name="batch"/> (read as the schema says) as the evaluator sees it: positional names, and fixed and
    /// uuid columns as binary. Shares the batch's buffers, so it is used only while the batch is alive, and never
    /// disposed itself.
    /// </summary>
    public RecordBatch View(RecordBatch batch)
    {
        var fields = new List<Field>(batch.ColumnCount);
        var columns = new IArrowArray[batch.ColumnCount];
        for (int i = 0; i < batch.ColumnCount; i++)
        {
            var data = ViewData(batch.Column(i).Data, _schema.Fields[i].Type);
            fields.Add(new Field(Name(i), data.DataType, nullable: true));
            columns[i] = ArrowArrayFactory.BuildArray(data);
        }
        return new RecordBatch(new Apache.Arrow.Schema(fields, metadata: null), columns, batch.Length);
    }

    private static ArrayData ViewData(ArrayData data, IcebergType type)
    {
        switch (type)
        {
            case StructType { Fields.Count: 0 }:
                return data; // read as Arrow's null type (see IcebergArrowSchema)
            case StructType st:
            {
                // Data.Children are the unsliced children; the parent's offset still applies to them.
                var children = new ArrayData[data.Children.Length];
                var fields = new List<Field>(children.Length);
                for (int i = 0; i < children.Length; i++)
                {
                    children[i] = ViewData(data.Children[i], st.Fields[i].Type);
                    fields.Add(new Field(Name(i), children[i].DataType, nullable: true));
                }
                return new ArrayData(new A.StructType(fields), data.Length, data.NullCount, data.Offset, data.Buffers, children);
            }
            case FixedType or UuidType:
            {
                int width = ((A.FixedSizeBinaryType)data.DataType).ByteWidth;
                int count = data.Offset + data.Length;
                var offsets = new byte[checked((count + 1) * sizeof(int))];
                for (int i = 0; i <= count; i++)
                    System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(offsets.AsSpan(i * sizeof(int)), checked(i * width));
                return new ArrayData(
                    A.BinaryType.Default, data.Length, data.NullCount, data.Offset,
                    [data.Buffers[0], new ArrowBuffer(offsets), data.Buffers[1]]);
            }
            default:
                return data;
        }
    }

    private static string Name(int position) => "c" + position.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>The field <paramref name="path"/> names, through struct fields only, case-sensitively; null when there is none.</summary>
    internal static NestedField? Field(IReadOnlyList<string> path, StructType schema) => Resolve(path, schema)?.Field;

    private static (NestedField Field, List<string> Positional)? Resolve(IReadOnlyList<string> path, StructType schema)
    {
        NestedField? field = null;
        var positional = new List<string>(path.Count);
        var type = schema;
        for (int i = 0; i < path.Count; i++)
        {
            if (i > 0)
            {
                if (field!.Type is not StructType inner)
                    return null;
                type = inner;
            }
            int index = -1;
            for (int f = 0; f < type.Fields.Count; f++)
            {
                if (string.Equals(type.Fields[f].Name, path[i], StringComparison.Ordinal))
                {
                    index = f;
                    break;
                }
            }
            if (index < 0)
                return null;
            field = type.Fields[index];
            positional.Add(Name(index));
        }
        return field is null ? null : (field, positional);
    }

    private sealed class Rewriter(StructType schema, Expression residual)
    {
        public Predicate Predicate(Predicate p)
        {
            switch (p)
            {
                case TruePredicate or FalsePredicate:
                    return p;
                case AndPredicate a:
                    return new AndPredicate(a.Children.Select(Predicate).ToList());
                case OrPredicate o:
                    return new OrPredicate(o.Children.Select(Predicate).ToList());
                case NotPredicate n:
                    return new NotPredicate(Predicate(n.Child));
                case UnaryPredicate { Op: UnaryOperator.IsNull or UnaryOperator.IsNotNull } u:
                    // A null test reads validity only, which every column has.
                    return u with { Operand = u.Operand is UnboundReference r ? Reference(r, nullTest: true) : Value(u.Operand) };
                case UnaryPredicate u:
                    return u with { Operand = Value(u.Operand) };
                case ComparisonPredicate c:
                    if (c.Op is not (ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith))
                    {
                        if (IsUuid(c.Left) && c.Right is LiteralExpression right)
                            return c with { Left = Reference((UnboundReference)c.Left, uuidCompared: true), Right = UuidLiteral(right) };
                        if (IsUuid(c.Right) && c.Left is LiteralExpression left)
                            return c with { Left = UuidLiteral(left), Right = Reference((UnboundReference)c.Right, uuidCompared: true) };
                        if (IsUuid(c.Left) && IsUuid(c.Right))
                        {
                            return c with
                            {
                                Left = Reference((UnboundReference)c.Left, uuidCompared: true),
                                Right = Reference((UnboundReference)c.Right, uuidCompared: true),
                            };
                        }
                    }
                    return c with { Left = Value(c.Left), Right = Value(c.Right) };
                case SetPredicate s when IsUuid(s.Operand):
                    return s with
                    {
                        Operand = Reference((UnboundReference)s.Operand, uuidCompared: true),
                        Values = s.Values.Select(v => v is LiteralExpression l ? UuidLiteral(l) : throw Refusal()).ToList(),
                    };
                case SetPredicate s:
                    return s with { Operand = Value(s.Operand), Values = s.Values.Select(Value).ToList() };
                default:
                    throw Refusal();
            }
        }

        public Expression Value(Expression e) => e switch
        {
            UnboundReference r => Reference(r),
            LiteralExpression => e,
            FunctionCall f => f with { Arguments = f.Arguments.Select(Value).ToList() },
            Predicate p => Predicate(p),
            _ => throw Refusal(),
        };

        private UnboundReference Reference(UnboundReference r, bool nullTest = false, bool uuidCompared = false)
        {
            var resolved = Resolve(r.NameParts, schema)
                ?? throw new InvalidOperationException($"The residual's '{r.Name}' was checked against the schema to read.");
            switch (resolved.Field.Type)
            {
                case UuidType when !nullTest && !uuidCompared:
                case TimeType or TimestampNsType or TimestamptzNsType when !nullTest:
                    throw Refusal();
            }
            return UnboundReference.FromParts(resolved.Positional);
        }

        private bool IsUuid(Expression e) =>
            e is UnboundReference r && Resolve(r.NameParts, schema)?.Field.Type is UuidType;

        private Expression UuidLiteral(LiteralExpression literal)
        {
            var value = literal.Value;
            if (value.IsNull)
                return literal;
            if (value.Type == LiteralValue.Kind.Guid)
                return new LiteralExpression(LiteralValue.Of(SingleValueBinary.UuidBytes(value.AsGuid)));
            if (value.Type == LiteralValue.Kind.String && IsCanonical(value.AsString) && Guid.TryParse(value.AsString, out var g))
                return new LiteralExpression(LiteralValue.Of(SingleValueBinary.UuidBytes(g)));
            throw Refusal();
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

        private NotSupportedException Refusal() => new(
            $"{residual} is not evaluated: it compares a uuid column other than with a canonical UUID " +
            "literal (lower-case, hyphenated) or a UUID, or uses a time, timestamp_ns or timestamptz_ns column other " +
            "than in a null test, or holds an expression the reader does not evaluate.");
    }
}
