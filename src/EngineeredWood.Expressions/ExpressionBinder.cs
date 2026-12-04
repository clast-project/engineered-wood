// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Expressions;

/// <summary>
/// Walks an <see cref="Expression"/> tree and resolves
/// <see cref="UnboundReference"/> nodes to <see cref="BoundReference"/> using
/// a caller-provided name-to-field-id resolver.
/// </summary>
/// <remarks>
/// Format libraries provide the resolver from their own schema representation
/// (Iceberg field IDs, Parquet column indexes, Delta column mapping IDs,
/// etc.). The binder itself contains no schema-specific logic.
///
/// Binding is opt-in: formats whose evaluators work directly on column names
/// (Parquet, Delta, ORC) need not bind. Iceberg requires bound references for
/// manifest evaluation because stats are keyed by field ID.
/// </remarks>
public sealed class ExpressionBinder
{
    private readonly Func<UnboundReference, BoundReference?> _resolver;
    private readonly bool _allowUnresolved;

    /// <summary>
    /// Creates a binder backed by a resolver function. The resolver returns
    /// null for names not present in the schema.
    /// </summary>
    /// <param name="resolver">
    /// Maps a top-level column's name to its field ID. Only a one-part reference is offered to it: a reference
    /// to a struct's field (<see cref="UnboundReference.NameParts"/> longer than one) is left unresolved.
    /// </param>
    /// <param name="allowUnresolved">
    /// When true, references that the resolver returns null for are left as
    /// <see cref="UnboundReference"/> rather than throwing. Default: false.
    /// </param>
    public ExpressionBinder(Func<string, int?> resolver, bool allowUnresolved = false)
    {
        if (resolver is null)
            throw new ArgumentNullException(nameof(resolver));
        // The resolver maps a top-level column's name. A struct field's path is not one, though its dotted Name
        // may spell a top-level column's (#771), so it is never offered.
        _resolver = u => u.NameParts.Count == 1 && resolver(u.Name) is { } id ? new BoundReference(id, u.Name) : null;
        _allowUnresolved = allowUnresolved;
    }

    /// <summary>
    /// Creates a binder backed by a path resolver, for a schema whose struct fields have ids of their own.
    /// </summary>
    /// <param name="resolver">
    /// Maps a reference's path (<see cref="UnboundReference.NameParts"/>, never its dotted
    /// <see cref="UnboundReference.Name"/>) to the reference it binds to, or returns null for a path the schema
    /// does not have. The resolver chooses the bound reference's <see cref="BoundReference.Name"/>.
    /// </param>
    /// <param name="allowUnresolved">
    /// When true, references that the resolver returns null for are left as
    /// <see cref="UnboundReference"/> rather than throwing. Default: false.
    /// </param>
    public ExpressionBinder(Func<IReadOnlyList<string>, BoundReference?> resolver, bool allowUnresolved = false)
    {
        if (resolver is null)
            throw new ArgumentNullException(nameof(resolver));
        _resolver = u => resolver(u.NameParts);
        _allowUnresolved = allowUnresolved;
    }

    /// <summary>
    /// Creates a binder backed by a name-to-field-id dictionary.
    /// </summary>
    public ExpressionBinder(
        IReadOnlyDictionary<string, int> nameToFieldId,
        bool allowUnresolved = false)
        : this(name => nameToFieldId.TryGetValue(name, out int id) ? id : null,
               allowUnresolved)
    {
    }

    /// <summary>
    /// Binds an expression, recursively replacing <see cref="UnboundReference"/>
    /// nodes with <see cref="BoundReference"/>.
    /// </summary>
    /// <exception cref="UnboundReferenceException">
    /// When a reference cannot be resolved and <c>allowUnresolved</c> is false.
    /// </exception>
    public Expression Bind(Expression expression)
    {
        return BindExpression(expression);
    }

    /// <summary>
    /// Binds a predicate. Same semantics as <see cref="Bind(Expression)"/>.
    /// </summary>
    /// <exception cref="UnboundReferenceException">
    /// When a reference cannot be resolved and <c>allowUnresolved</c> is false.
    /// </exception>
    public Predicate Bind(Predicate predicate)
    {
        return BindPredicate(predicate);
    }

    /// <summary>Binds every member of a list, returning the original when none moved.</summary>
    /// <remarks>
    /// Identity tells the caller whether to rebuild its node, so a bind that changes nothing
    /// allocates nothing.
    /// </remarks>
    private IReadOnlyList<Expression> BindAll(IReadOnlyList<Expression> expressions)
    {
        Expression[]? bound = null;
        for (var i = 0; i < expressions.Count; i++)
        {
            var member = BindExpression(expressions[i]);
            if (ReferenceEquals(member, expressions[i]) && bound is null)
                continue;

            if (bound is null)
            {
                bound = new Expression[expressions.Count];
                for (var j = 0; j < i; j++) bound[j] = expressions[j];
            }

            bound[i] = member;
        }

        return bound ?? expressions;
    }

    private Expression BindExpression(Expression expression)
    {
        switch (expression)
        {
            case UnboundReference u:
                if (_resolver(u) is { } bound)
                    return bound;
                if (_allowUnresolved)
                    return u;
                throw new UnboundReferenceException(u.Name);

            case BoundReference:
            case LiteralExpression:
                return expression;

            case FunctionCall fc:
                return BindFunctionCall(fc);

            case Predicate p:
                return BindPredicate(p);

            default:
                return expression;
        }
    }

    private Predicate BindPredicate(Predicate predicate)
    {
        switch (predicate)
        {
            case TruePredicate:
            case FalsePredicate:
                return predicate;

            case AndPredicate and:
                return BindAnd(and);

            case OrPredicate or:
                return BindOr(or);

            case NotPredicate not:
                return new NotPredicate(BindPredicate(not.Child));

            case ComparisonPredicate cmp:
                var left = BindExpression(cmp.Left);
                var right = BindExpression(cmp.Right);
                return ReferenceEquals(left, cmp.Left) && ReferenceEquals(right, cmp.Right)
                    ? cmp
                    : new ComparisonPredicate(left, cmp.Op, right);

            case UnaryPredicate unary:
                var operand = BindExpression(unary.Operand);
                return ReferenceEquals(operand, unary.Operand)
                    ? unary
                    : new UnaryPredicate(operand, unary.Op);

            case SetPredicate set:
                var setOperand = BindExpression(set.Operand);
                var setValues = BindAll(set.Values);
                return ReferenceEquals(setOperand, set.Operand)
                    && ReferenceEquals(setValues, set.Values)
                        ? set
                        : new SetPredicate(setOperand, setValues, set.Op);

            default:
                return predicate;
        }
    }

    private FunctionCall BindFunctionCall(FunctionCall fc)
    {
        Expression[]? bound = null;
        for (int i = 0; i < fc.Arguments.Count; i++)
        {
            var b = BindExpression(fc.Arguments[i]);
            if (bound is null)
            {
                if (!ReferenceEquals(b, fc.Arguments[i]))
                {
                    bound = new Expression[fc.Arguments.Count];
                    for (int j = 0; j < i; j++)
                        bound[j] = fc.Arguments[j];
                    bound[i] = b;
                }
            }
            else
            {
                bound[i] = b;
            }
        }

        return bound is null ? fc : new FunctionCall(fc.Name, bound);
    }

    private Predicate BindAnd(AndPredicate and)
    {
        Predicate[]? bound = null;
        for (int i = 0; i < and.Children.Count; i++)
        {
            var b = BindPredicate(and.Children[i]);
            if (bound is null)
            {
                if (!ReferenceEquals(b, and.Children[i]))
                {
                    bound = new Predicate[and.Children.Count];
                    for (int j = 0; j < i; j++)
                        bound[j] = and.Children[j];
                    bound[i] = b;
                }
            }
            else
            {
                bound[i] = b;
            }
        }

        return bound is null ? and : new AndPredicate(bound);
    }

    private Predicate BindOr(OrPredicate or)
    {
        Predicate[]? bound = null;
        for (int i = 0; i < or.Children.Count; i++)
        {
            var b = BindPredicate(or.Children[i]);
            if (bound is null)
            {
                if (!ReferenceEquals(b, or.Children[i]))
                {
                    bound = new Predicate[or.Children.Count];
                    for (int j = 0; j < i; j++)
                        bound[j] = or.Children[j];
                    bound[i] = b;
                }
            }
            else
            {
                bound[i] = b;
            }
        }

        return bound is null ? or : new OrPredicate(bound);
    }
}

/// <summary>
/// Thrown when an <see cref="ExpressionBinder"/> cannot resolve a reference
/// against the supplied schema.
/// </summary>
public sealed class UnboundReferenceException : Exception
{
    public string Name { get; }

    public UnboundReferenceException(string name)
        : base($"Cannot resolve column reference '{name}'.")
    {
        Name = name;
    }

    /// <summary>A reference that cannot be resolved, with a message saying why.</summary>
    /// <param name="name">The reference as written (a bound reference's <c>name#id</c>).</param>
    /// <param name="message">Why it cannot be resolved.</param>
    public UnboundReferenceException(string name, string message)
        : base(message)
    {
        Name = name;
    }
}
