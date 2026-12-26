// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Numerics;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Planning;

/// <summary>
/// The schema a scan reads with, indexed for binding a filter and for reading file metrics by field id.
/// </summary>
/// <remarks>
/// <para>A filter binds by path, case-sensitively, as Iceberg Java's scans do by default. A path walks struct
/// fields only: a field inside a list or map has no single value per row, so it is not a column a row filter
/// can name (Java refuses it too, having no accessor for it). A struct, list or map column itself binds
/// (<c>st IS NULL</c>), as it does in Java, but has no metrics, so it never prunes a file. A path the schema
/// does not have is refused with
/// <see cref="UnboundReferenceException"/>, as Java refuses it with a <c>ValidationException</c>: the
/// corpus's time-travel captures show Java refusing a column the snapshot's schema does not have yet.</para>
/// <para>The shared <see cref="StatisticsEvaluator"/> hands an accessor a bound reference's
/// <see cref="BoundReference.Name"/>, not its id, so every bindable field gets a name of its own: its full
/// dotted name, which Iceberg requires to be unique. A schema that breaks that rule (a top-level column named
/// <c>s.x</c> beside struct <c>s</c>'s field <c>x</c>) still binds each path to its own field, and the fields
/// whose full names collide get an alias, <c>s.x#id</c> (with more <c>#</c>s until it is unused), so neither can
/// read the other's metrics (#771).</para>
/// </remarks>
internal sealed class ScanSchema
{
    private readonly Dictionary<int, (string Name, PrimitiveType? Type)> _byId = new();
    private readonly Dictionary<string, int> _byName = new(StringComparer.Ordinal);

    public ScanSchema(Schema schema)
    {
        Schema = schema;
        var fullNames = new List<(int Id, string FullName, PrimitiveType? Type)>();
        Collect(schema.Fields, prefix: null);

        // An alias must not take a name some other field has, or one an earlier alias took: a top-level column
        // may be named "s.x#12" too.
        var taken = new HashSet<string>(fullNames.Select(f => f.FullName), StringComparer.Ordinal);
        var collisions = new HashSet<string>(
            fullNames.GroupBy(f => f.FullName, StringComparer.Ordinal).Where(g => g.Count() > 1).Select(g => g.Key),
            StringComparer.Ordinal);
        foreach (var (id, fullName, type) in fullNames)
        {
            string name = fullName;
            if (collisions.Contains(fullName))
            {
                name = fullName + "#" + id.ToString(System.Globalization.CultureInfo.InvariantCulture);
                while (!taken.Add(name))
                    name += "#";
            }
            _byId[id] = (name, type);
            _byName[name] = id;
        }

        BoundTypes = ManifestValues.BoundColumnTypes(schema);
        Accessor = new IcebergStatisticsAccessor(this);

        void Collect(IReadOnlyList<NestedField> fields, string? prefix)
        {
            foreach (var field in fields)
            {
                string fullName = prefix is null ? field.Name : prefix + "." + field.Name;
                // Every struct-reachable field binds; only a primitive one has metrics. Nothing inside a list or
                // a map is a row filter's column.
                fullNames.Add((field.Id, fullName, field.Type as PrimitiveType));
                if (field.Type is StructType s)
                    Collect(s.Fields, fullName);
            }
        }
    }

    /// <summary>The schema itself.</summary>
    public Schema Schema { get; }

    /// <summary>
    /// The columns whose raw bounds planning decodes, by field id (see
    /// <see cref="ManifestValues.BoundColumnTypes"/>).
    /// </summary>
    public IReadOnlyDictionary<int, PrimitiveType> BoundTypes { get; }

    /// <summary>Reads a data file's metrics for the shared evaluator.</summary>
    public IcebergStatisticsAccessor Accessor { get; }

    /// <summary>
    /// <paramref name="filter"/> with every column reference bound to its field. Throws
    /// <see cref="UnboundReferenceException"/> for a path or field id the schema does not have, and
    /// <see cref="ArgumentException"/> for a bound reference whose name is not its field's (see
    /// <see cref="BoundReferences"/>).
    /// </summary>
    /// <remarks>
    /// The bound filter is for pruning, so a literal compared with a column of another type is converted to the
    /// column's type where Iceberg Java's binding and Spark's cast read it alike (see <see cref="ConvertLiteral"/>),
    /// and is left as it is otherwise, which prunes nothing. A reference the caller bound is given the name the
    /// accessor keys its field's metrics on, as a path is.
    /// </remarks>
    public Predicate Bind(Predicate filter)
    {
        if (filter is TruePredicate)
            return filter;
        var schema = Schema.AsStruct();
        var checkedFilter = BoundReferences.Map(filter, r =>
        {
            BoundReferences.Resolve(r, schema);
            return new BoundReference(r.FieldId, _byId[r.FieldId].Name);
        });
        return ConvertLiterals(new ExpressionBinder(Resolve).Bind(checkedFilter));
    }

    private Predicate ConvertLiterals(Predicate p) => p switch
    {
        AndPredicate a => new AndPredicate(a.Children.Select(ConvertLiterals).ToList()),
        OrPredicate o => new OrPredicate(o.Children.Select(ConvertLiterals).ToList()),
        NotPredicate n => new NotPredicate(ConvertLiterals(n.Child)),
        ComparisonPredicate { Left: BoundReference r, Right: LiteralExpression l } c
            when c.Op is not (ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith)
            && ConvertLiteral(r, l.Value) is { } v => c with { Right = new LiteralExpression(v) },
        ComparisonPredicate { Left: LiteralExpression l, Right: BoundReference r } c
            when c.Op is not (ComparisonOperator.StartsWith or ComparisonOperator.NotStartsWith)
            && ConvertLiteral(r, l.Value) is { } v => c with { Left = new LiteralExpression(v) },
        _ => p,
    };

    /// <summary>
    /// <paramref name="literal"/> as a value of <paramref name="column"/>'s type, where the conversion is exact
    /// and Iceberg Java's binding and Spark's comparison read it alike; null otherwise, and for a literal that is
    /// already of a kind the column's values compare with.
    /// </summary>
    /// <remarks>
    /// <list type="bullet">
    /// <item>A string against a date: <c>yyyy-MM-dd</c> only. Spark's cast also reads a bare year, a one-digit
    /// month and surrounding blanks, which Java's ISO parser refuses.</item>
    /// <item>A string against a <c>timestamp</c>: an ISO local date-time with no offset; against a
    /// <c>timestamptz</c>, one whose offset is zero. Spark reads a missing offset in the session's zone.</item>
    /// <item>A string against a <c>uuid</c>: canonical text only (lower-case, hyphenated), which orders as the UUID's
    /// unsigned bytes do. Spark compares the text and Java parses it, so any other text can match in one only.</item>
    /// <item>A decimal against a float or double: Spark compares the two as doubles, so a decimal a double holds
    /// exactly becomes that double.</item>
    /// </list>
    /// Comparisons only: an <c>IN</c> list is coerced to a common type by other rules.
    /// </remarks>
    private LiteralValue? ConvertLiteral(BoundReference column, LiteralValue literal)
    {
        if (literal.IsNull || !_byId.TryGetValue(column.FieldId, out var field) || field.Type is not { } type)
            return null;
        switch (type)
        {
            case DateType when literal.Type == LiteralValue.Kind.String:
            {
                string text = literal.AsString;
                return text.Length == 10 && text[4] == '-' && text[7] == '-'
                    && IsoTemporalText.TryParseDate(text, out long days)
                    && IcebergLiterals.TryDateLiteral(days, out var date)
                        ? date
                        : (LiteralValue?)null;
            }
            case TimestampType or TimestamptzType when literal.Type == LiteralValue.Kind.String:
            {
                string text = literal.AsString;
                var wanted = type is TimestampType ? IsoTemporalText.Offset.None : IsoTemporalText.Offset.Zero;
                // Only what both grammars read alike: java.time also takes a lower-case t or z and an offset right
                // after the minutes, which Spark's cast refuses, and Spark keeps at most six fractional digits.
                if (!StrictTimestamp.IsMatch(text)
                    || !IsoTemporalText.TryParseTimestamp(text, out long days, out long nanos, out var offset)
                    || offset != wanted || nanos % 1000 != 0)
                    return null;
                return IcebergLiterals.TryMicrosLiteral(days * 86_400_000_000L + nanos / 1000, out var ts) ? ts : (LiteralValue?)null;
            }
            case UuidType when literal.Type == LiteralValue.Kind.String:
                return SingleValueBinary.TryParseCanonicalUuid(literal.AsString, out var uuid)
                    ? LiteralValue.Of(uuid)
                    : (LiteralValue?)null;
            case FloatType or DoubleType when literal.Type is LiteralValue.Kind.Decimal or LiteralValue.Kind.HighPrecisionDecimal:
            {
                var (unscaled, scale) = literal.Type == LiteralValue.Kind.Decimal
                    ? Unscaled(literal.AsDecimal)
                    : literal.AsHighPrecisionDecimal;
                if (ExactDouble(unscaled, scale) is not { } d)
                    return null;
                // A float column's partition values are floats, which a float literal projects onto.
                return type is FloatType && (double)(float)d == d ? LiteralValue.Of((float)d) : LiteralValue.Of(d);
            }
        }
        return null;
    }

    private static readonly System.Text.RegularExpressions.Regex StrictTimestamp = new(
        @"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})?\z",
        System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    private static (BigInteger Unscaled, int Scale) Unscaled(decimal value)
    {
        int[] bits = decimal.GetBits(value);
        var magnitude = new BigInteger((uint)bits[0]) | (new BigInteger((uint)bits[1]) << 32) | (new BigInteger((uint)bits[2]) << 64);
        return (bits[3] < 0 ? -magnitude : magnitude, (bits[3] >> 16) & 0xFF);
    }

    /// <summary>The double equal to <c>unscaled / 10^scale</c>, or null when no double is.</summary>
    private static double? ExactDouble(BigInteger unscaled, int scale)
    {
        if (scale < 0 || scale > 400)
            return null;
        // Round to a double, then check the rounding was exact in integer arithmetic: d = m * 2^e.
        double d = (double)unscaled / Math.Pow(10, scale);
        if (double.IsNaN(d) || double.IsInfinity(d))
            return null;
        if (d == 0)
            return unscaled.IsZero ? 0.0 : null;
        long bits = BitConverter.DoubleToInt64Bits(d);
        int exponent = (int)((bits >> 52) & 0x7FF);
        long mantissa = bits & 0xF_FFFF_FFFF_FFFFL;
        if (exponent == 0)
            exponent++;
        else
            mantissa |= 1L << 52;
        exponent -= 1075;
        var m = new BigInteger(bits < 0 ? -mantissa : mantissa);
        var pow10 = BigInteger.Pow(10, scale);
        bool equal = exponent >= 0
            ? m * BigInteger.Pow(2, exponent) * pow10 == unscaled
            : m * pow10 == unscaled * BigInteger.Pow(2, -exponent);
        return equal ? d : null;
    }

    /// <summary>
    /// The primitive field an accessor is handed for <paramref name="column"/>, the bound name. False for a
    /// struct, list or map column, which has no metrics.
    /// </summary>
    public bool TryGetField(IReadOnlyList<string> column, out int fieldId, out PrimitiveType type)
    {
        if (column.Count == 1 && _byName.TryGetValue(column[0], out fieldId) && _byId[fieldId].Type is { } primitive)
        {
            type = primitive;
            return true;
        }
        fieldId = 0;
        type = null!;
        return false;
    }

    private BoundReference? Resolve(IReadOnlyList<string> path)
    {
        IReadOnlyList<NestedField> fields = Schema.Fields;
        NestedField? field = null;
        for (int i = 0; i < path.Count; i++)
        {
            field = null;
            foreach (var f in fields)
            {
                if (string.Equals(f.Name, path[i], StringComparison.Ordinal))
                {
                    field = f;
                    break;
                }
            }
            if (field is null)
                return null;
            if (i < path.Count - 1)
            {
                if (field.Type is not StructType s)
                    return null;
                fields = s.Fields;
            }
        }

        return field is not null && _byId.TryGetValue(field.Id, out var bound)
            ? new BoundReference(field.Id, bound.Name)
            : null;
    }
}

/// <summary>
/// Adapts a <see cref="DataFile"/>'s metrics for the shared <see cref="StatisticsEvaluator"/>, which hands
/// it a bound reference's name; <see cref="ScanSchema"/> gives each field a name of its own.
/// </summary>
internal sealed class IcebergStatisticsAccessor
    : IStatisticsAccessor<DataFile>, INanCountAccessor<DataFile>, IVariantStatisticsAccessor<DataFile>
{
    private readonly ScanSchema _schema;

    public IcebergStatisticsAccessor(ScanSchema schema)
    {
        _schema = schema;
    }

    public LiteralValue? GetMinValue(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.ColumnLowerBounds is { } b && b.TryGetValue(id, out var v)
            ? v : (LiteralValue?)null;

    public LiteralValue? GetMaxValue(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.ColumnUpperBounds is { } b && b.TryGetValue(id, out var v)
            ? v : (LiteralValue?)null;

    public long? GetNullCount(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.NullValueCounts is { } c && c.TryGetValue(id, out long n)
            ? n : null;

    public long? GetNanCount(DataFile stats, IReadOnlyList<string> column) =>
        _schema.TryGetField(column, out int id, out _) && stats.NanValueCounts is { } c && c.TryGetValue(id, out long n)
            ? n : null;

    /// <summary>
    /// The column's value count, which Iceberg defines as every value, null and NaN ones included (spec field 109,
    /// <c>value_counts</c>), as the shared evaluator wants it. Without one, the record count: every bindable column
    /// is reached through structs only, so it has exactly one value, possibly null, per row.
    /// </summary>
    public long? GetValueCount(DataFile stats, IReadOnlyList<string> column)
    {
        if (!_schema.TryGetField(column, out int id, out _))
            return null;
        return stats.ValueCounts is { } c && c.TryGetValue(id, out long n) ? n : stats.RecordCount;
    }

    // Iceberg truncates string and binary bounds (the default metrics mode is truncate(16)): a truncated
    // lower bound is a prefix and an upper bound is rounded up, so both still bound the values, but neither is
    // a value.
    public bool IsMinExact(DataFile stats, IReadOnlyList<string> column) => !MayBeTruncated(column);

    public bool IsMaxExact(DataFile stats, IReadOnlyList<string> column) => !MayBeTruncated(column);

    private bool MayBeTruncated(IReadOnlyList<string> column) =>
        !_schema.TryGetField(column, out _, out var type) || type is StringType or BinaryType or FixedType;

    /// <summary>
    /// Statistics for <c>variant_get(v, path, type)</c> on a <c>variant</c> column, from the column's bounds: objects
    /// keyed by normalized path (<c>$['a']['b']</c>, <c>$</c> for the root), each value the path's bound (see
    /// <see cref="VariantBounds"/>).
    /// </summary>
    /// <remarks>
    /// <para>Sound because of what the spec lets a writer bound: a path's bounds hold for every non-null value at the
    /// path, and a path holding values of more than one Variant type gets none (Java 1.12 bounds a shredded path only
    /// when its residual <c>value</c> column is null throughout). Every other row is one where the path is missing, a
    /// value on the way is not an object, or the variant is null, and <c>variant_get</c> answers NULL for all of them.
    /// So the bounds hold for every row whose result is not NULL, provided the bound's type converts to the target
    /// type exactly (<see cref="VariantBound.ToLiteral"/>), which also means no row between them fails to
    /// convert.</para>
    /// <para>A path through an array element has no key (a fields-only path is needed), and the target types
    /// <c>variant</c> and <c>binary</c> get nothing. A string bound may be truncated, as a string column's is, so it
    /// is never exact. A float or double bound may leave out a NaN (parquet-mr ignores one after a chunk's first value),
    /// and there is no NaN count for a path; this accessor gives none, so the evaluator keeps only the answers a NaN row
    /// would not change.</para>
    /// </remarks>
    public IStatisticsAccessor<DataFile>? ForVariantGet(VariantGetCall call)
    {
        if (!_schema.TryGetField(call.Column.NameParts, out int fieldId, out var type) || type is not VariantType
            || !call.Path.IsFieldsOnly || call.TargetType is VariantGetCall.VariantTypeName or "binary"
            || VariantBounds.NormalizedPath(call.Path.Segments.Select(s => s.Key!)) is not { } key)
        {
            return null;
        }

        return new VariantPathStatisticsAccessor(fieldId, key, call.TargetType);
    }
}

/// <summary>The statistics of one <c>variant_get</c> result (see <see cref="IcebergStatisticsAccessor.ForVariantGet"/>).</summary>
internal sealed class VariantPathStatisticsAccessor(int fieldId, string key, string targetType) : IStatisticsAccessor<DataFile>
{
    public LiteralValue? GetMinValue(DataFile stats, IReadOnlyList<string> column) => Bound(stats.LowerBounds);

    public LiteralValue? GetMaxValue(DataFile stats, IReadOnlyList<string> column) => Bound(stats.UpperBounds);

    private LiteralValue? Bound(IReadOnlyDictionary<int, byte[]>? bounds) =>
        bounds is not null && bounds.TryGetValue(fieldId, out byte[]? bytes) && VariantBounds.TryGetBound(bytes, key, out var bound)
            ? bound.ToLiteral(targetType)
            : null;

    // The result is NULL in at least the rows where the variant is, and in an unknown number more (a missing path),
    // so the count is known only when the column is null throughout.
    public long? GetNullCount(DataFile stats, IReadOnlyList<string> column) =>
        stats.NullValueCounts is { } nulls && nulls.TryGetValue(fieldId, out long n) && n == GetValueCount(stats, column)
            ? n
            : null;

    public long? GetValueCount(DataFile stats, IReadOnlyList<string> column) =>
        stats.ValueCounts is { } c && c.TryGetValue(fieldId, out long n) ? n : stats.RecordCount;

    public bool IsMinExact(DataFile stats, IReadOnlyList<string> column) => targetType != "string";

    public bool IsMaxExact(DataFile stats, IReadOnlyList<string> column) => targetType != "string";
}
