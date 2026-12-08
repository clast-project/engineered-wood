// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using EngineeredWood.TableFormat;

namespace EngineeredWood.Iceberg.Tests.DmlFuzz;

// The differential DML fuzz test's plan (#1109): a random sequence of appends, DELETEs, UPDATEs and MERGEs over one
// table (id long, s string, part int, n long), each run by EW or by Spark, and the rows the table must hold after
// each. Everything here is a pure function of the seed: which engine runs a step does not change what the step does,
// so the expected rows come from an in-memory model, not from either engine.
//
// Filters, conditions and values are a small expression language with two renderings: Spark SQL (the MERGE aliases
// are t and s) and the same text with the aliases EW's MERGE takes (target and source), which EW's SparkSqlParser
// turns into its own expressions. Both engines therefore run the same expression, and the model evaluates it with
// SQL's three-valued logic.
//
// What the generator keeps out, because EW and Spark differ there on purpose (doc/known-issues.md, Iceberg):
// - Duplicate source keys. With a matched clause both engines refuse them (MergeCardinalityException /
//   MERGE_CARDINALITY_VIOLATION), and with only not-matched-by-source clauses "Spark's copy-on-write writes a
//   target row twice when duplicate source keys match it" (#1108's entry). Every MERGE source has unique keys.
// - Clock words and timestamp columns: "a value cannot yet be stored in a timestamp (without zone) column by
//   conversion" (#1107's entry, Limits). The table has no timestamp column and no value reads the clock.
// - Schema evolution in MERGE (#1121), nested columns, and assigning a key column: none are generated.
// - Overflow: values stay small, so no ANSI store assignment overflows.
// - Negation in the filter of a DELETE or UPDATE that Spark runs (#1124): Spark's metadata-only DELETE treats
//   NULL <> x and NULL NOT IN (...) as true when it proves a file matches whole (a NULL partition value, or a
//   column that holds only NULLs), and drops rows SQL keeps. Its merge-on-read UPDATE, like its SELECT, matches a
//   NULL partition value for a filter on the partition column alone that holds <> under an OR (part = 2 OR
//   part <> 3), because Spark does not evaluate that filter again after the scan. EW keeps and skips those rows.
//   Spark's DELETE and UPDATE filters have no <> and no NOT; EW's DELETEs and UPDATEs, and every MERGE, still use
//   both. Spark's MERGE clause conditions were measured correct with <> under an OR, in both modes.

/// <summary>Who runs a step.</summary>
internal enum FuzzEngine { Ew, Spark }

internal enum FuzzCommand { Append, Delete, Update, Merge }

/// <summary>The kind of MERGE: matched and not-matched clauses, any with not-matched-by-source clauses, only
/// not-matched clauses, or one unconditional matched DELETE.</summary>
internal enum MergeShape { None, Full, BySource, InsertOnly, DeleteOnly }

internal enum ClauseKind { Matched, NotMatched, NotMatchedBySource }

internal enum ClauseAction { Delete, UpdateSet, UpdateStar, InsertStar, InsertValues }

/// <summary>Whose column an expression names: the row a DELETE or UPDATE filters, or a MERGE's target or source.</summary>
internal enum Side { Bare, Target, Source }

/// <summary>A row of the fuzz table.</summary>
internal sealed record FuzzRow(long Id, string? S, int? Part, long? N)
{
    public object? Get(string column) => column switch
    {
        "id" => Id,
        "s" => S,
        "part" => Part is { } p ? (long)p : null,
        "n" => N,
        _ => throw new ArgumentOutOfRangeException(nameof(column), column, null),
    };

    public FuzzRow With(string column, object? value) => column switch
    {
        "s" => this with { S = (string?)value },
        "part" => this with { Part = value is null ? null : checked((int)(long)value) },
        "n" => this with { N = (long?)value },
        _ => throw new ArgumentOutOfRangeException(nameof(column), column, null),
    };

    public override string ToString() =>
        string.Format(CultureInfo.InvariantCulture, "({0}, {1}, {2}, {3})", Id, S is null ? "NULL" : "'" + S + "'",
            Part?.ToString(CultureInfo.InvariantCulture) ?? "NULL", N?.ToString(CultureInfo.InvariantCulture) ?? "NULL");
}

// --- the expression language ---

internal abstract record FuzzValue
{
    /// <summary>The expression as SQL: Spark's MERGE aliases (t, s) when <paramref name="spark"/>, else EW's
    /// (target, source).</summary>
    public abstract string Sql(bool spark);

    /// <summary>The value for a target row (or a DELETE/UPDATE's row) and a source row: a long, a string or null.</summary>
    public abstract object? Eval(FuzzRow? target, FuzzRow? source);
}

internal sealed record Column(Side Side, string Name) : FuzzValue
{
    public override string Sql(bool spark) => Side switch
    {
        Side.Target => (spark ? "t." : "target.") + Name,
        Side.Source => (spark ? "s." : "source.") + Name,
        _ => Name,
    };

    public override object? Eval(FuzzRow? target, FuzzRow? source) =>
        (Side == Side.Source ? source : target)!.Get(Name);
}

internal sealed record LongLiteral(long Value) : FuzzValue
{
    public override string Sql(bool spark) => Value.ToString(CultureInfo.InvariantCulture);

    public override object? Eval(FuzzRow? target, FuzzRow? source) => Value;
}

internal sealed record StringLiteral(string Value) : FuzzValue
{
    public override string Sql(bool spark) => "'" + Value + "'";

    public override object? Eval(FuzzRow? target, FuzzRow? source) => Value;
}

internal sealed record Concat(FuzzValue Left, FuzzValue Right) : FuzzValue
{
    public override string Sql(bool spark) => $"concat({Left.Sql(spark)}, {Right.Sql(spark)})";

    public override object? Eval(FuzzRow? target, FuzzRow? source) =>
        Left.Eval(target, source) is string l && Right.Eval(target, source) is string r ? l + r : null;
}

internal sealed record Plus(FuzzValue Left, FuzzValue Right) : FuzzValue
{
    public override string Sql(bool spark) => $"({Left.Sql(spark)} + {Right.Sql(spark)})";

    public override object? Eval(FuzzRow? target, FuzzRow? source) =>
        Left.Eval(target, source) is long l && Right.Eval(target, source) is long r ? l + r : null;
}

internal sealed record Coalesce(FuzzValue Left, FuzzValue Right) : FuzzValue
{
    public override string Sql(bool spark) => $"coalesce({Left.Sql(spark)}, {Right.Sql(spark)})";

    public override object? Eval(FuzzRow? target, FuzzRow? source) =>
        Left.Eval(target, source) ?? Right.Eval(target, source);
}

internal abstract record FuzzCondition
{
    public abstract string Sql(bool spark);

    /// <summary>True, false, or null (unknown), as SQL evaluates it.</summary>
    public abstract bool? Eval(FuzzRow? target, FuzzRow? source);
}

internal sealed record Compare(FuzzValue Left, string Op, FuzzValue Right) : FuzzCondition
{
    public override string Sql(bool spark) => $"{Left.Sql(spark)} {Op} {Right.Sql(spark)}";

    public override bool? Eval(FuzzRow? target, FuzzRow? source)
    {
        object? l = Left.Eval(target, source), r = Right.Eval(target, source);
        if (l is null || r is null)
            return null;
        int c = l is long a ? a.CompareTo((long)r) : string.CompareOrdinal((string)l, (string)r);
        return Op switch
        {
            "=" => c == 0,
            "<>" => c != 0,
            "<" => c < 0,
            "<=" => c <= 0,
            ">" => c > 0,
            ">=" => c >= 0,
            _ => throw new InvalidOperationException(Op),
        };
    }
}

internal sealed record IsNull(FuzzValue Value, bool Negated) : FuzzCondition
{
    public override string Sql(bool spark) => Value.Sql(spark) + (Negated ? " IS NOT NULL" : " IS NULL");

    public override bool? Eval(FuzzRow? target, FuzzRow? source) => (Value.Eval(target, source) is null) != Negated;
}

internal sealed record InList(FuzzValue Value, IReadOnlyList<long> Values) : FuzzCondition
{
    public override string Sql(bool spark) =>
        $"{Value.Sql(spark)} IN ({string.Join(", ", Values.Select(v => v.ToString(CultureInfo.InvariantCulture)))})";

    public override bool? Eval(FuzzRow? target, FuzzRow? source) =>
        Value.Eval(target, source) is long v ? Values.Contains(v) : null;
}

internal sealed record And(FuzzCondition Left, FuzzCondition Right) : FuzzCondition
{
    public override string Sql(bool spark) => $"({Left.Sql(spark)} AND {Right.Sql(spark)})";

    public override bool? Eval(FuzzRow? target, FuzzRow? source)
    {
        bool? l = Left.Eval(target, source), r = Right.Eval(target, source);
        return l == false || r == false ? false : l is null || r is null ? null : true;
    }
}

internal sealed record Or(FuzzCondition Left, FuzzCondition Right) : FuzzCondition
{
    public override string Sql(bool spark) => $"({Left.Sql(spark)} OR {Right.Sql(spark)})";

    public override bool? Eval(FuzzRow? target, FuzzRow? source)
    {
        bool? l = Left.Eval(target, source), r = Right.Eval(target, source);
        return l == true || r == true ? true : l is null || r is null ? null : false;
    }
}

internal sealed record Not(FuzzCondition Inner) : FuzzCondition
{
    public override string Sql(bool spark) => $"(NOT {Inner.Sql(spark)})";

    public override bool? Eval(FuzzRow? target, FuzzRow? source) => !Inner.Eval(target, source);
}

// --- steps ---

internal sealed record Assignment(string Column, FuzzValue Value)
{
    public string Sql(bool spark) => $"{Column} = {Value.Sql(spark)}";
}

internal sealed record MergeClause(ClauseKind Kind, ClauseAction Action, FuzzCondition? When, IReadOnlyList<Assignment> Assignments)
{
    public string SparkSql()
    {
        string head = Kind switch
        {
            ClauseKind.Matched => "WHEN MATCHED",
            ClauseKind.NotMatched => "WHEN NOT MATCHED",
            _ => "WHEN NOT MATCHED BY SOURCE",
        };
        if (When is not null)
            head += " AND " + When.Sql(spark: true);
        string action = Action switch
        {
            ClauseAction.Delete => "DELETE",
            ClauseAction.UpdateStar => "UPDATE SET *",
            ClauseAction.InsertStar => "INSERT *",
            ClauseAction.UpdateSet => "UPDATE SET " + string.Join(", ", Assignments.Select(a => a.Sql(spark: true))),
            _ => $"INSERT ({string.Join(", ", Assignments.Select(a => a.Column))}) "
                + $"VALUES ({string.Join(", ", Assignments.Select(a => a.Value.Sql(spark: true)))})",
        };
        return head + " THEN " + action;
    }
}

/// <summary>One step: one commit, by <see cref="Engine"/>.</summary>
internal sealed record FuzzStep(int Index, FuzzEngine Engine, FuzzCommand Command)
{
    public MergeShape Shape { get; init; }

    /// <summary>An append's rows, or a MERGE's source.</summary>
    public IReadOnlyList<FuzzRow> Rows { get; init; } = [];

    public FuzzCondition? Filter { get; init; }

    public IReadOnlyList<Assignment> Assignments { get; init; } = [];

    public IReadOnlyList<MergeClause> Clauses { get; init; } = [];

    /// <summary>EW only: the mode the call names, over the table's property.</summary>
    public RowDeleteMode? ModeOverride { get; init; }

    /// <summary>Spark only: table properties (<c>write.*.mode</c>) it sets with ALTER TABLE before the change.</summary>
    public IReadOnlyDictionary<string, string> SetProperties { get; init; } = new Dictionary<string, string>();

    /// <summary>The step as Spark SQL statements, the table named <c>{table}</c>; the last one is the change.</summary>
    public IReadOnlyList<string> SparkStatements()
    {
        var statements = new List<string>();
        if (SetProperties.Count > 0)
        {
            statements.Add("ALTER TABLE {table} SET TBLPROPERTIES ("
                + string.Join(", ", SetProperties.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"'{p.Key}' = '{p.Value}'")) + ")");
        }

        statements.Add(Command switch
        {
            FuzzCommand.Append => "INSERT INTO {table} " + ValuesQuery(Rows),
            FuzzCommand.Delete => "DELETE FROM {table} WHERE " + Filter!.Sql(spark: true),
            FuzzCommand.Update => "UPDATE {table} SET " + string.Join(", ", Assignments.Select(a => a.Sql(spark: true)))
                + " WHERE " + Filter!.Sql(spark: true),
            _ => $"MERGE INTO {{table}} t USING ({ValuesQuery(Rows)}) s ON t.id = s.id "
                + string.Join(" ", Clauses.Select(c => c.SparkSql())),
        });
        return statements;
    }

    /// <summary>What a failure report shows: the engine, any mode it set, and the SQL.</summary>
    public override string ToString()
    {
        string text = $"[{Index}] {Engine}";
        if (Shape != MergeShape.None)
            text += " " + Shape;
        if (ModeOverride is { } mode)
            text += $" (mode {mode} for this call)";
        return text + ": " + string.Join("; ", SparkStatements());
    }

    /// <summary>A query of the rows, typed as the table's columns (an all-NULL column would otherwise be void).</summary>
    public static string ValuesQuery(IReadOnlyList<FuzzRow> rows) =>
        "SELECT CAST(id AS BIGINT) AS id, CAST(s AS STRING) AS s, CAST(part AS INT) AS part, CAST(n AS BIGINT) AS n "
        + "FROM VALUES " + string.Join(", ", rows) + " AS v(id, s, part, n)";
}

/// <summary>The table a plan runs on.</summary>
internal sealed record FuzzConfig(long Seed, int TailSteps, int FormatVersion, bool Partitioned, FuzzEngine Creator, IReadOnlyDictionary<string, string> Properties)
{
    public override string ToString() =>
        $"seed {Seed} (tail {TailSteps}): v{FormatVersion}, {(Partitioned ? "partitioned by part" : "unpartitioned")}, created by {Creator}, "
        + $"properties {{{string.Join(", ", Properties.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"{p.Key}={p.Value}"))}}}";
}

/// <summary>What the table must hold after a step: its rows by id, the ids the step updated (they keep their
/// <c>_row_id</c> and take the step's sequence number) and the ids it inserted (new <c>_row_id</c>s).</summary>
internal sealed record FuzzExpected(IReadOnlyList<FuzzRow> Rows, IReadOnlyCollection<long> Updated, IReadOnlyCollection<long> Inserted,
    IReadOnlyDictionary<string, string> Properties);

internal sealed record FuzzPlan(FuzzConfig Config, IReadOnlyList<FuzzStep> Steps, IReadOnlyList<FuzzExpected> Expected)
{
    public const string DeleteMode = "write.delete.mode";
    public const string UpdateMode = "write.update.mode";
    public const string MergeMode = "write.merge.mode";

    public static readonly string[] ModeProperties = [DeleteMode, UpdateMode, MergeMode];

    /// <summary>The mode an EW step must report: its override, else the table's property for the command, else
    /// copy-on-write (Spark's default). Null for a step whose mode EW does not report (appends, insert-only
    /// MERGEs).</summary>
    public RowDeleteMode? ExpectedEwMode(int step)
    {
        var s = Steps[step];
        if (s.Command == FuzzCommand.Append || s.Shape == MergeShape.InsertOnly)
            return null;
        if (s.ModeOverride is { } mode)
            return mode;
        // A step's own ALTER TABLE comes before its change, and is already in its expected properties.
        var properties = Expected[step].Properties;
        string property = s.Command switch { FuzzCommand.Delete => DeleteMode, FuzzCommand.Update => UpdateMode, _ => MergeMode };
        return properties.TryGetValue(property, out var value) && value == "merge-on-read"
            ? RowDeleteMode.DeletionVector
            : RowDeleteMode.CopyOnWrite;
    }

    /// <summary>The steps up to and including <paramref name="last"/>, one per line: the sequence that failed.</summary>
    public string Describe(int last) =>
        Config + Environment.NewLine + string.Join(Environment.NewLine, Steps.Take(last + 1).Select(s => "  " + s));
}

/// <summary>A small, fixed PRNG (SplitMix64): the same sequence on every runtime, so a seed replays anywhere.</summary>
internal sealed class SplitMix(long seed)
{
    private ulong _state = unchecked((ulong)seed);

    public ulong NextULong()
    {
        ulong z = _state += 0x9E3779B97F4A7C15UL;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        return z ^ (z >> 31);
    }

    /// <summary>[0, max).</summary>
    public int Next(int max) => (int)(NextULong() % (ulong)max);

    /// <summary>[min, max].</summary>
    public int Between(int min, int max) => min + Next(max - min + 1);

    public bool Chance(double p) => (NextULong() >> 11) * (1.0 / (1UL << 53)) < p;

    public T Pick<T>(IReadOnlyList<T> items) => items[Next(items.Count)];

    public List<T> Shuffle<T>(IEnumerable<T> items)
    {
        var list = items.ToList();
        for (int i = list.Count - 1; i > 0; i--)
        {
            int j = Next(i + 1);
            (list[i], list[j]) = (list[j], list[i]);
        }
        return list;
    }
}

/// <summary>Builds a plan from a seed, and the model's answer after each step.</summary>
internal sealed class DmlFuzzGenerator
{
    /// <summary>Every (engine, command) pair the start of each plan runs once, in a shuffled order, so the shortest
    /// plan still has each engine run each command (and each MERGE shape) over the other's changes.</summary>
    public static readonly IReadOnlyList<(FuzzEngine Engine, FuzzCommand Command, MergeShape Shape)> Coverage =
    [
        .. from engine in new[] { FuzzEngine.Ew, FuzzEngine.Spark }
           from kind in new[]
           {
               (FuzzCommand.Delete, MergeShape.None), (FuzzCommand.Update, MergeShape.None),
               (FuzzCommand.Merge, MergeShape.Full), (FuzzCommand.Merge, MergeShape.BySource),
               (FuzzCommand.Merge, MergeShape.InsertOnly), (FuzzCommand.Merge, MergeShape.DeleteOnly),
           }
           select (engine, kind.Item1, kind.Item2),
    ];

    private static readonly string[] Modes = ["copy-on-write", "merge-on-read"];

    private readonly SplitMix _random;
    private readonly List<FuzzStep> _steps = [];
    private readonly List<FuzzExpected> _expected = [];
    private SortedDictionary<long, FuzzRow> _rows = [];
    private Dictionary<string, string> _properties;
    private long _nextId;
    private bool _overridden;

    // Set while generating the filter of a DELETE or UPDATE Spark runs: no <>, and no NOT (Spark rewrites
    // NOT (part = 1) as part <> 1). See the file's header and #1124.
    private bool _noNegation;
    private bool _altered;

    private DmlFuzzGenerator(long seed, Dictionary<string, string> properties)
    {
        _random = new SplitMix(seed ^ 0x5DEECE66DL);
        _properties = properties;
    }

    /// <summary>
    /// The plan for <paramref name="seed"/>: the seed's low bits pick the format version (bit 0: v3) and partitioning
    /// (bit 1), so consecutive seeds cover all four tables. An append, then the <see cref="Coverage"/> steps in a
    /// random order (with appends between them while the table is small), then <paramref name="tailSteps"/> random
    /// steps.
    /// </summary>
    public static FuzzPlan Generate(long seed, int tailSteps)
    {
        int version = (seed & 1) == 0 ? 2 : 3;
        bool partitioned = (seed & 2) != 0;
        var setup = new SplitMix(seed);
        var creator = setup.Chance(0.5) ? FuzzEngine.Ew : FuzzEngine.Spark;
        var properties = new Dictionary<string, string>();
        foreach (string property in FuzzPlan.ModeProperties)
        {
            // A third of the tables leave the property out: Spark's default, copy-on-write.
            int pick = setup.Next(3);
            if (pick < 2)
                properties[property] = Modes[pick];
        }

        var config = new FuzzConfig(seed, tailSteps, version, partitioned, creator, new Dictionary<string, string>(properties));
        var generator = new DmlFuzzGenerator(seed, properties);
        generator.Append(generator.RandomEngine(), 12, 20);
        foreach (var (engine, command, shape) in generator._random.Shuffle(Coverage))
        {
            if (generator._rows.Count < 8)
                generator.Append(generator.RandomEngine(), 6, 12);
            generator.Change(engine, command, shape);
        }

        for (int i = 0; i < tailSteps; i++)
        {
            var engine = generator.RandomEngine();
            int pick = generator._random.Next(10);
            if (pick < 2 || generator._rows.Count < 4)
                generator.Append(engine, 3, 10);
            else if (pick < 4)
                generator.Change(engine, FuzzCommand.Delete, MergeShape.None);
            else if (pick < 6)
                generator.Change(engine, FuzzCommand.Update, MergeShape.None);
            else
            {
                var shapes = new[] { MergeShape.Full, MergeShape.Full, MergeShape.BySource, MergeShape.InsertOnly, MergeShape.DeleteOnly };
                generator.Change(engine, FuzzCommand.Merge, generator._random.Pick(shapes));
            }
        }

        return new FuzzPlan(config, generator._steps, generator._expected);
    }

    private FuzzEngine RandomEngine() => _random.Chance(0.5) ? FuzzEngine.Ew : FuzzEngine.Spark;

    private void Append(FuzzEngine engine, int min, int max)
    {
        var rows = Enumerable.Range(0, _random.Between(min, max)).Select(_ => NewRow(_nextId++)).ToList();
        var step = new FuzzStep(_steps.Count, engine, FuzzCommand.Append) { Rows = rows };
        var next = new SortedDictionary<long, FuzzRow>(_rows);
        foreach (var row in rows)
            next.Add(row.Id, row);
        Commit(step, next, [], rows.Select(r => r.Id).ToList());
    }

    private void Change(FuzzEngine engine, FuzzCommand command, MergeShape shape)
    {
        var step = new FuzzStep(_steps.Count, engine, command) { Shape = shape };

        // The table's mode, set per table and per call: EW names a mode for the call (at least once per plan); Spark,
        // which has no per-statement mode, sets the table's properties first (at least once per plan).
        if (engine == FuzzEngine.Ew && (!_overridden || _random.Chance(0.3)))
        {
            step = step with { ModeOverride = _random.Chance(0.5) ? RowDeleteMode.CopyOnWrite : RowDeleteMode.DeletionVector };
            _overridden = true;
        }
        else if (engine == FuzzEngine.Spark && (!_altered || _random.Chance(0.2)))
        {
            var set = new Dictionary<string, string>();
            foreach (string property in _random.Shuffle(FuzzPlan.ModeProperties).Take(_random.Between(1, 3)))
                set[property] = _random.Pick(Modes);
            step = step with { SetProperties = set };
            _properties = new Dictionary<string, string>(_properties);
            foreach (var p in set)
                _properties[p.Key] = p.Value;
            _altered = true;
        }

        string tag = "u" + step.Index.ToString(CultureInfo.InvariantCulture);
        switch (command)
        {
            case FuzzCommand.Delete:
            {
                _noNegation = engine == FuzzEngine.Spark;
                step = step with { Filter = Filter() };
                _noNegation = false;
                var next = new SortedDictionary<long, FuzzRow>(_rows.Where(r => step.Filter!.Eval(r.Value, null) != true)
                    .ToDictionary(r => r.Key, r => r.Value));
                Commit(step, next, [], []);
                break;
            }
            case FuzzCommand.Update:
            {
                _noNegation = engine == FuzzEngine.Spark;
                step = step with { Filter = Filter() };
                _noNegation = false;
                step = step with { Assignments = Assignments(Side.Bare, tag, withSource: false) };
                var next = new SortedDictionary<long, FuzzRow>(_rows);
                var updated = new List<long>();
                foreach (var row in _rows.Values.Where(r => step.Filter!.Eval(r, null) == true))
                {
                    next[row.Id] = Apply(row, step.Assignments, row, null);
                    updated.Add(row.Id);
                }
                Commit(step, next, updated, []);
                break;
            }
            default:
                Merge(step, tag);
                break;
        }
    }

    private void Merge(FuzzStep step, string tag)
    {
        // Unique keys (see the file's header): some the table holds, some it does not.
        int most = Math.Min(5, _rows.Count);
        var matched = _random.Shuffle(_rows.Keys).Take(_random.Between(step.Shape == MergeShape.InsertOnly || most == 0 ? 0 : 1, most)).ToList();
        int fresh = step.Shape == MergeShape.DeleteOnly ? _random.Between(0, 1) : _random.Between(step.Shape == MergeShape.InsertOnly ? 1 : 0, 3);
        // A source holds at least one row (VALUES cannot be empty).
        if (matched.Count + fresh == 0)
            fresh = 1;
        var source = matched.Concat(Enumerable.Range(0, fresh).Select(_ => _nextId++)).Select(NewRow).ToList();
        source = _random.Shuffle(source);

        var clauses = new List<MergeClause>();
        switch (step.Shape)
        {
            case MergeShape.DeleteOnly:
                clauses.Add(new MergeClause(ClauseKind.Matched, ClauseAction.Delete, null, []));
                break;
            case MergeShape.InsertOnly:
                clauses.AddRange(NotMatchedClauses(_random.Between(1, 2), tag));
                break;
            case MergeShape.Full:
                clauses.AddRange(MatchedClauses(_random.Between(1, 2), tag));
                clauses.AddRange(NotMatchedClauses(_random.Between(0, 2), tag));
                break;
            default:
                clauses.AddRange(MatchedClauses(_random.Between(0, 1), tag));
                clauses.AddRange(NotMatchedClauses(_random.Between(0, 1), tag));
                clauses.AddRange(BySourceClauses(_random.Between(1, 2), tag));
                break;
        }

        step = step with { Rows = source, Clauses = clauses };
        var bySource = source.ToDictionary(r => r.Id);
        var next = new SortedDictionary<long, FuzzRow>();
        var updated = new List<long>();
        var inserted = new List<long>();
        bool hasBySource = clauses.Any(c => c.Kind == ClauseKind.NotMatchedBySource);
        foreach (var target in _rows.Values)
        {
            bySource.TryGetValue(target.Id, out var match);
            var kind = match is null ? ClauseKind.NotMatchedBySource : ClauseKind.Matched;
            var clause = match is null && !hasBySource
                ? null
                : clauses.FirstOrDefault(c => c.Kind == kind && (c.When is null || c.When.Eval(target, match) == true));
            switch (clause?.Action)
            {
                case null:
                    next.Add(target.Id, target);
                    break;
                case ClauseAction.Delete:
                    break;
                case ClauseAction.UpdateStar:
                    next.Add(target.Id, match!);
                    updated.Add(target.Id);
                    break;
                default:
                    next.Add(target.Id, Apply(target, clause.Assignments, target, match));
                    updated.Add(target.Id);
                    break;
            }
        }

        foreach (var row in source.Where(r => !_rows.ContainsKey(r.Id)))
        {
            var clause = clauses.FirstOrDefault(c => c.Kind == ClauseKind.NotMatched && (c.When is null || c.When.Eval(null, row) == true));
            if (clause is null)
                continue;
            var insert = clause.Action == ClauseAction.InsertStar
                ? row
                : Apply(new FuzzRow(row.Id, null, null, null), clause.Assignments.Where(a => a.Column != "id").ToList(), null, row);
            next.Add(insert.Id, insert);
            inserted.Add(insert.Id);
        }

        Commit(step, next, updated, inserted);
    }

    private IEnumerable<MergeClause> MatchedClauses(int count, string tag)
    {
        for (int i = 0; i < count; i++)
        {
            // Only the last clause of a kind may be unconditional.
            var when = i < count - 1 || _random.Chance(0.5) ? Condition([Side.Target, Side.Source]) : null;
            int pick = _random.Next(5);
            yield return pick == 0
                ? new MergeClause(ClauseKind.Matched, ClauseAction.Delete, when, [])
                : pick == 1
                    ? new MergeClause(ClauseKind.Matched, ClauseAction.UpdateStar, when, [])
                    : new MergeClause(ClauseKind.Matched, ClauseAction.UpdateSet, when, Assignments(Side.Target, tag + "m" + i, withSource: true));
        }
    }

    private IEnumerable<MergeClause> NotMatchedClauses(int count, string tag)
    {
        for (int i = 0; i < count; i++)
        {
            var when = i < count - 1 || _random.Chance(0.5) ? Condition([Side.Source]) : null;
            if (_random.Chance(0.5))
            {
                yield return new MergeClause(ClauseKind.NotMatched, ClauseAction.InsertStar, when, []);
                continue;
            }

            // INSERT (id, ...) VALUES (s.id, ...): the key always, and the columns it leaves out are NULL.
            var assignments = new List<Assignment> { new("id", new Column(Side.Source, "id")) };
            foreach (string column in _random.Shuffle(new[] { "s", "part", "n" }).Take(_random.Between(0, 2)))
            {
                assignments.Add(new Assignment(column, column switch
                {
                    "s" => _random.Chance(0.5) ? new Concat(new Column(Side.Source, "s"), new StringLiteral(tag + "i" + i)) : new StringLiteral(tag + "i" + i),
                    "part" => _random.Chance(0.5) ? new Column(Side.Source, "part") : new LongLiteral(_random.Between(0, 3)),
                    _ => _random.Chance(0.5) ? new Column(Side.Source, "n") : new Plus(new Column(Side.Source, "n"), new LongLiteral(_random.Between(1, 5))),
                }));
            }
            yield return new MergeClause(ClauseKind.NotMatched, ClauseAction.InsertValues, when, assignments);
        }
    }

    private IEnumerable<MergeClause> BySourceClauses(int count, string tag)
    {
        for (int i = 0; i < count; i++)
        {
            var when = i < count - 1 || _random.Chance(0.5) ? Condition([Side.Target]) : null;
            yield return _random.Chance(0.4)
                ? new MergeClause(ClauseKind.NotMatchedBySource, ClauseAction.Delete, when, [])
                : new MergeClause(ClauseKind.NotMatchedBySource, ClauseAction.UpdateSet, when, Assignments(Side.Target, tag + "b" + i, withSource: false));
        }
    }

    /// <summary>One or two of s, part and n: from the row itself, a literal, or (a matched MERGE) the source row.
    /// Assigning part moves a row to another partition.</summary>
    private List<Assignment> Assignments(Side side, string tag, bool withSource)
    {
        var assignments = new List<Assignment>();
        foreach (string column in _random.Shuffle(new[] { "s", "part", "n" }).Take(_random.Between(1, 2)))
        {
            int pick = _random.Next(withSource ? 4 : 3);
            FuzzValue value = column switch
            {
                "s" => pick switch
                {
                    0 => new StringLiteral(tag),
                    3 => _random.Chance(0.5) ? new Column(Side.Source, "s") : new Concat(new Column(side, "s"), new Column(Side.Source, "s")),
                    _ => new Concat(new Column(side, "s"), new StringLiteral(tag)),
                },
                "part" => pick == 3 ? new Column(Side.Source, "part") : new LongLiteral(_random.Between(0, 3)),
                _ => pick switch
                {
                    0 => new LongLiteral(_random.Between(-3, 12)),
                    1 => new Plus(new Column(side, "n"), new LongLiteral(_random.Between(1, 5))),
                    3 => new Column(Side.Source, "n"),
                    _ => new Plus(new Coalesce(new Column(side, "n"), new LongLiteral(0)), new LongLiteral(_random.Between(1, 5))),
                },
            };
            assignments.Add(new Assignment(column, value));
        }
        return assignments;
    }

    /// <summary>A DELETE or UPDATE filter: an id range, or a condition over the row's columns.</summary>
    private FuzzCondition Filter()
    {
        if (_rows.Count > 0 && _random.Chance(0.3))
        {
            var ids = _rows.Keys.ToList();
            long from = _random.Pick(ids), to = _random.Pick(ids);
            return new And(new Compare(new Column(Side.Bare, "id"), ">=", new LongLiteral(Math.Min(from, to))),
                new Compare(new Column(Side.Bare, "id"), "<", new LongLiteral(Math.Max(from, to) + 1)));
        }
        return Condition([Side.Bare]);
    }

    private FuzzCondition Condition(IReadOnlyList<Side> sides)
    {
        int pick = _random.Next(10);
        if (pick < 6)
            return Atom(_random.Pick(sides));
        if (pick < 8)
            return new And(Atom(_random.Pick(sides)), Atom(_random.Pick(sides)));
        if (pick < 9 || _noNegation)
            return new Or(Atom(_random.Pick(sides)), Atom(_random.Pick(sides)));
        return new Not(Atom(_random.Pick(sides)));
    }

    private FuzzCondition Atom(Side side)
    {
        var ids = _rows.Keys.ToList();
        switch (_random.Next(4))
        {
            case 0 when ids.Count > 0:
                return _random.Chance(0.5)
                    ? new InList(new Column(side, "id"), _random.Shuffle(ids).Take(_random.Between(1, 4)).OrderBy(i => i).ToList())
                    : new Compare(new Column(side, "id"), _random.Pick(new[] { "<", ">=" }), new LongLiteral(_random.Pick(ids)));
            case 1:
                return _random.Chance(0.25)
                    ? new IsNull(new Column(side, "part"), _random.Chance(0.5))
                    : new Compare(new Column(side, "part"), _random.Pick(_noNegation ? new[] { "=" } : new[] { "=", "<>" }), new LongLiteral(_random.Between(0, 3)));
            case 2:
                var strings = _rows.Values.Select(r => r.S).OfType<string>().ToList();
                return strings.Count == 0 || _random.Chance(0.4)
                    ? new IsNull(new Column(side, "s"), _random.Chance(0.5))
                    : new Compare(new Column(side, "s"), _random.Pick(_noNegation ? new[] { "=" } : new[] { "=", "<>" }), new StringLiteral(_random.Pick(strings)));
            default:
                return _random.Chance(0.25)
                    ? new IsNull(new Column(side, "n"), _random.Chance(0.5))
                    : new Compare(new Column(side, "n"), _random.Pick(new[] { "<", "<=", ">", ">=", "=" }), new LongLiteral(_random.Between(-3, 12)));
        }
    }

    private FuzzRow NewRow(long id) => new(
        id,
        _random.Chance(0.2) ? null : "r" + id.ToString(CultureInfo.InvariantCulture) + "_" + _random.Next(100).ToString(CultureInfo.InvariantCulture),
        _random.Chance(0.15) ? null : _random.Between(0, 2),
        _random.Chance(0.2) ? null : _random.Between(-3, 12));

    /// <summary>Every assignment reads the row as it was before the action.</summary>
    private static FuzzRow Apply(FuzzRow row, IReadOnlyList<Assignment> assignments, FuzzRow? target, FuzzRow? source)
    {
        var values = assignments.Select(a => (a.Column, Value: a.Value.Eval(target, source))).ToList();
        foreach (var (column, value) in values)
            row = row.With(column, value);
        return row;
    }

    private void Commit(FuzzStep step, SortedDictionary<long, FuzzRow> next, List<long> updated, List<long> inserted)
    {
        _steps.Add(step);
        _rows = next;
        _expected.Add(new FuzzExpected([.. next.Values], updated, inserted, new Dictionary<string, string>(_properties)));
    }
}
