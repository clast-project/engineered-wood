// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using DeltaLake.Interfaces;
using DeltaLake.Table;
using EngineeredWood.Arrow;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions.Arrow;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.IO;
using EngineeredWood.TableFormat;
using DdRestoreOptions = DeltaLake.Table.RestoreOptions;
using DdSaveMode = DeltaLake.Table.SaveMode;
using EwDeltaTable = EngineeredWood.DeltaLake.Table.DeltaTable;

namespace DeltaDotnetComparison;

/// <summary>Which engine wrote a fixture table. Every reader is run against tables from both.</summary>
public enum TableWriter
{
    EngineeredWood,
    DeltaDotnet,
}

/// <summary>
/// The SQL text of the operations both engines run. delta-dotnet takes SQL strings; EngineeredWood is handed
/// the SAME text through <see cref="SparkSqlParser"/>, so the two always evaluate one predicate.
/// </summary>
internal static class Sql
{
    /// <summary>One file in twenty, by id range: what file statistics can prune.</summary>
    public const string SelectiveRange = "id >= 500000 AND id < 510000";

    /// <summary>One row in sixteen, spread through every file: nothing can be pruned.</summary>
    public const string OneCategory = "category = 'cat_03'";

    public const string UpdateAssignmentColumn = "amount";
    public const string UpdateAssignment = "amount * 2";

    /// <summary>The CHECK constraint the ADD CONSTRAINT benchmark adds: true of every row, so both engines scan all.</summary>
    public const string ConstraintName = "amount_non_negative";
    public const string ConstraintExpression = "amount >= 0";

    // The clauses of the expression MERGE, with `{t}` for the target's alias: EW names it `target`, delta-dotnet
    // `deltatable`. A matched row whose source quantity is under 100 (about 1 in 10) is deleted; any other matched
    // row adds the source's amount to its own and takes the source's quantity; an unmatched one is inserted.

    /// <summary>The condition of the first WHEN MATCHED clause, a DELETE.</summary>
    public const string MergeDeleteCondition = "source.quantity < 100";

    /// <summary>The second WHEN MATCHED clause's SET <c>amount</c> expression.</summary>
    public const string MergeAmountExpression = "{t}.amount + source.amount";

    public static string WithTarget(string sql, string alias) => sql.Replace("{t}", alias);
}

/// <summary>The key the key-range MERGE joins on. Both identify a row: <c>ts</c> is one millisecond per <c>id</c>.</summary>
public enum MergeKey
{
    /// <summary>The <c>long</c> id.</summary>
    Id,

    /// <summary>The UTC microsecond timestamp, pruned by key range since #578.</summary>
    Timestamp,
}

/// <summary>EngineeredWood operations, shaped as the benchmarks call them.</summary>
internal static class Ew
{
    private static readonly ArrowRowEvaluator Evaluator = new(new EngineeredWood.Expressions.Arrow.Spark.SparkFunctionRegistry());

    public static ITableFileSystem Fs(string path) => BenchStorage.Current.FileSystem(path);

    /// <summary>
    /// The options the read benchmarks open EW's table with: the defaults, unless <c>EWDD_EW_MAX_BUFFERED_MB</c>
    /// (<see cref="EngineeredWood.DeltaLake.Table.DeltaTableOptions.MaxBufferedReadBytes"/>) or
    /// <c>EWDD_EW_MAX_CONCURRENT_READS</c> override them, for experiments on a scan's window (#713).
    /// </summary>
    public static EngineeredWood.DeltaLake.Table.DeltaTableOptions ReadOptions { get; } = CreateReadOptions();

    private static EngineeredWood.DeltaLake.Table.DeltaTableOptions CreateReadOptions()
    {
        var options = new EngineeredWood.DeltaLake.Table.DeltaTableOptions();
        if (int.TryParse(Environment.GetEnvironmentVariable("EWDD_EW_MAX_BUFFERED_MB"), out int mb) && mb > 0)
            options = options with { MaxBufferedReadBytes = mb * 1024L * 1024L };
        if (int.TryParse(Environment.GetEnvironmentVariable("EWDD_EW_MAX_CONCURRENT_READS"), out int reads) && reads > 0)
            options = options with { MaxConcurrentReads = reads };
        return options;
    }

    public static async Task<long> CreateAndWriteAsync(
        string path, IReadOnlyList<RecordBatch> batches, IReadOnlyDictionary<string, string>? configuration = null)
    {
        await using var table = await EwDeltaTable.CreateAsync(Fs(path), Data.Schema, configuration: configuration);
        return await table.WriteAsync(batches);
    }

    public static async Task<long> AppendAsync(string path, IReadOnlyList<RecordBatch> batches)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        return await table.WriteAsync(batches);
    }

    public static async Task<long> CountAsync(IAsyncEnumerable<RecordBatch> batches)
    {
        long rows = 0;
        await foreach (var batch in batches)
        {
            rows += batch.Length;
            batch.Dispose();
        }
        return rows;
    }

    /// <summary>
    /// The rows <paramref name="predicateSql"/> selects, filtered by the scan itself (<c>FilterRows</c>, #502): the
    /// Parquet reader evaluates the predicate on its own column first, from the dictionary where it can, and decodes
    /// <paramref name="columns"/> only for the rows it keeps.
    /// </summary>
    public static async Task<long> FilterRowsCountAsync(EwDeltaTable table, string predicateSql, IReadOnlyList<string> columns)
    {
        var options = new DeltaReadOptions
        {
            Columns = columns, Filter = SparkSqlParser.ParsePredicate(predicateSql), FilterRows = true,
        };
        long rows = 0;
        await foreach (var batch in table.ReadAsync(options))
        {
            rows += batch.Length;
            batch.Dispose();
        }

        return rows;
    }

    /// <summary>
    /// <see cref="DeltaReadOptions.Filter"/> alone, without <see cref="DeltaReadOptions.FilterRows"/>, only PRUNES
    /// (files, row groups, pages); surviving batches still hold non-matching rows. A query engine returns exactly
    /// the matching rows, so for a like-for-like comparison this applies the predicate per row afterwards, as a
    /// caller of EW had to before
    /// <see cref="FilterRowsCountAsync"/>'s <c>FilterRows</c>. With <paramref name="exact"/> false it returns the
    /// pruned superset.
    /// </summary>
    public static async Task<long> FilteredCountAsync(
        EwDeltaTable table, string predicateSql, IReadOnlyList<string> columns, bool exact)
    {
        var predicate = SparkSqlParser.ParsePredicate(predicateSql);
        long rows = 0;
        // The row filter needs the predicate's own column even when the query does not project it; the
        // SQL engine reads it for the same reason.
        var read = exact ? columns.Union(PredicateColumns(predicateSql)).ToList() : columns;
        var options = new DeltaReadOptions { Columns = read, Filter = predicate };
        await foreach (var batch in table.ReadAsync(options))
        {
            if (!exact)
            {
                rows += batch.Length;
                batch.Dispose();
                continue;
            }

            int[] indices;
            using (var mask = Evaluator.EvaluatePredicate(predicate, batch))
                indices = ArrowCompute.SelectedIndices(mask);

            // Gather only the projected columns: the predicate's own column was read to evaluate the filter,
            // but the query does not return it, and the SQL engine does not materialize it either.
            var projected = Project(batch, columns);
            using var filtered = ArrowCompute.Take(projected, projected.Schema, indices);
            rows += filtered.Length;
            batch.Dispose(); // owns the arrays `projected` shares, so `projected` is not disposed separately
        }
        return rows;
    }

    private static RecordBatch Project(RecordBatch batch, IReadOnlyList<string> columns)
    {
        if (batch.ColumnCount == columns.Count)
            return batch;
        var fields = new List<Field>(columns.Count);
        var arrays = new IArrowArray[columns.Count];
        for (int c = 0; c < columns.Count; c++)
        {
            int index = batch.Schema.GetFieldIndex(columns[c]);
            fields.Add(batch.Schema.FieldsList[index]);
            arrays[c] = batch.Column(index);
        }
        return new RecordBatch(new Schema(fields, batch.Schema.Metadata), arrays, batch.Length);
    }

    /// <summary>
    /// Predicate DELETE through <see cref="EwDeltaTable.DeleteAsync(Expressions.Predicate, CancellationToken)"/>. A
    /// file the predicate matches only in part gets a deletion vector on a table with
    /// <c>delta.enableDeletionVectors</c>, and is rewritten without the matched rows (copy-on-write, what delta-rs
    /// does) on any other table (#562).
    /// </summary>
    public static async Task<long> DeleteAsync(string path, string predicateSql)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        var (deleted, _) = await table.DeleteAsync(SparkSqlParser.ParsePredicate(predicateSql));
        return deleted;
    }

    /// <summary>
    /// Predicate copy-on-write DELETE as a host had to compose it before the predicate overload did it (#562):
    /// scan with <see cref="DeltaRowMetadata.Locator"/>, evaluate the predicate itself, and hand the matching
    /// positions to <see cref="EwDeltaTable.DeleteRowsAsync"/> with <see cref="RowDeleteMode.CopyOnWrite"/>. Kept as
    /// a reference row beside <see cref="DeleteAsync"/>.
    /// </summary>
    public static async Task<long> DeleteHostComposedCopyOnWriteAsync(string path, string predicateSql)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        var predicate = SparkSqlParser.ParsePredicate(predicateSql);
        var options = new DeltaReadOptions
        {
            Columns = PredicateColumns(predicateSql),
            Filter = predicate,
            Metadata = DeltaRowMetadata.Locator,
        };
        string pathColumn = options.MetadataPrefix + RowSelection.FilePathColumnSuffix;
        string indexColumn = options.MetadataPrefix + RowSelection.RowIndexColumnSuffix;

        var positions = new Dictionary<string, List<long>>(StringComparer.Ordinal);
        await foreach (var batch in table.ReadAsync(options))
        {
            using var mask = Evaluator.EvaluatePredicate(predicate, batch);
            var paths =(StringArray)batch.Column(batch.Schema.GetFieldIndex(pathColumn));
            var indexes = (Int64Array)batch.Column(batch.Schema.GetFieldIndex(indexColumn));
            for (int i = 0; i < batch.Length; i++)
            {
                if (mask.GetValue(i) != true)
                    continue;
                string file = paths.GetString(i);
                if (!positions.TryGetValue(file, out var list))
                    positions[file] = list = [];
                list.Add(indexes.GetValue(i)!.Value);
            }
            batch.Dispose();
        }

        var selection = RowSelection.ByPath(
            positions.ToDictionary(p => p.Key, p => (IReadOnlyCollection<long>)p.Value, StringComparer.Ordinal));
        var (deleted, _) = await table.DeleteRowsAsync(selection, RowDeleteMode.CopyOnWrite);
        return deleted;
    }

    /// <summary>The benchmark predicates each test one column; read only that one to find the rows.</summary>
    private static IReadOnlyList<string> PredicateColumns(string predicateSql) =>
        [predicateSql.TrimStart().Split(' ')[0]];

    /// <summary><c>UPDATE … SET amount = amount * 2 WHERE …</c>, the assignment evaluated by EW's own evaluator.</summary>
    public static async Task<long> UpdateAsync(string path, string predicateSql)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        var assignment = SparkSqlParser.ParseExpression(Sql.UpdateAssignment);
        var (updated, _) = await table.UpdateAsync(SparkSqlParser.ParsePredicate(predicateSql), batch =>
        {
            int column = batch.Schema.GetFieldIndex(Sql.UpdateAssignmentColumn);
            var value = Evaluator.EvaluateExpression(assignment, batch, batch.Schema.FieldsList[column].DataType);
            var columns = new IArrowArray[batch.ColumnCount];
            for (int c = 0; c < columns.Length; c++)
                columns[c] = c == column ? value : batch.Column(c);
            return new RecordBatch(batch.Schema, columns, batch.Length);
        });
        return updated;
    }

    /// <summary><c>MERGE … ON <paramref name="key"/> WHEN MATCHED UPDATE SET * WHEN NOT MATCHED INSERT *</c>. On a
    /// table that enables deletion vectors, a matched file gets one rather than being rewritten (#574).</summary>
    public static async Task<long> MergeAsync(string path, IReadOnlyList<RecordBatch> source, string key = "id")
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        var (metrics, _) = await table.MergeAsync(source, new MergeOptions
        {
            Keys = [key],
            WhenMatched = [MergeAction.Update],
            WhenNotMatched = [MergeAction.Insert],
        });
        return metrics.NumTargetRowsUpdated + metrics.NumTargetRowsInserted;
    }

    /// <summary>
    /// <c>MERGE … ON id WHEN MATCHED AND source.quantity &lt; 100 THEN DELETE WHEN MATCHED THEN UPDATE SET amount =
    /// target.amount + source.amount, quantity = source.quantity WHEN NOT MATCHED THEN INSERT *</c>: two clauses of a
    /// kind, evaluated in order (#575), and a SET expression over both sides (#576).
    /// </summary>
    public static async Task<long> MergeWithExpressionsAsync(string path, IReadOnlyList<RecordBatch> source)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        var (metrics, _) = await table.MergeAsync(source, new MergeOptions
        {
            Keys = ["id"],
            WhenMatched =
            [
                MergeAction.Delete.When(SparkSqlParser.ParsePredicate(Sql.MergeDeleteCondition)),
                MergeAction.UpdateSet(
                    ("amount", SparkSqlParser.ParseExpression(Sql.WithTarget(Sql.MergeAmountExpression, "target"))),
                    ("quantity", SparkSqlParser.ParseExpression("source.quantity"))),
            ],
            WhenNotMatched = [MergeAction.Insert],
        });
        return metrics.NumTargetRowsUpdated + metrics.NumTargetRowsDeleted + metrics.NumTargetRowsInserted;
    }

    /// <summary>replaceWhere: delete the rows matching the predicate and append <paramref name="batches"/>, in one commit.</summary>
    public static async Task<long> ReplaceWhereAsync(string path, IReadOnlyList<RecordBatch> batches, string predicateSql)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        return await table.OverwriteWhereAsync(batches, SparkSqlParser.ParsePredicate(predicateSql));
    }

    /// <summary><c>ALTER TABLE … ADD CONSTRAINT … CHECK (…)</c>: checks every existing row, then commits metadata.</summary>
    public static async Task<long> AddConstraintAsync(string path)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        return await table.AddConstraintAsync(Sql.ConstraintName, Sql.ConstraintExpression);
    }

    /// <summary><c>RESTORE TABLE … TO VERSION AS OF</c>.</summary>
    public static async Task<long> RestoreAsync(string path, long version)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        var result = await table.RestoreAsync(version);
        return result.Version;
    }

    /// <summary>The table's latest version.</summary>
    public static async Task<long> LatestVersionAsync(string path)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        return table.CurrentSnapshot.Version;
    }

    /// <summary>Row count and sums, read back by EW: what the verify pass compares across engines.</summary>
    public static async Task<Fingerprint> FingerprintAsync(string path)
    {
        await using var table = await EwDeltaTable.OpenAsync(Fs(path));
        var fp = new Fingerprint();
        await foreach (var batch in table.ReadAllAsync())
        {
            fp.Add(batch);
            batch.Dispose();
        }
        return fp;
    }
}

/// <summary>delta-dotnet operations, shaped as the benchmarks call them.</summary>
internal static class Dd
{
    /// <summary>
    /// One engine (one tokio runtime) per process. Its construction is not benchmarked: it is a one-time host
    /// cost with no EngineeredWood counterpart.
    /// </summary>
    public static readonly DeltaEngine Engine = new(EngineOptions.Default);

    /// <summary>
    /// <see cref="Engine"/> with DataFusion's execution batch size raised from its default of 8,192 rows to
    /// <see cref="TunedBatchSize"/>: the one delta-dotnet setting found to change a scan's time. It matters at scale.
    /// A 10M-row scan hands .NET an eighth as many batches and runs about 2.7x faster, while a scan of one 1M-row
    /// file does not change. The scan benchmarks measure delta-dotnet both ways.
    /// </summary>
    public static readonly DeltaEngine TunedEngine = new(new EngineOptions { DataFusionExecutionBatchSize = TunedBatchSize });

    public const ulong TunedBatchSize = 65_536;

    /// <summary>delta-dotnet's own default for <see cref="InsertOptions.MaxRowsPerGroup"/>.</summary>
    public const ulong DefaultMaxRowsPerGroup = 100;

    public static async Task<ITable> OpenAsync(string path, ulong? version = null, DeltaEngine? engine = null) =>
        await (engine ?? Engine).LoadTableAsync(
            new TableOptions
            {
                TableLocation = BenchStorage.Current.DeltaRsUri(path),
                StorageOptions = BenchStorage.Current.DeltaRsOptions,
                Version = version,
            },
            CancellationToken.None);

    /// <summary>Create options for a new table at <paramref name="path"/>, on whichever store the run uses.</summary>
    public static TableCreateOptions CreateOptions(string path, IReadOnlyDictionary<string, string>? configuration) =>
        new(BenchStorage.Current.DeltaRsUri(path), Data.Schema)
        {
            SaveMode = DdSaveMode.ErrorIfExists,
            Configuration = configuration?.ToDictionary(p => p.Key, p => p.Value),
            StorageOptions = BenchStorage.Current.DeltaRsOptions,
        };

    public static async Task CreateAndInsertAsync(
        string path,
        IReadOnlyList<RecordBatch> batches,
        IReadOnlyDictionary<string, string>? configuration = null,
        ulong maxRowsPerGroup = DefaultMaxRowsPerGroup)
    {
        using var table = await Engine.CreateTableAsync(CreateOptions(path, configuration), CancellationToken.None);
        await InsertAsync(table, batches, maxRowsPerGroup);
    }

    public static async Task AppendAsync(
        string path, IReadOnlyList<RecordBatch> batches, ulong maxRowsPerGroup = DefaultMaxRowsPerGroup)
    {
        using var table = await OpenAsync(path);
        await InsertAsync(table, batches, maxRowsPerGroup);
    }

    public static Task InsertAsync(ITable table, IReadOnlyList<RecordBatch> batches, ulong maxRowsPerGroup) =>
        table.InsertAsync(
            batches.ToArray(),
            Data.Schema,
            new InsertOptions { SaveMode = DdSaveMode.Append, MaxRowsPerGroup = maxRowsPerGroup },
            CancellationToken.None);

    public static async Task<long> CountAsync(IAsyncEnumerable<RecordBatch> batches)
    {
        long rows = 0;
        await foreach (var batch in batches)
        {
            rows += batch.Length;
            batch.Dispose();
        }
        return rows;
    }

    /// <summary>Opens the table on <paramref name="engine"/> and counts the rows of a DataFusion query.</summary>
    public static async Task<long> QueryCountAsync(string path, string sql, DeltaEngine engine)
    {
        using var table = await OpenAsync(path, engine: engine);
        return await CountAsync(table.QueryAsync(new SelectQuery(sql), CancellationToken.None));
    }

    public static async Task<long> DeleteAsync(string path, string predicateSql)
    {
        using var table = await OpenAsync(path);
        await table.DeleteAsync(predicateSql, CancellationToken.None);
        return (long)(table.Version() ?? 0);
    }

    public static async Task<long> UpdateAsync(string path, string predicateSql)
    {
        using var table = await OpenAsync(path);
        await table.UpdateAsync(
            $"UPDATE deltatable SET {Sql.UpdateAssignmentColumn} = {Sql.UpdateAssignment} WHERE {predicateSql}",
            CancellationToken.None);
        return (long)(table.Version() ?? 0);
    }

    public static async Task<long> MergeAsync(string path, IReadOnlyList<RecordBatch> source, string key = "id")
    {
        using var table = await OpenAsync(path);
        string set = string.Join(", ", Columns.Select(c => $"{c} = source.{c}"));
        await table.MergeAsync(
            $"MERGE INTO deltatable USING source ON deltatable.{key} = source.{key} "
            + $"WHEN MATCHED THEN UPDATE SET {set} "
            + InsertAll,
            source.ToArray(), Data.Schema, CancellationToken.None);
        return (long)(table.Version() ?? 0);
    }

    /// <summary>The same clauses as <see cref="Ew.MergeWithExpressionsAsync"/>, in delta-rs's SQL.</summary>
    public static async Task<long> MergeWithExpressionsAsync(string path, IReadOnlyList<RecordBatch> source)
    {
        using var table = await OpenAsync(path);
        await table.MergeAsync(
            "MERGE INTO deltatable USING source ON deltatable.id = source.id "
            + $"WHEN MATCHED AND {Sql.MergeDeleteCondition} THEN DELETE "
            + $"WHEN MATCHED THEN UPDATE SET amount = {Sql.WithTarget(Sql.MergeAmountExpression, "deltatable")}, "
            + "quantity = source.quantity "
            + InsertAll,
            source.ToArray(), Data.Schema, CancellationToken.None);
        return (long)(table.Version() ?? 0);
    }

    private static readonly IReadOnlyList<string> Columns = Data.Schema.FieldsList.Select(f => f.Name).ToList();

    /// <summary><c>WHEN NOT MATCHED THEN INSERT *</c>, spelled out column by column.</summary>
    private static string InsertAll =>
        $"WHEN NOT MATCHED THEN INSERT ({string.Join(", ", Columns)}) "
        + $"VALUES ({string.Join(", ", Columns.Select(c => $"source.{c}"))})";

    /// <summary>replaceWhere: an overwrite insert with a predicate, delta-rs's form of it.</summary>
    public static async Task<long> ReplaceWhereAsync(string path, IReadOnlyList<RecordBatch> batches, string predicateSql)
    {
        using var table = await OpenAsync(path);
        await table.InsertAsync(
            batches.ToArray(),
            Data.Schema,
            new InsertOptions { SaveMode = DdSaveMode.Overwrite, Predicate = predicateSql, MaxRowsPerGroup = 65_536 },
            CancellationToken.None);
        return (long)(table.Version() ?? 0);
    }

    public static async Task<long> AddConstraintAsync(string path)
    {
        using var table = await OpenAsync(path);
        await table.AddConstraintsAsync(
            new Dictionary<string, string> { [Sql.ConstraintName] = Sql.ConstraintExpression }, CancellationToken.None);
        return (long)(table.Version() ?? 0);
    }

    public static async Task<long> RestoreAsync(string path, long version)
    {
        using var table = await OpenAsync(path);
        await table.RestoreAsync(new DdRestoreOptions { Version = (ulong)version }, CancellationToken.None);
        return (long)(table.Version() ?? 0);
    }

    /// <summary>The same fingerprint, read back through delta-rs's DataFusion scan (<c>QueryAsync</c>).</summary>
    public static async Task<Fingerprint> FingerprintViaQueryAsync(string path)
    {
        using var table = await OpenAsync(path);
        var fp = new Fingerprint();
        await foreach (var batch in table.QueryAsync(
            new SelectQuery("SELECT id, amount FROM deltatable"), CancellationToken.None))
        {
            fp.Add(batch);
            batch.Dispose();
        }
        return fp;
    }

    /// <summary>The same fingerprint as <see cref="Ew.FingerprintAsync"/>, read back by delta-dotnet's kernel scan.</summary>
    public static async Task<Fingerprint> FingerprintAsync(string path)
    {
        using var table = await OpenAsync(path);
        using var owned = await table.ReadAsArrowTableAsync(CancellationToken.None);
        var fp = new Fingerprint();
        var t = owned.Table;
        var schema = t.Schema;
        // Apache.Arrow.Table exposes chunked columns; rebuild per-chunk batches by column name.
        int chunks = t.Column(0).Data.ArrayCount;
        for (int k = 0; k < chunks; k++)
        {
            var arrays = new IArrowArray[schema.FieldsList.Count];
            for (int c = 0; c < arrays.Length; c++)
                arrays[c] = t.Column(c).Data.Array(k);
            fp.Add(new RecordBatch(schema, arrays, arrays[0].Length));
        }
        return fp;
    }
}

/// <summary>An order-independent summary of a table's contents.</summary>
internal sealed class Fingerprint
{
    public long Rows { get; private set; }
    public long IdSum { get; private set; }
    public decimal AmountSum { get; private set; }

    public void Add(RecordBatch batch)
    {
        Rows += batch.Length;
        var ids = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
        var amounts = (DoubleArray)batch.Column(batch.Schema.GetFieldIndex("amount"));
        for (int i = 0; i < batch.Length; i++)
        {
            IdSum += ids.GetValue(i) ?? 0;
            // Amounts are cents/100, so rounding to the cent makes the sum exact and order-independent.
            AmountSum += Math.Round((decimal)(amounts.GetValue(i) ?? 0), 2);
        }
    }

    public override string ToString() => $"rows={Rows} idSum={IdSum} amountSum={AmountSum}";

    public override bool Equals(object? obj) =>
        obj is Fingerprint o && o.Rows == Rows && o.IdSum == IdSum && o.AmountSum == AmountSum;

    public override int GetHashCode() => HashCode.Combine(Rows, IdSum, AmountSum);
}
