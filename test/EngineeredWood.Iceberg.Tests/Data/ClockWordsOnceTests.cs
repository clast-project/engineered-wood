// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Expressions.Sql;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO.Local;
using A = Apache.Arrow.Types;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>
/// #1117: a scan reads the clock words of its filter (<c>CAST('now' AS TIMESTAMP)</c>, <c>CAST('today' AS DATE)</c>)
/// once, when it is planned, so every file and batch of the plan is decided by one instant, however many reader
/// calls read it. The Iceberg side of Delta's #801.
/// </summary>
/// <remarks>
/// The clock is replaced by one that names the pinned instant (2001) on its first read and 2051 on every later read.
/// Each of three files holds a row a day either side of the pinned instant: a scan decided by the first read keeps the
/// day-before rows only; one that read the clock again keeps a day-after row too, and so does a word left to the row
/// evaluator, which folds it per batch with the wall clock.
/// </remarks>
public sealed class ClockWordsOnceTests : IDisposable
{
    private static readonly DateTimeOffset Pinned = new(2001, 2, 3, 4, 5, 6, TimeSpan.Zero);
    private static readonly DateTimeOffset Later = new(2051, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private readonly string _warehouse = Path.Combine(Path.GetTempPath(), $"iceberg-clock-{Guid.NewGuid():N}");
    private readonly ValidatingFileSystemCatalog _catalog;
    private readonly TableIdentifier _id = new(Namespace.Of("db"), "t");

    public ClockWordsOnceTests()
    {
        Directory.CreateDirectory(_warehouse);
        _catalog = TestCatalogs.FileSystem(new LocalTableFileSystem(_warehouse));
    }

    public void Dispose()
    {
        try { Directory.Delete(_warehouse, recursive: true); } catch (IOException) { }
    }

    [Fact]
    public async Task NowIsReadOnceForEveryFileOfAPlan()
    {
        var table = await CreateAsync();
        using (FirstReadPinned())
        {
            var plan = await PlanAsync(table, "ts < CAST('now' AS TIMESTAMP)");
            Assert.Equal(3, plan.Tasks.Count);
            Assert.Equal([10, 20, 30], await ReadIdsAsync(table, plan.Schema, plan.Tasks));
        }
    }

    [Fact]
    public async Task TodayIsReadOnceForEveryFileOfAPlan()
    {
        var table = await CreateAsync();
        using (FirstReadPinned())
        {
            var plan = await PlanAsync(table, "d = CAST('today' AS DATE)");
            Assert.Equal(3, plan.Tasks.Count);
            Assert.Equal([11, 21, 31], await ReadIdsAsync(table, plan.Schema, plan.Tasks));
        }
    }

    [Fact]
    public async Task OnePlanReadBySeparateReaderCallsSeesOneInstant()
    {
        // The plan's instant travels with its tasks: a reader made later, and another made after that, each reading
        // part of the plan while the clock has moved on, still decide every row at the plan's instant.
        var table = await CreateAsync();
        using (FirstReadPinned())
        {
            var plan = await PlanAsync(table, "ts < CAST('now' AS TIMESTAMP)");
            var first = await ReadIdsAsync(table, plan.Schema, plan.Tasks.Take(1));
            var rest = await ReadIdsAsync(table, plan.Schema, plan.Tasks.Skip(1));
            Assert.Equal([10, 20, 30], first.Concat(rest).OrderBy(i => i));
        }
    }

    [Fact]
    public async Task AHandBuiltTaskHasItsWordsReadByTheReader()
    {
        // A task built by hand carries the words unresolved; the reader reads them once for the task, at the clock,
        // rather than leaving them to the evaluator's per-batch fold of the wall clock.
        var table = await CreateAsync();
        var raw = SparkSqlParser.ParsePredicate("ts < CAST('now' AS TIMESTAMP)");
        var plan = await new TableScan(table.Metadata, _catalog.Resolver).PlanFilesAsync();
        var tasks = plan.Tasks.Select(t => t with { Residual = raw }).ToList();
        using (OperationClock.Fix(Pinned))
            Assert.Equal([10, 20, 30], await ReadIdsAsync(table, plan.Schema, tasks));
    }

    [Fact]
    public async Task ATypedLiteralIsReadAtParseAndLeftAlone()
    {
        // TIMESTAMP 'now' is a literal read when it is parsed, with the wall clock: today, which is after every row.
        // The scan's clock has nothing to resolve in it.
        var table = await CreateAsync();
        var filter = SparkSqlParser.ParsePredicate("ts < TIMESTAMP 'now'");
        Assert.Same(filter, SparkClockWords.Resolve(filter, Pinned));
        using (FirstReadPinned())
        {
            var plan = await new TableScan(table.Metadata, _catalog.Resolver).Filter(filter).PlanFilesAsync();
            Assert.Equal([10, 11, 12, 20, 21, 22, 30, 31, 32], await ReadIdsAsync(table, plan.Schema, plan.Tasks));
        }
    }

    // ── Helpers ──

    /// <summary>The clock: <see cref="Pinned"/> on its first read, <see cref="Later"/> on every later one.</summary>
    private static IDisposable FirstReadPinned()
    {
        int reads = 0;
        return OperationClock.Use(() => Interlocked.Increment(ref reads) == 1 ? Pinned : Later);
    }

    private async Task<ScanPlan> PlanAsync(Table table, string filter) =>
        await new TableScan(table.Metadata, _catalog.Resolver).Filter(SparkSqlParser.ParsePredicate(filter)).PlanFilesAsync();

    // Each reader call is a new reader, as separate callers would make.
    private async Task<List<long>> ReadIdsAsync(Table table, Schema schema, IEnumerable<FileScanTask> tasks)
    {
        var ids = new List<long>();
        foreach (var task in tasks)
        {
            await foreach (var batch in new IcebergTableReader(table.Metadata, _catalog.Resolver).ReadAsync(task, schema))
            {
                using (batch)
                {
                    var column = (Int64Array)batch.Column("id");
                    for (int i = 0; i < batch.Length; i++)
                        ids.Add(column.GetValue(i)!.Value);
                }
            }
        }

        ids.Sort();
        return ids;
    }

    /// <summary>
    /// Three files, one append each. File <c>k</c> (1-3) holds ids <c>10k</c>, <c>10k+1</c>, <c>10k+2</c>, with
    /// <c>ts</c> a day before, at, and a day after <see cref="Pinned"/>, and <c>d</c> that day before, the day of, and
    /// the day after.
    /// </summary>
    private async Task<Table> CreateAsync()
    {
        var schema = new Schema(0,
        [
            new NestedField(1, "id", IcebergType.Long, false),
            new NestedField(2, "ts", IcebergType.Timestamptz, false),
            new NestedField(3, "d", IcebergType.Date, false),
        ]);
        await _catalog.CreateNamespaceAsync(Namespace.Of("db"));
        await _catalog.CreateTableAsync(_id, schema, PartitionSpec.Unpartitioned, properties: TestCatalogs.FormatVersion(2));
        var table = new IcebergTable(_catalog, _id, _catalog.Resolver);

        var tsType = new A.TimestampType(A.TimeUnit.Microsecond, "UTC");
        var arrowSchema = new Apache.Arrow.Schema(
        [
            new Field("id", A.Int64Type.Default, false),
            new Field("ts", tsType, false),
            new Field("d", A.Date32Type.Default, false),
        ], null);
        var epoch = new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero);
        int pinnedDay = (int)(Pinned.UtcDateTime.Date - epoch.UtcDateTime).TotalDays;
        long pinnedMicros = (Pinned - epoch).Ticks / 10;
        const long Day = 86_400_000_000L;
        for (int k = 1; k <= 3; k++)
        {
            var ids = new Int64Array.Builder();
            var ts = new TimestampArray.Builder(tsType);
            var d = new Date32Array.Builder();
            for (int offset = -1; offset <= 1; offset++)
            {
                ids.Append(10 * k + offset + 1);
                ts.Append(epoch.AddTicks((pinnedMicros + offset * Day) * 10));
                d.Append(epoch.UtcDateTime.AddDays(pinnedDay + offset));
            }

            await table.AppendAsync([new RecordBatch(arrowSchema, [ids.Build(), ts.Build(), d.Build()], 3)]);
        }

        return await _catalog.LoadTableAsync(_id);
    }
}
