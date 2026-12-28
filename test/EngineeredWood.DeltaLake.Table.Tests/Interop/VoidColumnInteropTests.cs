// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using Apache.Arrow;
using EngineeredWood.IO.Local;
using Ex = EngineeredWood.Expressions.Expressions;

namespace EngineeredWood.DeltaLake.Table.Tests.Interop;

/// <summary>
/// <para><b>Tier 3.</b> Tables delta-spark wrote with <c>VOID</c> columns (#1195), top-level and in a struct, read by
/// <see cref="DeltaTable"/>: every VOID value is null and <c>s = {v: null}</c> stays distinct from <c>s = null</c>.
/// Then a deletion-vector DELETE and a checkpoint by <see cref="DeltaTable"/>, the commits such a table still takes,
/// read back by Spark. See <see cref="Spark"/> for setup and cost.</para>
/// </summary>
[Collection("Interop")]
public class VoidColumnInteropTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"delta_void_interop_{Guid.NewGuid():N}");

    public VoidColumnInteropTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        if (Directory.Exists(_dir))
        {
            try { Directory.Delete(_dir, recursive: true); } catch { }
        }
    }

    [SkippableTheory]
    [InlineData("none")]
    [InlineData("name")]
    [InlineData("id")]
    public async Task SparksVoidColumns_ReadAsNull_AndSurviveOurCommits(string mapping)
    {
        Skip.IfNot(Spark.Available, "Spark/delta-spark toolchain not available");
        // delta-spark 4.0 writes these tables but cannot read them back.
        Skip.If(Spark.Version?.StartsWith("4.0", StringComparison.Ordinal) == true, "Spark 4.0 cannot read VOID columns");

        MergeSchemaInteropTests.Sql(_dir,
            "CREATE TABLE delta.`{path}` (id BIGINT, v VOID, s STRUCT<a: INT, v: VOID>) USING delta TBLPROPERTIES "
            + $"('delta.enableDeletionVectors'='true', 'delta.columnMapping.mode'='{mapping}')",
            "INSERT INTO delta.`{path}` SELECT * FROM VALUES (1L, NULL, named_struct('a', 10, 'v', NULL)), "
            + "(2L, NULL, NULL), (3L, NULL, named_struct('a', CAST(NULL AS INT), 'v', NULL)) AS t(id, v, s)");

        await using (var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(_dir)))
        {
            foreach (var columns in new IReadOnlyList<string>?[] { null, ["id", "v", "s"] })
            {
                var seen = new Dictionary<long, bool>();
                await foreach (var batch in table.ReadAsync(new DeltaReadOptions { Columns = columns }))
                {
                    Assert.IsType<NullArray>(batch.Column("v"));
                    var s = (StructArray)batch.Column("s");
                    Assert.IsType<NullArray>(s.Fields[1]);
                    for (int i = 0; i < batch.Length; i++)
                        seen.Add(((Int64Array)batch.Column("id")).GetValue(i)!.Value, s.IsNull(i));
                }
                Assert.Equal([(1L, false), (2L, true), (3L, false)],
                    seen.OrderBy(kv => kv.Key).Select(kv => (kv.Key, kv.Value)));
            }

            Assert.Equal(1, (await table.DeleteAsync(Ex.Equal("id", 1L))).RowsDeleted);
            await table.CheckpointAsync();
        }

        var result = Spark.InvokeRaw("read", new { path = _dir });
        Assert.True(result.GetProperty("ok").GetBoolean(), result.ToString());
        var rows = result.GetProperty("rows").EnumerateArray().ToDictionary(r => r.GetProperty("id").GetInt64());
        Assert.Equal([2L, 3L], rows.Keys.OrderBy(k => k));
        Assert.Equal(System.Text.Json.JsonValueKind.Null, rows[2].GetProperty("s").ValueKind);
        Assert.Equal(System.Text.Json.JsonValueKind.Object, rows[3].GetProperty("s").ValueKind);
    }
}
