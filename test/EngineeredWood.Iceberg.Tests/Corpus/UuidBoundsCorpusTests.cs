// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Apache.Arrow;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// The UUID bounds two writers give their files (#1263). iceberg-go merges a file's row groups as unsigned bytes, so
/// its bounds can prune (<c>v3_uuid</c>). Iceberg Java merges them as pairs of signed longs, over row-group statistics
/// Parquet ordered as unsigned bytes, so its bounds can hold in neither order (<c>uuid_row_groups</c>).
/// </summary>
/// <remarks>
/// UUIDs are compared here as 32 hex digits (unsigned) or as two longs (signed), not through EngineeredWood's own
/// comparison.
/// </remarks>
public class UuidBoundsCorpusTests
{
    private const int UuidFieldId = 2;

    /// <summary>Java's order: <c>java.util.UUID.compareTo</c>.</summary>
    private static readonly Comparer<string> Signed = Comparer<string>.Create((a, b) =>
    {
        int high = Half(a, 0).CompareTo(Half(b, 0));
        return high != 0 ? high : Half(a, 16).CompareTo(Half(b, 16));
    });

    private static readonly StringComparer Unsigned = StringComparer.Ordinal;

    [Fact]
    public void JavasMergedBoundsHoldInNeitherOrder()
    {
        var corpus = IcebergCorpus.Spark;
        var expected = corpus.Expected("uuid_row_groups");
        var file = Assert.Single(expected.GetProperty("files").EnumerateArray().ToList());
        Assert.Equal(3, file.GetProperty("split_offsets").GetArrayLength()); // three row groups

        var bounds = Assert.Single(CurrentFiles(corpus, "uuid_row_groups"));
        string lower = Hex(bounds.Lower[UuidFieldId]), upper = Hex(bounds.Upper[UuidFieldId]);
        var values = expected.GetProperty("rows").EnumerateArray().Select(r => Hex(r.GetProperty("u").GetString()!)).ToList();

        foreach (IComparer<string> order in new IComparer<string>[] { Unsigned, Signed })
        {
            Assert.Contains(values, v => order.Compare(v, lower) < 0);
            Assert.Contains(values, v => order.Compare(v, upper) > 0);
        }

        // Java's merge, redone: rows were written in id order, three to a row group.
        var groups = Enumerable.Range(0, 3).Select(g => values.Skip(3 * g).Take(3).ToList()).ToList();
        Assert.Equal(groups.Select(g => g.OrderBy(v => v, Unsigned).First()).OrderBy(v => v, Signed).First(), lower);
        Assert.Equal(groups.Select(g => g.OrderBy(v => v, Unsigned).Last()).OrderBy(v => v, Signed).Last(), upper);
    }

    [Fact]
    public void IcebergGosBoundsAreTheUnsignedMinimumAndMaximum()
    {
        var corpus = IcebergCorpus.IcebergGo;
        var files = GoFiles();
        Assert.Equal(5, files.Count);
        foreach (var (file, values) in files)
        {
            Assert.Equal(values.OrderBy(v => v, Unsigned).First(), Hex(file.Lower[UuidFieldId]));
            Assert.Equal(values.OrderBy(v => v, Unsigned).Last(), Hex(file.Upper[UuidFieldId]));
        }

        // The file of nine rows has three row groups, and the values of Java's file.
        var nine = files.Single(f => f.Values.Count == 9);
        var entry = corpus.Expected("v3_uuid").GetProperty("describe").GetProperty("manifests").EnumerateArray()
            .SelectMany(m => m.GetProperty("entries").EnumerateArray())
            .Single(e => e.GetProperty("file_path").GetString() == nine.File.FilePath);
        Assert.Equal(3, entry.GetProperty("split_offsets").GetArrayLength());
        Assert.Equal(
            IcebergCorpus.Spark.Expected("uuid_row_groups").GetProperty("rows").EnumerateArray()
                .Select(r => Hex(r.GetProperty("u").GetString()!)),
            nine.Values);

        // What names the writer of every one of these files (#1261).
        Assert.All(corpus.Metadata("v3_uuid").Snapshots, s =>
            Assert.StartsWith("Apache Iceberg Go ", s.Summary["iceberg-version"], StringComparison.Ordinal));
    }

    /// <summary>
    /// iceberg-go plans the files whose bounds admit the filter in unsigned order. The same bounds read in signed order
    /// would admit others, for all but the two filters listed.
    /// </summary>
    [Fact]
    public void IcebergGoPlansByUnsignedBounds()
    {
        var files = GoFiles();
        var sameInSignedOrder = new List<string>();
        foreach (var plan in GoPlans())
        {
            var (op, value) = Parse(plan.Name);
            var planned = PlannedByGo(plan);
            string[] Admitted(IComparer<string> order) => [.. files
                .Where(f => Admits(order, op, value, Hex(f.File.Lower[UuidFieldId]), Hex(f.File.Upper[UuidFieldId])))
                .Select(f => f.File.FilePath).OrderBy(p => p, StringComparer.Ordinal)];

            Assert.True(planned.Length < files.Count, $"{plan.Name} prunes nothing");
            Assert.Equal(planned, Admitted(Unsigned));
            if (planned.SequenceEqual(Admitted(Signed)))
                sameInSignedOrder.Add(plan.Name);
        }

        Assert.Equal(
            ["u = '00000000-0000-0001-0000-000000000000'", "u = 'ffffffff-ffff-ffff-ffff-ffffffffffff'"],
            sameInSignedOrder.OrderBy(f => f, StringComparer.Ordinal));
    }

    /// <summary>
    /// EngineeredWood uses the bounds of files iceberg-go added (#1261): it plans the files iceberg-go does, and reads the
    /// matching rows.
    /// </summary>
    [Fact]
    public async Task EveryFilterReadsItsRows()
    {
        var corpus = IcebergCorpus.IcebergGo;
        var md = corpus.Metadata("v3_uuid");
        var reader = new IcebergTableReader(md, corpus.Resolver);
        var rows = GoRows();
        foreach (var goPlan in GoPlans())
        {
            var plan = await new TableScan(md, corpus.Resolver)
                .Filter(SparkPlannerCorpusTests.ParseFilter(goPlan.Name)).PlanFilesAsync();
            Assert.Equal(PlannedByGo(goPlan), plan.Tasks.Select(t => t.File.FilePath).OrderBy(p => p, StringComparer.Ordinal));

            var ids = new List<long>();
            await foreach (var batch in reader.ReadAsync(plan))
            {
                using (batch)
                    ids.AddRange(((Int64Array)batch.Column("id")).Values.ToArray());
            }

            var (op, value) = Parse(goPlan.Name);
            Assert.Equal(
                rows.Where(r => Admits(Unsigned, op, value, r.Value, r.Value)).Select(r => r.Id).OrderBy(i => i),
                ids.OrderBy(i => i));
        }
    }

    /// <summary>Java's bounds stay unused: the values its file holds outside them, in either order, are found.</summary>
    [Fact]
    public async Task JavasBoundsPruneNothing()
    {
        var corpus = IcebergCorpus.Spark;
        var md = corpus.Metadata("uuid_row_groups");
        var reader = new IcebergTableReader(md, corpus.Resolver);
        var rows = corpus.Expected("uuid_row_groups").GetProperty("rows").EnumerateArray().ToList();
        Assert.Equal(9, rows.Count);
        foreach (var row in rows)
        {
            var plan = await new TableScan(md, corpus.Resolver)
                .Filter(SparkPlannerCorpusTests.ParseFilter($"u = '{row.GetProperty("u").GetString()}'")).PlanFilesAsync();
            Assert.False(Assert.Single(plan.Tasks).File.ColumnLowerBounds!.ContainsKey(UuidFieldId));
            long read = 0;
            await foreach (var batch in reader.ReadAsync(plan))
            {
                using (batch)
                    read += batch.Length;
            }
            Assert.Equal(1, read);
        }
    }

    // ── iceberg-go's capture ──

    private static List<JsonProperty> GoPlans()
    {
        var plans = IcebergCorpus.IcebergGo.Expected("v3_uuid").GetProperty("plan").EnumerateObject().ToList();
        Assert.Equal(8, plans.Count);
        return plans;
    }

    private static string[] PlannedByGo(JsonProperty plan) =>
        [.. plan.Value.EnumerateArray().Select(f => f.GetString()!).OrderBy(p => p, StringComparer.Ordinal)];

    private static List<(long Id, long SequenceNumber, string Value)> GoRows() =>
        [.. IcebergCorpus.IcebergGo.Expected("v3_uuid").GetProperty("scan").GetProperty("rows").EnumerateArray()
            .Select(r => (r[0].GetInt64(), r[3].GetInt64(), Hex(r[1].GetString()!))).OrderBy(r => r.Item1)];

    /// <summary>Each data file with its values in row order. One append made each file, so a row's sequence number
    /// names its file.</summary>
    private static List<(ManifestFileBounds File, List<string> Values)> GoFiles()
    {
        var sequenceNumbers = IcebergCorpus.IcebergGo.Expected("v3_uuid").GetProperty("describe").GetProperty("manifests")
            .EnumerateArray().SelectMany(m => m.GetProperty("entries").EnumerateArray())
            .ToDictionary(e => e.GetProperty("file_path").GetString()!, e => e.GetProperty("data_sequence_number").GetInt64());
        var rows = GoRows();
        return [.. CurrentFiles(IcebergCorpus.IcebergGo, "v3_uuid").Select(f =>
            (f, rows.Where(r => r.SequenceNumber == sequenceNumbers[f.FilePath]).Select(r => r.Value).ToList()))];
    }

    private static IReadOnlyList<ManifestFileBounds> CurrentFiles(IcebergCorpus corpus, string table)
    {
        var md = corpus.Metadata(table);
        return corpus.ReadFileBounds(md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId));
    }

    // ── Comparisons ──

    private static (string Op, string Value) Parse(string filter)
    {
        var match = Regex.Match(filter, "^u (=|<|<=|>|>=) '([0-9a-f-]{36})'$");
        Assert.True(match.Success, filter);
        return (match.Groups[1].Value, Hex(match.Groups[2].Value));
    }

    /// <summary>Whether some value in [lower, upper] can satisfy the comparison.</summary>
    private static bool Admits(IComparer<string> order, string op, string value, string lower, string upper) => op switch
    {
        "=" => order.Compare(lower, value) <= 0 && order.Compare(value, upper) <= 0,
        "<" => order.Compare(lower, value) < 0,
        "<=" => order.Compare(lower, value) <= 0,
        ">" => order.Compare(upper, value) > 0,
        ">=" => order.Compare(upper, value) >= 0,
        _ => throw new ArgumentOutOfRangeException(nameof(op), op, null),
    };

    private static string Hex(string uuid) => uuid.Replace("-", "");

    private static string Hex(byte[] bound)
    {
        Assert.Equal(16, bound.Length);
        return BinaryPrimitives.ReadUInt64BigEndian(bound).ToString("x16", CultureInfo.InvariantCulture)
            + BinaryPrimitives.ReadUInt64BigEndian(bound.AsSpan(8)).ToString("x16", CultureInfo.InvariantCulture);
    }

    private static long Half(string hex, int start) =>
        unchecked((long)ulong.Parse(hex.Substring(start, 16), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture));
}
