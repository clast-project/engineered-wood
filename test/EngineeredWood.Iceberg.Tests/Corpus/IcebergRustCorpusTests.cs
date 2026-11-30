// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using System.Text.Json;
using EngineeredWood.Avro;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.Iceberg.Values;

namespace EngineeredWood.Iceberg.Tests.Corpus;

/// <summary>
/// The iceberg-rust corpus (<c>TestData/corpus/iceberg-rust</c>): a third writer's tables, checked against what
/// iceberg-rust records about them (<c>describe</c>: its metadata, and every snapshot's manifest list and manifests,
/// raw as written). Its manifests have a shape the other writers' do not: a v2 or v3 manifest declares the v3-only
/// <c>data_file</c> fields 142 <c>first_row_id</c>, 144 <c>content_offset</c> and 145
/// <c>content_size_in_bytes</c> (apache/iceberg-rust#3399), and a v3 manifest is written with that same schema.
/// </summary>
public class IcebergRustCorpusTests
{
    private static readonly IcebergCorpus Corpus = IcebergCorpus.IcebergRust;

    [Fact]
    public void CorpusIsFromAFixedIcebergRust()
    {
        Assert.Equal("0.11.0", Corpus.Info.GetProperty("iceberg_rust_version").GetString());
        Assert.Equal(
            ["v2_part", "v2_time", "v2_types", "v2_evolve", "v1_v2", "v3_lineage", "v3_defaults", "v2_v3"],
            Corpus.Tables);
    }

    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergRustTables), MemberType = typeof(IcebergCorpus))]
    public void MetadataReads(string table)
    {
        var rust = Describe(table);
        var md = Corpus.Metadata(table);

        Assert.Equal(FormatVersion(rust), md.FormatVersion);
        Assert.Equal(rust.GetProperty("current_snapshot_id").GetInt64(), md.CurrentSnapshotId);
        Assert.Equal(rust.GetProperty("current_schema_id").GetInt32(), md.CurrentSchemaId);
        Assert.Equal(rust.GetProperty("default_spec_id").GetInt32(), md.DefaultSpecId);
        Assert.Equal(rust.GetProperty("last_sequence_number").GetInt64(), md.LastSequenceNumber);
        Assert.Equal(rust.GetProperty("last_column_id").GetInt32(), md.LastColumnId);
        Assert.Equal(
            rust.GetProperty("schema_ids").EnumerateArray().Select(i => i.GetInt32()).OrderBy(i => i),
            md.Schemas.Select(s => s.SchemaId).OrderBy(i => i));
        Assert.Equal(
            rust.GetProperty("snapshot_log").EnumerateArray().Select(i => i.GetInt64()),
            md.SnapshotLog.Select(l => l.SnapshotId));
        if (md.FormatVersion >= 3)
            Assert.Equal(rust.GetProperty("next_row_id").GetInt64(), md.NextRowId);

        var snapshots = rust.GetProperty("snapshots").EnumerateArray().ToDictionary(s => s.GetProperty("snapshot_id").GetInt64());
        Assert.Equal(snapshots.Keys.OrderBy(k => k), md.Snapshots.Select(s => s.SnapshotId).OrderBy(k => k));
        foreach (var snapshot in md.Snapshots)
        {
            var rs = snapshots[snapshot.SnapshotId];
            string where = $"{table} @{snapshot.SnapshotId}";
            Assert.True(OptionalInt64(rs, "parent_snapshot_id") == snapshot.ParentSnapshotId, where + " parent");
            Assert.True(rs.GetProperty("sequence_number").GetInt64() == snapshot.SequenceNumber, where + " sequence number");
            Assert.True(OptionalInt64(rs, "schema_id") == snapshot.SchemaId, where + " schema id");
            Assert.True(rs.GetProperty("manifest_list").GetString() == snapshot.ManifestList, where + " manifest list");
            Assert.True(OptionalInt64(rs, "first_row_id") == snapshot.FirstRowId, where + " first row id");
            Assert.True(OptionalInt64(rs, "added_rows") == snapshot.AddedRows, where + " added rows");
            Assert.Equal("append", snapshot.Summary["operation"]);
            foreach (var p in rs.GetProperty("summary").EnumerateObject())
                Assert.True(snapshot.Summary.TryGetValue(p.Name, out var v) && v == p.Value.GetString(), $"{where} summary {p.Name}");
        }
    }

    /// <summary>
    /// <c>v2_part</c>'s first snapshot was expired: the metadata no longer has it, but the second's parent still
    /// names it, and its files, which the later snapshots kept, still read.
    /// </summary>
    [Fact]
    public void ExpiredSnapshotIsGoneButItsChildStillNamesIt()
    {
        var md = Corpus.Metadata("v2_part");
        Assert.Equal(2, md.Snapshots.Count);
        var first = md.Snapshots.OrderBy(s => s.SequenceNumber).First();
        Assert.Equal(2, first.SequenceNumber);
        Assert.NotNull(first.ParentSnapshotId);
        Assert.DoesNotContain(md.Snapshots, s => s.SnapshotId == first.ParentSnapshotId);
    }

    /// <summary>
    /// Every manifest list and manifest of every snapshot parses, and reads as iceberg-rust wrote it: the manifest
    /// list's fields, and each entry's status, file, counts and raw bounds. Fields iceberg-rust leaves to inheritance
    /// (an added entry's sequence numbers, a v3 data file's <c>first_row_id</c>) are checked to be inherited: the
    /// sequence numbers from the manifest, and <c>first_row_id</c> from the manifest's own, counting up by the record
    /// counts of the data files before it.
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergRustTables), MemberType = typeof(IcebergCorpus))]
    public async Task ManifestsReadAsIcebergRustWroteThem(string table)
    {
        var md = Corpus.Metadata(table);
        var fs = Corpus.FileSystem;
        var snapshots = Describe(table).GetProperty("snapshots").EnumerateArray().ToDictionary(s => s.GetProperty("snapshot_id").GetInt64());
        int entriesChecked = 0;

        foreach (var snapshot in md.Snapshots)
        {
            var list = await ManifestIO.ReadSnapshotManifestListAsync(fs, md, snapshot, default);
            var rustManifests = snapshots[snapshot.SnapshotId].GetProperty("manifests").EnumerateArray().ToList();
            Assert.Equal(rustManifests.Select(m => m.GetProperty("manifest_path").GetString()), list.Select(m => m.ManifestPath));

            foreach (var (mle, rm) in list.Zip(rustManifests, (a, b) => (a, b)))
            {
                string where = $"{table} @{snapshot.SnapshotId}: {mle.ManifestPath}";
                Assert.True(rm.GetProperty("content").GetString() == mle.Content.ToString(), where + " content");
                Assert.True(rm.GetProperty("partition_spec_id").GetInt32() == mle.PartitionSpecId, where + " spec id");
                Assert.True(rm.GetProperty("sequence_number").GetInt64() == mle.SequenceNumber, where + " sequence number");
                Assert.True(rm.GetProperty("min_sequence_number").GetInt64() == mle.MinSequenceNumber, where + " min sequence number");
                Assert.True(rm.GetProperty("added_snapshot_id").GetInt64() == mle.AddedSnapshotId, where + " added snapshot");
                Assert.True(OptionalInt64(rm, "added_files_count") == mle.AddedDataFilesCount, where + " added files");
                Assert.True(OptionalInt64(rm, "existing_files_count") == mle.ExistingDataFilesCount, where + " existing files");
                Assert.True(OptionalInt64(rm, "deleted_files_count") == mle.DeletedDataFilesCount, where + " deleted files");
                Assert.True(OptionalInt64(rm, "added_rows_count") == mle.AddedRowsCount, where + " added rows");
                Assert.True(OptionalInt64(rm, "existing_rows_count") == mle.ExistingRowsCount, where + " existing rows");
                Assert.True(OptionalInt64(rm, "deleted_rows_count") == mle.DeletedRowsCount, where + " deleted rows");
                long? manifestFirstRowId = OptionalInt64(rm, "first_row_id");
                Assert.True(manifestFirstRowId == mle.FirstRowId, where + " first row id");

                var entries = await ManifestIO.ReadSnapshotManifestAsync(fs, md, snapshot, mle, default);
                var rustEntries = rm.GetProperty("entries").EnumerateArray().ToList();
                Assert.Equal(rustEntries.Select(e => e.GetProperty("file_path").GetString()), entries.Select(e => e.DataFile.FilePath));
                long? nextRowId = manifestFirstRowId;
                foreach (var (entry, re) in entries.Zip(rustEntries, (a, b) => (a, b)))
                {
                    var df = entry.DataFile;
                    string at = $"{where}: {df.FilePath}";
                    Assert.True(re.GetProperty("status").GetString() == entry.Status.ToString(), at + " status");
                    Assert.True(OptionalInt64(re, "snapshot_id") == entry.SnapshotId, at + " snapshot id");
                    Assert.True((OptionalInt64(re, "sequence_number") ?? mle.SequenceNumber) == entry.SequenceNumber, at + " sequence number");
                    Assert.True((OptionalInt64(re, "file_sequence_number") ?? mle.SequenceNumber) == entry.FileSequenceNumber, at + " file sequence number");
                    Assert.True(re.GetProperty("content").GetString() == df.Content.ToString(), at + " content");
                    Assert.True(re.GetProperty("file_format").GetString() == df.FileFormat.ToString(), at + " format");
                    Assert.True(re.GetProperty("record_count").GetInt64() == df.RecordCount, at + " record count");
                    Assert.True(re.GetProperty("file_size_in_bytes").GetInt64() == df.FileSizeInBytes, at + " size");
                    AssertCounts(re, "column_sizes", df.ColumnSizes, at);
                    AssertCounts(re, "value_counts", df.ValueCounts, at);
                    AssertCounts(re, "null_value_counts", df.NullValueCounts, at);
                    AssertCounts(re, "nan_value_counts", df.NanValueCounts, at);
                    AssertBounds(re, "lower_bounds", df.LowerBounds, at);
                    AssertBounds(re, "upper_bounds", df.UpperBounds, at);
                    AssertPartition(re, df, at);
                    Assert.Null(df.ContentOffset);
                    Assert.Null(df.ContentSizeInBytes);

                    // iceberg-rust writes no first_row_id: a v3 reader assigns it from the manifest's.
                    Assert.Null(OptionalInt64(re, "first_row_id"));
                    Assert.True(nextRowId == df.FirstRowId, at + " first row id (inherited)");
                    if (nextRowId is { } n && entry.Status != ManifestEntryStatus.Deleted)
                        nextRowId = n + df.RecordCount;
                    entriesChecked++;
                }
            }
        }

        Assert.True(entriesChecked > 0);
    }

    /// <summary>
    /// apache/iceberg-rust#3399: iceberg-rust writes v2 and v3 manifests with one Avro schema, which declares the
    /// v3-only fields 142, 144 and 145. The header's <c>format-version</c> still tells them apart. v1 manifests do not
    /// declare them. <see cref="ManifestsReadAsIcebergRustWroteThem"/> reads them all; here the shape is pinned, so a
    /// regenerated corpus that lost it would be noticed.
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergRustTables), MemberType = typeof(IcebergCorpus))]
    public void ManifestsDeclareTheV3OnlyFieldsInV2(string table)
    {
        var manifests = Describe(table).GetProperty("snapshots").EnumerateArray()
            .SelectMany(s => s.GetProperty("manifests").EnumerateArray())
            .GroupBy(m => m.GetProperty("manifest_path").GetString()!)
            .Select(g => g.First());
        int[] v3Only = [142, 144, 145];
        foreach (var manifest in manifests)
        {
            string path = manifest.GetProperty("manifest_path").GetString()!;
            using var stream = File.OpenRead(Corpus.LocalPath(path));
            using var reader = new AvroReaderBuilder().Build(stream);
            string formatVersion = Encoding.UTF8.GetString(reader.Metadata["format-version"]);
            Assert.Equal(FormatVersion(manifest).ToString(), formatVersion);

            var ids = DataFileFieldIds(reader.Metadata["avro.schema"]);
            Assert.Contains(100, ids); // file_path
            if (formatVersion == "1")
                Assert.All(v3Only, id => Assert.DoesNotContain(id, ids));
            else
                Assert.All(v3Only, id => Assert.Contains(id, ids));
        }
    }

    /// <summary>
    /// Every bound iceberg-rust wrote decodes at its column's type, lower ≤ upper, and across a snapshot's live files
    /// they enclose every value iceberg-rust's scan of it holds (NaN aside: bounds leave it out), or DuckDB's where
    /// iceberg-rust's scan is a known bug. <c>v2_types</c> puts
    /// every primitive type iceberg-rust writes through this, with its extremes.
    /// </summary>
    [Theory]
    [MemberData(nameof(IcebergCorpus.IcebergRustTables), MemberType = typeof(IcebergCorpus))]
    public void BoundsDecodeAndEncloseTheRows(string table)
    {
        var md = Corpus.Metadata(table);
        var current = md.Snapshots.Single(s => s.SnapshotId == md.CurrentSnapshotId);
        var schema = md.Schemas.Single(s => s.SchemaId == current.SchemaId);
        var lowest = new Dictionary<int, LiteralValue>();
        var highest = new Dictionary<int, LiteralValue>();
        foreach (var file in Corpus.ReadFileBounds(current))
        {
            foreach (var (id, bytes) in file.Lower)
            {
                if (schema.Fields.FirstOrDefault(f => f.Id == id) is not { } field)
                    continue; // a nested leaf, or a column dropped since
                Assert.True(SingleValueBinary.TryDecodeBound(field.Type, bytes, out var lower), $"{table} {field.Name} lower bound declined");
                Assert.True(SingleValueBinary.TryDecodeBound(field.Type, file.Upper[id], out var upper), $"{table} {field.Name} upper bound declined");
                Assert.True(lower.CompareTo(upper) <= 0, $"{table} {field.Name}: {lower} > {upper}");
                if (!lowest.TryGetValue(id, out var lo) || lower.CompareTo(lo) < 0)
                    lowest[id] = lower;
                if (!highest.TryGetValue(id, out var hi) || upper.CompareTo(hi) > 0)
                    highest[id] = upper;
            }
        }

        var scan = IcebergRustReaderCorpusTests.Oracle(table, current.SnapshotId,
            Corpus.Expected(table).GetProperty("scans").GetProperty(current.SnapshotId.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        var columns = scan.GetProperty("columns").EnumerateArray().Select(c => c.GetString()!).ToList();
        int compared = 0;
        // A column with an initial default reads it from files written before the column was added, and those
        // files hold no bounds for it: v3_defaults' "dflt" is outside the bounds of the one file that has "o".
        foreach (var field in schema.Fields.Where(f => lowest.ContainsKey(f.Id) && f.InitialDefault is null))
        {
            int c = columns.IndexOf(field.Name);
            foreach (var row in scan.GetProperty("rows").EnumerateArray())
            {
                if (row[c].ValueKind == JsonValueKind.Null || row[c].ValueKind == JsonValueKind.String && row[c].GetString() == "NaN"
                    && field.Type is FloatType or DoubleType)
                    continue;
                Assert.True(SingleValueBinary.TryDecodeBound(field.Type, Bound(field.Type, row[c]), out var v));
                Assert.True(lowest[field.Id].CompareTo(v) <= 0 && v.CompareTo(highest[field.Id]) <= 0,
                    $"{table} {field.Name} = {v} outside [{lowest[field.Id]}, {highest[field.Id]}]");
                compared++;
            }
        }

        Assert.True(compared > 0);
    }

    // ── Helpers ──

    private static JsonElement Describe(string table) => Corpus.Expected(table).GetProperty("describe");

    private static int FormatVersion(JsonElement e) => e.GetProperty("format_version").GetString() switch
    {
        "V1" => 1,
        "V2" => 2,
        "V3" => 3,
        var v => throw new InvalidDataException("format version " + v),
    };

    private static long? OptionalInt64(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind != JsonValueKind.Null ? v.GetInt64() : null;

    private static void AssertCounts(JsonElement rust, string name, IReadOnlyDictionary<int, long>? ours, string where)
    {
        var theirs = rust.GetProperty(name).EnumerateObject().ToDictionary(p => int.Parse(p.Name, System.Globalization.CultureInfo.InvariantCulture), p => p.Value.GetInt64());
        var mine = ours ?? new Dictionary<int, long>();
        Assert.True(theirs.Count == mine.Count && theirs.All(kv => mine.TryGetValue(kv.Key, out var v) && v == kv.Value), $"{where} {name}");
    }

    private static void AssertBounds(JsonElement rust, string name, IReadOnlyDictionary<int, byte[]>? ours, string where)
    {
        var theirs = rust.GetProperty(name).EnumerateObject().ToDictionary(p => int.Parse(p.Name, System.Globalization.CultureInfo.InvariantCulture), p => p.Value.GetString()!);
        var mine = ours ?? new Dictionary<int, byte[]>();
        Assert.True(theirs.Count == mine.Count, $"{where} {name} count");
        foreach (var (id, b64) in theirs)
            Assert.True(mine.TryGetValue(id, out var bytes) && Convert.ToBase64String(bytes) == b64, $"{where} {name} {id}");
    }

    /// <summary>The partition tuple: iceberg-rust's values are ints (bucket, the time transforms) and strings.</summary>
    private static void AssertPartition(JsonElement rust, DataFile df, string where)
    {
        var theirs = rust.GetProperty("partition").EnumerateArray().ToList();
        var mine = df.Partition?.Values.ToList() ?? [];
        Assert.True(theirs.Count == mine.Count, where + " partition arity");
        for (int i = 0; i < theirs.Count; i++)
        {
            var (t, m) = (theirs[i], mine[i].Value);
            bool same = t.ValueKind switch
            {
                JsonValueKind.Null => m is null,
                JsonValueKind.String => m is string s && s == t.GetString(),
                JsonValueKind.Number => m is int or long && Convert.ToInt64(m, System.Globalization.CultureInfo.InvariantCulture) == t.GetInt64(),
                _ => false,
            };
            Assert.True(same, $"{where} partition {mine[i].Name}: {t} vs {m}");
        }
    }

    private static HashSet<int> DataFileFieldIds(byte[] schemaJson)
    {
        using var doc = JsonDocument.Parse(schemaJson);
        var dataFile = doc.RootElement.GetProperty("fields").EnumerateArray().Single(f => f.GetProperty("name").GetString() == "data_file");
        return dataFile.GetProperty("type").GetProperty("fields").EnumerateArray().Select(f => f.GetProperty("field-id").GetInt32()).ToHashSet();
    }

    /// <summary>A value of iceberg-rust's scan as Appendix D bytes, so it decodes as the bounds do.</summary>
    internal static byte[] Bound(IcebergType type, JsonElement v)
    {
        switch (type)
        {
            case BooleanType:
                return [(byte)(v.GetBoolean() ? 1 : 0)];
            case IntegerType or DateType:
            {
                var b = new byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(b, v.GetInt32());
                return b;
            }
            case LongType or TimeType or TimestampType or TimestamptzType or TimestampNsType or TimestamptzNsType:
            {
                var b = new byte[8];
                BinaryPrimitives.WriteInt64LittleEndian(b, v.GetInt64());
                return b;
            }
            case FloatType:
                return BitConverter.GetBytes(IcebergRustValues.Float(v));
            case DoubleType:
                return BitConverter.GetBytes(IcebergRustValues.Double(v));
            case DecimalType:
            {
                var b = BigInteger.Parse(v.GetString()!, System.Globalization.CultureInfo.InvariantCulture).ToByteArray();
                Array.Reverse(b);
                return b;
            }
            case StringType:
                return Encoding.UTF8.GetBytes(v.GetString()!);
            case UuidType:
                return Enumerable.Range(0, 16).Select(i => Convert.ToByte(v.GetString()!.Replace("-", "").Substring(i * 2, 2), 16)).ToArray();
            case FixedType or BinaryType:
                return Convert.FromBase64String(v.GetString()!);
            default:
                throw new NotSupportedException(type.ToString());
        }
    }
}

/// <summary>iceberg-rust's capture of a float: a number, or "NaN", "Infinity", "-Infinity".</summary>
internal static class IcebergRustValues
{
    public static double Double(JsonElement v) => v.ValueKind == JsonValueKind.String
        ? v.GetString() switch
        {
            "NaN" => double.NaN,
            "Infinity" => double.PositiveInfinity,
            "-Infinity" => double.NegativeInfinity,
            var s => throw new InvalidDataException("float " + s),
        }
        : v.GetDouble();

    public static float Float(JsonElement v) => (float)Double(v);
}
