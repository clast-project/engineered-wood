// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.DeltaLake.Table;
using EngineeredWood.Expressions;
using EngineeredWood.TableFormat;
using Delta = global::EngineeredWood.DeltaLake.Schema;

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

/// <summary>
/// Snapshot expiry, as delta-spark's converter does it (<c>IcebergConverter.expireIcebergSnapshot</c>): in the commit
/// that converts an OPTIMIZE, snapshots older than <c>history.expire.max-snapshot-age-ms</c> expire, and their files
/// under <c>metadata/</c> are deleted. That age is the shorter of Delta's retentions when the table sets one under
/// Iceberg's default of 5 days (<c>RetentionPeriodComputer</c>).
/// </summary>
public sealed partial class IcebergConversionTests
{
    private const string DeletedFileRetention = "delta.deletedFileRetentionDuration";
    private const string LogRetention = "delta.logRetentionDuration";

    private static Dictionary<string, string> UniFormWith(
        string compat = Delta.IcebergCompat.EnableV2Key, params (string Key, string Value)[] more)
    {
        var configuration = UniForm(compat);
        foreach (var (key, value) in more)
            configuration[key] = value;
        return configuration;
    }

    private string[] MetadataFiles(string pattern) =>
        Directory.EnumerateFiles(Path.Combine(_root, "metadata"), pattern).OrderBy(f => f, StringComparer.Ordinal).ToArray();

    private string[] DataFiles() =>
        Directory.EnumerateFiles(_root, "*.parquet", SearchOption.AllDirectories)
            .Where(f => !f.Contains(Path.DirectorySeparatorChar + "metadata" + Path.DirectorySeparatorChar))
            .ToArray();

    [Fact]
    public async Task AnOptimize_ExpiresTheSnapshotsPastDeltasRetention_AndDeletesOnlyTheirMetadataFiles()
    {
        var results = new List<IcebergConversionResult>();
        var (table, failures) = await CreateAsync(
            configuration: UniFormWith(more: (DeletedFileRetention, "interval 1 second")),
            converter: new IcebergUniversalFormatConverter(
                _resolver, _location, new IcebergConversionOptions { OnConverted = results.Add }));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.WriteAsync([Rows((2, "b", 2, 2, "y"))]);
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);
            var before = (await IcebergAsync()).Metadata;
            Assert.Equal("1000", before.Properties[IcebergUniversalFormatConverter.MaxSnapshotAgeProperty]);
            Assert.Equal(3, before.Snapshots.Count);
            var manifestLists = before.Snapshots.Select(s => s.ManifestList).ToList();
            var metadataJson = MetadataFiles("*.metadata.json");
            var dataFiles = DataFiles();

            await Task.Delay(1500);
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
            await AssertConvertedAsync(table, failures);

            var after = (await IcebergAsync()).Metadata;
            var snapshot = Assert.Single(after.Snapshots);
            Assert.Equal(after.CurrentSnapshotId, snapshot.SnapshotId);
            Assert.Equal(3, results[^1].SnapshotsExpired);
            Assert.Equal(1, results[^1].SnapshotsAdded);

            // The expired snapshots' manifest lists and manifests are gone; the data files, which are the Delta
            // table's, and the metadata files, are not.
            Assert.All(manifestLists, list => Assert.False(File.Exists(new Uri(list).LocalPath), list));
            Assert.Equal(dataFiles.Length + 1, DataFiles().Length);
            Assert.All(dataFiles, file => Assert.True(File.Exists(file), file));
            Assert.All(metadataJson, file => Assert.True(File.Exists(file), file));

            // The next conversion replays on top of the expired table.
            await table.WriteAsync([Rows((4, "d", 4, 4, "y"))]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal(IcebergConversionMode.Incremental, results[^1].Mode);
        }
    }

    [Fact]
    public async Task ACommitThatIsNotAnOptimize_ExpiresNothing()
    {
        var results = new List<IcebergConversionResult>();
        var (table, failures) = await CreateAsync(
            configuration: UniFormWith(more: (DeletedFileRetention, "interval 1 second")),
            converter: new IcebergUniversalFormatConverter(
                _resolver, _location, new IcebergConversionOptions { OnConverted = results.Add }));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.WriteAsync([Rows((2, "b", 2, 2, "y"))]);
            await Task.Delay(1500);
            await table.DeleteAsync(global::EngineeredWood.Expressions.Expressions.Equal("id", LiteralValue.Of(1L)));
            await AssertConvertedAsync(table, failures);

            Assert.Equal(3, (await IcebergAsync()).Metadata.Snapshots.Count);
            Assert.Equal(0, results[^1].SnapshotsExpired);
        }
    }

    [Fact]
    public async Task AnOptimize_WithinTheRetention_ExpiresNothing()
    {
        var results = new List<IcebergConversionResult>();
        var (table, failures) = await CreateAsync(
            converter: new IcebergUniversalFormatConverter(
                _resolver, _location, new IcebergConversionOptions { OnConverted = results.Add }));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await table.WriteAsync([Rows((2, "b", 2, 2, "y"))]);
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
            await AssertConvertedAsync(table, failures);

            var metadata = (await IcebergAsync()).Metadata;
            Assert.False(metadata.Properties.ContainsKey(IcebergUniversalFormatConverter.MaxSnapshotAgeProperty));
            Assert.Equal(3, metadata.Snapshots.Count);
            Assert.Equal(0, results[^1].SnapshotsExpired);
        }
    }

    [Fact]
    public async Task AnOptimize_DeletesTheExpiredDeletionVectorsPuffinFiles()
    {
        var results = new List<IcebergConversionResult>();
        var (table, failures) = await CreateAsync(
            configuration: UniFormWith(Delta.IcebergCompat.EnableV3Key, (DeletedFileRetention, "interval 1 second")),
            converter: new IcebergUniversalFormatConverter(
                _resolver, _location, new IcebergConversionOptions { OnConverted = results.Add }),
            enableDeletionVectors: true);
        await using (table)
        {
            await table.WriteAsync([Ids(1, 6)]);
            await table.WriteAsync([Ids(7, 3)]);
            await table.DeleteAsync(global::EngineeredWood.Expressions.Expressions.Equal("id", LiteralValue.Of(2L)));
            await AssertConvertedV3Async(table, failures);
            var puffins = MetadataFiles("*.puffin");
            Assert.NotEmpty(puffins);

            await Task.Delay(1500);
            await table.CompactAsync(new CompactionOptions { MinFileSize = long.MaxValue });
            await AssertConvertedV3Async(table, failures);

            long? compacted = table.CurrentSnapshot.Version;
            Assert.Equal(compacted, results[^1].ToVersion);
            Assert.True(results[^1].SnapshotsExpired > 0);
            // The compacted file has no deletion vector, so no kept snapshot reaches the Puffin file.
            Assert.All(puffins, file => Assert.False(File.Exists(file), file));
        }
    }

    // Creation refuses a log retention shorter than the deleted-file one, defaults included (#1149), so every row here
    // has the log retention at least as long; the shorter-log cases are below.
    [Theory]
    [InlineData("interval 1 day", "interval 1 day", "86400000")]
    [InlineData(null, "interval 2 days", "172800000")]
    [InlineData("interval 1 day", "interval 2 hours", "7200000")]
    [InlineData("interval 6 days", "interval 6 days", null)]
    [InlineData(null, "interval 5 days", null)]
    [InlineData(null, null, null)]
    [InlineData(null, "interval 0 seconds", "0")]       // VACUUM honours a zero retention, so expiry does too
    [InlineData("interval 1 day", "interval 0 seconds", "0")]
    [InlineData(null, "interval -1 day", null)]         // a negative retention is no retention
    public async Task MaxSnapshotAge_IsTheShorterRetentionTheTableSets_WhenUnderFiveDays(
        string? log, string? deleted, string? expected)
    {
        var more = new List<(string, string)>();
        if (log is not null) more.Add((LogRetention, log));
        if (deleted is not null) more.Add((DeletedFileRetention, deleted));
        var (table, failures) = await CreateAsync(configuration: UniFormWith(more: [.. more]));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);
            var properties = (await IcebergAsync()).Metadata.Properties;
            properties.TryGetValue(IcebergUniversalFormatConverter.MaxSnapshotAgeProperty, out string? actual);
            Assert.Equal(expected, actual);
        }
    }

    /// <summary>
    /// A log retention shorter than the deleted-file one, which this library and delta-spark 4.3+ refuse but
    /// delta-spark 4.0 and earlier versions of this library created: the shorter one still wins.
    /// </summary>
    [Theory]
    [InlineData("interval 1 day", null, 86_400_000L)]
    [InlineData("interval 6 days", null, null)]
    [InlineData("interval 0 seconds", "interval 1 day", 0L)]
    public void MaxSnapshotAge_IsTheShorterRetention_OnATableWithTheLogRetentionShorter(
        string log, string? deleted, long? expected)
    {
        var configuration = new Dictionary<string, string> { [LogRetention] = log };
        if (deleted is not null)
            configuration[DeletedFileRetention] = deleted;
        Assert.Equal(expected, IcebergUniversalFormatConverter.ComputedMaxSnapshotAgeMs(configuration));
    }

    [Fact]
    public async Task MaxSnapshotAge_DeltaRetentionOverridesTheIcebergProperty()
    {
        var (table, failures) = await CreateAsync(configuration: UniFormWith(more:
        [
            (IcebergUniversalFormatConverter.IcebergPropertyPrefix + IcebergUniversalFormatConverter.MaxSnapshotAgeProperty, "3600000"),
            (LogRetention, "interval 2 hours"),
            (DeletedFileRetention, "interval 2 hours"),
        ]));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal("7200000",
                (await IcebergAsync()).Metadata.Properties[IcebergUniversalFormatConverter.MaxSnapshotAgeProperty]);
        }
    }

    /// <summary>
    /// Expiry never keeps a snapshot longer than Delta keeps files, whatever <c>history.expire.max-snapshot-age-ms</c>
    /// the Iceberg table holds: one set on Iceberg directly, or left by a conversion that could not read the Delta
    /// version it last converted, may have outgrown the retention. It is capped, not refused, as no Delta change could
    /// remove it.
    /// </summary>
    [Theory]
    [InlineData(null, null, 432_000_000L)]                                  // Iceberg's 5 days, within Delta's 7
    [InlineData("691200000", null, 604_800_000L)]                           // 8 days, capped at the default 7
    [InlineData("691200000", "interval 10 days", 691_200_000L)]             // 8 days, within a 10-day retention
    [InlineData(null, "interval 0 seconds", 0L)]
    [InlineData("3600000", "interval 2 days", 3_600_000L)]                  // shorter than Delta's is kept
    public void TheAgeExpiryUses_IsCappedAtDeltasRetention(string? iceberg, string? deletedFileRetention, long expected)
    {
        var icebergProperties = new Dictionary<string, string>();
        if (iceberg is not null) icebergProperties[IcebergUniversalFormatConverter.MaxSnapshotAgeProperty] = iceberg;
        var delta = new Dictionary<string, string>();
        if (deletedFileRetention is not null) delta[DeletedFileRetention] = deletedFileRetention;
        Assert.Equal(expected, IcebergUniversalFormatConverter.EffectiveMaxSnapshotAgeMs(icebergProperties, delta));
    }

    [Theory]
    [InlineData("518400000", true)]  // 6 days: within the default deleted-file retention of 7
    [InlineData("691200000", false)] // 8 days: past it
    public async Task MaxSnapshotAge_LongerThanDeltasRetention_IsRefused(string age, bool converts)
    {
        var (table, failures) = await CreateAsync(configuration: UniFormWith(more:
            (IcebergUniversalFormatConverter.IcebergPropertyPrefix + IcebergUniversalFormatConverter.MaxSnapshotAgeProperty, age)));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            if (converts)
            {
                await AssertConvertedAsync(table, failures);
                Assert.Equal(age, (await IcebergAsync()).Metadata.Properties[IcebergUniversalFormatConverter.MaxSnapshotAgeProperty]);
            }
            else
            {
                Assert.NotEmpty(failures);
                Assert.All(failures, f => Assert.Contains("should be no less than the min of delta's", f.Exception.Message));
            }
        }
    }
}
