// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.DeltaLake.Table;
using Ice = global::EngineeredWood.Iceberg;

namespace EngineeredWood.DeltaLake.UniForm.Iceberg.Tests;

/// <summary>
/// The Iceberg properties a conversion takes from Delta follow Delta's: one Delta stops giving is removed from Iceberg,
/// as delta-spark's converter removes it (<c>IcebergConversionTransaction.updateTableMetadata</c> removes the keys the
/// previous Delta metadata gave and the new one does not). Properties set on the Iceberg table directly stay.
/// </summary>
public sealed partial class IcebergConversionTests
{
    private const string Kept = "write.target-file-size-bytes";
    private const string Dropped = "write.parquet.row-group-size-bytes";

    private static Dictionary<string, string> UniFormWithTwoProperties(params (string Key, string Value)[] more) =>
        UniFormWith(more:
        [
            (IcebergUniversalFormatConverter.IcebergPropertyPrefix + Kept, "1024"),
            (IcebergUniversalFormatConverter.IcebergPropertyPrefix + Dropped, "2048"),
            .. more,
        ]);

    /// <summary>Sets <paramref name="key"/> on the Iceberg table, as another Iceberg writer would.</summary>
    private async Task SetOnIcebergAsync(string key, string value)
    {
        var tables = new Ice.FileSystemTables(_resolver);
        var iceberg = await tables.LoadTableAsync(_location);
        var updated = new Ice.TableCommit([], [new Ice.TableUpdate.SetProperties(new Dictionary<string, string> { [key] = value })])
            .Apply(iceberg.Metadata);
        await tables.CommitTableAsync(iceberg, updated);
    }

    [Fact]
    public async Task APropertyUnsetInDelta_IsRemovedFromIceberg_AndOneSetOnIcebergStays()
    {
        var (table, failures) = await CreateAsync(configuration: UniFormWithTwoProperties());
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);
            await SetOnIcebergAsync("owner", "someone");
            var before = (await IcebergAsync()).Metadata.Properties;
            Assert.Equal("2048", before[Dropped]);

            await table.AlterTablePropertiesAsync(null, [IcebergUniversalFormatConverter.IcebergPropertyPrefix + Dropped]);
            await AssertConvertedAsync(table, failures);

            var properties = (await IcebergAsync()).Metadata.Properties;
            Assert.False(properties.ContainsKey(Dropped));
            Assert.Equal("1024", properties[Kept]);
            Assert.Equal("someone", properties["owner"]);
            Assert.Equal(table.CurrentSnapshot.Version.ToString(), properties[IcebergUniversalFormatConverter.DeltaVersionProperty]);
        }
    }

    [Fact]
    public async Task TheMaxSnapshotAgeARetentionSet_IsRemovedWithTheRetention()
    {
        // Both retentions: creation refuses a log retention below the deleted-file one (#1149).
        var (table, failures) = await CreateAsync(configuration: UniFormWith(more:
            [(LogRetention, "interval 2 hours"), (DeletedFileRetention, "interval 2 hours")]));
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            await AssertConvertedAsync(table, failures);
            Assert.Equal("7200000",
                (await IcebergAsync()).Metadata.Properties[IcebergUniversalFormatConverter.MaxSnapshotAgeProperty]);

            // Iceberg's default of 5 days holds again, which Delta's default 7-day retention allows.
            await table.AlterTablePropertiesAsync(null, [LogRetention, DeletedFileRetention]);
            await AssertConvertedAsync(table, failures);
            Assert.False((await IcebergAsync()).Metadata.Properties
                .ContainsKey(IcebergUniversalFormatConverter.MaxSnapshotAgeProperty));
        }
    }

    [Fact]
    public async Task AReplay_RemovesWhatACommitInTheRangeUnset_AndKeepsWhatALaterOneSetAgain()
    {
        var (converter, results) = Replaying();
        var (table, failures) = await CreateAsync(
            configuration: UniFormWithTwoProperties((IcebergUniversalFormatConverter.IcebergPropertyPrefix + "a", "1")),
            converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            converter.On = false;

            string prefix = IcebergUniversalFormatConverter.IcebergPropertyPrefix;
            await table.AlterTablePropertiesAsync(null, [prefix + Dropped, prefix + "a"]);
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            await table.AlterTablePropertiesAsync(new Dictionary<string, string> { [prefix + "a"] = "2" });
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Rows((3, "c", 3, 3, "x"))]);
            await AssertConvertedAsync(table, failures);

            Assert.Equal(IcebergConversionMode.Incremental, results[^1].Mode);
            var properties = (await IcebergAsync()).Metadata.Properties;
            Assert.False(properties.ContainsKey(Dropped));
            Assert.Equal("2", properties["a"]);
            Assert.Equal("1024", properties[Kept]);
        }
    }

    [Fact]
    public async Task AFullConversion_RemovesWhatDeltaUnsetSinceTheLastConversion()
    {
        // One pending commit too many for a replay.
        var (converter, results) = Replaying(maxPendingCommits: 1);
        var (table, failures) = await CreateAsync(configuration: UniFormWithTwoProperties(), converter: converter);
        await using (table)
        {
            await table.WriteAsync([Rows((1, "a", 1, 1, "x"))]);
            converter.On = false;

            await table.AlterTablePropertiesAsync(null, [IcebergUniversalFormatConverter.IcebergPropertyPrefix + Dropped]);
            converter.On = true;
            failures.Clear();
            await table.WriteAsync([Rows((2, "b", 2, 2, "x"))]);
            await AssertConvertedAsync(table, failures);

            Assert.Equal(IcebergConversionMode.Full, results[^1].Mode);
            var properties = (await IcebergAsync()).Metadata.Properties;
            Assert.False(properties.ContainsKey(Dropped));
            Assert.Equal("1024", properties[Kept]);
        }
    }
}
