// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.Table;

/// <summary>
/// The spelling delta-spark stores a table property under, for <see cref="DeltaTable.AlterTablePropertiesAsync"/>.
/// </summary>
/// <remarks>
/// <para>delta-spark's catalog runs <c>DeltaConfigs.validateConfigurations</c> over the properties an
/// <c>ALTER TABLE ... SET TBLPROPERTIES</c> names (read from the 4.3.1 and 4.4.1 jars). A <c>delta.</c> key that names
/// one of its configs, in any case, is stored as that config's own key, so <c>delta.ENABLEDELETIONVECTORS</c> is
/// <c>delta.enableDeletionVectors</c>. A key under <c>delta.universalformat.config.</c>, in any case, is stored
/// lower-cased as a whole, and so is a <c>delta.feature.</c> one (measured: Spark's history records
/// <c>delta.feature.changedatafeed</c> for <c>delta.feature.changeDataFeed</c>). Anything else is kept as given.</para>
/// <para>The list is the <c>buildConfig</c> keys of <c>DeltaConfigs</c> in delta-spark 4.4.1. Spark refuses a
/// <c>delta.</c> key it does not know (<c>DELTA_UNKNOWN_CONFIGURATION</c>); this library keeps it, as table creation
/// does.</para>
/// </remarks>
internal static class TablePropertyKeys
{
    private const string DeltaPrefix = "delta.";

    /// <summary>The prefix whose keys Spark lower-cases, as Spark spells it.</summary>
    public const string UniversalFormatConfigPrefix = "delta.universalformat.config.";

    private static readonly Dictionary<string, string> Known = BuildKnown(
        "appendOnly",
        "autoOptimize",
        "autoOptimize.autoCompact",
        "autoOptimize.optimizeWrite",
        "castIcebergTimeType",
        "checkpoint.writeStatsAsJson",
        "checkpoint.writeStatsAsStruct",
        "checkpointInterval",
        "checkpointPolicy",
        "checkpointRetentionDuration",
        "columnMapping.maxColumnId",
        "columnMapping.mode",
        "compatibility.symlinkFormatManifest.enabled",
        "coordinatedCommits.commitCoordinator-preview",
        "coordinatedCommits.commitCoordinatorConf-preview",
        "coordinatedCommits.tableConf-preview",
        "dataSkippingNumIndexedCols",
        "dataSkippingStatsColumns",
        "dataSkippingStringPrefixLength",
        "deletedFileRetentionDuration",
        "dropFeatureTruncateHistory.retentionDuration",
        "enableChangeDataCapture",
        "enableChangeDataFeed",
        "enableDeletionVectors",
        "enableExpiredLogCleanup",
        "enableFullRetentionRollback",
        "enableIcebergCompatV1",
        "enableIcebergCompatV2",
        "enableIcebergCompatV3",
        "enableInCommitTimestamps",
        "enableMaterializePartitionColumnsFeature",
        "enableRowTracking",
        "enableTypeWidening",
        "enableVariantShredding",
        "ignoreIcebergBucketPartition",
        "ignoreProtocolDefaults",
        "inCommitTimestampEnablementTimestamp",
        "inCommitTimestampEnablementVersion",
        "isolationLevel",
        "logRetentionDuration",
        "minReaderVersion",
        "minWriterVersion",
        "parquet.format.version",
        "randomPrefixLength",
        "randomizeFilePrefixes",
        "redirectReaderWriter-preview",
        "redirectWriterOnly-preview",
        "requireCheckpointProtectionBeforeVersion",
        "rowTrackingSuspended",
        "sampleRetentionDuration",
        "setTransactionRetentionDuration",
        "universalFormat.enabledFormats",
        "universalFormat.iceberg.atomicConversion.supported",
        "writePartitionColumnsToParquet");

    private static Dictionary<string, string> BuildKnown(params string[] names)
    {
        var known = new Dictionary<string, string>(names.Length, StringComparer.OrdinalIgnoreCase);
        foreach (string name in names)
            known[name] = DeltaPrefix + name;
        return known;
    }

    /// <summary>
    /// <paramref name="key"/> as Spark stores it: a known <c>delta.</c> config in its own spelling, a
    /// <c>delta.universalformat.config.</c> or <c>delta.feature.</c> key lower-cased, and anything else unchanged.
    /// </summary>
    public static string Canonical(string key)
    {
        if (!key.StartsWith(DeltaPrefix, StringComparison.OrdinalIgnoreCase))
            return key;
        if (key.StartsWith(UniversalFormatConfigPrefix, StringComparison.OrdinalIgnoreCase)
            || key.StartsWith(TableFeatureProperties.Prefix, StringComparison.OrdinalIgnoreCase))
        {
            return key.ToLowerInvariant();
        }
        return Known.TryGetValue(key.Substring(DeltaPrefix.Length), out string? canonical) ? canonical : key;
    }
}
