// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using EngineeredWood.DeltaLake.Actions;
using EngineeredWood.DeltaLake.Concurrency;
using EngineeredWood.DeltaLake.Schema;

namespace EngineeredWood.DeltaLake.Table;

public sealed partial class DeltaTable
{
    private const string SetTablePropertiesOperation = "SET TBLPROPERTIES";
    private const string UnsetTablePropertiesOperation = "UNSET TBLPROPERTIES";

    // Spark keeps the table comment in metaData.description, and SET / UNSET TBLPROPERTIES ('comment' ...) change it.
    private const string CommentProperty = "comment";

    // Keys the table derives itself, which a caller neither sets nor unsets: the column-mapping high-water mark, the
    // in-commit-timestamp enablement pair, the row-tracking column names fixed when row tracking was turned on, and
    // keys that are not table properties at all (Spark's ALTER refuses location, provider and clusteringColumns).
    private static readonly HashSet<string> ManagedProperties = new(StringComparer.Ordinal)
    {
        ColumnMapping.MaxColumnIdKey,
        Log.InCommitTimestamp.EnablementVersionKey,
        Log.InCommitTimestamp.EnablementTimestampKey,
        DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowIdColumnNameKey,
        DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowCommitVersionColumnNameKey,
        "location",
        "provider",
        "clusteringColumns",
    };

    /// <summary>
    /// Sets and unsets table properties in one <c>metaData</c> commit: <c>ALTER TABLE … SET TBLPROPERTIES</c> and
    /// <c>ALTER TABLE … UNSET TBLPROPERTIES</c>, together. The table's other properties are kept. The commit is
    /// validated as table creation validates its properties, against the table as it would leave it, so a change
    /// that is only valid as a whole goes in one call: turning UniForm on for an existing table takes
    /// <c>delta.columnMapping.mode = name</c>, <c>delta.enableIcebergCompatV2 = true</c> and
    /// <c>delta.universalFormat.enabledFormats = iceberg</c> at once.
    ///
    /// <para><b>Keys.</b> A <c>delta.</c> key naming one of delta-spark's table configs is stored in that config's
    /// own spelling, whatever case it is given in, and a <c>delta.universalformat.config.</c> key is stored
    /// lower-cased, as Spark stores them. Other keys are kept as given, an unknown <c>delta.</c> one included (Spark
    /// refuses that). <c>comment</c> sets or clears the table's description rather than a property, as in Spark. Two
    /// spellings of one key may not be given, nor may a key be both set and unset.</para>
    ///
    /// <para><b>Features.</b> A property that enables a table feature declares it in the protocol, as at creation:
    /// deletion vectors, change data feed, in-commit timestamps (stamped with the version they start at), type
    /// widening, V2 checkpoints, variant shredding, IcebergCompat, row tracking and column mapping.
    /// <c>delta.feature.&lt;name&gt; = supported</c>, <c>delta.minReaderVersion</c> and <c>delta.minWriterVersion</c>
    /// raise the protocol and are not stored. The protocol is never lowered.</para>
    ///
    /// <para><b>What is refused</b>, with nothing committed:</para>
    /// <list type="bullet">
    /// <item>Column mapping changes other than <c>none</c> to <c>name</c>
    /// (<see cref="DeltaTableErrorCodes.UnsupportedColumnMappingModeChange"/>, as Spark). Turning column mapping on
    /// gives each column its own name as its physical name, as Spark does, so the files already written stay
    /// readable. Turning it off is <see cref="DeltaTableErrorCodes.ColumnMappingRemovalNotSupported"/>: Spark rewrites
    /// the data for that.</item>
    /// <item>Row tracking, or its feature, on a table with files that carry no row ids
    /// (<see cref="DeltaTableErrorCodes.RowTrackingBackfillNotSupported"/>): Spark backfills them first. A table that
    /// supported row tracking from creation can turn it on.</item>
    /// <item>IcebergCompat rules, as delta-spark 4.4 enforces them (<see cref="DeltaErrorCodes.IcebergCompatViolation"/>):
    /// V3 cannot be turned off, nor can its row tracking; one version at a time; column mapping must be on or turned
    /// on in the same call; V1 and V2 refuse deletion vectors, and also refuse a table whose files still carry one.
    /// V3 turns row tracking on when the call leaves the property out. Turning V1 or V2 off also drops
    /// <c>iceberg</c> from <c>delta.universalFormat.enabledFormats</c>, as Spark does, and <c>iceberg</c> there
    /// without IcebergCompat is <see cref="DeltaTableErrorCodes.UniversalFormatViolation"/>.</item>
    /// <item><c>delta.constraints.*</c> (<see cref="DeltaTableErrorCodes.UseAddConstraints"/>: use
    /// <see cref="AddConstraintAsync"/>), <c>delta.feature.clustering</c>
    /// (<see cref="DeltaTableErrorCodes.AlterClusteringFeatureViaProperty"/>), and keys the table manages itself
    /// (<see cref="DeltaTableErrorCodes.CannotModifyTableProperty"/>). Unsetting a constraint is allowed: it drops
    /// it, as in Spark.</item>
    /// <item>Unsetting a key the table does not have, unless <paramref name="ifExists"/>
    /// (<see cref="DeltaTableErrorCodes.UnsetNonExistentProperty"/>).</item>
    /// <item>Values creation refuses too: an invalid <c>delta.isolationLevel</c> or data-skipping property, and
    /// UniForm without a registered converter (<see cref="DeltaTableErrorCodes.UniversalFormatNotMaintained"/>).</item>
    /// </list>
    ///
    /// <para><b>Concurrency.</b> The commit reads no data, as Spark's ALTER reads none, so it rebases past a concurrent
    /// append, delete or update and aborts only on a concurrent change to the metadata or protocol. A concurrent
    /// writer that loses to it fails with <see cref="DeltaErrorCodes.MetadataChanged"/>. The one exception is a call
    /// that adds row tracking to the protocol: it conflicts with any concurrent append, whose files would have no row
    /// ids.</para>
    ///
    /// <para><b>History.</b> The commit is recorded as <c>SET TBLPROPERTIES</c> (<c>properties</c>: the keys set, as
    /// JSON) or <c>UNSET TBLPROPERTIES</c> (<c>properties</c>: the keys unset, as a JSON array; <c>ifExists</c>), as
    /// Spark records them. A call that does both is recorded as <c>SET TBLPROPERTIES</c> with the unset keys under
    /// <c>unsetProperties</c>, which Spark has no counterpart for.</para>
    /// </summary>
    /// <param name="set">The properties to set, or null.</param>
    /// <param name="unset">The properties to remove, or null.</param>
    /// <param name="ifExists">Whether unsetting a key the table does not have is allowed. The commit is made
    /// either way.</param>
    /// <param name="cancellationToken">Cancels the commit.</param>
    /// <param name="commitProperties">The caller's own metadata for the commit.</param>
    /// <returns>The committed version.</returns>
    /// <exception cref="ArgumentException">Neither <paramref name="set"/> nor <paramref name="unset"/> names a key, a
    /// key is null or empty, two keys are spellings of one property, or a key is both set and unset.</exception>
    /// <exception cref="DeltaFormatException">The change is refused; see above.</exception>
    /// <exception cref="DeltaConflictException">A concurrent commit changed the table's metadata or protocol.</exception>
    public async ValueTask<long> AlterTablePropertiesAsync(
        IReadOnlyDictionary<string, string>? set,
        IReadOnlyCollection<string>? unset = null,
        bool ifExists = false,
        CancellationToken cancellationToken = default,
        CommitProperties? commitProperties = null)
    {
        ThrowIfDisposed();
        var snapshot = CurrentSnapshot;
        ValidateWriteSupport(snapshot);

        var change = PlanTablePropertyChange(snapshot, set, unset, ifExists);
        EnsureUniversalFormatMaintained(change.Metadata.Configuration, _options);

        var actions = new List<DeltaAction>(2);
        if (change.Protocol is not null)
            actions.Add(change.Protocol);
        actions.Add(change.Metadata);
        EnsureNoInvalidIsolationLevelIntroduced(snapshot, actions);

        var reads = change.AddsRowTracking ? new ReadSet { WholeTable = true } : ReadSet.Blind;
        return await CommitOccAsync(
            snapshot, actions, reads, IsolationLevel.WriteSerializable, change.Operation,
            rebaseSafe: true, cancellationToken, isBlindAppend: false, commitProperties: commitProperties,
            operationParameters: change.OperationParameters).ConfigureAwait(false);
    }

    /// <summary>What <see cref="AlterTablePropertiesAsync"/> commits.</summary>
    internal sealed record TablePropertyChange(
        MetadataAction Metadata,
        ProtocolAction? Protocol,
        bool AddsRowTracking,
        string Operation,
        IReadOnlyDictionary<string, string> OperationParameters);

    /// <summary>
    /// The <c>metaData</c> and protocol <see cref="AlterTablePropertiesAsync"/> commits on <paramref name="snapshot"/>,
    /// validated; see that method for the rules.
    /// </summary>
    internal static TablePropertyChange PlanTablePropertyChange(
        Snapshot.Snapshot snapshot,
        IReadOnlyDictionary<string, string>? set,
        IReadOnlyCollection<string>? unset,
        bool ifExists)
    {
        var (toSet, toUnset) = CanonicalPropertyChange(set, unset);
        var baseMetadata = snapshot.Metadata;
        var baseProtocol = snapshot.Protocol;
        var baseConfiguration = baseMetadata.Configuration ?? new Dictionary<string, string>();

        foreach (string key in toSet.Keys)
            RefuseUnsettable(key, setting: true);
        foreach (string key in toUnset)
            RefuseUnsettable(key, setting: false);

        // ── The configuration as the call leaves it ──
        var configuration = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in baseConfiguration)
            configuration[pair.Key] = pair.Value;
        string? description = baseMetadata.Description;

        foreach (string key in toUnset)
        {
            // CreateAsync keeps a caller's "comment" in the configuration, not the description; either one counts.
            bool existed = RemoveEverySpelling(configuration, key);
            if (key == CommentProperty)
            {
                existed |= description is not null;
                description = null;
            }
            if (!existed && !ifExists)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.UnsetNonExistentProperty,
                    $"Attempted to unset non-existent property '{key}' in the table. Pass ifExists to unset it only "
                    + "if it is set.");
            }
        }

        // delta.feature.* and the protocol versions go into the protocol, as at creation, and are not stored.
        var protocolProperties = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in toSet)
        {
            if (pair.Key == CommentProperty)
            {
                RemoveEverySpelling(configuration, pair.Key);
                description = pair.Value;
            }
            else if (TableFeatureProperties.IsProtocolProperty(pair.Key))
                protocolProperties[pair.Key] = pair.Value;
            else
            {
                RemoveEverySpelling(configuration, pair.Key);
                configuration[pair.Key] = pair.Value;
            }
        }
        var declaredFeatures = TableFeatureProperties.Extract(protocolProperties);
        var (requestedReader, requestedWriter) = TableFeatureProperties.ExtractRequestedVersions(protocolProperties);

        // Spark reads the mode without regard to case; this library reads it lower-case.
        if (toSet.ContainsKey(ColumnMapping.ModeKey))
            configuration[ColumnMapping.ModeKey] = configuration[ColumnMapping.ModeKey].ToLowerInvariant();

        // ── IcebergCompat's own adjustments, as delta-spark 4.4 makes them on an existing table ──
        var baseCompat = IcebergCompat.GetVersion(baseConfiguration);
        var compat = IcebergCompat.GetVersion(configuration);
        string rowTrackingKey = DeltaLake.RowTracking.RowTrackingConfig.EnableKey;
        if (compat == IcebergCompatVersion.V3)
        {
            // RequireRowTracking is the one requirement Spark turns on by itself on an existing table
            // (autoEnableOnExistingTable). It would also put the property back after an UNSET; this refuses that instead,
            // so that a caller who asked for row tracking to go is told it cannot.
            if (toUnset.Contains(rowTrackingKey))
            {
                throw new DeltaFormatException(
                    DeltaErrorCodes.IcebergCompatViolation,
                    $"'{rowTrackingKey}' cannot be unset: IcebergCompatV3 requires row tracking.");
            }
            if (!configuration.ContainsKey(rowTrackingKey))
                configuration[rowTrackingKey] = "true";
        }
        EnsureSingleIcebergCompatVersion(baseConfiguration, configuration);
        var formats = UniversalFormat.GetEnabledFormats(configuration);
        if (baseCompat != IcebergCompatVersion.None && compat == IcebergCompatVersion.None
            && formats.Contains(IcebergFormat))
        {
            // UniversalFormat.enforceIcebergInvariantsAndDependencies: "IcebergCompat is being disabled. Auto-disabling
            // Universal Format (Iceberg), too."
            var kept = formats.Where(f => f != IcebergFormat).ToList();
            if (kept.Count == 0)
                configuration.Remove(UniversalFormat.EnabledFormatsKey);
            else
                configuration[UniversalFormat.EnabledFormatsKey] = string.Join(",", kept);
            formats = kept;
        }
        if (formats.Contains(IcebergFormat) && compat == IcebergCompatVersion.None
            && (!UniversalFormat.GetEnabledFormats(baseConfiguration).Contains(IcebergFormat)
                || baseCompat != IcebergCompatVersion.None))
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.UniversalFormatViolation,
                $"'{UniversalFormat.EnabledFormatsKey}' names iceberg, which requires IcebergCompat: set "
                + $"'{IcebergCompat.EnableV2Key}' or '{IcebergCompat.EnableV3Key}' to true as well.");
        }
        if (compat is IcebergCompatVersion.V1 or IcebergCompatVersion.V2 && compat != baseCompat
            && snapshot.ActiveFiles.Values.FirstOrDefault(f => f.DeletionVector is not null) is { } withDv)
        {
            throw new DeltaFormatException(
                DeltaErrorCodes.IcebergCompatViolation,
                $"IcebergCompat{compat} cannot be enabled while data files carry deletion vectors ('{withDv.Path}' "
                + "does). Rewrite those files first.");
        }

        // ── Column mapping: none to name only ──
        var schema = snapshot.Schema;
        var baseMode = ColumnMapping.GetMode(baseConfiguration);
        var mode = ColumnMapping.GetMode(configuration);
        if (mode != baseMode)
        {
            if (mode == ColumnMappingMode.None)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.ColumnMappingRemovalNotSupported,
                    $"Column mapping cannot be turned off (from '{baseConfiguration[ColumnMapping.ModeKey]}'): that "
                    + "rewrites every data file under its logical column names, which this library does not do.");
            }
            if (baseMode != ColumnMappingMode.None || mode != ColumnMappingMode.Name)
            {
                throw new DeltaFormatException(
                    DeltaTableErrorCodes.UnsupportedColumnMappingModeChange,
                    $"Changing column mapping mode from '{ModeName(baseMode)}' to '{ModeName(mode)}' is not supported. "
                    + "Only 'none' to 'name' is.");
            }

            // DeltaColumnMapping assigns an existing table's physical names from its logical ones, so every file
            // already written names its columns the way the new mapping does.
            int start = Math.Max(ColumnMapping.GetMaxColumnId(schema), ConfiguredMaxColumnId(configuration));
            var (mapped, maxId) = ColumnMapping.AssignColumnMapping(schema, start, logicalNamesArePhysical: true);
            schema = mapped;
            configuration[ColumnMapping.MaxColumnIdKey] = maxId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }
        if (mode != ColumnMappingMode.None)
        {
            // IcebergCompatV2 and V3 give array elements and map keys/values ids as well, on every metadata update.
            var (filled, filledConfiguration) = FillIcebergNestedIds(schema, configuration);
            schema = filled;
            if (!ReferenceEquals(filledConfiguration, configuration))
            {
                configuration.Clear();
                foreach (var pair in filledConfiguration!)
                    configuration[pair.Key] = pair.Value;
            }
        }

        // ── The protocol: every feature the configuration enables, plus what was declared ──
        var features = FeaturesEnabledBy(configuration, baseProtocol);
        foreach (string feature in declaredFeatures)
        {
            if (string.Equals(feature, "clustering", StringComparison.Ordinal))
                continue; // Extract refuses it; kept off the list regardless
            if (!features.Contains(feature))
                features.Add(feature);
        }
        int floorReader = Math.Max(requestedReader ?? 1, baseProtocol.MinReaderVersion);
        if (requestedWriter is { } writerFloor and < 7)
        {
            var implied = TableFeatureProperties.LegacyWriterFeaturesAtReader(
                new ProtocolAction { MinReaderVersion = floorReader, MinWriterVersion = writerFloor },
                LegacyWriterFeatures);
            foreach (string feature in implied)
            {
                if (!features.Contains(feature))
                    features.Add(feature);
            }
        }
        if (requestedReader is 2 && (requestedWriter ?? baseProtocol.MinWriterVersion) >= 5 && !features.Contains("columnMapping"))
            features.Add("columnMapping");
        TableFeatureProperties.AddRequired(features);

        var protocol = TableFeatureProperties.Declare(baseProtocol, features, LegacyWriterFeatures, LegacyReaderFeatures);
        // An explicit writer 7 or reader 3 does not force table-features mode: Spark's Protocol.merge keeps a legacy
        // version where one describes the feature set exactly (measured on 4.4.1: delta.minWriterVersion = 7 on a
        // (1, 2) table leaves it (1, 2)).
        var protocolChange = SameProtocol(protocol, baseProtocol) ? null : protocol;

        // ── Row tracking: only where every file already has row ids ──
        bool rowTrackingWasSupported = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(baseProtocol);
        bool rowTrackingSupported = DeltaLake.RowTracking.RowTrackingConfig.IsSupported(protocol);
        bool addsRowTracking = rowTrackingSupported && !rowTrackingWasSupported;
        bool enablesRowTracking = DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(configuration)
            && !(rowTrackingWasSupported && DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(baseConfiguration));
        if ((addsRowTracking || enablesRowTracking)
            && snapshot.ActiveFiles.Values.FirstOrDefault(f => f.BaseRowId is null) is { } withoutIds)
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.RowTrackingBackfillNotSupported,
                $"Row tracking cannot be {(addsRowTracking ? "added to" : "enabled on")} this table: data file "
                + $"'{withoutIds.Path}' has no row ids, and giving existing files ids (a backfill) is not something "
                + "this library does.");
        }
        if (rowTrackingSupported)
        {
            string rowIdKey = DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowIdColumnNameKey;
            string rowVersionKey = DeltaLake.RowTracking.RowTrackingConfig.MaterializedRowCommitVersionColumnNameKey;
            if (!configuration.ContainsKey(rowIdKey) || !configuration.ContainsKey(rowVersionKey))
            {
                var (rowIdColumn, rowVersionColumn) =
                    DeltaLake.RowTracking.RowTrackingConfig.GenerateMaterializedColumnNames();
                if (!configuration.ContainsKey(rowIdKey))
                    configuration[rowIdKey] = rowIdColumn;
                if (!configuration.ContainsKey(rowVersionKey))
                    configuration[rowVersionKey] = rowVersionColumn;
            }
        }

        EnsureRetentionOrder(baseConfiguration, configuration);

        // ── What creation validates ──
        DataSkippingStatsColumns.Validate(schema, baseMetadata.PartitionColumns, configuration);
        Stats.StatsColumnSelection.Validate(configuration);

        var metadata = baseMetadata with
        {
            Configuration = configuration,
            Description = description,
            SchemaString = ReferenceEquals(schema, snapshot.Schema)
                ? baseMetadata.SchemaString
                : DeltaSchemaSerializer.Serialize(schema),
        };

        var (operation, parameters) = TablePropertyOperation(toSet, toUnset, ifExists);
        return new TablePropertyChange(metadata, protocolChange, addsRowTracking, operation, parameters);
    }

    private const string IcebergFormat = "iceberg";

    private const string LogRetentionKey = "delta.logRetentionDuration";
    private const string DeletedFileRetentionKey = "delta.deletedFileRetentionDuration";

    /// <summary>
    /// Refuses a log retention shorter than the deleted-file retention, defaults included (30 days and 7), as Spark
    /// refuses it at creation and on every property change (measured on 4.4.1: "The table property
    /// delta.logRetentionDuration(2 days) needs to be greater than or equal to delta.deletedFileRetentionDuration(7
    /// days)"; 4.3.1 refuses it too, 4.0.0 accepts it). Only where the call changes either, and only for values this
    /// library can parse.
    /// </summary>
    private static void EnsureRetentionOrder(
        IReadOnlyDictionary<string, string> baseConfiguration, IReadOnlyDictionary<string, string> configuration)
    {
        if (Value(baseConfiguration, LogRetentionKey) == Value(configuration, LogRetentionKey)
            && Value(baseConfiguration, DeletedFileRetentionKey) == Value(configuration, DeletedFileRetentionKey))
        {
            return;
        }
        if (Retention(configuration, LogRetentionKey, TimeSpan.FromDays(30)) is not { } log
            || Retention(configuration, DeletedFileRetentionKey, TimeSpan.FromDays(7)) is not { } deleted
            || log >= deleted)
        {
            return;
        }
        throw new DeltaFormatException(
            DeltaTableErrorCodes.LogRetentionBelowDeletedFileRetention,
            $"The table property {LogRetentionKey} ({log}) needs to be greater than or equal to "
            + $"{DeletedFileRetentionKey} ({deleted}).");

        static string? Value(IReadOnlyDictionary<string, string> c, string key) =>
            c.TryGetValue(key, out string? value) ? value : null;

        static TimeSpan? Retention(IReadOnlyDictionary<string, string> c, string key, TimeSpan fallback) =>
            !c.TryGetValue(key, out string? raw) ? fallback
            : IntervalParser.TryParse(raw, out var parsed) ? parsed
            : null;
    }

    /// <summary>
    /// Refuses IcebergCompat V1 and V2 together, as delta-spark's CheckOnlySingleVersionEnabled does at creation and on
    /// every property change (measured on 4.0.0 and 4.4.1). <see cref="IcebergCompat.Validate"/> covers the pairs with
    /// V3 in them. Only where <paramref name="configuration"/> makes the pair, so that a table already holding one is
    /// not stopped from being altered.
    /// </summary>
    private static void EnsureSingleIcebergCompatVersion(
        IReadOnlyDictionary<string, string> baseConfiguration, IReadOnlyDictionary<string, string> configuration)
    {
        if (EnablesBothV1AndV2(configuration) && !EnablesBothV1AndV2(baseConfiguration))
        {
            throw new DeltaFormatException(
                DeltaErrorCodes.IcebergCompatViolation,
                $"Only one IcebergCompat version can be enabled: '{IcebergCompat.EnableV1Key}' and "
                + $"'{IcebergCompat.EnableV2Key}' are both true.");
        }
    }

    private static bool EnablesBothV1AndV2(IReadOnlyDictionary<string, string> configuration)
    {
        static bool On(IReadOnlyDictionary<string, string> c, string key) =>
            c.TryGetValue(key, out string? value) && string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);
        return On(configuration, IcebergCompat.EnableV1Key) && On(configuration, IcebergCompat.EnableV2Key);
    }

    private static string ModeName(ColumnMappingMode mode) => mode switch
    {
        ColumnMappingMode.Id => "id",
        ColumnMappingMode.Name => "name",
        _ => "none",
    };

    private static int ConfiguredMaxColumnId(IReadOnlyDictionary<string, string> configuration) =>
        configuration.TryGetValue(ColumnMapping.MaxColumnIdKey, out string? raw)
        && int.TryParse(raw, System.Globalization.NumberStyles.Integer,
            System.Globalization.CultureInfo.InvariantCulture, out int id)
            ? id
            : 0;

    /// <summary>
    /// Removes <paramref name="canonicalKey"/> from <paramref name="configuration"/> in every spelling that canonicalizes
    /// to it. Versions of this library before #1149 kept a key at creation as the caller spelled it, so a table may
    /// hold, say, <c>delta.universalformat.config.iceberg.Write.Thing</c>: a SET or UNSET of that key, in any spelling,
    /// then replaces or removes it rather than leaving it beside the canonical spelling. Keys the call does not name
    /// stay as they are.
    /// </summary>
    /// <returns>Whether any spelling was present.</returns>
    private static bool RemoveEverySpelling(Dictionary<string, string> configuration, string canonicalKey)
    {
        bool removed = configuration.Remove(canonicalKey);
        foreach (string existing in configuration.Keys.ToList())
        {
            if (TablePropertyKeys.Canonical(existing) == canonicalKey)
                removed |= configuration.Remove(existing);
        }
        return removed;
    }

    /// <summary>
    /// The keys to set and unset, each in the spelling Spark stores it under; refuses an empty call, an empty key, two
    /// spellings of one key and a key named on both sides.
    /// </summary>
    private static (Dictionary<string, string> Set, List<string> Unset) CanonicalPropertyChange(
        IReadOnlyDictionary<string, string>? set, IReadOnlyCollection<string>? unset)
    {
        foreach (var pair in set ?? new Dictionary<string, string>())
        {
            if (string.IsNullOrEmpty(pair.Key))
                throw new ArgumentException("A property key is null or empty.", nameof(set));
            if (pair.Value is null)
                throw new ArgumentException($"Property '{pair.Key}' has a null value.", nameof(set));
        }
        var toSet = TablePropertyKeys.Canonicalize(set ?? new Dictionary<string, string>(), nameof(set));

        var toUnset = new List<string>();
        var unsetGivenAs = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (string? key in unset ?? [])
        {
            if (string.IsNullOrEmpty(key))
                throw new ArgumentException("A property key is null or empty.", nameof(unset));
            string canonical = TablePropertyKeys.Canonical(key!);
            if (toSet.ContainsKey(canonical))
            {
                throw new ArgumentException(
                    $"Property '{canonical}' is both set and unset.", nameof(unset));
            }
            if (unsetGivenAs.TryGetValue(canonical, out string? other))
            {
                // The same key twice is harmless; two spellings of it are refused, as they are in set.
                if (!string.Equals(other, key, StringComparison.Ordinal))
                {
                    throw new ArgumentException(
                        $"'{other}' and '{key}' are two spellings of the table property '{canonical}'. Give it once.",
                        nameof(unset));
                }
                continue;
            }
            unsetGivenAs.Add(canonical, key!);
            toUnset.Add(canonical);
        }

        if (toSet.Count == 0 && toUnset.Count == 0)
            throw new ArgumentException("No property to set or unset.", nameof(set));
        return (toSet, toUnset);
    }

    private static void RefuseUnsettable(string key, bool setting)
    {
        if (ManagedProperties.Contains(key))
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.CannotModifyTableProperty,
                $"The table property '{key}' cannot be {(setting ? "set" : "unset")}: the table manages it.");
        }
        if (setting && key.StartsWith(ConstraintKeyPrefix, StringComparison.OrdinalIgnoreCase))
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.UseAddConstraints,
                $"'{key}' cannot be set as a table property. Add a CHECK constraint with AddConstraintAsync, which "
                + "checks the rows the table already holds.");
        }
        if (setting && string.Equals(key, TableFeatureProperties.Prefix + "clustering", StringComparison.OrdinalIgnoreCase))
        {
            throw new DeltaFormatException(
                DeltaTableErrorCodes.AlterClusteringFeatureViaProperty,
                $"The clustering table feature cannot be declared with '{key}'. Use SetClusteringColumnsAsync.");
        }
    }

    /// <summary>
    /// The table features <paramref name="configuration"/> turns on, before their dependencies: what creation
    /// declares for the same properties.
    /// </summary>
    private static List<string> FeaturesEnabledBy(
        IReadOnlyDictionary<string, string> configuration, ProtocolAction baseProtocol)
    {
        var features = new List<string>();
        if (ColumnMapping.GetMode(configuration) != ColumnMappingMode.None)
            features.Add("columnMapping");
        if (DeletionVectors.DeletionVectorConfig.IsEnabled(configuration))
            features.Add(DeletionVectors.DeletionVectorConfig.FeatureName);
        if (DeltaLake.RowTracking.RowTrackingConfig.IsEnabled(configuration))
            features.Add(DeltaLake.RowTracking.RowTrackingConfig.FeatureName);
        if (Log.InCommitTimestamp.IsEnabled(configuration))
            features.Add("inCommitTimestamp");
        if (DeltaLake.ChangeDataFeed.CdfConfig.IsEnabled(configuration))
            features.Add("changeDataFeed");
        if (Schema.TypeWidening.IsEnabled(configuration))
            features.Add(TypeWideningFeature);
        if (Checkpoint.CheckpointPolicy.WantsV2(configuration))
            features.Add(Checkpoint.CheckpointPolicy.FeatureName);
        // The preview feature, where the table has it, stands for the GA one (as at creation).
        if (VariantShreddingConfig.IsEnabled(configuration)
            && !(baseProtocol.WriterFeatures?.Contains(VariantShreddingConfig.PreviewFeatureName) ?? false))
        {
            features.Add(VariantShreddingConfig.FeatureName);
        }
        var compat = IcebergCompat.GetVersion(configuration);
        if (compat != IcebergCompatVersion.None)
            features.Add(IcebergCompat.FeatureName(compat));
        if (configuration.TryGetValue("delta.appendOnly", out string? appendOnly)
            && string.Equals(appendOnly, "true", StringComparison.OrdinalIgnoreCase))
        {
            features.Add("appendOnly");
        }
        return features;
    }

    private static bool SameProtocol(ProtocolAction a, ProtocolAction b) =>
        a.MinReaderVersion == b.MinReaderVersion
        && a.MinWriterVersion == b.MinWriterVersion
        && SameFeatures(a.ReaderFeatures, b.ReaderFeatures)
        && SameFeatures(a.WriterFeatures, b.WriterFeatures);

    private static bool SameFeatures(IReadOnlyCollection<string>? a, IReadOnlyCollection<string>? b) =>
        (a is null || a.Count == 0)
            ? b is null || b.Count == 0
            : b is not null && a.Count == b.Count && a.All(b.Contains);

    /// <summary>The <c>commitInfo</c> operation and parameters, as Spark records them.</summary>
    private static (string Operation, IReadOnlyDictionary<string, string> Parameters) TablePropertyOperation(
        Dictionary<string, string> set, List<string> unset, bool ifExists)
    {
        var parameters = new Dictionary<string, string>(StringComparer.Ordinal);
        if (set.Count > 0)
        {
            parameters["properties"] = Json(writer =>
            {
                writer.WriteStartObject();
                foreach (var pair in set)
                    writer.WriteString(pair.Key, pair.Value);
                writer.WriteEndObject();
            });
        }
        if (unset.Count > 0)
        {
            parameters[set.Count > 0 ? "unsetProperties" : "properties"] = Json(writer =>
            {
                writer.WriteStartArray();
                foreach (string key in unset)
                    writer.WriteStringValue(key);
                writer.WriteEndArray();
            });
            parameters["ifExists"] = ifExists ? "true" : "false";
        }
        return (set.Count > 0 ? SetTablePropertiesOperation : UnsetTablePropertiesOperation, parameters);

        static string Json(Action<Utf8JsonWriter> write)
        {
            using var stream = new MemoryStream();
            using (var writer = new Utf8JsonWriter(
                stream, new JsonWriterOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping }))
                write(writer);
            return Encoding.UTF8.GetString(stream.ToArray());
        }
    }
}
