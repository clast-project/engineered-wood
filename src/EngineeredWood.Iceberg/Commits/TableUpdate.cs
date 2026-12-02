// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json.Serialization;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>One change to a table's metadata: the REST catalog spec's <c>TableUpdate</c> (Iceberg Java's
/// <c>MetadataUpdate</c>). A <see cref="TableCommit"/> carries a list of them, which a server applies in order to the
/// table's current metadata, as <see cref="TableCommit.Apply(TableMetadata?, string?)"/> does.</para>
/// <para>Serialized as the REST spec spells it (<c>{"action": "...", ...}</c>), through
/// <see cref="IcebergJsonSerializer"/>.</para>
/// </summary>
[JsonConverter(typeof(TableUpdateConverter))]
public abstract record TableUpdate
{
    /// <summary>
    /// The id that <see cref="SetCurrentSchema"/>, <see cref="SetDefaultSpec"/> and <see cref="SetDefaultSortOrder"/>
    /// take to mean the schema, spec or sort order the same commit added last. A server assigns the ids of what a commit
    /// adds, so a client names a new one this way.
    /// </summary>
    public const int LastAdded = -1;

    private protected TableUpdate()
    {
    }

    /// <summary>The update's <c>action</c> in JSON.</summary>
    [JsonIgnore]
    public abstract string Action { get; }

    internal abstract void ApplyTo(MetadataBuilder builder);

    /// <summary>Sets the table's uuid (<c>assign-uuid</c>). Iceberg Java's server accepts a different uuid for an
    /// existing table, and so does <see cref="TableCommit.Apply(TableMetadata?, string?)"/>.</summary>
    public sealed record AssignUuid(string Uuid) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "assign-uuid";

        internal override void ApplyTo(MetadataBuilder builder) => builder.AssignUuid(Uuid);
    }

    /// <summary>Upgrades the table to <paramref name="FormatVersion"/> (<c>upgrade-format-version</c>). The same
    /// version changes nothing; a lower one is refused.</summary>
    public sealed record UpgradeFormatVersion(int FormatVersion) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "upgrade-format-version";

        internal override void ApplyTo(MetadataBuilder builder) => builder.UpgradeFormatVersion(FormatVersion);
    }

    /// <summary>
    /// Adds <paramref name="Schema"/> (<c>add-schema</c>). The server assigns its id: that of an identical schema the
    /// table already has (then nothing is added), or one past the highest. Its JSON carries <c>last-column-id</c>, the
    /// schema's highest field id, which servers ignore.
    /// </summary>
    public sealed record AddSchema(Schema Schema) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "add-schema";

        internal override void ApplyTo(MetadataBuilder builder) => builder.AddSchema(Schema);
    }

    /// <summary>Makes schema <paramref name="SchemaId"/> current, or the one this commit added last for
    /// <see cref="LastAdded"/> (<c>set-current-schema</c>).</summary>
    public sealed record SetCurrentSchema(int SchemaId) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-current-schema";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetCurrentSchema(SchemaId);
    }

    /// <summary>
    /// Adds the partition spec <paramref name="Spec"/> (<c>add-spec</c>), against the schema current when it is applied.
    /// The server assigns its id: that of a spec with the same fields (source, transform and name), or one past the
    /// highest. Its fields keep their ids.
    /// </summary>
    public sealed record AddPartitionSpec(PartitionSpec Spec) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "add-spec";

        internal override void ApplyTo(MetadataBuilder builder) => builder.AddPartitionSpec(Spec);
    }

    /// <summary>Makes spec <paramref name="SpecId"/> the default, or the one this commit added last for
    /// <see cref="LastAdded"/> (<c>set-default-spec</c>).</summary>
    public sealed record SetDefaultSpec(int SpecId) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-default-spec";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetDefaultSpec(SpecId);
    }

    /// <summary>
    /// Adds the sort order <paramref name="SortOrder"/> (<c>add-sort-order</c>). The server assigns its id: 0 for the
    /// unsorted order, that of an order with the same fields, or one past the highest.
    /// </summary>
    public sealed record AddSortOrder(SortOrder SortOrder) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "add-sort-order";

        internal override void ApplyTo(MetadataBuilder builder) => builder.AddSortOrder(SortOrder);
    }

    /// <summary>Makes sort order <paramref name="SortOrderId"/> the default, or the one this commit added last for
    /// <see cref="LastAdded"/> (<c>set-default-sort-order</c>).</summary>
    public sealed record SetDefaultSortOrder(int SortOrderId) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-default-sort-order";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetDefaultSortOrder(SortOrderId);
    }

    /// <summary>
    /// Adds <paramref name="Snapshot"/> (<c>add-snapshot</c>) without moving any branch; a <see cref="SetSnapshotRef"/>
    /// after it does that. From v3 the snapshot must carry a <c>first-row-id</c> no lower than the table's
    /// <c>next-row-id</c>, which then advances by its <c>added-rows</c>.
    /// </summary>
    public sealed record AddSnapshot(Snapshot Snapshot) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "add-snapshot";

        internal override void ApplyTo(MetadataBuilder builder) => builder.AddSnapshot(Snapshot);
    }

    /// <summary>
    /// Points the branch or tag <paramref name="RefName"/> at <paramref name="Ref"/>'s snapshot, with its retention
    /// (<c>set-snapshot-ref</c>). Setting <c>main</c> makes that snapshot current.
    /// </summary>
    public sealed record SetSnapshotRef(string RefName, SnapshotRef Ref) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-snapshot-ref";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetRef(RefName, Ref);
    }

    /// <summary>Removes the branch or tag <paramref name="RefName"/> (<c>remove-snapshot-ref</c>). Removing
    /// <c>main</c> leaves the table without a current snapshot.</summary>
    public sealed record RemoveSnapshotRef(string RefName) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-snapshot-ref";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemoveRef(RefName);
    }

    /// <summary>Removes the snapshots <paramref name="SnapshotIds"/>, their statistics and the refs that point at
    /// them (<c>remove-snapshots</c>). Ids the table does not have are ignored.</summary>
    public sealed record RemoveSnapshots(IReadOnlyList<long> SnapshotIds) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-snapshots";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemoveSnapshots(SnapshotIds);
    }

    /// <summary>Sets the table's location (<c>set-location</c>). A trailing separator is dropped.</summary>
    public sealed record SetLocation(string Location) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-location";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetLocation(Location);
    }

    /// <summary>
    /// Sets table properties (<c>set-properties</c>). They are stored as given: a server does not treat the reserved
    /// properties specially (<c>format-version</c> is stored, not applied), so a client sends
    /// <see cref="UpgradeFormatVersion"/> and <see cref="AssignUuid"/> instead.
    /// </summary>
    public sealed record SetProperties(IReadOnlyDictionary<string, string> Updates) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-properties";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetProperties(Updates);
    }

    /// <summary>Removes table properties (<c>remove-properties</c>).</summary>
    public sealed record RemoveProperties(IReadOnlyList<string> Removals) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-properties";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemoveProperties(Removals);
    }

    /// <summary>Sets the statistics file of a snapshot, replacing any it had (<c>set-statistics</c>).</summary>
    public sealed record SetStatistics(StatisticsFile Statistics) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-statistics";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetStatistics(Statistics);
    }

    /// <summary>Removes the statistics file of snapshot <paramref name="SnapshotId"/>
    /// (<c>remove-statistics</c>).</summary>
    public sealed record RemoveStatistics(long SnapshotId) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-statistics";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemoveStatistics(SnapshotId);
    }

    /// <summary>Sets the partition-statistics file of a snapshot, replacing any it had
    /// (<c>set-partition-statistics</c>).</summary>
    public sealed record SetPartitionStatistics(PartitionStatisticsFile PartitionStatistics) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "set-partition-statistics";

        internal override void ApplyTo(MetadataBuilder builder) => builder.SetPartitionStatistics(PartitionStatistics);
    }

    /// <summary>Removes the partition-statistics file of snapshot <paramref name="SnapshotId"/>
    /// (<c>remove-partition-statistics</c>).</summary>
    public sealed record RemovePartitionStatistics(long SnapshotId) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-partition-statistics";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemovePartitionStatistics(SnapshotId);
    }

    /// <summary>Removes partition specs (<c>remove-partition-specs</c>); the default spec cannot be removed.</summary>
    public sealed record RemovePartitionSpecs(IReadOnlyList<int> SpecIds) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-partition-specs";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemoveSpecs(SpecIds);
    }

    /// <summary>Removes schemas (<c>remove-schemas</c>); the current schema cannot be removed.</summary>
    public sealed record RemoveSchemas(IReadOnlyList<int> SchemaIds) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-schemas";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemoveSchemas(SchemaIds);
    }

    /// <summary>Adds an encryption key (<c>add-encryption-key</c>). This library does not encrypt; the key is kept as
    /// given, and a table with keys cannot be read or written by it.</summary>
    public sealed record AddEncryptionKey(EncryptedKey EncryptionKey) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "add-encryption-key";

        internal override void ApplyTo(MetadataBuilder builder) => builder.AddEncryptionKey(EncryptionKey);
    }

    /// <summary>Removes the encryption key <paramref name="KeyId"/> (<c>remove-encryption-key</c>).</summary>
    public sealed record RemoveEncryptionKey(string KeyId) : TableUpdate
    {
        /// <inheritdoc/>
        public override string Action => "remove-encryption-key";

        internal override void ApplyTo(MetadataBuilder builder) => builder.RemoveEncryptionKey(KeyId);
    }
}
