// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Globalization;
using System.Text.Json.Serialization;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>A condition a commit requires of the table's current metadata: the REST catalog spec's
/// <c>TableRequirement</c> (Iceberg Java's <c>UpdateRequirement</c>). A server checks every requirement of a
/// <see cref="TableCommit"/> before it applies the commit's <see cref="TableUpdate"/>s, and refuses the whole commit
/// when one does not hold.</para>
/// <para>Serialized as the REST spec spells it (<c>{"type": "assert-...", ...}</c>), through
/// <see cref="IcebergJsonSerializer"/>.</para>
/// </summary>
[JsonConverter(typeof(TableRequirementConverter))]
public abstract record TableRequirement
{
    private protected TableRequirement()
    {
    }

    /// <summary>The requirement's <c>type</c> in JSON.</summary>
    [JsonIgnore]
    public abstract string Type { get; }

    /// <summary>
    /// Throws <see cref="CommitFailedException"/>, with Iceberg Java's message, when <paramref name="metadata"/> does
    /// not meet the requirement.
    /// </summary>
    /// <param name="metadata">The table's current metadata, or <see langword="null"/> when the table does not
    /// exist.</param>
    /// <exception cref="CommitFailedException">The requirement does not hold.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="metadata"/> is <see langword="null"/>, and the
    /// requirement is about an existing table.</exception>
    public abstract void Validate(TableMetadata? metadata);

    /// <summary>
    /// Checks that each of an operation's <paramref name="requirements"/> holds for the metadata its commit is based
    /// on. A requirement that does not was not decided from that metadata, which is the caller's mistake, not a lost
    /// race, so it throws <see cref="ArgumentException"/>.
    /// </summary>
    internal static void ThrowIfNotMetByBase(
        TableMetadata baseMetadata, IReadOnlyList<TableRequirement> requirements, string parameterName)
    {
        if (requirements is null) throw new ArgumentNullException(parameterName);
        foreach (var requirement in requirements)
        {
            if (requirement is null)
                throw new ArgumentException("A requirement is null.", parameterName);
            try
            {
                requirement.Validate(baseMetadata);
            }
            catch (CommitFailedException e)
            {
                throw new ArgumentException(
                    $"A requirement does not hold for the base table, so it was not decided from it: {e.Message}",
                    parameterName, e);
            }
        }
    }

    private static TableMetadata Existing(TableMetadata? metadata) =>
        metadata ?? throw new ArgumentNullException(nameof(metadata), "The requirement is about an existing table.");

    private static string Text(long value) => value.ToString(CultureInfo.InvariantCulture);

    /// <summary>The table must not exist yet (<c>assert-create</c>). A commit carrying it creates the table.</summary>
    public sealed record AssertCreate : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-create";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            if (metadata is not null)
                throw new CommitFailedException("Requirement failed: table already exists");
        }
    }

    /// <summary>The table's uuid must be <paramref name="Uuid"/>, compared ignoring case
    /// (<c>assert-table-uuid</c>).</summary>
    public sealed record AssertTableUuid(string Uuid) : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-table-uuid";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            var actual = Existing(metadata).TableUuid;
            if (!string.Equals(Uuid, actual, StringComparison.OrdinalIgnoreCase))
                // Java's message names the table's uuid as "expected", and the required one second.
                throw new CommitFailedException($"Requirement failed: UUID does not match: expected {actual} != {Uuid}");
        }
    }

    /// <summary>
    /// The branch or tag <paramref name="Ref"/> must point at <paramref name="SnapshotId"/>, or must not exist when
    /// <paramref name="SnapshotId"/> is <see langword="null"/> (<c>assert-ref-snapshot-id</c>).
    /// </summary>
    public sealed record AssertRefSnapshotId(string Ref, long? SnapshotId) : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-ref-snapshot-id";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            // Java's base.ref(name): the refs the metadata lists. A v1 table that lists none has no main here, even with
            // a current snapshot (Java's parser implies main only when the refs field is missing).
            if (Existing(metadata).Refs.TryGetValue(Ref, out var current))
            {
                var kind = current.Type == SnapshotRefType.Branch ? "branch" : "tag";
                if (SnapshotId is not { } expected)
                    throw new CommitFailedException($"Requirement failed: {kind} {Ref} was created concurrently");
                if (expected != current.SnapshotId)
                    throw new CommitFailedException(
                        $"Requirement failed: {kind} {Ref} has changed: expected id {Text(expected)} != {Text(current.SnapshotId)}");
            }
            else if (SnapshotId is { } missing)
            {
                throw new CommitFailedException($"Requirement failed: branch or tag {Ref} is missing, expected {Text(missing)}");
            }
        }
    }

    /// <summary>The table's last assigned column id must be <paramref name="LastAssignedFieldId"/>
    /// (<c>assert-last-assigned-field-id</c>). It holds for a table that does not exist.</summary>
    public sealed record AssertLastAssignedFieldId(int LastAssignedFieldId) : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-last-assigned-field-id";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            if (metadata is not null && metadata.LastColumnId != LastAssignedFieldId)
                throw new CommitFailedException(
                    $"Requirement failed: last assigned field id changed: expected id {Text(LastAssignedFieldId)} != {Text(metadata.LastColumnId)}");
        }
    }

    /// <summary>The table's current schema must be <paramref name="CurrentSchemaId"/>
    /// (<c>assert-current-schema-id</c>).</summary>
    public sealed record AssertCurrentSchemaId(int CurrentSchemaId) : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-current-schema-id";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            var actual = Existing(metadata).CurrentSchemaId;
            if (actual != CurrentSchemaId)
                throw new CommitFailedException(
                    $"Requirement failed: current schema changed: expected id {Text(CurrentSchemaId)} != {Text(actual)}");
        }
    }

    /// <summary>The table's last assigned partition field id must be <paramref name="LastAssignedPartitionId"/>
    /// (<c>assert-last-assigned-partition-id</c>). It holds for a table that does not exist.</summary>
    public sealed record AssertLastAssignedPartitionId(int LastAssignedPartitionId) : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-last-assigned-partition-id";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            if (metadata is not null && metadata.LastPartitionId != LastAssignedPartitionId)
                throw new CommitFailedException(
                    $"Requirement failed: last assigned partition id changed: expected id {Text(LastAssignedPartitionId)} != {Text(metadata.LastPartitionId)}");
        }
    }

    /// <summary>The table's default partition spec must be <paramref name="DefaultSpecId"/>
    /// (<c>assert-default-spec-id</c>).</summary>
    public sealed record AssertDefaultSpecId(int DefaultSpecId) : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-default-spec-id";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            var actual = Existing(metadata).DefaultSpecId;
            if (actual != DefaultSpecId)
                throw new CommitFailedException(
                    $"Requirement failed: default partition spec changed: expected id {Text(DefaultSpecId)} != {Text(actual)}");
        }
    }

    /// <summary>The table's default sort order must be <paramref name="DefaultSortOrderId"/>
    /// (<c>assert-default-sort-order-id</c>).</summary>
    public sealed record AssertDefaultSortOrderId(int DefaultSortOrderId) : TableRequirement
    {
        /// <inheritdoc/>
        public override string Type => "assert-default-sort-order-id";

        /// <inheritdoc/>
        public override void Validate(TableMetadata? metadata)
        {
            var actual = Existing(metadata).DefaultSortOrderId;
            if (actual != DefaultSortOrderId)
                throw new CommitFailedException(
                    $"Requirement failed: default sort order changed: expected id {Text(DefaultSortOrderId)} != {Text(actual)}");
        }
    }

    /// <summary>
    /// The table's ref <paramref name="name"/>, for EW's own decisions: metadata without refs (older v1 writers) has an
    /// implied <c>main</c> branch at its current snapshot, as Iceberg Java's parser gives it when the refs field is
    /// missing. Not for requirements: a server checks those against the refs the metadata lists, and Java keeps an
    /// explicitly empty refs map empty, so there <c>main</c> is absent.
    /// </summary>
    internal static SnapshotRef? FindRef(TableMetadata metadata, string name)
    {
        if (metadata.Refs.TryGetValue(name, out var found))
            return found;
        return name == SnapshotRefs.MainBranch && metadata.Refs.Count == 0 && metadata.CurrentSnapshotId is { } id && id >= 0
            ? SnapshotRef.Branch(id)
            : null;
    }
}
