// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json.Serialization;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>A commit to one table as the REST catalog spec expresses it: <see cref="TableRequirement"/>s the table's current
/// metadata must meet, and <see cref="TableUpdate"/>s to apply to it, in order. This is the body of the REST
/// <c>POST .../tables/{table}</c> request (<c>{"requirements": [...], "updates": [...]}</c>), and
/// <see cref="Apply(TableMetadata?, string?)"/> is what a server does with it.</para>
/// <para>A commit with an <see cref="TableRequirement.AssertCreate"/> creates the table: it may carry no other
/// requirement, and its updates build the metadata from nothing.</para>
/// </summary>
/// <param name="Requirements">What the table's current metadata must meet.</param>
/// <param name="Updates">The changes, applied in order.</param>
[JsonConverter(typeof(TableCommitConverter))]
public sealed partial record TableCommit(IReadOnlyList<TableRequirement> Requirements, IReadOnlyList<TableUpdate> Updates)
{
    /// <summary>
    /// <para>Checks the requirements against <paramref name="current"/> and applies the updates to it, as Iceberg
    /// Java 1.12's REST server does (<c>CatalogHandlers.updateTable</c> over <c>TableMetadata.Builder</c>). The result's
    /// metadata log gains <paramref name="currentMetadataLocation"/>, the file <paramref name="current"/> was read from,
    /// trimmed to <c>write.metadata.previous-versions-max</c>; its <c>last-updated-ms</c> is now.</para>
    /// <para>Returns <paramref name="current"/> itself when no update changes anything (as Java's server, which then
    /// writes no new version).</para>
    /// <para>Deviations from Java: format versions above 3 are refused, as everywhere in this library; a partition spec
    /// field without a <c>field-id</c> is refused when the commit is read; a create with no updates is refused rather
    /// than producing no metadata.</para>
    /// </summary>
    /// <param name="current">The table's current metadata, or <see langword="null"/> when it does not exist (only a
    /// create applies then).</param>
    /// <param name="currentMetadataLocation">The file <paramref name="current"/> was read from, for the metadata log;
    /// <see langword="null"/> to log nothing.</param>
    /// <returns>The new metadata, or <paramref name="current"/> when nothing changed.</returns>
    /// <exception cref="CommitFailedException">A requirement does not hold, or an update is behind the table (an
    /// <c>add-snapshot</c> whose sequence number or <c>first-row-id</c> another commit has passed): the client can
    /// retry against newer metadata.</exception>
    /// <exception cref="CommitValidationException">An update cannot be applied to the table (an unknown snapshot,
    /// schema or spec, a downgrade, an incompatible schema, ...), or a create carries another requirement.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="current"/> is <see langword="null"/> and the commit is not
    /// a create.</exception>
    public TableMetadata Apply(TableMetadata? current, string? currentMetadataLocation = null) =>
        Apply(current, currentMetadataLocation, static () => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

    internal TableMetadata Apply(TableMetadata? current, string? currentMetadataLocation, Func<long> clock)
    {
        if (Requirements is null) throw new ArgumentNullException(nameof(Requirements));
        if (Updates is null) throw new ArgumentNullException(nameof(Updates));

        if (Requirements.Any(r => r is TableRequirement.AssertCreate))
            return Create(current, clock);

        if (current is null)
            throw new ArgumentNullException(nameof(current),
                "The table does not exist; only a commit with an assert-create requirement can create it.");
        foreach (var requirement in Requirements)
            requirement.Validate(current);

        var builder = MetadataBuilder.From(current, currentMetadataLocation, clock);
        foreach (var update in Updates)
        {
            try
            {
                update.ApplyTo(builder);
            }
            catch (RetryableCommitValidationException e)
            {
                // CatalogHandlers.commit: the client may succeed against newer metadata, so this is a conflict.
                throw new CommitFailedException($"Validation failed, please retry: {e.Message}");
            }
        }

        return builder.Build()!;
    }

    /// <summary>CatalogHandlers.create: an assert-create commit builds the table from nothing, at the format version of
    /// its first <c>upgrade-format-version</c> (default 2).</summary>
    private TableMetadata Create(TableMetadata? current, Func<long> clock)
    {
        var others = Requirements.Where(r => r is not TableRequirement.AssertCreate).ToList();
        if (others.Count > 0)
            throw new CommitValidationException(
                $"Invalid create requirements: [{string.Join(", ", others.Select(r => r.Type))}]");
        foreach (var requirement in Requirements)
            requirement.Validate(current);
        if (Updates.Count == 0)
            throw new CommitValidationException("Cannot create a table without updates: it needs a schema and a location.");

        int formatVersion = Updates.OfType<TableUpdate.UpgradeFormatVersion>().FirstOrDefault()?.FormatVersion
            ?? TableMetadata.DefaultFormatVersion;
        var builder = MetadataBuilder.Empty(formatVersion, clock);
        // Java's create has no retry to offer, so a refusal Java calls retryable stays a refusal here.
        foreach (var update in Updates)
            update.ApplyTo(builder);
        // Updates that change nothing build nothing (Java's create then has no metadata to commit).
        return builder.Build()
            ?? throw new CommitValidationException("Cannot create a table from updates that change nothing: it needs a schema and a location.");
    }
}
