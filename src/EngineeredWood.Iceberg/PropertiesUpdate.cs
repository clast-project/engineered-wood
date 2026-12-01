// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Sets and removes table properties, as Iceberg Java's <c>UpdateProperties</c> does. Call <see cref="Apply()"/>
/// to produce the updated metadata, and commit it through the catalog.</para>
/// <para>The <see cref="TableMetadata.ReservedProperties"/> are never stored: setting one does nothing, except that
/// setting <c>format-version</c> upgrades the table (<see cref="TableMetadata.UpgradeFormatVersion"/>; a lower
/// version is refused). Removing <c>format-version</c> does nothing.</para>
/// </summary>
public sealed class PropertiesUpdate
{
    private readonly TableMetadata _metadata;
    private readonly Dictionary<string, string> _updates = new(StringComparer.Ordinal);
    private readonly HashSet<string> _removals = new(StringComparer.Ordinal);

    /// <summary>Starts an update of <paramref name="metadata"/>'s properties.</summary>
    public PropertiesUpdate(TableMetadata metadata)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
    }

    /// <summary>Sets <paramref name="key"/> to <paramref name="value"/>.</summary>
    /// <exception cref="ArgumentException">The same update removes <paramref name="key"/>.</exception>
    public PropertiesUpdate Set(string key, string value)
    {
        if (key is null) throw new ArgumentNullException(nameof(key), "Key cannot be null");
        if (value is null) throw new ArgumentNullException(nameof(value), "Value cannot be null");
        if (_removals.Contains(key))
            throw new ArgumentException($"Cannot remove and update the same key: {key}", nameof(key));
        _updates[key] = value;
        return this;
    }

    /// <summary>Removes <paramref name="key"/>. Removing a property the table does not have does nothing.</summary>
    /// <exception cref="ArgumentException">The same update sets <paramref name="key"/>.</exception>
    public PropertiesUpdate Remove(string key)
    {
        if (key is null) throw new ArgumentNullException(nameof(key), "Key cannot be null");
        if (_updates.ContainsKey(key))
            throw new ArgumentException($"Cannot remove and update the same key: {key}", nameof(key));
        _removals.Add(key);
        return this;
    }

    /// <summary>Applies the changes and returns the updated metadata.</summary>
    /// <exception cref="ArgumentException"><c>format-version</c> is set to something other than an integer from the
    /// table's version to 3.</exception>
    public TableMetadata Apply() => Apply(_metadata);

    /// <summary>
    /// Applies the changes to <paramref name="metadata"/>, which may be newer than the metadata this update started
    /// from: the form <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/> re-applies on a retry.
    /// </summary>
    public TableMetadata Apply(TableMetadata metadata)
    {
        if (metadata is null) throw new ArgumentNullException(nameof(metadata));
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in metadata.Properties)
        {
            if (!_removals.Contains(pair.Key))
                properties[pair.Key] = pair.Value;
        }

        foreach (var pair in _updates)
            properties[pair.Key] = pair.Value;
        return metadata.ReplaceProperties(properties);
    }
}
