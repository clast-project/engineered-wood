// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>Where a table's metadata files go: its manifests, manifest lists and partition statistics files. This follows
/// Iceberg Java 1.12's metastore catalogs (<c>BaseMetastoreTableOperations.metadataFileLocation</c>, and the same rule
/// in <c>RESTTableOperations</c>): under <c>write.metadata.path</c> when the table sets it, else under
/// <c>&lt;location&gt;/metadata</c>.</para>
///
/// <para>Java's Hadoop catalog places them under <c>&lt;location&gt;/metadata</c> instead, whatever the property says.
/// That catalog also refuses to commit metadata that carries the property, and so do <see cref="FileSystemCatalog"/>
/// and <see cref="FileSystemTables"/> (see <see cref="ThrowIfRelocated"/>). A table in one of them therefore never
/// commits with the property set, and this one rule places its files where Java's Hadoop catalog would (#1172).</para>
/// </summary>
internal static class MetadataFileLocations
{
    /// <summary>The table property that moves a table's metadata files out of <c>&lt;location&gt;/metadata</c>.</summary>
    public const string WriteMetadataPathProperty = "write.metadata.path";

    /// <summary>
    /// The directory a new metadata file of <paramref name="metadata"/>'s table goes in, as an absolute location with
    /// no trailing <c>/</c>. When <c>write.metadata.path</c> is set, that is its value with every trailing <c>/</c>
    /// removed (Java's <c>LocationUtil.stripTrailingSlash</c>); otherwise it is <c>&lt;location&gt;/metadata</c>, in the
    /// table location's own spelling.
    /// </summary>
    /// <exception cref="ArgumentException">The property is set but empty, which Java refuses too, or is not an absolute
    /// location. EW writes only absolute locations, so that every engine resolves a file alike.</exception>
    public static string Directory(TableMetadata metadata)
    {
        if (metadata is null) throw new ArgumentNullException(nameof(metadata));
        if (!metadata.Properties.TryGetValue(WriteMetadataPathProperty, out string? value))
            return DefaultDirectory(metadata).ToString();
        return Configured(value, out string? error) ?? throw new ArgumentException(error);
    }

    /// <summary><c>&lt;location&gt;/metadata</c>: where a table's metadata files go when it does not set
    /// <c>write.metadata.path</c>.</summary>
    public static StorageLocation DefaultDirectory(TableMetadata metadata) =>
        StorageLocation.Parse(metadata.Location).Combine("metadata");

    /// <summary>
    /// The directory <c>write.metadata.path</c> names, when <paramref name="metadata"/> sets it to a valid value; null when
    /// it is unset or invalid. For readers that decide what belongs to the table, where an invalid value means only that
    /// nothing was written there.
    /// </summary>
    public static StorageLocation? TryConfiguredDirectory(TableMetadata metadata) =>
        metadata.Properties.TryGetValue(WriteMetadataPathProperty, out string? value)
            && Configured(value, out _) is { } directory
            && StorageLocation.TryParse(directory, out var location)
            ? location
            : null;

    /// <summary>
    /// Refuses <paramref name="metadata"/> when it sets <c>write.metadata.path</c>, as Java's
    /// <c>HadoopTableOperations.commit</c> does: a table whose metadata lives in the Hadoop layout (<c>vN.metadata.json</c>
    /// under <c>&lt;location&gt;/metadata</c>) cannot move its metadata files elsewhere.
    /// </summary>
    public static void ThrowIfRelocated(TableMetadata metadata, string table, string parameterName)
    {
        if (metadata.Properties.ContainsKey(WriteMetadataPathProperty))
            throw new ArgumentException(
                $"Hadoop path-based tables cannot relocate metadata: {table} keeps its metadata files in " +
                $"'{DefaultDirectory(metadata)}', so its metadata cannot set {WriteMetadataPathProperty}.",
                parameterName);
    }

    /// <summary>
    /// Java's <c>LocationUtil.stripTrailingSlash</c>: removes trailing <c>/</c> characters one at a time, stopping
    /// when the text ends in <c>://</c> (so <c>s3://</c> keeps its slashes).
    /// </summary>
    internal static string StripTrailingSlash(string path)
    {
        string result = path;
        while (!result.EndsWith("://", StringComparison.Ordinal) && result.EndsWith("/", StringComparison.Ordinal))
            result = result.Substring(0, result.Length - 1);
        return result;
    }

    private static string? Configured(string value, out string? error)
    {
        if (string.IsNullOrEmpty(value))
        {
            // Java checks only for null, so an empty value reaches stripTrailingSlash, which refuses it.
            error = $"Invalid {WriteMetadataPathProperty} '': path must not be null or empty.";
            return null;
        }
        string stripped = StripTrailingSlash(value);
        if (!StorageLocation.TryParse(stripped, out var location))
        {
            error = $"Invalid {WriteMetadataPathProperty} '{value}': it is not an absolute location (s3://..., " +
                "file:/...), and EW writes a table's metadata files only at absolute locations.";
            return null;
        }
        error = null;
        return location!.ToString();
    }
}
