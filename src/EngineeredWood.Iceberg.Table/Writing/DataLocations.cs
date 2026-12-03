// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Data.Writing;

/// <summary>Where a table's new data and delete files go, as Iceberg Java's default <c>LocationProvider</c> places them.</summary>
internal static class DataLocations
{
    /// <summary>
    /// The directory new files go in: <c>write.data.path</c>, else <c>write.folder-storage.path</c>, else
    /// <c>&lt;location&gt;/data</c>, without a trailing slash.
    /// </summary>
    /// <exception cref="NotSupportedException">The table sets <c>write.object-storage.enabled</c>.</exception>
    public static string For(TableMetadata metadata)
    {
        var properties = metadata.Properties;
        if (properties.TryGetValue("write.object-storage.enabled", out string? objectStorage)
            && string.Equals(objectStorage, "true", StringComparison.OrdinalIgnoreCase))
            throw new NotSupportedException(
                "The table sets write.object-storage.enabled; this writer writes only the default data file layout.");
        return (properties.TryGetValue("write.data.path", out string? dataPath) ? dataPath
            : properties.TryGetValue("write.folder-storage.path", out string? folderPath) ? folderPath
            : metadata.Location.TrimEnd('/') + "/data").TrimEnd('/');
    }
}
