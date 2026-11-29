// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// What <see cref="FileSystemCatalog.PurgeTableAsync"/> did with the files a table's metadata references.
/// </summary>
/// <param name="DeletedFiles">The referenced files deleted (those already gone included): manifest lists,
/// manifests, data and delete files, and statistics files. The catalog's own version files and hint are not
/// listed.</param>
/// <param name="FilesOutsideTable">Referenced files outside the table's own locations, which were left in
/// place.</param>
public sealed record PurgeResult(IReadOnlyList<string> DeletedFiles, IReadOnlyList<string> FilesOutsideTable);
