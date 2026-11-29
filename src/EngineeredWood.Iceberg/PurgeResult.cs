// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// What <see cref="FileSystemCatalog.PurgeTableAsync"/> did with the files a table's metadata references.
/// </summary>
/// <param name="DeletedFileCount">How many referenced files were deleted (those already gone included): manifest
/// lists, manifests, data and delete files, and statistics files. A data or delete file is counted once for each
/// manifest that lists it, since a purge does not hold the whole table's files in memory to tell (#1027). The
/// catalog's own version files and hint are not counted.</param>
/// <param name="FilesOutsideTable">Referenced files outside the table's own locations, which were left in
/// place, in no particular order.</param>
public sealed record PurgeResult(long DeletedFileCount, IReadOnlyList<string> FilesOutsideTable);
