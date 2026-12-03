// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests.Data;

/// <summary>Deletion vectors for tests that commit one for other engines to apply, written by <see cref="IcebergDeletionVectorWriter"/>.</summary>
internal static class TestDeletionVectors
{
    /// <summary>
    /// The DV deleting <paramref name="positions"/> of <paramref name="dataFile"/>, a live file of
    /// <paramref name="metadata"/>'s current snapshot. The table has no other delete for the file, so the DV
    /// supersedes nothing.
    /// </summary>
    public static async Task<DataFile> WriteAsync(
        TableMetadata metadata, StorageResolver resolver, DataFile dataFile, IReadOnlyCollection<long> positions)
    {
        var plan = await new TableScan(metadata, resolver).PlanFilesAsync();
        var task = plan.Tasks.Single(t => t.File.FilePath == dataFile.FilePath);
        var writer = new IcebergDeletionVectorWriter(metadata, resolver);
        writer.Delete(task, positions);
        var result = await writer.CompleteAsync();
        Assert.Empty(result.RewrittenDeleteFiles);
        return Assert.Single(result.DeleteFiles);
    }
}
