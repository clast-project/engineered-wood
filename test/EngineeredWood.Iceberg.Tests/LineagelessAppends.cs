// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Iceberg.Manifest;

namespace EngineeredWood.Iceberg.Tests;

/// <summary>
/// <para>Adds data files to a v3 table, for tests about something other than row lineage: deletion vectors, geo
/// columns, encryption. EW refuses to add rows to a v3 table until it assigns lineage (#1034, #955).</para>
///
/// <para>The append commits as if the table were still v2, and the result is a v3 table again, with its
/// <c>next-row-id</c> unchanged. The files carry no lineage, as files written before a v2-to-v3 upgrade do, and
/// their rows read a null <c>_row_id</c>. When #955 lands, these tests can append directly and this goes away.</para>
/// </summary>
internal static class LineagelessAppends
{
    public static async Task<TableMetadata> AppendToV3Async(
        this TableOperations ops, TableMetadata v3Table, IReadOnlyList<DataFile> files)
    {
        if (v3Table.FormatVersion != 3)
            throw new ArgumentException("Expected a format-version 3 table.", nameof(v3Table));
        var appended = await ops.AppendFilesAsync(v3Table with { FormatVersion = 2 }, files);
        return appended with { FormatVersion = 3, NextRowId = v3Table.NextRowId };
    }
}
