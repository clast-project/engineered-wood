// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO;

namespace EngineeredWood.Tests.IO;

/// <summary>
/// <para>The <see cref="ITableFileSystem.ListAsync"/> contract for its prefix, held against every backend: the prefix
/// is a string prefix of the whole path, as an object store reads it, not a directory and not a file-name pattern.
/// So <c>wh</c> lists everything under <c>wh/</c> and <c>wh-other/</c>, and <c>whx.json</c>; and <c>wh/</c> lists
/// only what is under <c>wh/</c>.</para>
///
/// <para>The object stores hold this by construction. <c>LocalTableFileSystem</c> did not (#985): it matched the
/// prefix's last part against FILE names at every depth, so <c>wh</c> listed <c>whx.json</c> and nothing under
/// <c>wh/</c>, and <c>wh/db/t/metadata</c> listed nothing at all.</para>
/// </summary>
public abstract partial class TableFileSystemPathConformanceTests
{
    /// <summary>The files of #985's measurement, under one root.</summary>
    private static readonly string[] PrefixListingFiles =
    [
        "prefixes/wh/a.json",
        "prefixes/wh-other/b.json",
        "prefixes/wh/db/t/metadata/v1.json",
        "prefixes/wh/db/t/metadata-old/v0.json",
        "prefixes/wh/db/t-other/metadata/v9.json",
        "prefixes/whx.json",
    ];

    public static TheoryData<string> ListingPrefixes =>
        new()
        {
            "prefixes/wh",
            "prefixes/wh/",
            "prefixes/wh/db/t",
            "prefixes/wh/db/t/",
            "prefixes/wh/db/t/metadata",
            "prefixes/wh/db/t/metadata/",
            "prefixes/wh/db/t/metadata/v1",
            "prefixes/w",
            "prefixes/whx.json",
            "prefixes/wh-",
            "prefixes/",
            "prefixes/nothing",
            "prefixes/wh/nothing/",
        };

    [SkippableTheory]
    [MemberData(nameof(ListingPrefixes), MemberType = typeof(TableFileSystemPathConformanceTests))]
    public async Task ListingMatchesAStringPrefixOfTheWholePath(string prefix)
    {
        Require();
        var fs = FileSystem;
        foreach (string path in PrefixListingFiles)
            await fs.WriteAllBytesAsync(path, PayloadFor(path));

        string[] expected = PrefixListingFiles
            .Where(path => path.StartsWith(prefix, StringComparison.Ordinal))
            .OrderBy(static path => path, StringComparer.Ordinal)
            .ToArray();
        string[] actual = (await ListAsync(fs, prefix)).Select(static info => info.Path).ToArray();

        Assert.Equal(expected, actual);
    }
}
