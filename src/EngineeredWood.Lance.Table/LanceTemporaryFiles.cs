// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.IO.Local;

namespace EngineeredWood.Lance.Table;

/// <summary>
/// Recognizes the temporary files a write stages in a local Lance dataset before it publishes them, so vacuum can
/// reclaim one a crashed write left behind (#1011). Each name is matched exactly, so no other file is caught.
/// </summary>
/// <remarks>
/// <para>MEASURED against pylance 14.0.3 on a local dataset:</para>
/// <list type="bullet">
/// <item>EW stages every data file and every manifest commit as <c>.&lt;name&gt;.&lt;32 hex&gt;.tmp</c>
/// (<see cref="LocalSequentialFile.IsTempFileName"/>).</item>
/// <item>lance stages through the <c>tempfile</c> crate as <c>.tmp</c> and six ASCII letters or digits, in
/// <c>data/</c>, <c>_versions/</c>, <c>_transactions/</c>, <c>_deletions/</c> and <c>_indices/{uuid}/</c>. lance's own
/// cleanup reclaims only those in <c>data/</c> and <c>_versions/</c>, by a <c>.tmp</c> prefix.</item>
/// <item>lance's commit writes <c>_versions/{stem}.manifest-{uuid}</c> (which <c>object_store</c> itself stages as
/// <c>...#{n}</c>) and then renames it to <c>{stem}.manifest</c> if that is absent. lance's cleanup never reclaims
/// either.</item>
/// </list>
/// </remarks>
internal static class LanceTemporaryFiles
{
    private const string LancePrefix = ".tmp";
    private const int LanceRandomLength = 6;
    private const string ManifestStagingInfix = ".manifest-";
    private const int UuidLength = 36;

    /// <summary>Whether <paramref name="fileName"/> is an EW or lance temporary file (not a manifest staging).</summary>
    public static bool IsTemporary(string fileName) =>
        LocalSequentialFile.IsTempFileName(fileName) || IsLanceTempFileName(fileName);

    /// <summary>Whether <paramref name="fileName"/> is <c>.tmp</c> and exactly six ASCII letters or digits.</summary>
    public static bool IsLanceTempFileName(string fileName)
    {
        if (fileName.Length != LancePrefix.Length + LanceRandomLength ||
            !fileName.StartsWith(LancePrefix, StringComparison.Ordinal))
            return false;
        for (int i = LancePrefix.Length; i < fileName.Length; i++)
        {
            char c = fileName[i];
            if (!(c is >= '0' and <= '9' || c is >= 'a' and <= 'z' || c is >= 'A' and <= 'Z'))
                return false;
        }
        return true;
    }

    /// <summary>
    /// Whether <paramref name="fileName"/> is lance's manifest commit staging, <c>{stem}.manifest-{uuid}</c> with an
    /// optional <c>#{digits}</c>, and if so the stem of the manifest it stages (<c>{stem}.manifest</c>): a decimal
    /// u64, the version itself or, in the v2 naming scheme, u64::MAX minus it.
    /// </summary>
    public static bool TryParseManifestStaging(string fileName, out string manifestFileName)
    {
        manifestFileName = "";
        int infix = fileName.IndexOf(ManifestStagingInfix, StringComparison.Ordinal);
        if (infix <= 0)
            return false;

        string stem = fileName.Substring(0, infix);
        if (!ulong.TryParse(stem, System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture, out _))
            return false;

        int uuidStart = infix + ManifestStagingInfix.Length;
        if (fileName.Length < uuidStart + UuidLength)
            return false;
        string uuid = fileName.Substring(uuidStart, UuidLength);
        if (!Guid.TryParseExact(uuid, "D", out var parsed) ||
            !string.Equals(uuid, parsed.ToString("D"), StringComparison.Ordinal))
            return false;

        int rest = uuidStart + UuidLength;
        if (rest != fileName.Length)
        {
            // object_store's staging of the put: "#" and one or more digits.
            if (fileName[rest] != '#' || rest + 1 == fileName.Length)
                return false;
            for (int i = rest + 1; i < fileName.Length; i++)
            {
                if (fileName[i] is < '0' or > '9')
                    return false;
            }
        }

        manifestFileName = stem + ".manifest";
        return true;
    }
}
