// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.RegularExpressions;

namespace EngineeredWood.Iceberg.Tests.Lineage;

/// <summary>
/// Every catalog the Iceberg tests build goes through <see cref="TestCatalogs"/>, so <see cref="ValidatingCatalog"/>
/// checks the lineage of every commit they make. This fails when a test builds a catalog directly.
/// </summary>
public class CatalogConstructionTests
{
    private static readonly Regex Direct = new(@"new\s+(FileSystemCatalog|InMemoryCatalog)\s*\(", RegexOptions.Compiled);
    // A REST catalog is connected, not constructed: the connection must be wrapped where it is made.
    private static readonly Regex RestConnect = new(@"RestCatalog\.ConnectAsync\(", RegexOptions.Compiled);
    private static readonly Regex TargetTyped = new(
        @"\b(FileSystemCatalog|InMemoryCatalog)\b[^;\n]*(=|=>)\s*new\s*\(", RegexOptions.Compiled);

    [Fact]
    public void TestsBuildCatalogsOnlyThroughTestCatalogs()
    {
        var root = ProjectDirectory();
        var offenders = new List<string>();
        foreach (var file in Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories))
        {
            var relative = file.Substring(root.Length + 1).Replace('\\', '/');
            if (relative.StartsWith("bin/", StringComparison.Ordinal) || relative.StartsWith("obj/", StringComparison.Ordinal)
                || relative == "Lineage/ValidatingCatalog.cs")
                continue;
            var lines = File.ReadAllLines(file);
            for (int i = 0; i < lines.Length; i++)
            {
                if (Direct.IsMatch(lines[i]) || TargetTyped.IsMatch(lines[i]) ||
                    (RestConnect.IsMatch(lines[i]) && !lines[i].Contains("TestCatalogs.Rest(")))
                    offenders.Add($"{relative}:{i + 1}: {lines[i].Trim()}");
            }
        }

        Assert.True(offenders.Count == 0,
            "Build catalogs with TestCatalogs, so their commits are lineage-checked:" + Environment.NewLine +
            string.Join(Environment.NewLine, offenders));
    }

    private static string ProjectDirectory()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "EngineeredWood.Iceberg.Tests.csproj")))
                return dir.FullName;
            var nested = Path.Combine(dir.FullName, "test", "EngineeredWood.Iceberg.Tests");
            if (File.Exists(Path.Combine(nested, "EngineeredWood.Iceberg.Tests.csproj")))
                return nested;
        }
        throw new InvalidOperationException($"No EngineeredWood.Iceberg.Tests project above {AppContext.BaseDirectory}.");
    }
}
