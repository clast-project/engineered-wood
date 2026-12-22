// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Collections.Concurrent;
using System.Reflection;

namespace EngineeredWood.Iceberg;

/// <summary>
/// <para>What every snapshot EngineeredWood commits records about who wrote it, as Iceberg Java's
/// <c>EnvironmentContext</c> does: <see cref="IcebergVersionKey"/>, which names the library, and whatever the host
/// application adds with <see cref="Set"/>, usually <see cref="EngineNameKey"/> and <see cref="EngineVersionKey"/>
/// (Spark sets <c>spark</c> and its version).</para>
///
/// <para>The values go in the summary of every snapshot a <see cref="SnapshotProducer"/> commits, the Delta UniForm
/// converter's included, a <see cref="CherryPick"/>'s too. A summary property the change itself sets (its <c>Set</c>
/// method) takes precedence over a host value for the same key; Iceberg Java refuses that commit instead.</para>
///
/// <para>The context is process-wide, as Java's is: the engine is the application embedding EngineeredWood. It is
/// thread-safe, and a commit reads it when it computes the summary, so a change made while a commit is running may or
/// may not reach that commit.</para>
/// </summary>
public static class IcebergEnvironment
{
    /// <summary>The summary key naming the library that wrote the snapshot. Not in the spec, but every Iceberg library
    /// that records its identity uses it: Java writes <c>Apache Iceberg 1.12.0 (commit …)</c>, iceberg-go
    /// <c>Apache Iceberg Go v0.8.0</c>.</summary>
    public const string IcebergVersionKey = "iceberg-version";

    /// <summary>The spec's optional summary field naming the engine that wrote the snapshot.</summary>
    public const string EngineNameKey = "engine-name";

    /// <summary>The spec's optional summary field giving the version of the engine that wrote the snapshot.</summary>
    public const string EngineVersionKey = "engine-version";

    /// <summary>How <see cref="IcebergVersion"/> starts, whatever the version: a reader can tell a snapshot
    /// EngineeredWood wrote by it.</summary>
    public const string IcebergVersionPrefix = "EngineeredWood ";

    private static readonly ConcurrentDictionary<string, string> s_properties = new(StringComparer.Ordinal);

    /// <summary>
    /// This library's <see cref="IcebergVersionKey"/>: <c>EngineeredWood &lt;version&gt; (commit &lt;sha&gt;)</c>,
    /// shaped as Java's, from the assembly's informational version. It identifies the code that chose a snapshot's
    /// file bounds, so neither the host nor a change can replace it.
    /// </summary>
    public static string IcebergVersion { get; } = FormatVersion(
        typeof(IcebergEnvironment).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
        ?? typeof(IcebergEnvironment).Assembly.GetName().Version?.ToString(3));

    /// <summary>What a snapshot's summary takes from the environment: <see cref="IcebergVersionKey"/> and every
    /// property the host set, as they are now.</summary>
    public static IReadOnlyDictionary<string, string> Properties
    {
        get
        {
            var properties = new Dictionary<string, string>(s_properties, StringComparer.Ordinal)
            {
                [IcebergVersionKey] = IcebergVersion,
            };
            return properties;
        }
    }

    /// <summary>
    /// Records <paramref name="key"/> = <paramref name="value"/> in the summary of every snapshot committed from now
    /// on, replacing any value the host set before.
    /// </summary>
    /// <exception cref="ArgumentException"><paramref name="key"/> is <see cref="IcebergVersionKey"/>, or a key the commit
    /// computes (such as <c>operation</c> or <c>total-records</c>).</exception>
    public static void Set(string key, string value)
    {
        if (key is null) throw new ArgumentNullException(nameof(key));
        if (value is null) throw new ArgumentNullException(nameof(value));
        if (SnapshotProducer.IsComputedSummaryKey(key))
            throw new ArgumentException(
                $"Summary property '{key}' is computed by the commit and cannot be set by the host.", nameof(key));
        s_properties[key] = value;
    }

    /// <summary>Stops recording <paramref name="key"/>; returns whether the host had set it.</summary>
    public static bool Remove(string key)
    {
        if (key is null) throw new ArgumentNullException(nameof(key));
        return s_properties.TryRemove(key, out _);
    }

    /// <summary>
    /// <c>EngineeredWood &lt;version&gt; (commit &lt;sha&gt;)</c> from an informational version
    /// <c>&lt;version&gt;+&lt;sha&gt;</c>, or <c>EngineeredWood &lt;version&gt;</c> when it names no commit.
    /// </summary>
    internal static string FormatVersion(string? informationalVersion)
    {
        string text = string.IsNullOrWhiteSpace(informationalVersion) ? "unknown" : informationalVersion!.Trim();
        int plus = text.IndexOf('+');
        if (plus < 0)
            return IcebergVersionPrefix + text;
        string version = plus == 0 ? "unknown" : text.Substring(0, plus);
        string commit = text.Substring(plus + 1);
        return commit.Length == 0
            ? IcebergVersionPrefix + version
            : $"{IcebergVersionPrefix}{version} (commit {commit})";
    }
}
