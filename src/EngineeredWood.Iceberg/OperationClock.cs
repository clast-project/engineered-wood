// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// Where an Iceberg scan or row-level operation reads the instant its clock words name (#1117, #1107):
/// <c>CAST('now' AS TIMESTAMP)</c>, <c>CAST('today' AS DATE)</c> and the like, resolved once with
/// <see cref="EngineeredWood.Expressions.SparkClockWords"/>. The wall clock, but for a test that replaces it, per
/// async flow so that tests running in parallel do not see each other's.
/// </summary>
/// <remarks>
/// Unlike Delta's clock of the same name, this pins nothing: each caller reads it once and carries the instant
/// itself, a scan in its plan's residuals and a row-level operation in its resolved filter and values. See
/// doc/known-issues.md for how the two formats' scopes differ.
/// </remarks>
internal static class OperationClock
{
    private static readonly AsyncLocal<Func<DateTimeOffset>?> s_source = new();

    /// <summary>The source's current instant: the wall clock unless a test replaced it.</summary>
    public static DateTimeOffset Now => s_source.Value?.Invoke() ?? DateTimeOffset.UtcNow;

    /// <summary>A test's source: <see cref="Now"/> is <paramref name="instant"/> in this async flow until disposed.</summary>
    internal static IDisposable Fix(DateTimeOffset instant) => Use(() => instant);

    /// <summary>A test's source, read wherever the wall clock would be, in this async flow until disposed.</summary>
    internal static IDisposable Use(Func<DateTimeOffset> source)
    {
        var previous = s_source.Value;
        s_source.Value = source;
        return new RestoreSource(previous);
    }

    private sealed class RestoreSource(Func<DateTimeOffset>? previous) : IDisposable
    {
        public void Dispose() => s_source.Value = previous;
    }
}
