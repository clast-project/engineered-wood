// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.Log;

/// <summary>
/// The post-commit UniForm conversion both commit routes run (<see cref="LogCommitter"/> and the table layer's own
/// post-commit step), and the question the table layer's refusal asks.
/// </summary>
internal static class UniversalFormatConversion
{
    /// <summary>
    /// Refuses two converters for one format: which one would keep the promise is not a question to answer by
    /// registration order.
    /// </summary>
    public static void ValidateConverters(IReadOnlyList<IUniversalFormatConverter>? converters, string paramName)
    {
        if (converters is null)
            return;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var converter in converters)
        {
            if (converter is null)
                throw new ArgumentException("A UniForm converter list may not contain null.", paramName);
            if (converter.Format is not { Length: > 0 } format)
                throw new ArgumentException("A UniForm converter must name its format.", paramName);
            if (!seen.Add(format))
            {
                throw new ArgumentException(
                    $"Two UniForm converters are registered for format '{format}'; register one.", paramName);
            }
        }
    }

    /// <summary>
    /// The formats <paramref name="configuration"/> enables that no converter in <paramref name="converters"/>
    /// generates, in the order the property lists them; empty when every one is covered.
    /// </summary>
    public static IReadOnlyList<string> FindUnconverted(
        IReadOnlyDictionary<string, string>? configuration, IReadOnlyList<IUniversalFormatConverter>? converters)
    {
        var formats = Schema.UniversalFormat.GetEnabledFormats(configuration);
        if (formats.Count == 0)
            return [];
        List<string>? missing = null;
        foreach (string format in formats)
        {
            if (Find(converters, format) is null && missing?.Contains(format) != true)
                (missing ??= []).Add(format);
        }
        return missing ?? (IReadOnlyList<string>)[];
    }

    /// <summary>
    /// Runs each converter whose format <paramref name="snapshot"/> enables, in registration order. A failure is
    /// reported to <paramref name="onFailure"/> and does not stop the others; cancellation throws.
    /// </summary>
    public static async ValueTask RunAsync(
        IReadOnlyList<IUniversalFormatConverter>? converters,
        TransactionLog log,
        long committedVersion,
        Snapshot.Snapshot snapshot,
        Action<PostCommitMaintenanceFailure>? onFailure,
        CancellationToken cancellationToken)
    {
        if (converters is not { Count: > 0 })
            return;
        var formats = Schema.UniversalFormat.GetEnabledFormats(snapshot.Metadata.Configuration);
        if (formats.Count == 0)
            return;

        UniversalFormatConversionContext? context = null;
        foreach (var converter in converters)
        {
            if (!Contains(formats, converter.Format))
                continue;
            context ??= new UniversalFormatConversionContext
            {
                Log = log,
                CommittedVersion = committedVersion,
                Snapshot = snapshot,
            };
            try
            {
                await converter.ConvertAsync(context, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                // The commit is durable, and the next commit's conversion catches up (see the interface), so a
                // failure here costs a report, as the checkpoint's does.
                PostCommitMaintenanceFailure.Report(
                    onFailure, PostCommitMaintenanceStep.UniversalFormatConversion, snapshot.Version, ex,
                    converter.Format);
            }
        }
    }

    private static IUniversalFormatConverter? Find(IReadOnlyList<IUniversalFormatConverter>? converters, string format)
    {
        if (converters is null)
            return null;
        foreach (var converter in converters)
        {
            if (string.Equals(converter.Format, format, StringComparison.Ordinal))
                return converter;
        }
        return null;
    }

    private static bool Contains(IReadOnlyList<string> formats, string format)
    {
        foreach (string f in formats)
        {
            if (string.Equals(f, format, StringComparison.Ordinal))
                return true;
        }
        return false;
    }
}
