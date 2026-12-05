// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.Log;

/// <summary>
/// Generates another table format's metadata (UniForm: Iceberg, Hudi) for a Delta table after each commit, so the
/// promise <c>delta.universalFormat.enabledFormats</c> makes to that format's readers is kept.
/// </summary>
/// <remarks>
/// <para><b>Registration.</b> Converters are registered on the writer's options. A table enabling a format with no
/// registered converter is refused by the table layer, unless the caller opts out; see
/// <see cref="Schema.UniversalFormat"/>.</para>
///
/// <para><b>When it runs.</b> After each commit is durable, synchronously, on the committing call, and only when
/// the table as the commit left it enables <see cref="Format"/>. It runs on every commit route, table creation
/// and VACUUM's commits included.</para>
///
/// <para><b>Failure.</b> A converter that throws does not fail the Delta commit, which has already landed. The
/// failure is reported as <see cref="PostCommitMaintenanceStep.UniversalFormatConversion"/>, and the next
/// commit's conversion is expected to catch up: a converter must bring the other format up to the snapshot it
/// is given, whatever version that format was last converted at. Cancellation still throws.</para>
/// </remarks>
public interface IUniversalFormatConverter
{
    /// <summary>
    /// The format this converter generates, as it is spelled in <c>delta.universalFormat.enabledFormats</c>
    /// (<c>"iceberg"</c>). Compared ordinally, since delta-spark accepts only the exact lower-case names.
    /// </summary>
    string Format { get; }

    /// <summary>Brings the other format's metadata up to <see cref="UniversalFormatConversionContext.Snapshot"/>.</summary>
    ValueTask ConvertAsync(UniversalFormatConversionContext context, CancellationToken cancellationToken);
}

/// <summary>What a <see cref="IUniversalFormatConverter"/> is given after a commit.</summary>
public sealed record UniversalFormatConversionContext
{
    /// <summary>The table's log, for reading the commits since the last conversion and reaching its file system.</summary>
    public required TransactionLog Log { get; init; }

    /// <summary>The version the commit that triggered this conversion landed at.</summary>
    public required long CommittedVersion { get; init; }

    /// <summary>
    /// The table state to convert. Its version is at least <see cref="CommittedVersion"/>, and can be later when a
    /// concurrent writer committed before the post-commit refresh; it is the table state at its own version either
    /// way.
    /// </summary>
    public required Snapshot.Snapshot Snapshot { get; init; }
}
