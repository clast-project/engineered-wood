// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake.UniForm.Iceberg;

/// <summary>How an <see cref="IcebergUniversalFormatConverter"/> converts.</summary>
public sealed record IcebergConversionOptions
{
    /// <summary>The default <see cref="MaxPendingCommits"/>: delta-spark's <c>ICEBERG_MAX_COMMITS_TO_CONVERT</c>.</summary>
    public const int DefaultMaxPendingCommits = 100;

    /// <summary>
    /// The most Delta commits a conversion replays one by one, each as its own Iceberg snapshot. When more have landed
    /// since the Iceberg table was last converted, the conversion brings it to the Delta table's state in one snapshot
    /// instead (<see cref="IcebergFullConversionReason.TooManyPendingCommits"/>). Zero always converts in one snapshot.
    /// </summary>
    public int MaxPendingCommits { get; init; } = DefaultMaxPendingCommits;

    /// <summary>
    /// Called after each conversion that commits Iceberg metadata, or finds the version converted already, with what it
    /// did and why. It runs on the committing call; an exception it throws is reported as the conversion's failure,
    /// although the Iceberg commit has landed.
    /// </summary>
    public Action<IcebergConversionResult>? OnConverted { get; init; }
}

/// <summary>What one conversion did.</summary>
/// <param name="FromVersion">The Delta version the Iceberg table had been converted at, or null for one never
/// converted.</param>
/// <param name="ToVersion">The Delta version it is converted at now.</param>
/// <param name="Mode">Whether the commits were replayed one by one, or the table brought to the Delta table's state in one
/// snapshot.</param>
/// <param name="FullConversionReason">Why it was brought there in one snapshot; <see cref="IcebergFullConversionReason.None"/>
/// for a replay.</param>
/// <param name="SnapshotsAdded">The Iceberg snapshots the conversion committed. Commits that change no data file
/// add none.</param>
public sealed record IcebergConversionResult(
    long? FromVersion,
    long ToVersion,
    IcebergConversionMode Mode,
    IcebergFullConversionReason FullConversionReason,
    int SnapshotsAdded)
{
    /// <summary>
    /// The Iceberg snapshots the conversion expired: after a Delta OPTIMIZE, those older than
    /// <c>history.expire.max-snapshot-age-ms</c> beyond the last <c>history.expire.min-snapshots-to-keep</c>, as
    /// delta-spark's converter expires them. Their files under the table's <c>metadata/</c> directory are deleted.
    /// </summary>
    public int SnapshotsExpired { get; init; }

    /// <summary>
    /// The exception that stopped the replay of the commits, when <see cref="FullConversionReason"/> is
    /// <see cref="IcebergFullConversionReason.CommitNotConvertible"/>; otherwise null. The conversion itself succeeded.
    /// </summary>
    public Exception? ReplayFailure { get; init; }
}

/// <summary>How a conversion brought the Iceberg table up to date.</summary>
public enum IcebergConversionMode
{
    /// <summary>Each Delta commit since the last conversion became its own Iceberg snapshot (or none, for a commit that
    /// changes no data file), classified as delta-spark classifies it.</summary>
    Incremental,

    /// <summary>The Iceberg table was brought to the Delta table's state in one snapshot, from a diff of the files.</summary>
    Full,

    /// <summary>Another conversion had already converted the version; nothing was committed.</summary>
    AlreadyConverted,
}

/// <summary>Why a conversion did not replay the commits one by one.</summary>
public enum IcebergFullConversionReason
{
    /// <summary>It did replay them.</summary>
    None,

    /// <summary>The Iceberg table has never been converted: it was just created, or has no <c>delta-version</c>.</summary>
    NotYetConverted,

    /// <summary>More commits are pending than <see cref="IcebergConversionOptions.MaxPendingCommits"/>.</summary>
    TooManyPendingCommits,

    /// <summary>A commit file to replay is gone (log cleanup), or the table state before them cannot be read.</summary>
    CommitsMissing,

    /// <summary>UniForm for Iceberg or IcebergCompat was off at some commit since the last conversion, so the commits
    /// between were never meant to be read as Iceberg's.</summary>
    UniversalFormatEnabled,

    /// <summary>Row tracking was enabled on an IcebergCompatV3 table whose Iceberg table is older than format version 3: the
    /// table is upgraded to version 3 and its data files listed again with Delta's row ids, as delta-spark rebuilds it.</summary>
    RowTrackingEnabled,

    /// <summary>The Iceberg table does not list the files the Delta table listed at the last converted version (with
    /// their deletion vectors, and in format version 3 their row ids and data sequence numbers), lists a delete file
    /// another writer committed, or replaying the commits would not leave it listing the Delta table's files: its files
    /// were changed by something other than this conversion.</summary>
    ReplayDiverged,

    /// <summary>Replaying the commits failed, but the Delta table as it is now converts: a commit since the last
    /// conversion set a schema Iceberg cannot take, say, which a later one undid, or added a file that is gone since.
    /// <see cref="IcebergConversionResult.ReplayFailure"/> is the failure.</summary>
    CommitNotConvertible,
}
