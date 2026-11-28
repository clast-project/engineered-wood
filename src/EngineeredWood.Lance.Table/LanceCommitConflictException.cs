// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Lance.Table;

/// <summary>
/// A commit did not land because another writer (EW, pylance or any other lance engine) committed the version it
/// aimed at first. The dataset is unchanged by this commit: the other writer's version stands, and nothing this
/// writer staged is referenced.
///
/// <para>EW does not yet rebase a commit onto the newer version, as lance's conflict resolver does: re-open the
/// dataset and write again. The data, deletion and transaction files the refused commit wrote stay on disk, named
/// by no manifest, for <see cref="LanceDatasetWriter.VacuumAsync(string, LanceVacuumOptions?, System.Threading.CancellationToken)"/>
/// to reclaim.</para>
/// </summary>
public sealed class LanceCommitConflictException : Exception
{
    /// <summary>The version this commit tried to create, which another writer created first.</summary>
    public ulong AttemptedVersion { get; }

    /// <summary>Creates the exception for a commit that lost <paramref name="attemptedVersion"/>.</summary>
    public LanceCommitConflictException(ulong attemptedVersion)
        : base($"Commit conflict: version {attemptedVersion} of the Lance dataset already exists; another writer "
               + "committed it first. Re-open the dataset and write again.")
    {
        AttemptedVersion = attemptedVersion;
    }
}
