// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.DeltaLake;

/// <summary>
/// A commit may or may not have been written (#1178). Its create-if-absent write of
/// <c>_delta_log/&lt;version&gt;.json</c> failed in a way that does not say whether the object was created — a dropped
/// connection or a timeout after the request was sent — and reading the version back did not settle it: the version
/// was absent (a request already sent can still land) or could not be read.
/// </summary>
/// <remarks>
/// <para>Not a <see cref="DeltaConflictException"/>, and not to be retried blindly: if the commit landed, a retry
/// writes its change twice. Re-read the table and check whether <see cref="Version"/> holds the change first.</para>
/// <para>The files the operation wrote are KEPT, since the table may reference them: neither an auto-committing
/// operation nor <c>DeltaTransaction.AbortAsync</c> deletes them after this. If the commit did not land they are
/// orphans, and VACUUM collects them. The same holds for an <see cref="OperationCanceledException"/> thrown out of
/// the commit write, which is rethrown as it is.</para>
/// <para>The Delta counterpart of Iceberg's <c>CommitStateUnknownException</c>.</para>
/// </remarks>
public class DeltaCommitStateUnknownException : Exception
{
    /// <summary>The version whose commit file may or may not have been written.</summary>
    public long Version { get; }

    /// <summary><see cref="DeltaErrorCodes.CommitStateUnknown"/>.</summary>
    public string ErrorCode => DeltaErrorCodes.CommitStateUnknown;

    /// <summary>Creates the exception for <paramref name="version"/>, caused by <paramref name="innerException"/>.</summary>
    public DeltaCommitStateUnknownException(long version, string message, Exception? innerException = null)
        : base($"The commit of version {version} may or may not have been written: {message}. Re-read the table and "
               + "check whether it holds the change before retrying it.", innerException)
    {
        Version = version;
    }
}
