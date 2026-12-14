// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.IO;

namespace EngineeredWood.DeltaLake.Table.Tests;

/// <summary>
/// A filesystem whose next commit-file write, once <see cref="Armed"/>, does not report what happened (#1178).
/// </summary>
internal sealed class LostCommitReplyFileSystem(ITableFileSystem inner) : ITableFileSystem
{
    private readonly ITableFileSystem _inner = inner;

    public enum Fault
    {
        /// <summary>The commit lands, then the write throws <see cref="Failure"/>: a dropped connection or a client
        /// timeout once the request was sent.</summary>
        LandThenThrow,

        /// <summary>The commit lands, then the write returns <c>false</c>, as S3's and Azure's SDKs do when they retry
        /// a PUT whose first reply was lost.</summary>
        LandThenAlreadyExists,

        /// <summary>The commit lands, then <see cref="Cancellation"/> is cancelled and the write throws for it.</summary>
        LandThenCancel,

        /// <summary>The commit does not land, and the write throws <see cref="Failure"/>.</summary>
        ThrowWithoutLanding,

        /// <summary>The commit does not land, and <see cref="Cancellation"/> is cancelled.</summary>
        CancelWithoutLanding,

        /// <summary>Another writer's commit takes the version first, and the write reports "already exists".</summary>
        OtherWriterFirst,

        /// <summary>Another writer's commit takes the version first, and the write then throws <see cref="Failure"/>.
        /// </summary>
        OtherWriterFirstThenThrow,

        /// <summary>The commit is never attempted: listing the log fails first.</summary>
        FailBeforeCommit,

        /// <summary>The write reports "already exists" for a version that is not there (one log cleanup removed).
        /// </summary>
        AlreadyExistsButGone,
    }

    /// <summary>Set once the table is set up; disarms itself at the first commit write.</summary>
    public bool Armed { get; set; }

    public Fault Mode { get; set; } = Fault.LandThenThrow;

    /// <summary>What the armed write throws.</summary>
    public Func<Exception> Failure { get; set; } = () => new IOException("connection reset (injected: lost reply)");

    /// <summary>Cancelled by the cancelling modes; pass its token to the operation.</summary>
    public CancellationTokenSource Cancellation { get; } = new();

    /// <summary>The armed commit write's path, once it has happened.</summary>
    public string? CommitPath { get; private set; }

    /// <summary>Every file outside the log created while armed: what the operation under test wrote.</summary>
    public List<string> Created { get; } = [];

    private static bool IsCommitJson(string path) =>
        path.StartsWith("_delta_log/", StringComparison.Ordinal)
        && path.EndsWith(".json", StringComparison.Ordinal)
        && !path.Contains(".tmp.", StringComparison.Ordinal)
        && !path.Contains("checkpoint", StringComparison.Ordinal);

    public PathNameConstraints PathConstraints => _inner.PathConstraints;

    // FailBeforeCommit: the first look at the log after the operation has written something fails. Every commit path
    // checks the log before it writes (its base, or that cleanup has not overtaken it).
    private void FailIfBeforeCommit(string path)
    {
        if (Armed && Mode == Fault.FailBeforeCommit && Created.Count > 0
            && path.StartsWith("_delta_log", StringComparison.Ordinal))
        {
            throw new IOException("the log is unavailable (injected: before the commit)");
        }
    }

    public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default)
    {
        FailIfBeforeCommit(prefix);
        return _inner.ListAsync(prefix, cancellationToken);
    }

    public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) =>
        _inner.OpenReadAsync(path, cancellationToken);

    public ValueTask<ISequentialFile> CreateAsync(
        string path, bool overwrite = false, CancellationToken cancellationToken = default)
    {
        if (Armed && !path.StartsWith("_delta_log/", StringComparison.Ordinal))
            Created.Add(path);
        return _inner.CreateAsync(path, overwrite, cancellationToken);
    }

    public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) =>
        _inner.DeleteAsync(path, cancellationToken);

    public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default)
    {
        FailIfBeforeCommit(path);
        return _inner.ExistsAsync(path, cancellationToken);
    }

    /// <summary>Reads of commit files fail while set.</summary>
    public bool FailCommitReads { get; set; }

    public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default)
    {
        if (FailCommitReads && IsCommitJson(path))
            throw new IOException("read failed (injected)");
        FailIfBeforeCommit(path);
        return _inner.ReadAllBytesAsync(path, cancellationToken);
    }

    public async ValueTask<bool> TryWriteAllBytesAsync(
        string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        if (!Armed || !IsCommitJson(path))
        {
            if (Armed && !path.StartsWith("_delta_log/", StringComparison.Ordinal))
                Created.Add(path);
            return await _inner.TryWriteAllBytesAsync(path, data, cancellationToken).ConfigureAwait(false);
        }

        Armed = false;
        CommitPath = path;
        switch (Mode)
        {
            case Fault.LandThenThrow:
                await LandAsync();
                throw Failure();
            case Fault.LandThenAlreadyExists:
                await LandAsync();
                return false;
            case Fault.LandThenCancel:
                await LandAsync();
                Cancellation.Cancel();
                throw new OperationCanceledException(Cancellation.Token);
            case Fault.ThrowWithoutLanding:
                throw Failure();
            case Fault.CancelWithoutLanding:
                Cancellation.Cancel();
                throw new OperationCanceledException(Cancellation.Token);
            case Fault.OtherWriterFirst:
                await OtherWriterAsync();
                return await _inner.TryWriteAllBytesAsync(path, data, cancellationToken).ConfigureAwait(false);
            case Fault.AlreadyExistsButGone:
                return false;
            case Fault.OtherWriterFirstThenThrow:
                await OtherWriterAsync();
                throw Failure();
            default:
                throw new InvalidOperationException($"{Mode} does not reach the commit write");
        }

        async Task LandAsync() =>
            Assert.True(await _inner.TryWriteAllBytesAsync(path, data, CancellationToken.None).ConfigureAwait(false));

        // A commit that changes nothing, as VACUUM's bookends are: the version is someone else's.
        async Task OtherWriterAsync() =>
            Assert.True(await _inner.TryWriteAllBytesAsync(
                path,
                Encoding.UTF8.GetBytes(
                    "{\"commitInfo\":{\"timestamp\":1,\"operation\":\"OTHER\",\"txnId\":\"" + Guid.NewGuid() + "\"}}\n"),
                CancellationToken.None).ConfigureAwait(false));
    }

    public ValueTask WriteAllBytesAsync(
        string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        if (Armed && !path.StartsWith("_delta_log/", StringComparison.Ordinal))
            Created.Add(path);
        return _inner.WriteAllBytesAsync(path, data, cancellationToken);
    }
}
