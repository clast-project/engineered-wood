// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.IO;

/// <summary>
/// Provides directory-level file operations required by table formats
/// that manage multiple files (e.g., Delta Lake transaction logs).
/// Implementations handle local filesystems, Azure Blob Storage, S3, etc.
/// </summary>
/// <remarks>
/// Every path is relative to the file system's root, and an implementation must refuse, with an
/// <see cref="ArgumentException"/>, one that names anything outside it (#962): table formats build these paths from
/// what they read, so a crafted table must not reach a neighbouring file. <see cref="RootRelativePath"/> has the
/// checks the built-in implementations use. An absolute location is reached through a <see cref="StorageResolver"/>.
/// </remarks>
public interface ITableFileSystem
{
    /// <summary>
    /// <para>The naming rules this backend imposes on path components written under it, so that a table
    /// format deriving a directory name from DATA — Hive-style partition directories — can spell it in a
    /// way this storage will actually hold.</para>
    ///
    /// <para>Report what the STORAGE cannot hold, not what the writer's operating system cannot. A
    /// backend reachable from anywhere reports the same constraints from every machine; only a backend
    /// whose constraints genuinely depend on where it is running (a local volume) varies its answer. An
    /// implementation that cannot determine its constraints should report
    /// <see cref="PathNameConstraints.None"/>, which is also the right answer for the cloud object stores:
    /// MEASURED, all three accept <c>&lt; &gt; |</c> and a trailing space literally and round-trip the
    /// name byte-identically.</para>
    ///
    /// <para>Over-reporting is the safe direction. A caller that escapes a character this backend would
    /// have accepted produces an uglier name; a caller that does not escape one the backend rejects fails
    /// the write, or worse, silently writes under a normalised name and then cannot find it again.</para>
    /// </summary>
    PathNameConstraints PathConstraints { get; }

    /// <summary>
    /// Lists files matching the given prefix, returning paths relative to the root.
    /// Results are ordered lexicographically.
    /// </summary>
    IAsyncEnumerable<TableFileInfo> ListAsync(
        string prefix, CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens an existing file for random-access reading.
    /// The caller owns the returned handle and must dispose it.
    /// </summary>
    ValueTask<IRandomAccessFile> OpenReadAsync(
        string path, CancellationToken cancellationToken = default);

    /// <summary>
    /// Creates a new file for sequential writing.
    /// The caller owns the returned handle and must dispose it.
    /// Fails if the file already exists when <paramref name="overwrite"/> is false.
    /// </summary>
    /// <remarks>
    /// Nothing is published until the caller calls <see cref="ISequentialFile.CompleteAsync"/>; disposing
    /// the file without completing it discards the write. With <paramref name="overwrite"/> false the
    /// existence check here only fails early: completion checks again, atomically where the backend can, so
    /// a file another writer published in the meantime is never replaced.
    /// </remarks>
    ValueTask<ISequentialFile> CreateAsync(
        string path, bool overwrite = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a file. Does not throw if the file does not exist.
    /// </summary>
    ValueTask DeleteAsync(
        string path, CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks whether a file exists.
    /// </summary>
    ValueTask<bool> ExistsAsync(
        string path, CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads the entire contents of a small file (e.g., <c>_last_checkpoint</c>, commit JSON).
    /// For large files, use <see cref="OpenReadAsync"/> instead.
    /// </summary>
    ValueTask<byte[]> ReadAllBytesAsync(
        string path, CancellationToken cancellationToken = default);

    /// <summary>
    /// <para>
    /// Atomically writes the entire contents of a small file only if the file does not
    /// already exist. Returns <see langword="true"/> when the file was created, or
    /// <see langword="false"/> when an existing file was left unchanged.
    /// </para>
    /// <para>
    /// The atomicity is LOAD-BEARING, not a quality-of-implementation detail: this is the primitive
    /// table-format commit protocols are built on, and a Delta or Iceberg commit is exactly the claim
    /// that this writer — and no other — created version N. An implementation that writes
    /// unconditionally, or that checks existence and then writes, lets two concurrent writers both
    /// believe they won; the loser's commit silently overwrites the winner's and the table loses
    /// whatever that version recorded. There is no error path for this. Backends that cannot create a
    /// file exclusively in one atomic step should emulate it (write elsewhere, then move under a
    /// destination-does-not-exist precondition) rather than approximate it.
    /// </para>
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>A Delta commit, and an Iceberg commit in the Hadoop layout, read the file back when the answer is unclear
    /// (#1178, #1181).</b> The write can land and still
    /// report <see langword="false"/>: a client that re-sends a request whose reply was lost finds its own file
    /// there, as S3's and Azure's SDKs do by default. Or it can land and then throw, for example on a timeout after
    /// the request was sent. Either result is fine to report. After either one, the Delta log reads the path with
    /// <see cref="ReadAllBytesAsync"/> and compares the bytes with what it sent, so it can tell its own commit from
    /// another writer's. If that read fails, it calls <see cref="ExistsAsync"/>. Iceberg's Hadoop layout does the same
    /// with a table's next <c>v&lt;N&gt;.metadata.json</c>.
    /// </para>
    /// <para>
    /// So both must see a file as soon as this method has created it. When they cannot settle the answer, the commit
    /// fails with <c>DeltaCommitStateUnknownException</c> rather than a conflict, and its files are kept for VACUUM; an
    /// Iceberg commit fails with <c>CommitStateUnknownException</c>, and keeps its files too.
    /// </para>
    /// </remarks>
    ValueTask<bool> TryWriteAllBytesAsync(
        string path, ReadOnlyMemory<byte> data,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Writes the entire contents of a small file atomically where possible.
    /// </summary>
    ValueTask WriteAllBytesAsync(
        string path, ReadOnlyMemory<byte> data,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Metadata about a file returned by <see cref="ITableFileSystem.ListAsync"/>.
/// </summary>
/// <param name="Path">The file's path, relative to the file system's root.</param>
/// <param name="Size">The file's length in bytes.</param>
/// <param name="LastModified">When the file was last written, or <see langword="default"/> when the backend did
/// not report it.</param>
public readonly record struct TableFileInfo(
    string Path,
    long Size,
    DateTimeOffset LastModified)
{
    /// <summary>
    /// The backend's version tag for the object, as its listing reported it, or <see langword="null"/> where the
    /// backend has none (a local file system). Compared only for equality: two listings that report different tags
    /// for one path saw two different objects, even when size and time agree. That is what lets a reader recognise
    /// a Delta log replaced under a snapshot it holds (#740).
    /// </summary>
    /// <remarks>
    /// <para>A tag must change whenever the object's CONTENT is written. Azure and S3 report their ETag; GCS
    /// reports the object generation, because its ETag also tracks metadata and an emulator's need not change on an
    /// overwrite at all.</para>
    /// <para>An init property rather than a fourth positional parameter, so the three-argument constructor and
    /// <c>Deconstruct</c> stay as they were for code compiled against them.</para>
    /// </remarks>
    public string? ETag { get; init; }
}
