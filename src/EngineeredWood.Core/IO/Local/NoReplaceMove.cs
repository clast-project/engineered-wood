// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using System.Text;

namespace EngineeredWood.IO.Local;

/// <summary>
/// Moves a fully written file into place only if nothing is there yet, atomically: the create-if-absent step
/// that local commits (Delta, Iceberg, Lance) rely on.
/// </summary>
/// <remarks>
/// <para><see cref="File.Move(string, string)"/> is not enough on Unix. .NET implements the no-overwrite move as
/// an existence check followed by <c>rename(2)</c>, which replaces an existing target, so writers that race past
/// the check all "succeed" and each replaces the one before (#1022). On Windows it is <c>MoveFileEx</c> without
/// <c>MOVEFILE_REPLACE_EXISTING</c>, which is atomic, so Windows keeps it.</para>
///
/// <para>On Linux the move is <c>renameat2(RENAME_NOREPLACE)</c>. Where the kernel, C library or filesystem lacks
/// that, and on other Unix systems, it is <c>link(2)</c> followed by unlinking the source: <c>link</c> fails with
/// <c>EEXIST</c> rather than replace, and the target appears with its whole content, as a rename would.</para>
/// </remarks>
internal static unsafe class NoReplaceMove
{
    private static readonly bool IsWindows = RuntimeInformation.IsOSPlatform(OSPlatform.Windows);
    private static readonly bool IsLinux = RuntimeInformation.IsOSPlatform(OSPlatform.Linux);

    // renameat2 is absent before glibc 2.28 and in some other C libraries; once missing, stop asking. Tests set
    // it to drive the link fallback on a Linux whose renameat2 works.
    internal static volatile bool s_renameat2Unavailable;

    // EEXIST and EINVAL have these values on every Unix .NET runs on; the others are Linux's, used only there.
    private const int EEXIST = 17;
    private const int EINVAL = 22;
    private const int ENOSYS = 38;
    private const int EOPNOTSUPP = 95;

    private const int AT_FDCWD = -100;
    private const uint RENAME_NOREPLACE = 1;

    /// <summary>
    /// Moves <paramref name="source"/> to <paramref name="destination"/>, which must be on the same volume, unless
    /// <paramref name="destination"/> exists.
    /// </summary>
    /// <returns>
    /// True when the file was moved, false when <paramref name="destination"/> already existed. Then nothing was
    /// replaced and <paramref name="source"/> is left in place.
    /// </returns>
    /// <exception cref="IOException">The move failed for another reason.</exception>
    public static bool TryMove(string source, string destination)
    {
        if (IsWindows)
        {
            try
            {
                File.Move(source, destination);
                return true;
            }
            catch (IOException) when (File.Exists(destination))
            {
                return false;
            }
        }

        byte[] sourceBytes = ToNullTerminatedUtf8(source);
        byte[] destinationBytes = ToNullTerminatedUtf8(destination);
        fixed (byte* src = sourceBytes)
        fixed (byte* dst = destinationBytes)
        {
            if (IsLinux && !s_renameat2Unavailable)
            {
                int result;
                try
                {
                    result = renameat2(AT_FDCWD, src, AT_FDCWD, dst, RENAME_NOREPLACE);
                }
                catch (EntryPointNotFoundException)
                {
                    s_renameat2Unavailable = true;
                    result = -1;
                }

                if (result == 0)
                    return true;
                if (!s_renameat2Unavailable)
                {
                    int errno = Marshal.GetLastWin32Error();
                    if (errno == EEXIST)
                        return false;
                    // EINVAL: the filesystem does not support the flag. ENOSYS: the kernel predates it.
                    if (errno is not (EINVAL or ENOSYS or EOPNOTSUPP))
                        throw Failure("rename", errno, source, destination);
                }
            }

            if (link(src, dst) != 0)
            {
                int errno = Marshal.GetLastWin32Error();
                if (errno == EEXIST)
                    return false;
                throw Failure("link", errno, source, destination);
            }
        }

        // The target is published; the source is now a second name for it. A failure to remove that name leaves a
        // hidden temp file behind, which the caller's cleanup treats like any other.
        try
        {
            File.Delete(source);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
        return true;
    }

    private static IOException Failure(string operation, int errno, string source, string destination) =>
        new($"Could not move '{source}' to '{destination}': {operation} failed with errno {errno}.");

    private static byte[] ToNullTerminatedUtf8(string path)
    {
        byte[] bytes = new byte[Encoding.UTF8.GetByteCount(path) + 1];
        Encoding.UTF8.GetBytes(path, 0, path.Length, bytes, 0);
        return bytes;
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int link(byte* oldpath, byte* newpath);

    [DllImport("libc", SetLastError = true)]
    private static extern int renameat2(int olddirfd, byte* oldpath, int newdirfd, byte* newpath, uint flags);
}
