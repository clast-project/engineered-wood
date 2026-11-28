// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace EngineeredWood.Lance.Table;

/// <summary>
/// Asks Windows whether a file could be deleted now, without deleting it. A delete opens the file for DELETE access;
/// <see cref="FileStream"/> cannot request that access without also deleting the file on close
/// (<see cref="FileOptions.DeleteOnClose"/>), so this opens it directly.
/// </summary>
internal static class WindowsFileProbe
{
    private const uint Delete = 0x00010000;
    private const uint ShareAll = 0x1 | 0x2 | 0x4; // FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE
    private const uint OpenExisting = 3;
    private const uint FlagBackupSemantics = 0x02000000;

    /// <summary>
    /// Whether <paramref name="path"/> opens for DELETE access. Sharing everything, the probe itself never stops
    /// another handle from reading, writing or deleting the file while it is open. MEASURED (#1012): it fails with a
    /// sharing violation against a handle that shares reading but not deleting, where a read-only open succeeds.
    /// </summary>
    public static bool CanOpenForDelete(string path)
    {
        using SafeFileHandle handle = CreateFileW(path, Delete, ShareAll, IntPtr.Zero, OpenExisting,
            FlagBackupSemantics, IntPtr.Zero);
        return !handle.IsInvalid;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateFileW(
        string fileName, uint desiredAccess, uint shareMode, IntPtr securityAttributes, uint creationDisposition,
        uint flagsAndAttributes, IntPtr templateFile);
}
