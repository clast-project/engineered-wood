// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Avro.Tests;

/// <summary>
/// The fastavro helpers read stdout to its end before their timed wait, so a Python that stalled hung the test
/// run with no timeout, and a full stderr pipe could deadlock it. <see cref="PythonProcess"/> bounds both.
/// </summary>
/// <remarks>
/// CI runs every test assembly at once, and on a starved Windows runner a Python process can take tens of seconds
/// to start, to finish trivial work, or to go away after it is killed (#1092). So these tests check what happened,
/// not how long it took: a timeout here guards against a hang, and is never the thing being tested.
/// </remarks>
public class PythonProcessTests
{
    /// <summary>
    /// How long a killed interpreter may take to be gone. On a starved runner one took more than 10 s. The script
    /// itself runs far longer, so a kill that missed is still caught rather than outlived.
    /// </summary>
    private const int ExitAfterKillMs = 120_000;

    /// <summary>How long the overrunning script sleeps unless its id file is deleted first.</summary>
    private const int OverrunScriptSeconds = 600;

    private static readonly Lazy<string?> Python = new(() =>
    {
        foreach (string candidate in new[] { "python3", "python" })
        {
            try
            {
                if (PythonProcess.Run(candidate, "--version", 10_000).ExitCode == 0)
                    return candidate;
            }
            catch
            {
                // not on the PATH
            }
        }
        return null;
    });

    /// <summary>
    /// The script reports its own process id before it sleeps, so the test checks that the interpreter itself
    /// is gone, not only that the wait gave up: on Windows a venv's <c>python.exe</c> can be a launcher that runs
    /// the interpreter as a child, and killing the launcher alone leaves the child running.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The test opens a handle on the interpreter while it is still sleeping and keeps it until the end. Once
    /// every handle on a process is closed Windows may give its id to a new process, and on a busy CI runner it
    /// did: looking the id up only after the kill found an unrelated process and reported Python as still running.
    /// </para>
    /// <para>
    /// A handle is trusted only if <see cref="PythonProcess.Run"/> was still running after it was opened. Run
    /// holds its own handle on the process until it returns, so up to then the id cannot have been reused. If the
    /// test could not open Python in that window (its thread starved past the timeout, or the kill came between
    /// reading the id and opening it), the attempt proves nothing either way and is repeated.
    /// </para>
    /// </remarks>
    [SkippableFact]
    public void AProcessThatOverruns_IsKilledAndReported()
    {
        Skip.If(Python.Value == null, "Python is not on the PATH.");
        const int attempts = 3;
        for (int attempt = 1; attempt <= attempts; attempt++)
        {
            if (TryOverrun())
                return;
        }
        Assert.Fail($"In {attempts} attempts the test never opened Python before the run timed out.");
    }

    /// <summary>
    /// One overrun: false when the test could not open the interpreter while the run was still going, so there
    /// is nothing to check; otherwise asserts that the interpreter is gone and returns true.
    /// </summary>
    private static bool TryOverrun()
    {
        string id = Guid.NewGuid().ToString("N");
        // An apostrophe in the path: spliced into the script's source, it ended the string literal.
        string pidFile = Path.Combine(Path.GetTempPath(), $"ew_python_pid_o'brien_{id}.txt");
        string script = Path.Combine(Path.GetTempPath(), $"ew_python_overrun_{id}.py");
        // The script sleeps past the run's timeout, but stops as soon as its id file is gone. Deleting the file
        // in the finally below ends the interpreter of this attempt even when the kill missed it (a launcher's
        // child, which .NET Framework cannot kill) and the test never opened it, with no process id involved.
        File.WriteAllText(script, """
            import os, sys, time
            pid_file = sys.argv[1]
            with open(pid_file, "w") as f:
                f.write(str(os.getpid()))
            deadline = time.monotonic() + int(sys.argv[2])
            while os.path.exists(pid_file) and time.monotonic() < deadline:
                time.sleep(0.1)
            """);
        System.Diagnostics.Process? interpreter = null;
        bool openedInTime = false;
        try
        {
            // Long enough for the interpreter to start and write its id on a busy machine, far short of the sleep.
            // If it does not, the attempt proves nothing and is repeated.
            var run = Task.Run(() => PythonProcess.Run(
                Python.Value!, $"-I \"{script}\" \"{pidFile}\" {OverrunScriptSeconds}", 20_000));

            while (!run.IsCompleted)
            {
                if (TryReadPid(pidFile) is int pid)
                {
                    interpreter = TryOpen(pid);
                    break;
                }
                Thread.Sleep(20);
            }
            // Checked after the open: while Run has not returned, its handle keeps the id from being reused.
            openedInTime = interpreter != null && !run.IsCompleted;

            // A TimeoutException is thrown only when Run gave up waiting, so this needs no wall-clock check.
            var timeout = Assert.Throws<TimeoutException>(() => run.GetAwaiter().GetResult());
            Assert.DoesNotContain("killing it failed", timeout.Message);

            if (!openedInTime)
                return false;
            Assert.True(
                interpreter!.WaitForExit(ExitAfterKillMs),
                $"Python (pid {interpreter.Id}, {Describe(interpreter)}) is still running " +
                $"{ExitAfterKillMs / 1000} s after the kill.");
            return true;
        }
        finally
        {
            if (interpreter != null)
            {
                // Only a handle opened in time is known to be Python; any other may be an unrelated process.
                if (openedInTime)
                {
                    try { if (!interpreter.HasExited) interpreter.Kill(); } catch { /* raced to exit */ }
                }
                interpreter.Dispose();
            }
            File.Delete(pidFile);
            File.Delete(script);
        }
    }

    /// <summary>The id the script wrote, or null while the file is missing or not yet complete.</summary>
    private static int? TryReadPid(string pidFile)
    {
        try
        {
            return int.TryParse(File.ReadAllText(pidFile), out int pid) ? pid : null;
        }
        catch (IOException)
        {
            return null; // not created yet, or still open for writing
        }
    }

    /// <summary>
    /// Opens the process and holds its handle, so its id cannot be reused while the test looks at it. Null if
    /// it has already exited, or if the id now belongs to something other than Python.
    /// </summary>
    private static System.Diagnostics.Process? TryOpen(int pid)
    {
        System.Diagnostics.Process p;
        try
        {
            p = System.Diagnostics.Process.GetProcessById(pid);
        }
        catch (ArgumentException)
        {
            return null; // no such process
        }

        try
        {
            // GetProcessById only checks that the id exists. Reading Handle opens the process and caches the
            // handle, which WaitForExit then waits on.
            _ = p.Handle;
            if (p.ProcessName.IndexOf("python", StringComparison.OrdinalIgnoreCase) >= 0)
                return p;
        }
        catch (Exception ex) when (ex is InvalidOperationException or System.ComponentModel.Win32Exception)
        {
            // exited between the lookup and the open
        }
        p.Dispose();
        return null;
    }

    private static string Describe(System.Diagnostics.Process p)
    {
        try
        {
            return $"{p.ProcessName}, started {p.StartTime:HH:mm:ss.fff}";
        }
        catch (Exception ex)
        {
            return ex.GetType().Name;
        }
    }

    private static bool HasExited(int pid, TimeSpan wait)
    {
        try
        {
            using var p = System.Diagnostics.Process.GetProcessById(pid);
            return p.WaitForExit((int)wait.TotalMilliseconds);
        }
        catch (ArgumentException)
        {
            return true; // no such process
        }
    }

    /// <summary>
    /// Python exits but leaves a process it started holding its stdout. Waiting for the output used to give up
    /// after 5 s per pipe and return what it had, empty, as if the run had finished.
    /// </summary>
    /// <remarks>
    /// The child sleeps far longer than any wait here, and the test checks it is still running once Run has thrown:
    /// that shows Run reported the open pipe instead of waiting for the child to let go of it, with no clock involved.
    /// </remarks>
    [SkippableFact]
    public void OutputHeldOpenByAChild_IsReportedNotReturnedEmpty()
    {
        Skip.If(Python.Value == null, "Python is not on the PATH.");
        string dir = Path.Combine(Path.GetTempPath(), $"ew_python_{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        string script = Path.Combine(dir, "spawn.py");
        string pidFile = Path.Combine(dir, "child.pid");
        File.WriteAllText(script, """
            import subprocess, sys
            child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"], stdout=sys.stdout, stderr=sys.stderr)
            with open(sys.argv[1], "w") as f:
                f.write(str(child.pid))
            print("parent done", flush=True)
            """);
        int? pid = null;
        try
        {
            var e = Assert.Throws<IOException>(() =>
                PythonProcess.Run(Python.Value!, $"-I \"{script}\" \"{pidFile}\"", PythonProcess.ReadTimeoutMs));
            Assert.Contains("still open", e.Message);
            pid = int.Parse(File.ReadAllText(pidFile));
            Assert.False(HasExited(pid.Value, TimeSpan.Zero), "The child exited before Run reported its open pipe.");
        }
        finally
        {
            if (pid == null && File.Exists(pidFile))
                pid = int.Parse(File.ReadAllText(pidFile));
            if (pid is int alive && !HasExited(alive, TimeSpan.Zero))
            {
                try { System.Diagnostics.Process.GetProcessById(alive).Kill(); } catch { /* raced to exit */ }
            }
            Directory.Delete(dir, recursive: true);
        }
    }

    /// <summary>More than a pipe buffer on stderr before anything on stdout: reading stdout first deadlocked.</summary>
    [SkippableFact]
    public void ALargeStderr_DoesNotDeadlock()
    {
        Skip.If(Python.Value == null, "Python is not on the PATH.");
        var result = PythonProcess.Run(
            Python.Value!, "-c \"import sys; sys.stderr.write('x' * 1000000); sys.stderr.flush(); print('done')\"", 60_000);
        Assert.Equal(0, result.ExitCode);
        Assert.Equal("done", result.Stdout.Trim());
        Assert.Equal(1_000_000, result.Stderr.Length);
    }
}
