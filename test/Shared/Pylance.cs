// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using System.Text;

namespace EngineeredWood.Tests.Interop;

/// <summary>
/// <para>The pylance tier of the Lance suites: EW writes a file or dataset and pylance reads it back (#1017). Linked
/// into both Lance test projects. Availability, skipping and the require switch are <see cref="InteropDriver"/>'s,
/// as for every other tier; what differs is that each test brings its own short script rather than calling a
/// driver, so <see cref="RunAsync"/> runs one.</para>
///
/// <para><b>Setup.</b> <c>pip install pylance==14.0.3 pyarrow==24.0.0</c>. <c>EW_LANCE_PYTHON</c> names an
/// interpreter to use instead of the one on PATH (a venv with an older pylance, say). Without pylance the tests
/// skip, unless <c>EW_REQUIRE_LANCE_PYLANCE_INTEROP=1</c>, which ci.yml sets.</para>
///
/// <para>A test that checks something in EW first and then asks pylance skips at its <see cref="Require"/> call,
/// so a machine without pylance still runs the EW part, and reports the test Skipped, not Passed.</para>
/// </summary>
internal static class Pylance
{
    /// <summary>The version these tests were established against. Recorded, not enforced.</summary>
    public const string ValidatedAgainstVersion = "14.0.3";

    public const string RequireEnvVar = "EW_REQUIRE_LANCE_PYLANCE_INTEROP";

    public const string InterpreterOverrideEnvVar = "EW_LANCE_PYTHON";

    /// <summary>
    /// How long one script may run: interpreter start, the pyarrow and lance imports, and the work. It guards
    /// against a hang, not against slowness. At 120 s it failed seven CI runs in ten days, always on net472 and
    /// always while Iceberg.Tests ran alongside (#1216). Pylance tests there routinely take
    /// 40-174 s each, against at most 55 s on net10.0, so 120 s was little more than their normal time.
    /// </summary>
    private const int TimeoutMs = 300_000;

    /// <summary>
    /// When a still-running script prints every thread's Python stack to stderr, which a timeout reports. Early
    /// enough that the dump is written before the kill, so a timeout says where the script was: still
    /// importing, inside a lance call, or waiting on a lock.
    /// </summary>
    private const int TracebackAfterSeconds = (TimeoutMs / 1000) - 15;

    /// <summary>How long to wait for a script's pipes to reach their end once it has exited or been killed.</summary>
    private const int DrainMs = 10_000;

    private static readonly InteropDriver Driver = new(
        scriptName: "pylance",
        probeExpression: "import json, lance, pyarrow; print(json.dumps({'v': lance.__version__}))",
        requireEnvVar: RequireEnvVar,
        timeoutMs: TimeoutMs,
        interpreterOverrideEnvVar: InterpreterOverrideEnvVar);

    public static bool Available => Driver.Available;

    public static string? Version => Driver.Version;

    /// <summary>Returns when pylance is present, skips the test when it is not, and throws when
    /// <see cref="RequireEnvVar"/> is <c>1</c>. The test must be <c>[SkippableFact]</c> or
    /// <c>[SkippableTheory]</c>.</summary>
    public static void Require() => Driver.Require();

    /// <summary>
    /// Runs <paramref name="script"/> under the interpreter that has pylance, with <paramref name="args"/> as its
    /// <c>sys.argv[1:]</c>, and returns its exit code and output. Requires pylance first (<see cref="Require"/>).
    /// The script runs from a file in a directory of its own, so nothing next to it can shadow a module it imports.
    /// </summary>
    public static async Task<PylanceRun> RunAsync(string script, params string[] args)
    {
        Require();
        string dir = Path.Combine(Path.GetTempPath(), $"ew-pylance-{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        string scriptPath = Path.Combine(dir, "check.py");
        try
        {
            // Prepended, so the script's own line numbers in a traceback are one higher than in the test.
            File.WriteAllText(
                scriptPath,
                $"import faulthandler; faulthandler.dump_traceback_later({TracebackAfterSeconds}, exit=False)\n" + script,
                new UTF8Encoding(false));
            var arguments = new StringBuilder().Append('"').Append(scriptPath).Append('"');
            foreach (string arg in args)
                arguments.Append(" \"").Append(arg).Append('"');
            var psi = new ProcessStartInfo(Driver.Interpreter!, arguments.ToString())
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
                StandardOutputEncoding = Encoding.UTF8,
                StandardErrorEncoding = Encoding.UTF8,
            };
            psi.EnvironmentVariables["PYTHONIOENCODING"] = "utf-8";
            var watch = Stopwatch.StartNew();
            using var proc = Process.Start(psi)!;

            // Both pipes at once: reading one to its end first can deadlock on a full other. On dedicated
            // threads, as in InteropDriver: xUnit runs test classes in parallel and each of these blocks a
            // thread for as long as the script runs, and on .NET Framework the pool adds threads only about
            // twice a second, so pool-scheduled readers and waits can go unscheduled for a long time.
            Task<string> stdout = StartLongRunning(() => proc.StandardOutput.ReadToEnd());
            Task<string> stderr = StartLongRunning(() => proc.StandardError.ReadToEnd());
            bool exited = await StartLongRunning(() => proc.WaitForExit(TimeoutMs)).ConfigureAwait(false);
            if (!exited)
            {
                try { proc.Kill(); } catch { }

                // One deadline for both readers, so a timeout is reported at most DrainMs late.
                Task.WaitAll(new Task[] { stdout, stderr }, DrainMs);
                throw new TimeoutException(
                    $"pylance script timed out after {TimeoutMs / 1000}s. "
                    + $"stdout tail: {Tail(Finished(stdout), 500)} stderr tail: {Tail(Finished(stderr), 4000)}");
            }

            // Bounded too: on .NET Framework a child started by a parallel test can inherit this one's pipe
            // handles and hold them open after this script has exited.
            if (!Task.WaitAll(new Task[] { stdout, stderr }, DrainMs))
            {
                throw new InvalidOperationException(
                    $"pylance script exited {proc.ExitCode} after {watch.Elapsed.TotalSeconds:F0}s, but its output "
                    + $"did not reach its end within {DrainMs / 1000}s.");
            }

            return new PylanceRun(proc.ExitCode, stdout.Result, stderr.Result);
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { }
        }
    }

    private static Task<T> StartLongRunning<T>(Func<T> work) =>
        Task.Factory.StartNew(work, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static string Finished(Task<string> reader) =>
        reader.Status == TaskStatus.RanToCompletion ? reader.Result : "(pipe reader did not finish)";

    private static string Tail(string s, int max) =>
        string.IsNullOrEmpty(s) || s.Length <= max ? s : s.Substring(s.Length - max);

    /// <summary><see cref="RunAsync"/>, asserting that the script succeeded; returns its stdout.</summary>
    public static async Task<string> RunCheckedAsync(string script, params string[] args)
    {
        var run = await RunAsync(script, args).ConfigureAwait(false);
        Assert.True(run.ExitCode == 0, $"pylance exited {run.ExitCode}; stderr: {run.Stderr}; stdout: {run.Stdout}");
        return run.Stdout;
    }
}

/// <summary>A pylance script's exit code and output.</summary>
internal sealed class PylanceRun
{
    public PylanceRun(int exitCode, string stdout, string stderr)
    {
        ExitCode = exitCode;
        Stdout = stdout;
        Stderr = stderr;
    }

    public int ExitCode { get; }

    public string Stdout { get; }

    public string Stderr { get; }
}
