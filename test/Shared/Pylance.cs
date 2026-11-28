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

    private const int TimeoutMs = 120_000;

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
            File.WriteAllText(scriptPath, script, new UTF8Encoding(false));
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
            using var proc = Process.Start(psi)!;
            // Both pipes at once: reading one to its end first can deadlock on a full other.
            Task<string> stdout = proc.StandardOutput.ReadToEndAsync();
            Task<string> stderr = proc.StandardError.ReadToEndAsync();
            if (!await Task.Run(() => proc.WaitForExit(TimeoutMs)).ConfigureAwait(false))
            {
                try { proc.Kill(); } catch { }
                throw new TimeoutException($"pylance script timed out after {TimeoutMs / 1000}s.");
            }
            return new PylanceRun(proc.ExitCode, await stdout.ConfigureAwait(false), await stderr.ConfigureAwait(false));
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { }
        }
    }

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
