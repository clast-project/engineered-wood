// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Tests.Interop;

namespace EngineeredWood.Iceberg.Tests.Interop;

/// <summary>
/// The availability probe of <see cref="InteropDriver"/>, which decides whether a whole interop tier runs. #1093: on a
/// cold CI runner DuckDB drew its progress bar on stdout ahead of the probe's JSON, the probe failed to parse it, and
/// the exception was swallowed, so the DuckDB tier went red with no reason given.
/// </summary>
public class InteropProbeTests
{
    private static InteropDriver Probe(string expression) => new(
        scriptName: "unused.py",
        probeExpression: expression,
        requireEnvVar: "EW_TEST_UNUSED_REQUIRE",
        timeoutMs: 30_000,
        interpreterOverrideEnvVar: DuckDbIceberg.InterpreterOverrideEnvVar);

    private static void SkipWithoutPython() =>
        Skip.IfNot(Probe("import json; print(json.dumps({'v': '1'}))").Available, "no python interpreter");

    [SkippableFact]
    public void Probe_ReadsTheVersionAfterAProgressBar()
    {
        SkipWithoutPython();

        // What DuckDB printed: redraws of a bar, each started by a bare carriage return, then the probe's JSON.
        var driver = Probe("import json, sys; "
            + "sys.stdout.write('\\r  0% [    ]\\r 50% [==  ]\\r100% [====]\\n'); "
            + "print(json.dumps({'v': '2.0.0'}))");

        Assert.True(driver.Available, driver.UnavailableReason);
        Assert.Equal("2.0.0", driver.Version);
    }

    [SkippableFact]
    public void Probe_ThatPrintsNoVersion_SaysWhatItPrinted()
    {
        SkipWithoutPython();

        var driver = Probe("print('not json')");

        Assert.False(driver.Available);
        Assert.Contains("printed no version", driver.UnavailableReason);
        Assert.Contains("not json", driver.UnavailableReason);
    }

    [SkippableFact]
    public void Probe_ThatFails_ReportsItsError()
    {
        SkipWithoutPython();

        var driver = Probe("import no_such_module_for_ew");

        Assert.False(driver.Available);
        Assert.Contains("No module named", driver.UnavailableReason);
    }
}
