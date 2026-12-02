// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Diagnostics;
using System.Text;
using System.Text.RegularExpressions;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Tests.Lineage;
using EngineeredWood.IO;

namespace EngineeredWood.Iceberg.Tests.Rest;

/// <summary>
/// <para>Iceberg Java 1.12.0's own REST catalog server (<c>RESTCatalogServer</c>, the server behind the
/// <c>apache/iceberg-rest-fixture</c> image), run as a process for one test class. It is built by
/// <c>TestData/rest-fixture/setup.sh</c> into the directory <c>EW_ICEBERG_REST_FIXTURE_DIR</c> names; without it the
/// tier is skipped, or fails when <c>EW_REQUIRE_ICEBERG_REST_INTEROP=1</c>.</para>
/// <para>It listens on a free port (<c>CATALOG_REST_PORT=0</c>; the log says which), keeps its catalog in an in-memory
/// sqlite database, and writes metadata files under a temporary warehouse through the test-only <c>LocalFileIO</c>
/// (the default Hadoop one needs winutils on Windows). Needs Java 17 or later: <c>JAVA_HOME</c>'s, else
/// <c>java</c>.</para>
/// </summary>
public sealed class RestFixture : IDisposable
{
    public const string DirectoryEnvVar = "EW_ICEBERG_REST_FIXTURE_DIR";
    public const string RequireEnvVar = "EW_REQUIRE_ICEBERG_REST_INTEROP";

    private static readonly Regex Listening = new(@"ServerConnector@\S+\{[^}]*\}\{[^}:]*:(\d+)\}", RegexOptions.Compiled);

    private readonly SemaphoreSlim _starting = new(1, 1);
    private readonly StringBuilder _log = new();
    private Process? _process;

    /// <summary>The server's base URI, once started.</summary>
    public Uri Uri { get; private set; } = null!;

    /// <summary>The local directory the server's warehouse is in.</summary>
    public string Warehouse { get; } = Path.Combine(Path.GetTempPath(), "ew_rest_" + Guid.NewGuid().ToString("N"));

    private static string? Directory_ => Environment.GetEnvironmentVariable(DirectoryEnvVar) is { Length: > 0 } dir ? dir : null;

    /// <summary>Why the tier cannot run here, or <see langword="null"/> when it can.</summary>
    public static string? UnavailableReason =>
        Directory_ is not { } dir ? $"{DirectoryEnvVar} is not set (build the fixture with TestData/rest-fixture/setup.sh)"
        : !Directory.Exists(Path.Combine(dir, "jars")) ? $"{DirectoryEnvVar}={dir} has no jars/ directory"
        : !File.Exists(Path.Combine(dir, "classes", "ew", "fixture", "LocalFileIO.class")) ? $"{DirectoryEnvVar}={dir} has no compiled LocalFileIO"
        : null;

    /// <summary>Starts the server (once per class), or skips the test when the fixture is not built and the tier is
    /// not required.</summary>
    public async Task StartAsync()
    {
        if (UnavailableReason is { } reason)
        {
            if (Environment.GetEnvironmentVariable(RequireEnvVar) == "1")
                throw new InvalidOperationException($"{RequireEnvVar}=1 but the REST fixture is unavailable: {reason}");
            Skip.If(true, reason);
        }

        await _starting.WaitAsync();
        try
        {
            if (_process is null)
                await LaunchAsync();
        }
        finally
        {
            _starting.Release();
        }
    }

    /// <summary>A catalog on this server, its commits checked as every test catalog's are, and
    /// <paramref name="resolver"/> the fallback of each table's own resolver. The server issues a token for any
    /// credential (and never checks one), so <paramref name="properties"/> can exercise the client's OAuth2 requests
    /// against Java's token endpoint.</summary>
    internal async Task<ValidatingRestCatalog> CatalogAsync(
        StorageResolver resolver, IReadOnlyDictionary<string, string>? properties = null) =>
        TestCatalogs.Rest(await RestCatalog.ConnectAsync(
            new RestCatalogOptions { Uri = Uri, StorageResolver = resolver, Properties = properties }), resolver);

    /// <summary>The warehouse as the server names locations in it.</summary>
    public string WarehouseUri => new Uri(Warehouse + Path.DirectorySeparatorChar).AbsoluteUri.TrimEnd('/');

    private async Task LaunchAsync()
    {
        var dir = Directory_!;
        Directory.CreateDirectory(Warehouse);
        var javaHome = Environment.GetEnvironmentVariable("JAVA_HOME");
        bool windows = System.Runtime.InteropServices.RuntimeInformation.IsOSPlatform(System.Runtime.InteropServices.OSPlatform.Windows);
        var java = javaHome is { Length: > 0 } && File.Exists(Path.Combine(javaHome, "bin", windows ? "java.exe" : "java"))
            ? Path.Combine(javaHome, "bin", "java")
            : "java";
        // net472 has no ArgumentList; the class path is the only argument with spaces in it.
        var classPath = Path.Combine(dir, "jars", "*") + Path.PathSeparator + Path.Combine(dir, "classes");
        var info = new ProcessStartInfo(java)
        {
            Arguments = $"-cp \"{classPath}\" org.apache.iceberg.rest.RESTCatalogServer",
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };
        info.Environment["CATALOG_REST_PORT"] = "0";
        info.Environment["CATALOG_WAREHOUSE"] = WarehouseUri;
        info.Environment["CATALOG_IO__IMPL"] = "ew.fixture.LocalFileIO";
        info.Environment.Remove("HADOOP_HOME");

        var port = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        void Read(string? line)
        {
            if (line is null)
                return;
            lock (_log)
                _log.AppendLine(line);
            if (Listening.Match(line) is { Success: true } match)
                port.TrySetResult(int.Parse(match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture));
        }

        _process = Process.Start(info) ?? throw new InvalidOperationException($"Could not start {java}.");
        _process.OutputDataReceived += (_, e) => Read(e.Data);
        _process.ErrorDataReceived += (_, e) => Read(e.Data);
        _process.Exited += (_, _) => port.TrySetException(new InvalidOperationException("The REST fixture exited."));
        _process.EnableRaisingEvents = true;
        _process.BeginOutputReadLine();
        _process.BeginErrorReadLine();

        var started = await Task.WhenAny(port.Task, Task.Delay(TimeSpan.FromSeconds(90)));
        if (started != port.Task || port.Task.IsFaulted)
        {
            string log;
            lock (_log)
                log = _log.ToString();
            Dispose();
            throw new InvalidOperationException($"The REST fixture did not start:{Environment.NewLine}{log}");
        }
        Uri = new Uri($"http://127.0.0.1:{port.Task.Result}/");
    }

    public void Dispose()
    {
        try
        {
            if (_process is { HasExited: false })
            {
                _process.Kill();
                _process.WaitForExit(10_000);
            }
        }
        catch (InvalidOperationException)
        {
        }
        _process?.Dispose();
        _process = null;
        try { Directory.Delete(Warehouse, recursive: true); } catch { }
    }
}
