# span-lifetime-scan

A Roslyn scan for the hazard in [doc/arrow-span-lifetime.md](../../doc/arrow-span-lifetime.md): a span read
off an Apache Arrow array after the last use of the array. The array's native memory may then be freed
under the span. Written for #834, which swept the test projects with it.

## What it reports

It compiles one project's sources against that project's built assemblies, signed with the repository's
key so that `InternalsVisibleTo` grants resolve. It finds every `Span<T>`/`ReadOnlySpan<T>` returned by
a member of an `Apache.Arrow` type (`Values`, `GetBytes`, `ValueOffsets`, `ArrowBuffer.Span`, …). It
walks the receiver to its root (a local, a parameter, `this` or a temporary) and reports the site when
nothing mentions the root later in the enclosing method, lambda, local function or accessor. A `using`
resource counts as alive (`using var x`, or the declaration of a `using (...)` statement, but not a local merely
declared in its body), and so does an owner reached through `this` (a field): the instance is the caller's to
keep alive. A static call's result is owned by its first argument only for helpers known to return it
(`Assert.IsType`, `Assert.IsAssignableFrom`, `Assert.Single`, `Unsafe.As`); any other call's result is a
temporary.

Each line gives the site, the owner, and how the span is consumed where it is taken. `indexed` and
`length` mean no call runs between taking the span and reading it, so such sites are left alone.

Its limits:
- **Liveness is lexical, with two refinements.** A mention counts only after the span's last read (a span stored in a
  local is read until that local's last use), and not in a branch exclusive with the site's: the other side of an
  `if`/`else` or `?:`, or another `switch` section or arm. Other paths are not followed, so a mention after a
  `return` on another path still counts as alive.
- **A captured variable is reported.** A lambda's captured local lives in a closure the running delegate
  references, so such reports are false positives.
- **Ownership is not followed into callers.** A helper that reads spans off its parameter is reported even
  when every caller keeps the array alive. In library code the rule is to root at the entry point, so a
  report there is a question about the call tree, not a fix.

## Running it

Build the solution in Release first, so that every project has a `bin/Release/net10.0`. A library's own
`bin` lacks its package dependencies, so scan a `src` project against its test project's output. From the
repository root, in Git Bash:

```bash
dotnet build -c Release
dotnet build build/span-lifetime-scan -c Release
scan=build/span-lifetime-scan/bin/Release/net10.0/span-lifetime-scan.exe
export SPANSCAN_SNK=$PWD/Clast.snk

# One test project:
$scan test/EngineeredWood.Avro.Tests test/EngineeredWood.Avro.Tests/bin/Release/net10.0

# A library, against its tests' output:
$scan src/EngineeredWood.Avro test/EngineeredWood.Avro.Tests/bin/Release/net10.0

# The .NET Framework branches (#else of `#if NET…`), which a net10.0 scan never sees:
$scan test/EngineeredWood.Avro.Tests test/EngineeredWood.Avro.Tests/bin/Release/net10.0 net472
```

The optional third argument picks the preprocessor symbols: a target framework (`net10.0`, the default, or
`net11.0`, `net8.0`, `netstandard2.0`, `net472`), with the SDK's cumulative `…_OR_GREATER` symbols, or a
comma-separated list of your own. Scan every framework the project targets, since a keep-alive inside one branch of
an `#if` protects only the targets that compile it. The libraries' net472 tests run their `netstandard2.0` build, so
for a library that is the one to scan, not `net472`. Several targets, `;`-separated (`"net10.0;net8.0;netstandard2.0"`), scan in one run:
the references load once, and a target whose sources preprocess to the same tokens as one already scanned is
skipped, since it would report the same (`SPANSCAN_FIX` takes one target at a time).

The framework references are the scanner's own runtime, .NET 10, unless `SPANSCAN_REFDIR` names another runtime
directory. A newer target's branches can need it: Core's `#if NET11_0_OR_GREATER` code uses .NET 11 APIs.

Code generated at build time, such as the ORC and Lance protobuf classes, lives in `obj/`. The scan
compiles it from `obj/Release/net10.0`, without scanning it, so the project must have been built there
first. Otherwise every use of those types is unresolved.

Sites go to stdout as `path(line): owner kind and name | consumption | source line`. `SPANSCAN_TSV=1` writes
them tab-separated instead, with the enclosing member: path, line, member, owner, consumption, source line. It
also writes each binding error, as `ERROR`, path, line, id and message.
A summary per project goes to stderr, with two error counts. The first is all compile errors. About a dozen are
normal: native DLLs that can't be referenced, and an `[Experimental]` API's diagnostic. The second, `binding`,
leaves those out. Up to 5 is normal: code a source generator writes at build time, which the scan cannot see, and
a package only another target references (Brotli, on netstandard2.0). `SPANSCAN_ERRORS=1` lists the most common
ones. Any other binding error means unresolved symbols, and with them, sites possibly missed.

## The CI check

`check.py` runs the scan over every `src/` project, for each framework in its `<TargetFrameworks>` (one run of the
scanner per set of framework references), and fails
when it reports a site that [`allowlist.txt`](allowlist.txt) does not list. For a target newer than .NET 10, it
passes that runtime's directory as `SPANSCAN_REFDIR`. An older target compiles against .NET 10's assemblies, because
the test output's packages are their net10.0 builds. CI runs it in the net10.0 test leg (`.github/workflows/ci.yml`),
against the test projects that leg has built. Sites `indexed` or `length` are left out, as above. A target newer
than .NET 10 whose runtime is not installed is an error, not a fallback.

It also fails on a binding error that [`binding-errors.txt`](binding-errors.txt) does not list, since the scan cannot
see sites in code it cannot bind. Fix the cause, usually a reference missing from the output the project is scanned
against. Or, for code the scan cannot see (a source generator's output, a package only another target references),
list the error there, in the same format as the allowlist below: `path | id | message`, under a reason.

```bash
dotnet build -c Release -p:EwTestTargetFrameworks=net10.0   # what the CI leg builds
dotnet build build/span-lifetime-scan -c Release
dotnet build src/EngineeredWood.Parquet.TestTool -c Release -f net10.0
python build/span-lifetime-scan/check.py
```

Each `src/` project is scanned against its own test project's output, else the first `*.Tests` output that holds
its assembly, else its own (the test tool, an Exe). A project no built output holds is listed as not scanned.
`--selection <slnx or slnf>`, which CI passes, makes that a failure for any `src/` project the file names: a project
a change selected must not pass unscanned.

When it fails, it prints each new site, and the allowlist line for it. For each one, either:
- **Root the array.** Add `GC.KeepAlive(owner)` after the span's last read, at the entry point that receives or
  builds the array (see [the rule](../../doc/arrow-span-lifetime.md#the-rule)). The site then drops out of the scan.
- **Allowlist it,** when the array is kept alive elsewhere: a caller roots it, a long-lived object holds it, or
  the report is a false positive (a captured local, an owner used later under another name). Add the line under a
  `#` line saying which. `python build/span-lifetime-scan/check.py --update` adds every new site under a TODO
  reason; the check rejects that reason until it is replaced.

An entry is `path | member | owner | consumption | source line`, with no line number, so it survives edits
elsewhere in the file. An entry counts occurrences in the source: the same text on two lines (in two branches of an
`#if`, say) is two entries, even though no one target compiles both. Changing the line itself, renaming its method or moving it to another file reports it again
as new: read it again, and update its entry. An entry the scan no longer reports is a warning, not a failure;
`--update` removes such entries, and keeps every reason line that still has entries under it. It updates both lists. While
a binding error is new, it keeps the allowlist's stale entries, since a site in code the scan could not bind would
otherwise be dropped.

## Fix mode (tests)

`SPANSCAN_FIX=1` rewrites the scanned files. For each reported owner in a method, it inserts
`GC.KeepAlive(owner);` after the statement holding the last read of the span. It follows the span into span
locals (`Cast`, `Slice`) and moves an existing keep-alive that was placed too early. Sites it cannot handle
go to stderr as `MANUAL`: an expression-bodied member, or a read inside a `return` or `throw`. Two steps
remain afterwards:

```bash
# An owner that is a pattern variable (`x is BinaryArray b`) is out of scope after its statement: remove
# the keep-alives the compiler rejects, and fix those sites by hand.
dotnet build -c Release -f net10.0 2>&1 | python build/span-lifetime-scan/prune_uncompilable.py

# Two owners read in one statement can leave a repeated keep-alive: keep each name's last.
python build/span-lifetime-scan/dedupe_runs.py test

# Fix mode sees only the active branch of an #if, so a keep-alive it inserts there protects only the targets that
# compile it. List every keep-alive inside a conditional branch, and move each one below its #endif unless the
# code it protects exists only in that branch.
python build/span-lifetime-scan/keepalive_in_if.py test
```

Then rebuild every target framework, and read the diff. For a shared helper, rooting the array once at its
entry point (as `ArrowValues.Render` does) reads better than a keep-alive in each branch.
