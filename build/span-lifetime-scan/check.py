#!/usr/bin/env python3
"""CI check for the Arrow span-lifetime hazard (doc/arrow-span-lifetime.md).

Runs span-lifetime-scan over every src/ project that has a built bin to scan against, once per target framework
in its <TargetFrameworks> (each its own #if branches: net11.0, net10.0, net8.0, netstandard2.0, net472), and fails
when it reports a site that allowlist.txt does not list. Sites indexed or measured where the span is taken (`indexed`, `length`) are left out, as the scan's README
explains.

    python build/span-lifetime-scan/check.py            # check
    python build/span-lifetime-scan/check.py --update   # add new sites under a TODO reason, drop stale ones

Needs a Release build first (test projects for net10.0) and the scanner built in Release; see README.md.
"""

import argparse
import collections
import concurrent.futures
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
ALLOWLIST = HERE / "allowlist.txt"
SCANNER = HERE / "bin" / "Release" / "net10.0" / "span-lifetime-scan.dll"
SKIPPED_CONSUMPTION = ("indexed", "length")
TODO = "TODO"
SEP = " | "
DOC = "doc/arrow-span-lifetime.md"
REL_ALLOWLIST = "build/span-lifetime-scan/allowlist.txt"

# More binding errors than this (compile errors other than native DLLs and [Experimental] diagnostics) means the bin
# directory lacked references, so sites were missed. At 8da32a17 the most is 5: Iceberg's source-generated JSON
# context, which the scan cannot see; net472 Core's Brotli branch has 3.
MAX_COMPILE_ERRORS = 10


def github(kind, message, path=None, line=None):
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    where = ""
    if path:
        where = f" file={path}" + (f",line={line}" if line else "")
    message = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    print(f"::{kind}{where}::{message}")


def bin_for(project):
    """The net10.0 output to scan a src project against: its test project's, else another test project's that holds
    its assembly and its package references (Apache.Arrow.dll), else its own (an Exe's output holds its packages).
    Only test projects: CI's net10.0 leg builds those and not the benchmarks, so a local run scans what CI does."""
    name = project.name
    candidates = [ROOT / "test" / f"{name}.Tests"]
    candidates += sorted(p for p in (ROOT / "test").glob("*.Tests") if p.is_dir() and p not in candidates)
    candidates.append(project)
    for c in candidates:
        b = c / "bin" / "Release" / "net10.0"
        if (b / f"{name}.dll").exists() and (b / "Apache.Arrow.dll").exists():
            return b
    return None


def target_frameworks(project):
    """The project's <TargetFrameworks>, each a symbol set the scan takes: every #if branch some build compiles."""
    text = next(project.glob("*.csproj")).read_text(encoding="utf-8-sig")
    m = re.search(r"<TargetFrameworks?>([^<]+)</TargetFrameworks?>", text)
    if not m:
        raise RuntimeError(f"{project.name}: no <TargetFrameworks> in its project file")
    return [t.strip() for t in m.group(1).split(";") if t.strip()]


_runtimes = None


def runtime_dir(tfm):
    """For a target newer than the scanner's own runtime (.NET 10), the newest installed Microsoft.NETCore.App of its
    major version, whose assemblies hold the APIs its #if branches use. Otherwise None: the scanner's runtime.

    Older targets (net8.0, netstandard2.0, net472) compile against .NET 10's assemblies too, which hold what their
    branches use (the libraries' polyfills stand in for the rest). Their own runtime would not do: the test output's
    packages are its net10.0 builds, which reference .NET 10 (measured: up to 93 binding errors with .NET 8's)."""
    global _runtimes
    m = re.fullmatch(r"net(\d+)\.\d+", tfm)
    if not m or int(m.group(1)) <= 10:
        return None
    if _runtimes is None:
        out = subprocess.run(["dotnet", "--list-runtimes"], capture_output=True, encoding="utf-8").stdout
        _runtimes = re.findall(r"^Microsoft\.NETCore\.App (\d+)\.(\d+)\.(\d+)(\S*) \[(.+)\]$", out, re.M)
    matches = [(int(a), int(b), int(c), Path(d) / f"{a}.{b}.{c}{pre}")
               for a, b, c, pre, d in _runtimes if int(a) == int(m.group(1)) and not pre]
    return str(max(matches)[3]) if matches else None


def scan(project, bin_dir, symbols):
    # SPANSCAN_ERRORS lists the most common compile errors, shown when a project has too many binding errors.
    env = dict(os.environ, SPANSCAN_TSV="1", SPANSCAN_ERRORS="1", SPANSCAN_SNK=str(ROOT / "Clast.snk"))
    env.pop("SPANSCAN_FIX", None)
    env.pop("SPANSCAN_REFDIR", None)
    if refs := runtime_dir(symbols):
        env["SPANSCAN_REFDIR"] = refs
    r = subprocess.run(["dotnet", str(SCANNER), str(project), str(bin_dir), symbols],
                       cwd=ROOT, env=env, capture_output=True, encoding="utf-8", errors="replace")
    if r.returncode != 0:
        raise RuntimeError(f"span-lifetime-scan failed on {project.name} ({symbols}):\n{r.stderr}")
    errors = None
    for line in r.stderr.splitlines():
        if " compile errors, " in line:
            errors = int(line.split(" compile errors, ")[1].split(" ")[0])
    if errors is None:
        raise RuntimeError(f"span-lifetime-scan printed no error count for {project.name} ({symbols}):\n{r.stderr}")
    detail = [line for line in r.stderr.splitlines() if line.startswith("  ")]
    sites = []
    for line in r.stdout.splitlines():
        if not line.strip():
            continue
        path, lineno, member, owner, consumption, text = line.split("\t", 5)
        if consumption in SKIPPED_CONSUMPTION:
            continue
        rel = Path(path).resolve().relative_to(ROOT).as_posix()
        # The source line comes last in an allowlist entry, so only it may hold the separator.
        member, owner = (f.replace(SEP, " ¦ ") for f in (member, owner))
        sites.append(((rel, member, owner, consumption, text), int(lineno)))
    return project, symbols, errors, detail, sites


def format_key(key):
    return SEP.join(key)


def parse_allowlist():
    """Entries (key -> count), and the file as groups: a group is a run of non-blank lines, its `#` lines the
    reason for the entries in it. Returns (entries, groups, problems)."""
    entries = collections.Counter()
    groups = []
    problems = []
    if not ALLOWLIST.exists():
        return entries, groups, problems
    current = None
    for n, raw in enumerate(ALLOWLIST.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.rstrip()
        if not line:
            current = None
            continue
        if current is None:
            current = {"comments": [], "entries": []}
            groups.append(current)
        if line.startswith("#"):
            current["comments"].append(line)
            continue
        parts = line.split(SEP, 4)
        if len(parts) != 5:
            problems.append((n, f"not `path{SEP}member{SEP}owner{SEP}consumption{SEP}source line`: {line}"))
            continue
        key = tuple(parts)
        reason = [c for c in current["comments"] if c.lstrip("# ").strip()]
        if not reason:
            problems.append((n, f"no reason: put a `# why this site is safe` line above it: {line}"))
        elif any(TODO in c for c in reason):
            problems.append((n, f"its reason is still {TODO}: say why the site is safe, or root the array: {line}"))
        entries[key] += 1
        current["entries"].append(key)
        current["had_entries"] = True
    return entries, groups, problems


def write_allowlist(groups):
    out = []
    for g in groups:
        # A reason whose entries were all removed goes with them; a group that never had entries is commentary.
        if not g["entries"] and g.get("had_entries"):
            continue
        out.extend(g["comments"])
        out.extend(format_key(k) for k in sorted(g["entries"]))
        out.append("")
    ALLOWLIST.write_text("\n".join(out), encoding="utf-8", newline="\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--update", action="store_true",
                    help="rewrite the allowlist: drop entries no longer reported, add new sites under a TODO reason")
    ap.add_argument("--reason", default=f"{TODO}: say why each site below is safe, or root the array instead",
                    help="with --update, the reason line for the sites it adds")
    args = ap.parse_args()

    if not SCANNER.exists():
        sys.exit(f"{SCANNER} is missing: dotnet build build/span-lifetime-scan -c Release")

    projects = sorted(p.parent for p in (ROOT / "src").glob("*/*.csproj"))
    jobs, skipped = [], []
    for p in projects:
        b = bin_for(p)
        if b is None:
            skipped.append(p.name)
            continue
        jobs.extend((p, b, s) for s in target_frameworks(p))

    found = collections.defaultdict(collections.Counter)
    lines = {}
    scanned = set()
    failed = False
    incomplete = False
    with concurrent.futures.ThreadPoolExecutor(max_workers=os.cpu_count() or 4) as pool:
        for project, symbols, errors, detail, sites in pool.map(lambda j: scan(*j), jobs):
            scanned.add(f"src/{project.name}/")
            print(f"{project.name} ({symbols}): {len(sites)} sites, {errors} binding errors")
            if errors > MAX_COMPILE_ERRORS:
                failed = incomplete = True
                msg = (f"span-lifetime-scan: {project.name} ({symbols}) has {errors} binding errors, more than "
                       f"{MAX_COMPILE_ERRORS}: its references are incomplete, so sites would be missed. The most "
                       f"common compile errors:\n" + "\n".join(detail))
                print(msg)
                github("error", msg)
            for key, lineno in sites:
                found[symbols][key] += 1
                lines.setdefault(key, lineno)
    if skipped:
        print(f"Not scanned (no net10.0 build holds them here): {', '.join(skipped)}")

    # A site must be listed as often as any symbol set reports it.
    required = collections.Counter()
    for counts in found.values():
        for key, n in counts.items():
            required[key] = max(required[key], n)

    allowed, groups, problems = parse_allowlist()
    in_scope = lambda key: any(key[0].startswith(s) for s in scanned)

    new = {k: n - allowed[k] for k, n in required.items() if n > allowed[k]}
    stale = {k: n - required[k] for k, n in allowed.items() if in_scope(k) and n > required[k]}

    if args.update:
        # Sites the incomplete scan missed would be removed as stale.
        if incomplete:
            print(f"Not updating {REL_ALLOWLIST}: a scan was incomplete (above).")
            return 1
        # Entries outside the projects scanned here are kept as they are.
        remaining = collections.Counter(required)
        for g in groups:
            kept = []
            for k in g["entries"]:
                if not in_scope(k):
                    kept.append(k)
                elif remaining[k] > 0:
                    kept.append(k)
                    remaining[k] -= 1
            g["entries"] = kept
        added = [k for k, n in remaining.items() for _ in range(n)]
        if added:
            groups.append({"comments": [f"# {args.reason}"], "entries": added})
        write_allowlist(groups)
        print(f"{REL_ALLOWLIST}: {len(added)} added, {sum(stale.values())} removed")
        return 0

    for n, problem in problems:
        failed = True
        print(f"{REL_ALLOWLIST}({n}): {problem}")
        github("error", problem, REL_ALLOWLIST, n)

    if stale:
        print(f"\n{sum(stale.values())} allowlist entries are no longer reported. Remove them, or run "
              f"`python build/span-lifetime-scan/check.py --update`:")
        for k in sorted(stale):
            print(f"  {format_key(k)}")
            github("warning", f"No longer reported by span-lifetime-scan; remove it from {REL_ALLOWLIST}: "
                              f"{format_key(k)}", REL_ALLOWLIST)

    if new:
        failed = True
        total = sum(new.values())
        print(f"\nspan-lifetime-scan: {total} site(s) read a span off an Apache Arrow array after nothing else in the "
              f"method uses the array. If the array's buffers are native, a GC can free them under the span "
              f"({DOC}). For each one, either:\n"
              f"  - root the array: GC.KeepAlive(owner) after the span's last read, at the entry point that receives "
              f"or builds the array; or\n"
              f"  - if a caller keeps it alive, add the line below to {REL_ALLOWLIST} under a `# reason` line "
              f"saying which.\n")
        for k in sorted(new):
            path, member, owner, consumption, text = k
            print(f"{path}({lines[k]}): {member}: {owner} | {consumption} | {text}")
            print(f"    {format_key(k)}")
            github("error", f"Span read off an Arrow array ({owner}, {consumption}) in {member} after the array's "
                            f"last use. Root it with GC.KeepAlive (see {DOC}) or add this line to {REL_ALLOWLIST} "
                            f"with a reason:\n{format_key(k)}", path, lines[k])

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("### Arrow span lifetime\n\n")
            f.write(f"Scanned {len(scanned)} src projects, once per target framework; "
                    f"{sum(required.values())} sites, {sum(new.values())} not on the allowlist, "
                    f"{sum(stale.values())} stale entries.\n")
            if skipped:
                f.write(f"\nNot built in this run, so not scanned: {', '.join(skipped)}.\n")
            if new:
                f.write(f"\nNew sites (see [{DOC}]({DOC})):\n\n```\n")
                f.write("".join(f"{format_key(k)}\n" for k in sorted(new)))
                f.write("```\n")

    if not failed:
        print(f"\nspan-lifetime-scan: every site is rooted or on {REL_ALLOWLIST}.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
