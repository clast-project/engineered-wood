#!/usr/bin/env python3
"""CI check for the Arrow span-lifetime hazard (doc/arrow-span-lifetime.md).

Runs span-lifetime-scan over every src/ project that has a built bin to scan against, once per target framework
in its <TargetFrameworks> (each its own #if branches: net11.0, net10.0, net8.0, netstandard2.0, net472). It fails
when the scan reports a site that allowlist.txt does not list, or a binding error that binding-errors.txt does not
list: code the scan cannot bind may hide sites. Sites indexed or measured where the span is taken (`indexed`,
`length`) are left out, as the scan's README explains.

    python build/span-lifetime-scan/check.py            # check
    python build/span-lifetime-scan/check.py --update   # add new entries under a TODO reason, drop stale ones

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
SCANNER = HERE / "bin" / "Release" / "net10.0" / "span-lifetime-scan.dll"
SKIPPED_CONSUMPTION = ("indexed", "length")
TODO = "TODO"
SEP = " | "
DOC = "doc/arrow-span-lifetime.md"
CHECK = "python build/span-lifetime-scan/check.py"


class Listing:
    """A file of known entries, one per line as fields joined by SEP, the last field free text. Entries are grouped:
    a group is a run of non-blank lines, and its `#` lines are the reason for the entries in it."""

    def __init__(self, name, fields, what):
        self.path = HERE / name
        self.rel = f"build/span-lifetime-scan/{name}"
        self.fields = fields
        self.what = what
        self.entries = collections.Counter()
        self.groups = []
        self.problems = []
        if self.path.exists():
            self._parse()

    def _parse(self):
        current = None
        for n, raw in enumerate(self.path.read_text(encoding="utf-8").splitlines(), 1):
            line = raw.rstrip()
            if not line:
                current = None
                continue
            if current is None:
                current = {"comments": [], "entries": [], "had_entries": False}
                self.groups.append(current)
            if line.startswith("#"):
                current["comments"].append(line)
                continue
            parts = line.split(SEP, len(self.fields) - 1)
            if len(parts) != len(self.fields):
                self.problems.append((n, f"not `{SEP.join(self.fields)}`: {line}"))
                continue
            key = tuple(parts)
            reason = [c for c in current["comments"] if c.lstrip("# ").strip()]
            if not reason:
                self.problems.append((n, f"no reason: put a `# why this {self.what} is safe` line above it: {line}"))
            elif any(TODO in c for c in reason):
                self.problems.append((n, f"its reason is still {TODO}: say why the {self.what} is safe: {line}"))
            self.entries[key] += 1
            current["entries"].append(key)
            current["had_entries"] = True

    def update(self, required, in_scope, reason, keep_stale=False):
        """Drops entries no longer reported (unless keep_stale) and appends new ones under `reason`. Entries outside
        the projects scanned here are kept as they are. Returns (added, removed)."""
        remaining = collections.Counter(required)
        removed = 0
        for g in self.groups:
            kept = []
            for k in g["entries"]:
                if not in_scope(k):
                    kept.append(k)
                elif remaining[k] > 0:
                    kept.append(k)
                    remaining[k] -= 1
                elif keep_stale:
                    kept.append(k)
                else:
                    removed += 1
            g["entries"] = kept
        added = [k for k, n in remaining.items() for _ in range(n)]
        if added:
            self.groups.append({"comments": [f"# {reason}"], "entries": added, "had_entries": True})
        if added or removed:
            out = []
            for g in self.groups:
                # A reason whose entries were all removed goes with them; a group that never had any is commentary.
                if not g["entries"] and g["had_entries"]:
                    continue
                out.extend(g["comments"])
                out.extend(SEP.join(k) for k in sorted(g["entries"]))
                out.append("")
            self.path.write_text("\n".join(out), encoding="utf-8", newline="\n")
        return len(added), removed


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
    major version, whose assemblies hold the APIs its #if branches use; an error if there is none, since its branches
    would not be compiled as that target builds them. Otherwise None: the scanner's runtime.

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
    if not matches:
        raise RuntimeError(f"Scanning {tfm} needs the Microsoft.NETCore.App {m.group(1)}.x runtime for its framework "
                           f"references, and none is installed (dotnet --list-runtimes).")
    return str(max(matches)[3])


def scan(project, bin_dir, refs, tfms):
    """Scans the project for each of `tfms`, in one run of the scanner: they share framework references (`refs`, or
    None for the scanner's own). Returns (project, [(tfm, same_as, sites, errors)]): same_as names an earlier target
    whose sources preprocess the same, which the scanner did not scan again."""
    env = dict(os.environ, SPANSCAN_TSV="1", SPANSCAN_SNK=str(ROOT / "Clast.snk"))
    env.pop("SPANSCAN_FIX", None)
    env.pop("SPANSCAN_REFDIR", None)
    if refs:
        env["SPANSCAN_REFDIR"] = refs
    r = subprocess.run(["dotnet", str(SCANNER), str(project), str(bin_dir), ";".join(tfms)],
                       cwd=ROOT, env=env, capture_output=True, encoding="utf-8", errors="replace")
    if r.returncode != 0:
        raise RuntimeError(f"span-lifetime-scan failed on {project.name} ({', '.join(tfms)}):\n{r.stderr}")
    results = []
    for line in r.stdout.splitlines():
        if not line.strip():
            continue
        if line.startswith("SET\t"):
            _, tfm, same_as = line.split("\t", 2)
            sites, errors = [], []
            results.append((tfm, same_as or None, sites, errors))
            continue
        if line.startswith("ERROR\t"):
            _, path, lineno, eid, message = line.split("\t", 4)
            # A file outside the repository (the scanner's own globals) is keyed under the project.
            p = Path(path).resolve() if path else None
            if p and p.is_relative_to(ROOT):
                rel = p.relative_to(ROOT).as_posix()
            else:
                rel = f"src/{project.name}/<{path or 'no location'}>"
            errors.append(((rel, eid, message), int(lineno)))
            continue
        path, lineno, member, owner, consumption, text = line.split("\t", 5)
        if consumption in SKIPPED_CONSUMPTION:
            continue
        rel = Path(path).resolve().relative_to(ROOT).as_posix()
        # The source line comes last in an allowlist entry, so only it may hold the separator.
        member, owner = (f.replace(SEP, " ¦ ") for f in (member, owner))
        sites.append(((rel, member, owner, consumption, text), int(lineno)))
    if [t for t, *_ in results] != list(tfms):
        raise RuntimeError(f"span-lifetime-scan reported {[t for t, *_ in results]} for {project.name}, not {tfms}")
    return project, results


def occurrences(found):
    """Each key's count: how many times it occurs in the source. Every target scans the same files, so a line is the
    same place in each, and counts as often as the most any one target reports on it. A site that every target
    compiles counts once; the same text in two exclusive #if branches, on two lines, counts twice. (Taking the most
    any target reports of a key would count that once, so a copy added to the other branch would pass.)"""
    per_line = collections.Counter()
    for counts in found.values():
        for key_line, n in counts.items():
            per_line[key_line] = max(per_line[key_line], n)
    required = collections.Counter()
    for (key, _), n in per_line.items():
        required[key] += n
    return required


def selected_src_projects(selection):
    """The src/ projects a solution or solution filter names: those CI selected for this change."""
    text = Path(selection).read_text(encoding="utf-8-sig")
    return sorted(set(re.findall(r"src[\\/]+(EngineeredWood[^\\/\"]*)[\\/]+[^\"]*\.csproj", text)))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--update", action="store_true",
                    help="rewrite the lists: drop entries no longer reported, add new ones under a TODO reason")
    ap.add_argument("--selection", metavar="SLNF",
                    help="the solution or filter CI selected: fail if a src project it names could not be scanned")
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
        # One run per set of framework references: .NET 10's for most targets, a newer runtime's for a newer one.
        by_refs = collections.defaultdict(list)
        for t in target_frameworks(p):
            by_refs[runtime_dir(t)].append(t)
        jobs.extend((p, b, refs, tfms) for refs, tfms in by_refs.items())

    found_sites = collections.defaultdict(collections.Counter)
    found_errors = collections.defaultdict(collections.Counter)
    lines = {}
    scanned = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=os.cpu_count() or 4) as pool:
        for project, results in pool.map(lambda j: scan(*j), jobs):
            scanned.add(f"src/{project.name}/")
            for tfm, same_as, sites, errors in results:
                if same_as:
                    # Same tokens as a target scanned in this run, so the same sites and errors.
                    print(f"{project.name} ({tfm}): the same source as {same_as}")
                    continue
                print(f"{project.name} ({tfm}): {len(sites)} sites, {len(errors)} binding errors")
                for key, lineno in sites:
                    found_sites[(project.name, tfm)][(key, lineno)] += 1
                    lines.setdefault(key, set()).add(lineno)
                for key, lineno in errors:
                    found_errors[(project.name, tfm)][(key, lineno)] += 1
                    lines.setdefault(key, set()).add(lineno)
    if skipped:
        print(f"Not scanned (no net10.0 build holds them here): {', '.join(skipped)}")
    unscanned = []
    if args.selection:
        # A selected project no built output holds would otherwise pass unscanned: one no test project references.
        unscanned = [n for n in selected_src_projects(args.selection) if n in skipped]
        for n in unscanned:
            msg = (f"span-lifetime-scan: src/{n} is selected for this change, but no net10.0 output built here holds "
                   f"it, so it was not scanned. Build one that does before the check (as ci.yml does for the test "
                   f"tool), or reference it from a test project.")
            print(msg)
            github("error", msg)

    in_scope = lambda key: any(key[0].startswith(s) for s in scanned)
    sites = Listing("allowlist.txt", ["path", "member", "owner", "consumption", "source line"], "site")
    known = Listing("binding-errors.txt", ["path", "id", "message"], "binding error")
    required_sites, required_errors = occurrences(found_sites), occurrences(found_errors)

    def compare(listing, required):
        new = {k: n - listing.entries[k] for k, n in required.items() if n > listing.entries[k]}
        stale = {k: n - required[k] for k, n in listing.entries.items() if in_scope(k) and n > required[k]}
        return new, stale

    new_sites, stale_sites = compare(sites, required_sites)
    new_errors, stale_errors = compare(known, required_errors)

    if args.update:
        added, removed = known.update(required_errors, in_scope,
                                      f"{TODO}: say why the scan cannot bind this, or fix its references")
        print(f"{known.rel}: {added} added, {removed} removed")
        # While a binding error is new, sites in code the scan could not bind would be dropped as stale: keep them.
        added, removed = sites.update(required_sites, in_scope,
                                      f"{TODO}: say why each site below is safe, or root the array instead",
                                      keep_stale=bool(new_errors))
        print(f"{sites.rel}: {added} added, {removed} removed"
              + (" (stale entries kept, since a binding error is new)" if new_errors else ""))
        return 0

    failed = bool(unscanned)
    for listing in (sites, known):
        for n, problem in listing.problems:
            failed = True
            print(f"{listing.rel}({n}): {problem}")
            github("error", problem, listing.rel, n)

    for listing, stale in ((sites, stale_sites), (known, stale_errors)):
        if stale:
            print(f"\n{sum(stale.values())} entries in {listing.rel} are no longer reported. Remove them, or run "
                  f"`{CHECK} --update`:")
            for k in sorted(stale):
                print(f"  {SEP.join(k)}")
                github("warning", f"No longer reported by span-lifetime-scan; remove it from {listing.rel}: "
                                  f"{SEP.join(k)}", listing.rel)

    if new_errors:
        failed = True
        print(f"\nspan-lifetime-scan: {sum(new_errors.values())} new binding error(s). The scan cannot bind this code, "
              f"so it may miss span sites in it. Fix the cause (usually a reference the output the project is "
              f"scanned against lacks), or, for code the scan cannot see (a source generator's output, a package "
              f"only another target references), add the line below to {known.rel} under a `# reason` line.\n")
        for k in sorted(new_errors):
            path, eid, message = k
            print(f"{path}({', '.join(map(str, sorted(lines[k])))}): {eid}: {message}")
            print(f"    {SEP.join(k)}")
            github("error", f"span-lifetime-scan cannot bind this ({eid}: {message}), so it may miss span sites "
                            f"here. Fix the reference, or add this line to {known.rel} with a reason:\n"
                            f"{SEP.join(k)}", path if not path.endswith(">") else None, min(lines[k]))

    if new_sites:
        failed = True
        print(f"\nspan-lifetime-scan: {sum(new_sites.values())} site(s) read a span off an Apache Arrow array after "
              f"nothing else in the method uses the array. If the array's buffers are native, a GC can free them "
              f"under the span ({DOC}). For each one, either:\n"
              f"  - root the array: GC.KeepAlive(owner) after the span's last read, at the entry point that receives "
              f"or builds the array; or\n"
              f"  - if a caller keeps it alive, add the line below to {sites.rel} under a `# reason` line "
              f"saying which.\n")
        for k in sorted(new_sites):
            path, member, owner, consumption, text = k
            print(f"{path}({', '.join(map(str, sorted(lines[k])))}): {member}: {owner} | {consumption} | {text}")
            print(f"    {SEP.join(k)}")
            github("error", f"Span read off an Arrow array ({owner}, {consumption}) in {member} after the array's "
                            f"last use. Root it with GC.KeepAlive (see {DOC}) or add this line to {sites.rel} "
                            f"with a reason:\n{SEP.join(k)}", path, max(lines[k]))

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("### Arrow span lifetime\n\n")
            f.write(f"Scanned {len(scanned)} src projects, once per target framework: "
                    f"{sum(required_sites.values())} sites, {sum(new_sites.values())} not on the allowlist; "
                    f"{sum(required_errors.values())} binding errors, {sum(new_errors.values())} new.\n")
            if skipped:
                f.write(f"\nNot built in this run, so not scanned: {', '.join(skipped)}.\n")
            for title, new in (("New binding errors", new_errors), ("New sites", new_sites)):
                if new:
                    f.write(f"\n{title} (see [{DOC}]({DOC})):\n\n```\n")
                    f.write("".join(f"{SEP.join(k)}\n" for k in sorted(new)))
                    f.write("```\n")

    if not failed:
        print(f"\nspan-lifetime-scan: every site is rooted or on {sites.rel}, and every binding error is on "
              f"{known.rel}.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
