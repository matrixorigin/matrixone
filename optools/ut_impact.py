#!/usr/bin/env python3
# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""List packages affected by a PR. Any uncertainty keeps the original UT plan."""

from collections import defaultdict
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def output(*args):
    return subprocess.check_output(args, text=True, timeout=90)


def changed_files(base):
    diff = output("git", "diff", "--no-ext-diff", "--no-renames", "--name-status",
                  "--ignore-submodules=none", "-z", base, "HEAD", "--").split("\0")
    if diff.pop() or len(diff) % 2:
        raise ValueError("incomplete changed-file list")
    changed = set()
    for status, path in zip(diff[::2], diff[1::2]):
        if {"testdata", "fixtures"}.intersection(Path(path.lower()).parts):
            raise ValueError(f"fixture {path!r}")
        # Only ignore the non-UT paths already routed to docs/BVT by preflight.
        if (path.startswith("docs/") and path.endswith((".md", ".rst")) or
                re.fullmatch(r"test/distributed/cases/.*\.(sql|test|result)", path)):
            continue
        if (status not in ("A", "M") or not re.fullmatch(r"[\w./-]+\.go", path)
                or (path.startswith("optools/") and not path.endswith("_test.go"))):
            raise ValueError(f"unmapped input {path!r}")
        changed.add(path)
    if not changed:
        raise ValueError("empty diff")
    # Build constraints can remove inputs from the head graph. The same
    # applies to changes to the list of files read by go:embed.
    if output("git", "diff", "--no-ext-diff", "--no-renames", "--name-only",
              "-G^[[:space:]]*//(go:(build|embed)|[[:space:]]*[+]build)", base, "HEAD", "--", "*.go"):
        raise ValueError("changed build constraints or embedded inputs")
    return changed


# Keep production and test edges separate. A test import can select its
# owner, but cannot affect packages importing the owner's production code.
def affected(changed, tags, race):
    test_only = all(p.endswith("_test.go") for p in changed)
    args = ["go", "list", "-mod=readonly", "-buildvcs=false", "-tags", tags]
    if race:
        args.append("-race")
    targets = sorted({"./" + os.path.dirname(p) for p in changed}) if test_only else ["./..."]
    fmt = ('{{.ImportPath}}\t{{.Dir}}\t{{join .GoFiles " "}} {{join .CgoFiles " "}} '
           '{{join .TestGoFiles " "}} {{join .XTestGoFiles " "}}\t'
           '{{join .Imports " "}}\t{{join .TestImports " "}} {{join .XTestImports " "}}\t'
           '{{len .TestGoFiles}} {{len .XTestGoFiles}}')
    owners = {}
    reverse = defaultdict(set)
    test_users = defaultdict(set)
    tests = set()
    for row in output(*args, "-f", fmt, *targets).splitlines():
        pkg, directory, files, imports, test_imports, counts = row.split("\t")
        if counts != "0 0":
            tests.add(pkg)
        rel = os.path.relpath(directory)
        for name in files.split():
            path = os.path.normpath(os.path.join(rel, name))
            if path in changed:
                owners[path] = pkg
        for dep in imports.split():
            reverse[dep].add(pkg)
        for dep in test_imports.split():
            test_users[dep].add(pkg)
    if changed - owners.keys():
        raise ValueError(f"inactive or missing input {min(changed - owners.keys())!r}")
    production = {pkg for path, pkg in owners.items() if not path.endswith("_test.go")}
    pending = list(production)
    selected = set(owners.values())
    while pending:
        pkg = pending.pop()
        selected.update(test_users[pkg])
        pending.extend(reverse[pkg] - production)
        production.update(reverse[pkg])
    return selected | production, tests


def main(base, tags):
    event = os.environ.get("GITHUB_EVENT_PATH")
    if event:
        pr = json.loads(Path(event).read_text())["pull_request"]
        if pr["base"]["ref"] != "main" or pr["head"]["sha"] != output("git", "rev-parse", "HEAD").strip():
            raise ValueError("not a main PR head checkout")
    changed = changed_files(base)
    # Use the committed diff only. Local edits or generated sources in a CI
    # checkout must not silently change the dependency graph.
    if output("git", "status", "--porcelain", "--untracked-files=all", "--",
              "*.go", "go.mod", "go.sum"):
        raise ValueError("uncommitted Go inputs")
    selected, tests = affected(changed, tags, True)
    if any(not p.endswith("_test.go") for p in changed):
        plain, _ = affected(changed, tags, False)
        selected.update(plain)
    selected.intersection_update(sys.stdin.read().split())
    if not selected.intersection(tests):
        raise ValueError("no affected test package")
    print("\n".join(sorted(selected)))


if __name__ == "__main__":
    try:
        main(*sys.argv[1:])
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        sys.exit(f"UT impact unavailable: {error}")
