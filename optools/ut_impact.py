#!/usr/bin/env python3
# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Resolve embedded test owners and PR impact from the same Go package graph."""

from collections import defaultdict
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def output(*args, timeout=90):
    return subprocess.check_output(args, text=True, timeout=timeout)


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


def read_packages(data):
    # go list emits a stream of JSON objects, not an array.
    decoder = json.JSONDecoder()
    pos = 0
    while pos < len(data):
        pkg, pos = decoder.raw_decode(data, pos)
        yield pkg
        while pos < len(data) and data[pos].isspace():
            pos += 1


def list_packages(tags, targets, race):
    # Go already reports both sets of test imports on each original package.
    # -test also builds a synthetic main and recompiled variants for every
    # test binary. Only the imports absent from the production graph need a
    # second lookup. Those dependencies are never additional test targets.
    args = ["go", "list", "-mod=readonly", "-buildvcs=false", "-tags", tags, "-deps"]
    if race:
        args.append("-race")
    fields = "-json=ImportPath,Standard,Dir,GoFiles,CgoFiles,Imports"
    timeout = None if race else 90
    data = output(*args, fields + ",Match,TestGoFiles,XTestGoFiles,TestImports,XTestImports",
                  "--", *targets, timeout=timeout)
    known, imports = set(), set()
    for node in read_packages(data):
        known.add(node["ImportPath"])
        if node.get("Match"):
            imports.update(node.get("TestImports", ()))
            imports.update(node.get("XTestImports", ()))
        yield node
    missing = imports - known
    if missing:
        for node in read_packages(output(*args, fields, "--", *sorted(missing), timeout=timeout)):
            pkg = node["ImportPath"]
            if pkg not in known:
                known.add(pkg)
                yield node
        if not imports.issubset(known):
            raise ValueError(f"unresolved test imports: {sorted(imports - known)}")


class PackageGraph:
    def __init__(self, tags, targets, race):
        self.reverse = defaultdict(set)
        self.test_users = defaultdict(set)
        self.owners = {}
        self.native = set()
        self.tests = set()
        self.targets = set()
        root = os.getcwd() + os.sep
        for node in list_packages(tags, targets, race):
            pkg = node["ImportPath"]
            # Standard packages such as net use system libraries. External
            # Cgo and runtime library loaders need the native environment.
            if (node.get("CgoFiles") and not node.get("Standard")) or pkg == "github.com/ebitengine/purego":
                self.native.add(pkg)
            for dep in node.get("Imports", ()):
                self.reverse[dep].add(pkg)
            # A local dependency can affect tests even when the runner
            # excludes the dependency itself from the executable scope.
            directory = node.get("Dir", "")
            if directory.startswith(root):
                rel = directory[len(root):]
                for field in ("GoFiles", "CgoFiles", "TestGoFiles", "XTestGoFiles"):
                    for name in node.get(field, ()):
                        self.owners[os.path.join(rel, name)] = pkg
            if not node.get("Match"):
                continue
            self.targets.add(pkg)
            for field in ("TestImports", "XTestImports"):
                for dep in node.get(field, ()):
                    self.test_users[dep].add(pkg)
            if node.get("TestGoFiles") or node.get("XTestGoFiles"):
                self.tests.add(pkg)
        if not self.targets:
            raise ValueError("empty package graph")

    def consumers(self, production):
        # A test import selects its owner, never that owner's consumers.
        seen = set(production)
        pending = list(seen)
        tests = set()
        while pending:
            pkg = pending.pop()
            tests.update(self.test_users[pkg])
            pending.extend(self.reverse[pkg] - seen)
            seen.update(self.reverse[pkg])
        return (seen | tests) & self.targets

    def affected(self, changed):
        missing = changed - self.owners.keys()
        if missing:
            raise ValueError(f"inactive or missing input {min(missing)!r}")
        production = {self.owners[p] for p in changed if not p.endswith("_test.go")}
        direct = {self.owners[p] for p in changed}
        return (direct & self.targets) | self.consumers(production)


def verified_changes(base):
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
    return changed


def discover(tags, targets, embed, changed):
    test_only = all(p.endswith("_test.go") for p in changed)
    if test_only:
        # Test files cannot be imported by another package. Ask Go only
        # about their owners unless the pool needs its full root inventory.
        dirs = sorted({"./" + os.path.dirname(p) for p in changed})
        race = PackageGraph(tags, dirs, True)
        selected = race.affected(changed)
        if not selected.issubset(targets):
            raise ValueError("test outside the UT inventory")
        if race.consumers({embed}):
            race = PackageGraph(tags, targets, True)
        native = race.consumers(race.native)
    else:
        race = PackageGraph(tags, targets, True)
        plain = PackageGraph(tags, targets, False)
        selected = race.affected(changed) | plain.affected(changed)
        native = race.consumers(race.native) | plain.consumers(plain.native)
    if not selected or not selected.issubset(race.targets) or not selected.intersection(race.tests):
        raise ValueError("no valid affected test scope")
    return race, selected, bool(selected & native), test_only


def main(tags, embed, base, *targets):
    # A bad diff or optional graph disables pruning. Full discovery errors
    # must still fail the run, including during fallback.
    race = None
    if base:
        try:
            race, selected, needs_native, test_only = discover(
                tags, targets, embed, verified_changes(base))
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
            print(f"UT impact unavailable: {error}. Keeping full UT plan.", file=sys.stderr)
    if race is None:
        race = PackageGraph(tags, targets, True)
    else:
        if not needs_native:
            print("skip", "native", sep="\t")
        if test_only:
            print("skip", "rotation", sep="\t")
        for pkg in sorted(selected):
            print("affected", pkg, sep="\t")
    for pkg in sorted(race.consumers({embed}) & (race.tests | {embed})):
        print("cluster", pkg, sep="\t")


if __name__ == "__main__":
    try:
        main(*sys.argv[1:])
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
        sys.exit(f"UT package discovery failed: {error}")
