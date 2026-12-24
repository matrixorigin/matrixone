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


class PackageGraph:
    def __init__(self, tags, targets, race):
        # Ask Go for direct edges only. Requesting .Deps materializes the
        # transitive dependency list separately for every test variant.
        args = ["go", "list", "-mod=readonly", "-buildvcs=false", "-tags", tags,
                "-test", "-deps", "-json=ImportPath,Match,ForTest,Dir,GoFiles,CgoFiles,"
                "TestGoFiles,XTestGoFiles,Imports,TestImports,XTestImports"]
        if race:
            args.append("-race")
        self.reverse = defaultdict(set)
        self.test_users = defaultdict(set)
        self.owners = {}
        self.tests = set()
        self.targets = set()
        # Required discovery shares the job deadline. Only the optional
        # plain graph has a short timeout before falling back to full UT.
        data = output(*args, *targets, timeout=None if race else 90)
        root = os.getcwd() + os.sep
        for node in read_packages(data):
            # The original package carries both sets of test imports.
            # Recompiled variants may rename even embed to "embed [p.test]".
            if node.get("ForTest"):
                continue
            pkg = node["ImportPath"]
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


def affected(base, tags, targets, race):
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
    selected = race.affected(changed)
    if any(not p.endswith("_test.go") for p in changed):
        selected.update(PackageGraph(tags, targets, False).affected(changed))
    if not selected.intersection(race.tests):
        raise ValueError("no affected test package")
    return selected


def main(tags, embed, base, *targets):
    # Broken cluster discovery is fatal. A bad PR diff or an unavailable
    # optional plain graph only disables pruning.
    race = PackageGraph(tags, targets, True)
    for pkg in sorted(race.consumers({embed}) & (race.tests | {embed})):
        print("cluster", pkg, sep="\t")
    if base:
        try:
            selected = affected(base, tags, targets, race)
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
            print(f"UT impact unavailable: {error}. Keeping full UT plan.", file=sys.stderr)
            return
        for pkg in sorted(selected):
            print("affected", pkg, sep="\t")


if __name__ == "__main__":
    try:
        main(*sys.argv[1:])
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
        sys.exit(f"UT package discovery failed: {error}")
