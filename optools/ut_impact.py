#!/usr/bin/env python3
# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

"""Select whole race packages for a verified 4.2-dev PR. Errors mean full UT."""

from collections import defaultdict
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def output(*args, timeout=90):
    return subprocess.check_output(args, text=True, timeout=timeout)


def merge_base():
    pr = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["pull_request"]
    base, head = pr["base"]["sha"], pr["head"]["sha"]
    if (pr["base"]["ref"] != "4.2-dev" or
            pr["base"]["repo"]["full_name"] != "matrixorigin/matrixone" or
            not re.fullmatch("[0-9a-f]{40}", base) or
            head != output("git", "rev-parse", "HEAD").strip()):
        raise ValueError("not the 4.2-dev PR head checkout")

    # The reusable workflow checks out the fork's head with depth three.
    # Fetch only pinned revisions, never a moving branch. Bound the extra
    # work on old branches and fall back if history is still incomplete.
    fetches = []
    if (os.environ.get("GITHUB_ACTIONS") == "true" and
            output("git", "rev-parse", "--is-shallow-repository").strip() == "true"):
        fetches = [("https://github.com/matrixorigin/matrixone.git", base), ("origin", head)]
    for fetch in [None, *fetches]:
        if fetch:
            output("git", "fetch", "-q", "--no-tags", "--no-recurse-submodules", "--depth=100", *fetch)
        result = subprocess.run(["git", "merge-base", "--all", base, head],
                                capture_output=True, text=True, timeout=30)
        if result.returncode == 0:
            common, = result.stdout.splitlines()
            return common
    raise ValueError("no verified common ancestor")


def changed_files(base):
    if output("git", "status", "--porcelain", "--untracked-files=all", "--",
              "*.go", "go.mod", "go.sum"):
        raise ValueError("uncommitted Go inputs")
    diff = output("git", "diff", "--no-ext-diff", "--no-renames", "--name-status",
                  "--ignore-submodules=none", "-z", base, "HEAD", "--").split("\0")
    if diff.pop() or not diff or len(diff) % 2:
        raise ValueError("empty or incomplete diff")
    changed = set()
    for status, path in zip(diff[::2], diff[1::2]):
        # Some 4.2-dev Go tests open distributed .test and .result files.
        # Non-Go files, removals and test fixtures need the full inventory.
        if (status not in ("A", "M") or not re.fullmatch(r"[\w./-]+\.go", path)
                or {"testdata", "fixtures"}.intersection(Path(path.lower()).parts)
                or (path.startswith("optools/") and not path.endswith("_test.go"))):
            raise ValueError(f"unmapped input {path!r}")
        changed.add(path)
    if output("git", "diff", "--no-ext-diff", "--no-renames", "--name-only",
              "-G^[[:space:]]*//(go:(build|embed)|[[:space:]]*[+]build)", base, "HEAD", "--", "*.go"):
        raise ValueError("changed build constraints or embedded inputs")
    return changed


def packages(tags, targets):
    # -test brings in transitive dependencies used only by tests. Use the
    # original nodes, whose TestImports and XTestImports identify those edges
    # separately from imports made by the production package.
    fields = ("ImportPath,ForTest,Dir,GoFiles,CgoFiles,Imports,TestGoFiles,XTestGoFiles,"
              "TestImports,XTestImports,EmbedFiles,TestEmbedFiles,XTestEmbedFiles")
    data = output("go", "list", "-mod=readonly", "-buildvcs=false", "-race", "-tags", tags,
                  "-deps", "-test", "-json=" + fields, "--", *sorted(targets))
    decoder = json.JSONDecoder()
    pos = 0
    while pos < len(data):
        node, pos = decoder.raw_decode(data, pos)
        if not node.get("ForTest"):
            yield node
        while pos < len(data) and data[pos].isspace():
            pos += 1


def source_readers(changed):
    """Tests that open Go sources directly, outside the import graph."""
    # The Iceberg adapter import check walks the repository, including tests.
    readers = {"pkg/iceberg/api/import_boundary_test.go"}
    if "pkg/util/sysview/data.go" in changed:
        readers.add("pkg/sql/parsers/dialect/mysql/keyword_policy_test.go")
    if "pkg/sql/plan/build_show.go" in changed:
        readers.add("pkg/frontend/data_branch_snapshot_test.go")
    if any(path.startswith(("pkg/frontend/", "pkg/sql/")) and not path.endswith("_test.go")
           for path in changed):
        readers.add("pkg/fileservice/sql_file_access_source_test.go")
    return readers


def affected(tags, targets, changed):
    reverse, test_users = defaultdict(set), defaultdict(set)
    seen, tests, selected, production = set(), set(), set(), set()
    remaining = set(changed)
    readers, reader_packages = source_readers(changed), set()
    for node in packages(tags, targets):
        pkg = node["ImportPath"]
        seen.add(pkg)
        for dep in node.get("Imports", ()):
            reverse[dep].add(pkg)
        if pkg in targets:
            if node.get("TestGoFiles") or node.get("XTestGoFiles"):
                tests.add(pkg)
            for field in ("TestImports", "XTestImports"):
                for dep in node.get(field, ()):
                    test_users[dep].add(pkg)

        directory = os.path.relpath(node["Dir"])
        for field in ("GoFiles", "CgoFiles", "TestGoFiles", "XTestGoFiles",
                      "EmbedFiles", "TestEmbedFiles", "XTestEmbedFiles"):
            for name in node.get(field, ()):
                path = os.path.normpath(os.path.join(directory, name))
                if field in ("TestGoFiles", "XTestGoFiles") and path in readers and pkg in targets:
                    readers.remove(path)
                    reader_packages.add(pkg)
                if path not in changed:
                    continue
                if "Embed" in field:
                    raise ValueError(f"embedded input {path!r}")
                remaining.discard(path)
                if field in ("TestGoFiles", "XTestGoFiles"):
                    if pkg not in targets:
                        raise ValueError(f"test outside inventory {path!r}")
                    selected.add(pkg)
                else:
                    production.add(pkg)

    if readers:
        raise ValueError(f"missing source-reading tests: {sorted(readers)}")
    if remaining or not targets.issubset(seen):
        raise ValueError("inactive input or incomplete race graph")
    # A production edit propagates through imports. A test-only edge ends
    # at its owner: other packages cannot import that owner's tests.
    pending = list(production)
    while pending:
        pkg = pending.pop()
        selected.update(test_users[pkg])
        pending.extend(reverse[pkg] - production)
        production.update(reverse[pkg])
    selected.update(production & targets)
    if not selected.intersection(tests):
        raise ValueError("no affected tests")
    # Repository-wide checks must not mask an otherwise empty selection.
    return selected | reader_packages


if __name__ == "__main__":
    try:
        inventory = sys.stdin.read().splitlines()
        base_sha = merge_base()
        scope = affected(sys.argv[1], set(inventory), changed_files(base_sha))
        print(f"Incremental race UT since {base_sha}: {len(scope)} of {len(inventory)} packages",
              file=sys.stderr)
        for package in inventory:
            if package in scope:
                print(package)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        sys.exit(f"Cannot determine UT impact: {error}")
