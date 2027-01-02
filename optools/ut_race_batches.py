#!/usr/bin/env python3
# Copyright 2026 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Bounded race jobs for the Linux UT runner. Run from the module root."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import re
import resource
import shutil
import subprocess
import sys
import time
from typing import NamedTuple

ENGINE = "pkg/vm/engine/test"
# Only packages with independent roots or a cleanup-only TestMain (embed).
BATCHES = {ENGINE: 4, "pkg/embed": 6, "pkg/tests/issues": 6,
           "pkg/tests/issues/isolated": 4, "pkg/tests/dml": 2}
# Keep self-contained clusters away from the shared three-CN fixture.
# The last pair closes each cluster before the next test starts.
PRIVATE_BATCHES = (
    ("TestDataBranchDatabaseMutableTail",),
    ("TestCloneKeepsCallerSISnapshotAcrossCNs",),
    ("TestShowMetaWire", "TestClusterCanStartNewCNServices"),
)


def log(message):
    print(f"[race] {message}", file=sys.stderr, flush=True)


def read_costs(path):
    costs = {}
    try:
        for line in path.read_text().splitlines():
            if not line or line.startswith("#"):
                continue
            package, name, value = line.split()
            costs[package, name] = max(1, int(value))
    except (OSError, ValueError) as exc:
        log(f"Using equal weights without a usable test profile: {exc}")
        return {}
    return costs


def partition(package, names, costs):
    """Longest first, retaining discovery order within each process."""
    batches = PRIVATE_BATCHES if package == "pkg/embed" else ()
    private = {name for batch in batches for name in batch}
    weights = {name: costs.get((package, name), 1 if package == ENGINE else 4)
               for name in names}
    bins = [[] for _ in range(BATCHES[package])]
    totals = [0] * len(bins)
    for name in sorted(names, key=weights.get, reverse=True):
        if name in private:
            continue
        index = min(range(len(bins)), key=totals.__getitem__)
        bins[index].append(name)
        totals[index] += weights[name]
    order = {name: i for i, name in enumerate(names)}
    groups = [(weight, sorted(group, key=order.get)) for weight, group in zip(totals, bins) if group]
    for batch in batches:
        group = [name for name in names if name in batch]
        if group:
            groups.append((sum(weights[name] for name in group), group))
    return groups


class Job(NamedTuple):
    label: str
    command: list
    directory: Path
    roots: tuple = ()
    cost: int = 0


def batch_jobs(package, module, binary, timeout, costs):
    directory = Path(package)
    full = module + "/" + package
    if package != "pkg/embed" and any(
            b"TestMain" in src.read_bytes() for src in directory.glob("*_test.go")):
        # A future TestMain could own cross-test state or assertions.
        raise ValueError(f"unaudited TestMain in {package}")
    listing = subprocess.check_output(
        [binary, "-test.short", "-test.list=^(Test|Example|Fuzz)"],
        cwd=directory, text=True, timeout=60)
    names = [n for n in listing.splitlines() if n.startswith(("Test", "Example", "Fuzz"))]
    if (not names or len(set(names)) != len(names)
            or any(not re.fullmatch(r"\w+", name) for name in names)):
        raise ValueError(f"unrecognized test inventory for {package}")
    groups = partition(package, names, costs)
    if Counter(n for _, group in groups for n in group) != Counter(names):
        raise ValueError(f"incomplete partition for {package}")
    log(f"{package}: {len(names)} roots in {len(groups)} race processes")
    jobs = []
    for index, (cost, group) in enumerate(groups, 1):
        cmd = ["go", "tool", "test2json", "-t", "-p", full, binary, "-test.short",
               "-test.v=test2json", "-test.paniconexit0", "-test.count=1",
               "-test.timeout=" + timeout, "-test.run=^(" + "|".join(group) + ")$"]
        jobs.append(Job(f"{package} {index}/{len(groups)}", cmd, directory, tuple(group), cost))
    return jobs


def run_jobs(jobs, parallel, report, work):
    if not jobs:
        return True

    def run(item):
        i, job = item
        path = work / f"job-{i}.json"
        start = time.monotonic()
        log(f"start {job.label}")
        if i == 0 and not job.roots:
            # map yields this job first. Stream the large go test report
            # directly while its peers use separate files.
            path = None
            status = subprocess.run(job.command, cwd=job.directory, stdout=report).returncode
        else:
            with path.open("wb") as output:
                status = subprocess.run(job.command, cwd=job.directory, stdout=output).returncode
        log(f"finish {job.label} in {time.monotonic() - start:.1f}s, status={status}")
        return job, path, status

    # Reports from two simultaneous generations of a package must never
    # interleave. Drain jobs in submission order, including after a failure.
    ok = True
    with ThreadPoolExecutor(max_workers=parallel) as pool:
        for job, path, status in pool.map(run, enumerate(jobs)):
            if status:
                ok = False
            if path is None:
                continue
            with path.open("rb") as output:
                if not status and job.roots:
                    starts = Counter()
                    for line in output:
                        if b'"Action":"run"' in line:
                            name = json.loads(line)["Test"]
                            if "/" not in name:
                                starts[name] += 1
                    if starts != Counter(job.roots):
                        log(f"root execution mismatch for {job.label}")
                        ok = False
                    output.seek(0)
                shutil.copyfileobj(output, report, 1024 * 1024)
                report.flush()
            path.unlink()
    return ok


def schedule(module, tags, timeout, parallel, packages, report, work, gcflags):
    costs = read_costs(Path(__file__).with_name("testdata") / "ut_race_costs.tsv")
    go = ["go", "test", "-mod=readonly", "-race", "-short", "-tags", tags]
    if gcflags:
        go.append(gcflags)

    def whole(group, workers=1):
        return Job(f"{len(group)} whole packages", go + [
            "-count=1", "-v", "-json", "-p", str(workers), "-timeout", timeout, *group], Path("."))

    # The shell has already built the selected binaries. Keep engine
    # tests separate from cluster startup, including on discovery failure.
    engine, jobs, others = [], [], []
    for pkg in packages:
        relative = pkg[len(module) + 1:]
        if relative not in BATCHES:
            others.append(pkg)
            continue
        queue = engine if relative == ENGINE else jobs
        binary = work / (Path(pkg).name + ".test")
        try:
            queue.extend(batch_jobs(relative, module, binary, timeout, costs))
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            log(f"Running the whole {pkg} after discovery failure: {exc}")
            queue.append(whole([pkg]))

    engine.sort(key=lambda job: -job.cost)
    jobs.sort(key=lambda job: -job.cost)
    ok = run_jobs(engine, parallel, report, work)
    # Keep Go's normal build and reporting path for all other packages,
    # including those without tests. One slot drains this queue throughout.
    if others:
        jobs.insert(0, whole(others, 1 if jobs else parallel))
    return run_jobs(jobs, parallel, report, work) and ok


if __name__ == "__main__":
    mod, build_tags, minutes, slots, output, flags, directory, *scope = sys.argv[1:]
    with open(output, "ab") as stream:
        success = schedule(mod, build_tags, minutes + "m", int(slots), scope,
                           stream, Path(directory).resolve(), flags)
    # On Linux ru_*block is counted in 512-byte blocks. Include report I/O.
    usage = [resource.getrusage(who) for who in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN)]
    log(f"test block I/O (excludes prebuild): read={sum(r.ru_inblock for r in usage) / 2048:.1f} MiB "
        f"written={sum(r.ru_oublock for r in usage) / 2048:.1f} MiB")
    sys.exit(0 if success else 1)
