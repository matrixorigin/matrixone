#!/usr/bin/env python3
"""Measure seeded versus cold light-wave cache behavior on one runner."""
import collections
import json
import os
import pathlib
import re
import shutil
import signal
import subprocess
import threading
import time

ROOT = pathlib.Path.cwd()
OUT = ROOT / "scratch/race60-light-canary"
OUT.mkdir(parents=True, exist_ok=True)
CGROUP = pathlib.Path("/sys/fs/cgroup")
ANON_LIMIT = 11 * 1024**3


def stats():
    result = {}
    for name in ("memory.current", "memory.stat", "memory.events", "cpu.stat", "io.stat"):
        try:
            data = (CGROUP / name).read_text().strip()
        except OSError:
            continue
        if name == "memory.current":
            result[name] = int(data)
        elif name == "io.stat":
            totals = collections.Counter()
            for line in data.splitlines():
                for field in line.split()[1:]:
                    key, value = field.split("=", 1)
                    if key in ("rbytes", "wbytes"):
                        totals[key] += int(value)
            result.update({f"{name}.{key}": value for key, value in totals.items()})
        else:
            for line in data.splitlines():
                key, value = line.split()
                if key in ("anon", "file", "oom", "oom_kill", "usage_usec", "throttled_usec"):
                    result[f"{name}.{key}"] = int(value)
    return result


def normalize_name(package, name):
    if package.endswith('/pkg/frontend') and re.match(r'TestClone(Catalog|Sequence|Routine)SnapshotReadBoundary/', name):
        return re.sub(r'/\d{15,}-([07])$', r'/<time>-\1', name)
    if package.endswith('/pkg/vm/engine/disttae') and name.startswith('TestSessionTemporarySchemaCatalogVisibility/'):
        return re.sub(r'__mo_tmp_[0-9a-f]{32}_', '__mo_tmp_<id>_', name)
    if package.endswith('/pkg/vm/engine/tae/db/gc/v3') and name.startswith('TestParseUnpublishedObjectID/'):
        return re.sub(r'/[0-9a-f-]{36}_', '/<id>_', name)
    return name


def outcomes(path):
    cases, slow = collections.Counter(), []
    with path.open() as report:
        for line in report:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            package, test, action = event.get("Package"), event.get("Test"), event.get("Action")
            if package and test and action in ("pass", "fail", "skip"):
                test = normalize_name(package, test)
                cases[(package, test, action)] += 1
                if "/" not in test:
                    slow.append((event.get("Elapsed", 0), package, test))
    return cases, sorted(slow, reverse=True)[:50]


def run(mode):
    parallel = 8
    if shutil.disk_usage(OUT).free < 30 * 1024**3:
        raise RuntimeError(f"{mode}: insufficient free space")
    cache = pathlib.Path(os.environ["GOCACHE"]) if mode == "seeded" else OUT / "cold-build-cache"
    if mode == "cold":
        cache.mkdir()
    else:
        marker = json.loads((cache / ".matrixone-seed.json").read_text())
        if marker.get("state") not in ("seeded", "seeded-partial"):
            raise RuntimeError("cache seed did not publish a usable marker")
        (OUT / "seed-marker.json").write_text(json.dumps(marker, indent=2))
    work = OUT / f"{mode}-work"
    env = os.environ.copy()
    env.update({"UT_CONFIGURED": "1", "UT_SHARD": "light", "UT_PARALLEL": str(parallel),
                "UT_LIGHT_PARALLEL": str(parallel), "UT_LINK_PARALLEL": "3",
                "UT_TIMEOUT": "40", "UT_HEARTBEAT_INTERVAL": "30",
                "UT_WORKDIR": str(work), "GOCACHE": str(cache)})
    before = stats()
    if any(key not in before for key in ("memory.stat.anon", "memory.events.oom", "memory.events.oom_kill")):
        raise RuntimeError(f"{mode}: cgroup memory safety counters unavailable")
    peak = {"memory.current": 0, "memory.stat.anon": 0}
    exceeded = threading.Event()
    finished = threading.Event()
    process = subprocess.Popen(["make", "ut"], cwd=ROOT, env=env, start_new_session=True)

    def sample():
        while not finished.is_set():
            try:
                current = stats()
                for key in peak:
                    peak[key] = max(peak[key], current.get(key, 0))
                unsafe = "memory.stat.anon" not in current or current["memory.stat.anon"] > ANON_LIMIT
            except Exception as exc:
                print(f"MEMORY GUARD: cannot read cgroup counters: {exc}", flush=True)
                unsafe = True
            if unsafe:
                exceeded.set()
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                return
            finished.wait(1)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    started = time.monotonic()
    print("START", mode, "light wave", flush=True)
    while process.poll() is None:
        if exceeded.wait(1):
            try:
                process.wait(timeout=90)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
            break
    elapsed = time.monotonic() - started
    finished.set()
    sampler.join()
    after = stats()
    summary = {"mode": mode, "seconds": round(elapsed, 2), "returncode": process.returncode,
               "memory_guard": exceeded.is_set(), "before": before, "after": after, "peak": peak}
    (OUT / f"{mode}-summary.json").write_text(json.dumps(summary, indent=2))
    print("SUMMARY", json.dumps(summary, sort_keys=True), flush=True)
    checkpoint = ROOT / "ut-report/ut-checkpoint.log"
    if checkpoint.exists():
        shutil.copyfile(checkpoint, OUT / f"{mode}-checkpoint.log")
    oom_changed = any(after.get(key) != before[key] for key in ("memory.events.oom", "memory.events.oom_kill"))
    if process.returncode or exceeded.is_set() or oom_changed:
        raise RuntimeError(f"{mode} failed or exceeded the memory safety boundary")
    reports = list(work.glob("scratch/**/*-UT-Report.out"))
    if len(reports) != 1:
        raise RuntimeError(f"{mode}: expected one UT report, got {len(reports)}")
    cases, slow = outcomes(reports[0])
    if not cases or any(action == "fail" or count != 1 for (_, _, action), count in cases.items()):
        raise RuntimeError(f"{mode}: empty, failed or duplicated test results")
    (OUT / f"{mode}-slow.json").write_text(json.dumps(slow, indent=2))
    # The process and runner script have exited, so this cache has no owner.
    shutil.rmtree(cache)
    return cases


def main():
    memory_limit = (CGROUP / "memory.max").read_text().strip()
    if not memory_limit.isdigit() or ANON_LIMIT >= int(memory_limit):
        raise RuntimeError("memory guard requires a bounded cgroup larger than the guard")
    candidate = run("seeded")
    baseline = run("cold")
    missing, extra = baseline - candidate, candidate - baseline
    parity = {"cold_cases": sum(baseline.values()), "seeded_cases": sum(candidate.values()),
              "missing": [list(k) + [v] for k, v in missing.items()],
              "extra": [list(k) + [v] for k, v in extra.items()]}
    (OUT / "parity.json").write_text(json.dumps(parity, indent=2))
    print("PARITY", json.dumps({k: len(v) if isinstance(v, list) else v for k, v in parity.items()}), flush=True)
    if missing or extra:
        raise RuntimeError("cache seed changed test results")


if __name__ == "__main__":
    main()
