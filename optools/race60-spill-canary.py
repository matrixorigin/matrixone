#!/usr/bin/env python3
"""Measure the aggregate spill test on one Linux runner, preserving its cases."""
import collections
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import threading
import time

ROOT = Path.cwd()
OUT = ROOT / "scratch/race60-spill-canary"
OUT.mkdir(parents=True, exist_ok=True)
SOURCE = ROOT / "pkg/sql/colexec/group/derived_avg_test.go"
CGROUP = Path("/sys/fs/cgroup")
ENV = os.environ.copy()
ENV.update({
    "GOMAXPROCS": "8",
    "GOWORK": "off",
    "GOFLAGS": "",
    "CGO_CFLAGS": f"-I{ROOT}/cgo -I{ROOT}/thirdparties/install/include",
    "CGO_LDFLAGS": f"-Wl,-rpath,{ROOT}/thirdparties/install/lib:{ROOT}/cgo -L{ROOT}/thirdparties/install/lib -L{ROOT}/cgo -lmo -lusearch_c -lm",
    "LD_LIBRARY_PATH": f"{ROOT}/thirdparties/install/lib:{ROOT}/cgo:" + ENV.get("LD_LIBRARY_PATH", ""),
})


def cgroup_stats():
    values = {}
    for filename in ("memory.current", "memory.stat", "memory.events", "cpu.stat", "io.stat"):
        try:
            data = (CGROUP / filename).read_text().strip()
        except OSError:
            continue
        if filename == "memory.current":
            values[filename] = int(data)
        elif filename == "io.stat":
            counts = collections.Counter()
            for line in data.splitlines():
                for field in line.split()[1:]:
                    key, value = field.split("=", 1)
                    if key in ("rbytes", "wbytes"):
                        counts[key] += int(value)
            values.update({f"{filename}.{key}": value for key, value in counts.items()})
        else:
            for line in data.splitlines():
                key, value = line.split()
                if key in ("anon", "file", "oom", "oom_kill", "usage_usec", "throttled_usec"):
                    values[f"{filename}.{key}"] = int(value)
    return values


def compile_pair():
    code = SOURCE.read_text()
    selection = '''\t\t\t\t\tspillGroups := int64(spillNumBuckets)
\t\t\t\t\tif grouped == "spill" && rows == largeInputRows {
\t\t\t\t\t\tspillGroups /= 2
\t\t\t\t\t}'''
    assertion = '''\t\t\t\t\t\t\trequire.GreaterOrEqual(t, stats.ExtraStats["GroupSpillMaxLevel"], minLevel)'''
    if code.count(selection) != 1 or code.count(assertion) != 1:
        raise RuntimeError("unexpected fixture shape; refusing to benchmark")
    evidence = assertion + '''
\t\t\t\t\t\t\tt.Logf("race60-spill level=%d reloads=%d buckets=%d", stats.ExtraStats["GroupSpillMaxLevel"], stats.ExtraStats["GroupSpillReloadBuckets"], stats.ExtraStats["GroupSpillBucketsCreated"])'''
    candidate = code.replace(assertion, evidence)
    baseline = candidate.replace(selection, '\t\t\t\t\tspillGroups := int64(8)')
    for name, text in (("baseline", baseline), ("candidate", candidate)):
        overlay_source = OUT / f"{name}.go"
        overlay_source.write_text(text)
        overlay = OUT / f"{name}.json"
        overlay.write_text(json.dumps({"Replace": {str(SOURCE): str(overlay_source)}}))
        subprocess.run(["go", "test", "-mod=readonly", "-vet=off", "-race",
                        "-gcflags=all=-dwarf=false", "-tags=matrixone_test", "-short",
                        "-ldflags=-w", "-p=2", f"-overlay={overlay}", "-c", "-o", str(OUT / f"{name}.test"),
                        "./pkg/sql/colexec/group"], cwd=ROOT, env=ENV, check=True)


def run(index, mode):
    before = cgroup_stats()
    required = ("memory.stat.anon", "memory.events.oom", "memory.events.oom_kill")
    if any(key not in before for key in required):
        raise RuntimeError("cgroup memory counters unavailable")
    peak = {"memory.current": 0, "memory.stat.anon": 0}
    stop = threading.Event()
    sample_errors = []

    def sample():
        while not stop.is_set():
            try:
                current = cgroup_stats()
            except Exception as exc:
                sample_errors.append(str(exc))
                return
            for key in peak:
                peak[key] = max(peak[key], current.get(key, 0))
            stop.wait(0.5)

    thread = threading.Thread(target=sample, daemon=True)
    log_path = OUT / f"{index}-{mode}.log"
    thread.start()
    started = time.monotonic()
    try:
        with log_path.open("wb") as log:
            result = subprocess.run([str(OUT / f"{mode}.test"),
                                     "-test.run=^TestGroupDerivesAvgFromSumAndCount$",
                                     "-test.short", "-test.v", "-test.paniconexit0=true",
                                     "-test.count=1", "-test.timeout=10m"],
                                    cwd=SOURCE.parent, env=ENV, stdout=log, stderr=subprocess.STDOUT, timeout=630)
    finally:
        elapsed = time.monotonic() - started
        stop.set()
        thread.join()
    after = cgroup_stats()
    text = log_path.read_text(errors="replace")
    cases = collections.Counter(re.findall(r"^\s*--- (PASS|FAIL|SKIP): (TestGroupDerivesAvgFromSumAndCount\S*) \(", text, re.MULTILINE))
    evidence = [tuple(map(int, item)) for item in re.findall(r"race60-spill level=(\d+) reloads=(\d+) buckets=(\d+)", text)]
    summary = {"mode": mode, "seconds": round(elapsed, 3), "status": result.returncode,
               "cases": sum(cases.values()), "partition_events": text.count("spilling data to disk"),
               "created_buckets": sum(item[2] for item in evidence),
               "depths": sorted(set(item[0] for item in evidence)),
               "before": before, "after": after, "peak": peak}
    (OUT / f"{index}-{mode}-summary.json").write_text(json.dumps(summary, indent=2))
    print("SUMMARY", json.dumps(summary, sort_keys=True), flush=True)
    if sample_errors or not peak["memory.stat.anon"]:
        raise RuntimeError(f"{mode}: memory sampling failed: {sample_errors}")
    if result.returncode or not cases or len(evidence) != 18 or any(action != "PASS" for action, _ in cases):
        raise RuntimeError(f"{mode}: invalid test outcome or missing spill evidence")
    if any(after.get(key) != before[key] for key in ("memory.events.oom", "memory.events.oom_kill")):
        raise RuntimeError(f"{mode}: cgroup reported OOM")
    return cases


def main():
    subprocess.run(["df", "-T", tempfile.gettempdir()], check=True)
    compile_pair()
    outcomes = [run(i, mode) for i, mode in enumerate(("baseline", "candidate", "candidate", "baseline"))]
    if any(cases != outcomes[0] for cases in outcomes[1:]):
        raise RuntimeError("test/subtest outcomes differ")
    print("PARITY all named test results match", flush=True)


if __name__ == "__main__":
    main()
