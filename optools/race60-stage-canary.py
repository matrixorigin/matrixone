#!/usr/bin/env python3
"""Measure the actual ordinary-embedded scheduler on one CI runner."""
import collections
import json
import os
import pathlib
import subprocess
import threading
import time

ROOT = pathlib.Path.cwd()
OUT = ROOT / "scratch/race60-stage-canary"
OUT.mkdir(parents=True, exist_ok=True)
BASE = "151cc708158c79d886e18ff72abd25e47dfea546"
PACKAGES = [
    "github.com/matrixorigin/matrixone/pkg/tests/upgrade",
    "github.com/matrixorigin/matrixone/pkg/tests/arrowload",
    "github.com/matrixorigin/matrixone/pkg/tests/partition",
    "github.com/matrixorigin/matrixone/pkg/tests/shard",
    "github.com/matrixorigin/matrixone/pkg/tests/sqlintegration/multicn",
    "github.com/matrixorigin/matrixone/pkg/tests/testutils",
]
MARKER = "if [[ 'SCA' == $TEST_TYPE ]]; then\n"
APPEND = r'''
trap handle_ut_termination TERM
configure_race_test_flags || exit 91
start_ut_heartbeat
stage_status=0
run_embedded_tests "$CANARY_SCOPE" || stage_status=$?
if ut_drain_failed; then handle_ut_termination 125; fi
stop_ut_heartbeat
cp "$UT_CHECKPOINT" "$CANARY_CHECKPOINT"
printf '%s\n' "$UT_REPORT" > "$CANARY_RAW_PATH"
exit "$stage_status"
'''


def git_file(path):
    return subprocess.check_output(["git", "show", f"{BASE}:{path}"], text=True)


def cgroup_stats():
    values = {}
    base = pathlib.Path("/sys/fs/cgroup")
    for name in ("memory.current", "memory.stat", "memory.events", "cpu.stat"):
        try:
            data = (base / name).read_text().strip()
        except OSError:
            continue
        if name == "memory.current":
            values[name] = int(data)
        else:
            for line in data.splitlines():
                key, value = line.split()
                if key in ("anon", "file", "oom", "oom_kill", "usage_usec", "throttled_usec"):
                    values[f"{name}.{key}"] = int(value)
    return values


def test_results(path):
    cases = collections.Counter()
    with path.open() as report:
        for line in report:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("Test") and event.get("Action") in ("pass", "fail", "skip"):
                cases[(event["Package"], event["Test"], event["Action"])] += 1
    return cases


def run(mode, script_text, profile_text):
    if script_text.count(MARKER) != 1:
        raise RuntimeError(f"{mode}: cannot locate the UT entrypoint")
    entry = OUT / f"{mode}-entry.bash"
    entry.write_text(script_text.split(MARKER)[0] + APPEND)
    profile = OUT / f"{mode}-profile.tsv"
    profile.write_text(profile_text)
    raw_path_file = OUT / f"{mode}-raw-path.txt"
    checkpoint = OUT / f"{mode}-checkpoint.log"
    env = os.environ.copy()
    env.update({
        "UT_WORKDIR": str(OUT / mode),
        "UT_PARALLEL": "8",
        "UT_TIMEOUT": "40",
        "UT_PREBUILD_EMBEDDED": "0",
        "UT_EMBEDDED_BATCHES": "4",
        "UT_EMBEDDED_PACKAGE_PARALLEL": "4",
        "UT_ISSUES_BATCHES": "8",
        "UT_ISSUES_BATCH_PARALLEL": "4",
        "UT_RACE_COST_PROFILE": str(profile),
        "CANARY_SCOPE": "\n".join(PACKAGES),
        "CANARY_CHECKPOINT": str(checkpoint),
        "CANARY_RAW_PATH": str(raw_path_file),
    })
    subprocess.run(["go", "clean", "-testcache"], cwd=ROOT, env=env, check=True)
    before = cgroup_stats()
    peak = {"memory.current": 0, "memory.stat.anon": 0}
    stop = threading.Event()

    def sample():
        while not stop.is_set():
            current = cgroup_stats()
            for key in peak:
                peak[key] = max(peak[key], current.get(key, 0))
            stop.wait(1)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    print(f"START {mode} (includes actual compilation and dispatch)", flush=True)
    started = time.monotonic()
    try:
        result = subprocess.run(["bash", str(entry), "UT"], cwd=ROOT / "optools", env=env)
    finally:
        elapsed = time.monotonic() - started
        stop.set()
        sampler.join()
    after = cgroup_stats()
    summary = {"mode": mode, "seconds": round(elapsed, 2), "status": result.returncode,
               "before": before, "after": after, "peak": peak}
    print("SUMMARY", json.dumps(summary, sort_keys=True), flush=True)
    (OUT / f"{mode}-summary.json").write_text(json.dumps(summary, indent=2))
    if result.returncode or not raw_path_file.exists():
        raise RuntimeError(f"{mode} scheduler failed or did not publish its report")
    checkpoint_text = checkpoint.read_text()
    if mode == "candidate" and "pooled embedded-cluster race-test packages" not in checkpoint_text:
        raise RuntimeError("candidate fell back instead of exercising the pooled scheduler")
    if mode == "baseline" and "label=embedded-cluster race-test packages" not in checkpoint_text:
        raise RuntimeError("baseline did not exercise the ordinary scheduler")
    raw = pathlib.Path(raw_path_file.read_text().strip())
    subprocess.run(["python3", str(ROOT / "optools/validate_ut_report.py"),
                    "--require-complete", str(raw)], check=True)
    cases = test_results(raw)
    if not cases or len({pkg for pkg, _, _ in cases}) != len(PACKAGES):
        raise RuntimeError(f"{mode}: missing case or package results")
    if any(action == "fail" or count != 1 for (_, _, action), count in cases.items()):
        raise RuntimeError(f"{mode}: failure or duplicate case results")
    return cases


def main():
    env = os.environ.copy()
    env["CGO_CFLAGS"] = f"-I{ROOT}/cgo -I{ROOT}/thirdparties/install/include"
    env["CGO_LDFLAGS"] = (f"-Wl,-rpath,{ROOT}/thirdparties/install/lib:{ROOT}/cgo "
                          f"-L{ROOT}/thirdparties/install/lib -L{ROOT}/cgo -lmo -lusearch_c -lm")
    env["LD_LIBRARY_PATH"] = f"{ROOT}/thirdparties/install/lib:{ROOT}/cgo:" + env.get("LD_LIBRARY_PATH", "")
    print("Warm common race compilation cache without executing tests", flush=True)
    subprocess.run(["go", "list", "-mod=readonly", "-race", "-gcflags=all=-dwarf=false",
                    "-tags=matrixone_test", "-p=2", "-test", "-deps", "-export", *PACKAGES],
                   cwd=ROOT, env=env, stdout=subprocess.DEVNULL, check=True)
    before = run("baseline", git_file("optools/run_ut.sh"),
                 git_file("optools/testdata/ut_race_cost_profile.tsv"))
    after = run("candidate", (ROOT / "optools/run_ut.sh").read_text(),
                (ROOT / "optools/testdata/ut_race_cost_profile.tsv").read_text())
    missing = before - after
    extra = after - before
    parity = {"baseline_cases": sum(before.values()), "candidate_cases": sum(after.values()),
              "missing": [list(k) + [v] for k, v in missing.items()],
              "extra": [list(k) + [v] for k, v in extra.items()]}
    (OUT / "parity.json").write_text(json.dumps(parity, indent=2))
    print("PARITY", json.dumps({k: len(v) if isinstance(v, list) else v for k, v in parity.items()}), flush=True)
    if missing or extra:
        raise RuntimeError("scheduler comparison changed test results")


if __name__ == "__main__":
    main()
