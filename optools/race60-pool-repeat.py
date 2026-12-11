#!/usr/bin/env python3
"""Measure the actual ordinary-embedded scheduler on one CI runner."""
import collections
import json
import os
import pathlib
import signal
import subprocess
import threading
import time

ROOT = pathlib.Path.cwd()
OUT = ROOT / "scratch/race60-pool-repeat"
OUT.mkdir(parents=True, exist_ok=True)
BASE = "b197b71a07d9265c6eeb847e34f0d3542090d661"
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
    for name in ("memory.current", "memory.stat", "memory.events", "cpu.stat", "io.stat"):
        try:
            data = (base / name).read_text().strip()
        except OSError:
            continue
        if name == "memory.current":
            values[name] = int(data)
        elif name == "io.stat":
            total = collections.Counter()
            for line in data.splitlines():
                for field in line.split()[1:]:
                    key, value = field.split("=", 1)
                    if key in ("rbytes", "wbytes"):
                        total[key] += int(value)
            values.update({f"{name}.{key}": value for key, value in total.items()})
        else:
            for line in data.splitlines():
                key, value = line.split()
                if key in ("anon", "file", "oom", "oom_kill", "usage_usec", "throttled_usec"):
                    values[f"{name}.{key}"] = int(value)
    return values


def test_results(path, mode):
    cases = collections.Counter()
    timings = []
    with path.open() as report, (OUT / f"{mode}-multicn.jsonl").open("w") as multicn:
        for line in report:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("Package") == PACKAGES[4]:
                multicn.write(line)
            if event.get("Test") and event.get("Action") in ("pass", "fail", "skip"):
                cases[(event["Package"], event["Test"], event["Action"])] += 1
                if "/" not in event["Test"]:
                    timings.append((event.get("Elapsed", 0), event["Package"], event["Test"]))
    (OUT / f"{mode}-slow-tests.json").write_text(json.dumps(sorted(timings, reverse=True), indent=2))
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
    guard = []
    process = subprocess.Popen(["bash", str(entry), "UT"], cwd=ROOT / "optools", env=env, start_new_session=True)

    def sample():
        while not stop.is_set():
            current = cgroup_stats()
            for key in peak:
                peak[key] = max(peak[key], current.get(key, 0))
            if "memory.stat.anon" not in current or current["memory.stat.anon"] > 11 * 1024**3:
                guard.append("missing cgroup memory data or anonymous memory exceeded 11 GiB")
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                return
            stop.wait(1)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    print(f"START {mode} (includes actual compilation and dispatch)", flush=True)
    started = time.monotonic()
    try:
        while process.poll() is None:
            if guard:
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                break
            time.sleep(1)
        returncode = process.returncode
    finally:
        elapsed = time.monotonic() - started
        stop.set()
        sampler.join()
    after = cgroup_stats()
    summary = {"mode": mode, "seconds": round(elapsed, 2), "status": returncode,
               "before": before, "after": after, "peak": peak, "guard": guard}
    print("SUMMARY", json.dumps(summary, sort_keys=True), flush=True)
    (OUT / f"{mode}-summary.json").write_text(json.dumps(summary, indent=2))
    if guard or any(after.get(key) != before.get(key) for key in ("memory.events.oom", "memory.events.oom_kill")):
        raise RuntimeError(f"{mode}: memory guard or OOM event")
    if not raw_path_file.exists():
        raise RuntimeError(f"{mode} scheduler did not publish its report")
    raw = pathlib.Path(raw_path_file.read_text().strip())
    cases = test_results(raw, mode) if raw.is_file() else collections.Counter()
    if returncode:
        raise RuntimeError(f"{mode} scheduler failed")
    checkpoint_text = checkpoint.read_text()
    if mode.startswith("candidate") and "pooled embedded-cluster race-test packages" not in checkpoint_text:
        raise RuntimeError("candidate fell back instead of exercising the pooled scheduler")
    if mode.startswith("baseline") and "label=embedded-cluster race-test packages" not in checkpoint_text:
        raise RuntimeError("baseline did not exercise the ordinary scheduler")
    subprocess.run(["python3", str(ROOT / "optools/validate_ut_report.py"),
                    "--require-complete", str(raw)], check=True)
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
    scripts = {
        "baseline": (git_file("optools/run_ut.sh"), git_file("optools/testdata/ut_race_cost_profile.tsv")),
        "candidate": ((ROOT / "optools/run_ut.sh").read_text(), (ROOT / "optools/testdata/ut_race_cost_profile.tsv").read_text()),
    }
    reference = None
    for index, arm in enumerate(("baseline", "candidate", "candidate", "baseline")):
        cases = run(f"{arm}-{index}", *scripts[arm])
        if reference is None:
            reference = cases
        elif cases != reference:
            missing, extra = reference - cases, cases - reference
            (OUT / "parity.json").write_text(json.dumps({"missing": [list(k) + [v] for k,v in missing.items()],
                                                         "extra": [list(k) + [v] for k,v in extra.items()]}, indent=2))
            raise RuntimeError(f"{arm}-{index}: scheduler changed case outcomes")
    (OUT / "parity.json").write_text(json.dumps({"cases":sum(reference.values()),"arms":4,"missing":[],"extra":[]}, indent=2))



if __name__ == "__main__":
    main()
