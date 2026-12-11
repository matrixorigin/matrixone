#!/usr/bin/env python3
"""Compare four and five issue batches using the real runner scheduler."""
import collections
import json
import os
import pathlib
import re
import signal
import subprocess
import threading
import time

ROOT = pathlib.Path.cwd()
OUT = ROOT / "scratch/race60-six-clusters"
OUT.mkdir(parents=True, exist_ok=True)
BASE = "c4563878c5c14"
PACKAGES = ["github.com/matrixorigin/matrixone/pkg/tests/issues"]
MARKER = "if [[ 'SCA' == $TEST_TYPE ]]; then\n"
APPEND = r'''
trap handle_ut_termination TERM
configure_race_test_flags || exit 91
start_ut_heartbeat
PREBUILT_RACE_REPORT="${G_WKSP}/${G_TS}-issues-profile-report.out"
PREBUILT_RACE_TEST_BINARY="${G_WKSP}/${G_TS}-issues-profile.test"
stage_status=0
run_ut_command serial "issues-profile batches" run_race_test_batches "${CANARY_SCOPE}" "${PREBUILT_RACE_TEST_BINARY}" 8 "${CANARY_PARALLEL}" "${CANARY_GO_BUDGET}" independent || stage_status=$?
if ut_drain_failed; then handle_ut_termination 125; fi
consume_race_report PREBUILT_RACE_REPORT PREBUILT_RACE_TEST_BINARY || stage_status=1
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
    with path.open() as report:
        for line in report:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("Test") and event.get("Action") in ("pass", "fail", "skip"):
                # The PITR subtest names contain their actual database timestamp.
                name = re.sub(r"(pitr_issue_29399_race_pitr_\')\d{4}-\d{2}-\d{2}_\d{2}:\d{2}:\d{2}(\')", r"\1<TIMESTAMP>\2", event["Test"])
                cases[(event["Package"], name, event["Action"])] += 1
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
        "CANARY_SCOPE": PACKAGES[0],
        "CANARY_PARALLEL": "6" if mode == "candidate" else "4",
        "CANARY_GO_BUDGET": "1" if mode == "candidate" else "2",
        "CANARY_CHECKPOINT": str(checkpoint),
        "CANARY_RAW_PATH": str(raw_path_file),
    })
    subprocess.run(["go", "clean", "-testcache"], cwd=ROOT, env=env, check=True)
    before = cgroup_stats()
    peak = {"memory.current": 0, "memory.stat.anon": 0}
    stop = threading.Event()

    process = subprocess.Popen(["bash", str(entry), "UT"], cwd=ROOT / "optools", env=env, start_new_session=True)
    guard = []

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
    if not raw_path_file.exists():
        raise RuntimeError(f"{mode} scheduler did not publish its report")
    raw = pathlib.Path(raw_path_file.read_text().strip())
    cases = test_results(raw, mode) if raw.is_file() else collections.Counter()
    if (returncode or guard or any(after.get(key) != before.get(key)
                                   for key in ("memory.events.oom", "memory.events.oom_kill"))):
        raise RuntimeError(f"{mode} scheduler failed")
    checkpoint_text = checkpoint.read_text()
    if ("label=issues-profile batches" not in checkpoint_text or
            checkpoint_text.count("event=start stage=serial label=" + PACKAGES[0]) != 8):
        raise RuntimeError(f"{mode}: issue batches did not execute")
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
    script = (ROOT / "optools/run_ut.sh").read_text()
    after = run("candidate", script, (ROOT / "optools/testdata/ut_race_cost_profile.tsv").read_text())
    before = run("baseline", script, (ROOT / "optools/testdata/ut_race_cost_profile.tsv").read_text())
    missing, extra = before - after, after - before
    parity = {"baseline_cases": sum(before.values()), "candidate_cases": sum(after.values()),
              "missing": [list(k) + [v] for k, v in missing.items()],
              "extra": [list(k) + [v] for k, v in extra.items()]}
    (OUT / "parity.json").write_text(json.dumps(parity, indent=2))
    print("PARITY", json.dumps({k: len(v) if isinstance(v, list) else v for k, v in parity.items()}), flush=True)
    if missing or extra:
        raise RuntimeError("scheduler comparison changed test results")


if __name__ == "__main__":
    main()
