"""Run only the Shanghai S3 fixture and report verified, non-secret outcomes."""

import csv
import io
import json
import os
import signal
import re
import subprocess
import sys
from pathlib import Path


PACKAGE = "github.com/matrixorigin/matrixone/pkg/fileservice"
CASES = {
    "TestObjectStorages/cs-s3/minio/basic": "Upload, list, read back and delete objects",
    "TestS3FSFromSpecs/cs-s3/streaming_write": "Upload without a known length and verify the bytes",
    "TestS3FSFromSpecs/cs-s3/tree": "List and traverse nested object prefixes",
}
STATUS = {"pass": "PASS", "fail": "FAIL", "skip": "SKIP"}
TEST_FILTER = (
    r"^TestObjectStorages$/^cs-s3$/^minio$/^basic$"
    r"|^TestS3FSFromSpecs$/^cs-s3$/^(streaming_write|tree)$"
)
FIXTURE_FIELDS = (
    ("endpoint", "IDC_ENDPOINT"),
    ("region", "IDC_REGION"),
    ("bucket", "IDC_BUCKET"),
    ("key-id", "IDC_KEY"),
    ("key-secret", "IDC_SECRET"),
)
SIGNALS = {
    "context deadline exceeded": "deadline",
    "code deadlineexceeded": "deadline",
    "test timed out": "test_timeout",
    "accessdenied": "access_denied",
    "access denied": "access_denied",
    "nosuchbucket": "missing_bucket",
    "connection refused": "connection_refused",
    "cs s3 remove fixture": "fixture_cleanup",
    "cs s3 list fixture": "fixture_list",
}


def live_environment(source):
    values = [(key, source.get(name, "")) for key, name in FIXTURE_FIELDS]
    if any(not value or any(char in value for char in "\r\n\0") for _, value in values):
        raise ValueError("Missing or invalid Shanghai S3 fixture configuration")
    run_keys = ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT")
    run_id, attempt = (source.get(key, "") for key in run_keys)
    if not all(re.fullmatch(r"[1-9][0-9]*", value) for value in (run_id, attempt)):
        raise ValueError("Invalid GitHub run identity")
    env = {
        key: val
        for key, val in source.items()
        if not key.startswith(("TEST_S3FS_", "IDC_"))
        and key not in {"endpoint", "region", "bucket", "apikey", "apisecret"}
    }
    fixture = io.StringIO()
    csv.writer(fixture, lineterminator="\n").writerow(
        ["name=cs", "is-minio=true", *(f"{key}={value}" for key, value in values)]
    )
    env["TEST_S3FS_CS"] = fixture.getvalue().removesuffix("\n")
    slot = source.get("S3_POST_COMMIT_CANARY_SLOT", "")
    if slot and not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", slot):
        raise ValueError("Invalid S3 canary slot")
    suffix = f"/{slot}" if slot else ""
    env["MO_CI_S3_PREFIX"] = f"ci-ut/{run_id}-{attempt}/postcommit{suffix}"
    return env


def collect_results(lines):
    outcomes = {name: [] for name in CASES}
    started = set()
    package = []
    unexpected = False
    signals = set()
    for line in lines:
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(record, dict) or record.get("Package") != PACKAGE:
            continue
        name, action = record.get("Test"), record.get("Action")
        if action == "run" and name in CASES:
            started.add(name)
            print(f"[RUN]  {name} — {CASES[name]}", flush=True)
        if action in STATUS:
            if name in CASES:
                elapsed = format_elapsed(record.get("Elapsed"))
                outcomes[name].append((action, elapsed))
                print(f"[{STATUS[action]}] {name} ({elapsed})", flush=True)
            elif not name:
                package.append(action)
        if action == "run" and name and not any(
            case == name or case.startswith(name + "/") or name.startswith(case + "/")
            for case in CASES
        ):
            unexpected = True
        output = str(record.get("Output", "")).lower()
        signals.update(label for text, label in SIGNALS.items() if text in output)
    return outcomes, started, package, unexpected, signals


def format_elapsed(elapsed):
    # Only render numeric test2json durations, never arbitrary event text.
    if type(elapsed) in (int, float) and 0 <= elapsed < 3600:
        return f"{elapsed:.2f} s"
    return "—"


def report(outcomes, started, signals, ok):
    case_results = {}
    rows = [
        "### Shanghai IDC · Live S3 (Go package: `./pkg/fileservice`)",
        "",
        "| Go test | What it verifies | Result | Duration |",
        "| --- | --- | --- | ---: |",
    ]
    for case, description in CASES.items():
        events = outcomes[case]
        if events:
            result = ", ".join(STATUS[action] for action, _ in events)
            duration = ", ".join(elapsed for _, elapsed in events)
        else:
            result = "NO RESULT" if case in started else "NOT RUN"
            duration = "—"
            print(f"[{result}] {case}", flush=True)
        case_results[case.rsplit("/", 1)[1]] = "MULTIPLE RESULTS" if len(events) > 1 else result
        rows.append(f"| `{case}` | {description} | {result} | {duration} |")
    result = (
        "All three live S3 cases passed."
        if ok
        else "S3 check failed: all three cases and the package must pass, with no unrelated tests."
    )
    rows.extend(("", result))
    print(result, flush=True)
    if signals:
        diagnostics = "Diagnostic signals: " + ", ".join(sorted(signals))
        rows.append(diagnostics)
        print(diagnostics, flush=True)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a") as output:
            output.write("\n".join(rows) + "\n")
    if output_path := os.environ.get("GITHUB_OUTPUT"):
        with Path(output_path).open("a") as output:
            output.write("case_results=" + json.dumps(case_results, separators=(",", ":")) + "\n")


def run_live_test(cmd, package_path, env):
    # Give the driver time after a Go global timeout to run an independent
    # cleanup process. Kill the entire test2json process group if it stalls.
    process = subprocess.Popen(
        cmd, cwd=package_path, env=env, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True, errors="replace", start_new_session=True,
    )
    timed_out = False
    try:
        output, _ = process.communicate(timeout=330)
    except subprocess.TimeoutExpired:
        timed_out = True
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
        output, _ = process.communicate()
    return process.returncode, output, timed_out


def clean_run_prefix(binary, package_path, env):
    cleanup_env = dict(env, MO_CI_S3_CLEANUP_ONLY="1")
    try:
        cleanup = subprocess.run(
            [str(Path(binary).resolve()), "-test.run", "^TestCITestS3RunPrefixCleanup$",
             "-test.v=true", "-test.timeout=110s"],
            cwd=package_path, env=cleanup_env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, errors="replace", timeout=120,
        )
        passed = cleanup.returncode == 0 and (
            "--- PASS: TestCITestS3RunPrefixCleanup" in cleanup.stdout
        )
    except (OSError, subprocess.TimeoutExpired):
        passed = False
    print("[PASS] run-specific S3 prefix cleanup" if passed else
          "[FAIL] run-specific S3 prefix cleanup; inspect isolated S3 job", flush=True)
    return passed


def main(binary):
    try:
        env = live_environment(os.environ)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    package_path = Path("pkg/fileservice")
    if (package_path / "s3.json").exists():
        raise SystemExit("Refusing a second S3 fixture from pkg/fileservice/s3.json")
    cmd = [
        "go", "tool", "test2json", "-t", "-p", PACKAGE, str(Path(binary).resolve()),
        "-test.v=test2json", "-test.short=true", "-test.count=1",
        "-test.paniconexit0=true", "-test.timeout=5m", "-test.run", TEST_FILTER,
    ]
    status, output, timed_out = 1, "", False
    try:
        status, output, timed_out = run_live_test(cmd, package_path, env)
    finally:
        # t.Cleanup is skipped when the original Go process times out. This
        # second process deletes only this run/attempt prefix and verifies it
        # is empty, even when the functional test exited nonzero.
        cleanup_ok = clean_run_prefix(binary, package_path, env)
    outcomes, started, package, unexpected, signals = collect_results(io.StringIO(output))
    if timed_out:
        signals.add("test_timeout")
    if not cleanup_ok:
        signals.add("fixture_cleanup")
    ok = status == 0 and cleanup_ok and package == ["pass"] and not unexpected and all(
        [action for action, _ in events] == ["pass"] for events in outcomes.values()
    )
    report(outcomes, started, signals, ok)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1]))
