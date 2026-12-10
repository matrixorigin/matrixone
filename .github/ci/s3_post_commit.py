"""Run only the Shanghai S3 fixture and report verified, non-secret outcomes."""

import csv
import ctypes
import io
import json
import os
import signal
import selectors
import re
import subprocess
import sys
import time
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


def collect_results(lines, emit=True):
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
            if emit:
                print(f"[RUN]  {name} — {CASES[name]}", flush=True)
        if action in STATUS:
            if name in CASES:
                elapsed = format_elapsed(record.get("Elapsed"))
                outcomes[name].append((action, elapsed))
                if emit:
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


def enable_child_reaping():
    # Linux post-commit runner: adopt test2json's descendants if its parent
    # exits first, so the driver can reap every process in the test group.
    if sys.platform != "linux":
        return
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise RuntimeError("cannot enable bounded S3 test process reaping")


def group_alive(pgid):
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # cannot prove absence; withhold prefix cleanup
    return True


def reap_adopted(pgid):
    while True:
        try:
            pid, _ = os.waitpid(-pgid, os.WNOHANG)
        except ChildProcessError:
            return
        if pid == 0:
            return


def wait_for_group_exit(process, pgid, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        # Popen owns its direct child. Reap only adopted grandchildren after
        # it has collected that child's status.
        process.poll()
        if process.returncode is not None and sys.platform == "linux":
            reap_adopted(pgid)
        if not group_alive(pgid):
            return process.returncode is not None
        time.sleep(0.05)
    return False


def stop_and_reap_group(process):
    pgid = process.pid  # start_new_session=True gives this child its own group.
    if wait_for_group_exit(process, pgid, 0.2):
        return True
    for sig, seconds in ((signal.SIGTERM, 3), (signal.SIGKILL, 8)):
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            pass
        except PermissionError:
            return False
        if wait_for_group_exit(process, pgid, seconds):
            return True
    return False


def show_safe_progress(line):
    # Only render allowlisted case names and numeric durations. The JSON
    # Output field can contain endpoint or credentials and is never printed.
    try:
        record = json.loads(line)
    except json.JSONDecodeError:
        return
    if not isinstance(record, dict) or record.get("Package") != PACKAGE:
        return
    name, action = record.get("Test"), record.get("Action")
    if name not in CASES:
        return
    if action == "run":
        print(f"[RUN]  {name} — {CASES[name]}", flush=True)
    elif action in STATUS:
        print(f"[{STATUS[action]}] {name} ({format_elapsed(record.get('Elapsed'))})", flush=True)


def run_live_test(cmd, package_path, env, runtime_limit=330):
    enable_child_reaping()
    process = None
    selector = None
    chunks = []
    pending = b""
    total = 0
    timed_out = False
    output_limit = False
    interrupted = False
    stopped = False
    old_handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}

    def interrupt_test(_signum, _frame):
        raise KeyboardInterrupt

    for sig in old_handlers:
        signal.signal(sig, interrupt_test)
    try:
        process = subprocess.Popen(
            cmd, cwd=package_path, env=env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        deadline = time.monotonic() + runtime_limit
        parent_exit_at = None
        while True:
            now = time.monotonic()
            if now >= deadline:
                timed_out = True
                break
            if process.poll() is not None and parent_exit_at is None:
                parent_exit_at = now
            if parent_exit_at is not None and now - parent_exit_at >= 5:
                timed_out = True  # a descendant is holding the stdout pipe
                break
            ready = selector.select(min(0.2, deadline - now))
            if not ready:
                continue
            data = os.read(process.stdout.fileno(), 65536)
            if not data:
                break
            total += len(data)
            if total > 16 * 1024 * 1024:
                output_limit = True
                break
            chunks.append(data)
            pending += data
            while b"\n" in pending:
                line, pending = pending.split(b"\n", 1)
                show_safe_progress(line.decode("utf-8", errors="replace"))
    except (KeyboardInterrupt, OSError):
        interrupted = True
    finally:
        # A second cancellation cannot interrupt process teardown. The entire
        # group must be gone before exact-prefix cleanup is allowed to start.
        for sig in old_handlers:
            signal.signal(sig, signal.SIG_IGN)
        try:
            if selector is not None:
                selector.close()
            if process is not None:
                stopped = stop_and_reap_group(process)
                process.stdout.close()
            else:
                stopped = True  # no process started, so no writer exists
        finally:
            for sig, handler in old_handlers.items():
                signal.signal(sig, handler)
    if pending:
        show_safe_progress(pending.decode("utf-8", errors="replace"))
    return (process.returncode if process and process.returncode is not None else 1,
            b"".join(chunks).decode("utf-8", errors="replace"),
            timed_out, stopped, output_limit, interrupted)


def clean_run_prefix(binary, package_path, env):
    cleanup_env = dict(env, MO_CI_S3_CLEANUP_ONLY="1")
    diagnostics = set()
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
        if not passed:
            # Never emit raw Go output: it can contain S3 endpoint, object keys,
            # signed requests or credentials. Keep only fixed diagnostic labels.
            output = cleanup.stdout.lower()
            diagnostics.update(
                f"cleanup_{label}" for text, label in SIGNALS.items() if text in output
            )
            for match in re.finditer(
                r"\b(?:http(?:/\d\.\d)?\s+|status(?:\s+code)?\s*[:=]?\s*|"
                r"error\s+code\s*[:=]?\s*)(400|401|403|404|408|429|500|502|503|504)\b",
                output,
            ):
                diagnostics.add(f"cleanup_http_{match.group(1)}")
            diagnostics.add(f"cleanup_exit_{cleanup.returncode}" if 0 <= cleanup.returncode <= 255
                            else "cleanup_abnormal_exit")
    except subprocess.TimeoutExpired:
        passed = False
        diagnostics.add("cleanup_timeout")
    except OSError:
        passed = False
        diagnostics.add("cleanup_process_error")
    print("[PASS] run-specific S3 prefix cleanup" if passed else
          "[FAIL] run-specific S3 prefix cleanup: " + ", ".join(sorted(diagnostics)), flush=True)
    return passed, diagnostics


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
    status, output, timed_out, stopped, output_limit, interrupted = run_live_test(cmd, package_path, env)
    # A live test descendant could still be writing objects. Never race it
    # with prefix deletion; fail closed if group termination was not proven.
    cleanup_ok, cleanup_signals = clean_run_prefix(binary, package_path, env) if stopped else (False, set())
    if not stopped:
        print("[FAIL] live S3 test group did not stop; prefix cleanup withheld", flush=True)
    outcomes, started, package, unexpected, signals = collect_results(io.StringIO(output), emit=False)
    signals.update(cleanup_signals)
    if timed_out:
        signals.add("test_timeout")
    if output_limit:
        signals.add("output_limit")
    if interrupted:
        signals.add("driver_interrupted")
    if not stopped:
        signals.add("test_group_alive")
    if not cleanup_ok:
        signals.add("fixture_cleanup")
    ok = status == 0 and not timed_out and not interrupted and not output_limit and stopped and cleanup_ok and package == ["pass"] and not unexpected and all(
        [action for action, _ in events] == ["pass"] for events in outcomes.values()
    )
    report(outcomes, started, signals, ok)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1]))
