"""Run only the Shanghai S3 fixture and report verified, non-secret outcomes."""

import csv
import io
import json
import os
import re
import subprocess
import sys
from pathlib import Path


PACKAGE = "github.com/matrixorigin/matrixone/pkg/fileservice"
CASES = {
    "TestObjectStorages/cs-s3/minio/basic": "basic",
    "TestS3FSFromSpecs/cs-s3/streaming_write": "streaming_write",
    "TestS3FSFromSpecs/cs-s3/tree": "tree",
}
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
    env["MO_CI_S3_PREFIX"] = f"ci-ut/{run_id}-{attempt}/postcommit"
    return env


def collect_results(lines):
    outcomes = {name: [] for name in CASES}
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
        if action in ("pass", "fail", "skip"):
            if name in CASES:
                outcomes[name].append(action)
            elif not name:
                package.append(action)
        if action == "run" and name and not any(
            case == name or case.startswith(name + "/") or name.startswith(case + "/")
            for case in CASES
        ):
            unexpected = True
        output = str(record.get("Output", "")).lower()
        signals.update(label for text, label in SIGNALS.items() if text in output)
    return outcomes, package, unexpected, signals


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
    # Do not print raw logs, which may contain endpoint information.
    with subprocess.Popen(
        cmd, cwd=package_path, env=env, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True, errors="replace",
    ) as process:
        outcomes, package, unexpected, signals = collect_results(process.stdout)
        status = process.wait()
    rows = [f"- {label}: {', '.join(outcomes[case]) or 'not_run'}" for case, label in CASES.items()]
    if signals:
        rows.append("- Diagnostic signals: " + ", ".join(sorted(signals)))
    ok = status == 0 and package == ["pass"] and not unexpected and all(
        actions == ["pass"] for actions in outcomes.values()
    )
    if not ok:
        rows.append("- Check failed: all three real S3 cases and the package must pass.")
    output = "### Shanghai live S3\n" + "\n".join(rows) + "\n"
    print(output, end="")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a") as report:
            report.write(output)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1]))
