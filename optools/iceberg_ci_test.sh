#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT_REL="optools/iceberg_ci.bash"

fail() {
  printf 'iceberg_ci_test: %s\n' "$*" >&2
  exit 1
}

make_fixture() {
  local dir="$1"
  mkdir -p "$dir"/{bin,tmp,optools,etc/launch-minio-local,pkg/iceberg/adapter/iceberggo}
  cp "$ROOT_DIR/$SCRIPT_REL" "$dir/$SCRIPT_REL"
  for config in log tn cn; do
    printf 'data-dir = "./etc/launch-minio-local/mo-data"\n' >"$dir/etc/launch-minio-local/$config.toml"
  done
  cat >"$dir/bin/go" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == run ]]; then
  : >"$GO_RUN_MARKER"
  for ((i = 1; i <= $#; i++)); do
    if [[ "${!i}" == "--report-dir" ]]; then
      report_index=$((i + 1))
      report_dir="${!report_index}"
      mkdir -p "$report_dir/success"
      printf '{}\n' >"$report_dir/success/metadata.json"
      printf '{}\n' >"$report_dir/success/diff.json"
      printf 'success\n' >"$report_dir/success/summary.md"
      break
    fi
  done
fi
if [[ "${ICEBERG_CI_TEST_MODE}" == adapter-failure && "$*" == *"-tags iceberggo"* ]]; then
  exit 23
fi
EOF
  cat >"$dir/bin/python3" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF
  cat >"$dir/bin/docker" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF
  cat >"$dir/bin/curl" <<'EOF'
#!/usr/bin/env bash
if [[ "${ICEBERG_CI_TEST_MODE:-}" == child-failure ]]; then
  exit 1
fi
exit 0
EOF
  cat >"$dir/bin/rm" <<'EOF'
#!/usr/bin/env bash
for arg in "$@"; do
  if [[ "${ICEBERG_CI_TEST_MODE:-}" == cleanup-failure && "$arg" == *"/mo-iceberg-e2e-local."* ]]; then
    printf 'injected temporary directory removal failure: %s\n' "$arg" >&2
    exit 31
  fi
done
exec /bin/rm "$@"
EOF
  cat >"$dir/bin/mkdir" <<'EOF'
#!/usr/bin/env bash
# Fail only on the second log collection, inside the EXIT trap.
if [[ "${ICEBERG_CI_TEST_MODE}" == report-failure && -e "$GO_RUN_MARKER" && "$2" == "$MO_ICEBERG_REPORT_DIR" ]]; then
  [[ ! -e "$GO_RUN_MARKER.collected" ]] || exit 42
  : >"$GO_RUN_MARKER.collected"
fi
exec /bin/mkdir "$@"
EOF
  cat >"$dir/bin/make" <<'EOF'
#!/usr/bin/env bash
for arg in "$@"; do
  case "$arg" in
    BIN_NAME=*) bin="${arg#BIN_NAME=}" ;;
  esac
done
if [[ "${ICEBERG_CI_TEST_MODE}" == build-failure && "${1:-}" == build ]]; then
  exit 22
fi
if [[ -n "${bin:-}" ]]; then
  if [[ "${ICEBERG_CI_TEST_MODE}" == cleanup-failure || "${ICEBERG_CI_TEST_MODE}" == report-failure ]]; then
    printf '#!/usr/bin/env bash\nwhile :; do sleep 1; done\n' >"$bin"
  else
    printf '#!/usr/bin/env bash\nexit 24\n' >"$bin"
  fi
  chmod +x "$bin"
fi
EOF
  chmod +x "$dir/bin"/{go,python3,docker,curl,rm,mkdir,make} "$dir/$SCRIPT_REL"
}

run_failure_case() {
  local mode="$1"
  local dir
  dir="$(mktemp -d "${TMPDIR:-/tmp}/iceberg-ci-test.XXXXXX")"
  trap 'rm -rf -- "$dir"' RETURN
  make_fixture "$dir"
  local output="$dir/output.log"
  if (
    cd "$dir"
    PATH="$dir/bin:$PATH" \
      TMPDIR="$dir/tmp" \
      MO_ICEBERG_REPORT_DIR="$dir/reports" \
      ICEBERG_CI_TEST_MODE="$mode" \
      GO_RUN_MARKER="$dir/go-run" \
      "$dir/$SCRIPT_REL" e2e-local
  ) >"$output" 2>&1; then
    cat "$output" >&2
    fail "$mode unexpectedly succeeded"
  fi
  if find "$dir/tmp" -maxdepth 1 -type d -name 'mo-iceberg-e2e-local.*' | grep -q .; then
    cat "$output" >&2
    fail "$mode left an owned E2E temporary directory"
  fi
  if [[ "$mode" == child-failure && -e "$dir/go-run" ]]; then
    cat "$output" >&2
    fail "child failure continued to the E2E client"
  fi
}

run_failure_case build-failure
run_failure_case adapter-failure
run_failure_case child-failure

run_cleanup_failure_case() {
  local mode="$1" expected="$2" status=0
  local dir
  dir="$(mktemp -d "${TMPDIR:-/tmp}/iceberg-ci-test.XXXXXX")"
  trap 'rm -rf -- "$dir"' RETURN
  make_fixture "$dir"
  local output="$dir/output.log"
  (
    cd "$dir"
    PATH="$dir/bin:$PATH" \
      TMPDIR="$dir/tmp" \
      MO_ICEBERG_REPORT_DIR="$dir/reports" \
      ICEBERG_CI_TEST_MODE="$mode" \
      GO_RUN_MARKER="$dir/go-run" \
      "$dir/$SCRIPT_REL" e2e-local
  ) >"$output" 2>&1 || status=$?
  if [[ "$status" -ne "$expected" ]]; then
    cat "$output" >&2
    fail "$mode expected exit $expected, got $status"
  fi
  [[ -e "$dir/go-run" ]] || {
    cat "$output" >&2
    fail "cleanup failure did not run a successful E2E body"
  }
  grep -F "Iceberg E2E cleanup failed (status $expected); promoting successful body exit" "$output" >/dev/null || {
    cat "$output" >&2
    fail "cleanup failure did not emit its promotion diagnostic"
  }
}

run_cleanup_failure_case cleanup-failure 31
run_cleanup_failure_case report-failure 42

test_external_command_env() {
  local dir
  dir="$(mktemp -d "${TMPDIR:-/tmp}/iceberg-command-test.XXXXXX")"
  trap 'rm -rf -- "$dir"' RETURN
  cat >"$dir/scenarios.json" <<'JSON'
[{"id":"check-command","engines":[
  {"name":"first","command_template":"touch started && printf '%s' {sql}","sql":"select 1"},
  {"name":"second","command_env":"ICEBERG_TEST_CMD","sql":"select 1"}
]}]
JSON
  (
    cd "$dir"
    local runner=(python3 "$ROOT_DIR/optools/iceberg_external_runner.py" --profile selftest
      --scenario-file scenarios.json --report-dir reports)
    unset ICEBERG_TEST_CMD
    "${runner[@]}" --validate-only
    if ICEBERG_TEST_CMD="printf 'select 1'" "${runner[@]}" >output 2>&1; then
      fail "accepted a fixed answer without a SQL placeholder"
    fi
    grep -F '{sql}' output >/dev/null || fail "missing placeholder diagnostic"
    [[ ! -e started && ! -e reports ]] || fail "started work before validating all commands"
    ICEBERG_TEST_CMD="printf '%s' {sql}" "${runner[@]}"
    [[ -f started ]] || fail "valid command did not run"
  )
}

test_external_command_env
