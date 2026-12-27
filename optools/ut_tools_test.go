// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package optools

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const goUTAnalysisModule = "github.com/matrixorigin/go-ut-analysis@v0.0.0-20250711025253-f31acb12d3b1"

func writeMockGo(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	path := filepath.Join(dir, "go")
	script := `#!/bin/bash
if [[ "$1" == version ]]; then
    if [[ "${2:-}" != -m ]]; then echo 'go version go1.27.1 linux/amd64'; exit 0; fi
    if [[ -n "${MOCK_GO_BUILD_INFO:-}" ]]; then printf "%s\n" "$MOCK_GO_BUILD_INFO"; exit 0; fi
    exit 1
fi
if [[ "$1" == env ]]; then
    case "$2" in
        GOBIN) printf '%s\n' "${MOCK_GOBIN-${0%/*}}" ;;
        GOPATH) printf '%s\n' "${MOCK_GOPATH:-${0%/*}}" ;;
    esac
    exit 0
fi
count=0
if [[ -f "${MOCK_GO_COUNTER}" ]]; then count=$(<"${MOCK_GO_COUNTER}"); fi
count=$((count + 1))
echo "${count}" > "${MOCK_GO_COUNTER}"
echo "$*" >> "${MOCK_GO_ARGS}"
if (( count >= MOCK_GO_SUCCEED_AFTER )); then
    if [[ -n "${MOCK_INSTALLED_TOOL:-}" ]]; then
        mkdir -p "${MOCK_INSTALLED_TOOL%/*}"
        cp "$MOCK_ANALYSIS_TEMPLATE" "$MOCK_INSTALLED_TOOL" || exit 1
        chmod +x "$MOCK_INSTALLED_TOOL" || exit 1
        echo 'install diagnostics' # The installer must not return this as a path.
    fi
    exit 0
fi
exit "${MOCK_GO_FAILURE_STATUS}"
`
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func runInstall(t *testing.T, attempts, succeedAfter, failureStatus int) ([]byte, int, string, string) {
	t.Helper()

	toolsPath, err := filepath.Abs("ut_tools.bash")
	if err != nil {
		t.Fatal(err)
	}
	counter := filepath.Join(t.TempDir(), "attempts")
	arguments := filepath.Join(t.TempDir(), "arguments")
	mockGoDir := writeMockGo(t)
	cmd := exec.Command("bash", "-c", `source "$1"; install_go_ut_analysis "$2" 0`,
		"bash", toolsPath, strconv.Itoa(attempts))
	cmd.Env = append(os.Environ(),
		"PATH="+mockGoDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"MOCK_GO_COUNTER="+counter,
		"MOCK_GO_ARGS="+arguments,
		"MOCK_GO_SUCCEED_AFTER="+strconv.Itoa(succeedAfter),
		"MOCK_GO_FAILURE_STATUS="+strconv.Itoa(failureStatus),
	)
	output, err := cmd.CombinedOutput()
	if err == nil {
		return output, 0, counter, arguments
	}
	if exitError, ok := err.(*exec.ExitError); ok {
		return output, exitError.ExitCode(), counter, arguments
	}
	t.Fatalf("install go-ut-analysis: %v", err)
	return nil, 0, "", ""
}

func assertAttempts(t *testing.T, counter, arguments string, expected int) {
	t.Helper()

	attempts, err := os.ReadFile(counter)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(attempts)) != strconv.Itoa(expected) {
		t.Fatalf("expected %d attempts, got %q", expected, attempts)
	}
	invocations, err := os.ReadFile(arguments)
	if err != nil {
		t.Fatal(err)
	}
	for lineNumber, invocation := range strings.Split(strings.TrimSpace(string(invocations)), "\n") {
		if invocation != "install "+goUTAnalysisModule {
			t.Fatalf("attempt %d used unexpected arguments %q", lineNumber+1, invocation)
		}
	}
}

func TestInstallGoUTAnalysisRetriesTransientFailures(t *testing.T) {
	output, status, counter, arguments := runInstall(t, 3, 3, 42)
	if status != 0 {
		t.Fatalf("install failed with status %d: %s", status, output)
	}
	assertAttempts(t, counter, arguments, 3)
}

func TestInstallGoUTAnalysisDoesNotRetrySuccess(t *testing.T) {
	output, status, counter, arguments := runInstall(t, 3, 1, 42)
	if status != 0 {
		t.Fatalf("install failed with status %d: %s", status, output)
	}
	assertAttempts(t, counter, arguments, 1)
}

func TestInstallGoUTAnalysisPreservesFinalFailure(t *testing.T) {
	output, status, counter, arguments := runInstall(t, 3, 4, 42)
	if status != 42 {
		t.Fatalf("expected status 42, got %d: %s", status, output)
	}
	assertAttempts(t, counter, arguments, 3)
}

func TestInstallGoUTAnalysisChecksCachedVersion(t *testing.T) {
	for _, tc := range []struct {
		name, info string
		cached     bool
	}{
		{"pinned", "mod github.com/matrixorigin/go-ut-analysis v0.0.0-20250711025253-f31acb12d3b1 h1:example", true},
		{"stale", "mod github.com/matrixorigin/go-ut-analysis v0.0.0-old h1:example", false},
		{"unreadable", "", false},
		{"replaced", "mod github.com/matrixorigin/go-ut-analysis v0.0.0-20250711025253-f31acb12d3b1\n=> local", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := writeMockGo(t)
			if err := os.WriteFile(filepath.Join(dir, "go-ut-analysis"), []byte("#!/bin/bash\nexit 99\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			counter, arguments := filepath.Join(dir, "counter"), filepath.Join(dir, "args")
			toolsPath, err := filepath.Abs("ut_tools.bash")
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("bash", "-c", `source "$1"; install_go_ut_analysis 1 0`, "bash", toolsPath)
			cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "MOCK_GO_BUILD_INFO="+tc.info, "MOCK_GO_COUNTER="+counter, "MOCK_GO_ARGS="+arguments, "MOCK_GO_SUCCEED_AFTER=1", "MOCK_GO_FAILURE_STATUS=42")
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("install: %v: %s", err, output)
			}
			if tc.cached {
				if _, err := os.Stat(counter); !os.IsNotExist(err) {
					t.Fatalf("cached tool should avoid installation: %v", err)
				}
			} else {
				assertAttempts(t, counter, arguments, 1)
			}
		})
	}
}

func TestUTSummaryUsesInstalledAnalyzer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		useGOPATH      bool
		shadow         bool
		analysisStatus int
		testStatus     int
		currentFailure bool
	}{
		{name: "GOBIN outside PATH with spaces"},
		{name: "first GOPATH entry", useGOPATH: true},
		{name: "stale PATH executable", shadow: true},
		{name: "analyzer failure", analysisStatus: 42},
		{name: "test failure", testStatus: 1},
		{name: "current report failure", currentFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			binDir := filepath.Join(dir, "installed tools")
			gobin, gopath := binDir, ""
			if tc.useGOPATH {
				gobin = ""
				gopath = filepath.Join(dir, "first") + string(os.PathListSeparator) + filepath.Join(dir, "second")
				binDir = filepath.Join(dir, "first", "bin")
			}
			installed := filepath.Join(binDir, "go-ut-analysis")
			called := filepath.Join(dir, "called")
			template := filepath.Join(dir, "analyzer")
			if err := os.WriteFile(template, []byte("#!/bin/bash\nprintf '%s\\n' \"$0\" > \"$MOCK_ANALYSIS_CALLED\"\nif [[ $MOCK_CURRENT_FAILURE == true ]]; then : > \"$CASE_DIR/ut-report/failed/outputs/current\"; fi\nexit \"$MOCK_ANALYSIS_STATUS\"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			mock, err := os.ReadFile(filepath.Join(writeMockGo(t), "go"))
			if err != nil {
				t.Fatal(err)
			}
			script := `export MOCK_GO_COUNTER="$CASE_DIR/counter" MOCK_GO_ARGS="$CASE_DIR/args"
source ./run_ut.sh UT
UT_TEST_STATUS=$MOCK_TEST_STATUS
if [[ "$MOCK_SHADOW" == true ]]; then
 printf '#!/bin/bash\nexit 99\n' > "$CASE_DIR/optools/go-ut-analysis"
 chmod +x "$CASE_DIR/optools/go-ut-analysis"
fi
mkdir -p "$BUILD_WKSP/ut-report/failed/outputs"
printf 'previous failure\n' > "$BUILD_WKSP/ut-report/failed/outputs/stale"
cat > "$UT_REPORT" <<'EOF'
{"Action":"start","Package":"example/summary"}
{"Action":"run","Package":"example/summary","Test":"TestSummary"}
{"Action":"pause","Package":"example/summary","Test":"TestSummary"}
{"Action":"cont","Package":"example/summary","Test":"TestSummary"}
{"Action":"run","Package":"example/summary","Test":"TestSummary/slow"}
{"Action":"pass","Package":"example/summary","Test":"TestSummary/slow","Elapsed":1.5}
{"Action":"pass","Package":"example/summary","Test":"TestSummary","Elapsed":2.75}
{"Action":"run","Package":"example/summary","Test":"TestFast"}
{"Action":"pass","Package":"example/summary","Test":"TestFast","Elapsed":0.1}
{"Action":"pass","Package":"example/summary"}
EOF
printf 'prior checkpoint\n' > "$UT_CHECKPOINT"
ut_summary
[[ "$(cat "$UT_CHECKPOINT")" == $'prior checkpoint\nevent=root-cost\texample/summary\tTestSummary\t2750' ]] || exit 92
[[ ! -e "$BUILD_WKSP/ut-report/failed/outputs/stale" ]] || exit 93
[[ -n $(find "$G_WKSP" -path '*previous-failed*/failed/outputs/stale' -type f -print -quit) ]] || exit 94
`
			out, err := scheduleHarnessWithMock(t, script, string(mock),
				"MOCK_GOBIN="+gobin, "MOCK_GOPATH="+gopath, "MOCK_INSTALLED_TOOL="+installed,
				"MOCK_ANALYSIS_TEMPLATE="+template, "MOCK_ANALYSIS_CALLED="+called,
				"MOCK_ANALYSIS_STATUS="+strconv.Itoa(tc.analysisStatus), "MOCK_TEST_STATUS="+strconv.Itoa(tc.testStatus),
				"MOCK_SHADOW="+strconv.FormatBool(tc.shadow), "MOCK_CURRENT_FAILURE="+strconv.FormatBool(tc.currentFailure),
				"MOCK_GO_SUCCEED_AFTER=1", "MOCK_GO_FAILURE_STATUS=42", "MOCK_GO_BUILD_INFO=")
			if failed := tc.analysisStatus != 0 || tc.testStatus != 0 || tc.currentFailure; (err != nil) != failed {
				t.Fatalf("summary: %v\n%s", err, out)
			}
			actual, readErr := os.ReadFile(called)
			if readErr != nil || strings.TrimSpace(string(actual)) != installed {
				t.Fatalf("expected installed analyzer %q, got %q: %v\n%s", installed, actual, readErr, out)
			}
		})
	}
}

func TestUTProcessGroupSnapshot(t *testing.T) {
	processPath, err := filepath.Abs("ut_process.bash")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, snapshot, psStatus, filterStatus, want string
	}{
		{"live-leader", "42 7 S", "0", "", "0"},
		{"live-descendant", "7 42 S", "0", "", "0"},
		{"zombies-only", "42 42 Z\n7 42 Z", "0", "", "1"},
		{"unrelated-group", "7 7 S", "0", "", "1"},
		{"snapshot-failure", "", "7", "", "0"},
		{"partial-snapshot-failure", "42 42 Z", "7", "", "0"},
		{"filter-failure", "42 42 S", "0", "2", "0"},
		{"pending-termination", "42 42 S", "0", "TERM", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command("bash", "-c", `
set -o nounset
source "$1"
snapshot=$2 ps_status=$3 filter_status=$4 expected=$5
term_pending=0
trap "term_pending=1" TERM
function kill() { return 0; }
function ps() { printf '%s\n' "$snapshot"; return "$ps_status"; }
function awk() {
    if [[ "$filter_status" == TERM ]]; then
        command awk "$@"
        local status=$?
        command kill -TERM "$$"
        return "$status"
    fi
    if [[ -n "$filter_status" ]]; then return "$filter_status"; fi
    command awk "$@"
}
status=0
ut_process_group_alive 42 || status=$?
[[ "$filter_status" != TERM || "$term_pending" == 1 ]] || exit 1
[[ "$status" == "$expected" ]] || { printf 'status=%s expected=%s\n' "$status" "$expected"; exit 1; }
`, "bash", processPath, tc.snapshot, tc.psStatus, tc.filterStatus, tc.want)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("process group snapshot: %v\n%s", err, out)
			}
		})
	}
}

func TestUTProcessGroupsEscalateAfterTerm(t *testing.T) {
	t.Parallel()
	processPath, err := filepath.Abs("ut_process.bash")
	if err != nil {
		t.Fatal(err)
	}

	// Exercise the same shared cleanup primitive used by engine, plan, and
	// embedded prebuild helpers. Both groups deliberately ignore TERM; the
	// bounded KILL escalation must clear their descendants without waiting for
	// the process leader to cooperate.
	script := `
set -o nounset
test_dir=$(mktemp -d)
ready_one="$test_dir/ready-one"
ready_two="$test_dir/ready-two"
pid_one="$test_dir/pid-one"
pid_two="$test_dir/pid-two"
first=0
second=0
cleanup() {
    for pid in "$first" "$second"; do
        if [[ "$pid" =~ ^[1-9][0-9]*$ ]]; then
            kill -KILL -- "-$pid" 2>/dev/null || kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    for pid_file in "$pid_one" "$pid_two"; do
        [[ -f "$pid_file" ]] || continue
        read -r leader child < "$pid_file" || true
        for pid in "$leader" "$child"; do
            if [[ "$pid" =~ ^[1-9][0-9]*$ ]]; then kill -KILL "$pid" 2>/dev/null || true; fi
        done
    done
    wait "$first" 2>/dev/null || true
    wait "$second" 2>/dev/null || true
    rm -rf "$test_dir"
}
trap cleanup EXIT
force_count=0
function logger() {
    if [[ "$2" == *"force stopping process group"* ]]; then force_count=$((force_count + 1)); fi
}
source "$1"
(
    kill_calls=0
    function kill() { kill_calls=$((kill_calls + 1)); return 0; }
    terminate_ut_process_group 0 TERM
    ut_process_group_alive 0
    if (( kill_calls != 0 )); then
        echo "zero pid attempted process-group signaling" >&2
        exit 1
    fi
) || exit 1
set -m
bash -c 'trap "" TERM; sleep 30 & child=$!; printf "%s %s\\n" "$BASHPID" "$child" > "$2"; printf ready > "$1"; wait "$child"' bash "$ready_one" "$pid_one" &
first=$!
bash -c 'trap "" TERM; sleep 30 & child=$!; printf "%s %s\\n" "$BASHPID" "$child" > "$2"; printf ready > "$1"; wait "$child"' bash "$ready_two" "$pid_two" &
second=$!
set +m
wait_ready() {
    for attempt in {1..200}; do
        [[ -s "$1" ]] && return 0
        sleep 0.05
    done
    return 1
}
wait_ready "$ready_one" || { echo "first process did not become ready" >&2; exit 1; }
wait_ready "$ready_two" || { echo "second process did not become ready" >&2; exit 1; }
terminate_ut_process_groups 2 "$first" "$second"
wait "$first" 2>/dev/null || true
wait "$second" 2>/dev/null || true
read -r first_leader first_child < "$pid_one"
read -r second_leader second_child < "$pid_two"
if (( force_count != 2 )); then
    echo "expected KILL escalation for two groups, got $force_count" >&2
    exit 1
fi
for pid in "$first_leader" "$first_child" "$second_leader" "$second_child"; do
    gone=0
    for attempt in {1..20}; do
        if ! kill -0 "$pid" 2>/dev/null; then
            gone=1
            break
        fi
        state=$(ps -o stat= -p "$pid" 2>/dev/null | tr -d ' ')
        if [[ -z "$state" || "$state" == Z* ]]; then
            gone=1
            break
        fi
        sleep 0.05
    done
    if (( gone == 0 )); then
        echo "TERM-ignoring process descendant survived cancellation: $pid" >&2
        exit 1
    fi
done
`
	cmd := exec.Command("bash", "-c", script, "bash", processPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("process-group cancellation harness failed: %v\n%s", err, output)
	}
}

func TestAppendUTReportUsesOneAuthoritativeRepresentation(t *testing.T) {
	processPath, err := filepath.Abs("ut_process.bash")
	if err != nil {
		t.Fatal(err)
	}

	script := `
set -o nounset
source "$1"
test_dir=$(mktemp -d)
trap 'rm -rf "$test_dir"' EXIT
report="$test_dir/engine.out"
destination="$test_dir/all.out"
printf 'complete-1\ncomplete-2\n' > "$report"
printf 'stale-shard\n' > "$report.1"
: > "$report.ready"
append_ut_report "$report" "$destination"
if [[ "$(cat "$destination")" != $'complete-1\ncomplete-2' ]]; then
    echo "ready report was not selected" >&2
    exit 1
fi
: > "$destination"
rm -f "$report.ready"
printf 'partial-one\n' > "$report.1"
printf 'partial-two\n' > "$report.2"
append_ut_report "$report" "$destination"
if [[ "$(cat "$destination")" != $'partial-one\npartial-two' ]]; then
    echo "partial reports were not selected" >&2
    exit 1
fi
`
	cmd := exec.Command("bash", "-c", script, "bash", processPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("report ownership harness failed: %v\n%s", err, output)
	}
}

func TestAppendUTReportPreservesNumericShardOrder(t *testing.T) {
	processPath, err := filepath.Abs("ut_process.bash")
	if err != nil {
		t.Fatal(err)
	}

	// Plan-race recovery uses fixed-width suffixes because append_ut_report
	// consumes shard files through a lexical glob. Keep a two-digit case here
	// so shard 10 cannot silently move ahead of shard 2.
	script := `
set -o nounset
source "$1"
test_dir=$(mktemp -d)
trap 'rm -rf "$test_dir"' EXIT
report="$test_dir/plan.out"
destination="$test_dir/all.out"
expected="$test_dir/expected.out"
for (( shard = 0; shard < 12; shard++ )); do
    suffix=$(printf '%02d' "$shard")
    printf 'shard-%02d\n' "$shard" > "$report.$suffix"
    printf 'shard-%02d\n' "$shard" >> "$expected"
done
append_ut_report "$report" "$destination"
if ! cmp -s "$expected" "$destination"; then
    echo "numeric shard order was not preserved" >&2
    command cat "$destination" >&2
    exit 1
fi
`
	cmd := exec.Command("bash", "-c", script, "bash", processPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("numeric shard recovery harness failed: %v\n%s", err, output)
	}
}

func TestAppendUTReportPreservesSourcesWhenCopyIsInterrupted(t *testing.T) {
	processPath, err := filepath.Abs("ut_process.bash")
	if err != nil {
		t.Fatal(err)
	}

	// The injected cat emits one line and delivers TERM to the shell that owns
	// append_ut_report.  The helper must leave the old destination and complete
	// source untouched, then a retry must append exactly once.  Run both source
	// representations used by the consumers: the engine's ready-marked base
	// report and the plan helper's unmarked base report.
	script := `
set -o nounset
source "$1"
test_dir=$(mktemp -d)
trap 'rm -rf "$test_dir"' EXIT

interrupt_once() {
    local report=$1
    local destination=$2
    local ready=$3
    printf 'existing\n' > "$destination"
    printf 'first\nsecond\n' > "$report"
    if [[ "$ready" == 1 ]]; then : > "$report.ready"; fi

    term_pending=0
    trap 'term_pending=1' TERM
    interrupt_source="$report"
    function cat() {
        if [[ "$1" == "$interrupt_source" ]]; then
            command head -n 1 "$1"
            kill -TERM "$$"
            return 143
        fi
        command cat "$@"
    }
    append_ut_report "$report" "$destination"
    status=$?
    if (( status == 0 || term_pending == 0 )); then
        echo "interrupted transfer was not detected" >&2
        exit 1
    fi
    if [[ "$(command cat "$destination")" != $'existing' ]]; then
        echo "destination changed after interrupted transfer" >&2
        exit 1
    fi
    if [[ "$(command cat "$report")" != $'first\nsecond' ]]; then
        echo "source changed after interrupted transfer" >&2
        exit 1
    fi
    if [[ "$ready" == 1 && ! -f "$report.ready" ]]; then
        echo "ready marker was lost after interrupted transfer" >&2
        exit 1
    fi
    if compgen -G "$destination.tmp.*" > /dev/null; then
        echo "temporary destination survived interrupted transfer" >&2
        exit 1
    fi

    trap - TERM
    unset -f cat
    append_ut_report "$report" "$destination"
    if [[ "$(command cat "$destination")" != $'existing\nfirst\nsecond' ]]; then
        echo "retry did not append the source exactly once" >&2
        exit 1
    fi
    rm -f "$report" "$report.ready"
}

interrupt_once "$test_dir/engine.out" "$test_dir/engine-all.out" 1
interrupt_once "$test_dir/plan.out" "$test_dir/plan-all.out" 0

publish_after_rename() {
    local report=$1
    local destination=$2
    local ready=$3
    printf 'existing\n' > "$destination"
    printf 'first\nsecond\n' > "$report"
    if [[ "$ready" == 1 ]]; then : > "$report.ready"; fi

    term_pending=0
    trap 'term_pending=1' TERM
    function mv() {
        command mv "$@"
        local status=$?
        if (( status == 0 )); then
            # Model GNU timeout delivering group TERM after rename(2) has
            # committed but before the external mv reports its status.
            kill -TERM "$$"
            return 143
        fi
        return "$status"
    }
    append_ut_report "$report" "$destination"
    status=$?
    if (( status != 0 || term_pending == 0 )); then
        echo "post-rename interruption was not treated as committed" >&2
        exit 1
    fi
    if [[ "$(command cat "$destination")" != $'existing\nfirst\nsecond' ]]; then
        echo "post-rename destination was not published exactly once" >&2
        exit 1
    fi
    if compgen -G "$destination.tmp.*" > /dev/null; then
        echo "post-rename temporary state survived" >&2
        exit 1
    fi

    # append_ut_report does not own source cleanup; the consumer removes the
    # source only after this committed return.
    trap - TERM
    unset -f mv
    rm -f "$report" "$report.ready"
}

publish_after_rename "$test_dir/engine-after-rename.out" "$test_dir/engine-after-rename-all.out" 1
publish_after_rename "$test_dir/plan-after-rename.out" "$test_dir/plan-after-rename-all.out" 0

publish_with_cleanup_interruption() {
    local report=$1
    local destination=$2
    local ready=$3
    local before_delete=${4:-0}
    printf 'existing\n' > "$destination"
    printf 'first\nsecond\n' > "$report"
    if [[ "$ready" == 1 ]]; then : > "$report.ready"; fi

    term_pending=0
    rm_interrupted=0
    trap 'term_pending=1' TERM
    function rm() {
        if [[ "$*" == *".expected"* ]] &&
            (( before_delete == 1 && rm_interrupted == 0 )); then
            rm_interrupted=1
            # Model TERM before unlink.  The retry must perform the cleanup
            # after the pending trap has been recorded.
            kill -TERM "$$"
            return 143
        fi
        command rm "$@"
        local status=$?
        if (( status == 0 && before_delete == 0 && rm_interrupted == 0 )) &&
            [[ "$*" == *".expected"* ]]; then
            # The publication has already committed.  Model TERM after the
            # expected hard link is removed but before rm reports status.
            rm_interrupted=1
            kill -TERM "$$"
            return 143
        fi
        return "$status"
    }
    append_ut_report "$report" "$destination"
    status=$?
    if (( status != 0 || term_pending == 0 )); then
        echo "cleanup interruption changed the committed status" >&2
        exit 1
    fi
    if [[ "$(command cat "$destination")" != $'existing\nfirst\nsecond' ]]; then
        echo "cleanup interruption duplicated or lost the report" >&2
        exit 1
    fi
    if compgen -G "$destination.tmp.*" > /dev/null; then
        echo "cleanup interruption left transaction state" >&2
        exit 1
    fi

    trap - TERM
    unset -f rm
    rm -f "$report" "$report.ready"
}

publish_with_cleanup_interruption "$test_dir/engine-after-cleanup.out" "$test_dir/engine-after-cleanup-all.out" 1
publish_with_cleanup_interruption "$test_dir/plan-after-cleanup.out" "$test_dir/plan-after-cleanup-all.out" 0
publish_with_cleanup_interruption "$test_dir/engine-before-cleanup.out" "$test_dir/engine-before-cleanup-all.out" 1 1
publish_with_cleanup_interruption "$test_dir/plan-before-cleanup.out" "$test_dir/plan-before-cleanup-all.out" 0 1

link_after_creation_interruption() {
    local report=$1
    local destination=$2
    printf 'existing\n' > "$destination"
    printf 'first\nsecond\n' > "$report"

    term_pending=0
    trap 'term_pending=1' TERM
    function ln() {
        command ln "$@"
        local status=$?
        if (( status == 0 )); then
            # The hard link exists, but publication has not started.  The
            # failed transfer must remove both temporary names.
            kill -TERM "$$"
            return 143
        fi
        return "$status"
    }
    append_ut_report "$report" "$destination"
    status=$?
    if (( status == 0 || term_pending == 0 )); then
        echo "link interruption was not reported as a failed transfer" >&2
        exit 1
    fi
    if [[ "$(command cat "$destination")" != $'existing' ]]; then
        echo "link interruption changed the destination" >&2
        exit 1
    fi
    if compgen -G "$destination.tmp.*" > /dev/null; then
        echo "link interruption left transaction state" >&2
        exit 1
    fi

    trap - TERM
    unset -f ln
    rm -f "$report"
}

link_after_creation_interruption "$test_dir/engine-after-link.out" "$test_dir/engine-after-link-all.out"
`
	cmd := exec.Command("bash", "-c", script, "bash", processPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("interrupted report transfer harness failed: %v\n%s", err, output)
	}
}

func TestSummarizeUTSetupReportsCumulativePhases(t *testing.T) {
	scriptPath, err := filepath.Abs("summarize_ut_setup.py")
	if err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(t.TempDir(), "ut.json")
	report := strings.Join([]string{
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster","Output":"    MO_UT_SETUP fixture=shared-cluster phase=cluster-start duration=2s status=ready\n"}`,
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster2","Output":"    MO_UT_SETUP fixture=shared-cluster phase=cluster-start duration=500ms status=ready\n"}`,
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster3","Output":"    MO_UT_SETUP fixture=shared-cluster phase=slow-start duration=1m2.5s status=ready\n"}`,
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster4","Output":"    MO_UT_SETUP fixture=shared-cluster phase=hour-start duration=1h2m3s status=ready\n"}`,
		`null`,
		`[]`,
		`{"Action":"output","Package":"example/issues","Test":"TestIssue","Output":"    MO_UT_SETUP fixture=issue26875 phase=database-create duration=100ms status=error\n"}`,
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster5","Output":"    MO_UT_SETUP fixture=embedded-cluster cluster_id=1 pid=10 phase=cluster-construct duration=1ms status=ready\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=1 pid=10 phase=admission-acquire duration=2s status=ready wait=2s hold=2s admission_released=false\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=1 pid=10 phase=service-start duration=3s status=ready wait=2s hold=5s admission_released=false\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=1 pid=10 phase=admission-release duration=1ms status=ready wait=2s hold=5s admission_released=true\n"}`,
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster6","Output":"    MO_UT_SETUP fixture=embedded-cluster cluster_id=1 pid=11 phase=cluster-construct duration=1ms status=ready\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=1 pid=11 phase=admission-acquire duration=100ms status=ready wait=100ms hold=100ms\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=1 pid=11 phase=service-start duration=4s status=ready wait=100ms hold=4.1s\n"}`,
		"not json",
	}, "\n")
	runSummary := func(reportPath, report string) string {
		t.Helper()
		if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
			t.Fatal(err)
		}
		output, err := exec.Command("python3", scriptPath, reportPath).CombinedOutput()
		if err != nil {
			t.Fatalf("summarize setup timing: %v\n%s", err, output)
		}
		return string(output)
	}

	text := runSummary(reportPath, report)
	if !strings.Contains(text, "ignored malformed JSON lines=1 (report may be truncated by cancellation)") {
		t.Fatalf("truncated report warning missing: %s", text)
	}
	if !strings.Contains(text, "fixture=shared-cluster phase=cluster-start count=2 total=2.50s max=2.00s") {
		t.Fatalf("missing cumulative setup summary: %s", text)
	}
	if !strings.Contains(text, "fixture=shared-cluster phase=slow-start count=1 total=1.04m max=1.04m") {
		t.Fatalf("missing compound duration summary: %s", text)
	}
	if !strings.Contains(text, "fixture=shared-cluster phase=hour-start count=1 total=62.05m max=62.05m") {
		t.Fatalf("missing hour duration summary: %s", text)
	}
	if !strings.Contains(text, "slow phase fixture=shared-cluster phase=hour-start duration=62.05m status=ready package=example/cluster test=TestCluster4 pid=? cluster=?") {
		t.Fatalf("slow phase owner missing: %s", text)
	}
	if count := strings.Count(text, "[ut_setup] slow phase "); count != 5 {
		t.Fatalf("slow phase output is not bounded to five records: got %d: %s", count, text)
	}
	if !strings.Contains(text, "fixture=issue26875 phase=database-create count=1 total=100.00ms max=100.00ms errors=1") {
		t.Fatalf("missing setup error summary: %s", text)
	}
	if !strings.Contains(text, "embedded-cluster diagnosis: clusters=2 admission_wait(total=2.10s max=2.00s) service_start(total=7.00s max=4.00s) admission_hold_observed_max=5.00s admission_unreleased_observed=1 admission_release_evidence=partial slowest_completed_admission_waits=2.00s:example/cluster:TestCluster5 pid=10 cluster=1,100.00ms:example/cluster:TestCluster6 pid=11 cluster=1") {
		t.Fatalf("missing embedded cluster diagnosis: %s", text)
	}

	// Reusing a cluster object after a successful Close creates a new
	// admission lease with the same (pid, cluster_id).  The old release must
	// not make the second, still-active lease look released.
	reacquired := strings.Join([]string{
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster","Output":"    MO_UT_SETUP fixture=embedded-cluster cluster_id=7 pid=20 phase=admission-acquire duration=2s status=ready wait=2s hold=2s admission_released=false\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=7 pid=20 phase=admission-release duration=1ms status=ready wait=2s hold=2s admission_released=true\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=7 pid=20 phase=admission-acquire duration=3s status=ready wait=3s hold=3s admission_released=false\n"}`,
	}, "\n")
	text = runSummary(filepath.Join(t.TempDir(), "reacquired.json"), reacquired)
	if !strings.Contains(text, "embedded-cluster diagnosis: clusters=1 admission_wait(total=5.00s max=3.00s) admission_hold_observed_max=3.00s admission_unreleased_observed=1 admission_release_evidence=partial") {
		t.Fatalf("reacquired lease was not reported as active: %s", text)
	}

	// Once that second lease is released, the current state must converge back
	// to zero rather than retaining a stale unreleased generation.
	released := strings.Join([]string{
		`{"Action":"output","Package":"example/cluster","Test":"TestCluster","Output":"    MO_UT_SETUP fixture=embedded-cluster cluster_id=7 pid=20 phase=admission-acquire duration=2s status=ready wait=2s hold=2s admission_released=false\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=7 pid=20 phase=admission-release duration=1ms status=ready wait=2s hold=2s admission_released=true\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=7 pid=20 phase=admission-acquire duration=3s status=ready wait=3s hold=3s admission_released=false\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=7 pid=20 phase=admission-release duration=1ms status=ready wait=3s hold=3s admission_released=true\n"}`,
	}, "\n")
	text = runSummary(filepath.Join(t.TempDir(), "released.json"), released)
	if !strings.Contains(text, "embedded-cluster diagnosis: clusters=1 admission_wait(total=5.00s max=3.00s) admission_hold_observed_max=3.00s admission_unreleased_observed=0 admission_release_evidence=complete") {
		t.Fatalf("reacquired lease was not accounted for: %s", text)
	}

	// A release record can survive while its acquire record is truncated.  The
	// real release event carries hold metadata, so this must remain unknown/
	// partial rather than being promoted to a completed lease.
	releaseOnly := strings.Join([]string{
		`{"Action":"output","Package":"example/cluster","Test":"TestReleaseOnly","Output":"    MO_UT_SETUP fixture=embedded-cluster cluster_id=8 pid=21 phase=admission-release duration=1ms status=ready wait=2s hold=2s admission_released=true\n"}`,
	}, "\n")
	text = runSummary(filepath.Join(t.TempDir(), "release-only.json"), releaseOnly)
	if !strings.Contains(text, "embedded-cluster diagnosis: clusters=1 admission_hold_observed_max=2.00s admission_unreleased_observed=1 admission_release_evidence=partial") {
		t.Fatalf("release-only record was promoted to complete: %s", text)
	}

	// A hold followed by a release is equally insufficient when the matching
	// acquire event is absent from the captured prefix/suffix.
	holdThenRelease := strings.Join([]string{
		`{"Action":"output","Package":"example/cluster","Test":"TestHoldThenRelease","Output":"    MO_UT_SETUP fixture=embedded-cluster cluster_id=9 pid=22 phase=service-start duration=3s status=ready hold=3s admission_released=false\n    MO_UT_SETUP fixture=embedded-cluster cluster_id=9 pid=22 phase=admission-release duration=1ms status=ready hold=3s admission_released=true\n"}`,
	}, "\n")
	text = runSummary(filepath.Join(t.TempDir(), "hold-then-release.json"), holdThenRelease)
	if !strings.Contains(text, "embedded-cluster diagnosis: clusters=1 service_start(total=3.00s max=3.00s) admission_hold_observed_max=3.00s admission_unreleased_observed=1 admission_release_evidence=partial") {
		t.Fatalf("hold-then-release record was promoted to complete: %s", text)
	}
}

func TestSummarizeUTSlowCasesReportsCompletedPrefix(t *testing.T) {
	scriptPath, err := filepath.Abs("summarize_ut_slow_cases.py")
	if err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(t.TempDir(), "ut.json")
	report := strings.Join([]string{
		`{"Time":"2026-09-10T01:00:00Z","Action":"start","Package":"example/slow"}`,
		`{"Time":"2026-09-10T01:00:01Z","Action":"run","Package":"example/slow","Test":"TestSlow"}`,
		`{"Time":"2026-09-10T01:00:04Z","Action":"pass","Package":"example/slow","Test":"TestSlow","Elapsed":3.5}`,
		`{"Time":"2026-09-10T01:00:05Z","Action":"run","Package":"example/slow","Test":"TestActive"}`,
		`{"Time":"2026-09-10T01:00:06Z","Action":"pass","Package":"example/slow","Elapsed":6.0}`,
		`not json`,
	}, "\n")
	reportBytes := append([]byte(report), '\n', 0xff, '\n')
	if err := os.WriteFile(reportPath, reportBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	output, err := exec.Command("python3", scriptPath, reportPath).CombinedOutput()
	if err != nil {
		t.Fatalf("summarize slow UT cases: %v\n%s", err, output)
	}
	text := string(output)
	if !strings.Contains(text, "[slow_ut_cases] elapsed=3.50s result=pass package=example/slow test=TestSlow") {
		t.Fatalf("completed case missing: %s", text)
	}
	if strings.Contains(text, "TestActive") {
		t.Fatalf("incomplete case was reported as completed: %s", text)
	}
	if !strings.Contains(text, "[slow_ut_cases] elapsed=6.00s result=pass package=example/slow ended=2026-09-10T01:00:06+00:00") {
		t.Fatalf("completed package missing: %s", text)
	}
	if !strings.Contains(text, "ignored malformed JSON lines=2") {
		t.Fatalf("truncated report warning missing: %s", text)
	}
}

func writeScopeFixture(t *testing.T, root, name, contents string) {
	t.Helper()

	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(contents), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestListEmbeddedClusterTestPackagesFollowsTransitiveTestDeps(t *testing.T) {
	toolsPath, err := filepath.Abs("ut_tools.bash")
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	fixtures := map[string]string{
		"go.mod": `module example.com/cluster-scope

go 1.24
`,
		"pkg/embed/embed.go": `package embed

import _ "example.com/cluster-scope/pkg/service"

const Enabled = true
`,
		"pkg/embed/embed_test.go": `package embed

import "testing"

func TestEmbed(t *testing.T) {}
`,
		// This forces Go to recompile embed for service.test. Its dependency
		// name now contains a test suffix instead of the bare import path.
		"pkg/service/service.go":      "package service",
		"pkg/service/service_test.go": "package service",
		"pkg/service/external_test.go": `package service_test

import _ "example.com/cluster-scope/pkg/embed"
`,
		"pkg/helper/helper.go": `package helper

import "example.com/cluster-scope/pkg/embed"

var Enabled = embed.Enabled
`,
		"pkg/owner/owner.go": `package owner
`,
		"pkg/owner/owner_test.go": `package owner

import (
	_ "example.com/cluster-scope/pkg/helper"
	"testing"
)

func TestOwner(t *testing.T) {}
`,
		"pkg/light/light.go": `package light
`,
		"pkg/light/light_test.go": `package light

import "testing"

func TestLight(t *testing.T) {}
`,
	}
	for name, contents := range fixtures {
		writeScopeFixture(t, root, name, contents)
	}

	cmd := exec.Command("bash", "-c",
		`source "$1"; discover_ut_packages "" ./... && echo "$cluster_test_scope"`,
		"bash", toolsPath)
	cmd.Dir = root
	cmd.Env = append(os.Environ(),
		"GOWORK=off",
		"GOFLAGS=-mod=readonly",
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("discover embedded cluster packages: %v\n%s", err, output)
	}

	expected := strings.Join([]string{
		"example.com/cluster-scope/pkg/embed",
		"example.com/cluster-scope/pkg/owner",
		"example.com/cluster-scope/pkg/service",
	}, "\n")
	if actual := strings.TrimSpace(string(output)); actual != expected {
		t.Fatalf("unexpected embedded cluster packages:\n%s\nexpected:\n%s", actual, expected)
	}

	cmd = exec.Command("bash", "-c",
		`source "$1"; discover_ut_packages "" ./pkg/owner ./pkg/light && echo "$cluster_test_scope"`,
		"bash", toolsPath)
	cmd.Dir = root
	cmd.Env = append(os.Environ(),
		"GOWORK=off",
		"GOFLAGS=-mod=readonly",
	)
	output, err = cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("discover partial embedded cluster scope: %v\n%s", err, output)
	}
	if actual := strings.TrimSpace(string(output)); actual != "example.com/cluster-scope/pkg/owner" {
		t.Fatalf("partial scope included an unrequested package: %s", actual)
	}

	// Resolving test imports is mandatory even when the first query
	// successfully loads every production package in the scope.
	writeScopeFixture(t, root, "pkg/helper/helper.go", "package helper\nimport _ \"example.com/cluster-scope/missing\"")
	cmd = exec.Command("bash", "-c", `source "$1"; discover_ut_packages "" ./pkg/owner`, "bash", toolsPath)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	if output, err = cmd.CombinedOutput(); err == nil || !strings.Contains(string(output), "cluster-scope/missing") {
		t.Fatalf("missing test dependency was not reported: %v\n%s", err, output)
	}
}

func TestListEmbeddedClusterTestPackagesPreservesGoListFailure(t *testing.T) {
	toolsPath, err := filepath.Abs("ut_tools.bash")
	if err != nil {
		t.Fatal(err)
	}
	counter := filepath.Join(t.TempDir(), "attempts")
	arguments := filepath.Join(t.TempDir(), "arguments")
	mockGoDir := writeMockGo(t)
	cmd := exec.Command("bash", "-c",
		`source "$1"; discover_ut_packages "" ./... && echo "$cluster_test_scope"`,
		"bash", toolsPath)
	cmd.Env = append(os.Environ(),
		"PATH="+mockGoDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"MOCK_GO_COUNTER="+counter,
		"MOCK_GO_ARGS="+arguments,
		"MOCK_GO_SUCCEED_AFTER=2",
		"MOCK_GO_FAILURE_STATUS=42",
	)
	output, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected go list failure, got success: %s", output)
	}
	exitError, ok := err.(*exec.ExitError)
	if !ok {
		t.Fatalf("unexpected command error: %v", err)
	}
	if exitError.ExitCode() != 42 {
		t.Fatalf("expected status 42, got %d: %s", exitError.ExitCode(), output)
	}
	attempts, err := os.ReadFile(counter)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(attempts)) != "1" {
		t.Fatalf("expected one go list attempt, got %q", attempts)
	}
}

func runUTToolsBash(t *testing.T, script string, env ...string) ([]byte, int) {
	t.Helper()

	toolsPath, err := filepath.Abs("ut_tools.bash")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-c", script, "bash", toolsPath)
	cmd.Env = append(os.Environ(), env...)
	output, err := cmd.CombinedOutput()
	if err == nil {
		return output, 0
	}
	if exitError, ok := err.(*exec.ExitError); ok {
		return output, exitError.ExitCode()
	}
	t.Fatalf("run UT tools bash: %v", err)
	return nil, 0
}

func TestUTShardStagesFormCompleteDisjointMap(t *testing.T) {
	script := `source "$1"
for shard in all light issues embedded heavy-plan; do
    stages=$(list_ut_shard_stages "${shard}") || exit $?
    printf '%s=' "${shard}"
    printf '%s\n' "${stages}" | paste -sd, -
done
for shard in light issues embedded heavy-plan; do
    UT_SHARD=${shard}
    for stage in light hnsw serial embedded heavy plan; do
        if should_run_ut_stage "${stage}"; then
            printf '%s:%s\n' "${shard}" "${stage}"
        else
            status=$?
            if (( status != 1 )); then exit "${status}"; fi
        fi
    done
done`
	output, status := runUTToolsBash(t, script)
	if status != 0 {
		t.Fatalf("shard map failed with status %d: %s", status, output)
	}

	expected := `all=light,hnsw,serial,embedded,heavy,plan
light=light,hnsw
issues=serial
embedded=embedded
heavy-plan=heavy,plan
light:light
light:hnsw
issues:serial
embedded:embedded
heavy-plan:heavy
heavy-plan:plan`
	if actual := strings.TrimSpace(string(output)); actual != expected {
		t.Fatalf("unexpected shard map:\n%s\nexpected:\n%s", actual, expected)
	}
}

func TestUTShardStagesRejectUnknownValues(t *testing.T) {
	tests := []struct {
		name   string
		script string
	}{
		{name: "shard", script: `source "$1"; list_ut_shard_stages unknown`},
		{name: "stage", script: `source "$1"; UT_SHARD=all; UT_SHARD_ROUTING_ERROR=0; should_run_ut_stage unknown; status=$?; (( UT_SHARD_ROUTING_ERROR == 1 )) || exit 3; exit "${status}"`},
		{name: "selected shard", script: `source "$1"; UT_SHARD=unknown; UT_SHARD_ROUTING_ERROR=0; should_run_ut_stage light; status=$?; (( UT_SHARD_ROUTING_ERROR == 1 )) || exit 3; exit "${status}"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			output, status := runUTToolsBash(t, test.script)
			if status != 2 {
				t.Fatalf("expected status 2, got %d: %s", status, output)
			}
		})
	}
}

func TestValidateCompletePartition(t *testing.T) {
	tests := []struct {
		name       string
		expected   string
		groups     []string
		wantStatus int
		wantError  string
	}{
		{name: "complete", groups: []string{"a", "b\nc"}},
		{name: "duplicate expected", expected: "a\nb\nb\nc", groups: []string{"a", "b\nc"}, wantStatus: 1, wantError: "UT package occurs 2 times in expected scope: b"},
		{name: "missing", groups: []string{"a", "b"}, wantStatus: 1, wantError: "Missing UT package from partition: c"},
		{name: "duplicate", groups: []string{"a\nb", "b\nc"}, wantStatus: 1, wantError: "UT package occurs 2 times in partition: b"},
		{name: "unexpected", groups: []string{"a\nb", "c\nd"}, wantStatus: 1, wantError: "Unexpected UT package in partition: d"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			expected := test.expected
			if expected == "" {
				expected = "a\nb\nc"
			}
			script := `source "$1"; validate_complete_partition "UT package" "${EXPECTED}" "${GROUP_ONE}" "${GROUP_TWO}"`
			output, status := runUTToolsBash(t, script,
				"EXPECTED="+expected,
				"GROUP_ONE="+test.groups[0],
				"GROUP_TWO="+test.groups[1],
			)
			if status != test.wantStatus {
				t.Fatalf("expected status %d, got %d: %s", test.wantStatus, status, output)
			}
			if test.wantError != "" && !strings.Contains(string(output), test.wantError) {
				t.Fatalf("missing error %q in output: %s", test.wantError, output)
			}
		})
	}
}
