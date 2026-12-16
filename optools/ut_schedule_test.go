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
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func scheduleHarnessMock() string {
	return `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ -n "${EXPECTED_HEAVY_PARALLEL:-}" ]]; then
 case " $* " in
  *" -p ${EXPECTED_HEAVY_PARALLEL} "*) ;;
  *) printf 'unexpected heavy parallelism: %s\n' "$*" >&2; exit 94 ;;
 esac
fi
if [[ "$1" == test && -n "${EXPECTED_LIGHT_PARALLEL:-}" && "$*" == *pkg/light-package* ]]; then
 case " $* " in
  *" -p ${EXPECTED_LIGHT_PARALLEL} "*) ;;
  *) printf 'unexpected light parallelism: %s\n' "$*" >&2; exit 96 ;;
 esac
fi
if [[ "${EXPECT_ENGINE_BEFORE_HEAVY:-}" == 1 && "$1" == test && "$*" == *" -json "* && "$*" == *" -race "* ]]; then
 [[ -e "$CASE_DIR/engine-joined" ]] || { printf 'heavy started before engine join\n' >&2; exit 95; }
fi
# The real env/go command must preserve both events around the report merge.
printf 'heavy-start\n'
printf started > "$CASE_DIR/heavy-started"
if [[ "$EXPECT_OVERLAP" == 1 ]]; then
 while [[ ! -e "$CASE_DIR/plan-started" ]]; do sleep 0.01; done
fi
printf 'heavy-end\n'
touch "$CASE_DIR/heavy-finished"
exit "$HEAVY_STATUS"
`
}

// Scheduling cases may run in parallel: each harness owns its directory,
// environment and child processes. Cases using t.Setenv stay serial.
// Source the real runner in a private repository layout. Its startup clears
// diagnostics, so sourcing it in the actual checkout would corrupt another UT.
func scheduleHarness(t *testing.T, script string, variables ...string) ([]byte, error) {
	return scheduleHarnessWithMock(t, script, scheduleHarnessMock(), variables...)
}

func scheduleHarnessWithDefaultMockTransform(t *testing.T, script string, transform func(string) string, variables ...string) ([]byte, error) {
	return scheduleHarnessWithMockTransform(t, script, scheduleHarnessMock(), transform, variables...)
}

func scheduleHarnessWithMock(t *testing.T, script, mock string, variables ...string) ([]byte, error) {
	return scheduleHarnessWithMockTransform(t, script, mock, nil, variables...)
}

// Assign in the caller: a command-substitution wrapper would identify its
// subshell instead. The exec fallback also works with system Bash 3.2.
const scheduleFixturePID = `function fixture_self_pid() {
 if [[ -n "${BASHPID:-}" ]]; then
  printf -v "$1" '%s' "$BASHPID"
 else
  printf -v "$1" '%s' "$(exec /bin/sh -c 'printf "%s" "$PPID"')"
 fi
}
`

func scheduleHarnessWithMockTransform(t *testing.T, script, mock string, transform func(string) string, variables ...string) ([]byte, error) {
	t.Helper()
	return scheduleHarnessWithMockTimeout(t, 15*time.Second, script, mock, transform, variables...)
}

func scheduleHarnessWithMockTimeout(t *testing.T, timeout time.Duration, script, mock string, transform func(string) string, variables ...string) ([]byte, error) {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatal(err)
	}
	script = scheduleFixturePID + script
	mock = strings.Replace(mock, "#!/bin/bash\n", "#!"+bash+"\n"+scheduleFixturePID, 1)
	root := t.TempDir()
	dir := filepath.Join(root, "optools")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"run_ut.sh", "utilities.sh", "ut_tools.bash", "ut_process.bash", "ut_link_gate.sh", "active_ut_cases.awk", "active_ut_incremental.py", "summarize_ut_slow_cases.py", "validate_ut_report.py"} {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if name == "run_ut.sh" {
			text := string(data)
			index := strings.Index(text, "if [[ 'SCA' == $TEST_TYPE ]]; then")
			if index < 0 {
				t.Fatal("missing runner dispatch")
			}
			text = text[:index]
			if transform != nil {
				text = transform(text)
			}
			data = []byte(text)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "go"), []byte(mock), 0755); err != nil {
		t.Fatal(err)
	}
	// The scheduler fixture has no repository package tree, so it cannot run
	// the real dependency bootstrap. Simulate only the already-prepared
	// pyarrow probe and pass every other Python invocation to the host
	// interpreter so the existing report/heartbeat helpers keep their coverage.
	python3, err := exec.LookPath("python3")
	if err != nil {
		python3 = ""
	}
	pythonStub := `#!/bin/bash
if [[ "$#" == 2 && "$1" == -c && "$2" == "import pyarrow" ]]; then
  exit 0
fi
if [[ -n "${MATRIXONE_TEST_REAL_PYTHON3:-}" ]]; then
  exec "${MATRIXONE_TEST_REAL_PYTHON3}" "$@"
fi
echo "python3 is unavailable in the scheduler harness" >&2
exit 127
`
	if err := os.WriteFile(filepath.Join(dir, "python3"), []byte(pythonStub), 0755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bash, "-c", script)
	cmd.Dir = dir
	// Start each fixture from the runner's defaults and its own explicit overrides.
	for _, value := range os.Environ() {
		key, _, _ := strings.Cut(value, "=")
		if strings.HasPrefix(key, "UT_") {
			continue
		}
		switch key {
		case "HEAVY_RACE_PARALLEL", "PLAN_RACE_PARALLEL", "PLAN_RACE_SHARDS", "MO_TEST_CLUSTER_ADMISSION_POOL_SIZE":
			continue
		}
		cmd.Env = append(cmd.Env, value)
	}
	cmd.Env = append(cmd.Env, "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "UT_WORKDIR="+root, "CASE_DIR="+root, "UT_LINK_PARALLEL=0", "GOFLAGS=")
	if python3 != "" {
		cmd.Env = append(cmd.Env, "MATRIXONE_TEST_REAL_PYTHON3="+python3)
	}
	cmd.Env = append(cmd.Env, variables...)
	out, err, diagnostic := runScheduleHarnessCommand(ctx, cmd, root)
	if diagnostic != "" {
		t.Log(diagnostic)
	}
	if ctx.Err() != nil {
		t.Fatalf("runner harness timed out: %v\n%s\n%s", err, out, diagnostic)
	}
	return out, err
}

func TestRunUTPreservesInheritedLibraryPath(t *testing.T) {
	for _, inherited := range []string{"", "/toolcache/python/lib"} {
		name := "empty"
		if inherited != "" {
			name = "prepared-python"
		}
		t.Run(name, func(t *testing.T) {
			script := `inherited="$LD_LIBRARY_PATH"
source ./run_ut.sh UT
expected="$BUILD_WKSP/thirdparties/install/lib:$BUILD_WKSP/cgo/xcall${inherited:+:$inherited}"
actual=$(bash -c 'printf "%s" "$LD_LIBRARY_PATH"')
if [[ "$actual" != "$expected" ]]; then
    printf 'child library path: got %s, want %s\n' "$actual" "$expected"
    exit 1
fi
`
			if out, err := scheduleHarnessWithMock(t, script, "", "LD_LIBRARY_PATH="+inherited); err != nil {
				t.Fatalf("inherited library path: %v\n%s", err, out)
			}
		})
	}
}

func TestRunUTPreparesPythonDependenciesForWorkerShards(t *testing.T) {
	for _, tc := range []struct {
		shard string
		want  string
	}{
		{"all", "1"}, {"light", "1"}, {"embedded", "1"}, {"issues", "0"}, {"heavy-plan", "0"},
	} {
		t.Run(tc.shard, func(t *testing.T) {
			script := `source ./run_ut.sh UT
UT_SHARD="$SHARD"
prepared=0
function logger() { :; }
function prepare_python_udf_dependencies() { (( prepared += 1 )); return 0; }
function go() {
 if [[ "$*" == "clean -testcache" ]]; then
  [[ "$prepared" == "$WANT_PREPARE" ]] || exit 90
  printf 'python preparation checked\n'
  exit 0
 fi
 exit 91
}
run_tests
exit 92`
			out, err := scheduleHarnessWithMock(t, script, "#!/bin/bash\nexit 93\n",
				"SHARD="+tc.shard, "WANT_PREPARE="+tc.want)
			if err != nil || !strings.Contains(string(out), "python preparation checked") {
				t.Fatalf("shard %s did not reach the cache boundary with expected Python setup: %v\n%s", tc.shard, err, out)
			}
		})
	}
}

func TestMakeUTProcessPoolConfiguration(t *testing.T) {
	t.Parallel()
	workflowData, err := os.ReadFile("../.github/workflows/entrypoint.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			With struct {
				Parallel int `yaml:"ut_parallel"`
			} `yaml:"with"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(workflowData, &workflow); err != nil {
		t.Fatal(err)
	}
	ciParallel := workflow.Jobs["matrixone-ci"].With.Parallel
	if ciParallel <= 0 {
		t.Fatal("CI workflow must supply a positive UT parallel budget")
	}
	ciPlanParallel := "1"
	if ciParallel == 8 {
		ciPlanParallel = "4"
	}

	// CI uses a detached, untagged shallow checkout. Reproduce its real Git
	// diagnostics without cloning a repository or changing this worktree.
	gitDir := filepath.Join(t.TempDir(), "git")
	gitEnv := append(os.Environ(), "GIT_DIR="+gitDir,
		"GIT_AUTHOR_NAME=UT", "GIT_AUTHOR_EMAIL=ut@example.invalid",
		"GIT_COMMITTER_NAME=UT", "GIT_COMMITTER_EMAIL=ut@example.invalid")
	git := func(input string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Env = gitEnv
		cmd.Stdin = strings.NewReader(input)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("Git fixture %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("", "init", "--bare", "--quiet", gitDir)
	tree := git("", "mktree")
	commit := git("UT fixture\n", "commit-tree", tree)
	for _, name := range []string{"HEAD", "shallow"} {
		if err := os.WriteFile(filepath.Join(gitDir, name), []byte(commit+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, want      string
		embeddedBatches string
		planParallel    string
		args            []string
		accepted        bool
		validationError string
	}{
		{name: "embedded-batches-rollback", args: []string{"UT_EMBEDDED_BATCHES=1"}, want: "8 2 2 0", embeddedBatches: "1", accepted: true},
		{name: "embedded-batches-invalid", args: []string{"UT_EMBEDDED_BATCHES=8"}, want: "8 2 2 0", embeddedBatches: "8", validationError: "UT_EMBEDDED_BATCHES must be"},
		{name: "bounded-issues-default", want: "8 2 2 0", accepted: true},
		{name: "ci-issues-budget", args: []string{"UT_PARALLEL=" + strconv.Itoa(ciParallel)}, want: "8 4 4 0", planParallel: ciPlanParallel, accepted: true},
		{name: "eight-core-linux-default", args: []string{"UT_PARALLEL=8"}, want: "8 4 4 0", planParallel: "4", accepted: true},
		{name: "eight-core-one-heavy-slot", args: []string{"UT_PARALLEL=8", "HEAVY_RACE_PARALLEL=1"}, want: "8 4 4 0", planParallel: "1", accepted: true},
		{name: "eight-core-explicit-plan-overrides-heavy-slot", args: []string{"UT_PARALLEL=8", "HEAVY_RACE_PARALLEL=1", "PLAN_RACE_PARALLEL=2"}, want: "8 4 4 0", planParallel: "2", accepted: true},
		{name: "eight-core-one-plan-shard", args: []string{"UT_PARALLEL=8", "PLAN_RACE_SHARDS=1"}, want: "8 4 4 0", planParallel: "1", accepted: true},
		{name: "eight-core-explicit-plan-overrides-shard", args: []string{"UT_PARALLEL=8", "PLAN_RACE_SHARDS=1", "PLAN_RACE_PARALLEL=2"}, want: "8 4 4 0", planParallel: "2", accepted: true},
		{name: "nine-core-linux-unmeasured", args: []string{"UT_PARALLEL=9"}, want: "8 4 4 0", accepted: true},
		{name: "seven-core-linux-default", args: []string{"UT_PARALLEL=7"}, want: "8 2 2 0", accepted: true},
		{name: "eight-core-darwin-default", args: []string{"UNAME_S=darwin", "UT_PARALLEL=8"}, want: "8 2 2 0", accepted: true},
		{name: "explicit-three-issues-workers", args: []string{"UT_ISSUES_BATCH_PARALLEL=3"}, want: "8 3 2 0", accepted: true},
		{name: "explicit-four-issues-workers", args: []string{"UT_ISSUES_BATCH_PARALLEL=4"}, want: "8 4 2 0", accepted: true},
		{name: "issues-parallel-above-cap", args: []string{"UT_ISSUES_BATCH_PARALLEL=5"}, want: "8 5 1 1", validationError: "UT_ISSUES_BATCH_PARALLEL must be"},
		{name: "darwin-default", args: []string{"UNAME_S=darwin"}, want: "8 2 2 0", accepted: true},
		{name: "explicit-issues-pool", args: []string{"UT_ISSUES_BATCH_PARALLEL=2"}, want: "8 2 2 0", accepted: true},
		{name: "explicit-three-embedded-workers", args: []string{"UT_EMBEDDED_PACKAGE_PARALLEL=3"}, want: "8 2 3 0", accepted: true},
		{name: "explicit-four-embedded-workers", args: []string{"UT_EMBEDDED_PACKAGE_PARALLEL=4"}, want: "8 2 4 0", accepted: true},
		{name: "embedded-parallel-above-cap", args: []string{"UT_EMBEDDED_PACKAGE_PARALLEL=5"}, want: "8 2 5 0", validationError: "UT_EMBEDDED_PACKAGE_PARALLEL must be"},
		{name: "embedded-pool-serial-rollback", args: []string{"UT_EMBEDDED_PACKAGE_PARALLEL=1"}, want: "8 2 1 0", accepted: true},
		{name: "issues-serial-embedded-rollback", args: []string{"UT_ISSUES_BATCH_PARALLEL=1"}, want: "8 1 1 1", accepted: true},
		{name: "prebuild-explicit-opt-in", args: []string{"UT_PREBUILD_EMBEDDED=1"}, want: "8 2 2 1", accepted: true},
		{name: "prebuild-explicit-disable", args: []string{"UT_ISSUES_BATCHES=4", "UT_PREBUILD_EMBEDDED=0"}, want: "4 1 1 0", accepted: true},
		{name: "four-batch-rollback", args: []string{"UT_ISSUES_BATCHES=4"}, want: "4 1 1 1", accepted: true},
		{name: "single-batch-rollback", args: []string{"UT_ISSUES_BATCHES=1"}, want: "1 1 1 1", accepted: true},
		{name: "pool-opt-in", args: []string{"UT_ISSUES_BATCH_PARALLEL=2", "UT_EMBEDDED_PACKAGE_PARALLEL=2"}, want: "8 2 2 0", accepted: true},
		{name: "invalid-single-batch-pool", args: []string{"UT_ISSUES_BATCHES=1", "UT_ISSUES_BATCH_PARALLEL=2"}, want: "1 2 1 1", validationError: "UT_ISSUES_BATCH_PARALLEL must be"},
		{name: "issues-parallel-overflow", args: []string{"UT_ISSUES_BATCH_PARALLEL=18446744073709551618"}, want: "8 18446744073709551618 1 1", validationError: "UT_ISSUES_BATCH_PARALLEL must be"},
		{name: "embedded-parallel-overflow", args: []string{"UT_EMBEDDED_PACKAGE_PARALLEL=18446744073709551618"}, want: "8 2 18446744073709551618 0", validationError: "UT_EMBEDDED_PACKAGE_PARALLEL must be"},
		{name: "explicit-plan-two-worker-opt-in", args: []string{"UT_PARALLEL=8", "PLAN_RACE_PARALLEL=2"}, want: "8 4 4 0", planParallel: "2", accepted: true},
		{name: "explicit-plan-serial-rollback", args: []string{"UT_PARALLEL=8", "PLAN_RACE_PARALLEL=1"}, want: "8 4 4 0", planParallel: "1", accepted: true},
		{name: "explicit-plan-two-on-small-budget", args: []string{"UT_PARALLEL=7", "PLAN_RACE_PARALLEL=2"}, want: "8 2 2 0", planParallel: "2", accepted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.embeddedBatches == "" {
				tc.embeddedBatches = "4"
			}
			if tc.planParallel == "" {
				tc.planParallel = "1"
			}
			tc.want += " " + tc.embeddedBatches + " " + tc.planParallel
			args := append([]string{"--no-print-directory", "-s", "-f", "Makefile", "-f", "-", "print-ut-pool-config", "UNAME_S=linux"}, tc.args...)
			cmd := exec.CommandContext(t.Context(), "make", args...)
			cmd.Dir = ".."
			cmd.Stdin = strings.NewReader(".PHONY: print-ut-pool-config\nprint-ut-pool-config:\n\t@printf '%s %s %s %s %s %s\\n' \"$$UT_ISSUES_BATCHES\" \"$$UT_ISSUES_BATCH_PARALLEL\" \"$$UT_EMBEDDED_PACKAGE_PARALLEL\" \"$$UT_PREBUILD_EMBEDDED\" \"$$UT_EMBEDDED_BATCHES\" \"$$PLAN_RACE_PARALLEL\"\n")
			// Test Make's defaults, not the enclosing UT's scheduling overrides.
			// Always model the eight-task CI parent, even in focused local runs.
			for _, value := range append(os.Environ(), "UT_PARALLEL=8") {
				key, _, _ := strings.Cut(value, "=")
				switch key {
				case "UT_PARALLEL", "UT_EMBEDDED_BATCHES", "UT_ISSUES_BATCHES", "UT_ISSUES_BATCH_PARALLEL", "UT_EMBEDDED_PACKAGE_PARALLEL", "UT_PREBUILD_EMBEDDED", "HEAVY_RACE_PARALLEL", "PLAN_RACE_PARALLEL", "PLAN_RACE_SHARDS", "MAKEFLAGS", "MFLAGS", "MAKEOVERRIDES", "GIT_DIR", "GIT_WORK_TREE":
					continue
				}
				cmd.Env = append(cmd.Env, value)
			}
			cmd.Env = append(cmd.Env, "GIT_DIR="+gitDir)
			var diagnostics bytes.Buffer
			cmd.Stderr = &diagnostics
			out, err := cmd.Output()
			if err != nil || strings.TrimSpace(string(out)) != tc.want {
				t.Fatalf("Make config: want %q, got %q: %v\nstderr: %s", tc.want, out, err, &diagnostics)
			}
			if diagnostics.Len() == 0 {
				t.Fatal("detached untagged checkout did not produce its expected version diagnostic")
			}
			values := strings.Fields(string(out))
			script := `source ./run_ut.sh UT
# These cases do not override shards: each requested process gets one generation.
[[ "$PLAN_RACE_SHARDS" == "$PLAN_RACE_PARALLEL" ]] || exit 93
function logger() { printf '%s\n' "$*" >> "$CASE_DIR/validation-log"; }
# Stop at the existing post-validation boundary, before cache/native work.
function mark_ut_stage() {
 if [[ "$1" == prepare && "$3" == start ]]; then
  [[ "$EXPECT_ACCEPTED" == true ]] || exit 90
  exit 0
 fi
}
run_tests
[[ "$EXPECT_ACCEPTED" == false && "$UT_TEST_STATUS" == 1 ]] || exit 91
grep -Fq "$EXPECT_VALIDATION_ERROR" "$CASE_DIR/validation-log" || exit 92
`
			out, err = scheduleHarness(t, script,
				"UT_ISSUES_BATCHES="+values[0], "UT_ISSUES_BATCH_PARALLEL="+values[1],
				"UT_EMBEDDED_BATCHES="+values[4], "UT_EMBEDDED_PACKAGE_PARALLEL="+values[2], "UT_PREBUILD_EMBEDDED="+values[3], "EXPECT_ACCEPTED="+strconv.FormatBool(tc.accepted),
				"PLAN_RACE_PARALLEL="+values[5], "EXPECT_VALIDATION_ERROR="+tc.validationError)
			if err != nil {
				t.Fatalf("runner config: %v\n%s", err, out)
			}
		})
	}
	for _, batches := range []string{"1", "4", "8"} {
		t.Run("direct-unset-defaults/batches="+batches, func(t *testing.T) {
			script := `unset UT_ISSUES_BATCH_PARALLEL UT_EMBEDDED_PACKAGE_PARALLEL
UT_ISSUES_BATCHES="$BATCHES"
source ./run_ut.sh UT
[[ "$UT_ISSUES_BATCH_PARALLEL $UT_EMBEDDED_PACKAGE_PARALLEL" == "1 1" ]]
`
			out, err := scheduleHarness(t, script, "BATCHES="+batches)
			if err != nil {
				t.Fatalf("direct runner defaults: %v\n%s", err, out)
			}
		})
	}

}

func TestResolveCgroupMemoryBoundary(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, limitFile, rootLimit, parentLimit, leafLimit, wantScope, wantLimit, wantComplete string
	}{
		{"tight-parent", "memory.max", "max", "17179869184", "max", "parent", "17179869184", "1"},
		{"tight-leaf", "memory.max", "max", "17179869184", "4294967296", "leaf", "4294967296", "1"},
		{"equal-prefers-parent", "memory.max", "max", "8589934592", "8589934592", "parent", "8589934592", "1"},
		{"parent-pressure-within-looser-limit", "memory.max", "max", "17179869184", "8589934592", "leaf", "8589934592", "1"},
		{"no-visible-finite-limit", "memory.max", "max", "max", "max", "leaf", "unknown", "1"},
		{"missing-visible-ancestor", "memory.max", "max", "", "8589934592", "leaf", "unknown", "0"},
		{"local-events-option", "memory.max", "max", "max", "8589934592", "leaf", "unknown", "0"},
		{"v1-unlimited-sentinel", "memory.limit_in_bytes", "9223372036854771712", "8589934592", "9223372036854771712", "parent", "8589934592", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "cgroup")
			parent := filepath.Join(root, "parent")
			leaf := filepath.Join(parent, "leaf")
			for _, dir := range []string{root, parent, leaf} {
				if err := os.MkdirAll(dir, 0755); err != nil {
					t.Fatal(err)
				}
			}
			mountInfoPath := filepath.Join(root, "mountinfo")
			if tc.limitFile == "memory.max" {
				mountOptions := "rw"
				if tc.name == "local-events-option" {
					mountOptions += ",memory_localevents"
				}
				mountInfo := "36 25 0:32 / " + root + " rw - cgroup2 cgroup " + mountOptions + "\n"
				if err := os.WriteFile(mountInfoPath, []byte(mountInfo), 0644); err != nil {
					t.Fatal(err)
				}
			}
			for dir, limit := range map[string]string{
				root:   tc.rootLimit,
				parent: tc.parentLimit,
				leaf:   tc.leafLimit,
			} {
				if limit == "" {
					continue
				}
				if err := os.WriteFile(filepath.Join(dir, tc.limitFile), []byte(limit+"\n"), 0644); err != nil {
					t.Fatal(err)
				}
				if tc.limitFile == "memory.max" && limit != "max" {
					peak := "2048"
					if tc.name == "parent-pressure-within-looser-limit" {
						if dir == parent {
							peak = "17000000000"
						} else if dir == leaf {
							peak = "6442450944"
						}
					}
					for name, value := range map[string]string{
						"memory.current": "1024",
						"memory.peak":    peak,
						"memory.events":  "low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n",
					} {
						if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0644); err != nil {
							t.Fatal(err)
						}
					}
				} else if tc.limitFile == "memory.limit_in_bytes" && limit == "8589934592" {
					for name, value := range map[string]string{
						"memory.usage_in_bytes":     "1024",
						"memory.max_usage_in_bytes": "2048",
						"memory.failcnt":            "0",
					} {
						if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0644); err != nil {
							t.Fatal(err)
						}
					}
				}
			}

			script := `source ./run_ut.sh UT
resolve_cgroup_memory_boundary "$CGROUP_TEST_LEAF" "$CGROUP_TEST_ROOT" "$CGROUP_LIMIT_FILE" "$CGROUP_TEST_MOUNTINFO"
printf 'scope=%s limit=%s complete=%s events_hierarchical=%s boundaries=%s\n' "$CGROUP_MEMORY_PATH" "$CGROUP_MEMORY_LIMIT" "$CGROUP_MEMORY_HIERARCHY_COMPLETE" "$CGROUP_MEMORY_EVENTS_HIERARCHICAL" "$CGROUP_MEMORY_HIERARCHY"
`
			out, err := scheduleHarness(t, script,
				"CGROUP_TEST_ROOT="+root,
				"CGROUP_TEST_LEAF="+leaf,
				"CGROUP_LIMIT_FILE="+tc.limitFile,
				"CGROUP_TEST_MOUNTINFO="+mountInfoPath,
			)
			if err != nil {
				t.Fatalf("resolve cgroup memory boundary: %v\n%s", err, out)
			}
			wantPath := parent
			if tc.wantScope == "leaf" {
				wantPath = leaf
			}
			wantEvents := "1"
			if tc.limitFile == "memory.limit_in_bytes" {
				wantEvents = "not_applicable"
			} else if tc.name == "local-events-option" {
				wantEvents = "0"
			}
			wantPrefix := "scope=" + wantPath + " limit=" + tc.wantLimit + " complete=" + tc.wantComplete + " events_hierarchical=" + wantEvents + " boundaries="
			if !strings.HasPrefix(string(out), wantPrefix) {
				t.Fatalf("unexpected boundary:\n got: %q\nwant prefix: %q", out, wantPrefix)
			}
			if tc.name == "parent-pressure-within-looser-limit" {
				parentBoundary := parent + "|17179869184|1024|17000000000|oom=0,oom_kill=0"
				leafBoundary := leaf + "|8589934592|1024|6442450944|oom=0,oom_kill=0"
				if !strings.Contains(string(out), parentBoundary) || !strings.Contains(string(out), leafBoundary) {
					t.Fatalf("did not retain metrics for both constraining ancestors:\n%s", out)
				}
			}
		})
	}
}

func TestHeavyPlanSchedulesEngineBeforeResourceWave(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, budget, global, overlap, planParallel, engine, heavy, plan, expected, engineShards, osPrefix, planShards, defaultBudget string }{
		{"default-safe", "", "8", "1", "1", "0", "0", "0", "0", "6", "linux", "1", "3"},
		{"global-one", "", "1", "1", "1", "0", "0", "0", "0", "1", "linux", "1", "3"},
		{"global-two", "", "2", "1", "1", "0", "0", "0", "0", "2", "linux", "1", "3"},
		{"global-three", "", "3", "1", "1", "0", "0", "0", "0", "3", "linux", "1", "3"},
		{"global-six", "", "6", "1", "1", "0", "0", "0", "0", "6", "linux", "1", "3"},
		{"global-caps-explicit", "4", "2", "1", "1", "0", "0", "0", "0", "2", "linux", "1", "3"},
		{"explicit-three", "3", "8", "", "1", "0", "0", "0", "0", "3", "linux", "1", "3"},
		{"overlap", "3", "8", "1", "1", "0", "0", "0", "0", "3", "linux", "1", "3"},
		{"plan-two-slots", "3", "8", "1", "2", "0", "0", "0", "0", "3", "linux", "2", "3"},
		{"engine-failure", "3", "8", "1", "1", "7", "0", "0", "1", "3", "linux", "1", "3"},
		{"heavy-failure", "3", "8", "1", "1", "0", "8", "0", "1", "3", "linux", "1", "3"},
		{"plan-failure", "3", "8", "1", "1", "0", "0", "9", "1", "3", "linux", "1", "3"},
		{"plan-undrained", "3", "8", "1", "1", "0", "0", "125", "1", "3", "linux", "1", "3"},
		{"plan-undrained-sequential", "3", "8", "0", "1", "0", "0", "125", "1", "3", "linux", "1", "3"},
		{"engine-undrained", "3", "8", "1", "1", "125", "0", "0", "1", "3", "linux", "1", "3"},
		{"sequential-baseline", "3", "8", "0", "1", "0", "0", "0", "0", "3", "linux", "1", "3"},
		{"one-slot", "1", "8", "1", "1", "0", "0", "0", "0", "1", "linux", "1", "3"},
		{"two-slots", "2", "8", "1", "1", "0", "0", "0", "0", "2", "linux", "1", "3"},
		{"one-budget-two-plan-slots", "1", "8", "1", "2", "0", "0", "0", "0", "1", "linux", "2", "3"},
		{"default-linux-two-plan-slots", "", "8", "1", "2", "0", "0", "0", "0", "6", "linux", "2", "4"},
		{"default-darwin-two-plan-slots", "", "8", "1", "2", "0", "0", "0", "0", "6", "darwin", "2", "3"},
		{"default-other-plan-generations", "", "8", "1", "2", "0", "0", "0", "0", "6", "linux", "4", "3"},
		{"default-sequential-two-plan-slots", "", "8", "0", "2", "0", "0", "0", "0", "6", "linux", "2", "3"},
		{"explicit-four-two-plan-slots", "4", "8", "1", "2", "0", "0", "0", "0", "4", "linux", "2", "4"},
		{"profile-engine-failure", "", "8", "1", "2", "7", "0", "0", "1", "6", "linux", "2", "4"},
		{"profile-heavy-failure", "", "8", "1", "2", "0", "8", "0", "1", "6", "linux", "2", "4"},
		{"profile-plan-failure", "", "8", "1", "2", "0", "0", "9", "1", "6", "linux", "2", "4"},
		{"profile-plan-undrained", "", "8", "1", "2", "0", "0", "125", "1", "6", "linux", "2", "4"},
		{"profile-engine-undrained", "", "8", "1", "2", "125", "0", "0", "1", "6", "linux", "2", "4"},
		{"default-linux-four-plan-slots", "", "8", "1", "4", "0", "0", "0", "0", "6", "linux", "4", "6"},
		{"four-plan-profile-plan-failure", "", "8", "1", "4", "0", "0", "9", "1", "6", "linux", "4", "6"},
		{"four-plan-profile-plan-undrained", "", "8", "1", "4", "0", "0", "125", "1", "6", "linux", "4", "6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			expectedOverlap := "0"
			effectiveBudget := tc.budget
			if effectiveBudget == "" {
				effectiveBudget = tc.defaultBudget
			}
			budget, err := strconv.Atoi(effectiveBudget)
			if err != nil {
				t.Fatalf("invalid test budget %q: %v", effectiveBudget, err)
			}
			planParallel, err := strconv.Atoi(tc.planParallel)
			if err != nil {
				t.Fatalf("invalid test plan parallelism %q: %v", tc.planParallel, err)
			}
			if tc.overlap != "0" && budget > planParallel {
				expectedOverlap = "1"
			}
			script := `source ./run_ut.sh UT
OSTYPE_PREFIX="${UT_TEST_OS_PREFIX}"
trap handle_ut_termination TERM
function logger() { :; }
function report_cgroup_memory_usage() {
 if [[ "$1" == "Final race UT" ]]; then
  [[ -z "$CURRENT_UT_PID$LIGHT_RACE_JOB_PID$ENGINE_RACE_JOB_PID$PLAN_RACE_JOB_PID$CLUSTER_PREBUILD_JOB_PID" ]] || exit 97
  [[ -z "$ENGINE_RACE_REPORT$PLAN_RACE_REPORT" ]] || exit 98
  touch "$CASE_DIR/final-memory"
 fi
}
function make() { :; }
function egrep() { echo fake.pb.go; }
# Skip the unrelated native smoke, while retaining the real race scheduler.
MO_CL_CUDA=1
UT_SHARD=heavy-plan
function list_embedded_cluster_test_packages() { echo example/embed; }
function go() {
 if [[ "$1" == clean ]]; then return 0; fi
 if [[ "$*" == "env GOFLAGS" ]]; then return 0; fi
 shift 2
 if [[ "$1" == ./... ]]; then
  printf '%s\n' example/embed github.com/matrixorigin/matrixone/pkg/{sql/plan,vm/engine/test,vectorindex/hnsw,tests/issues,backup,fileservice,sql/plan/function,vm/engine/tae/db/test}
 else
  for package in "$@"; do echo "github.com/matrixorigin/matrixone/${package#./}"; done
 fi
}
	function run_engine_race_shards() {
	 mkdir "$CASE_DIR/engine-once" || return 90
	 [[ "${2:-}" == "${EXPECTED_ENGINE_SHARDS}" ]] || return 96
	 printf 'engine\n' > "$ENGINE_RACE_REPORT"
	 touch "$CASE_DIR/engine-finished"
 if [[ "$ENGINE_STATUS" == 125 ]]; then touch "$ENGINE_RACE_TEST_BINARY"; fi
 return "$ENGINE_STATUS"
}
	function run_plan_race_shards() {
	 mkdir "$CASE_DIR/plan-once" || return 91
	 [[ "${PLAN_RACE_PARALLEL}" == "${EXPECTED_PLAN_PARALLEL}" ]] || return 98
	 [[ -e "$CASE_DIR/engine-finished" ]] || return 92
 printf 'plan\n' > "$PLAN_RACE_REPORT"
 touch "$CASE_DIR/plan-started"
 if [[ "$PLAN_STATUS" == 125 ]]; then touch "$PLAN_RACE_TEST_BINARY"; fi
 return "$PLAN_STATUS"
}
run_tests
if [[ "$PLAN_STATUS" == 125 || "$ENGINE_STATUS" == 125 ]]; then
 [[ "$UT_TEST_STATUS" == 1 && ! -e "$CASE_DIR/final-memory" ]] || exit 99
 if [[ "$ENGINE_STATUS" == 125 ]]; then
  retained_binary=$ENGINE_RACE_TEST_BINARY
  retained_report=$ENGINE_RACE_REPORT
  [[ ! -e "$CASE_DIR/plan-started" && ! -e "$CASE_DIR/heavy-started" ]] || exit 100
 else
  retained_binary=$PLAN_RACE_TEST_BINARY
  retained_report=$PLAN_RACE_REPORT
 fi
 [[ -f "$retained_binary" && -s "$retained_report" && -z "$ENGINE_RACE_JOB_PID$PLAN_RACE_JOB_PID" ]] || exit 101
 start_plan_race example/plan; [[ "$?" == 125 ]] || exit 102
 start_engine_race example/engine 1; [[ "$?" == 125 ]] || exit 103
 trap 'status=$?; [[ -f "$retained_binary" && -s "$retained_report" ]] || status=104; printf "UNDRAINED_RETAINED\n"; exit "$status"' EXIT
 kill -TERM "$$"
 exit 105
fi
[[ "$UT_TEST_STATUS" == "$EXPECTED_STATUS" ]] || exit 93
[[ -d "$CASE_DIR/engine-once" && -d "$CASE_DIR/plan-once" ]] || exit 94
[[ -z "$CURRENT_UT_PID$ENGINE_RACE_JOB_PID$PLAN_RACE_JOB_PID" ]] || exit 95
[[ -e "$CASE_DIR/final-memory" ]] || exit 96
printf '\nREPORT\n'
	cat "$UT_REPORT"
`
			transform := func(text string) string {
				const anchor = "    join_ut_owner ENGINE_RACE_JOB_PID ENGINE_RACE_DRAIN_FAILED\n    stage_status=$?\n"
				if got := strings.Count(text, anchor); got != 1 {
					t.Fatalf("engine join anchor count = %d, want 1", got)
				}
				return strings.Replace(text, anchor, anchor+"    ut_test_after_engine_wait\n", 1)
			}
			script = "function ut_test_after_engine_wait() {\n touch \"$CASE_DIR/engine-joined\"\n [[ ! -e \"$CASE_DIR/heavy-started\" ]] || exit 97\n}\n" + script
			expectedHeavyParallel := effectiveBudget
			if expectedOverlap == "1" {
				expectedHeavyParallel = strconv.Itoa(budget - planParallel)
			}
			if expectedHeavyParallel == "" {
				expectedHeavyParallel = "3"
			}
			out, err := scheduleHarnessWithDefaultMockTransform(t, script, transform, "UT_PARALLEL="+tc.global, "UT_TEST_OS_PREFIX="+tc.osPrefix, "PLAN_RACE_SHARDS="+tc.planShards, "HEAVY_RACE_PARALLEL="+tc.budget, "UT_OVERLAP_PLAN="+tc.overlap, "PLAN_RACE_PARALLEL="+tc.planParallel, "ENGINE_STATUS="+tc.engine, "HEAVY_STATUS="+tc.heavy, "PLAN_STATUS="+tc.plan, "EXPECTED_STATUS="+tc.expected, "EXPECT_OVERLAP="+expectedOverlap, "EXPECT_ENGINE_BEFORE_HEAVY=1", "EXPECTED_ENGINE_SHARDS="+tc.engineShards, "EXPECTED_PLAN_PARALLEL="+tc.planParallel, "EXPECTED_HEAVY_PARALLEL="+expectedHeavyParallel)
			if tc.plan == "125" || tc.engine == "125" {
				exit, ok := err.(*exec.ExitError)
				if !ok || exit.ExitCode() != 125 {
					t.Fatalf("failed-drain schedule: %v\n%s", err, out)
				}
				if !strings.Contains(string(out), "UNDRAINED_RETAINED") {
					t.Fatalf("lost undrained plan artifact: %s", out)
				}
				return
			}
			if err != nil {
				t.Fatalf("schedule: %v\n%s", err, out)
			}
			if !strings.Contains(string(out), "#  HEAVY/PLAN UT:   "+effectiveBudget+" total package slots\n") {
				t.Fatalf("displayed heavy budget differs from dispatch: %s", out)
			}
			if !strings.HasSuffix(string(out), "REPORT\nengine\nheavy-start\nheavy-end\nplan\n") {
				t.Fatalf("lost or duplicated report events:\n%s", out)
			}
		})
	}
}

// These cases assert cooperative cancellation, not forced-stop timing. Hold the
// real helper acknowledgement past the old four-tick fixture deadline while
// retaining the runner's default grace, liveness probes and KILL escalation.
func withDelayedHelperCompletion(t *testing.T, script, owner, report, event string) string {
	t.Helper()
	const anchor = "source ./run_ut.sh UT\n"
	if strings.Count(script, anchor) != 1 {
		t.Fatal("missing unique runner source")
	}
	probe := "delayed_owner=" + owner + "\ndelayed_report=" + report + "\ndelayed_event=" + event + "\n" + `
[[ "$UT_HELPER_TERM_GRACE_TICKS" == 60 ]] || exit 99
mkfifo "$CASE_DIR/helper-cancel"
exec 7<>"$CASE_DIR/helper-cancel"
# Readiness follows arming. A TERM before read leaves a durable wake token;
# a TERM during read may interrupt it. Neither path blocks inside the trap.
function ut_test_arm_cancellation() {
 ut_test_cancelled=0
 trap 'trap "" TERM; ut_test_cancelled=1; printf "cancel\n" >&7' TERM
}
function ut_test_wait_cancellation() {
 local token= read_status=0
 IFS= read -r token <&7 || read_status=$?
 if (( ut_test_cancelled != 1 || (read_status != 0 && read_status != 143) )); then
  printf 'helper cancellation wait: status=%s token=%q cancelled=%s\n' "$read_status" "$token" "$ut_test_cancelled" >&2
  exit 96
 fi
}
function ut_test_read_completion() {
 local phase=$1 fd=$2 expected=$3 token= read_status=0 self_pid
 fixture_self_pid self_pid
 printf 'pid=%s phase=%s tick=%s waiting\n' "$self_pid" "$phase" "${tick:-none}" >>"$CASE_DIR/ut-signal-trace.log"
 IFS= read -r -t 10 token <&"$fd" || read_status=$?
 printf 'pid=%s phase=%s tick=%s status=%s token=%q\n' "$self_pid" "$phase" "${tick:-none}" "$read_status" "$token" >>"$CASE_DIR/ut-signal-trace.log"
 if (( read_status != 0 )) || [[ "$token" != "$expected" ]]; then
  printf 'helper completion %s: pid=%s status=%s token=%q expected=%q\n' "$phase" "$self_pid" "$read_status" "$token" "$expected" >&2
  exit 96
 fi
}
function ut_test_publish_completion() {
 printf 'held\n' >&9
 ut_test_read_completion release 8 release
 publish_ut_helper_completion 143 || exit 125
 printf 'published\n' >&9
}
wait_function=$(declare -f wait_for_ut_process_group)
wait_anchor='tick=$((tick + 1))'
[[ "$wait_function" == *"$wait_anchor"* ]] || exit 99
wait_suffix=${wait_function#*"$wait_anchor"}
[[ "$wait_suffix" != *"$wait_anchor"* ]] || exit 99
eval "${wait_function/wait_for_ut_process_group/wait_for_ut_unobserved_group}"
wait_function=${wait_function/wait_for_ut_process_group/wait_for_ut_observed_group}
# shellcheck disable=SC2016 # Expand the copied wait's locals at execution time.
wait_function=${wait_function/"$wait_anchor"/'tick=$((tick + 1)); ut_test_grace_tick "$tick"'}
eval "$wait_function"
function ut_test_grace_tick() {
 local completion="$G_WKSP/$G_TS-owner-complete.$delayed_owner"
 if (( $1 == 1 )); then
  ut_test_read_completion held 9 held
  [[ -f "$completion" && ! -s "$completion" && -s "${!delayed_report}" ]] || exit 97
  if [[ -f "$UT_REPORT" ]] && grep -q "^$delayed_event" "$UT_REPORT"; then exit 97; fi
 fi
 if (( $1 == 5 )); then
  printf 'release\n' >&8
  ut_test_read_completion published 9 published
  [[ "$(<"$completion")" == 143 ]] || exit 97
 fi
}
function wait_for_ut_process_group() {
 if (( UT_TERMINATING == 1 )) && [[ "$1" == "${!delayed_owner}" && "$2" == "$UT_HELPER_TERM_GRACE_TICKS" ]]; then
  wait_for_ut_observed_group "$@"
 else
  wait_for_ut_unobserved_group "$@"
 fi
}
`
	return strings.Replace(script, anchor, anchor+probe, 1)
}

func TestEngineLaunchRegistrationSurvivesCancellation(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { :; }
trap handle_ut_termination TERM
UT_REPORT="$CASE_DIR/ut-report.json"
ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
ENGINE_RACE_REPORT_READY="$ENGINE_RACE_REPORT.ready"
mkfifo "$CASE_DIR/engine-ready" "$CASE_DIR/engine-hold"
exec 8<>"$CASE_DIR/engine-hold"
exec 9<>"$CASE_DIR/engine-ready"
function run_engine_race_shards() {
	ut_test_arm_cancellation
	printf 'engine\n' > "$ENGINE_RACE_REPORT"
	touch "$CASE_DIR/engine-started"
	printf 'ready\n' >&9
	ut_test_wait_cancellation
	if grep -q "^engine$" "$UT_REPORT"; then touch "$CASE_DIR/report-consumed-early"; fi
	touch "$CASE_DIR/engine-stopped"
	ut_test_publish_completion
	exit 143
}
cleanup() {
	status=$?
	exec 7>&- 8>&- 9>&-
	[[ -e "$CASE_DIR/engine-started" && -e "$CASE_DIR/engine-stopped" ]] || status=90
	[[ ! -e "$CASE_DIR/report-consumed-early" ]] || status=91
	[[ -f "$UT_REPORT" ]] || status=92
	if [[ -f "$UT_REPORT" ]] && [[ "$(grep -c '^engine$' "$UT_REPORT")" != 1 ]]; then status=92; fi
	[[ -z "$ENGINE_RACE_JOB_PID" ]] || status=93
	if [[ -s "$CASE_DIR/engine-pid" ]] && kill -0 "$(<"$CASE_DIR/engine-pid")" 2>/dev/null; then status=94; fi
	printf 'ENGINE_CANCEL status=%s\n' "$status"
	exit "$status"
}
trap cleanup EXIT
start_engine_race example/engine 2
`
	transform := func(text string) string {
		const anchor = "    invoke_ut_helper ENGINE_RACE_JOB_PID run_engine_race_shards \"$1\" \"$2\" &\n    ENGINE_RACE_JOB_PID=$!\n"
		if got := strings.Count(text, anchor); got != 1 {
			t.Fatalf("engine launch anchor count = %d, want 1", got)
		}
		return strings.Replace(text, anchor, "    invoke_ut_helper ENGINE_RACE_JOB_PID run_engine_race_shards \"$1\" \"$2\" &\n    ut_test_after_engine_spawn \"$!\"\n    ENGINE_RACE_JOB_PID=$!\n", 1)
	}
	script = withDelayedHelperCompletion(t, script, "ENGINE_RACE_JOB_PID", "ENGINE_RACE_REPORT", "engine")
	script = "function ut_test_after_engine_spawn() {\n printf '%s\\n' \"$1\" > \"$CASE_DIR/engine-pid\"\n IFS= read -r -t 10 _ <&9 || exit 94\n kill -TERM \"$$\"\n}\n" + script
	out, err := scheduleHarnessWithMockTransform(t, script, `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
`, transform)
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 143 {
		t.Fatalf("expected TERM exit 143: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "ENGINE_CANCEL status=143") {
		t.Fatalf("engine cancellation ownership was not preserved: %s", out)
	}
}

func TestEngineChildRegistrationSurvivesCancellation(t *testing.T) {
	t.Parallel()
	transform := func(text string) string {
		const anchor = "        \"$@\" &\n        child_pid=$!\n        child_pids[slot]=${child_pid}\n"
		if got := strings.Count(text, anchor); got != 1 {
			t.Fatalf("engine child registration anchor count = %d, want 1", got)
		}
		return strings.Replace(text, anchor,
			"        \"$@\" &\n        ut_test_after_engine_child_spawn \"$!\"\n        child_pid=$!\n        child_pids[slot]=${child_pid}\n", 1)
	}
	script := `source ./run_ut.sh UT
function logger() { :; }
ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
ENGINE_CHILD_PID_FILE="$CASE_DIR/engine-child.pid"
cleanup() {
    status=$?
    if [[ -s "$ENGINE_CHILD_PID_FILE" ]]; then
        child_pid=$(<"$ENGINE_CHILD_PID_FILE")
        if ut_process_group_alive "$child_pid"; then
            kill -KILL -- -"$child_pid" 2>/dev/null || kill -KILL "$child_pid" 2>/dev/null || true
            status=90
        fi
    fi
    printf 'ENGINE_CHILD_CANCEL status=%s\n' "$status"
    exit "$status"
}
trap cleanup EXIT
ut_test_after_engine_child_spawn() {
	printf '%s\n' "$1" > "$ENGINE_CHILD_PID_FILE"
	kill -TERM "$$"
}
function go() {
    if [[ "$1" == list ]]; then
        printf '%s\t%s\n' "$CASE_DIR" 'example/engine'
        while :; do sleep 0.01; done
    fi
    return 0
}
run_engine_race_shards example/engine 1
`
	out, err := scheduleHarnessWithMockTransform(t, script, `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
`, transform)
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 143 {
		t.Fatalf("engine child cancellation: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "ENGINE_CHILD_CANCEL status=143") {
		t.Fatalf("engine child registration was not fenced: %s", out)
	}
}

func TestEngineRaceHelperPublishesCompleteReport(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { :; }
ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
ENGINE_RACE_REPORT_READY="$ENGINE_RACE_REPORT.ready"
ENGINE_RACE_TEST_BINARY="$CASE_DIR/engine.test"
function go() { command go "$@"; }
if [[ "$EXPECTED_SHARDS" == 2 ]]; then
    UT_RACE_COST_PROFILE="$CASE_DIR/profile"
    printf 'github.com/matrixorigin/matrixone/pkg/vm/engine/test\tTestEngine6\t5000\n' > "$UT_RACE_COST_PROFILE"
fi
if [[ "${CANCEL_SIX:-0}" == 1 ]]; then
 function check_cancelled_children() {
  local status=$? pid
  [[ "$status" == 143 && ! -f "$ENGINE_RACE_REPORT.ready" ]] || status=93
  [[ -f "$ENGINE_RACE_REPORT.00" && -f "$ENGINE_RACE_REPORT.05" ]] || status=94
  while read -r pid; do ! ut_process_group_alive "$pid" || status=95; done < "$CASE_DIR/owned-pids"
  exit "$status"
 }
 trap check_cancelled_children EXIT
fi
run_engine_race_shards example/engine "$EXPECTED_SHARDS"
[[ -s "$ENGINE_RACE_REPORT" ]] || exit 90
[[ -f "$ENGINE_RACE_REPORT.ready" ]] || exit 91
[[ "$(grep -c '^engine-shard$' "$ENGINE_RACE_REPORT")" == "$EXPECTED_SHARDS" ]] || { cat "$ENGINE_RACE_REPORT"; exit 92; }
if [[ "$EXPECTED_SHARDS" == 2 ]]; then
    first=$(sed -n '2p' "$ENGINE_RACE_REPORT")
    second=$(sed -n '4p' "$ENGINE_RACE_REPORT")
    [[ -n "$first" && -n "$second" && TestEngine6 =~ $first && ! TestEngine6 =~ $second ]] || exit 96
fi
`
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$1" == list ]]; then
    printf '%s\t%s\n' "$CASE_DIR" 'github.com/matrixorigin/matrixone/pkg/vm/engine/test'
    exit 0
fi
if [[ "$1" == test && "$*" == *' -c '* ]]; then
    [[ " $* " == *' -ldflags=-w '* ]] || exit 98
    output=""
    previous=""
    for arg in "$@"; do
        if [[ "$previous" == -o ]]; then output="$arg"; fi
        previous="$arg"
    done
    printf '#!/bin/bash\nprintf "TestEngine1\\nTestEngine2\\nTestEngine3\\nTestEngine4\\nTestEngine5\\nTestEngine6\\n"\n' > "$output"
    chmod +x "$output"
    exit 0
fi
if [[ "$1" == tool ]]; then
    printf 'engine-shard\n'
    if [[ "$EXPECTED_SHARDS" == 2 ]]; then
        # Record the actual dispatched filters in report order.
        for arg in "$@"; do
            if [[ "$arg" == -test.run=* ]]; then printf '%s\n' "${arg#-test.run=}"; fi
        done
    fi
    if [[ "${CANCEL_SIX:-0}" == 1 ]]; then
        trap 'exit 143' TERM
        while :; do sleep 0.01; done
    fi
    exit 0
fi
exit 99
`
	for _, shards := range []string{"1", "2", "6", "cancel-six"} {
		t.Run(shards, func(t *testing.T) {
			variables := []string{"EXPECTED_SHARDS=" + shards}
			var transform func(string) string
			if shards == "cancel-six" {
				variables = []string{"EXPECTED_SHARDS=6", "CANCEL_SIX=1"}
				transform = func(text string) string {
					const anchor = "            test_pids[index]=$!\n"
					if strings.Count(text, anchor) != 1 {
						t.Fatal("missing unique child registration")
					}
					return strings.Replace(text, anchor, `            printf '%s\n' "$!" >> "$CASE_DIR/owned-pids"
            if (( index == 5 )); then kill -TERM "$$"; fi
`+anchor, 1)
				}
			}
			out, err := scheduleHarnessWithMockTransform(t, script, mock, transform, variables...)
			if shards == "cancel-six" {
				exit, ok := err.(*exec.ExitError)
				if !ok || exit.ExitCode() != 143 {
					t.Fatalf("six-child cancellation: %v\n%s", err, out)
				}
				return
			}
			if err != nil {
				t.Fatalf("engine helper report: %v\n%s", err, out)
			}
		})
	}
}

// Inspect the real compile commands without compiling MO again in every UT.
// A failed build must still propagate; omitting DWARF must not bypass race,
// tags, the bounded build parallelism, or module/vet policy.
func TestRaceBinaryBuildPolicyAndFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, command string }{
		{"engine", "run_engine_race_shards example/engine 1"},
		{"plan", "run_plan_race_shards example/plan"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := `source ./run_ut.sh UT
configure_race_test_flags || exit $?
ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
ENGINE_RACE_TEST_BINARY="$CASE_DIR/engine.test"
` + tc.command
			mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$*" == "env GOFLAGS" ]]; then exit 0; fi
if [[ "$1" == list ]]; then
    printf '%s\t%s\n' "$CASE_DIR" example/package
    exit 0
fi
if [[ "$1" == test ]]; then
    for flag in -ldflags=-w -gcflags=all=-dwarf=false -race -short -c -mod=readonly -vet=off; do
        [[ " $* " == *" $flag "* ]] || exit 98
    done
    [[ " $* " == *' -tags matrixone_test '* && " $* " == *' -p 1 '* ]] || exit 99
    printf 'COMPILE_POLICY_VERIFIED\n'
    exit 42
fi
exit 97
`
			out, err := scheduleHarnessWithMock(t, script, mock)
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != 42 || !strings.Contains(string(out), "COMPILE_POLICY_VERIFIED") {
				t.Fatalf("compile policy/failure propagation: %v\n%s", err, out)
			}
		})
	}
}

func TestRaceCompilerFlagOverrides(t *testing.T) {
	t.Parallel()
	const script = `source ./run_ut.sh UT
configure_race_test_flags || exit $?
printf 'selected %s\n' "${GO_RACE_TEST_FLAGS[@]}"
`
	const mock = `#!/bin/bash
case "$*" in
    version) exit 0 ;;
    'env GOFLAGS') printf '%s\n' "$EFFECTIVE_GOFLAGS"; exit "$GO_ENV_STATUS" ;;
    *) exit 97 ;;
esac
`
	for _, tc := range []struct {
		name, compileDwarf, goFlags, goEnvStatus string
		wantCompact, wantError                   bool
	}{
		{name: "default", compileDwarf: "0", goEnvStatus: "0", wantCompact: true},
		{name: "classic", compileDwarf: "1", goEnvStatus: "97"},
		{name: "caller-compiler-flags", compileDwarf: "0", goFlags: "-gcflags=all=-N", goEnvStatus: "0"},
		{name: "unrelated-flags", compileDwarf: "0", goFlags: "-modcacherw -p=4", goEnvStatus: "0", wantCompact: true},
		{name: "quoted-unrelated-flags", compileDwarf: "0", goFlags: `'-ldflags=-X "main.value= -gcflags=all=-N"'`, goEnvStatus: "0", wantCompact: true},
		{name: "quoted-package-override", compileDwarf: "0", goFlags: "-modcacherw\t\"--gcflags=example/pkg=-N -l\"", goEnvStatus: "0"},
		{name: "empty-compiler-override", compileDwarf: "0", goFlags: "-modcacherw --gcflags=", goEnvStatus: "0"},
		{name: "override-after-non-utf8-flag", compileDwarf: "0", goFlags: "-ldflags=-X=main.value=\xff -gcflags=-N", goEnvStatus: "0"},
		{name: "invalid-profile", compileDwarf: "unexpected", goEnvStatus: "0", wantError: true},
		{name: "go-env-failure", compileDwarf: "0", goEnvStatus: "97", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := scheduleHarnessWithMock(t, script, mock, "UT_RACE_COMPILE_DWARF="+tc.compileDwarf,
				"EFFECTIVE_GOFLAGS="+tc.goFlags, "GO_ENV_STATUS="+tc.goEnvStatus)
			if (err != nil) != tc.wantError {
				t.Fatalf("compiler flag selection: %v\n%s", err, out)
			}
			if tc.wantError {
				return
			}
			if !strings.Contains(string(out), "selected -race\n") ||
				(strings.Contains(string(out), "selected -gcflags=all=-dwarf=false\n") != tc.wantCompact) {
				t.Fatalf("unexpected compiler flags:\n%s", out)
			}
		})
	}
}

func TestEngineRaceShardReportOpenFailureDrainsEarlierShard(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"drained", "failed-drain", "failed-drain-term", "marker-drain-term", "marker-cancel-term", "marker-report-open", "marker-completion", "drained-late", "failed-drain-late"} {
		t.Run(mode, func(t *testing.T) {
			transform := func(text string) string {
				const anchor = "            if ! exec 7>\"${reports[index]}\"; then\n"
				if strings.Count(text, anchor) != 1 {
					t.Fatal("missing unique shard report-open boundary")
				}
				text = strings.Replace(text, anchor, `            if (( index == ${FAIL_SLOT:-1} )); then
                read -r -t 5 _ <&8 || exit 89
                if [[ "$MODE" == marker-completion ]]; then
                    :
                elif [[ "$MODE" == marker-drain-term || "$MODE" == marker-cancel-term ]]; then
                    touch "${expired[0]}.drain"
                    if [[ "$MODE" == marker-cancel-term ]]; then
                        touch "$CASE_DIR/term-sent"
                        kill -TERM "$$"
                    fi
                else
                    if [[ "$MODE" == marker-report-open ]]; then touch "${expired[0]}.drain"; fi
                    mkdir "$CASE_DIR/blocked-report"
                    reports[index]="$CASE_DIR/blocked-report"
                fi
            fi
`+anchor, 1)
				const completionAnchor = "\n            if ut_process_group_alive \"${test_pids[index]}\"; then\n"
				if strings.Count(text, completionAnchor) != 1 {
					t.Fatal("missing unique command completion poll")
				}
				text = strings.Replace(text, completionAnchor, `
            if [[ "$MODE" == marker-completion && "$index" == 0 ]]; then
                # Shard0's readiness was consumed at shard1 admission above.
                # Observe shard1 active before publishing a late failure for shard0.
                read -r -t 5 _ <&8 || exit 89
                touch "${expired[index]}" "${expired[index]}.drain"
                terminate_ut_process_group "${test_pids[index]}" KILL
                wait_for_ut_process_group "${test_pids[index]}" 1 || exit 89
            fi
`+completionAnchor, 1)
				for _, pid := range []string{"test_pids", "watchdog_pids"} {
					anchor := "            " + pid + "[index]=$!\n"
					if strings.Count(text, anchor) != 1 {
						t.Fatal("missing unique execution owner publication")
					}
					text = strings.Replace(text, anchor, anchor+"            printf '%s\\n' \"$!\" >> \"$CASE_DIR/owned-pids\"\n", 1)
				}
				return text
			}
			script := `source ./run_ut.sh UT
function logger() { :; }
mkfifo "$CASE_DIR/ready"
exec 8<>"$CASE_DIR/ready"
cat > "$CASE_DIR/helper.sh" <<'CHILD'
cd "$CASE_DIR/optools"
source ./run_ut.sh UT
function logger() { :; }
ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
ENGINE_RACE_REPORT_READY="$ENGINE_RACE_REPORT.ready"
ENGINE_RACE_TEST_BINARY="$CASE_DIR/engine.test"
function exit() {
 if [[ "$1" == 125 && ( "$MODE" == *-term || "$MODE" == marker-* ) ]]; then
  touch "$CASE_DIR/term-sent"
  kill -TERM "$$"
 fi
 builtin exit "$@"
}
if [[ "$MODE" == failed-drain* ]]; then
 function terminate_ut_process_groups() {
  function wait() { touch "$CASE_DIR/forbidden-join"; builtin wait "$@"; }
  return 1
 }
fi
run_engine_race_shards example/engine "${EXPECTED_SHARDS:-2}"
status=$?
touch "$CASE_DIR/helper-returned"
exit "$status"
CHILD
function run_engine_race_shards() { bash "$CASE_DIR/helper.sh"; }
function cleanup_check() {
 local status=$? pid
 if [[ -f "$CASE_DIR/owned-pids" ]]; then
  while read -r pid; do
   terminate_ut_process_group "$pid" KILL
   wait_for_ut_process_group "$pid" 1 || status=92
  done < "$CASE_DIR/owned-pids"
 fi
 exit "$status"
}
trap cleanup_check EXIT
ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
ENGINE_RACE_REPORT_READY="$ENGINE_RACE_REPORT.ready"
ENGINE_RACE_TEST_BINARY="$CASE_DIR/engine.test"
start_engine_race example/engine "${EXPECTED_SHARDS:-2}"
status=0
join_ut_owner ENGINE_RACE_JOB_PID ENGINE_RACE_DRAIN_FAILED || status=$?
[[ -z "$ENGINE_RACE_JOB_PID" ]] || exit 90
if [[ "$MODE" == drained || "$MODE" == drained-late ]]; then
 [[ "$status" == 1 && -e "$CASE_DIR/helper-returned" ]] || exit 91
 while read -r pid; do ! ut_process_group_alive "$pid" || exit 92; done < "$CASE_DIR/owned-pids"
 exit 0
fi
[[ "$status" == 125 && -f "$ENGINE_RACE_TEST_BINARY" && -f "$ENGINE_RACE_REPORT.00" && ! -e "$CASE_DIR/helper-returned" && ! -e "$CASE_DIR/forbidden-join" ]] || exit 93
if [[ "$MODE" == failed-drain* ]]; then
 # Admission already records each owner; a mock-written shared PID races.
 while read -r pid; do ut_process_group_alive "$pid" || exit 94; done < "$CASE_DIR/owned-pids"
fi
if [[ "$MODE" == *-term || "$MODE" == marker-* ]]; then [[ -f "$CASE_DIR/term-sent" ]] || exit 95; fi
if [[ "$MODE" == marker-* ]]; then [[ -f "$ENGINE_RACE_REPORT-expired.0.drain" ]] || exit 95; fi
if [[ "$MODE" == marker-completion ]]; then
 # The production stop must drain the other admitted shard and watchdog;
 # fixture reclamation cannot satisfy this oracle after the fact.
 while read -r pid; do ! ut_process_group_alive "$pid" || exit 94; done < "$CASE_DIR/owned-pids"
fi
consume_engine_race_report; [[ "$?" == 125 ]] || exit 96
start_plan_race example/plan; [[ "$?" == 125 ]] || exit 97
trap handle_ut_termination TERM
kill -TERM "$$"
exit 98
`
			mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$1" == list ]]; then
    printf '%s\t%s\n' "$CASE_DIR" 'example/engine'
    exit 0
fi
if [[ "$1" == test && "$*" == *' -c '* ]]; then
    output=""
    previous=""
    for arg in "$@"; do
        if [[ "$previous" == -o ]]; then output="$arg"; fi
        previous="$arg"
    done
    printf '#!/bin/bash\nprintf "TestEngine1\\nTestEngine2\\nTestEngine3\\nTestEngine4\\nTestEngine5\\nTestEngine6\\n"\n' > "$output"
    chmod +x "$output"
    exit 0
fi
if [[ "$1" == tool ]]; then
    printf 'ready\n' >&8
    trap 'exit 143' TERM
    while :; do sleep 0.01; done
fi
exit 99
`
			variables := []string{"MODE=" + mode}
			if strings.HasSuffix(mode, "-late") {
				variables = append(variables, "FAIL_SLOT=5", "EXPECTED_SHARDS=6")
			}
			out, err := scheduleHarnessWithMockTransform(t, script, mock, transform, variables...)
			if mode == "drained" || mode == "drained-late" {
				if err != nil {
					t.Fatalf("drained report-open failure: %v\n%s", err, out)
				}
				return
			}
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != 125 {
				t.Fatalf("prebuilt failed-drain transfer: %v\n%s", err, out)
			}
		})
	}
}

func TestHeavyPlanCancellationStopsWritersBeforeMerge(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { :; }
trap handle_ut_termination TERM
function check_cancellation() {
 status=$?
 exec 7>&-
 if [[ "$status" == 143 ]]; then
  [[ -z "$CURRENT_UT_PID$PLAN_RACE_JOB_PID" ]] || status=94
  if ut_process_group_alive "$writer_pid" || ut_process_group_alive "$plan_pid"; then status=95; fi
 fi
 printf '\nCANCEL_REPORT\n'
 cat "$UT_REPORT"
 exit "$status"
}
trap check_cancellation EXIT
ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
printf 'engine\n' > "$ENGINE_RACE_REPORT"
mkfifo "$CASE_DIR/writer-ready" "$CASE_DIR/writer-wait"
exec 8<>"$CASE_DIR/writer-wait" 9<>"$CASE_DIR/writer-ready"
start_ut_command heavy 'heavy writer' bash -c '
 trap '\''printf "heavy-stopped\n"; exit 143'\'' TERM
 printf "heavy-start\n"
 printf "heavy\n" >&9
 IFS= read -r _ <&8
'
writer_pid=$CURRENT_UT_PID
function run_plan_race_shards() {
 ut_test_arm_cancellation
 printf 'plan-start\n' > "$PLAN_RACE_REPORT"
 printf 'plan\n' >&9
 ut_test_wait_cancellation
 printf 'plan-stopped\n' >> "$PLAN_RACE_REPORT"
 ut_test_publish_completion
 exit 143
}
start_plan_race example/plan
plan_pid=$PLAN_RACE_JOB_PID
IFS= read -r -t 10 first <&9 || exit 91
IFS= read -r -t 10 second <&9 || exit 92
[[ "$first:$second" == heavy:plan || "$first:$second" == plan:heavy ]] || exit 93
kill -TERM "$$"
`
	script = withDelayedHelperCompletion(t, script, "PLAN_RACE_JOB_PID", "PLAN_RACE_REPORT", "plan")
	out, err := scheduleHarness(t, script)
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 143 {
		t.Fatalf("expected TERM exit 143: %v\n%s", err, out)
	}
	if !strings.HasSuffix(string(out), "CANCEL_REPORT\nheavy-start\nheavy-stopped\nplan-start\nplan-stopped\nengine\n") {
		t.Fatalf("writer was not stopped before merging: %s", out)
	}
}

func TestCancellationReportsCompletedSlowCases(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { printf "%s\n" "$2"; echo called >> "$CASE_DIR/logger-calls"; }
UT_REPORT="$CASE_DIR/report.json"
UT_DIAGNOSTIC_DIR="$CASE_DIR/diagnostics"
mkdir -p "$UT_DIAGNOSTIC_DIR"
cat > "$UT_REPORT" <<'EOF'
{"Time":"2026-09-10T01:00:01Z","Action":"run","Package":"example/slow","Test":"TestSlow"}
{"Time":"2026-09-10T01:00:04Z","Action":"pass","Package":"example/slow","Test":"TestSlow","Elapsed":3.5}
EOF
for ((i=0; i<200; i++)); do
 printf '%s\n' '{"Action":"output","Package":"example/fast","Test":"TestFailed","Output":"detail line\n"}' >> "$UT_REPORT"
done
cat >> "$UT_REPORT" <<'EOF'
{"Time":"2026-09-10T01:00:04Z","Action":"output","Package":"example/fast","Test":"TestFailed","Output":"assertion: unexpected result\n"}
{"Time":"2026-09-10T01:00:04Z","Action":"fail","Package":"example/fast","Test":"TestFailed","Elapsed":0.01}
{"Time":"2026-09-10T01:00:05Z","Action":"run","Package":"example/slow","Test":"TestBlocked"}
EOF
trap handle_ut_termination TERM
set +e
( handle_ut_termination )
status=$?
set -e
[[ "$status" == 143 ]] || exit 90
[[ -s "$UT_DIAGNOSTIC_DIR/top.txt" ]] || exit 91
[[ -s "$UT_DIAGNOSTIC_DIR/ut-report.json" ]] || exit 92
[[ -s "$UT_DIAGNOSTIC_DIR/ut-checkpoint.log" ]] || exit 93
grep -q 'TestSlow' "$UT_DIAGNOSTIC_DIR/top.txt"
grep -q 'TestFailed' "$UT_DIAGNOSTIC_DIR/top.txt"
grep -q 'assertion: unexpected result' "$UT_DIAGNOSTIC_DIR/top.txt"
[[ $(wc -l < "$CASE_DIR/logger-calls" | tr -d ' ') -lt 50 ]] || exit 94
`
	out, err := scheduleHarnessWithMock(t, script, `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
`)
	if err != nil {
		t.Fatalf("cancellation diagnostics: %v\n%s", err, out)
	}
}

func TestCancellationSummarizesUnmergedFailureReports(t *testing.T) {
	for _, mode := range []string{"joined", "prebuilt", "empty-main", "light", "engine", "plan", "prebuilt-symlink", "prebuilt-nonnumeric", "midpoint"} {
		t.Run(mode, func(t *testing.T) {
			script := `source ./run_ut.sh UT
UT_DIAGNOSTIC_DIR="$CASE_DIR/diagnostics"
UT_REPORT="$CASE_DIR/main-report"
: > "$UT_REPORT"
if [[ "$MODE" != empty-main ]]; then
 printf '%s\n' '{"Action":"pass","Package":"example/main","Elapsed":3}' > "$UT_REPORT"
fi
report="$CASE_DIR/helper-report"
cat > "$report.00" <<'EOF'
{"Action":"start","Package":"example/issues"}
{"Action":"run","Package":"example/issues","Test":"TestShardFailure"}
{"Action":"output","Package":"example/issues","Test":"TestShardFailure","Output":"shard assertion\n"}
{"Action":"fail","Package":"example/issues","Test":"TestShardFailure","Elapsed":0.01}
{"Action":"fail","Package":"example/issues","Elapsed":0.1}
EOF
printf '%s' '{"Action":"fail","Package":"example/issues","Test":"TestIncomplete","Elapsed":1}' > "$report.01"
case "$MODE" in
 prebuilt-symlink|prebuilt-nonnumeric)
  mv "$report.00" "$report"; rm "$report.01"
  printf '%s\n' '{"Action":"fail","Package":"example/issues","Test":"TestIneligible"}' > "$CASE_DIR/other"
  if [[ "$MODE" == prebuilt-symlink ]]; then
   ln -s "$CASE_DIR/other" "$report.00"
  else
   cp "$CASE_DIR/other" "$report.other"
  fi
  PREBUILT_RACE_REPORT="$report"; CLUSTER_PREBUILD_DRAIN_FAILED=1 ;;
 joined) PREBUILT_RACE_REPORT="$report" ;;
 midpoint)
  python3 - "$report.00" "${UT_MIDPOINT_FILL_MIB:-9}" <<'PYFIXTURE'
import pathlib, sys
report = pathlib.Path(sys.argv[1])
terminal = report.read_bytes()
line = b'{"Action":"run","Package":"example/noise","Test":"TestNoise"}\n'
# Other tests can emit output between an assertion and its terminal event.
terminal = terminal.replace(
    b'{"Action":"fail","Package":"example/issues","Test":"TestShardFailure"',
    line * 100 + b'{"Action":"output","Package":"example/noise","n":' + b'9' * 5000 + b'}\n' +
    b'{"Action":"fail","Package":"example/issues","Test":"TestShardFailure"',
    1,
)
block = line * ((1024 * 1024 + len(line) - 1) // len(line))
with report.open("wb") as stream:
    for group in range(2):
        for _ in range(int(sys.argv[2])):
            stream.write(block)
        if not group:
            stream.write(terminal)
PYFIXTURE
  PREBUILT_RACE_REPORT="$report"; CURRENT_UT_DRAIN_FAILED=1 ;;
 prebuilt|empty-main) PREBUILT_RACE_REPORT="$report"; CURRENT_UT_DRAIN_FAILED=1 ;;
 light) LIGHT_RACE_REPORT="$report.00"; LIGHT_RACE_DRAIN_FAILED=1 ;;
 engine) ENGINE_RACE_REPORT="$report"; ENGINE_RACE_DRAIN_FAILED=1; cp "$report.00" "$report"; : > "$report.ready" ;;
 plan) PLAN_RACE_REPORT="$report"; PLAN_RACE_DRAIN_FAILED=1; printf 'partial base\n' > "$report" ;;
esac
set +e
( trap handle_ut_termination TERM; fixture_self_pid pid; kill -TERM "$pid"; exit 89 )
status=$?
set -e
if [[ "$MODE" == joined ]]; then
 [[ "$status" == 143 ]] || exit 90
 grep -q TestShardFailure "$UT_DIAGNOSTIC_DIR/ut-report.json" || exit 91
else
 [[ "$status" == 125 ]] || exit 92
 ! grep -q TestShardFailure "$UT_DIAGNOSTIC_DIR/ut-report.json" || exit 93
 if [[ "$MODE" == prebuilt-* ]]; then
  [[ "$report" -ef "$UT_DIAGNOSTIC_DIR/live-prebuilt-$G_TS/live.base.jsonl" ]] || exit 94
  ! grep -q TestIneligible "$UT_DIAGNOSTIC_DIR/top.txt" || exit 98
 else
  [[ -f "$report.00" ]] || exit 94
 fi
fi
[[ $(grep -c 'action=fail package="example/issues" test="TestShardFailure"' "$UT_DIAGNOSTIC_DIR/top.txt") == 1 ]] || exit 95
grep -A 1 'action=fail package="example/issues" test="TestShardFailure"' "$UT_DIAGNOSTIC_DIR/top.txt" |
 grep -q '^\[failed_ut_output\] shard assertion' || exit 96
if [[ "$MODE" != joined ]]; then
 ! grep -q TestIncomplete "$UT_DIAGNOSTIC_DIR/top.txt" || exit 97
fi
`
			out, err := scheduleHarnessWithMock(t, script, `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
`, "MODE="+mode)
			if err != nil {
				t.Fatalf("termination report %s: %v\n%s", mode, err, out)
			}
		})
	}
}

func TestCancellationSummarizesMainWhenHelperHasNoSource(t *testing.T) {
	for _, mode := range []string{"absent", "missing-ready-base"} {
		t.Run(mode, func(t *testing.T) {
			script := `source ./run_ut.sh UT
set -u
UT_DIAGNOSTIC_DIR="$CASE_DIR/diagnostics"
UT_REPORT="$CASE_DIR/main-report"
printf '%s\n' '{"Action":"fail","Package":"example/main","Test":"TestMainFailure"}' > "$UT_REPORT"
PREBUILT_RACE_REPORT="$CASE_DIR/helper-report"
CURRENT_UT_DRAIN_FAILED=1
if [[ "$MODE" == missing-ready-base ]]; then : > "$PREBUILT_RACE_REPORT.ready"; fi
set +e
( handle_ut_termination )
status=$?
set -e
[[ "$status" == 125 ]] || exit 90
grep -q 'action=fail package="example/main" test="TestMainFailure"' "$UT_DIAGNOSTIC_DIR/top.txt" || exit 91
`
			out, err := scheduleHarnessWithMock(t, script, `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
`, "MODE="+mode)
			if err != nil {
				t.Fatalf("termination report %s: %v\n%s", mode, err, out)
			}
		})
	}
}

func TestCgroupResourceBreakdown(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
mkdir "$CASE_DIR/cgroup"
printf 'anon 1024\nfile 2048\nshmem 512\nslab 256\nunrelated 999\n' > "$CASE_DIR/cgroup/memory.stat"
printf 'max 6\noom 0\noom_kill 0\n' > "$CASE_DIR/cgroup/memory.events"
printf 'usage_usec 100\nnr_throttled 3\nthrottled_usec 40\n' > "$CASE_DIR/cgroup/cpu.stat"
printf '800000 100000\n' > "$CASE_DIR/cgroup/cpu.max"
printf '0-7\n' > "$CASE_DIR/cgroup/cpuset.cpus.effective"
printf 'some avg10=1.00 avg60=0.50 avg300=0.10 total=123\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=4\n' > "$CASE_DIR/cgroup/memory.pressure"
cgroup_resource_breakdown "$CASE_DIR/cgroup"
cgroup_resource_breakdown "$CASE_DIR/missing"
`
	out, err := scheduleHarness(t, script)
	if err != nil {
		t.Fatalf("resource breakdown: %v\n%s", err, out)
	}
	for _, field := range []string{"cpu.max.quota=800000", "cpu.max.period=100000", "cpu.cpuset.effective=0-7", "memory.stat.anon=1024", "memory.stat.file=2048", "memory.stat.shmem=512", "memory.events.max=6", "memory.events.oom_kill=0", "cpu.stat.nr_throttled=3", "cpu.stat.throttled_usec=40", "memory.pressure.some.total=123", "memory.pressure.full.total=4"} {
		if !strings.Contains(string(out), field) {
			t.Errorf("missing %s in %s", field, out)
		}
	}
	if strings.Contains(string(out), "unrelated") || strings.Contains(string(out), "avg10") {
		t.Fatalf("unexpected fields: %s", out)
	}
}

func TestUTHeartbeatStopsCleanly(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
mkfifo "$CASE_DIR/heartbeat-tick" "$CASE_DIR/heartbeat-waiting" || exit 90
exec 8<> "$CASE_DIR/heartbeat-tick"
exec 9<> "$CASE_DIR/heartbeat-waiting"
trap 'stop_ut_heartbeat; exec 8>&- 9>&-' EXIT
function logger() {
    printf "%s\n" "$2" >> "$CASE_DIR/ut.log"
}
UT_HEARTBEAT_INTERVAL=60
start_ut_heartbeat
heartbeat_pid="$UT_HEARTBEAT_PID"
stop_ut_heartbeat
# The enclosing harness deadline is shorter than this 60-second interval.
# Completion proves cancellation without making host scheduling speed an oracle.
[[ -z "$UT_HEARTBEAT_PID" ]] || exit 90
! kill -0 "$heartbeat_pid" 2>/dev/null || exit 90

UT_HEARTBEAT_INTERVAL=1
# Release one timer only after the reports are ready. Its next wait confirms
# the previous iteration wrote both the log and checkpoint.
function sleep() {
    if [[ "$*" == 1 ]]; then
        printf 'waiting\n' >&9
        read -r tick <&8
    else
        command sleep "$@"
    fi
}
function heartbeat_waiting() {
    local state
    read -r -t 10 state <&9 && [[ "$state" == waiting ]]
}
function heartbeat_tick() {
    printf 'tick\n' >&8 && heartbeat_waiting
}
# Exercise the actual heartbeat formatting without exposing real process data.
function ps() {
    [[ "$*" == '-eo pid=,ppid=,rss=,comm=' ]] || return 93
    printf '1 0 100 tiny\n2 1 200 small\n3 1 300 third\n4 1 400 fourth\n5 1 500 fifth\n6 1 600 sixth\n7 1 700 seventh\n8 1 800 eighth\n9 1 900 largest\n'
}
start_ut_heartbeat
heartbeat_waiting || exit 92
LIGHT_RACE_REPORT="$G_WKSP/${G_TS}-light-race-report.out"
cat > "$LIGHT_RACE_REPORT" <<'EOF'
{"Time":"2026-09-10T01:00:01Z","Action":"run","Package":"example/light","Test":"TestPrivate"}
EOF
cat > "$G_WKSP/${G_TS}-engine-race-report.out.1" <<'EOF'
{"Time":"2026-09-10T01:00:01Z","Action":"run","Package":"example/engine","Test":"TestShard"}
EOF
cat > "$G_WKSP/${G_TS}-embedded-batched-race-report.out.0" <<'EOF'
{"Time":"2026-09-10T01:00:01Z","Action":"run","Package":"example/embedded","Test":"TestBatched"}
EOF
cat > "$G_WKSP/${G_TS}-engine-race-report.out.tmp.staging" <<'EOF'
{"Time":"2026-09-10T01:00:01Z","Action":"run","Package":"example/engine","Test":"TestStaged"}
EOF
cat > "$UT_REPORT" <<'EOF'
{"Time":"2026-09-10T00:00:00Z","Action":"start","Package":"example/retired"}
{"Time":"2026-09-10T00:00:01Z","Action":"run","Package":"example/retired","Test":"TestRetired"}
{"Time":"2026-09-10T00:00:02Z","Action":"fail","Package":"example/retired"}
EOF
heartbeat_tick || exit 92
stop_ut_heartbeat
[[ -z "$UT_HEARTBEAT_PID" ]] || exit 91
grep -q 'event=heartbeat ' "$UT_CHECKPOINT" || exit 93
grep -q 'active_cases=3 ' "$CASE_DIR/ut.log" || exit 93
grep -q 'TestPrivate' "$CASE_DIR/ut.log" || exit 93
grep -q 'TestShard' "$CASE_DIR/ut.log" || exit 93
grep -q 'TestBatched' "$CASE_DIR/ut.log" || exit 93
! grep -qE 'active_cases=unknown|TestRetired|TestStaged' "$CASE_DIR/ut.log" || exit 94
grep -q 'processes=9' "$CASE_DIR/ut.log" || exit 93
grep -q 'processes.top_rss=pid=9,ppid=1,rss_kib=900,comm=largest;pid=8,ppid=1,rss_kib=800,comm=eighth;' "$CASE_DIR/ut.log" || exit 93
grep -q 'pid=2,ppid=1,rss_kib=200,comm=small;' "$CASE_DIR/ut.log" || exit 93
! grep -q 'pid=1,ppid=0,rss_kib=100,comm=tiny;' "$CASE_DIR/ut.log" || exit 95

function python3() { return 1; }
function awk() {
    if [[ "$*" == *active_ut_cases.awk* ]]; then
        touch "$CASE_DIR/rescanned"
        return 1
    fi
    command awk "$@"
}
: > "$CASE_DIR/ut.log"
start_ut_heartbeat
heartbeat_waiting && heartbeat_tick || exit 96
stop_ut_heartbeat
exec 8>&- 9>&-
grep -q 'active_cases=unknown active=unclassified report' "$CASE_DIR/ut.log" && [[ ! -e "$CASE_DIR/rescanned" ]]
`
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
	`
	out, err := scheduleHarnessWithMock(t, script, mock)
	if err != nil {
		t.Fatalf("heartbeat lifecycle: %v\n%s", err, out)
	}
}

func TestPlanRaceReportSeparatesTornShard(t *testing.T) {
	script := `source ./run_ut.sh UT
PLAN_RACE_SHARDS=2
PLAN_RACE_PARALLEL=2
PLAN_RACE_REPORT="$CASE_DIR/plan.out"
status=0
run_plan_race_shards example/plan || status=$?
[[ "$status" == 1 && -f "$PLAN_RACE_REPORT.ready" ]] || exit 90
append_ut_report "$PLAN_RACE_REPORT" "$CASE_DIR/ready.out" || exit 91
rm "$PLAN_RACE_REPORT.ready"
append_ut_report "$PLAN_RACE_REPORT" "$CASE_DIR/recovered.out" || exit 92
cmp "$CASE_DIR/ready.out" "$CASE_DIR/recovered.out" || exit 93
python3 -B ./optools/summarize_ut_slow_cases.py "$CASE_DIR/ready.out" \
    --active-out "$CASE_DIR/lifecycle" || exit 94
grep -q 'unresolved UT case .*test=TestOne' "$CASE_DIR/lifecycle" || exit 95
[[ $(awk 'NF { count++ } END { print count + 0 }' "$CASE_DIR/lifecycle") == 1 ]] || exit 96
`
	mock := `#!/bin/bash
case "$1" in
 version) exit 0 ;;
 list) printf '%s\t%s\n' "$CASE_DIR" example/plan ;;
 test)
  while [[ "$1" != -o ]]; do shift; done
  cat > "$2" <<'BINARY'
#!/bin/bash
printf 'TestOne\nTestTwo\n'
BINARY
  chmod +x "$2"
  ;;
 tool)
  printf '%s\n' '{"Action":"start","Package":"example/plan"}'
  case "$*" in
   *TestOne*)
    printf '%s\n' '{"Action":"run","Package":"example/plan","Test":"TestOne"}'
    printf '%s' '{"Action":"fail","Package":"example/plan"'
    exit 1
    ;;
   *TestTwo*)
    printf '%s\n' '{"Action":"run","Package":"example/plan","Test":"TestTwo"}' \
     '{"Action":"pass","Package":"example/plan","Test":"TestTwo"}' \
     '{"Action":"pass","Package":"example/plan"}'
    ;;
   *) exit 99 ;;
  esac
  ;;
 *) exit 99 ;;
esac
`
	if out, err := scheduleHarnessWithMock(t, script, mock); err != nil {
		t.Fatalf("plan report publication: %v\n%s", err, out)
	}
}

func TestUTHeartbeatStopDuringSleepRegistration(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
mkfifo "$CASE_DIR/heartbeat-child"
mkfifo "$CASE_DIR/heartbeat-release"
mkfifo "$CASE_DIR/timer-input"
mkfifo "$CASE_DIR/heartbeat-stop"
exec 7<> "$CASE_DIR/heartbeat-child"
exec 8<> "$CASE_DIR/heartbeat-release"
exec 9<> "$CASE_DIR/timer-input"
exec 6<> "$CASE_DIR/heartbeat-stop"
timer_pid=""
heartbeat_pid=""
heartbeat_int_count=0
cleanup() {
    if [[ -z "$timer_pid" && -f "$CASE_DIR/heartbeat-child.pid" ]]; then
        timer_pid=$(cat "$CASE_DIR/heartbeat-child.pid")
    fi
    # Unblock the injected launch-window hook before terminating its owner.
    printf 'cleanup\n' >&8 2>/dev/null || true
    if [[ -n "$timer_pid" ]]; then
        kill -KILL "$timer_pid" 2>/dev/null || true
    fi
    if [[ -n "$heartbeat_pid" ]]; then
        kill -KILL "$heartbeat_pid" 2>/dev/null || true
        wait "$heartbeat_pid" 2>/dev/null || true
    fi
    rm -f "$CASE_DIR/heartbeat-child.pid"
    timer_pid=""
    heartbeat_pid=""
    exec 6>&-
    exec 7>&-
    exec 8>&-
    exec 9>&-
}
trap cleanup EXIT

heartbeat_int_handler() {
    heartbeat_int_count=$((heartbeat_int_count + 1))
    stop_ut_heartbeat
}

# The long timer is deliberately TERM-ignoring and has no cleanup contract.
# The production stop path must use exact-PID KILL and then reap it. The short
# polling sleeps used by stop_ut_heartbeat remain the system sleep command.
sleep() {
    if [[ "${1:-}" == 60 ]]; then
        trap '' TERM INT
        while :; do
            IFS= read -r _ <&9 || true
        done
    fi
    command sleep "$@"
}

# scheduleHarnessWithMockTransform injects this function call between the
# timer spawn and production PID registration. It publishes the child PID,
# then waits for the parent to deliver the stop request and release the launch
# window. Bash 3.2 ignores INT for asynchronous helpers, so the INT case below
# delivers INT to this foreground caller and lets the real stop function send
# TERM to the helper.
ut_test_before_heartbeat_sleep_registration() {
    printf '%s\n' "$1" > "$CASE_DIR/heartbeat-child.pid"
    printf '%s\n' "$1" >&7
    while (( heartbeat_stop_requested == 0 )) && ! read -r _ <&8; do
        :
    done
    (( heartbeat_stop_requested != 0 )) || exit 100
}
ut_test_heartbeat_stop_requested() {
    printf '%s\n' "$heartbeat_stop_requested" >&6
}

UT_HEARTBEAT_INTERVAL=60
start_ut_heartbeat
heartbeat_pid="$UT_HEARTBEAT_PID"
read -r -t 10 timer_pid <&7 || exit 90
[[ "$timer_pid" =~ ^[0-9]+$ ]] || exit 91
if [[ "$HEARTBEAT_STOP_SIGNAL" == INT ]]; then
    trap heartbeat_int_handler INT
    kill -INT "$$" || exit 92
else
    kill "-${HEARTBEAT_STOP_SIGNAL}" "$heartbeat_pid" || exit 92
    # A trapped signal may be deferred while Bash is blocked in read. The
    # sender releases that read; the handler must not own its own wakeup.
    printf 'release\n' >&8
fi
read -r -t 10 stop_state <&6 || exit 93
[[ "$stop_state" == 1 ]] || exit 94
if [[ "$HEARTBEAT_STOP_SIGNAL" == INT && "$heartbeat_int_count" != 1 ]]; then
    exit 95
fi
heartbeat_status=0
wait "$heartbeat_pid" || heartbeat_status=$?
[[ "$heartbeat_status" == 0 ]] || exit 96
if kill -0 "$heartbeat_pid" 2>/dev/null; then
    exit 97
fi
if kill -0 "$timer_pid" 2>/dev/null; then
    exit 98
fi
rm -f "$CASE_DIR/heartbeat-child.pid"
timer_pid=""
UT_HEARTBEAT_PID=""
heartbeat_pid=""
[[ -z "$UT_HEARTBEAT_PID" ]] || exit 99
`
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
	`
	transform := func(text string) string {
		const anchor = "            heartbeat_sleep_pid=$!\n"
		if got := strings.Count(text, anchor); got != 1 {
			t.Fatalf("heartbeat registration anchor count = %d, want 1", got)
		}
		text = strings.Replace(text, anchor,
			"            ut_test_before_heartbeat_sleep_registration \"$!\"\n"+anchor, 1)
		const stopAnchor = "            heartbeat_stop_requested=1\n"
		if got := strings.Count(text, stopAnchor); got != 1 {
			t.Fatalf("heartbeat stop anchor count = %d, want 1", got)
		}
		text = strings.Replace(text, stopAnchor,
			stopAnchor+"            ut_test_heartbeat_stop_requested\n", 1)
		const ownerStop = "    kill -TERM \"${UT_HEARTBEAT_PID}\" 2>/dev/null || true\n"
		if got := strings.Count(text, ownerStop); got != 1 {
			t.Fatalf("heartbeat owner stop anchor count = %d, want 1", got)
		}
		return strings.Replace(text, ownerStop, ownerStop+"    printf 'release\\n' >&8\n", 1)
	}
	for _, signal := range []string{"TERM", "INT"} {
		t.Run(strings.ToLower(signal), func(t *testing.T) {
			out, err := scheduleHarnessWithMockTransform(t, script, mock, transform,
				"HEARTBEAT_STOP_SIGNAL="+signal)
			if err != nil {
				t.Fatalf("heartbeat registration lifecycle: %v\n%s", err, out)
			}
		})
	}
}

func TestUTHeartbeatStopDuringHelperRegistration(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
mkfifo "$CASE_DIR/heartbeat-ready"
exec 7<> "$CASE_DIR/heartbeat-ready"
helper_pid=""
timer_pid=""
restart_pid=""
caller_term_count=0
caller_seen_pid=""
publication_count=0
cleanup() {
    if [[ -z "$timer_pid" && -f "$CASE_DIR/heartbeat-timer.pid" ]]; then
        timer_pid=$(cat "$CASE_DIR/heartbeat-timer.pid")
    fi
    if [[ -z "$helper_pid" && -f "$CASE_DIR/heartbeat-helper.pid" ]]; then
        helper_pid=$(cat "$CASE_DIR/heartbeat-helper.pid")
    fi
    if [[ -n "$timer_pid" ]]; then
        kill -KILL "$timer_pid" 2>/dev/null || true
    fi
    if [[ -n "$helper_pid" ]]; then
        kill -KILL "$helper_pid" 2>/dev/null || true
        wait "$helper_pid" 2>/dev/null || true
    fi
    if [[ -n "$restart_pid" ]]; then
        kill -KILL "$restart_pid" 2>/dev/null || true
        wait "$restart_pid" 2>/dev/null || true
    fi
    timer_pid=""
    helper_pid=""
    restart_pid=""
    exec 7>&-
}
trap cleanup EXIT

function logger() { :; }
caller_term() {
    caller_term_count=$((caller_term_count + 1))
    caller_seen_pid="$UT_HEARTBEAT_PID"
    stop_ut_heartbeat
}
trap caller_term TERM

# The transformed helper reports its registered timer before the parent
# launch hook sends TERM. This keeps the outer publication race deterministic
# while also proving the published helper owns and reaps its timer.
ut_test_heartbeat_ready() {
    printf '%s\n' "$heartbeat_sleep_pid" > "$CASE_DIR/heartbeat-timer.pid"
    printf '%s\n' "$heartbeat_sleep_pid" >&7
}
ut_test_before_heartbeat_registration() {
    publication_count=$((publication_count + 1))
    helper_pid="$1"
    printf '%s\n' "$1" > "$CASE_DIR/heartbeat-helper.pid"
    read -r -t 10 timer_pid <&7 || exit 90
    [[ "$timer_pid" =~ ^[0-9]+$ ]] || exit 91
    if [[ "$publication_count" == 1 ]]; then
        kill -TERM "$$"
    fi
}

UT_HEARTBEAT_INTERVAL=60
start_ut_heartbeat
[[ "$caller_term_count" == 1 ]] || exit 92
[[ "$caller_seen_pid" == "$helper_pid" && -n "$caller_seen_pid" ]] || exit 93
[[ -z "$UT_HEARTBEAT_PID" ]] || exit 94
if kill -0 "$helper_pid" 2>/dev/null; then
    exit 95
fi
rm -f "$CASE_DIR/heartbeat-helper.pid"
helper_pid=""
if kill -0 "$timer_pid" 2>/dev/null; then
    exit 96
fi
rm -f "$CASE_DIR/heartbeat-timer.pid"
timer_pid=""
[[ "$(trap -p TERM)" == *caller_term* ]] || exit 97

# The publication fence must not poison a later generation after cancellation.
start_ut_heartbeat
restart_pid="$UT_HEARTBEAT_PID"
[[ -n "$restart_pid" ]] || exit 98
[[ "$helper_pid" == "$restart_pid" ]] || exit 99
# Transfer the second-generation owner token to restart_pid before any
# operation can fail, so EXIT cleanup never owns the same PID twice.
rm -f "$CASE_DIR/heartbeat-helper.pid"
helper_pid=""
stop_ut_heartbeat
[[ -z "$UT_HEARTBEAT_PID" ]] || exit 100
if kill -0 "$restart_pid" 2>/dev/null; then
    exit 101
fi
rm -f "$CASE_DIR/heartbeat-helper.pid"
restart_pid=""
if kill -0 "$timer_pid" 2>/dev/null; then
    exit 102
fi
rm -f "$CASE_DIR/heartbeat-timer.pid"
timer_pid=""
`
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
exit 0
	`
	transform := func(text string) string {
		const readyAnchor = "            heartbeat_sleep_pid=$!\n"
		if got := strings.Count(text, readyAnchor); got != 1 {
			t.Fatalf("heartbeat timer registration anchor count = %d, want 1", got)
		}
		text = strings.Replace(text, readyAnchor,
			readyAnchor+"            ut_test_heartbeat_ready\n", 1)
		const publicationAnchor = "    UT_HEARTBEAT_PID=$!\n"
		if got := strings.Count(text, publicationAnchor); got != 1 {
			t.Fatalf("heartbeat publication anchor count = %d, want 1", got)
		}
		return strings.Replace(text, publicationAnchor,
			"    ut_test_before_heartbeat_registration \"$!\"\n"+publicationAnchor, 1)
	}
	out, err := scheduleHarnessWithMockTransform(t, script, mock, transform)
	if err != nil {
		t.Fatalf("heartbeat helper registration lifecycle: %v\n%s", err, out)
	}
}

func TestLightIssuesOverlapPreservesReportsAndFailures(t *testing.T) {
	t.Parallel()
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$*" == *example/light-package* ]]; then
 printf 'light-start\n'
 touch "$CASE_DIR/light-started"
 while [[ ! -e "$CASE_DIR/serial-started" ]]; do sleep 0.01; done
 printf 'light-end\n'
 exit "$LIGHT_STATUS"
fi
exit 99
`
	for _, tc := range []struct {
		name, lightStatus, serialStatus string
	}{
		{name: "success", lightStatus: "0", serialStatus: "0"},
		{name: "light-failure", lightStatus: "7", serialStatus: "0"},
		{name: "light-undrained", lightStatus: "125", serialStatus: "0"},
		{name: "serial-failure", lightStatus: "0", serialStatus: "9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := `source ./run_ut.sh UT
function logger() { :; }
trap handle_ut_termination TERM
start_light_race example/light-package 2
start_ut_command serial 'exclusive issues package' bash -c '
 printf "serial-start\n"
 touch "$CASE_DIR/serial-started"
 while [[ ! -e "$CASE_DIR/light-started" ]]; do sleep 0.01; done
 printf "serial-end\n"
 exit "$SERIAL_STATUS"
'
serial_status=0
finish_ut_command || serial_status=$?
light_status=0
finish_light_race || light_status=$?
[[ "$serial_status" == "$SERIAL_STATUS" ]] || exit 90
[[ "$light_status" == "$LIGHT_STATUS" ]] || exit 91
if [[ "$LIGHT_STATUS" == 125 ]]; then
 retained_report=$LIGHT_RACE_REPORT
 UT_LINK_DIR="$CASE_DIR/link-slots"
 UT_LINK_PARALLEL=1
 mkdir "$UT_LINK_DIR"
 touch "$UT_LINK_DIR/slot-0"
 [[ -z "$CURRENT_UT_PID$LIGHT_RACE_JOB_PID" && -s "$retained_report" ]] || exit 94
 cleanup_light_link_gate; [[ "$?" == 125 ]] || exit 95
 start_light_race example/light-package 2; [[ "$?" == 125 ]] || exit 96
 trap 'status=$?; [[ -s "$retained_report" && -f "$UT_LINK_DIR/slot-0" && "$(cat "$UT_REPORT")" == $'"'"'serial-start\nserial-end'"'"' ]] || status=97; exit "$status"' EXIT
 kill -TERM "$$"
 exit 98
fi
[[ -z "$CURRENT_UT_PID$LIGHT_RACE_JOB_PID$LIGHT_RACE_REPORT" ]] || exit 92
report=$(cat "$UT_REPORT")
[[ "$report" == $'serial-start\nserial-end\nlight-start\nlight-end' ]] || { printf 'REPORT=%q\n' "$report"; exit 93; }
`
			out, err := scheduleHarnessWithMock(t, script, mock,
				"LIGHT_STATUS="+tc.lightStatus, "SERIAL_STATUS="+tc.serialStatus)
			if tc.lightStatus == "125" {
				exit, ok := err.(*exec.ExitError)
				if !ok || exit.ExitCode() != 125 {
					t.Fatalf("undrained overlap: %v\n%s", err, out)
				}
			} else if err != nil {
				t.Fatalf("overlap: %v\n%s", err, out)
			}
		})
	}
}

func TestLightIssuesCancellationStopsWritersBeforeMerge(t *testing.T) {
	t.Parallel()
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$*" == *example/light-package* ]]; then
 trap 'printf "light-stopped\\n"; exit 143' TERM
 printf 'light-start\n'
 touch "$CASE_DIR/light-started"
 while :; do sleep 0.01; done
fi
exit 99
`
	script := `source ./run_ut.sh UT
function logger() { :; }
trap handle_ut_termination TERM
trap 'printf "\nCANCEL_REPORT\n"; cat "$UT_REPORT"' EXIT
start_light_race example/light-package 2
start_ut_command serial 'exclusive issues package' bash -c '
 trap '\''printf "serial-stopped\n"; exit 143'\'' TERM
 printf "serial-start\n"
 touch "$CASE_DIR/serial-started"
 while :; do sleep 0.01; done
'
while [[ ! -e "$CASE_DIR/light-started" || ! -e "$CASE_DIR/serial-started" ]]; do sleep 0.01; done
kill -TERM "$$"
`
	out, err := scheduleHarnessWithMock(t, script, mock)
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 143 {
		t.Fatalf("expected TERM exit 143: %v\n%s", err, out)
	}
	if !strings.HasSuffix(string(out), "CANCEL_REPORT\nserial-start\nserial-stopped\nlight-start\nlight-stopped\n") {
		t.Fatalf("writer was not stopped before merging: %s", out)
	}
}

func TestRunTestsPlacesHNSWBeforeLightIssuesOverlap(t *testing.T) {
	t.Parallel()
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$*" == *pkg/vectorindex/hnsw* && "$*" == *pkg/light-package* ]]; then
 printf 'light-with-hnsw\n'
 touch "$CASE_DIR/hnsw-done"
 exit 0
fi
if [[ "$*" == *pkg/vectorindex/hnsw* ]]; then
 printf 'hnsw\n'
 touch "$CASE_DIR/hnsw-done"
 exit 0
fi
if [[ "$*" == *pkg/light-package* ]]; then
 if [[ -n "${EXPECTED_LIGHT_PARALLEL:-}" ]]; then
  case " $* " in
   *" -p ${EXPECTED_LIGHT_PARALLEL} "*) ;;
   *) printf 'unexpected light parallelism: %s\n' "$*" >&2; exit 96 ;;
  esac
 fi
 if [[ "$EXPECT_OVERLAP" == 1 ]]; then
  [[ -e "$CASE_DIR/hnsw-done" ]] || exit 81
 fi
 printf 'light\n'
 touch "$CASE_DIR/light-started"
 if [[ "$EXPECT_OVERLAP" == 1 ]]; then
  while [[ ! -e "$CASE_DIR/serial-started" ]]; do sleep 0.01; done
 fi
 printf 'light-end\n'
 exit 0
fi
if [[ "$*" == *pkg/tests/issues* ]]; then
 printf 'serial\n'
 touch "$CASE_DIR/serial-started"
 if [[ "$EXPECT_OVERLAP" == 1 ]]; then
  while [[ ! -e "$CASE_DIR/light-started" ]]; do sleep 0.01; done
 fi
 printf 'serial-end\n'
 exit 0
fi
if [[ "$*" == *pkg/tests/embedded* ]]; then
 if [[ "$*" == *' -c '* ]]; then
  printf 'prebuild-start\n'
  touch "$CASE_DIR/prebuild-started"
  if [[ "$EXPECT_PREBUILD_ACTIVE" == 1 ]]; then
   while [[ ! -e "$CASE_DIR/serial-started" ]]; do sleep 0.01; done
  fi
  printf 'prebuild-end\n'
  exit 0
 fi
 # Cluster admission does not bound a waiting binary's memory or linking.
 # Check the real run_tests -> run_embedded_tests command boundary.
 [[ " $* " == *' -p 1 '* ]] || { printf 'unexpected embedded parallelism: %s\n' "$*" >&2; exit 97; }
 printf 'embedded\n'
 exit "${EMBEDDED_STATUS:-0}"
fi
if [[ "$*" == *pkg/backup* ]]; then printf 'heavy\n'; exit 0; fi
exit 0
`
	type lightScheduleCase struct {
		name, parallel, lightParallel, expectedLightParallel, overlap, overlapParallel, expectOverlap, expected, expectedStatus, forceLaunchFailure, prebuild, expectPrebuildActive, embeddedStatus string
		// hnswInLight is UT_HNSW_IN_LIGHT; empty keeps the exclusive HNSW stage.
		hnswInLight string
	}
	cases := []lightScheduleCase{
		{name: "default-off", parallel: "6", lightParallel: "__default__", expectedLightParallel: "6", overlap: "__default__", overlapParallel: "2", expectOverlap: "0", expected: "light\nlight-end\nhnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0"},
		{name: "default-eight-slots", parallel: "8", lightParallel: "__default__", expectedLightParallel: "8", overlap: "0", overlapParallel: "2", expectOverlap: "0", expected: "light\nlight-end\nhnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0"},
		{name: "explicit-six-slots", parallel: "8", lightParallel: "6", expectedLightParallel: "6", overlap: "0", overlapParallel: "2", expectOverlap: "0", expected: "light\nlight-end\nhnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0"},
		{name: "overlap", parallel: "6", lightParallel: "__default__", expectedLightParallel: "2", overlap: "1", overlapParallel: "2", expectOverlap: "1", expected: "hnsw\nserial\nserial-end\nlight\nlight-end", expectedStatus: "0", forceLaunchFailure: "0"},
		{name: "sequential-explicit-off", parallel: "6", lightParallel: "__default__", expectedLightParallel: "6", overlap: "0", overlapParallel: "2", expectOverlap: "0", expected: "light\nlight-end\nhnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0"},
		{name: "sequential-single-slot", parallel: "1", lightParallel: "6", expectedLightParallel: "1", overlap: "0", overlapParallel: "2", expectOverlap: "0", expected: "light\nlight-end\nhnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0"},
		{name: "single-slot-guard", parallel: "1", lightParallel: "6", expectedLightParallel: "1", overlap: "1", overlapParallel: "2", expectOverlap: "0", expected: "light\nlight-end\nhnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0"},
		{name: "embedded-failure", parallel: "6", lightParallel: "6", expectedLightParallel: "6", overlap: "0", overlapParallel: "2", expectOverlap: "0", expectedStatus: "1", forceLaunchFailure: "0", embeddedStatus: "7"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			script := `if [[ "$UT_OVERLAP_VALUE" == "__default__" ]]; then unset UT_OVERLAP_LIGHT; fi
if [[ "$UT_LIGHT_PARALLEL_VALUE" == "__default__" ]]; then unset UT_LIGHT_PARALLEL; else UT_LIGHT_PARALLEL="$UT_LIGHT_PARALLEL_VALUE"; fi
source ./run_ut.sh UT
function logger() { :; }
function make() { :; }
function egrep() { echo fake.pb.go; }
	MO_CL_CUDA=1
	UT_SHARD=all
UT_PARALLEL=${UT_PARALLEL_VALUE}
if [[ "$UT_OVERLAP_VALUE" != "__default__" ]]; then UT_OVERLAP_LIGHT=${UT_OVERLAP_VALUE}; fi
UT_OVERLAP_LIGHT_PARALLEL=${OVERLAP_PARALLEL_VALUE}
UT_OVERLAP_PLAN=0
UT_PREBUILD_EMBEDDED=${PREBUILD_VALUE:-0}
if [[ "$FORCE_LIGHT_LAUNCH_FAILURE" == 1 ]]; then
 function start_light_race() { return 1; }
fi
function go() {
 if [[ "$1" == clean ]]; then return 0; fi
 if [[ "$1" != list ]]; then return 0; fi
 if [[ "$*" == *"./pkg/sql/plan"* ]]; then echo github.com/matrixorigin/matrixone/pkg/sql/plan; return 0; fi
 if [[ "$*" == *"./pkg/vm/engine/test"* ]]; then echo github.com/matrixorigin/matrixone/pkg/vm/engine/test; return 0; fi
 if [[ "$*" == *"./pkg/vectorindex/hnsw"* ]]; then echo github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw; return 0; fi
 if [[ "$*" == *"./pkg/tests/issues"* ]]; then echo github.com/matrixorigin/matrixone/pkg/tests/issues; return 0; fi
 if [[ "$*" == *"./pkg/backup"* ]]; then echo github.com/matrixorigin/matrixone/pkg/backup; return 0; fi
 if [[ "$*" == *"./..."* ]]; then
  printf '%s\n' github.com/matrixorigin/matrixone/pkg/{sql/plan,vm/engine/test,vectorindex/hnsw,tests/issues,tests/embedded,light-package,backup}
 fi
}
function list_embedded_cluster_test_packages() { echo github.com/matrixorigin/matrixone/pkg/tests/embedded; }
function run_engine_race_shards() { printf 'engine\n' > "$ENGINE_RACE_REPORT"; return 0; }
function run_plan_race_shards() { return 0; }
trap handle_ut_termination TERM
run_tests
[[ "$UT_TEST_STATUS" == "$EXPECTED_STATUS" ]] || { cat "$UT_REPORT" "$UT_STDERR"; exit 90; }
if [[ -n "$EMBEDDED_STATUS" ]]; then
 [[ "$(grep -c '^embedded$' "$UT_REPORT")" == 1 ]] || exit 97
 grep -q "event=finish stage=embedded label=embedded-cluster race-test packages status=${EMBEDDED_STATUS}" "$UT_CHECKPOINT" || exit 98
fi
if [[ "$EXPECTED_STATUS" != 0 ]]; then exit 0; fi
[[ -z "$CURRENT_UT_PID$LIGHT_RACE_JOB_PID$ENGINE_RACE_JOB_PID$PLAN_RACE_JOB_PID" ]] || exit 91
report=$(cat "$UT_REPORT")
[[ "$report" == *"$EXPECTED_REPORT"* ]] || { printf 'REPORT=%q\n' "$report"; exit 92; }
if [[ "$PREBUILD_VALUE" == 1 ]]; then
 [[ -e "$CASE_DIR/prebuild-started" && -e "$CASE_DIR/serial-started" ]] || exit 93
 [[ "$(grep -c 'event=start stage=embedded-prebuild' "$UT_CHECKPOINT")" -ge 1 ]] || exit 94
 [[ "$(grep -c 'event=join-start stage=embedded-prebuild' "$UT_CHECKPOINT")" == 1 ]] || exit 95
 [[ "$(grep -c 'event=join-finish stage=embedded-prebuild' "$UT_CHECKPOINT")" == 1 ]] || exit 96
fi
`
			runCase := func(caseData lightScheduleCase) ([]byte, error) {
				hnswInLight := caseData.hnswInLight
				if hnswInLight == "" {
					hnswInLight = "0"
				}
				return scheduleHarnessWithMock(t, script, mock,
					"UT_HNSW_IN_LIGHT="+hnswInLight,
					"UT_PARALLEL_VALUE="+caseData.parallel,
					"UT_LIGHT_PARALLEL_VALUE="+caseData.lightParallel,
					"UT_OVERLAP_VALUE="+caseData.overlap,
					"OVERLAP_PARALLEL_VALUE="+caseData.overlapParallel,
					"EXPECT_OVERLAP="+caseData.expectOverlap,
					"EXPECTED_LIGHT_PARALLEL="+caseData.expectedLightParallel,
					"EXPECTED_STATUS="+caseData.expectedStatus,
					"EXPECTED_REPORT="+caseData.expected,
					"FORCE_LIGHT_LAUNCH_FAILURE="+caseData.forceLaunchFailure,
					"PREBUILD_VALUE="+caseData.prebuild,
					"EXPECT_PREBUILD_ACTIVE="+caseData.expectPrebuildActive,
					// Keep the optional prebuild path deterministic even when the
					// host's /tmp free-space guard is close to its production threshold.
					"UT_PREBUILD_MIN_FREE_KB=1",
					"EMBEDDED_STATUS="+caseData.embeddedStatus)
			}
			out, err := runCase(tc)
			if err != nil {
				t.Fatalf("scheduler: %v\n%s", err, out)
			}
			if tc.name != "default-off" {
				return
			}

			// Keep the existing subtest identity set stable while adding the
			// new budget and fallback counterexamples as same-test harness runs.
			for _, extra := range []lightScheduleCase{
				// HNSW joins the light wave: one light command carries it and no
				// exclusive HNSW command runs.
				{name: "hnsw-in-light", parallel: "8", lightParallel: "__default__", expectedLightParallel: "8", overlap: "0", overlapParallel: "2", expectOverlap: "0", expected: "light-with-hnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0", hnswInLight: "1"},
				{name: "explicit-light-six", parallel: "6", lightParallel: "6", expectedLightParallel: "6", overlap: "0", overlapParallel: "2", expectOverlap: "0", expected: "light\nlight-end\nhnsw\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "0"},
				{name: "overlap-capped", parallel: "6", lightParallel: "1", expectedLightParallel: "1", overlap: "1", overlapParallel: "4", expectOverlap: "1", expected: "hnsw\nserial\nserial-end\nlight\nlight-end", expectedStatus: "0", forceLaunchFailure: "0"},
				{name: "overlap-fallback-capped", parallel: "6", lightParallel: "1", expectedLightParallel: "1", overlap: "1", overlapParallel: "4", expectOverlap: "0", expected: "hnsw\nlight\nlight-end\nserial\nserial-end", expectedStatus: "0", forceLaunchFailure: "1"},
				{name: "reject-zero-light-budget", parallel: "6", lightParallel: "0", overlap: "0", overlapParallel: "2", expectOverlap: "0", expectedStatus: "1", forceLaunchFailure: "0"},
				{name: "reject-malformed-light-budget", parallel: "6", lightParallel: "not-a-number", overlap: "0", overlapParallel: "2", expectOverlap: "0", expectedStatus: "1", forceLaunchFailure: "0"},
			} {
				out, err = runCase(extra)
				if err != nil {
					t.Fatalf("scheduler case %s: %v\n%s", extra.name, err, out)
				}
			}

			wrong := tc
			wrong.expectedLightParallel = "3"
			if out, err = runCase(wrong); err == nil {
				t.Fatalf("scheduler accepted an intentionally wrong light budget assertion\n%s", out)
			}

			prebuild := tc
			prebuild.prebuild = "1"
			prebuild.expectPrebuildActive = "1"
			if out, err = runCase(prebuild); err != nil {
				t.Fatalf("default prebuild dispatch: %v\n%s", err, out)
			}
		})
	}
}

// One outstanding TERM at a time tests parser reentry without a signal flood.
// The main PID comes from Go; the subshell PID comes from its parent's $!.
func TestFixturePIDDuringAcknowledgedTERM(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	script := scheduleFixturePID + `
set -e
scratch=$1
fixture_self_pid main
printf 'MAIN %s\n' "$main"
mkfifo "$scratch/child" "$scratch/ack"
exec 8<>"$scratch/child" 7<>"$scratch/ack"
(fixture_self_pid child; printf '%s\n' "$child" >&8) &
child_pid=$!
read -r observed <&8
wait "$child_pid"
printf 'CHILD %s %s\n' "$observed" "$child_pid"
handled=0
pending_ack=0
trap 'fixture_self_pid trap_pid; [[ "$trap_pid" == "$main" ]] || exit 97; handled=$((handled+1)); pending_ack=1' TERM
(
 # Unblock the main loop on protocol failure as well as normal completion.
 trap ': > "$scratch/done"' EXIT
 for ((j=0; j<200; j++)); do
  kill -TERM "$main"
  read -r acknowledgment sequence pending <&7
  [[ "$acknowledgment" == ack && "$sequence" == "$((j+1))" && "$pending" == 0 ]] || exit 98
 done
) &
sender=$!
trap 'kill "$sender" 2>/dev/null || :; wait "$sender" 2>/dev/null || :' EXIT
while [[ ! -f "$scratch/done" ]]; do
 # ACK means the previous trap has returned, so the sender can safely issue
 # the next TERM. Publishing it inside the trap can lose that next signal.
 if (( pending_ack )); then
  pending_ack=0
  printf 'ack %s %s\n' "$handled" "$pending_ack" >&7
 fi
 # Reenter BASHPID expansion in modern Bash. The legacy fallback spawns
 # a child, whose output can be interrupted by TERM; its PID is checked
 # at startup, in the subshell, and by each TERM handler instead.
 if [[ -n "${BASHPID:-}" ]]; then
  fixture_self_pid observed
  [[ "$observed" == "$main" ]] || exit 99
 fi
done
wait "$sender"
trap - EXIT
printf 'TERMS %s\n' "$handled"
`
	root := t.TempDir()
	cmd := exec.CommandContext(ctx, "bash", "-c", script, "fixture-pid", root)
	cmd.Env = append(os.Environ(), "CASE_DIR="+root)
	out, err, diagnostic := runScheduleHarnessCommand(ctx, cmd, root)
	if err != nil {
		t.Fatalf("PID helper signal execution: %v\n%s\n%s", err, out, diagnostic)
	}
	mainPID := strconv.Itoa(cmd.Process.Pid)
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != 3 || lines[0] != "MAIN "+mainPID || lines[2] != "TERMS 200" {
		t.Fatalf("unexpected PID/TERM result: %s", out)
	}
	child := strings.Fields(lines[1])
	if len(child) != 3 || child[0] != "CHILD" || child[1] != child[2] || child[1] == mainPID {
		t.Fatalf("subshell did not identify its actual process: %s", out)
	}
}

func TestGoldLinkerFollowsTheToolchain(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// A fake compiler accepts -fuse-ld=gold unless it is named "nogold".
	compiler := func(name string) string {
		path := filepath.Join(dir, name)
		body := "#!/bin/bash\n[[ \"$(basename \"$0\")\" != nogold* ]] || exit 1\nfor a; do [[ \"$a\" != -o ]] || out=1; done\n[[ -n \"$out\" ]] && exit 0 || exit 2\n"
		if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	gold, noGold := compiler("gold-cc"), compiler("nogold-cc")
	for _, tc := range []struct {
		name, cc, cxx, knob, initial, want string
	}{
		{"both-accept", gold, gold, "1", "-lm", "-lm -fuse-ld=gold"},
		{"cxx-lacks-gold", gold, noGold, "1", "-lm", "-lm"},
		{"cc-lacks-gold", noGold, gold, "1", "-lm", "-lm"},
		{"disabled", gold, gold, "0", "-lm", "-lm"},
		{"caller-linker-kept", gold, gold, "1", "-lm -fuse-ld=lld", "-lm -fuse-ld=lld"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			script := `source ./run_ut.sh UT
function logger() { :; }
CGO_LDFLAGS="$INITIAL"
enable_gold_linker
printf 'flags=%s\n' "$CGO_LDFLAGS"
`
			out, err := scheduleHarness(t, script, "CC="+tc.cc, "CXX="+tc.cxx, "UT_GOLD_LINKER="+tc.knob, "INITIAL="+tc.initial)
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			if !strings.Contains(string(out), "flags="+tc.want+"\n") {
				t.Fatalf("got %s, want flags=%s", out, tc.want)
			}
		})
	}
}

func TestIssuesJoinEmbeddedPoolOnPooledProfile(t *testing.T) {
	t.Parallel()
	mock := "#!/bin/bash\nexit 0\n"
	for _, tc := range []struct {
		name, poolIssues, issuesBatches string
		wantPooled                      bool
	}{
		{"pooled-profile", "1", "8", true},
		{"opt-out", "0", "8", false},
		{"four-issue-batches", "1", "4", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			script := `source ./run_ut.sh UT
function logger() { :; }
function make() { :; }
function egrep() { echo fake.pb.go; }
MO_CL_CUDA=1
UT_SHARD=all
UT_PARALLEL=8 OSTYPE_PREFIX=linux UT_EMBEDDED_BATCHES=4 UT_EMBEDDED_PACKAGE_PARALLEL=4
UT_ISSUES_BATCH_PARALLEL=4 UT_OVERLAP_PLAN=0 UT_PREBUILD_EMBEDDED=0
function go() {
 if [[ "$1" != list ]]; then return 0; fi
 if [[ "$*" == *"./pkg/sql/plan"* ]]; then echo github.com/matrixorigin/matrixone/pkg/sql/plan; return 0; fi
 if [[ "$*" == *"./pkg/vm/engine/test"* ]]; then echo github.com/matrixorigin/matrixone/pkg/vm/engine/test; return 0; fi
 if [[ "$*" == *"./pkg/vectorindex/hnsw"* ]]; then echo github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw; return 0; fi
 if [[ "$*" == *"./pkg/tests/issues"* ]]; then echo github.com/matrixorigin/matrixone/pkg/tests/issues; return 0; fi
 if [[ "$*" == *"./pkg/backup"* ]]; then echo github.com/matrixorigin/matrixone/pkg/backup; return 0; fi
 if [[ "$*" == *"./..."* ]]; then
  printf '%s\n' github.com/matrixorigin/matrixone/pkg/{sql/plan,vm/engine/test,vectorindex/hnsw,tests/issues,tests/embedded,light-package,backup}
 fi
}
function list_embedded_cluster_test_packages() { echo github.com/matrixorigin/matrixone/pkg/tests/embedded; }
function run_engine_race_shards() { printf 'engine\n' > "$ENGINE_RACE_REPORT"; return 0; }
function run_plan_race_shards() { return 0; }
function run_race_test_batches() { printf '%s\n' "$1" >> "$CASE_DIR/serial"; : > "$PREBUILT_RACE_REPORT"; return 0; }
function run_embedded_tests() { printf '%s\n' "$1" > "$CASE_DIR/embedded-scope"; return 0; }
trap handle_ut_termination TERM
run_tests
[[ "$UT_TEST_STATUS" == 0 ]] || exit 90
grep -Fxq github.com/matrixorigin/matrixone/pkg/tests/embedded "$CASE_DIR/embedded-scope" || exit 91
if [[ "$WANT_POOLED" == true ]]; then
 grep -Fxq github.com/matrixorigin/matrixone/pkg/tests/issues "$CASE_DIR/embedded-scope" || exit 92
 [[ ! -e "$CASE_DIR/serial" ]] || exit 93
else
 ! grep -Fxq github.com/matrixorigin/matrixone/pkg/tests/issues "$CASE_DIR/embedded-scope" || exit 94
 [[ "$(cat "$CASE_DIR/serial")" == github.com/matrixorigin/matrixone/pkg/tests/issues ]] || exit 95
fi
`
			out, err := scheduleHarnessWithMock(t, script, mock, "UT_POOL_ISSUES="+tc.poolIssues,
				"UT_ISSUES_BATCHES="+tc.issuesBatches, "WANT_POOLED="+strconv.FormatBool(tc.wantPooled))
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		})
	}
}

func TestLightScopeStartsLongestProfiledPackagesFirst(t *testing.T) {
	t.Parallel()
	profile := filepath.Join(t.TempDir(), "light.tsv")
	body := "# comment\nslow\t90000\nmid\t30000\nbad\t0\nabsent\t50000\nalso-bad\tx\n"
	if err := os.WriteFile(profile, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, profile, want string
	}{
		// Profiled packages lead by cost; the rest keep their input order.
		{"profiled", profile, "a,mid,b,slow,bad,c|slow,mid,a,b,bad,c"},
		{"missing-profile", profile + ".none", "a,mid,b,slow|a,mid,b,slow"},
		{"no-profile", "", "b,a|b,a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			in, want, _ := strings.Cut(tc.want, "|")
			script := `source ./run_ut.sh UT
function logger() { echo "logger $*" >&2; }
scope=$(printf '%s\n' ${INPUT//,/ })
order_scope_by_cost "$scope" "$PROFILE" | paste -sd, - | sed 's/^/order=/'
`
			out, err := scheduleHarness(t, script, "INPUT="+in, "PROFILE="+tc.profile)
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			if !strings.Contains(string(out), "order="+want+"\n") {
				t.Fatalf("got %s, want order=%s", out, want)
			}
		})
	}
}

func TestPlanWarmBuildsThePlanWaveBinary(t *testing.T) {
	t.Parallel()
	// The mock go writes the -o file, records its arguments and niceness, and
	// fails or blocks on request.
	mock := `#!/bin/bash
[[ "$1" == test && " $* " == *" -c "* ]] || exit 0
out=""
prev=""
for a; do [[ "$prev" == -o ]] && out=$a; prev=$a; done
printf '%s\n' "$*" > "$CASE_DIR/warm-args"
printf '%s\n' "$(ps -o ni= -p $$ | tr -d ' ')" > "$CASE_DIR/warm-nice"
case "$WARM_MODE" in
 fail) printf partial > "$out"; exit 7 ;;
 block) printf ready > "$CASE_DIR/warm-ready"; while :; do sleep 0.05; done ;;
esac
printf binary > "$out"
`
	for _, tc := range []struct {
		name, knob, mode string
		wantStarted      bool
		wantBinary       bool
	}{
		{"built", "1", "ok", true, true},
		{"failed-build-removed", "1", "fail", true, false},
		{"disabled", "0", "ok", false, false},
		{"stopped", "1", "block", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			script := `source ./run_ut.sh UT
function logger() { echo "logger $*"; }
G_WKSP=$CASE_DIR G_TS=ts
GO_RACE_TEST_FLAGS=(-race) TAGS=matrixone_test
start_plan_warm github.com/matrixorigin/matrixone/pkg/sql/plan
[[ -n "$PLAN_WARM_PID" ]] && echo started=1 || echo started=0
if [[ "$WARM_MODE" == block ]]; then
  until [[ -e "$CASE_DIR/warm-ready" ]]; do sleep 0.05; done
  stop_plan_warm
else
  join_plan_warm
fi
echo "pid=$PLAN_WARM_PID"
[[ -e "$(plan_race_test_binary_path)" ]] && echo binary=1 || echo binary=0
[[ "$(plan_race_test_binary_path)" == "$CASE_DIR/ts-plan-race.test" ]] && echo path=ok
[[ -e "$CASE_DIR/warm-nice" ]] && echo "nice=$(cat "$CASE_DIR/warm-nice")"
[[ -e "$CASE_DIR/warm-args" ]] && echo "args=$(cat "$CASE_DIR/warm-args")"
true
`
			out, err := scheduleHarnessWithMock(t, script, mock, "UT_PLAN_WARM="+tc.knob, "WARM_MODE="+tc.mode)
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			text := string(out)
			want := []string{"pid=\n", "path=ok\n",
				fmt.Sprintf("started=%d\n", map[bool]int{false: 0, true: 1}[tc.wantStarted]),
				fmt.Sprintf("binary=%d\n", map[bool]int{false: 0, true: 1}[tc.wantBinary])}
			for _, w := range want {
				if !strings.Contains(text, w) {
					t.Fatalf("missing %q in\n%s", w, text)
				}
			}
			if tc.wantStarted && (!strings.Contains(text, "nice=19\n") ||
				!strings.Contains(text, " -race ") ||
				!strings.Contains(text, " -c -o ") ||
				!strings.Contains(text, "/ts-plan-race.test github.com/matrixorigin/matrixone/pkg/sql/plan\n")) {
				t.Fatalf("warm build must run at nice 19 as the plan wave's go test -c:\n%s", text)
			}
			if tc.mode == "fail" && !strings.Contains(text, "plan race warm build exited 7") {
				t.Fatalf("failed warm build not reported:\n%s", text)
			}
		})
	}
}

func TestClusterTemplateDirIsPerRunAndRemovedOnExit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, knob string
		want       bool
	}{
		{"enabled", "1", true},
		{"disabled", "0", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			script := `source ./run_ut.sh UT
function logger() { echo "logger $*"; }
# The run_ut.sh that runs this test exports its own template directory.
unset MO_EMBED_CLUSTER_TEMPLATE_DIR
TMPDIR=$CASE_DIR prepare_cluster_templates
echo "dir=${MO_EMBED_CLUSTER_TEMPLATE_DIR:-}"
if [[ -n "${MO_EMBED_CLUSTER_TEMPLATE_DIR:-}" ]]; then
  [[ -d "$MO_EMBED_CLUSTER_TEMPLATE_DIR" ]] && echo exists=1
  # A child process sees the directory and may fill it.
  bash -c 'mkdir -p "$MO_EMBED_CLUSTER_TEMPLATE_DIR/v1-basic-cn2/7/data"' && echo child=1
fi
true
`
			out, err := scheduleHarnessWithMock(t, script, "#!/bin/bash\nexit 0\n", "UT_CLUSTER_TEMPLATE="+tc.knob)
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			text := string(out)
			start := strings.Index(text, "dir=")
			if start < 0 {
				t.Fatalf("no dir line in\n%s", text)
			}
			dir := strings.SplitN(text[start+len("dir="):], "\n", 2)[0]
			if !tc.want {
				if dir != "" {
					t.Fatalf("disabled run exported %q", dir)
				}
				return
			}
			if !strings.Contains(dir, "mo-ut-cluster-templates.") ||
				!strings.Contains(text, "exists=1\n") || !strings.Contains(text, "child=1\n") {
				t.Fatalf("template directory not prepared:\n%s", text)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("template directory %s survived the run: %v", dir, err)
			}
		})
	}
}
