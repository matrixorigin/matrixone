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
	"strings"
	"testing"
	"time"
)

// The pooled embedded wave runs each root exactly once: a rotated root from
// the package's race binary, every other root from the binary built without
// -race. Each test binary here applies -test.run and -test.skip itself and
// records what it ran.
func TestEmbeddedPoolRunsOnlyRacyRootsUnderRace(t *testing.T) {
	t.Parallel()
	mock := `#!/bin/bash
case "$1" in
 version) exit 0 ;;
 env) printf '\n'; exit 0 ;;
 list)
  package=${!#}; leaf=${package##*/}
  mkdir -p "$CASE_DIR/package-$leaf"
  printf 'package fixture\n' > "$CASE_DIR/package-$leaf/fixture_test.go"
  printf '%s\t%s\nfixture_test.go\n' "$CASE_DIR/package-$leaf" "$package"
  exit 0 ;;
 test)
  [[ " $* " == *' -c '* ]] || exit 90
  package=${!#}; leaf=${package##*/}
  race=0; [[ " $* " == *' -race '* ]] && race=1
  parallel=$(sed -n 's/.* -p \([0-9]*\) .*/\1/p' <<< " $* ")
  printf '%s %s %s\n' "$leaf" "$race" "$parallel" >> "$CASE_DIR/compiles"
  [[ "$MODE" != norace-build-failure || "$race" == 1 || "$leaf" != dml ]] || exit 7
  roots='TestA TestB TestC TestD'
  [[ "$leaf" != issues ]] || roots='TestA TestB TestC TestD TestE TestF TestG TestH'
  while [[ "$1" != -o ]]; do shift; done
  {
   printf '#!/bin/bash\n'
   printf '# owner=%s\n# race=%s\n' "$package" "$race"
   printf 'run=""; skip=""\n'
   printf 'for arg; do case "$arg" in -test.run=*) run=${arg#*=} ;; -test.skip=*) skip=${arg#*=} ;; esac; done\n'
   printf 'for root in %s; do\n' "$roots"
   printf ' if [[ -z "$run" ]]; then printf "%%s\\n" "$root"; continue; fi\n'
   printf ' [[ "$root" =~ $run ]] || continue\n'
   printf ' [[ -n "$skip" && "$root" =~ $skip ]] && continue\n'
   printf ' printf "%%s %%s %%s\\n" %q "$root" %q >> "$CASE_DIR/executed"\n' "$leaf" "$race"
   printf 'done\n'
  } > "$2"
  chmod +x "$2"
  exit 0 ;;
 tool)
  [[ "$2" == test2json ]] || exit 91
  shift 2
  package=""
  while [[ "$1" != */*.test ]]; do
   case "$1" in -p) package=$2; shift ;; esac
   shift
  done
  binary=$1
  grep -Fxq "# owner=$package" "$binary" || exit 92
  "$binary" "$@" || exit 93
  printf '{"Action":"pass","Package":"%s"}\n' "$package"
  exit 0 ;;
esac
exit 94
`
	script := `source ./run_ut.sh UT
function logger() { printf '%s %s\n' "$1" "$2" >> "$CASE_DIR/messages"; }
trap handle_ut_termination TERM
UT_PARALLEL=8 OSTYPE_PREFIX=linux UT_EMBEDDED_BATCHES=4 UT_EMBEDDED_PACKAGE_PARALLEL=4
UT_PREBUILD_MIN_FREE_KB=1 UT_TIMEOUT=17 TAGS=matrixone_test
UT_EMBEDDED_RACE_SCOPE=rotate
root=github.com/matrixorigin/matrixone/pkg/tests
scope="$root/upgrade"$'\n'"$root/arrowload"$'\n'"$root/sqlintegration/multicn"$'\n'"$root/dml"$'\n'"$root/sqlintegration"$'\n'"$root/issues"
shard_engine=1 engine_package=example/engine engine_race_parallel=3
function run_engine_stage() { ENGINE_STAGE_DONE=1; }
# TestZ is selected in source but missing from the binary: harmless.
function list_racy_test_roots() {
 local dir
 printf '%s\n' "$@" > "$CASE_DIR/classified"
 for dir; do
  case "${dir##*/package-}" in
   upgrade) printf '%s\tTestB\n' "$dir" ;;
   dml) printf '%s\tTestC\n%s\tTestZ\n' "$dir" "$dir" ;;
   issues) printf '%s\tTestA\n%s\tTestH\n' "$dir" "$dir" ;;
  esac
 done
}
: > "$CASE_DIR/executed"
status=0
run_embedded_tests "$scope" || status=$?
[[ "$status" == 0 ]] || { cat "$CASE_DIR/messages" >&2; exit 95; }
# Every package compiled once with -race (one compiler process) and once
# without (several compiler processes).
for leaf in upgrade arrowload multicn dml sqlintegration issues; do
 [[ $(grep -c "^$leaf 1 1$" "$CASE_DIR/compiles") == 1 ]] || { cat "$CASE_DIR/compiles" >&2; exit 96; }
 [[ $(grep -c "^$leaf 0 4$" "$CASE_DIR/compiles") == 1 ]] || { cat "$CASE_DIR/compiles" >&2; exit 97; }
done
# The classifier saw each package with a binary without -race, once.
classified=6; [[ "$MODE" != norace-build-failure ]] || classified=5
[[ $(sort -u "$CASE_DIR/classified" | wc -l) == "$classified" && $(wc -l < "$CASE_DIR/classified") == "$classified" ]] || exit 98
# Each root ran exactly once.
[[ $(wc -l < "$CASE_DIR/executed") == 28 ]] || { sort "$CASE_DIR/executed" >&2; exit 99; }
[[ -z "$(cut -d' ' -f1,2 "$CASE_DIR/executed" | sort | uniq -d)" ]] || exit 100
if [[ "$MODE" == norace-build-failure ]]; then
 # dml has no binary without -race: all of its roots keep the race binary.
 expected=$'dml TestA 1\ndml TestB 1\ndml TestC 1\ndml TestD 1\nissues TestA 1\nissues TestH 1\nupgrade TestB 1'
 grep -q 'no binary without -race for .*/dml' "$CASE_DIR/messages" || exit 101
else
 expected=$'dml TestC 1\nissues TestA 1\nissues TestH 1\nupgrade TestB 1'
fi
[[ "$(grep ' 1$' "$CASE_DIR/executed" | sort)" == "$expected" ]] || { sort "$CASE_DIR/executed" >&2; exit 102; }
`
	for _, mode := range []string{"split", "norace-build-failure"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			if out, err := scheduleHarnessWithMock(t, script, mock, "MODE="+mode); err != nil {
				t.Fatalf("race scope %s: %v\n%s", mode, err, out)
			}
		})
	}
}

// split_pooled_jobs_by_race_need rewrites the job arrays, and every way it
// cannot classify leaves them exactly as they were.
func TestSplitPooledJobsByRaceNeed(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { printf '%s %s\n' "$1" "$2" >> "$CASE_DIR/messages"; }
for leaf in a b c; do printf '#!/bin/sh\n' > "$CASE_DIR/$leaf.test"; done
printf '#!/bin/sh\n' > "$CASE_DIR/a.norace.test"
printf '#!/bin/sh\n' > "$CASE_DIR/c.norace.test"
chmod +x "$CASE_DIR"/*.test
UT_RACE_COST_PROFILE="$CASE_DIR/profile.tsv"
printf 'example/a\tTestA2\t4000\tsingle-cn\nexample/a\tTestA9\t1000\nexample/a\tTestA1\t7000\n' > "$UT_RACE_COST_PROFILE"
race_packages=(example/a example/a example/b example/c)
race_dirs=("$CASE_DIR/da" "$CASE_DIR/da" "$CASE_DIR/db" "$CASE_DIR/dc")
race_binaries=("$CASE_DIR/a.test" "$CASE_DIR/a.test" "$CASE_DIR/b.test" "$CASE_DIR/c.test")
race_patterns=('^(TestA1|TestA2)$' '^(TestA3)$' '.*' '.*')
race_deadlines=(0 0 0 77)
race_costs=(9000 6000 5000 3000)
race_skips=()
function list_racy_test_roots() {
 printf '%s\n' "$@" > "$CASE_DIR/classified"
 case "$MODE" in
  classifier-failure) return 3 ;;
  bad-output) printf '%s\tTestA2; rm -rf /\n' "$CASE_DIR/da"; return 0 ;;
  unknown-dir) printf '%s\tTestB1\n' "$CASE_DIR/db"; return 0 ;;
 esac
 printf '%s\tTestA2\n%s\tTestA9\n' "$CASE_DIR/da" "$CASE_DIR/da"
}
case "$MODE" in
 scope-all) UT_EMBEDDED_RACE_SCOPE=all ;;
 scope-invalid) UT_EMBEDDED_RACE_SCOPE=some ;;
 *) UT_EMBEDDED_RACE_SCOPE=rotate ;;
esac
[[ "$MODE" != bad-divisor ]] || UT_NORACE_COST_DIVISOR=0
split_pooled_jobs_by_race_need || exit 90
dump() {
 local index
 for index in ${!race_packages[@]}; do
  printf '%s|%s|%s|%s|%s|%s|%s\n' "${race_packages[index]}" "${race_dirs[index]##*/}" "${race_binaries[index]##*/}" \
   "${race_patterns[index]}" "${race_skips[index]:-}" "${race_deadlines[index]}" "${race_costs[index]}"
 done
}
unchanged='example/a|da|a.test|^(TestA1|TestA2)$||0|9000
example/a|da|a.test|^(TestA3)$||0|6000
example/b|db|b.test|.*||0|5000
example/c|dc|c.test|.*||77|3000'
case "$MODE" in
 split|bad-divisor)
  divided='3000 2000 1000'
  [[ "$MODE" == split ]] || divided='9000 6000 3000'
  read -r cost0 cost1 cost3 <<< "$divided"
  expected="example/a|da|a.norace.test|^(TestA1|TestA2)\$|^(TestA2|TestA9)\$|0|$cost0
example/a|da|a.norace.test|^(TestA3)\$|^(TestA2|TestA9)\$|0|$cost1
example/b|db|b.test|.*||0|5000
example/c|dc|c.norace.test|.*||77|$cost3
example/a|da|a.test|^(TestA2|TestA9)\$||0|15000"
  # Only packages with a binary without -race are classified.
  [[ "$(cat "$CASE_DIR/classified")" == "$CASE_DIR/da"$'\n'"$CASE_DIR/dc" ]] || exit 91
  grep -q 'no binary without -race for example/b' "$CASE_DIR/messages" || exit 92
  ;;
 *) expected=$unchanged ;;
esac
[[ "$(dump)" == "$expected" ]] || { printf 'got:\n%s\nwant:\n%s\n' "$(dump)" "$expected" >&2; exit 93; }
case "$MODE" in
 classifier-failure) grep -q 'cannot select the rotation bucket' "$CASE_DIR/messages" || exit 94 ;;
 bad-output|unknown-dir) grep -q 'unexpected racyroots output' "$CASE_DIR/messages" || exit 95 ;;
 scope-invalid) grep -q 'UT_EMBEDDED_RACE_SCOPE must be rotate or all' "$CASE_DIR/messages" || exit 96 ;;
 bad-divisor) grep -q 'UT_NORACE_COST_DIVISOR must be a positive integer' "$CASE_DIR/messages" || exit 97 ;;
esac
`
	for _, mode := range []string{"split", "scope-all", "scope-invalid", "classifier-failure", "bad-output", "unknown-dir", "bad-divisor"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			if out, err := scheduleHarness(t, script, "MODE="+mode); err != nil {
				t.Fatalf("split %s: %v\n%s", mode, err, out)
			}
		})
	}
}

func TestEmbedRaceJobsKeepFixtureGroupsAndCoverage(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { :; }
package=github.com/matrixorigin/matrixone/pkg/embed
binary="$CASE_DIR/embed.test"
touch "$binary" "$CASE_DIR/embed.norace.test"
chmod +x "$binary" "$CASE_DIR/embed.norace.test"
UT_EMBEDDED_RACE_SCOPE=rotate
UT_RACE_COST_PROFILE="$CASE_DIR/profile"
classified=(TestSingle1 TestSingle2 TestDual TestA TestB TestC TestUnknown)
function list_racy_test_roots() {
    printf 'embed\t%s\n' "${classified[@]}"
}
for mode in split missing invalid sparse whole; do
    printf '%s\tTestSingle1\t5000\tsingle-cn\n%s\tTestSingle2\t5000\tsingle-cn\n%s\tTestDual\t10000\tdual-cn\n' "$package" "$package" "$package" > "$UT_RACE_COST_PROFILE"
    if [[ "$mode" != sparse ]]; then
        for name in TestA TestB TestC; do printf '%s\t%s\t10000\n' "$package" "$name" >> "$UT_RACE_COST_PROFILE"; done
    fi
    race_packages=("$package" "$package")
    race_dirs=(embed embed)
    race_binaries=("$binary" "$binary")
    race_patterns=('^(TestSingle1|TestSingle2|TestA|TestB|TestOther)$' '^(TestC|TestDual|TestUnknown)$')
    race_deadlines=(71 71)
    race_costs=(30000 30000)
    race_skips=()
    case "$mode" in
        missing) rm "$UT_RACE_COST_PROFILE" ;;
        invalid) printf '%s\tTestA\tbad\n' "$package" >> "$UT_RACE_COST_PROFILE" ;;
        whole) race_patterns[0]='.*'; race_patterns[1]='^$' ;;
    esac
    split_pooled_jobs_by_race_need || exit 90
    expected=3
    [[ "$mode" != split ]] || expected=7
    [[ ${#race_patterns[@]} == "$expected" ]] || { echo "$mode $expected ${race_patterns[*]}"; exit 91; }
    for root in "${classified[@]}" TestOther; do
        hits=0
        for i in "${!race_patterns[@]}"; do
            [[ "$root" =~ ${race_patterns[i]} ]] || continue
            [[ -z "${race_skips[i]}" || ! "$root" =~ ${race_skips[i]} ]] || continue
            hits=$((hits+1))
            [[ "${race_deadlines[i]}" == 71 && "${race_dirs[i]}" == embed && "${race_packages[i]}" == "$package" ]] || exit 92
            if [[ "$root" == TestOther ]]; then
                [[ "${race_binaries[i]}" == "$CASE_DIR/embed.norace.test" ]] || exit 93
            else
                [[ "${race_binaries[i]}" == "$binary" ]] || exit 94
            fi
        done
        [[ "$hits" == 1 ]] || { echo "$mode $root ran $hits times"; exit 95; }
    done
    if [[ "$mode" == split ]]; then
        [[ TestSingle1 =~ ${race_patterns[2]} && TestSingle2 =~ ${race_patterns[2]} && TestDual =~ ${race_patterns[3]} ]] || exit 96
        [[ "${race_costs[*]:2}" == "21000 20000 20000 20000 20000" ]] || exit 97
    fi
done
`
	if out, err := scheduleHarness(t, script); err != nil {
		t.Fatalf("embed race jobs: %v\n%s", err, out)
	}
}

// race_rotation_args turns UT_RACE_ROTATION and its seed into racyroots
// flags, and a scheduled run defaults to every embedded root under -race.
func TestRaceRotationArgs(t *testing.T) {
	t.Parallel()
	script := `unset UT_EMBEDDED_RACE_SCOPE
if [[ -n "${EVENT:-}" ]]; then printf '%s' "$EVENT" > "$CASE_DIR/event.json"; export GITHUB_EVENT_PATH="$CASE_DIR/event.json"; else unset GITHUB_EVENT_PATH; fi
[[ -z "${SCOPE_OVERRIDE:-}" ]] || UT_EMBEDDED_RACE_SCOPE=$SCOPE_OVERRIDE
source ./run_ut.sh UT
function logger() { printf '%s %s\n' "$1" "$2" >> "$CASE_DIR/messages"; }
got=$(race_rotation_args | tr '\n' ' ') || exit 90
[[ "$got" == "$WANT" ]] || { printf 'got %q want %q\n' "$got" "$WANT" >&2; exit 91; }
[[ -z "$WARN" ]] || grep -q "$WARN" "$CASE_DIR/messages" || exit 92
[[ "$UT_EMBEDDED_RACE_SCOPE" == "$SCOPE" ]] || { printf 'scope %s want %s\n' "$UT_EMBEDDED_RACE_SCOPE" "$SCOPE" >&2; exit 93; }
[[ "$UT_TIMEOUT" == "${WANT_TIMEOUT:-40}" ]] || { printf 'UT_TIMEOUT %s want %s\n' "$UT_TIMEOUT" "${WANT_TIMEOUT:-40}" >&2; exit 94; }
`
	today := time.Now().UTC().Format("2006-01-02")
	for _, tc := range []struct {
		name string
		env  []string
	}{
		{"default", []string{"UT_RACE_ROTATION_SEED=abc123", "WANT=-rotate 16 -seed abc123 ", "SCOPE=rotate"}},
		{"explicit", []string{"UT_RACE_ROTATION=7", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 7 -seed s ", "SCOPE=rotate"}},
		{"off", []string{"UT_RACE_ROTATION=0", "WANT=", "SCOPE=rotate"}},
		// The harness checkout is not a repository: fall back to the date.
		{"no-commit", []string{"WANT=-rotate 16 -seed " + today + " ", "SCOPE=rotate"}},
		{"bad-mod", []string{"UT_RACE_ROTATION=x", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 1 -seed s ", "WARN=UT_RACE_ROTATION must be", "SCOPE=rotate"}},
		{"bad-seed", []string{"UT_RACE_ROTATION_SEED=a b", "WANT=-rotate 1 -seed all ", "WARN=UT_RACE_ROTATION_SEED must be", "SCOPE=rotate"}},
		// The nightly run races every root and doubles the per-package timeout.
		{"nightly", []string{"GITHUB_EVENT_NAME=schedule", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=all", "WANT_TIMEOUT=80"}},
		{"nightly-dispatch", []string{"GITHUB_EVENT_NAME=workflow_dispatch", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=all", "WANT_TIMEOUT=80"}},
		{"nightly-override", []string{"GITHUB_EVENT_NAME=schedule", "SCOPE_OVERRIDE=rotate", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=rotate", "WANT_TIMEOUT=80"}},
		{"nightly-explicit", []string{"UT_NIGHTLY=1", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=all", "WANT_TIMEOUT=80"}},
		{"nightly-off", []string{"GITHUB_EVENT_NAME=schedule", "UT_NIGHTLY=0", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=rotate"}},
		// A PR seeds by its number: reruns and new pushes keep the share.
		{"pr-event", []string{"EVENT={\"pull_request\":{\"number\":34923,\"head\":{\"sha\":\"abc\"}}}", "WANT=-rotate 16 -seed pr-34923 ", "SCOPE=rotate"}},
		{"pr-event-explicit-seed", []string{"EVENT={\"pull_request\":{\"number\":7}}", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=rotate"}},
		{"non-pr-event", []string{"EVENT={\"ref\":\"refs/heads/main\"}", "WANT=-rotate 16 -seed " + today + " ", "SCOPE=rotate"}},
		{"bad-event", []string{"EVENT={\"pull_request\":{\"number\":\"1; rm\"}}", "WANT=-rotate 16 -seed " + today + " ", "SCOPE=rotate"}},
		{"profile", []string{"UT_RACE_COST_PROFILE=/dev/null", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s -profile /dev/null ", "SCOPE=rotate"}},
		{"missing-profile", []string{"UT_RACE_COST_PROFILE=/nonexistent/profile.tsv", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=rotate"}},
		{"pull-request", []string{"GITHUB_EVENT_NAME=pull_request_target", "UT_RACE_ROTATION_SEED=s", "WANT=-rotate 16 -seed s ", "SCOPE=rotate"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := append([]string{"GITHUB_EVENT_NAME=", "WARN=", "UT_TIMEOUT=40"}, tc.env...)
			if out, err := scheduleHarness(t, script, env...); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		})
	}
}

// Make gives the nightly run twice the hard budget; an explicit value wins.
func TestNightlyHardTimeout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "0 120m"},
		{[]string{"GITHUB_EVENT_NAME=pull_request_target"}, "0 120m"},
		{[]string{"GITHUB_EVENT_NAME=schedule"}, "1 240m"},
		{[]string{"GITHUB_EVENT_NAME=workflow_dispatch"}, "1 240m"},
		{[]string{"UT_NIGHTLY=1"}, "1 240m"},
		{[]string{"GITHUB_EVENT_NAME=schedule", "UT_HARD_TIMEOUT=300m"}, "1 300m"},
	} {
		args := append([]string{"--no-print-directory", "-s", "-f", "Makefile", "-f", "-", "print-nightly"}, tc.args...)
		cmd := exec.CommandContext(t.Context(), "make", args...)
		cmd.Dir = ".."
		cmd.Stdin = strings.NewReader(".PHONY: print-nightly\nprint-nightly:\n\t@printf '%s %s\\n' \"$$UT_NIGHTLY\" \"$$UT_HARD_TIMEOUT\"\n")
		for _, value := range os.Environ() {
			key, _, _ := strings.Cut(value, "=")
			if strings.HasPrefix(key, "UT_") || strings.HasPrefix(key, "GITHUB_") || key == "MAKEFLAGS" || key == "MFLAGS" || key == "MAKEOVERRIDES" {
				continue
			}
			cmd.Env = append(cmd.Env, value)
		}
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if got := strings.TrimSpace(string(out)); got != tc.want {
			t.Errorf("%v: got %q, want %q", tc.args, got, tc.want)
		}
	}
}
