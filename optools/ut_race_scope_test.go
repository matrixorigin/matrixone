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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
  dir="$CASE_DIR/${package#github.com/matrixorigin/matrixone/}"
  if [[ "$MODE" == subset-bad-metadata && "$leaf" == dml && "$*" != *TestGoFiles* ]]; then exit 7; fi
  if [[ "$MODE" == subset ]]; then dir="$CASE_DIR/alias/${package#github.com/matrixorigin/matrixone/pkg/}"; fi
  if [[ "$MODE" == subset-wrong-dir && "$leaf" == dml ]]; then dir="$CASE_DIR/wrong"; fi
  mkdir -p "$dir"
  printf 'package fixture\n' > "$dir/fixture_test.go"
  printf '%s\t%s\nfixture_test.go\n' "$dir" "$package"
  exit 0 ;;
 test)
  if [[ "$MODE" == subset-* && " $* " != *' -c '* ]]; then
   for arg; do
    if [[ "$arg" == github.com/matrixorigin/matrixone/* ]]; then
     printf '%s whole\n' "${arg##*/}" >> "$CASE_DIR/executed"
    fi
   done
   exit 0
  fi
  if [[ "$MODE" == serial ]]; then
   [[ " $* " == *' -p 1 '* && " $* " != *' -c '* ]] || exit 107
   race=0; [[ " $* " == *' -race '* ]] && race=1
   printf '%s %s\n' "${!#}" "$race" >> "$CASE_DIR/executed"
   exit 0
  fi
  [[ " $* " == *' -c '* ]] || exit 90
  package=${!#}; leaf=${package##*/}
  race=0; [[ " $* " == *' -race '* ]] && race=1
  [[ " $* " =~ " -p "([0-9]+)" " ]] || exit 96
  parallel=${BASH_REMATCH[1]}
  printf '%s %s %s\n' "$leaf" "$race" "$parallel" >> "$CASE_DIR/compiles"
  [[ "$MODE" != norace-build-failure || "$race" == 1 || "$leaf" != dml ]] || exit 7
  roots='TestA TestB TestC TestD'
  [[ "$leaf" != issues ]] || roots='TestA TestB TestC TestD TestE TestF TestG TestH'
  if [[ "$leaf" == arrowload ]]; then
   case "$MODE" in
    subset-build-failure) exit 7 ;;
    subset-no-binary) exit 0 ;;
   esac
  fi
  while [[ "$1" != -o ]]; do shift; done
  {
   printf '#!/bin/bash\n'
   printf 'run=""; skip=""\n'
   printf 'for arg; do case "$arg" in -test.run=*) run=${arg#*=} ;; -test.skip=*) skip=${arg#*=} ;; esac; done\n'
   printf '[[ -z "$run" || "${expected_owner:-}" == %q ]] || exit 92\n' "$package"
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
  expected_owner=$package "$binary" "$@" || exit 93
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
UT_RACE_SCOPE=rotate
# Exercise different workspace spellings even on hosts without a symlinked TMPDIR.
if [[ "$MODE" == subset ]]; then
 mkdir -p "$CASE_DIR/pkg" && ln -s "$CASE_DIR/pkg" "$CASE_DIR/alias" || exit 90
elif [[ "$MODE" == subset-wrong-dir ]]; then
 mkdir -p "$CASE_DIR/pkg/tests/dml" || exit 90
fi
root=github.com/matrixorigin/matrixone/pkg/tests
scope="$root/upgrade"$'\n'"$root/arrowload"$'\n'"$root/sqlintegration/multicn"$'\n'"$root/dml"$'\n'"$root/sqlintegration"$'\n'"$root/issues"
shard_engine=1 engine_package=example/engine engine_race_parallel=3
case "$MODE" in
 split|norace-build-failure) ;;
 serial)
  full_cluster_scope=$scope
  scope="$root/first"$'\n'"$root/second"
  RACE_ROTATION_ALL=0 RACE_ROTATION_PACKAGES="$root/second" ;;
 *)
  shard_engine=0
  full_cluster_scope=$scope
  scope="$root/arrowload"
  if [[ "$MODE" == subset* ]]; then scope+=$'\n'"$root/dml"; fi
  if [[ "$MODE" == batched ]]; then scope="$root/issues"; fi ;;
esac

# Keep the mixed incremental pool on the real process dispatcher. For the
# other plans apply the generated binaries' filters directly, without a
# test2json process and watchdog for every shard.
if [[ "$MODE" != subset ]]; then
 function run_ut_command() { shift 2; "$@"; }
 function run_prebuilt_race_commands() {
  local i
  : > "$2" || return 1
  for i in "${!race_packages[@]}"; do
   (cd "${race_dirs[i]}" && expected_owner=${race_packages[i]} exec "${race_binaries[i]}" \
    "-test.run=${race_patterns[i]}" "-test.skip=${race_skips[i]:-}") || return 93
  done
 }
fi
function run_engine_stage() { ENGINE_STAGE_DONE=1; }
# TestZ is selected in source but missing from the binary: harmless.
function list_racy_test_roots() {
 local dir
 printf '%s\n' "$@" >> "$CASE_DIR/classified"
 if [[ "$MODE" == bad-plan ]]; then printf 'unknown\tTestB\n'; return 0; fi
 for dir; do
  case "${dir##*/}" in
   arrowload) if [[ "$MODE" == rotated ]]; then printf '%s\tTestB\n' "$dir"; fi ;;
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
if [[ "$MODE" == subset-* ]]; then
 # The ordinary owner falls back to go test and the batched owner still
 # executes every root exactly once after the pooled preparation failed.
 if [[ "$MODE" == subset-wrong-dir ]]; then
  grep -Fq "metadata validation failed for $root/dml" "$CASE_DIR/messages" || exit 111
 fi
 grep -q '^arrowload ' "$CASE_DIR/compiles" || exit 110
 [[ $(sort "$CASE_DIR/executed") == $'arrowload whole\ndml TestA 1\ndml TestB 1\ndml TestC 1\ndml TestD 1' ]] || {
  cat "$CASE_DIR/executed" "$CASE_DIR/messages" >&2; exit 109
 }
 exit 0
fi
if [[ "$MODE" == serial ]]; then
 [[ $(sort "$CASE_DIR/executed") == "$root/first 0"$'\n'"$root/second 1" ]] || exit 108
 exit 0
fi
if [[ -n "${full_cluster_scope:-}" ]]; then
 # Same six directories determine the rotation. Only affected binaries
 # are linked, and no upgrade or multicn job is added to enable the pool.
 printf '%s\n' "$BUILD_WKSP"/pkg/tests/{upgrade,arrowload,sqlintegration/multicn,dml,sqlintegration,issues} > "$CASE_DIR/expected"
 diff "$CASE_DIR/expected" "$CASE_DIR/classified" || exit 103
 want=$'arrowload TestA 0\narrowload TestB 0\narrowload TestC 0\narrowload TestD 0'
 builds=1
 if [[ "$MODE" == bad-plan ]]; then
  want=$'arrowload TestA 1\narrowload TestB 1\narrowload TestC 1\narrowload TestD 1'
 elif [[ "$MODE" == rotated ]]; then
  want=$'arrowload TestA 0\narrowload TestB 1\narrowload TestC 0\narrowload TestD 0'
  builds=2
 elif [[ "$MODE" == subset ]]; then
  want+=$'\ndml TestA 0\ndml TestB 0\ndml TestC 1\ndml TestD 0'
  builds=3
 elif [[ "$MODE" == batched ]]; then
  builds=2
  want=$'issues TestA 1\nissues TestB 0\nissues TestC 0\nissues TestD 0\nissues TestE 0\nissues TestF 0\nissues TestG 0\nissues TestH 1'
 fi
 [[ $(grep -c ' 2$' "$CASE_DIR/compiles") -eq "$builds" ]] || exit 105
 [[ $(wc -l < "$CASE_DIR/compiles") -eq "$builds" && $(sort "$CASE_DIR/executed") == "$want" ]] || {
  cat "$CASE_DIR/compiles" "$CASE_DIR/executed" "$CASE_DIR/messages" >&2; exit 104
 }
 exit 0
fi
# Full pools use one compiler slot for race builds and four for companions.
for leaf in upgrade arrowload multicn dml sqlintegration issues; do
 printf '%s 1 1\n%s 0 4\n' "$leaf" "$leaf"
done > "$CASE_DIR/expected"
diff <(sort "$CASE_DIR/expected") <(sort "$CASE_DIR/compiles") || exit 96
# The classifier saw each package with a binary without -race, once.
classified=6; [[ "$MODE" != norace-build-failure ]] || classified=5
[[ $(sort -u "$CASE_DIR/classified" | wc -l) -eq "$classified" && $(wc -l < "$CASE_DIR/classified") -eq "$classified" ]] || exit 98
# Each root ran exactly once.
[[ $(wc -l < "$CASE_DIR/executed") -eq 28 ]] || { sort "$CASE_DIR/executed" >&2; exit 99; }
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
	for _, mode := range []string{
		"split", "norace-build-failure", "ordinary", "batched", "rotated", "bad-plan", "serial",
		"subset", "subset-build-failure", "subset-no-binary", "subset-bad-metadata", "subset-wrong-dir",
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			runEmbeddedPoolCase(t, mode, script, mock)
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
 scope-all) UT_RACE_SCOPE=all ;;
 scope-invalid) UT_RACE_SCOPE=some ;;
 *) UT_RACE_SCOPE=rotate ;;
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
 scope-invalid) grep -q 'UT_RACE_SCOPE must be rotate or all' "$CASE_DIR/messages" || exit 96 ;;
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

func TestPooledRaceJobsKeepFixtureGroupsAndCoverage(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { :; }
binary="$CASE_DIR/embed.test"
touch "$binary" "$CASE_DIR/embed.norace.test"
chmod +x "$binary" "$CASE_DIR/embed.norace.test"
UT_RACE_SCOPE=rotate
UT_RACE_COST_PROFILE="$CASE_DIR/profile"
classified=(TestSingle1 TestSingle2 TestDual TestA TestB TestC TestUnknown)
function list_racy_test_roots() {
    printf 'embed\t%s\n' "${classified[@]}"
}
for mode in split missing invalid sparse whole large small fallback; do
    package=github.com/matrixorigin/matrixone/pkg/embed
    case "$mode" in
        large|small|fallback) package=github.com/matrixorigin/matrixone/pkg/tests/issues ;;
    esac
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
        small) race_costs=(70000 70000) ;;
        whole|fallback) race_patterns[0]='.*'; race_patterns[1]='^$' ;;
    esac
    split_pooled_jobs_by_race_need || exit 90
    expected=3
    case "$mode" in
        split) expected=7 ;;
        large) expected=4 ;;
    esac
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
		t.Fatalf("pooled race jobs: %v\n%s", err, out)
	}
}

// race_rotation_args turns UT_RACE_ROTATION and its seed into racyroots
// flags, and a scheduled run defaults to every embedded root under -race.
func TestRaceRotationArgs(t *testing.T) {
	t.Parallel()
	script := `unset UT_RACE_SCOPE
if [[ -n "${EVENT:-}" ]]; then printf '%s' "$EVENT" > "$CASE_DIR/event.json"; export GITHUB_EVENT_PATH="$CASE_DIR/event.json"; else unset GITHUB_EVENT_PATH; fi
[[ -z "${SCOPE_OVERRIDE:-}" ]] || UT_RACE_SCOPE=$SCOPE_OVERRIDE
source ./run_ut.sh UT
function logger() { printf '%s %s\n' "$1" "$2" >> "$CASE_DIR/messages"; }
got=$(race_rotation_args | tr '\n' ' ') || exit 90
[[ "$got" == "$WANT" ]] || { printf 'got %q want %q\n' "$got" "$WANT" >&2; exit 91; }
[[ -z "$WARN" ]] || grep -q "$WARN" "$CASE_DIR/messages" || exit 92
[[ "$UT_RACE_SCOPE" == "$SCOPE" ]] || { printf 'scope %s want %s\n' "$UT_RACE_SCOPE" "$SCOPE" >&2; exit 93; }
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

// go test stages rotate whole packages: the bucket runs with -race, the rest
// in a second go test without it; any doubt runs everything under -race.
func TestGoTestRaceRotated(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { printf '%s %s\n' "$1" "$2" >> "$CASE_DIR/messages"; }
UT_RACE_SCOPE=$SCOPE
function list_race_rotation_packages() {
 printf '%s\n' "$@" > "$CASE_DIR/asked"
 case "$MODE" in
  fail) return 3 ;;
  bad) printf 'example/zzz\n' ;;
  none) ;;
  *) printf 'example/b\nexample/d\n' ;;
 esac
}
select_race_rotation_packages example/a example/b example/c example/d
status=0
go_test_race_rotated $'example/a\nexample/b' -short -p 2 example/c example/d || status=$?
[[ "$status" == "$WANT_STATUS" ]] || { printf 'status %s want %s\n' "$status" "$WANT_STATUS" >&2; exit 90; }
[[ -z "$WARN" ]] || grep -q "$WARN" "$CASE_DIR/messages" || exit 91
diff <(printf '%s' "$WANT_CALLS") "$CASE_DIR/calls" >&2 || exit 92
`
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
[[ "$1" == test ]] || exit 99
shift
[[ " $* " == *" -count=1 "* ]] || exit 98
race=0
args=()
for arg; do
 case "$arg" in
  -race) race=1 ;;
  -mod=*|-vet=*|-gcflags=*|-count=1) ;;
  *) args+=("$arg") ;;
 esac
done
printf 'race=%s %s\n' "$race" "${args[*]}" >> "$CASE_DIR/calls"
if [[ "$race" == 1 ]]; then exit "${FAIL_RACE:-0}"; fi
exit "${FAIL_NORACE:-0}"
`
	// The scope argument lists packages, the trailing ones arrive as plain
	// go test arguments: the wrapper only splits its first argument.
	for _, tc := range []struct {
		name string
		env  []string
	}{
		{"rotate", []string{"SCOPE=rotate", "WANT_STATUS=0", "WANT_CALLS=race=1 -short -p 2 example/c example/d example/b\nrace=0 -short -p 2 example/c example/d example/a\n"}},
		{"none-selected", []string{"SCOPE=rotate", "MODE=none", "WANT_STATUS=0", "WANT_CALLS=race=0 -short -p 2 example/c example/d example/a example/b\n"}},
		{"all", []string{"SCOPE=all", "WANT_STATUS=0", "WANT_CALLS=race=1 -short -p 2 example/c example/d example/a example/b\n"}},
		{"invalid-scope", []string{"SCOPE=some", "WANT_STATUS=0", "WARN=must be rotate or all", "WANT_CALLS=race=1 -short -p 2 example/c example/d example/a example/b\n"}},
		{"classifier-failure", []string{"SCOPE=rotate", "MODE=fail", "WANT_STATUS=0", "WARN=cannot select the package rotation bucket", "WANT_CALLS=race=1 -short -p 2 example/c example/d example/a example/b\n"}},
		{"unexpected-package", []string{"SCOPE=rotate", "MODE=bad", "WANT_STATUS=0", "WARN=unexpected racyroots package", "WANT_CALLS=race=1 -short -p 2 example/c example/d example/a example/b\n"}},
		{"norace-fails", []string{"SCOPE=rotate", "FAIL_NORACE=1", "WANT_STATUS=1", "WANT_CALLS=race=1 -short -p 2 example/c example/d example/b\nrace=0 -short -p 2 example/c example/d example/a\n"}},
		// Both run; the first failure wins.
		{"both-fail", []string{"SCOPE=rotate", "FAIL_RACE=2", "FAIL_NORACE=1", "WANT_STATUS=2", "WANT_CALLS=race=1 -short -p 2 example/c example/d example/b\nrace=0 -short -p 2 example/c example/d example/a\n"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := append([]string{"MODE=", "WARN=", "FAIL_RACE=0", "FAIL_NORACE=0"}, tc.env...)
			if out, err := scheduleHarnessWithMock(t, script, mock, env...); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		})
	}
}

// prebuiltRotationMock builds a fake test binary for go test -c, recording
// whether it was built with -race, and records every test2json dispatch as
// BINARY<TAB>RUN<TAB>SKIP.
const prebuiltRotationMock = `#!/bin/bash
case "$1" in
 version) exit 0 ;;
 list) printf '%s\t%s\n' "$CASE_DIR" "$PKG"; exit 0 ;;
 test)
  [[ " $* " == *' -c '* ]] || exit 97
  race=0; output=""; previous=""
  for arg; do
   [[ "$arg" == -race ]] && race=1
   [[ "$previous" == -o ]] && output=$arg
   previous=$arg
  done
  printf '%s %s\n' "${output##*/}" "$race" >> "$CASE_DIR/builds"
  [[ "$race" == 1 || "${NORACE_BUILD_FAILS:-0}" != 1 ]] || exit 3
  printf '#!/bin/bash\ncat "$CASE_DIR/inventory"\n' > "$output"
  chmod +x "$output"
  exit 0
  ;;
 tool)
  bin=""; run=""; skip=""
  for arg; do
   case "$arg" in
    *.test) bin=${arg##*/} ;;
    -test.run=*) run=${arg#*=} ;;
    -test.skip=*) skip=${arg#*=} ;;
   esac
  done
  printf '%s\t%s\t%s\n' "$bin" "$run" "$skip" >> "$CASE_DIR/runs"
  exit 0
  ;;
esac
exit 99
`

// The engine and plan use different filters but must give each root to
// exactly one binary with the requested instrumentation.
func TestPrebuiltStagesRotateRoots(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { printf '%s %s\n' "$1" "$2" >> "$CASE_DIR/messages"; }
UT_RACE_SCOPE=$SCOPE
printf '%s\n' TestA TestB TestC TestD > "$CASE_DIR/inventory"
function list_racy_test_roots() {
 printf '%s\n' "$@" >> "$CASE_DIR/classified"
 case "$MODE" in
  fail) return 3 ;;
  empty) return 0 ;;
  bad) printf '/elsewhere\tTestB\n' ;;
  *) printf '%s\tTestB\n%s\tTestD\n' "$CASE_DIR" "$CASE_DIR" ;;
 esac
}
case "$STAGE" in
 engine)
  ENGINE_RACE_REPORT="$CASE_DIR/engine-report"
  ENGINE_RACE_REPORT_READY="$ENGINE_RACE_REPORT.ready"
  ENGINE_RACE_TEST_BINARY="$CASE_DIR/engine.test"
  run_engine_race_shards "$PKG" 2 || exit 90
  race=engine.test norace=engine.norace.test
  ;;
 plan)
  PLAN_RACE_SHARDS=2 PLAN_RACE_PARALLEL=1
  run_plan_race_shards "$PKG" || exit 90
  race=$(basename "$(plan_race_test_binary_path)") norace=$(basename "$(plan_norace_test_binary_path)")
  ;;
esac
sort "$CASE_DIR/builds" | sed "s#^$race #RACE #; s#^$norace #NORACE #" > "$CASE_DIR/builds.sorted"
diff <(printf '%s' "$WANT_BUILDS") "$CASE_DIR/builds.sorted" >&2 || exit 91
expected=2
if [[ "$STAGE" == engine && "$MODE" == rotate ]]; then expected=3; fi
(( $(wc -l < "$CASE_DIR/runs") == expected )) || exit 93
while IFS=$'\t' read -r bin run skip; do
 case "$bin" in "$race") kind=RACE ;; "$norace") kind=NORACE ;; *) exit 92 ;; esac
 while read -r root; do
  [[ "$root" =~ $run ]] || continue
  [[ -n "$skip" && "$root" =~ $skip ]] && continue
  printf '%s %s\n' "$root" "$kind"
 done < "$CASE_DIR/inventory"
done < "$CASE_DIR/runs" > "$CASE_DIR/executed"
sort "$CASE_DIR/executed" > "$CASE_DIR/runs.sorted"
diff <(printf '%s' "$WANT_RUNS") "$CASE_DIR/runs.sorted" >&2 || exit 94
[[ -z "$WARN" ]] || grep -q "$WARN" "$CASE_DIR/messages" || { cat "$CASE_DIR/messages" >&2; exit 95; }
`
	const rotated = "TestA NORACE\nTestB RACE\nTestC NORACE\nTestD RACE\n"
	const allRace = "TestA RACE\nTestB RACE\nTestC RACE\nTestD RACE\n"
	const allPlain = "TestA NORACE\nTestB NORACE\nTestC NORACE\nTestD NORACE\n"
	for _, stage := range []struct{ name, pkg string }{
		{"engine", "github.com/matrixorigin/matrixone/pkg/vm/engine/test"},
		{"plan", "example/plan"},
	} {
		for _, tc := range []struct {
			name string
			env  []string
		}{
			{"rotate", []string{"SCOPE=rotate", "MODE=rotate", "WANT_BUILDS=NORACE 0\nRACE 1\n", "WANT_RUNS=" + rotated}},
			{"empty", []string{"SCOPE=rotate", "MODE=empty", "WANT_BUILDS=NORACE 0\nRACE 1\n", "WANT_RUNS=" + allPlain}},
			{"all", []string{"SCOPE=all", "WANT_BUILDS=RACE 1\n", "WANT_RUNS=" + allRace}},
			{"norace-build-fails", []string{"SCOPE=rotate", "NORACE_BUILD_FAILS=1", "WANT_BUILDS=NORACE 0\nRACE 1\n", "WANT_RUNS=" + allRace, "WARN=without -race; every root runs under -race"}},
			{"classifier-failure", []string{"SCOPE=rotate", "MODE=fail", "WANT_BUILDS=NORACE 0\nRACE 1\n", "WANT_RUNS=" + allRace, "WARN=cannot select the rotation bucket"}},
			{"unexpected-output", []string{"SCOPE=rotate", "MODE=bad", "WANT_BUILDS=NORACE 0\nRACE 1\n", "WANT_RUNS=" + allRace, "WARN=unexpected racyroots output"}},
		} {
			t.Run(stage.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				env := append([]string{"STAGE=" + stage.name, "PKG=" + stage.pkg, "MODE=", "WARN="}, tc.env...)
				if out, err := scheduleHarnessWithMock(t, script, prebuiltRotationMock, env...); err != nil {
					t.Fatalf("%v\n%s", err, out)
				}
			})
		}
	}
}

func TestPlanRejectsTruncatedInventory(t *testing.T) {
	t.Parallel()
	// An input error looks like EOF to a Bash read loop. Cut the input
	// after one real root, both before and during shard construction.
	script := `source ./run_ut.sh UT
printf '%s\n' TestA TestB > "$CASE_DIR/inventory" || exit 90
reads=0
function read() {
 if [[ "${FUNCNAME[1]}" == "$READER" ]] && (( ++reads == 2 )); then
  builtin read "$@" < /dev/null
  return
 fi
 builtin read "$@"
}
status=0
PLAN_RACE_SHARDS=2
run_plan_race_shards "$PKG" || status=$?
[[ "$reads" == 2 && "$status" == 2 ]] || exit 91
[[ ! -e "$CASE_DIR/runs" && ! -e "$PLAN_RACE_REPORT.ready" ]] || exit 92
`
	for _, reader := range []string{"partition_plan_test_inventory", "partition_race_test_inventory"} {
		t.Run(reader, func(t *testing.T) {
			if out, err := scheduleHarnessWithMock(t, script, prebuiltRotationMock,
				"PKG=example/plan", "READER="+reader); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		})
	}
}

func TestPlanRotationBoundsExecArguments(t *testing.T) {
	t.Parallel()
	// Both selections exceed Linux's single-argument limit even after
	// factoring prefixes. The plain selection only exceeds it in bytes.
	names := []string{"FuzzSeeds", "Example_result", "TestRace"}
	for i := 0; i < 64; i++ {
		names = append(names,
			fmt.Sprintf("TestRace%d_%s", i, strings.Repeat("a", 2100)),
			fmt.Sprintf("TestPlain%d_%s", i, strings.Repeat("界", 700)))
	}
	dir := t.TempDir()
	writeScopeFixture(t, dir, "inventory", strings.Join(names, "\n")+"\n")
	script := `source ./run_ut.sh UT
cp "$INPUT/inventory" "$CASE_DIR/inventory" || exit 90
function list_racy_test_roots() {
 awk -v dir="$CASE_DIR" '/^TestRace/ { print dir "\t" $0 }' "$CASE_DIR/inventory"
 printf '%s\tTestExcludedByBuildTag\n' "$CASE_DIR"
}
PLAN_RACE_SHARDS=1 PLAN_RACE_PARALLEL=1
run_plan_race_shards "$PKG" || exit 91
cp "$CASE_DIR/runs" "$INPUT/runs"`
	if out, err := scheduleHarnessWithMock(t, script, prebuiltRotationMock,
		"UT_RACE_SCOPE=rotate", "PKG=example/plan", "INPUT="+dir); err != nil {
		t.Fatalf("large rotation: %v\n%s", err, out)
	}
	runs, err := os.ReadFile(filepath.Join(dir, "runs"))
	if err != nil {
		t.Fatal(err)
	}
	hits := make(map[string]int)
	for _, line := range strings.Split(strings.TrimSuffix(string(runs), "\n"), "\n") {
		bin, args, _ := strings.Cut(line, "\t")
		run, skip, ok := strings.Cut(args, "\t")
		if !ok || skip != "" || len("-test.run="+run) >= 128<<10 {
			t.Fatalf("unexpected %s filter: run=%dB skip=%dB", bin, len(run), len(skip))
		}
		match := regexp.MustCompile(run)
		if match.MatchString("TestExcludedByBuildTag") {
			t.Fatal("selected a root outside the compiled inventory")
		}
		race := !strings.HasSuffix(bin, ".norace.test")
		for _, name := range names {
			if !match.MatchString(name) {
				continue
			}
			if race != strings.HasPrefix(name, "TestRace") {
				t.Fatalf("wrong binary %s for %.20s", bin, name)
			}
			hits[name]++
		}
	}
	for _, name := range names {
		if hits[name] != 1 {
			t.Fatalf("%.20s matched %d jobs", name, hits[name])
		}
	}
}

// touchedRepos builds an upstream repository whose main moved on after a PR
// branched off, and a depth-1 clone of the PR head, like the CI checkout.
// It returns the clone, the upstream URL and main's tip.
func touchedRepos(t *testing.T) (string, string, string) {
	t.Helper()
	root := t.TempDir()
	upstream := filepath.Join(root, "upstream")
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(name, content string) {
		t.Helper()
		path := filepath.Join(upstream, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(upstream, 0o755); err != nil {
		t.Fatal(err)
	}
	git(upstream, "init", "-q", "-b", "main")
	write("pkg/m/m_test.go", "package m\n")
	write("pkg/p/p_test.go", "package p\n")
	git(upstream, "add", ".")
	git(upstream, "commit", "-q", "-m", "fork point")
	git(upstream, "checkout", "-q", "-b", "pr")
	for i := 0; i < 3; i++ {
		write("pkg/p/p_test.go", fmt.Sprintf("package p\n\n// %d\n", i))
		write("pkg/p/p.go", fmt.Sprintf("package p\n\n// %d\n", i))
		git(upstream, "commit", "-q", "-am", "pr")
	}
	git(upstream, "checkout", "-q", "main")
	// Main changes another test file after the fork: not the PR's change.
	write("pkg/m/m_test.go", "package m\n\n// main\n")
	git(upstream, "commit", "-q", "-am", "main")
	base := git(upstream, "rev-parse", "HEAD")
	clone := filepath.Join(root, "clone")
	url := "file://" + upstream
	if out, err := exec.Command("git", "clone", "-q", "--depth=1", "--branch", "pr", url, clone).CombinedOutput(); err != nil {
		t.Fatalf("clone: %v\n%s", err, out)
	}
	return clone, url, base
}

// The PR's touched test files are diffed from the merge base with its base
// commit, deepening a shallow checkout as needed; any doubt leaves only the
// rotation bucket.
func TestPrepareRaceTouchedDiff(t *testing.T) {
	t.Parallel()
	clone, url, base := touchedRepos(t)
	script := `source ./run_ut.sh UT
function logger() { printf '%s %s\n' "$1" "$2" >> "$CASE_DIR/messages"; }
BUILD_WKSP=$CLONE
UT_RACE_SCOPE=$SCOPE UT_RACE_TOUCHED=$TOUCHED UT_RACE_TOUCHED_BASE=$TOUCHED_BASE UT_RACE_TOUCHED_DIFF=$TOUCHED_DIFF
UT_RACE_ROTATION=16 UT_RACE_ROTATION_SEED=s
if [[ -n "$EVENT" ]]; then
 printf '%s' "$EVENT" > "$CASE_DIR/event.json"
 GITHUB_EVENT_PATH="$CASE_DIR/event.json"
fi
prepare_race_touched_diff
if [[ -z "$RACE_TOUCHED_DIFF_FILE" ]]; then
 files=none
else
 files=$(sed -n 's#^+++ b/##p' "$RACE_TOUCHED_DIFF_FILE" | tr '\n' ' ')
fi
[[ "$files" == "$WANT_FILES" ]] || { printf 'files %q want %q\n' "$files" "$WANT_FILES" >&2; exit 90; }
args=$(race_rotation_args | tr '\n' ' ')
if [[ "$WANT_FILES" == none ]]; then
 [[ "$args" != *-touched* ]] || exit 91
else
 [[ "$args" == "-touched $RACE_TOUCHED_DIFF_FILE -rotate 16 -seed s "* ]] || { printf 'args %s\n' "$args" >&2; exit 92; }
fi
[[ -z "$WARN" ]] || grep -q "$WARN" "$CASE_DIR/messages" || { cat "$CASE_DIR/messages" >&2; exit 93; }
`
	event := fmt.Sprintf(`{"pull_request":{"number":7,"base":{"sha":%q,"repo":{"clone_url":%q}}}}`, base, url)
	diff := filepath.Join(t.TempDir(), "ready.diff")
	if err := os.WriteFile(diff, []byte("+++ b/pkg/z/z_test.go\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		env  []string
	}{
		{"pull-request", []string{"EVENT=" + event, "WANT_FILES=pkg/p/p_test.go "}},
		{"off", []string{"EVENT=" + event, "TOUCHED=0", "WANT_FILES=none"}},
		{"scope-all", []string{"EVENT=" + event, "SCOPE=all", "WANT_FILES=none"}},
		{"no-pull-request", []string{"WANT_FILES=none"}},
		{"unknown-base", []string{"EVENT=" + strings.Replace(event, base, strings.Repeat("0", 40), 1), "WANT_FILES=none", "WARN=cannot find the merge base"}},
		{"bad-event", []string{"EVENT=" + strings.Replace(event, url, "ssh://x", 1), "WANT_FILES=none"}},
		{"ready-diff", []string{"TOUCHED_DIFF=" + diff, "WANT_FILES=pkg/z/z_test.go "}},
		{"missing-diff", []string{"TOUCHED_DIFF=" + diff + ".missing", "WANT_FILES=none", "WARN=is not readable"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The cases share the clone and fetch into it: run them in order.
			env := append([]string{"CLONE=" + clone, "SCOPE=rotate", "TOUCHED=1", "TOUCHED_BASE=", "TOUCHED_DIFF=", "EVENT=", "WARN="}, tc.env...)
			if out, err := scheduleHarnessWithMock(t, script, scheduleHarnessMock(), env...); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		})
	}
	// After the fetches the clone knows main: a local base ref works without
	// an event.
	t.Run("local-base", func(t *testing.T) {
		env := []string{"CLONE=" + clone, "SCOPE=rotate", "TOUCHED=1", "TOUCHED_BASE=" + base, "TOUCHED_DIFF=", "EVENT=", "WARN=", "WANT_FILES=pkg/p/p_test.go "}
		if out, err := scheduleHarnessWithMock(t, script, scheduleHarnessMock(), env...); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	})
}

// Use Go's real build constraints and a committed PR diff. Importing an
// affected package only in tests must not select the owner's consumers.
func TestUTImpact(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	script, err := filepath.Abs("ut_impact.py")
	if err != nil {
		t.Fatal(err)
	}
	run := func(name string, args ...string) string {
		t.Helper()
		cmd := exec.Command(name, args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v: %v\n%s", name, args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(path, body string) {
		t.Helper()
		path = filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body+"\n"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	commit := func() string {
		run("git", "add", ".")
		run("git", "-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "--no-gpg-sign", "-qm", "fixture")
		return run("git", "rev-parse", "HEAD")
	}
	run("git", "init", "-q")
	write("go.mod", "module example.org/m\ngo 1.23")
	write("a/a.go", "package a")
	write("a/a_test.go", "package a")
	write("b/b.go", "package b\nimport _ \"example.org/m/a\"")
	write("c/c.go", "package c")
	// An external test reaches b through a package outside the runner's
	// inventory. Its own tests must never propagate to c.
	write("helper/helper.go", "package helper\nimport _ \"example.org/m/b\"")
	write("helper/helper_test.go", "package helper\nimport _ \"example.org/m/native\"")
	write("c/c_test.go", "package c_test\nimport _ \"example.org/m/helper\"")
	write("d/d.go", "package d\nimport _ \"example.org/m/c\"")
	write("d/d_test.go", "package d")
	write("native/n.go", "package native\nimport \"C\"")
	write("e/e_test.go", "//go:build !race\n\npackage e\nimport (_ \"example.org/m/a\"; _ \"example.org/m/native\")")
	write("e/e.go", "package e")
	write("f/f_test.go", "//go:build race && matrixone_test\n\npackage f\nimport _ \"example.org/m/b\"")
	write("f/f.go", "package f")
	base := commit()
	check := func(want, head string, targets ...string) {
		t.Helper()
		event := filepath.Join(root, ".git", "event.json")
		write(".git/event.json", fmt.Sprintf(`{"pull_request":{"base":{"ref":"main"},"head":{"sha":"%s"}}}`, head))
		if len(targets) == 0 {
			targets = []string{"example.org/m/a", "example.org/m/b", "example.org/m/c", "example.org/m/d", "example.org/m/e", "example.org/m/f"}
		}
		args := append([]string{script, "matrixone_test", "example.org/m/embed", base}, targets...)
		cmd := exec.Command("python3", args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GOWORK=off", "CGO_ENABLED=1", "GITHUB_EVENT_PATH="+event)
		out, err := cmd.CombinedOutput()
		got := strings.ReplaceAll(strings.TrimSpace(string(out)), "affected\texample.org/m/", "")
		if err != nil || (want == "" && !strings.HasPrefix(got, "UT impact unavailable:")) ||
			(want != "" && got != want) {
			t.Fatalf("impact %q (%v), want %q", got, err, want)
		}
	}
	write("a/a.go", "package a\nconst X = 1")
	head := commit()
	check("", base)                                                  // Stale event
	check("a\nb\nc\ne\nf", head)                                     // e needs a native dependency only without -race
	check("skip\tnative\nb\nc\nf", head, "./b", "./c", "./d", "./f") // a is an input but not a test target
	base = head
	write("a/a_test.go", "package a\n// test helper changed")
	head = commit()
	check("skip\tnative\nskip\trotation\na", head)
	check("", head, "example.org/m/b") // the edited package is excluded
	base = head
	write("a/a_test.go", "package a\nimport _ \"example.org/m/native\"")
	head = commit()
	check("skip\trotation\na", head)
	write("d/d.go", "package d\nconst Y = 1")
	check("", head) // Dirty source outside the committed diff
	base = commit()
	write("a/a_test.go", "package a\n// another change")
	write("a/testdata/input", "fixture")
	check("", commit())
	base = run("git", "rev-parse", "HEAD")
	if err := os.Remove(filepath.Join(root, "a/a_test.go")); err != nil {
		t.Fatal(err)
	}
	check("", commit())
}

func TestIncrementalUTRouting(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
function logger() { :; }
UT_RACE_SCOPE=rotate UT_MERGE_BASE=base GITHUB_EVENT_NAME=pull_request_target GITHUB_EVENT_PATH=event
function check() {
 local light_test_scope=$'a\nb' hnsw_package=h serial_test_scope=s cluster_test_scope=c
 local resource_heavy_test_scope=r engine_test_scope=e plan_package=p shard_engine=1 full_cluster_scope=""
 local test_scope=$'a\nb\nh\ns\nc\nr\ne\np'
 local affected_scope=$selection
 if [[ -n "$(incremental_ut_base)" ]]; then restrict_ut_packages || exit 91; fi
 local result="$light_test_scope$hnsw_package$serial_test_scope$cluster_test_scope$resource_heavy_test_scope$engine_test_scope$plan_package:$shard_engine"
 [[ "${result//$'\n'/}" == "$1" ]] || { echo "got $result, expected $1"; exit 90; }
}
selection=$'b\nr'
check br:0
selection=$'h\ns\nc\ne\np'
check hscep:1
selection=$'b\nmissing'
check abhscrep:1
selection=b
UT_NIGHTLY=1 check abhscrep:1
UT_INCREMENTAL=0 check abhscrep:1
UT_SHARD=light check abhscrep:1
UT_MERGE_BASE="" check abhscrep:1
`
	if out, err := scheduleHarness(t, script); err != nil {
		t.Fatalf("incremental routing: %v\n%s", err, out)
	}
}
