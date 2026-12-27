// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package optools

import (
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/json"
)

const embeddedSetup = `source ./run_ut.sh UT
function logger() { :; }
trap handle_ut_termination TERM
[[ "$UT_PREBUILD_EMBEDDED" == 1 && "$UT_HARD_TIMEOUT" == 120m ]] || exit 80
# These fixtures require compilation; exercise the low-disk fallback separately.
export UT_PREBUILD_MIN_FREE_KB=1
scope=$'example/a\nexample/b\nexample/c'
mkfifo "$CASE_DIR/release-a" "$CASE_DIR/ready" "$CASE_DIR/hold"
exec 7<>"$CASE_DIR/release-a"
exec 8<>"$CASE_DIR/ready"
exec 9<>"$CASE_DIR/hold"
export UT_TIMEOUT=17 TAGS=matrixone_test
`

const embeddedGoMock = `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$1" == list ]]; then
 package=${!#}; leaf=${package##*/}
 [[ "$leaf" != embed ]] || leaf=a
 [[ "$MODE" != metadata-failure || "$leaf" != b ]] || exit 7
 mkdir -p "$CASE_DIR/package-$leaf"
 printf '%s\t%s\n' "$CASE_DIR/package-$leaf" "$package"
 exit 0
fi
if [[ "$1" == tool && "$2" == test2json ]]; then
 package=""
 while (( $# > 0 )); do
  if [[ "$1" == -p ]]; then package=$2; break; fi
  shift
 done
 [[ -n "$package" ]] || exit 106
 leaf=${package##*/}
 [[ "$leaf" != embed ]] || leaf=a
 [[ "$PWD" -ef "$CASE_DIR/package-$leaf" ]] || exit 107
 mkdir "$CASE_DIR/executed-$leaf" || exit 108
 if [[ "$MODE" == pool ]]; then
  [[ "$MO_TEST_CLUSTER_ADMISSION_POOL_SIZE" == 2 ]] || exit 109
  touch "$CASE_DIR/active-$leaf"
  printf 'pool=%s package=%s\n' "$MO_TEST_CLUSTER_ADMISSION_POOL_SIZE" "$package" >> "$CASE_DIR/pool-events"
  printf '%s %s\n' "$leaf" "$$" >&8
  case "$leaf" in
   a) read -r _ <&10 ;;
   b) read -r _ <&11 ;;
   c) read -r _ <&12 ;;
  esac
  rm -f "$CASE_DIR/active-$leaf"
 fi
 if [[ "$MODE" == execute-cancel && "$leaf" == a ]]; then
  trap 'touch "$CASE_DIR/stopped-execute-a"; exit 143' TERM
  printf '%s\n' "$$" > "$CASE_DIR/pid-execute-a"
  printf 'ready\n' >&8
  while :; do read -r _ <&9 || true; done
 fi
 if [[ "$MODE" == execute-timeout && "$leaf" == a ]]; then
  ps -o pgid= -p $$ | tr -d ' ' > "$CASE_DIR/pgid-execute-timeout-a"
  trap '' TERM
  while :; do read -r _ <&9 || true; done
 fi
 if [[ "$MODE" == execute-timeout-zero && "$leaf" == a ]]; then
  ps -o pgid= -p $$ | tr -d ' ' > "$CASE_DIR/pgid-execute-timeout-zero-a"
  trap 'printf "{\"Action\":\"pass\",\"Package\":\"%s\"}\\n" "$package"; exit 0' TERM
  while :; do read -r _ <&9 || true; done
 fi
 if [[ "$MODE" == execute-cancel-resistant && "$leaf" == a ]]; then
  ps -o pgid= -p $$ | tr -d ' ' > "$CASE_DIR/pgid-execute-resistant-a"
  trap '' TERM
  printf 'ready\n' >&8
  while :; do read -r _ <&9 || true; done
 fi
 if [[ "$MODE" == test-failure && "$leaf" == b ]]; then
  printf '{"Action":"fail","Package":"%s"}\n' "$package"
  exit 7
 fi
 printf '{"Action":"pass","Package":"%s"}\n' "$package"
 exit 0
fi
[[ "$1" == test ]] || exit 81
[[ " $* " == *' -race '* && " $* " == *' -short '* && " $* " == *' -tags matrixone_test '* && " $* " == *' -timeout 17m '* && " $* " == *' -mod=readonly '* && " $* " == *' -vet=off '* ]] || exit 82
if [[ " $* " == *' -c '* ]]; then
 [[ " $* " == *' -ldflags=-w '* ]] || exit 89
 package=${!#}; leaf=${package##*/}
 [[ "$leaf" != embed ]] || leaf=a
 [[ " $* " == *' -p 1 '* ]] || exit 83
 mkdir "$CASE_DIR/compiled-$leaf" || exit 84
 while [[ "$1" != -o ]]; do shift; done
 output=$2
 printf 'build-%s\n' "$leaf"
 if [[ "$MODE" == build-cancel ]]; then
  trap 'touch "$CASE_DIR/stopped-$leaf"; exit 143' TERM
  printf '%s\n' "$$" > "$CASE_DIR/pid-$leaf"
  printf 'ready\n' >&8
  read -r _ <&9
 fi
 if [[ "$MODE" == reclaim ]]; then
  if [[ "$leaf" == a ]]; then read -r _ <&7; fi
  if [[ "$leaf" == c ]]; then printf 'release\n' >&7; fi
 fi
 [[ "$MODE" != build-failure || "$leaf" != b ]] || exit 7
 [[ "$MODE" != no-binary || "$leaf" != b ]] || exit 0
 printf '#!/bin/bash\nexit 0\n' > "$output"
 chmod +x "$output"
 exit 0
fi
[[ " $* " != *' -ldflags=-w '* ]] || exit 88
[[ " $* " == *' -p 1 '* && " $* " == *' -json '* && " $* " == *' -v '* && " $* " == *' example/a example/b example/c '* ]] || exit 85
[[ "$PWD" -ef "$CASE_DIR" ]] || exit 86
mkdir "$CASE_DIR/authoritative" || exit 87
printf 'authoritative\n'
[[ "$MODE" != test-failure ]] || exit 7
`

// A whole-package job is ordered by the sum of its profiled roots, so a root
// with a fixture hint (fourth field) must count like one without.
func TestPooledPackageProfileCost(t *testing.T) {
	t.Parallel()
	script := `source ./run_ut.sh UT
UT_RACE_COST_PROFILE="$CASE_DIR/profile.tsv"
printf '%s\n' '# comment' \
 $'example/a\tTestPlain\t100' \
 $'example/a\tTestSingle\t20\tsingle-cn' \
 $'example/a\tTestDual\t3\tdual-cn' \
 $'example/a\tTestUnknownHint\t4000\tthree-cn' \
 $'example/a\tTestZero\t0' \
 $'example/b\tTestOther\t50000\tsingle-cn' > "$UT_RACE_COST_PROFILE"
[[ "$(pooled_package_profile_cost example/a)" == $'123\t3' ]] || exit 90
[[ "$(pooled_package_profile_cost example/missing)" == $'0\t0' ]] || exit 91
UT_RACE_COST_PROFILE="$CASE_DIR/absent.tsv"
[[ "$(pooled_package_profile_cost example/a)" == $'0\t0' ]] || exit 92
`
	if out, err := scheduleHarness(t, script); err != nil {
		t.Fatalf("pooled package profile cost: %v\n%s", err, out)
	}
}

// Each case can start an embedded pool with parallel builds, tests
// and watchdogs. Bound concurrent pools, leaving unrelated fixtures and the
// parallelism inside each runner unchanged.
var embeddedPoolSlots = make(chan struct{}, 4)

func runEmbeddedPoolCase(t *testing.T, mode, script, mock string) {
	t.Helper()
	embeddedPoolSlots <- struct{}{}
	defer func() { <-embeddedPoolSlots }()
	if out, err := scheduleHarnessWithMock(t, script, mock, "MODE="+mode); err != nil {
		t.Fatalf("embedded pool %s: %v\n%s", mode, err, out)
	}
}

func TestEmbeddedOrdinaryPoolKeepsEveryPackage(t *testing.T) {
	t.Parallel()
	mock := `#!/bin/bash
case "$1" in
 version) exit 0 ;;
 env) [[ "$MODE" != env-failure ]] || exit 7; printf '%s\n' "${GOFLAGS:-}"; exit 0 ;;
 list)
  package=${!#}; leaf=${package##*/}
  if [[ "$MODE" == metadata-failure && "$leaf" == arrowload && "$*" != *TestGoFiles* ]]; then exit 7; fi
  mkdir -p "$CASE_DIR/package-$leaf"
  if [[ "$MODE" == missing-source && "$leaf" == upgrade && "$*" == *TestGoFiles* ]]; then
   printf '%s\t%s\nmissing_test.go\n' "$CASE_DIR/package-$leaf" "$package"
   exit 0
  fi
  if [[ ( "$MODE" == testmain || "$MODE" == pooled-testmain ) && "$leaf" == upgrade ]] || [[ "$MODE" == batch-testmain && "$leaf" == dml ]]; then
   printf 'func TestMain() {}\n' > "$CASE_DIR/package-$leaf/fixture_test.go"
  else
   printf 'package fixture\n' > "$CASE_DIR/package-$leaf/fixture_test.go"
  fi
  printf '%s\t%s\nfixture_test.go\n' "$CASE_DIR/package-$leaf" "$package"
  exit 0 ;;
 test)
  if [[ " $* " == *' -c '* ]]; then
   package=${!#}; leaf=${package##*/}
   mkdir "$CASE_DIR/compiled-$leaf" || exit 90
   [[ "$MODE" != build-failure || "$leaf" != arrowload ]] || exit 7
   while [[ "$1" != -o ]]; do shift; done
   if [[ "$MODE" == bad-inventory && "$leaf" == upgrade ]]; then
    printf '#!/bin/bash\nprintf "TestA\\nTestA\\n"\n' > "$2"
   elif [[ "$leaf" == issues ]]; then
    printf '#!/bin/bash\nprintf "TestA\\nTestB\\nTestC\\nTestD\\nTestE\\nTestF\\nTestG\\nTestH\\n"\n' > "$2"
   else
    printf '#!/bin/bash\nprintf "TestA\\nTestB\\nTestC\\nTestD\\n"\n' > "$2"
   fi
   printf '# owner=%s\n' "$package" >> "$2"
   chmod +x "$2"
   exit 0
  fi
  if [[ "$MODE" == unknown-* ]]; then
   [[ " $* " == *' -p 1 '* && -z "${MO_TEST_CLUSTER_ADMISSION_POOL_SIZE:-}" ]] || exit 110
   root=github.com/matrixorigin/matrixone/pkg/tests
   [[ "$*" == *" -timeout 17m $root/unknown $root/other" ]] || exit 111
   [[ $(wc -l < "$CASE_DIR/events") -eq 6 ]] || exit 112
   mkdir "$CASE_DIR/exclusive" || exit 113
   [[ "$MODE" != unknown-failure ]] || exit 7
  else
   touch "$CASE_DIR/fallback"
  fi
  printf '{"Action":"pass","Package":"fallback"}\n'
  exit 0 ;;
 tool)
  # The batched pool uses five slots; the whole-package fallback keeps four.
  [[ "$2" == test2json && ( "$MO_TEST_CLUSTER_ADMISSION_POOL_SIZE" == 5 || "$MO_TEST_CLUSTER_ADMISSION_POOL_SIZE" == 4 ) && "$GOMAXPROCS" == 2 ]] || exit 91
  printf '%s\n' "${GOGC:-unset}" >> "$CASE_DIR/gogc"
  package=""; selector=""
  while (( $# )); do
   if [[ "$1" == *.test ]]; then
    grep -Fxq "# owner=$package" "$1" || exit 109
   fi
   case "$1" in -p) package=$2; shift ;; -test.run=*) selector=${1#*=} ;; esac
   shift
  done
  [[ -n "$package" && -n "$selector" ]] || exit 92
  printf '%s %s\n' "$package" "$selector" >> "$CASE_DIR/events"
  if [[ ( "$MODE" == failure || "$MODE" == unknown-pool-failure ) && "$package" == */upgrade && "$selector" == *TestA* ]]; then
   printf '{"Action":"fail","Package":"%s"}\n' "$package"
   exit 7
  fi
  printf '{"Action":"pass","Package":"%s"}\n' "$package"
  exit 0 ;;
esac
exit 93
`
	for _, mode := range []string{"success", "with-batches", "batch-testmain", "pooled-testmain", "pooled-inventory-timeout", "pooled-late-deadline", "testmain", "missing-source", "bad-inventory", "inventory-timeout", "low-disk", "goflags", "env-failure", "metadata-failure", "build-failure", "unknown-package", "unknown-failure", "unknown-pool-failure", "failure"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			script := `source ./run_ut.sh UT
function logger() { :; }
trap handle_ut_termination TERM
UT_PARALLEL=8 OSTYPE_PREFIX=linux UT_EMBEDDED_BATCHES=4 UT_EMBEDDED_PACKAGE_PARALLEL=4
UT_PREBUILD_MIN_FREE_KB=1 UT_TIMEOUT=17 TAGS=matrixone_test
scope=$'github.com/matrixorigin/matrixone/pkg/tests/upgrade\ngithub.com/matrixorigin/matrixone/pkg/tests/arrowload\ngithub.com/matrixorigin/matrixone/pkg/tests/sqlintegration/multicn'
if [[ "$MODE" == batch-testmain || "$MODE" == pooled-testmain || "$MODE" == pooled-inventory-timeout || "$MODE" == pooled-late-deadline ]]; then
 scope+=$'\ngithub.com/matrixorigin/matrixone/pkg/tests/dml\ngithub.com/matrixorigin/matrixone/pkg/tests/sqlintegration'
fi
if [[ "$MODE" == pooled-inventory-timeout ]]; then
 function run_race_inventory_with_deadline() { deadline=1; return 124; }
fi
if [[ "$MODE" == pooled-late-deadline ]]; then
 # Discovery succeeds, but the pool reaches the upgrade batches only after
 # the time a discovery-based deadline would allow. They must still run.
 eval "$(declare -f run_race_inventory_with_deadline | sed '1s/^run_race_inventory_with_deadline/discover_race_inventory/')"
 function run_race_inventory_with_deadline() { discover_race_inventory "$@" || return; deadline=1; }
fi
if [[ "$MODE" == with-batches ]]; then
 scope+=$'\ngithub.com/matrixorigin/matrixone/pkg/tests/dml\ngithub.com/matrixorigin/matrixone/pkg/tests/sqlintegration\ngithub.com/matrixorigin/matrixone/pkg/tests/issues'
 # One measured dml root outweighs every other job: its batch starts first.
 UT_RACE_COST_PROFILE="$CASE_DIR/profile.tsv"
 printf 'github.com/matrixorigin/matrixone/pkg/tests/dml\tTestC\t900000\n' > "$UT_RACE_COST_PROFILE"
elif [[ "$MODE" == low-disk ]]; then
 function df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\nmock 1 1 0 100%% /\n'; }
elif [[ "$MODE" == goflags ]]; then
 export GOFLAGS='-run=TestA'
elif [[ "$MODE" == unknown-* ]]; then
 scope+=$'\ngithub.com/matrixorigin/matrixone/pkg/tests/unknown\ngithub.com/matrixorigin/matrixone/pkg/tests/other'
elif [[ "$MODE" == inventory-timeout ]]; then
 function run_race_inventory_with_deadline() { deadline=1; return 124; }
fi
: > "$CASE_DIR/events"
# run_tests owns these; the pooled path runs the engine wave while it links.
shard_engine=1 engine_package=example/engine engine_race_parallel=3
if [[ "$MODE" == success ]]; then UT_ENGINE_DURING_PREBUILD=0; fi
function run_engine_stage() {
 ENGINE_STAGE_DONE=1
 [[ -n "$CLUSTER_PREBUILD_JOB_PID" && "$1 $2" == "example/engine 3" ]] || return 2
 # No pooled test process has started yet.
 [[ ! -s "$CASE_DIR/events" ]] || return 3
 printf 'engine\n' >> "$CASE_DIR/engine"
}
status=0
run_embedded_tests "$scope" || status=$?
if [[ "$MODE" == with-batches || "$MODE" == pooled-testmain ]]; then
 [[ "$(cat "$CASE_DIR/engine" 2>/dev/null)" == engine ]] || exit 121
elif [[ "$MODE" == success ]]; then
 [[ ! -e "$CASE_DIR/engine" ]] || exit 122
fi
if [[ "$MODE" == unknown-* ]]; then [[ -d "$CASE_DIR/exclusive" ]] || exit 114; fi
if [[ "$MODE" == failure || "$MODE" == unknown-pool-failure ]]; then [[ "$status" == 1 ]] || exit 94
elif [[ "$MODE" == unknown-failure ]]; then [[ "$status" != 0 ]] || exit 115
elif [[ "$MODE" == inventory-timeout || "$MODE" == pooled-inventory-timeout ]]; then [[ "$status" == 124 ]] || exit 104
else [[ "$status" == 0 ]] || exit 95; fi
if [[ "$MODE" == low-disk || "$MODE" == goflags || "$MODE" == env-failure || "$MODE" == metadata-failure || "$MODE" == build-failure ]]; then
 [[ -f "$CASE_DIR/fallback" && ! -s "$CASE_DIR/events" ]] || exit 96
else
 [[ ! -e "$CASE_DIR/fallback" ]] || exit 97
 # An unclassified owner runs alone through go test after the measured pool.
 if [[ "$MODE" == unknown-* ]]; then
  [[ $(grep -c '/unknown ' "$CASE_DIR/events") == 0 ]] || exit 111
 fi
 [[ $(grep -c '/multicn ' "$CASE_DIR/events") == 1 && $(grep -c '/arrowload ' "$CASE_DIR/events") == 1 ]] || exit 98
 if [[ "$MODE" == inventory-timeout || "$MODE" == pooled-inventory-timeout ]]; then
  [[ $(grep -c '/upgrade ' "$CASE_DIR/events") == 0 ]] || exit 105
  grep -q 'shared test timeout exhausted before batch execution' "$UT_REPORT" || exit 106
 elif [[ "$MODE" == testmain || "$MODE" == pooled-testmain || "$MODE" == missing-source || "$MODE" == bad-inventory ]]; then
  [[ $(grep -c '/upgrade ' "$CASE_DIR/events") == 1 ]] || exit 99
  grep -Fxq 'github.com/matrixorigin/matrixone/pkg/tests/upgrade .*' "$CASE_DIR/events" || exit 100
 else
  [[ $(grep -c '/upgrade ' "$CASE_DIR/events") == 4 ]] || exit 101
  for name in TestA TestB TestC TestD; do
   [[ $(grep -c "/upgrade .*${name}" "$CASE_DIR/events") == 1 ]] || exit 102
  done
 fi
fi
if [[ "$MODE" == pooled-testmain ]]; then
 # Only upgrade falls back to one job; the batched packages keep their batches.
 [[ $(grep -c '/dml ' "$CASE_DIR/events") == 4 && $(grep -c '/sqlintegration ' "$CASE_DIR/events") == 4 ]] || exit 117
fi
if [[ "$MODE" == pooled-inventory-timeout ]]; then
 # Every discovery expired: no batched package starts or runs whole.
 [[ $(grep -c -E '/(dml|sqlintegration) ' "$CASE_DIR/events") == 0 ]] || exit 118
fi
if [[ "$MODE" == batch-testmain ]]; then
 # An audited package that gained a TestMain still runs, as one pooled job.
 grep -Fxq 'github.com/matrixorigin/matrixone/pkg/tests/dml .*' "$CASE_DIR/events" || exit 115
 [[ $(grep -c '/dml ' "$CASE_DIR/events") == 1 && $(grep -c '/sqlintegration ' "$CASE_DIR/events") == 4 ]] || exit 116
fi
if [[ "$MODE" == with-batches ]]; then
 for leaf in dml sqlintegration; do
  grep -q "event=finish stage=embedded-prebuild label=.*/$leaf status=0 " "$UT_CHECKPOINT" || exit 107
  [[ $(grep -c "/$leaf " "$CASE_DIR/events") == 4 ]] || exit 108
 done
 # The audited packages share the ordinary pool; no sequential package phase.
 ! grep -q 'label=batched embedded-cluster race-test package' "$UT_CHECKPOINT" || exit 112
 grep -q 'event=start stage=embedded label=github.com/matrixorigin/matrixone/pkg/tests/dml status= detail=package_index=0 ' "$UT_CHECKPOINT" || exit 113
 grep -Fxq 'github.com/matrixorigin/matrixone/pkg/tests/dml ^(TestC)$' "$CASE_DIR/events" || exit 114
 # pkg/tests/issues joins the pool as eight batches, one root each here.
 [[ $(grep -c '/issues ' "$CASE_DIR/events") == 8 ]] || exit 123
 # Pooled batch processes trade a little GC CPU for a lower memory peak.
 [[ -s "$CASE_DIR/gogc" ]] && ! grep -qvFx 50 "$CASE_DIR/gogc" || exit 119
fi
if [[ "$MODE" == success ]]; then
 # Without batched packages the pool keeps the default collector.
 ! grep -qvFx unset "$CASE_DIR/gogc" || exit 120
fi
[[ -z "$CURRENT_UT_PID$CLUSTER_PREBUILD_JOB_PID$PREBUILT_RACE_REPORT$CLUSTER_PREBUILD_DIR" ]] || exit 103
`
			runEmbeddedPoolCase(t, mode, script, mock)
		})
	}
}

func TestEmbeddedPrebuildCleanupRetainsFailedOwner(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"artifact", "directory"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			script := `source ./run_ut.sh UT
function logger() { :; }
CLUSTER_PREBUILD_DIR="$CASE_DIR/prebuild"
CLUSTER_PREBUILD_REPORT="$CLUSTER_PREBUILD_DIR/report"
mkdir "$CLUSTER_PREBUILD_DIR"
printf 'build diagnostic\n' > "$CLUSTER_PREBUILD_REPORT.build.0"
if [[ "$MODE" == artifact ]]; then
 function rm() { return 1; }
else
 : > "$CLUSTER_PREBUILD_DIR/unexpected"
fi
status=0; cleanup_embedded_prebuild || status=$?
[[ "$status" == 1 && -d "$CLUSTER_PREBUILD_DIR" && -n "$CLUSTER_PREBUILD_REPORT" ]] || exit 90
grep -q 'build diagnostic' "$UT_STDERR" || exit 91
unset -f rm 2>/dev/null || true
if [[ "$MODE" == directory ]]; then rm "$CLUSTER_PREBUILD_DIR/unexpected"; fi
saved_dir=$CLUSTER_PREBUILD_DIR
cleanup_embedded_prebuild || exit 92
[[ -z "$CLUSTER_PREBUILD_DIR$CLUSTER_PREBUILD_REPORT" && ! -e "$saved_dir" ]] || exit 93
`
			out, err := scheduleHarnessWithMock(t, script, scheduleHarnessMock(), "MODE="+mode)
			if err != nil {
				t.Fatalf("%s cleanup must retain its owner until removal succeeds: %v\n%s", mode, err, out)
			}
		})
	}
}

func TestEmbeddedPrebuildDefaultsIgnoreHostSettings(t *testing.T) {
	t.Setenv("UT_PREBUILD_EMBEDDED", "0")
	t.Setenv("UT_HARD_TIMEOUT", "1s")
	if out, err := scheduleHarness(t, `source ./run_ut.sh UT
[[ "$UT_PREBUILD_EMBEDDED" == 1 && "$UT_HARD_TIMEOUT" == 120m ]]`); err != nil {
		t.Fatalf("inherited runner settings leaked into the fixture: %v\n%s", err, out)
	}
}

func TestEmbeddedPrebuildAuthoritativeExecution(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"success", "reclaim", "build-failure", "no-binary", "metadata-failure", "low-disk", "off", "test-failure", "execution-undrained"} {
		t.Run(mode, func(t *testing.T) {
			script := embeddedSetup + `
if [[ "$MODE" == low-disk ]]; then
 # Force the production disk guard independently of the host filesystem.
 function df() { printf 'Filesystem 1024-blocks Used Available Capacity Mounted\nmock 1 1 0 100%% /\n'; }
fi
if [[ "$MODE" == execution-undrained ]]; then
 # Replace only the child boundary: exercise the real command join and consumer.
 function run_prebuilt_embedded_tests() {
  printf 'retained\n' > "$PREBUILT_RACE_REPORT.00"
  return 125
 }
fi
if [[ "$MODE" != off ]]; then start_embedded_prebuild "$scope" 2; fi
artifact_dir=$CLUSTER_PREBUILD_DIR
status=0
run_embedded_tests "$scope" || status=$?
if [[ "$MODE" == execution-undrained ]]; then
 [[ "$status" == 125 && -z "$CURRENT_UT_PID$CLUSTER_PREBUILD_JOB_PID" ]] || exit 110
 [[ -d "$artifact_dir" && -f "$PREBUILT_RACE_REPORT.00" && ! -d "$CASE_DIR/authoritative" ]] || exit 111
 run_embedded_tests "$scope"; [[ "$?" == 125 ]] || exit 112
 trap 'status=$?; [[ -d "$artifact_dir" && -f "$PREBUILT_RACE_REPORT.00" && ! -d "$CASE_DIR/authoritative" ]] || status=113; exit "$status"' EXIT
 kill -TERM "$$"
 exit 114
fi
if (( status != 0 )); then printf 'authoritative status=%s\n' "$status"; cat "$UT_REPORT" "$UT_STDERR"; fi
if [[ "$MODE" == test-failure ]]; then
 [[ "$status" != 0 ]] || exit 90
else
 [[ "$status" == 0 ]] || exit 91
fi
if [[ "$MODE" == off || "$MODE" == low-disk || "$MODE" == build-failure || "$MODE" == no-binary || "$MODE" == metadata-failure ]]; then
 [[ -d "$CASE_DIR/authoritative" && "$(grep -c '^authoritative$' "$UT_REPORT")" == 1 ]] || exit 92
 for p in a b c; do [[ ! -d "$CASE_DIR/executed-$p" ]] || exit 106; done
else
 [[ ! -d "$CASE_DIR/authoritative" ]] || exit 107
 for p in a b c; do [[ -d "$CASE_DIR/executed-$p" ]] || exit 108; done
fi
if [[ "$MODE" == low-disk ]]; then
 for p in a b c; do [[ ! -d "$CASE_DIR/compiled-$p" ]] || exit 109; done
elif [[ "$MODE" != off ]]; then
 for p in a b c; do
  [[ -d "$CASE_DIR/compiled-$p" ]] || exit 93
  [[ "$(grep -c "^build-$p$" "$UT_STDERR")" == 1 ]] || exit 94
 done
fi
if [[ "$MODE" == success || "$MODE" == build-failure ]]; then
 for p in a b c; do
  grep -q "event=start stage=embedded-prebuild label=example/$p status= detail=package_index=" "$UT_CHECKPOINT" || exit 97
  grep -q "event=pid-start stage=embedded-prebuild label=example/$p status= detail=package_index=" "$UT_CHECKPOINT" || exit 98
  grep -q "event=finish stage=embedded-prebuild label=example/$p status=" "$UT_CHECKPOINT" || exit 99
 done
 if [[ "$MODE" == success ]]; then
  grep -q 'event=finish stage=embedded-prebuild label=example/a status=0 detail=package_index=' "$UT_CHECKPOINT" || exit 100
  grep -q 'event=finish stage=embedded-prebuild label=example/b status=0 detail=package_index=' "$UT_CHECKPOINT" || exit 101
  grep -q 'event=finish stage=embedded-prebuild label=example/c status=0 detail=package_index=' "$UT_CHECKPOINT" || exit 102
 else
  grep -q 'event=finish stage=embedded-prebuild label=example/b status=7 detail=package_index=' "$UT_CHECKPOINT" || exit 103
  grep -q 'event=join-finish stage=embedded-prebuild label=compile embedded-cluster packages status=1 detail=compile_only=true' "$UT_CHECKPOINT" || exit 104
 fi
 join_start=$(grep -n 'event=join-start stage=embedded-prebuild label=compile embedded-cluster packages' "$UT_CHECKPOINT" | cut -d: -f1)
 join_finish=$(grep -n 'event=join-finish stage=embedded-prebuild label=compile embedded-cluster packages' "$UT_CHECKPOINT" | cut -d: -f1)
 [[ -n "$join_start" && -n "$join_finish" && "$join_start" -lt "$join_finish" ]] || exit 105
fi
[[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID$CLUSTER_PREBUILD_REPORT$CLUSTER_PREBUILD_DIR" ]] || exit 95
[[ -z "$artifact_dir" || ! -d "$artifact_dir" ]] || exit 96
`
			out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, nil, "MODE="+mode, "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
			if mode == "execution-undrained" {
				exit, ok := err.(*exec.ExitError)
				if !ok || exit.ExitCode() != 125 {
					t.Fatalf("undrained embedded execution: %v\n%s", err, out)
				}
			} else if err != nil {
				t.Fatalf("embedded %s: %v\n%s", mode, err, out)
			}
		})
	}
}

func TestEmbeddedPrebuiltExecutionUsesBoundedProcessPool(t *testing.T) {
	t.Parallel()
	script := embeddedSetup + `
start_embedded_prebuild "$scope" 1
artifact_dir=$CLUSTER_PREBUILD_DIR
mkfifo "$CASE_DIR/pool-release-a" "$CASE_DIR/pool-release-b" "$CASE_DIR/pool-release-c"
exec 10<>"$CASE_DIR/pool-release-a"
exec 11<>"$CASE_DIR/pool-release-b"
exec 12<>"$CASE_DIR/pool-release-c"
release_pool_children() {
 printf 'release\n' >&10
 printf 'release\n' >&11
 printf 'release\n' >&12
}
pool_driver_pid=""
cleanup_pool_driver() {
 release_pool_children
 if [[ -n "$pool_driver_pid" ]]; then
  kill -TERM "$pool_driver_pid" 2>/dev/null || true
  wait "$pool_driver_pid" 2>/dev/null || true
 fi
}
trap cleanup_pool_driver EXIT
(
 trap release_pool_children EXIT
 trap 'exit 143' TERM INT
 # The harness deadline bounds the whole operation. Precompilation may still
 # be running here, so worker readiness must not start a separate short timer.
 read -r first first_pid <&8 || exit 100
 read -r second second_pid <&8 || exit 101
 [[ "$first $second" == 'a b' || "$first $second" == 'b a' ]] || exit 102
 [[ "$first_pid" != "$second_pid" ]] || exit 103
 kill -0 "$first_pid" && kill -0 "$second_pid" || exit 104
 [[ -e "$CASE_DIR/active-a" && -e "$CASE_DIR/active-b" && ! -e "$CASE_DIR/executed-c" ]] || exit 105
 printf 'release\n' >&10
 read -r third third_pid <&8 || exit 106
 [[ "$third" == c && "$third_pid" != "$first_pid" && "$third_pid" != "$second_pid" ]] || exit 107
 kill -0 "$third_pid" || exit 108
 [[ ! -e "$CASE_DIR/active-a" && -e "$CASE_DIR/active-b" && -e "$CASE_DIR/active-c" ]] || exit 109
) &
pool_driver_pid=$!
status=0
UT_EMBEDDED_PACKAGE_PARALLEL=2 run_embedded_tests "$scope" || status=$?
driver_status=0
wait "$pool_driver_pid" || driver_status=$?
pool_driver_pid=""
[[ "$status" == 0 && "$driver_status" == 0 ]] || {
 printf 'embedded execution status=%s pool driver status=%s\n' "$status" "$driver_status" >&2
 exit 90
}
[[ "$(grep -c '^pool=2 ' "$CASE_DIR/pool-events")" == 3 ]] || exit 91
# Indexed execution checkpoints exclude the outer command and compile events.
awk '
$5 == "stage=embedded" && $6 ~ /^label=example\/[abc]$/ && /detail=package_index=[0-2] .*prebuilt=true/ {
 package=substr($6,7)
 if ($4 == "event=start") {
  if (started[package]++) bad=1
  starts++; active++
  if (active > peak) peak=active
  start_at[package]=NR
 } else if ($4 == "event=finish") {
  if (!started[package] || finished[package]++ || $7 != "status=0") bad=1
  if (!finishes && starts != 2) bad=1
  finishes++; active--
  finish_at[package]=NR
 }
 if (active < 0 || active > 2) bad=1
}
END {
 if (bad || starts != 3 || finishes != 3 || active != 0 || peak != 2 ||
     !(finish_at["example/a"] < start_at["example/c"] && start_at["example/c"] < finish_at["example/b"])) exit 1
}' "$UT_CHECKPOINT" || { cat "$UT_CHECKPOINT" >&2; exit 92; }
[[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID" ]] || exit 93
[[ ! -d "$artifact_dir" ]] || exit 94
for leaf in a b c; do [[ ! -e "$CASE_DIR/active-$leaf" ]] || exit 95; done
cat "$UT_REPORT"
`
	out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, nil,
		"MODE=pool", "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
	if err != nil {
		t.Fatalf("embedded bounded process pool: %v\n%s", err, out)
	}
	assertScheduleJSONReport(t, out, map[string]string{"example/a": "pass", "example/b": "pass", "example/c": "pass"})
}

// Exercise preparation and consumption as well as admission. Compilation
// indices intentionally differ from execution indices after pkg/embed moves.
func TestEmbeddedPrebuiltAdmission(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, parallel, mode string
	}{
		{"serial", "1", "success"},
		{"pool", "2", "success"},
		{"heavy-failure", "2", "heavy-failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := embeddedSetup + `
scope=$'github.com/matrixorigin/matrixone/pkg/bootstrap\ngithub.com/matrixorigin/matrixone/pkg/embed\ngithub.com/matrixorigin/matrixone/pkg/tests/arrowload\ngithub.com/matrixorigin/matrixone/pkg/tests/sqlintegration\ngithub.com/matrixorigin/matrixone/pkg/tests/dml'
# Concurrent Bash readers do not consume FIFO lines atomically. Give each
# light package its own release channel; heavy packages execute exclusively.
mkfifo "$CASE_DIR/release-heavy" "$CASE_DIR/release-arrowload" "$CASE_DIR/release-dml"
exec 10<>"$CASE_DIR/release-heavy" 11<>"$CASE_DIR/release-arrowload" 12<>"$CASE_DIR/release-dml"
release_children() { printf 'release\nrelease\nrelease\n' >&10; printf 'arrowload\n' >&11; printf 'dml\n' >&12; }
driver_pid=""
cleanup_driver() {
 release_children
 if [[ -n "$driver_pid" ]]; then kill -TERM "$driver_pid" 2>/dev/null || true; wait "$driver_pid" 2>/dev/null || true; fi
}
trap cleanup_driver EXIT
start_embedded_prebuild "$scope" 1
artifact_dir=$CLUSTER_PREBUILD_DIR
(
 trap release_children EXIT
 trap 'exit 143' TERM INT
 # Reject a per-event timeout deterministically, even on a fast prebuild.
 # Only the controller overrides read. All five messages must arrive on
 # the real FIFO within the harness deadline.
 ready_observations=0
 function read() {
  local argument
  for argument in "$@"; do
   [[ "$argument" != -t* ]] || return 142
  done
  builtin read "$@" || return $?
  ready_observations=$((ready_observations + 1))
 }
 # Readiness is a barrier, bounded by the harness's existing outer deadline.
 for heavy in embed bootstrap; do
  read -r leaf pid <&8 || exit 100
  [[ "$leaf" == "$heavy" ]] || exit 101
  kill -0 "$pid" || exit 102
  printf 'release\n' >&10
 done
 if [[ "$UT_EMBEDDED_PACKAGE_PARALLEL" == 2 ]]; then
  read -r first first_pid <&8 || exit 103
  read -r second second_pid <&8 || exit 104
  [[ "$first $second" == 'arrowload dml' || "$first $second" == 'dml arrowload' ]] || exit 105
  [[ "$first_pid" != "$second_pid" ]] || exit 106
  kill -0 "$first_pid" && kill -0 "$second_pid" || exit 107
  printf 'arrowload\n' >&11
  printf 'dml\n' >&12
  read -r leaf pid <&8 || exit 108
  [[ "$leaf" == sqlintegration ]] || exit 109
  printf 'release\n' >&10
 else
  for next in arrowload sqlintegration dml; do
   read -r leaf pid <&8 || exit 110
   [[ "$leaf" == "$next" ]] || exit 111
   case "$leaf" in
    arrowload) printf 'arrowload\n' >&11 ;;
    dml) printf 'dml\n' >&12 ;;
    sqlintegration) printf 'release\n' >&10 ;;
   esac
  done
 fi
 [[ "$ready_observations" == 5 ]] || exit 116
) &
driver_pid=$!
status=0
run_embedded_tests "$scope" || status=$?
driver_status=0
wait "$driver_pid" || driver_status=$?
driver_pid=""
[[ "$driver_status" == 0 ]] || exit "$driver_status"
if [[ "$MODE" == heavy-failure ]]; then [[ "$status" != 0 ]] || exit 112; else [[ "$status" == 0 ]] || exit 113; fi
[[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID" && ! -d "$artifact_dir" ]] || exit 114
# Reconstruction proves every exclusion interval, not a sampled absence.
awk -v limit="$UT_EMBEDDED_PACKAGE_PARALLEL" -v mode="$MODE" '
$5 == "stage=embedded" && /detail=package_index=[0-4] .*prebuilt=true/ {
 package=substr($6,7); heavy=(package !~ /\/(arrowload|dml)$/)
 if ($4 == "event=start") {
  if (started[package]++ || (heavy && active) || heavy_active) bad=1
  active++; if (active>peak) peak=active
  if (heavy) heavy_active++
 } else if ($4 == "event=finish") {
  if (!started[package] || finished[package]++) bad=1
  expected_status=(mode == "heavy-failure" && package ~ /\/embed$/) ? "status=7" : "status=0"
  if ($7 != expected_status) bad=1
  active--; if (heavy) heavy_active--
 }
 if (active<0 || active>limit) bad=1
}
END { if (bad || length(started)!=5 || length(finished)!=5 || active || heavy_active || peak!=limit) exit 1 }
' "$UT_CHECKPOINT" || { cat "$UT_CHECKPOINT" >&2; exit 115; }
cat "$UT_REPORT"
`
			mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
if [[ "$1" == list ]]; then
 package=${!#}; leaf=${package##*/}
 mkdir -p "$CASE_DIR/package-$leaf"
 printf '%s\t%s\n' "$CASE_DIR/package-$leaf" "$package"
 exit 0
fi
if [[ "$1" == test ]]; then
 package=${!#}; leaf=${package##*/}
 [[ " $* " == *' -c '* ]] || exit 120
 while [[ "$1" != -o ]]; do shift; done
 output=$2
 printf '%s\n' "$output" > "$CASE_DIR/binary-$leaf"
 printf '#!/bin/sh\nprintf "%%s\\n" "%s"\n' "$package" > "$output"
 chmod +x "$output"
 exit 0
fi
if [[ "$1" == tool && "$2" == test2json ]]; then
 package=$5; binary=$6; leaf=${package##*/}
 [[ "$PWD" -ef "$CASE_DIR/package-$leaf" ]] || exit 121
 [[ "$binary" == "$(<"$CASE_DIR/binary-$leaf")" && "$("$binary")" == "$package" ]] || exit 122
 [[ " $* " == *' -test.run=.* '* || "${!#}" == '-test.run=.*' ]] || exit 123
 mkdir "$CASE_DIR/executed-$leaf" || exit 124
 printf '%s %s\n' "$leaf" "$$" >&8
 case "$leaf" in
  arrowload) read -r released <&11; [[ "$released" == "$leaf" ]] || exit 126 ;;
  dml) read -r released <&12; [[ "$released" == "$leaf" ]] || exit 126 ;;
  *) read -r _ <&10 ;;
 esac
 if [[ "$MODE" == heavy-failure && "$leaf" == embed ]]; then
  printf '{"Action":"fail","Package":"%s"}\n' "$package"
  exit 7
 fi
 printf '{"Action":"pass","Package":"%s"}\n' "$package"
 exit 0
fi
exit 125
`
			out, err := scheduleHarnessWithMockTimeout(t, 30*time.Second, script, mock, nil,
				"MODE="+tc.mode, "UT_EMBEDDED_PACKAGE_PARALLEL="+tc.parallel)
			if err != nil {
				t.Fatalf("prebuilt entry admission %s: %v\n%s", tc.name, err, out)
			}
			expected := map[string]string{
				"github.com/matrixorigin/matrixone/pkg/bootstrap":            "pass",
				"github.com/matrixorigin/matrixone/pkg/embed":                "pass",
				"github.com/matrixorigin/matrixone/pkg/tests/arrowload":      "pass",
				"github.com/matrixorigin/matrixone/pkg/tests/sqlintegration": "pass",
				"github.com/matrixorigin/matrixone/pkg/tests/dml":            "pass",
			}
			if tc.mode == "heavy-failure" {
				expected["github.com/matrixorigin/matrixone/pkg/embed"] = "fail"
			}
			assertScheduleJSONReport(t, out, expected)
		})
	}
}

func TestEmbeddedPrebuildCancellation(t *testing.T) {
	t.Parallel()
	// The runner can spend 15 seconds waiting for the prebuild owner after
	// TERM. Leave room for fixture startup, escalation and the other owner
	// in the join case before the harness itself cancels.
	const timeout = 30 * time.Second
	for _, phase := range []string{"build", "launch"} {
		t.Run(phase, func(t *testing.T) {
			script := embeddedSetup + `
cleanup_check() {
 status=$?
 for p in a b; do
  [[ -f "$CASE_DIR/stopped-$p" ]] || status=90
  if kill -0 "$(<"$CASE_DIR/pid-$p")" 2>/dev/null; then status=91; fi
  [[ "$(grep -c "^build-$p$" "$UT_STDERR")" == 1 ]] || status=92
 done
 [[ ! -d "$artifact_dir" ]] || status=93
 [[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID" ]] || status=94
 [[ ! -d "$CASE_DIR/compiled-c" && ! -d "$CASE_DIR/authoritative" ]] || status=95
 printf 'CANCELLED %s\n' "$status"
 exit "$status"
}

trap cleanup_check EXIT
function ut_test_prebuild_spawned() {
 artifact_dir=$CLUSTER_PREBUILD_DIR
 read -r _ <&8
 read -r _ <&8
 kill -TERM "$$"
}
start_embedded_prebuild "$scope" 2
artifact_dir=$CLUSTER_PREBUILD_DIR
[[ -n "$CLUSTER_PREBUILD_JOB_PID" && -d "$artifact_dir" ]] || exit 96
read -r _ <&8
read -r _ <&8
kill -TERM "$$"
`
			var transform func(string) string
			if phase == "launch" {
				transform = func(text string) string {
					const anchor = "    CLUSTER_PREBUILD_JOB_PID=$!\n"
					if strings.Count(text, anchor) != 1 {
						t.Fatal("missing unique prebuild publication")
					}
					return strings.Replace(text, anchor, "    ut_test_prebuild_spawned\n"+anchor, 1)
				}
			}
			out, err := scheduleHarnessWithMockTimeout(t, timeout, script, embeddedGoMock, transform, "MODE=build-cancel", "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != 143 || !strings.Contains(string(out), "CANCELLED 143") {
				t.Fatalf("embedded cancellation %s: %v\n%s", phase, err, out)
			}
		})
	}

	// Exercise the parent join path with the default helper ownership still
	// active. The injected hook delivers TERM after join-start but before the
	// blocking wait, so cancellation must stop both the issues owner and every
	// compiler child without falling through to authoritative execution.
	t.Run("join", func(t *testing.T) {
		joinCancelScript := "unset UT_HELPER_TERM_GRACE_TICKS\n" + embeddedSetup + `
[[ "$UT_HELPER_TERM_GRACE_TICKS" == 60 ]] || exit 98
# Keep the real wait/kill logic. Only the parent's prebuild wait observes the
# helper's drained-but-not-yet-acknowledged boundary through existing FIFOs.
wait_function=$(declare -f wait_for_ut_process_group)
# shellcheck disable=SC2016 # Match literal function syntax, not the current tick.
wait_anchor='tick=$((tick + 1))'
[[ "$wait_function" == *"$wait_anchor"* ]] || exit 99
wait_suffix=${wait_function#*"$wait_anchor"}
[[ "$wait_suffix" != *"$wait_anchor"* ]] || exit 99
eval "${wait_function/wait_for_ut_process_group/wait_for_ut_unobserved_group}"
wait_function=${wait_function/wait_for_ut_process_group/wait_for_ut_observed_group}
# shellcheck disable=SC2016 # Expand these locals only inside the copied function.
wait_function=${wait_function/"$wait_anchor"/'tick=$((tick + 1)); ut_test_prebuild_grace_tick "$pid" "$tick"'}
eval "$wait_function"
function ut_test_prebuild_grace_tick() {
 if (( $2 == 1 )); then read -r _ <&8; fi
 if (( $2 == 5 )); then
  printf 'release\n' >&7
  read -r _ <&8
 fi
}
function wait_for_ut_process_group() {
 if (( UT_TERMINATING == 1 )) && [[ "$1" == "$CLUSTER_PREBUILD_JOB_PID" ]]; then
  wait_for_ut_observed_group "$@"
 else
  wait_for_ut_unobserved_group "$@"
 fi
}

cleanup_check() {
 status=$?
 completion=no; retained=no
 [[ -f "$G_WKSP/$G_TS-owner-complete.CLUSTER_PREBUILD_JOB_PID" && "$(<"$G_WKSP/$G_TS-owner-complete.CLUSTER_PREBUILD_JOB_PID")" == 143 ]] && completion=yes
 [[ -d "$artifact_dir" ]] && retained=yes
 printf 'JOIN_STATE status=%s drain=%s ack=%s retained=%s\n' "$status" "$CLUSTER_PREBUILD_DRAIN_FAILED" "$completion" "$retained"
 for p in a b; do
  [[ -f "$CASE_DIR/stopped-$p" ]] || status=90
  if kill -0 "$(<"$CASE_DIR/pid-$p")" 2>/dev/null; then status=91; fi
  [[ "$(grep -c "^build-$p$" "$UT_STDERR")" == 1 ]] || status=92
 done
 [[ -f "$CASE_DIR/issues-stopped" ]] || status=96
 if kill -0 "$issues_pid" 2>/dev/null; then status=97; fi
 [[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID$CLUSTER_PREBUILD_REPORT$CLUSTER_PREBUILD_DIR" ]] || status=93
 [[ ! -d "$artifact_dir" ]] || status=94
 [[ ! -d "$CASE_DIR/authoritative" ]] || status=95
 printf 'JOIN_CANCELLED %s\n' "$status"
 exit "$status"
}
trap cleanup_check EXIT
start_embedded_prebuild "$scope" 2
artifact_dir=$CLUSTER_PREBUILD_DIR
[[ -n "$CLUSTER_PREBUILD_JOB_PID" && -d "$artifact_dir" ]] || exit 96
read -r _ <&8
read -r _ <&8
start_ut_command serial issues bash -c '
 trap '\''touch "$CASE_DIR/issues-stopped"; exit 143'\'' TERM
 touch "$CASE_DIR/issues-active"
 while :; do sleep 0.01; done
'
issues_pid=$CURRENT_UT_PID
while [[ ! -e "$CASE_DIR/issues-active" ]]; do sleep 0.01; done
# Signal the parent after join_ut_owner has installed its TERM trap.
wait() {
 if (( $# == 1 && UT_TERMINATING == 0 )) && [[ "$1" == "$CLUSTER_PREBUILD_JOB_PID" ]]; then
  kill -TERM "$$"
 fi
 builtin wait "$@"
}
run_embedded_tests "$scope"
`
		joinCancelTransform := func(text string) string {
			const completion = `        wait 2>/dev/null || true
        publish_ut_helper_completion 143 || exit 125
        exit 143
    }
    trap cancel_embedded_wave TERM
`
			if strings.Count(text, completion) != 1 {
				t.Fatal("missing unique embedded cancellation completion")
			}
			barrier := `        wait 2>/dev/null || true
        printf 'drained\n' >&8
        read -r _ <&7
        publish_ut_helper_completion 143 || exit 125
        printf 'published\n' >&8
        exit 143
    }
    trap cancel_embedded_wave TERM
`
			return strings.Replace(text, completion, barrier, 1)
		}
		out, err := scheduleHarnessWithMockTimeout(t, timeout, joinCancelScript, embeddedGoMock, joinCancelTransform, "MODE=build-cancel", "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
		exit, ok := err.(*exec.ExitError)
		if !ok || exit.ExitCode() != 143 || !strings.Contains(string(out), "JOIN_CANCELLED 143") || !strings.Contains(string(out), "JOIN_STATE status=143 drain=0 ack=yes retained=no") {
			t.Fatalf("embedded prebuild join cancellation: %v\n%s", err, out)
		}
	})
}

func TestEmbeddedPrebuiltExecutionCancellation(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"running", "active-publication", "watchdog-publication", "cleanup"} {
		t.Run(phase, func(t *testing.T) {
			script := embeddedSetup + `
scope=$'example/b\ngithub.com/matrixorigin/matrixone/pkg/embed\nexample/c'
cleanup_check() {
 status=$?
 [[ -f "$CASE_DIR/stopped-execute-a" ]] || status=90
 if kill -0 "$(<"$CASE_DIR/pid-execute-a")" 2>/dev/null; then status=91; fi
 [[ ! -d "$artifact_dir" ]] || status=92
 [[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID" ]] || status=93
 [[ ! -d "$CASE_DIR/executed-b" && ! -d "$CASE_DIR/executed-c" ]] || status=94
 printf 'EXECUTE_CANCELLED %s\n' "$status"
 exit "$status"
}
function ut_test_execution_spawned() {
 read -r _ <&8
 kill -TERM $$
}
trap cleanup_check EXIT
if [[ "$PHASE" == cleanup ]]; then
 mkfifo "$CASE_DIR/cleanup-ready" "$CASE_DIR/cleanup-release"
 exec 11<>"$CASE_DIR/cleanup-ready" 12<>"$CASE_DIR/cleanup-release"
 eval "$(declare -f checkpoint_ut_event | sed '1s/checkpoint_ut_event/original_checkpoint_ut_event/')"
 function checkpoint_ut_event() {
  if [[ "$1" == cancel ]]; then printf 'ready\n' >&11; read -r _ <&12; fi
  original_checkpoint_ut_event "$@"
 }
 (read -r _ <&8; kill -TERM $$; read -r _ <&11; kill -TERM $$; printf 'release\n' >&12) &
fi
start_embedded_prebuild "$scope" 1
artifact_dir=$CLUSTER_PREBUILD_DIR
if [[ "$PHASE" == running ]]; then (read -r _ <&8; kill -TERM $$) & fi
run_embedded_tests "$scope" 2
`
			var transform func(string) string
			mock := embeddedGoMock
			switch phase {
			case "running", "active-publication", "watchdog-publication", "cleanup":
				mock = strings.Replace(mock, `trap 'touch "$CASE_DIR/stopped-execute-a"; exit 143' TERM`, `trap 'fixture_self_pid fixture_pid; printf "MOCK_TERM shell=%s\n" "$fixture_pid" >&16; touch "$CASE_DIR/stopped-execute-a"; printf "MOCK_STOPPED shell=%s\n" "$fixture_pid" >&16; printf "stopped\n" >&17; exit 143' TERM`, 1)
				script = strings.Replace(script, " printf 'EXECUTE_CANCELLED %s\\n' \"$status\"", " cat \"$CASE_DIR/ut-signal-trace.log\"\n printf 'EXECUTE_CANCELLED %s\\n' \"$status\"", 1)
				script = strings.Replace(script, "function ut_test_execution_spawned() {", `exec 16>"$CASE_DIR/ut-signal-trace.log"
mkfifo "$CASE_DIR/term-ack"
exec 17<>"$CASE_DIR/term-ack"
fixture_self_pid fixture_pid
printf 'BASH %s outer=%s shell=%s\n' "$BASH_VERSION" "$$" "$fixture_pid" >&16
function kill() {
 local result=0 fixture_pid
 fixture_self_pid fixture_pid
 builtin kill "$@" || result=$?
 if [[ "$1" != -0 ]]; then printf 'KILL shell=%s result=%s args=%s\n' "$fixture_pid" "$result" "$*" >&16; fi
 # This mock promises graceful TERM handling. A busy CI host may otherwise
 # exhaust the runner's valid KILL fallback before the marker is scheduled.
 # Acknowledge this fixture's handler before starting that grace-period probe;
 # separate resistant-child tests continue to exercise the forced-KILL path.
 if (( result == 0 )) && [[ "$1" == -TERM && "${2:-}" == -- && -n "${test_pids[0]:-}" && "${3:-}" == "-${test_pids[0]}" ]]; then
  read -r _ <&17
  printf 'TERM_ACK shell=%s\n' "$fixture_pid" >&16
 fi
 return "$result"
}
function ut_test_execution_spawned() {`, 1)
				script = strings.Replace(script, " kill -TERM $$\n}", " kill -TERM $$\n fixture_self_pid fixture_pid\n printf 'HOOK shell=%s watchdog=%s pending=%s\\n' \"$fixture_pid\" \"$1\" \"$term_pending\" >&16\n}", 1)
				if phase == "cleanup" {
					script = strings.Replace(script, `if [[ "$1" == cancel ]]; then printf 'ready\n' >&11; read -r _ <&12; fi`, `if [[ "$1" == cancel ]]; then
   fixture_self_pid checkpoint_pid
   printf 'ROOT_CANCEL shell=%s terminating=%s\n' "$checkpoint_pid" "$UT_TERMINATING" >&16
   printf 'ready\n' >&11
   read -r _ <&12
   printf 'ROOT_RELEASE shell=%s\n' "$checkpoint_pid" >&16
  fi`, 1)
					script = strings.Replace(script, `(read -r _ <&8; kill -TERM $$; read -r _ <&11; kill -TERM $$; printf 'release\n' >&12) &`, `(read -r _ <&8; kill -TERM $$; read -r _ <&11
  fixture_self_pid observer_pid
  printf 'OBSERVER_ACK shell=%s outer=%s\n' "$observer_pid" "$$" >&16
  kill -TERM $$
  printf 'release\n' >&12
  printf 'OBSERVER_RELEASE shell=%s\n' "$observer_pid" >&16) &`, 1)
				}
				transform = func(text string) string {
					anchor := "            watchdog_pids[index]=$!\n"
					if phase == "active-publication" {
						anchor = "            test_pids[index]=$!\n"
					}
					if strings.Count(text, anchor) != 1 {
						t.Fatal("missing watchdog pid publication")
					}
					boundary := strings.Index(text, "function run_prebuilt_race_commands(){")
					if boundary < 0 {
						t.Fatal("missing prebuilt execution owner")
					}
					prefix := text[:boundary]
					prefix = strings.Replace(prefix, "    done\n    stop_ut_heartbeat\n", "    done\n    fixture_self_pid fixture_pid\n    printf 'ROOT_NOTIFIED shell=%s\\n' \"$fixture_pid\" >&16\n    stop_ut_heartbeat\n", 1)
					text = text[boundary:]
					text = strings.ReplaceAll(text, "trap 'term_pending=1' TERM", "trap 'term_pending=1; fixture_self_pid fixture_pid; printf \"DEFERRED shell=%s\\n\" \"$fixture_pid\" >&16' TERM")
					text = strings.ReplaceAll(text, `            restore_ut_term_trap "${execution_term_trap}"`, `            restore_ut_term_trap "${execution_term_trap}"
            fixture_self_pid fixture_pid
            printf 'RESTORED shell=%s pending=%s\n' "$fixture_pid" "$term_pending" >&16`)
					text = strings.Replace(text, `            child_pids[index*2]=${test_pids[index]}`, `            child_pids[index*2]=${test_pids[index]}
            fixture_self_pid fixture_pid
            printf 'TEST_PUBLISHED shell=%s test=%s\n' "$fixture_pid" "${test_pids[index]}" >&16`, 1)
					text = strings.Replace(text, "    function cancel_prebuilt_race_commands(){\n", "    function cancel_prebuilt_race_commands(){\n        fixture_self_pid fixture_pid\n        printf 'CANCEL shell=%s test=%s watchdog=%s\\n' \"$fixture_pid\" \"${test_pids[*]-}\" \"${watchdog_pids[*]-}\" >&16\n", 1)
					text = strings.Replace(text, `        if ! terminate_ut_process_groups 20 ${child_pids[@]+"${child_pids[@]}"} >&2; then exit 125; fi`, `        local sweep_status=0
        fixture_self_pid fixture_pid
        printf 'SWEEP_START shell=%s owners=%s\n' "$fixture_pid" "${child_pids[*]-}" >&16
        terminate_ut_process_groups 20 ${child_pids[@]+"${child_pids[@]}"} >&2 || sweep_status=$?
        printf 'SWEEP_RESULT shell=%s status=%s\n' "$fixture_pid" "$sweep_status" >&16
        (( sweep_status == 0 )) || exit 125`, 1)
					text = strings.Replace(text, "        wait 2>/dev/null || true\n", "        fixture_self_pid fixture_pid\n        printf 'DRAINED shell=%s\\n' \"$fixture_pid\" >&16\n        jobs -l >&16\n        wait 2>/dev/null || true\n        printf 'JOINED shell=%s\\n' \"$fixture_pid\" >&16\n", 1)
					hook := ""
					if phase == "watchdog-publication" || phase == "active-publication" {
						hook = "        ut_test_execution_spawned \"$!\"\n"
					}
					published := "watchdog_pids"
					if phase == "active-publication" {
						published = "test_pids"
					}
					return prefix + strings.Replace(text, anchor, hook+anchor+"            fixture_self_pid fixture_pid\n            printf 'PUBLISHED shell=%s watchdog=%s\\n' \"$fixture_pid\" \"${"+published+"[index]}\" >&16\n", 1)
				}
			}
			out, err := scheduleHarnessWithMockTransform(t, script, mock, transform,
				"MODE=execute-cancel", "PHASE="+phase, "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != 143 || !strings.Contains(string(out), "EXECUTE_CANCELLED 143") {
				t.Fatalf("embedded execution cancellation %s: %v\n%s", phase, err, out)
			}
			if !strings.Contains(string(out), "TERM_ACK ") {
				t.Fatalf("missing graceful mock acknowledgment: %s", out)
			}
			if phase == "cleanup" {
				for _, event := range []string{"ROOT_CANCEL ", "ROOT_RELEASE ", "OBSERVER_ACK ", "OBSERVER_RELEASE ", "ROOT_NOTIFIED ", "CANCEL ", "SWEEP_START ", "SWEEP_RESULT ", "DRAINED ", "JOINED ", "MOCK_TERM ", "MOCK_STOPPED "} {
					if !strings.Contains(string(out), event) {
						t.Fatalf("missing cleanup trace %s: %s", event, out)
					}
				}
			}
			if phase == "watchdog-publication" {
				for _, event := range []string{"BASH ", "HOOK ", "PUBLISHED ", "ROOT_NOTIFIED ", "CANCEL ", "SWEEP_START ", "SWEEP_RESULT ", "DRAINED ", "JOINED ", "MOCK_TERM ", "MOCK_STOPPED "} {
					if !strings.Contains(string(out), event) {
						t.Fatalf("missing signal trace %s: %s", event, out)
					}
				}
				var captured, published string
				for _, line := range strings.Split(string(out), "\n") {
					for _, field := range strings.Fields(line) {
						if strings.HasPrefix(field, "watchdog=") {
							if strings.HasPrefix(line, "HOOK ") {
								captured = field
							}
							if strings.HasPrefix(line, "PUBLISHED ") {
								published = field
							}
						}
					}
				}
				if captured == "" || captured != published {
					t.Fatalf("watchdog publication changed identity: %s", out)
				}
			}
		})
	}
}

// Deliver TERM to the helper at PID publication and its normal poll boundary.
// The trap records the request instead of reentering cleanup from an arbitrary
// command. The parent then delivers a second TERM; the owner must still drain
// every admitted process group before acknowledging cancellation.
//
// Draining is the property under test: the admitted test process must be gone.
// It may stop on TERM or be killed when the bounded TERM grace (20 ticks) runs
// out, which happens on a loaded runner; both are a completed drain. The
// graceful TERM path itself is checked by the execution-cancellation test.
func TestEmbeddedPrebuiltPublicationCancellationLatch(t *testing.T) {
	t.Parallel()
	for _, owner := range []string{"test_pids", "watchdog_pids", "poll"} {
		t.Run(owner, func(t *testing.T) {
			script := embeddedSetup + `
scope=$'example/b\ngithub.com/matrixorigin/matrixone/pkg/embed\nexample/c'
cleanup_check() {
 status=$?
 [[ -s "$CASE_DIR/pid-execute-a" ]] || status=90
 if kill -0 "$(<"$CASE_DIR/pid-execute-a")" 2>/dev/null; then status=91; fi
 [[ ! -d "$artifact_dir" ]] || status=92
 [[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID" ]] || status=93
 [[ ! -d "$CASE_DIR/executed-b" && ! -d "$CASE_DIR/executed-c" ]] || status=94
 [[ -f "$CASE_DIR/publication-latched" ]] || status=95
 printf 'PUBLICATION_LATCHED\n'
 printf 'PUBLICATION_CANCELLED %s\n' "$status"
 exit "$status"
}
function cancel_during_publication() {
 local helper_pid
 read -r _ <&8
 fixture_self_pid helper_pid
 kill -TERM "$helper_pid"
 [[ "$term_pending" == 1 ]] || exit 95
 : > "$CASE_DIR/publication-latched"
 kill -TERM $$
}
trap cleanup_check EXIT
start_embedded_prebuild "$scope" 1
artifact_dir=$CLUSTER_PREBUILD_DIR
run_embedded_tests "$scope" 2
`
			transform := func(text string) string {
				if owner == "poll" {
					boundary := strings.Index(text, "function run_prebuilt_race_commands(){")
					if boundary < 0 {
						t.Fatal("missing prebuilt execution owner")
					}
					const anchor = "        progress=0\n"
					if strings.Count(text[boundary:], anchor) != 1 {
						t.Fatal("missing prebuilt polling boundary")
					}
					return text[:boundary] + strings.Replace(text[boundary:], anchor, "        cancel_during_publication\n"+anchor, 1)
				}
				anchor := "            " + owner + "[index]=$!\n"
				if strings.Count(text, anchor) != 1 {
					t.Fatal("missing PID publication: " + owner)
				}
				// The hook starts no background job, preserving the unpublished $!.
				return strings.Replace(text, anchor, "            cancel_during_publication\n"+anchor, 1)
			}
			out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, transform,
				"MODE=execute-cancel", "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.ExitCode() != 143 || !strings.Contains(string(out), "PUBLICATION_LATCHED") ||
				!strings.Contains(string(out), "PUBLICATION_CANCELLED 143") {
				t.Fatalf("publication cancellation %s: %v\n%s", owner, err, out)
			}
		})
	}
}

func TestEmbeddedPrebuiltCancellationRequestPreparation(t *testing.T) {
	t.Parallel()
	out, err := scheduleHarness(t, `source ./run_ut.sh UT
path="$G_WKSP/$G_TS-owner-complete.CURRENT_UT_PID"
: > "$path.cancel"
failed=0
prepare_ut_helper_completion CURRENT_UT_PID failed || exit 90
[[ "$failed" == 0 && -f "$path" && ! -e "$path.cancel" ]] || exit 91
mkdir "$path.cancel"
status=0
prepare_ut_helper_completion CURRENT_UT_PID failed || status=$?
[[ "$status" == 125 && "$failed" == 1 && -d "$path.cancel" ]] || exit 92
printf 'REQUEST_PREPARED\n'
`)
	if err != nil || !strings.Contains(string(out), "REQUEST_PREPARED") {
		t.Fatalf("cancellation request preparation: %v\n%s", err, out)
	}
}

func TestEmbeddedPrebuiltCancellationRequestSurvivesLostTERM(t *testing.T) {
	t.Parallel()
	script := embeddedSetup + `
scope=$'example/b\ngithub.com/matrixorigin/matrixone/pkg/embed\nexample/c'
eval "$(declare -f terminate_ut_process_group | sed '1s/terminate_ut_process_group/original_terminate_ut_process_group/')"
function terminate_ut_process_group() {
 if [[ "$1" == "${CURRENT_UT_PID:-}" && "${2:-TERM}" == TERM && "$UT_TERMINATING" == 1 ]]; then
  : > "$CASE_DIR/helper-term-suppressed"
  return 0
 fi
 original_terminate_ut_process_group "$@"
}
cleanup_check() {
 status=$?
 [[ -f "$CASE_DIR/helper-term-suppressed" && -f "$CASE_DIR/stopped-execute-a" ]] || status=90
 if kill -0 "$(<"$CASE_DIR/pid-execute-a")" 2>/dev/null; then status=91; fi
 [[ ! -d "$artifact_dir" ]] || status=92
 [[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID" ]] || status=93
 [[ ! -d "$CASE_DIR/executed-b" && ! -d "$CASE_DIR/executed-c" ]] || status=94
 completion="$G_WKSP/$G_TS-owner-complete.CURRENT_UT_PID"
 [[ -f "$completion" && "$(<"$completion")" == 143 && ! -e "$completion.cancel" ]] || status=95
 printf 'REQUEST_CANCELLED %s\n' "$status"
 exit "$status"
}
trap cleanup_check EXIT
start_embedded_prebuild "$scope" 1
artifact_dir=$CLUSTER_PREBUILD_DIR
(read -r _ <&8; kill -TERM $$) &
run_embedded_tests "$scope" 2
`
	out, err := scheduleHarnessWithMock(t, script, embeddedGoMock,
		"MODE=execute-cancel", "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.ExitCode() != 143 || !strings.Contains(string(out), "REQUEST_CANCELLED 143") {
		t.Fatalf("lost helper TERM must not lose cancellation: %v\n%s", err, out)
	}
}

func TestEmbeddedPrebuiltExecutionHardTimeout(t *testing.T) {
	t.Parallel()
	script := embeddedSetup + `
scope=$'example/a\nexample/b'
function logger() { printf '%s\n' "$*"; }
start_embedded_prebuild "$scope" 2
artifact_dir=$CLUSTER_PREBUILD_DIR
status=0
run_embedded_tests "$scope" 2 || status=$?
[[ "$status" != 0 ]] || exit 90
for p in a b; do [[ -d "$CASE_DIR/executed-$p" ]] || exit 91; done
! kill -0 -- "-$(<"$CASE_DIR/pgid-execute-timeout-a")" 2>/dev/null || exit 95
[[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID$CLUSTER_PREBUILD_REPORT$CLUSTER_PREBUILD_DIR" ]] || exit 92
[[ ! -d "$artifact_dir" ]] || exit 93
grep -q 'prebuilt embedded package example/a failed' "$UT_STDERR" || exit 94
`
	out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, nil,
		"MODE=execute-timeout", "UT_PREBUILD_EMBEDDED=1", "UT_EMBEDDED_HARD_TIMEOUT_SECONDS=1", "UT_HARD_TIMEOUT=")
	if err != nil {
		t.Fatalf("embedded execution hard timeout: %v\n%s", err, out)
	}
}

func TestEmbeddedPrebuiltTimeoutAddsFailureEvent(t *testing.T) {
	t.Parallel()
	script := embeddedSetup + `
scope=example/a
start_embedded_prebuild "$scope" 1
status=0
run_embedded_tests "$scope" 2 || status=$?
[[ "$status" != 0 ]] || exit 90
grep -q '"Action":"fail"' "$UT_REPORT" || exit 91
grep -q 'UT runner hard timeout' "$UT_REPORT" || exit 92
`
	out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, nil,
		"MODE=execute-timeout-zero", "UT_PREBUILD_EMBEDDED=1", "UT_EMBEDDED_HARD_TIMEOUT_SECONDS=1", "UT_HARD_TIMEOUT=")
	if err != nil {
		t.Fatalf("embedded timeout JSON failure event: %v\n%s", err, out)
	}
}

func TestEmbeddedPrebuiltOuterCancellationKillsResistantGroup(t *testing.T) {
	t.Parallel()
	for _, parallel := range []string{"1", "2"} {
		drains := []string{"complete", "failed", "helper-killed"}
		if parallel == "2" {
			drains = append(drains, "failed-retention-term")
		}
		for _, drain := range drains {
			t.Run("parallel="+parallel+"/drain="+drain, func(t *testing.T) {
				script := embeddedSetup + `
scope=$'example/a\nexample/b'
function logger() { printf '%s\n' "$*" >> "$CASE_DIR/messages"; }
original_stop=$(declare -f terminate_ut_process_groups)
eval "${original_stop/terminate_ut_process_groups/real_terminate_ut_process_groups}"
function terminate_ut_process_groups() {
  if [[ "$DRAIN" == complete ]]; then
   # The child already ignores TERM. Exercise the real TERM and KILL sweep
   # with one grace tick instead of waiting out the production grace period.
   shift
   real_terminate_ut_process_groups 1 "$@"
   return $?
  fi
  real_terminate_ut_process_groups "$@" || return $?
  # Drain the fixture before modeling loss of its ownership acknowledgement.
  # A killed helper cannot prove independently admitted groups were stopped.
  if [[ "$DRAIN" == helper-killed ]]; then fixture_self_pid fixture_pid; kill -KILL "$fixture_pid"; fi
  return 125
}
cleanup_check() {
 status=$?
 if [[ "$DRAIN" != complete ]]; then
  ! kill -0 "$(<"$CASE_DIR/pid-execute-a")" 2>/dev/null || status=90
  [[ "$status" == 125 ]] || status=93
  [[ -d "$artifact_dir" && -f "$PREBUILT_RACE_REPORT.00" ]] || status=94
 else
  pgid=$(<"$CASE_DIR/pgid-execute-resistant-a")
  grep -Fqx "ERR UT cancellation: force stopping process group $pgid" "$CASE_DIR/messages" || status=95
  ! kill -0 -- "-$pgid" 2>/dev/null || status=90
  [[ ! -d "$artifact_dir" ]] || status=91
 fi
 [[ -z "$CLUSTER_PREBUILD_JOB_PID$CURRENT_UT_PID" ]] || status=92
 printf 'RESISTANT_CANCELLED %s\n' "$status"
 exit "$status"
}
trap cleanup_check EXIT
start_embedded_prebuild "$scope" 2
artifact_dir=$CLUSTER_PREBUILD_DIR
(read -r _ <&8; kill -TERM $$) &
run_embedded_tests "$scope" 2
`
				mode := "execute-cancel-resistant"
				if drain != "complete" {
					mode = "execute-cancel"
				}
				var transform func(string) string
				if drain == "failed-retention-term" {
					transform = func(text string) string {
						const marker = "function retain_prebuilt_race_failure(){\n"
						if !strings.Contains(text, marker) {
							t.Fatal("missing pre-drain retention hook")
						}
						return strings.Replace(text, marker, marker+`
        if [[ "${3:-complete}" == live-potentially-partial ]]; then
            local retention_term_trap retention_owner
            retention_term_trap=$(trap -p TERM)
            [[ "$retention_term_trap" == "trap -- '' SIGTERM" ]] || {
                printf 'pre-drain retention has a live TERM handler: %s\n' "$retention_term_trap" >&2
                exit 96
            }
            fixture_self_pid retention_owner
            kill -TERM "$retention_owner"
        fi
`, 1)
					}
				}
				out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, transform,
					"MODE="+mode, "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=",
					"UT_EMBEDDED_PACKAGE_PARALLEL="+parallel, "DRAIN="+drain)
				want := 143
				if drain != "complete" {
					want = 125
				}
				exit, ok := err.(*exec.ExitError)
				if !ok || exit.ExitCode() != want || !strings.Contains(string(out), fmt.Sprintf("RESISTANT_CANCELLED %d", want)) {
					t.Fatalf("embedded resistant outer cancellation: %v\n%s", err, out)
				}
			})
		}
	}
}

func TestEmbeddedPrebuiltKilledHelperKeepsOwnershipEvidence(t *testing.T) {
	t.Parallel()
	for _, signal := range []string{"KILL", "KILL-parallel2", "PIPE", "HUP", "EXIT", "UNSET", "SUCCESS", "FAILURE"} {
		t.Run(signal, func(t *testing.T) {
			parallel := "1"
			if strings.HasSuffix(signal, "-parallel2") {
				parallel = "2"
			}
			script := embeddedSetup + `
function review_cleanup() {
 local pid
 if [[ -f "$CASE_DIR/review-groups" ]]; then
  while read -r pid; do terminate_ut_process_group "$pid" TERM; done < "$CASE_DIR/review-groups"
  while read -r pid; do wait_for_ut_process_group "$pid" 4; done < "$CASE_DIR/review-groups"
 fi
}
trap review_cleanup EXIT
start_embedded_prebuild "$scope" 1
artifact_dir=$CLUSTER_PREBUILD_DIR
artifact_report=$CLUSTER_PREBUILD_REPORT
status=0
run_embedded_tests "$scope" 2 || status=$?
[[ -f "$CASE_DIR/fault-reached" && -f "$CASE_DIR/review-groups" ]] || exit 95
[[ "$(<"$CASE_DIR/fault-reached")" == "$REVIEW_SIGNAL" ]] || exit 96
[[ -f "$PREBUILT_RACE_REPORT.00" && -x "$artifact_report.package.0.test" && -f "$artifact_report.package.0.meta" ]] || exit 97
[[ ! -d "$CASE_DIR/executed-b" && ! -d "$CASE_DIR/executed-c" ]] || exit 98
retained=no; [[ ! -d "$artifact_dir" ]] || retained=yes
live=0
while read -r pid; do if ut_process_group_alive "$pid"; then live=$((live+1)); fi; done < "$CASE_DIR/review-groups"
later=0
start_ut_command serial later true || later=$?
if [[ "$later" == 0 ]]; then finish_ut_command || later=$?; fi
printf 'REVIEW signal=%s status=%s flag=%s retained=%s live_groups=%s later=%s\n' "$REVIEW_SIGNAL" "$status" "$CURRENT_UT_DRAIN_FAILED" "$retained" "$live" "$later"
[[ "$status" == 125 && "$CURRENT_UT_DRAIN_FAILED" == 1 && "$retained" == yes && "$later" == 125 ]] || exit 90
`
			transform := func(text string) string {
				const anchor = "            child_pids[index*2+1]=${watchdog_pids[index]}\n"
				if strings.Count(text, anchor) != 1 {
					t.Fatal("missing watchdog publication")
				}
				return strings.Replace(text, anchor, anchor+`            if (( index == 0 )); then
                read -r -t 5 _ <&8 || exit 95
                ut_process_group_alive "${test_pids[index]}" || exit 96
                ut_process_group_alive "${watchdog_pids[index]}" || exit 97
                printf '%s\n' "${test_pids[index]}" "${watchdog_pids[index]}" > "$CASE_DIR/review-groups"
                printf '%s\n' "$REVIEW_SIGNAL" > "$CASE_DIR/fault-reached"
                fixture_self_pid fixture_pid
                case "$REVIEW_SIGNAL" in
                    EXIT) exit 2 ;;
                    SUCCESS) exit 0 ;;
                    FAILURE) exit 1 ;;
                    UNSET) printf '%s\n' "$REVIEW_UNBOUND_VALUE" ;;
                    *) kill -"$REVIEW_SIGNAL" "$fixture_pid" ;;
                esac
            fi
`, 1)
			}
			out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, transform,
				"MODE=execute-cancel", "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=", "UT_EMBEDDED_PACKAGE_PARALLEL="+parallel, "REVIEW_SIGNAL="+strings.TrimSuffix(signal, "-parallel2"))
			if err != nil {
				t.Fatalf("abrupt helper exit discarded ownership: %v\n%s", err, out)
			}
			t.Logf("%s", out)
		})
	}
}

func TestEmbeddedPrebuiltFailureKeepsReportJSONOnly(t *testing.T) {
	t.Parallel()
	for _, parallel := range []string{"1", "2"} {
		t.Run("parallel="+parallel, func(t *testing.T) {
			script := embeddedSetup + `
function logger() { printf '%s\n' "$*"; }
# Inject one live probe only at the explicitly selected watchdog cleanup.
# Prebuild children, test processes and parent joins keep their real probes.
# A zero grace period reaches force-stop without a wall-clock phase trigger.
eval "$(declare -f ut_process_group_alive | sed '1s/ut_process_group_alive/original_ut_process_group_alive/')"
function ut_process_group_alive() {
 if [[ "$1" == "${forced_watchdog_pid:-}" ]] && (( forced_watchdog_probes == 0 )); then
  forced_watchdog_probes=1
  return 0
 fi
 original_ut_process_group_alive "$@"
}
force_stop_injected=0
function wait_for_fixture_watchdog() {
 if (( force_stop_injected != 0 )); then
  wait_for_ut_process_group "$@"
  return $?
 fi
 force_stop_injected=1
 local forced_watchdog_pid=$1 forced_watchdog_probes=0
 wait_for_ut_process_group "$1" 0
}
start_embedded_prebuild "$scope" 1
status=0
run_embedded_tests "$scope" 2 > "$CASE_DIR/outer-log" || status=$?
[[ "$status" != 0 ]] || exit 90
cat "$UT_REPORT"

grep -q 'prebuilt embedded package example/b failed' "$UT_STDERR" || exit 92
grep -q 'UT cancellation: force stopping process group' "$UT_STDERR" || exit 93
`
			transform := func(text string) string {
				const anchor = `wait_for_ut_process_group "${watchdog_pids[index]}" 20`
				if strings.Count(text, anchor) != 1 {
					t.Fatal("missing unique watchdog cleanup wait")
				}
				// Preserve the call's redirection: removing it must contaminate
				// the real JSON report and fail the independent parser oracle.
				return strings.Replace(text, anchor, `wait_for_fixture_watchdog "${watchdog_pids[index]}" 20`, 1)
			}
			out, err := scheduleHarnessWithMockTransform(t, script, embeddedGoMock, transform,
				"MODE=test-failure", "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=", "UT_EMBEDDED_PACKAGE_PARALLEL="+parallel)
			if err != nil {
				t.Fatalf("embedded failure JSON report: %v\n%s", err, out)
			}
			assertScheduleJSONReport(t, out, map[string]string{"example/a": "pass", "example/b": "fail", "example/c": "pass"})
		})
	}
}

// Parse the actual runner output, rather than accepting a line that merely
// starts with a brace. Every fixture package must retain its terminal event.
func assertScheduleJSONReport(t *testing.T, report []byte, expected map[string]string) {
	t.Helper()
	if err := checkScheduleJSONReport(report, expected); err != nil {
		t.Fatalf("%v: %s", err, report)
	}
}

func checkScheduleJSONReport(report []byte, expected map[string]string) error {
	seen := make(map[string]bool)
	for _, line := range strings.Split(strings.TrimSpace(string(report)), "\n") {
		var event struct {
			Action  string
			Package string
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			return fmt.Errorf("invalid report JSON: %w", err)
		}
		want, ok := expected[event.Package]
		if event.Package == "" || event.Action == "" || !ok || want != event.Action || seen[event.Package] {
			return fmt.Errorf("unexpected terminal event: %s", line)
		}
		seen[event.Package] = true
	}
	if len(seen) != len(expected) {
		return fmt.Errorf("want %d report events, got %d", len(expected), len(seen))
	}
	return nil
}

func TestScheduleJSONReportValidation(t *testing.T) {
	t.Parallel()
	expected := map[string]string{"example/a": "pass", "example/b": "fail"}
	const pass = `{"Package":"example/a","Action":"pass"}`
	const fail = `{"Package":"example/b","Action":"fail"}`
	for _, tc := range []struct {
		name, report string
		valid        bool
	}{
		{"complete", pass + "\n" + fail, true},
		{"reordered-with-metadata", `{"Package":"example/b","Action":"fail","Elapsed":1}` + "\n" + pass, true},
		{"empty-object", "{}\n" + fail, false},
		{"foreign-without-action", `{"Package":"foreign/package"}` + "\n" + fail, false},
		{"missing-package", `{"Action":"pass"}` + "\n" + fail, false},
		{"empty-package", `{"Package":"","Action":"pass"}` + "\n" + fail, false},
		{"null-package", `{"Package":null,"Action":"pass"}` + "\n" + fail, false},
		{"missing-action", `{"Package":"example/a"}` + "\n" + fail, false},
		{"empty-action", `{"Package":"example/a","Action":""}` + "\n" + fail, false},
		{"null-action", `{"Package":"example/a","Action":null}` + "\n" + fail, false},
		{"unknown-package", `{"Package":"foreign/package","Action":"pass"}` + "\n" + fail, false},
		{"duplicate", pass + "\n" + pass, false},
		{"wrong-action", `{"Package":"example/a","Action":"fail"}` + "\n" + fail, false},
		{"malformed", "{\n" + fail, false},
		{"trailing-json", pass + "{}\n" + fail, false},
		{"wrong-package-type", `{"Package":42,"Action":"pass"}` + "\n" + fail, false},
		{"wrong-action-type", `{"Package":"example/a","Action":true}` + "\n" + fail, false},
		{"missing-event", pass, false},
		{"empty-report", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkScheduleJSONReport([]byte(tc.report), expected)
			if tc.valid && err != nil {
				t.Fatalf("valid terminal report rejected: %v", err)
			}
			if !tc.valid && err == nil {
				t.Fatal("invalid terminal report accepted")
			}
		})
	}
}

func TestEmbeddedPrebuildReapsCompilerDescendants(t *testing.T) {
	t.Parallel()
	script := embeddedSetup + `
function review_cleanup() {
 if [[ -f "$CASE_DIR/compiler-pids" ]]; then
  read -r compiler_pid descendant_pid < "$CASE_DIR/compiler-pids"
  terminate_ut_process_group "$compiler_pid" TERM
  wait_for_ut_process_group "$compiler_pid" 4
 fi
}
trap review_cleanup EXIT
start_embedded_prebuild example/a 1
artifact_dir=$CLUSTER_PREBUILD_DIR
status=0
finish_embedded_prebuild || status=$?
read -r compiler_pid descendant_pid < "$CASE_DIR/compiler-pids"
live=no; if ut_process_group_alive "$compiler_pid"; then live=yes; fi
cleanup_embedded_prebuild
retained=no; [[ ! -d "$artifact_dir" ]] || retained=yes
later=0
start_ut_command serial later true || later=$?
if [[ "$later" == 0 ]]; then finish_ut_command || later=$?; fi
printf 'PREBUILD_CHILD status=%s flag=%s retained=%s live=%s later=%s\n' "$status" "$CLUSTER_PREBUILD_DRAIN_FAILED" "$retained" "$live" "$later"
[[ "$status" == 1 && "$CLUSTER_PREBUILD_DRAIN_FAILED" == 0 && "$live" == no && "$retained" == no && "$later" == 0 ]] || exit 90
`
	mock := `#!/bin/bash
if [[ "$1" == version ]]; then exit 0; fi
[[ "$1" == test && " $* " == *' -c '* ]] || exit 91
sleep 30 &
descendant_pid=$!
printf '%s %s\n' "$$" "$descendant_pid" > "$CASE_DIR/compiler-pids"
kill -KILL $$
`
	out, err := scheduleHarnessWithMock(t, script, mock, "UT_PREBUILD_EMBEDDED=1", "UT_HARD_TIMEOUT=")
	if err != nil {
		t.Fatalf("prebuild normal return is not drainage proof: %v\n%s", err, out)
	}
}

// Scope policy and report ownership use the existing command/consume boundary;
// the executor's real pool/deadline/drain behavior is covered separately.
func TestEmbeddedAuditedBatchScopeAndFailure(t *testing.T) {
	t.Parallel()
	const embed = "github.com/matrixorigin/matrixone/pkg/embed"
	const isolated = "github.com/matrixorigin/matrixone/pkg/tests/issues/isolated"
	const dml = "github.com/matrixorigin/matrixone/pkg/tests/dml"
	const sql = "github.com/matrixorigin/matrixone/pkg/tests/sqlintegration"
	const upgrade = "github.com/matrixorigin/matrixone/pkg/tests/upgrade"
	const batches = "batch:" + dml + ":4:1:2:independent\nconsume\nbatch:" + sql + ":4:1:2:cleanup-only\nconsume\n"
	for _, tc := range []struct {
		name, scope, mode, ordinaryStatus, batchStatus, consumeStatus, want string
		parallel, goParallel                                                string
		retainOwner                                                         bool
		status                                                              int
	}{
		{name: "rollback", scope: "example/a\n" + dml + "\n" + sql, mode: "1", want: "ordinary:example/a " + dml + " " + sql + "\n"},
		{name: "embed-rollback", scope: embed + "\nexample/a", mode: "1", want: "ordinary:" + embed + " example/a\n"},
		{name: "only-embed", scope: embed, mode: "4", want: "batch:" + embed + ":4:1:2:independent\nconsume\n"},
		{name: "embed-four-workers", scope: embed, mode: "4", parallel: "4", want: "batch:" + embed + ":8:4:2:independent\nconsume\n"},
		{name: "embed-two-workers", scope: embed, mode: "4", parallel: "2", want: "batch:" + embed + ":4:2:2:independent\nconsume\n"},
		{name: "embed-three-workers", scope: embed, mode: "4", parallel: "3", want: "batch:" + embed + ":4:3:2:independent\nconsume\n"},
		{name: "embed-four-workers-mixed", scope: embed + "\n" + dml + "\n" + sql, mode: "4", parallel: "4", want: "batch:" + embed + ":8:4:2:independent\nconsume\n" + strings.ReplaceAll(batches, ":4:1:", ":4:4:")},
		{name: "embed-four-workers-undrained", scope: embed + "\n" + dml, mode: "4", parallel: "4", batchStatus: "125", want: "batch:" + embed + ":8:4:2:independent\n", status: 125},
		{name: "only-isolated", scope: isolated, mode: "4", want: "batch:" + isolated + ":4:1:2:independent\nconsume\n"},
		{name: "isolated-rollback", scope: isolated + "\nexample/a", mode: "1", want: "ordinary:" + isolated + " example/a\n"},
		{name: "embed-with-existing", scope: embed + "\nexample/a\n" + dml + "\n" + sql, mode: "4", want: "ordinary:example/a\nbatch:" + embed + ":4:1:2:independent\nconsume\n" + batches},
		{name: "both", scope: "example/a\n" + dml + "\nexample/b\n" + sql, mode: "4", want: "ordinary:example/a example/b\n" + batches},
		{name: "only-audited", scope: dml + "\n" + sql, mode: "4", want: batches},
		{name: "only-dml", scope: dml, mode: "4", want: "batch:" + dml + ":4:1:2:independent\nconsume\n"},
		{name: "only-sql", scope: sql, mode: "4", want: "batch:" + sql + ":4:1:2:cleanup-only\nconsume\n"},
		{name: "neither", scope: "example/a", mode: "4", want: "ordinary:example/a\n"},
		{name: "ordinary-pool", scope: "example/a\nexample/b", mode: "4", parallel: "2", goParallel: "2", want: "ordinary:example/a example/b\n"},
		{name: "pooled-upgrade-first", scope: "example/a\n" + upgrade + "\nexample/b", mode: "4", parallel: "4", goParallel: "4", want: "ordinary:" + upgrade + " example/a example/b\n"},
		{name: "serial-upgrade-order", scope: embed + "\n" + upgrade, mode: "1", parallel: "4", want: "ordinary:" + embed + " " + upgrade + "\n"},
		{name: "unknown-stays-serial", scope: "github.com/matrixorigin/matrixone/pkg/newcluster\nexample/a", mode: "4", parallel: "2", want: "ordinary:github.com/matrixorigin/matrixone/pkg/newcluster example/a\n"},
		{name: "high-footprint-rollback-stays-serial", scope: embed + "\nexample/a", mode: "1", parallel: "2", want: "ordinary:" + embed + " example/a\n"},
		{name: "measured-multicn-pool", scope: "github.com/matrixorigin/matrixone/pkg/tests/sqlintegration/multicn\nexample/a", mode: "4", parallel: "2", goParallel: "2", want: "ordinary:github.com/matrixorigin/matrixone/pkg/tests/sqlintegration/multicn example/a\n"},
		{name: "four-workers", scope: dml + "\n" + sql, mode: "4", parallel: "4", want: "batch:" + dml + ":4:4:2:independent\nconsume\nbatch:" + sql + ":4:4:2:cleanup-only\nconsume\n"},
		{name: "four-workers-failed-drain", scope: dml + "\n" + sql, mode: "4", parallel: "4", batchStatus: "125", want: "batch:" + dml + ":4:4:2:independent\n", status: 125},
		{name: "four-workers-ordinary", scope: "example/a\nexample/b", mode: "4", parallel: "4", goParallel: "4", want: "ordinary:example/a example/b\n"},
		{name: "empty", mode: "4"},
		{name: "ordinary-failure-continues", parallel: "2", goParallel: "2", scope: "example/a\n" + dml + "\n" + sql, mode: "4", ordinaryStatus: "7", want: "ordinary:example/a\n" + strings.ReplaceAll(batches, ":4:1:", ":4:2:"), status: 7},
		{name: "batch-failure-continues", scope: dml + "\n" + sql, mode: "4", batchStatus: "7", want: batches, status: 1},
		{name: "ordinary-undrained-stops", parallel: "2", goParallel: "2", scope: "example/a\n" + dml, mode: "4", ordinaryStatus: "125", want: "ordinary:example/a\n", status: 125},
		{name: "batch-undrained-retains", scope: dml + "\n" + sql, mode: "4", batchStatus: "125", want: "batch:" + dml + ":4:1:2:independent\n", status: 125},
		{name: "consume-no-source-retains", scope: dml + "\n" + sql, mode: "4", retainOwner: true, want: "batch:" + dml + ":4:1:2:independent\nconsume\n", status: 1},
		{name: "consume-failure-retains", scope: dml + "\n" + sql, mode: "4", consumeStatus: "1", want: "batch:" + dml + ":4:1:2:independent\nconsume\n", status: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.parallel == "" {
				tc.parallel = "1"
			}
			if tc.goParallel == "" {
				tc.goParallel = "1"
			}
			script := `source ./run_ut.sh UT
function logger() { :; }
: > "$CASE_DIR/calls"
function run_ut_command() {
 [[ "$1" == embedded ]] || return 90
 CURRENT_UT_COMMAND_STAGE=$1
 shift 2
 if [[ "$1" == run_race_test_batches ]]; then "$@"; return $?; fi
 [[ -z "$PREBUILT_RACE_REPORT" && -z "$PREBUILT_RACE_TEST_BINARY" ]] || return 91
 [[ " $* " == *" -p $EXPECTED_GO_PARALLEL "* ]] || return 100
 if (( EXPECTED_GO_PARALLEL > 1 )); then
  [[ " $* " == *" MO_TEST_CLUSTER_ADMISSION_POOL_SIZE=$EXPECTED_GO_PARALLEL "* && " $* " == *' GOMAXPROCS=2 '* ]] || return 101
 else
  [[ " $* " != *' MO_TEST_CLUSTER_ADMISSION_POOL_SIZE=2 '* ]] || return 102
 fi
 local package scope=""
 for package in "$@"; do
  case "$package" in example/*|github.com/matrixorigin/matrixone/pkg/*) scope="${scope:+$scope }$package" ;; esac
 done
 [[ -n "$scope" ]] || return 92
 printf 'ordinary:%s\n' "$scope" >> "$CASE_DIR/calls"
 return "${ORDINARY_STATUS:-0}"
}
function run_race_test_batches() {
 [[ "$CURRENT_UT_COMMAND_STAGE" == embedded ]] || return 93
 [[ ! -e "$2" && ! -e "$PREBUILT_RACE_REPORT" ]] || return 94
 printf 'batch:%s:%s:%s:%s:%s\n' "$1" "$3" "$4" "$5" "$6" >> "$CASE_DIR/calls"
 touch "$2" "$PREBUILT_RACE_REPORT"
 case "$1" in */dml|*/embed) return "${BATCH_STATUS:-0}" ;; esac
}
function consume_race_report() {
 printf 'consume\n' >> "$CASE_DIR/calls"
 [[ "$1 $2" == 'PREBUILT_RACE_REPORT PREBUILT_RACE_TEST_BINARY' ]] || return 95
 [[ -f "$PREBUILT_RACE_REPORT" && -f "$PREBUILT_RACE_TEST_BINARY" ]] || return 96
 [[ -z "$CONSUME_STATUS" ]] || return "$CONSUME_STATUS"
 [[ "$RETAIN_OWNER" != true ]] || return 0
 rm -f "$PREBUILT_RACE_REPORT" "$PREBUILT_RACE_TEST_BINARY"
 PREBUILT_RACE_REPORT="" PREBUILT_RACE_TEST_BINARY=""
}
status=0
run_embedded_tests "$SCOPE" || status=$?
[[ "$status" == "$EXPECTED_STATUS" ]] || { printf 'wrong status %s\n' "$status"; exit 97; }
if [[ "$BATCH_STATUS" == 125 || -n "$CONSUME_STATUS" || "$RETAIN_OWNER" == true ]]; then
 [[ -f "$PREBUILT_RACE_REPORT" && -f "$PREBUILT_RACE_TEST_BINARY" ]] || exit 98
else
 [[ -z "$PREBUILT_RACE_REPORT" && -z "$PREBUILT_RACE_TEST_BINARY" ]] || exit 99
fi
cat "$CASE_DIR/calls"
`
			out, err := scheduleHarnessWithMock(t, script, "#!/bin/bash\nexit 0\n",
				"UT_EMBEDDED_BATCHES="+tc.mode, "SCOPE="+tc.scope,
				"UT_EMBEDDED_PACKAGE_PARALLEL="+tc.parallel, "EXPECTED_GO_PARALLEL="+tc.goParallel,
				"ORDINARY_STATUS="+tc.ordinaryStatus, "BATCH_STATUS="+tc.batchStatus,
				"CONSUME_STATUS="+tc.consumeStatus, fmt.Sprintf("EXPECTED_STATUS=%d", tc.status), fmt.Sprintf("RETAIN_OWNER=%t", tc.retainOwner))
			if err != nil || string(out) != tc.want {
				t.Fatalf("scope policy: %v\nwant %q\ngot %q", err, tc.want, out)
			}
		})
	}
}
