#!/bin/bash

# Copyright 2021 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -o nounset

if (( $# == 0 )); then
    echo "Usage: $0 TestType SkipTest"
    echo "  TestType: UT|SCA"
    echo "  SkipTest: race"
    exit 1
fi

TEST_TYPE=$1
if [[ $# == 2 ]]; then 
    SKIP_TESTS=$2; 
else
    SKIP_TESTS="";
fi

shopt -s expand_aliases
source ./utilities.sh
source "$PWD/ut_tools.bash"
source ./ut_process.bash
go version

cd .. || exit 1
BUILD_WKSP=$PWD


LOG="$G_TS-$TEST_TYPE.log"
UT_RUN_ID=${UT_RUN_ID:-"${G_TS}-${TEST_TYPE}"}
UT_TIMEOUT=${UT_TIMEOUT:-"15"}
UT_HARD_TIMEOUT=${UT_HARD_TIMEOUT:-"120m"}
UT_PARALLEL=${UT_PARALLEL:-"1"}
UT_LIGHT_PARALLEL=${UT_LIGHT_PARALLEL:-"8"}
UT_LINK_PARALLEL=${UT_LINK_PARALLEL:-"3"}
# Link test binaries with gold when the host toolchain has it. Linking ~430
# race test binaries is about a third of the light stage's CPU; gold cuts it by
# about 16% without changing what is compiled or tested. Set 0 to keep the
# toolchain's default linker.
UT_GOLD_LINKER=${UT_GOLD_LINKER:-"1"}
# 1 compiles the plan race test binary at low priority during the light wave.
UT_PLAN_WARM=${UT_PLAN_WARM:-"1"}
# 1 runs the HNSW package inside the light wave when both run in this shard.
# Its tests now wait more than they compute (about 50 core-s over 15-60 s), so
# an exclusive stage left seven of eight cores idle.
UT_HNSW_IN_LIGHT=${UT_HNSW_IN_LIGHT:-"1"}
# The engine wave must not share the runner with cluster or resource-heavy
# tests (its ISCP watermark assertions depend on CPU). Linking the pooled
# embedded binaries uses about 2.5 of 8 cores and no cluster, so run the engine
# wave while they link instead of alone after the pool. Set 0 to keep it after.
UT_ENGINE_DURING_PREBUILD=${UT_ENGINE_DURING_PREBUILD:-"1"}
# On the measured pooled profile, run pkg/tests/issues as eight batches of the
# embedded pool instead of its own wave: the wave started at about four busy
# cores and ended at five, and its build could not share the pool's prebuild.
# Set 0 to keep the separate serial stage.
UT_POOL_ISSUES=${UT_POOL_ISSUES:-"1"}
ENGINE_STAGE_DONE=0
ENGINE_STAGE_STATUS=0
UT_RACE_COMPILE_DWARF=${UT_RACE_COMPILE_DWARF:-"0"}
UT_LINK_DIR=""
LIGHT_TOOL_FLAGS=()
UT_SHARD=${UT_SHARD:-"all"}
# Compile embedded packages while the exclusive issues fixture is active, then
# execute those exact binaries after issues releases the cluster admission
# lock. This removes their compile/link work from the serial critical path
# without admitting a second cluster process. A failed prebuild falls back to
# the complete-scope go test before any prebuilt binary is executed.
UT_PREBUILD_EMBEDDED=${UT_PREBUILD_EMBEDDED:-"1"}
UT_ISSUES_BATCHES=${UT_ISSUES_BATCHES:-"1"}
# Only audited packages may use fresh bounded process generations.
UT_EMBEDDED_BATCHES=${UT_EMBEDDED_BATCHES:-"1"}
# Direct invocation stays serial; Make supplies the validated CI issues pool.
if [[ -z "${UT_ISSUES_BATCH_PARALLEL+x}" ]]; then
    UT_ISSUES_BATCH_PARALLEL="1"
fi
if [[ -z "${UT_EMBEDDED_PACKAGE_PARALLEL+x}" ]]; then
    UT_EMBEDDED_PACKAGE_PARALLEL="1"
fi
# Nine race binaries currently occupy several GiB. Preserve enough workspace
# headroom for Go's build cache, reports, and the running issues fixture.
UT_PREBUILD_MIN_FREE_KB=${UT_PREBUILD_MIN_FREE_KB:-"6291456"}
# Zero derives a package execution boundary from UT_TIMEOUT plus two minutes
# for TestMain cleanup and output drain. Tests may set a short explicit value.
UT_EMBEDDED_HARD_TIMEOUT_SECONDS=${UT_EMBEDDED_HARD_TIMEOUT_SECONDS:-"0"}
UT_OVERLAP_PLAN=${UT_OVERLAP_PLAN:-"1"}
# The pooled embedded wave is bounded by memory, not CPU: four race batch
# processes peaked near 10.6 GiB anonymous memory and left about two of eight
# cores idle. GOGC=50 lowers one embed batch's peak RSS by about a quarter at
# the same wall time and about 1% more CPU, so five slots fit the same memory.
# A caller-supplied GOGC is kept.
UT_EMBEDDED_POOL_PARALLEL=${UT_EMBEDDED_POOL_PARALLEL:-"5"}
UT_EMBEDDED_POOL_GOGC=${UT_EMBEDDED_POOL_GOGC:-"50"}
# The nightly run (.github/workflows/ut-race-nightly.yaml) is the scheduled or
# manually dispatched GitHub Actions run. It runs every test under -race and
# doubles the per-package UT_TIMEOUT; the Makefile also gives it a longer
# UT_HARD_TIMEOUT.
if [[ -z "${UT_NIGHTLY:-}" ]]; then
    case "${GITHUB_EVENT_NAME:-}" in
        schedule|workflow_dispatch) UT_NIGHTLY=1 ;;
        *) UT_NIGHTLY=0 ;;
    esac
fi
if [[ "${UT_NIGHTLY}" == 1 && "${UT_TIMEOUT}" =~ ^[1-9][0-9]*$ ]]; then
    UT_TIMEOUT=$((10#${UT_TIMEOUT} * 2))
fi
# Which tests run under -race. Every test is treated alike: whether its own
# code starts goroutines says nothing about the code it drives. With "rotate"
# (the default outside the nightly run) the tests are split into
# UT_RACE_ROTATION buckets of about equal profiled race cost
# (UT_RACE_COST_PROFILE and UT_LIGHT_COST_PROFILE, see optools/racyroots) and
# only the bucket UT_RACE_ROTATION_SEED picks runs under -race:
#   - packages run by go test (light, HNSW, resource-heavy) rotate as whole
#     packages; the others run in a second go test without -race;
#   - packages run from a prebuilt test binary (engine, plan and the
#     embedded-cluster pool, issues included) rotate per root; the others run
#     from a binary built without -race (about a third of the wall time).
# "all" runs every test under -race. Fallback paths (a failed build without
# -race, a racyroots failure, unpooled layouts) keep everything under -race.
if [[ "${UT_NIGHTLY}" == 1 ]]; then
    UT_RACE_SCOPE=${UT_RACE_SCOPE:-"all"}
else
    UT_RACE_SCOPE=${UT_RACE_SCOPE:-"rotate"}
fi
# The default seed is the pull request number, so neither a rerun nor a new
# push changes which tests a PR runs under -race; outside a PR it is the
# commit under test. 0 runs no rotated test under -race; 1 runs all.
UT_RACE_ROTATION=${UT_RACE_ROTATION:-"16"}
UT_RACE_ROTATION_SEED=${UT_RACE_ROTATION_SEED:-}
# With rotation, the tests a pull request touches run under -race as well,
# whatever their bucket: a root whose test code changed (directly, or through
# a helper, table or type of the same test files) and a go test package whose
# test files changed. The change is the diff of *_test.go from the merge base
# with the PR's base commit (fetched as needed in a shallow checkout); outside
# a PR, set UT_RACE_TOUCHED_BASE to a local ref such as upstream/main, or
# UT_RACE_TOUCHED_DIFF to a ready unified diff. 0 turns it off.
UT_RACE_TOUCHED=${UT_RACE_TOUCHED:-"1"}
UT_RACE_TOUCHED_BASE=${UT_RACE_TOUCHED_BASE:-}
UT_RACE_TOUCHED_DIFF=${UT_RACE_TOUCHED_DIFF:-}
RACE_TOUCHED_DIFF_FILE=""
# Only a verified main PR defaults to incremental. A local run must supply
# UT_INCREMENTAL=1 and UT_RACE_TOUCHED_BASE. 0 restores the full suite.
UT_INCREMENTAL=${UT_INCREMENTAL:-auto}
UT_MERGE_BASE=""
# The cost profile is measured under -race. Divide a job that runs without
# -race by this factor when ordering the pool (pkg/tests/dml: 3.3x wall time).
UT_NORACE_COST_DIVISOR=${UT_NORACE_COST_DIVISOR:-"3"}
# Light/issues overlap is opt-in: the measured treatment regressed wall time
# and did not meet the runner's memory-headroom gate.
UT_OVERLAP_LIGHT=${UT_OVERLAP_LIGHT:-"0"}
UT_OVERLAP_LIGHT_PARALLEL=${UT_OVERLAP_LIGHT_PARALLEL:-"2"}
# A helper may own two independent child process groups. Its trap gives each
# child a bounded TERM grace period, so the parent must retain the helper long
# enough for both children to finish before escalating to KILL.
UT_HELPER_TERM_GRACE_TICKS=${UT_HELPER_TERM_GRACE_TICKS:-"60"}
# Keep an explicit caller cap for engine admission. Resolve the subsequent
# heavy/plan default only after the exclusive engine budget is resolved.
HEAVY_RACE_PARALLEL=${HEAVY_RACE_PARALLEL:-}
# Keep plan race processes bounded because each shard owns a race-instrumented
# test process and its package resources. The default stays serial on the
# constrained CI runner; stronger runners can opt into two independent shards.
PLAN_RACE_PARALLEL=${PLAN_RACE_PARALLEL:-"1"}
# Target one generation per process. Rotation separates the two binaries
# and may need more generations to keep individual test filters executable.
PLAN_RACE_SHARDS=${PLAN_RACE_SHARDS:-"${PLAN_RACE_PARALLEL}"}
# Only the audited independent plan subtests opt into this process-local
# parallelism. Keep the cap at three: plan shards still share the heavy-wave
# budget and the constrained CI runner has a 16 GiB cgroup limit.
PLAN_TEST_PARALLEL=${PLAN_TEST_PARALLEL:-"3"}
if ! [[ "${PLAN_TEST_PARALLEL}" =~ ^[1-9][0-9]*$ ]] ||
    (( PLAN_TEST_PARALLEL > 3 )); then
    logger "ERR" "PLAN_TEST_PARALLEL must be 1, 2, or 3, got '${PLAN_TEST_PARALLEL}'"
    exit 2
fi
# Six exclusive engine shards reduced the measured phase from 100s to 44s,
# with 5.2 GiB peak under the eight-CPU/16-GiB runner envelope. Admission still
# respects UT_PARALLEL and an explicit caller heavy cap. Other stages wait.
ENGINE_RACE_SHARDS=6
SCA_REPORT="$G_WKSP/$G_TS-SCA-Report.out"
UT_REPORT="$G_WKSP/$G_TS-UT-Report.out"
UT_DIAGNOSTIC_DIR="${BUILD_WKSP}/ut-report"
UT_STDERR="${UT_DIAGNOSTIC_DIR}/ut-stderr.log"
UT_CHECKPOINT="${UT_DIAGNOSTIC_DIR}/ut-checkpoint.log"
UT_FILTER="$G_WKSP/$G_TS-UT-Filter.out"
UT_COUNT="$G_WKSP/$G_TS-UT-Count.out"
CODE_COVERAGE="$G_WKSP/$G_TS-UT-Coverage.html"
RAW_COVERAGE="coverage.out"
IS_BUILD_FAIL=""
UT_TEST_STATUS=0
UT_SHARD_ROUTING_ERROR=0
PLAN_RACE_TEST_BINARY=""
PLAN_RACE_JOB_PID=""
PLAN_WARM_PID=""
PLAN_RACE_REPORT=""
CLUSTER_PREBUILD_JOB_PID=""
CLUSTER_PREBUILD_REPORT=""
CLUSTER_PREBUILD_DIR=""
ENGINE_RACE_TEST_BINARY=""
ENGINE_RACE_JOB_PID=""
ENGINE_RACE_REPORT=""
ENGINE_RACE_REPORT_READY=""
PREBUILT_RACE_REPORT=""
PREBUILT_RACE_TEST_BINARY=""
LIGHT_RACE_JOB_PID=""
LIGHT_RACE_REPORT=""
CURRENT_UT_PID=""
CURRENT_UT_BATCHED_OWNER=0
CURRENT_UT_COMMAND_STAGE=""
CURRENT_UT_COMMAND_LABEL=""
CURRENT_UT_STAGE="initializing"
CURRENT_UT_LABEL="startup"
UT_TERMINATING=0
# Reaping a helper is not proof that its independently owned descendants drained.
# These facts are monotonic for this runner invocation, separate from live PIDs.
CURRENT_UT_DRAIN_FAILED=0
LIGHT_RACE_DRAIN_FAILED=0
ENGINE_RACE_DRAIN_FAILED=0
PLAN_RACE_DRAIN_FAILED=0
CLUSTER_PREBUILD_DRAIN_FAILED=0
UT_HEARTBEAT_INTERVAL=${UT_HEARTBEAT_INTERVAL:-"60"}
UT_HEARTBEAT_PID=""
UT_HEARTBEAT_STATE="${G_WKSP}/${G_TS}-active-ut-state.json"
TAGS="matrixone_test"
GO_MODULE_MODE="-mod=readonly"
# Metadata-only queries need the active files and paths. The shared test
# graph below owns dependency traversal and the compiler checks imports.
GO_LIST_FLAGS=("${GO_MODULE_MODE}" -buildvcs=false -find)
# Static analysis owns vet in the separate SCA job. Running it again for every
# UT package duplicates work and increases race-test compile CPU/memory.
GO_TEST_VET_FLAGS="-vet=off"
GO_RACE_TEST_FLAGS=("${GO_TEST_VET_FLAGS}" -race)
# The same flags without -race, for embedded roots that need no race detector.
GO_NORACE_TEST_FLAGS=("${GO_TEST_VET_FLAGS}")
# Ordinary `go test` omits DWARF, but `go test -c` retains it by default.
# Our temporary race binaries are executed, not debugged: give the compile-only
# paths the same policy without stripping the Go symbol table or race support.
GO_TEST_BINARY_FLAGS="-ldflags=-w"
# CI runs the checked-out MatrixOne module, never a caller's Go workspace.
export GOWORK=off
# A race binary sleeps one second at exit by default so late goroutines can
# still report. Hundreds of race processes pay it serially per slot; the
# testing package already fails any test whose run produced a report. A
# caller-supplied GORACE is kept unchanged.
if [[ -z "${GORACE+x}" ]]; then export GORACE=atexit_sleep_ms=0; fi

THIRDPARTIES_INSTALL_DIR=${BUILD_WKSP}/thirdparties/install
CGO_CFLAGS="-I${THIRDPARTIES_INSTALL_DIR}/include"
CGO_LDFLAGS="-Wl,-rpath,${THIRDPARTIES_INSTALL_DIR}/lib -L${THIRDPARTIES_INSTALL_DIR}/lib -lusearch_c -lm"
# Keep the runner's shared libraries available to tools such as setup-python's
# interpreter. cgo/xcall puts the XCall SDK on the loader path of test processes.
LD_LIBRARY_PATH="${THIRDPARTIES_INSTALL_DIR}/lib:${BUILD_WKSP}/cgo/xcall${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"

PYTHON_UDF_DEPS_DIR=""

function cleanup_python_udf_dependencies(){
    if [[ -n "${PYTHON_UDF_DEPS_DIR}" ]]; then
        rm -rf -- "${PYTHON_UDF_DEPS_DIR}"
        PYTHON_UDF_DEPS_DIR=""
    fi
}

# UT starts the real Python UDF worker from the host's python3 executable.
# Keep the fallback dependency installation outside the worktree and clean it
# up even when the run exits through one of the script's signal handlers.
trap cleanup_python_udf_dependencies EXIT

function prepare_python_udf_dependencies(){
    local python3_bin
    python3_bin=$(command -v python3 || true)
    if [[ -z "${python3_bin}" ]]; then
        logger "ERR" "python3 is required for Python UDF UTs"
        return 1
    fi

    if "${python3_bin}" -c 'import pyarrow' >/dev/null 2>&1; then
        logger "INF" "Python UDF UT dependencies are already available"
        return 0
    fi

    if ! "${python3_bin}" -m pip --version >/dev/null 2>&1; then
        logger "ERR" "python3 cannot import pyarrow and its pip module is unavailable"
        return 1
    fi

    PYTHON_UDF_DEPS_DIR=$(mktemp -d "${TMPDIR:-/tmp}/matrixone-ut-python.XXXXXX") || {
        logger "ERR" "failed to create the temporary Python UDF dependency directory"
        return 1
    }
    if ! "${python3_bin}" -m pip install \
        --isolated --disable-pip-version-check --no-input --no-cache-dir \
        --only-binary=:all: --target "${PYTHON_UDF_DEPS_DIR}" \
        -r "${BUILD_WKSP}/pkg/udf/python/worker/requirements.txt"; then
        logger "ERR" "failed to install Python UDF UT dependencies"
        return 1
    fi

    export PYTHONPATH="${PYTHON_UDF_DEPS_DIR}${PYTHONPATH:+:${PYTHONPATH}}"
    if ! "${python3_bin}" -c 'import pyarrow' >/dev/null 2>&1; then
        logger "ERR" "Python UDF dependency bootstrap completed but pyarrow is still unavailable"
        return 1
    fi
    logger "INF" "Python UDF UT dependencies installed in ${PYTHON_UDF_DEPS_DIR}"
}

if [[ -n "${MO_CL_CUDA:-}" ]] ; then
    if [[ ${MO_CL_CUDA} == "1" ]] ; then
         . "${BUILD_WKSP}/cgo/mo-gpu-env" || exit 1
         CGO_CFLAGS="${CGO_CFLAGS} ${MO_GPU_CFLAGS}"
         # pkg/cuvs links cgo/cuvs/libmocuvs.so; test binaries find it here.
         CGO_LDFLAGS="${CGO_LDFLAGS} ${MO_GPU_LDFLAGS} -Wl,-rpath,${BUILD_WKSP}/cgo/cuvs"
         LD_LIBRARY_PATH="${BUILD_WKSP}/cgo/cuvs:${MO_GPU_RUNTIME_PATH}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
	 TAGS="${TAGS},gpu"
    fi
fi

# Keep a prior run's live diagnostic links out of this run's bounded upload
# without deleting them. rename(2) is required: a cross-device copy could be
# slow and would not preserve the meaning of a link to a still-live writer.
function archive_previous_live_prebuilt_diagnostics(){
    local directory name archive archive_root="${BUILD_WKSP}/scratch"
    for directory in "${UT_DIAGNOSTIC_DIR}"/live-prebuilt-[0-9]*; do
        name=${directory##*/}
        [[ "${name}" =~ ^live-prebuilt-[0-9]{14}$ ]] || continue
        [[ -e "${directory}" || -L "${directory}" ]] || continue
        if [[ -L "${directory}" || ! -d "${directory}" ]]; then
            echo "invalid previous live diagnostic directory: ${directory}" >&2
            return 1
        fi
        mkdir -p "${archive_root}" || return 1
        archive=$(mktemp -d "${archive_root}/archived-live-prebuilt.XXXXXX") || return 1
        if ! python3 - "${directory}" "${archive}/${name}" "${UT_DIAGNOSTIC_DIR}" <<'PY'
import os
import re
import sys
destination = os.path.realpath(os.path.dirname(sys.argv[2]))
diagnostics = os.path.realpath(sys.argv[3])
if os.path.commonpath((destination, diagnostics)) == diagnostics:
    raise RuntimeError("archive destination is inside the diagnostic directory")
for entry in os.scandir(sys.argv[1]):
    name_ok = entry.name == "origin.txt" or re.fullmatch(r"live\.(?:base|[0-9]+)\.jsonl", entry.name)
    if not name_ok or not entry.is_file(follow_symlinks=False):
        raise RuntimeError("unexpected live diagnostic entry: " + entry.name)
os.rename(sys.argv[1], sys.argv[2])
PY
        then
            rmdir "${archive}" 2>/dev/null || echo "preserving archive directory: ${archive}" >&2
            echo "failed to archive previous live diagnostics: ${directory}" >&2
            return 1
        fi
        echo "archived previous live diagnostics: ${directory} -> ${archive}/${name}" >&2
    done
}

if [[ "${TEST_TYPE}" == UT ]] && ! archive_previous_live_prebuilt_diagnostics; then
    echo "refusing to mix diagnostics from different UT runs" >&2
    exit 1
fi

if [[ -f $SCA_REPORT ]]; then rm $SCA_REPORT; fi
if [[ -f $UT_REPORT ]]; then rm $UT_REPORT; fi
if [[ -f $UT_STDERR ]]; then rm $UT_STDERR; fi
if [[ -f $UT_CHECKPOINT ]]; then rm $UT_CHECKPOINT; fi
if [[ -f $UT_FILTER ]]; then rm $UT_FILTER; fi
if [[ -f $UT_COUNT ]]; then rm $UT_COUNT; fi
rm -f "${UT_DIAGNOSTIC_DIR}/ut-packages.txt"
if [[ -f "${UT_DIAGNOSTIC_DIR}/top.txt" ]]; then rm "${UT_DIAGNOSTIC_DIR}/top.txt"; fi
if [[ -f "${UT_DIAGNOSTIC_DIR}/ut-report.json" ]]; then rm "${UT_DIAGNOSTIC_DIR}/ut-report.json"; fi
if [[ -f "${UT_DIAGNOSTIC_DIR}/ut-checkpoint.log" ]]; then rm "${UT_DIAGNOSTIC_DIR}/ut-checkpoint.log"; fi
if [[ -f "${UT_DIAGNOSTIC_DIR}/ut-stderr.log" ]]; then rm "${UT_DIAGNOSTIC_DIR}/ut-stderr.log"; fi
if ! mkdir -p "${BUILD_WKSP}/ut-report/failed/outputs"; then
    echo "failed to create UT diagnostic directory: ${BUILD_WKSP}/ut-report/failed/outputs" >&2
    exit 1
fi
: > "${UT_REPORT}"
: > "${UT_STDERR}"
: > "${UT_CHECKPOINT}"

function checkpoint_ut_event(){
    local event=$1
    local stage=${2:-${CURRENT_UT_STAGE}}
    local label=${3:-${CURRENT_UT_LABEL}}
    local status=${4:-}
    local detail=${5:-}
    local timestamp

    # Checkpoints are intentionally append-only.  A partially written final
    # line is still more useful after a hard runner kill than a last-state file
    # that was never flushed.
    TZ=UTC0 format_ut_time timestamp '%Y-%m-%dT%H:%M:%SZ'
    stage=${stage//$'\t'/ }
    label=${label//$'\t'/ }
    status=${status//$'\t'/ }
    detail=${detail//$'\t'/ }
    stage=${stage//$'\n'/ }
    label=${label//$'\n'/ }
    status=${status//$'\n'/ }
    detail=${detail//$'\n'/ }
    printf 'run_id=%s time=%s pid=%s event=%s stage=%s label=%s status=%s detail=%s\n' \
        "${UT_RUN_ID}" "${timestamp}" "$$" "${event}" "${stage}" "${label}" "${status}" "${detail}" \
        >> "${UT_CHECKPOINT}"
}

function mark_ut_stage(){
    local stage=$1
    local label=$2
    local event=${3:-start}
    local status=${4:-}
    local detail=${5:-}
    CURRENT_UT_STAGE=${stage}
    CURRENT_UT_LABEL=${label}
    checkpoint_ut_event "${event}" "${stage}" "${label}" "${status}" "${detail}"
}

function ut_drain_failed(){
    (( CURRENT_UT_DRAIN_FAILED || LIGHT_RACE_DRAIN_FAILED ||
        ENGINE_RACE_DRAIN_FAILED || PLAN_RACE_DRAIN_FAILED || CLUSTER_PREBUILD_DRAIN_FAILED ))
}

# Prebuilt execution has separately admitted test/watchdog groups. Their
# helper's exit alone cannot acknowledge that those groups have drained.
function current_ut_command_is_prebuilt_helper(){
    [[ ( "${CURRENT_UT_COMMAND_STAGE}" == embedded &&
        "${CURRENT_UT_COMMAND_LABEL}" == "prebuilt embedded-cluster race-test packages" ) ||
        -n "${PREBUILT_RACE_REPORT}" ]]
}

# Completion belongs to the existing helper owner, independently of report shards.
function prepare_ut_helper_completion(){
    local path="${G_WKSP}/${G_TS}-owner-complete.$1"
    remove_ut_report_file "${path}.cancel"
    if [[ -e "${path}.cancel" ]]; then
        printf -v "$2" '%s' 1
        return 125
    fi
    if ! : > "${path}"; then
        printf -v "$2" '%s' 1
        return 125
    fi
}

function publish_ut_helper_completion(){
    [[ -n "${UT_HELPER_COMPLETION:-}" ]] || return 0
    (( $1 != 125 )) || return 125
    printf '%s\n' "$1" > "${UT_HELPER_COMPLETION}" || return 125
}

function invoke_ut_helper(){
    local UT_HELPER_COMPLETION="${G_WKSP}/${G_TS}-owner-complete.$1"
    local owner_name=$1 helper_name=${2:-}
    local batched_owner=0 BATCHED_RACE_INVOKE_TERM_REQUESTED=0 BATCHED_RACE_OWNER_PID="" BATCHED_RACE_OWNER_VERIFIED=0
    local owner_group="" owner_candidate=""
    local helper_status=0
    shift
    if [[ "${owner_name}" == CURRENT_UT_PID && "${helper_name}" == run_race_test_batches ]]; then
        batched_owner=1
        # The preparation wrapper temporarily replaces this trap. Keep a
        # separate latch alive through the return-to-completion handoff.
        trap 'BATCHED_RACE_INVOKE_TERM_REQUESTED=1' TERM
        if [[ "${BATCHED_RACE_LAUNCHED_FROM_START:-0}" == 1 && -f "${UT_HELPER_COMPLETION}" ]]; then
            if [[ -n "${BASHPID:-}" ]]; then
                owner_candidate=${BASHPID}
            else
                owner_candidate=$(exec /bin/sh -c 'printf "%s" "$PPID"') || owner_candidate=""
            fi
            if [[ "${owner_candidate}" =~ ^[1-9][0-9]*$ ]]; then
                owner_group=$(ps -o pgid= -p "${owner_candidate}") || owner_group=""
                owner_group=${owner_group//[[:space:]]/}
                if [[ "${owner_group}" == "${owner_candidate}" ]]; then
                    BATCHED_RACE_OWNER_PID=${owner_candidate}
                    BATCHED_RACE_OWNER_VERIFIED=1
                fi
            fi
        fi
    fi
    "$@" || helper_status=$?
    if (( batched_owner )); then
        if (( helper_status != 0 && helper_status != 125 )); then
            logger "ERR" "batched UT owner selected status ${helper_status}" >&2
        fi
        # The helper has returned from its descendant ownership boundary. A
        # TERM from now through completion publication must prevent a success
        # acknowledgement; a prior TERM remains in the latch below.
        trap 'exit 125' TERM
        if (( BATCHED_RACE_INVOKE_TERM_REQUESTED != 0 )) ||
            [[ -e "${UT_HELPER_COMPLETION}.cancel" ]]; then
            logger "ERR" "batched UT owner canceled after status ${helper_status}; retaining diagnostics" >&2
            return 125
        fi
    fi
    publish_ut_helper_completion "${helper_status}" || return 125
    return "${helper_status}"
}

function handle_ut_join_term(){
    trap '' TERM
    if (( $1 == 125 || $2 == 125 )); then
        printf -v "$3" '%s' 1
    fi
    handle_ut_termination
}

# Publish the result before releasing PID ownership. TERM during an active wait
# delegates immediately to bounded cancellation; it must not wait for that child
# to finish naturally. The trap also carries a just-returned wait status that
# Bash has not assigned yet, or an already captured status before PID release.
function join_ut_owner(){
    local pid_name=$1 failed_flag_name=$2 join_status=0 saved_join_term_trap requires_drain_ack=0
    if [[ -n "${!pid_name}" ]]; then
        case "${pid_name}" in
            CURRENT_UT_PID)
                if current_ut_command_is_prebuilt_helper; then requires_drain_ack=1; fi
                ;;
            ENGINE_RACE_JOB_PID|PLAN_RACE_JOB_PID|CLUSTER_PREBUILD_JOB_PID)
                requires_drain_ack=1
                ;;
        esac
        if (( UT_TERMINATING == 0 )); then
            saved_join_term_trap=$(trap -p TERM)
            trap 'handle_ut_join_term "$?" "$join_status" "$failed_flag_name"' TERM
        fi
        wait "${!pid_name}" || join_status=$?
        # A killed raw Go driver can leave test/link children in its group,
        # just as a helper shell can. Reaping either leader is not drainage.
        wait_for_ut_process_group "${!pid_name}" 20 || join_status=125
        if (( requires_drain_ack )); then
            local completion_path="${G_WKSP}/${G_TS}-owner-complete.${pid_name}"
            if [[ ! -f "${completion_path}" ]] ||
                [[ "$(<"${completion_path}")" != "${join_status}" ]]; then
                join_status=125
            fi
            # The request can race the helper's final marker check and its
            # acknowledgement. A zero completion does not cancel the request.
            if [[ "${pid_name}" == CURRENT_UT_PID && "${CURRENT_UT_BATCHED_OWNER}" == 1 &&
                  -e "${completion_path}.cancel" ]] && (( join_status == 0 )); then
                join_status=125
            fi
            # The helper has joined and acknowledged descendant drainage.
            # Only now can its parent's cancellation request be retired.
            if (( join_status != 125 )); then
                remove_ut_report_file "${completion_path}.cancel"
                [[ ! -e "${completion_path}.cancel" ]] || join_status=125
            fi
        fi
        if (( join_status == 125 )); then printf -v "${failed_flag_name}" '%s' 1; fi
        printf -v "${pid_name}" '%s' ''
        if (( UT_TERMINATING == 0 )); then restore_ut_term_trap "${saved_join_term_trap}"; fi
    fi
    if (( ${!failed_flag_name} != 0 )); then return 125; fi
    return "${join_status}"
}

# The foreground PID remains owned until join, even while joining a helper.
# Only this command writes UT_REPORT; reports merge after it has been reaped.
function start_ut_command(){
    ut_drain_failed && return 125
    if (( $# < 3 )) || [[ -n "${CURRENT_UT_PID}" ]]; then
        logger "ERR" "start_ut_command requires stage, label, command and no active writer"
        return 2
    fi
    local stage=$1
    local label=$2
    shift 2
    local saved_term_trap
    local term_pending=0
    local BATCHED_RACE_LAUNCHED_FROM_START=0
    CURRENT_UT_BATCHED_OWNER=0
    if [[ "${1:-}" == run_race_test_batches ]]; then
        CURRENT_UT_BATCHED_OWNER=1
        BATCHED_RACE_LAUNCHED_FROM_START=1
    fi
    CURRENT_UT_COMMAND_STAGE=${stage}
    CURRENT_UT_COMMAND_LABEL=${label}
    mark_ut_stage "${stage}" "${label}" start "" "${*}"
    if current_ut_command_is_prebuilt_helper; then
        prepare_ut_helper_completion CURRENT_UT_PID CURRENT_UT_DRAIN_FAILED || return 125
    fi
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    set -m
    if current_ut_command_is_prebuilt_helper; then
        invoke_ut_helper CURRENT_UT_PID "$@" >> "${UT_REPORT}" 2>> "${UT_STDERR}" &
    else
        "$@" >> "${UT_REPORT}" 2>> "${UT_STDERR}" &
    fi
    CURRENT_UT_PID=$!
    set +m
    restore_ut_term_trap "${saved_term_trap}"
    checkpoint_ut_event "pid-start" "${stage}" "${label}" "" "child_pid=${CURRENT_UT_PID}"
    if (( term_pending != 0 )); then
        handle_ut_termination
    fi
}

function finish_ut_command(){
    local status=0
    join_ut_owner CURRENT_UT_PID CURRENT_UT_DRAIN_FAILED || status=$?
    mark_ut_stage "${CURRENT_UT_COMMAND_STAGE}" "${CURRENT_UT_COMMAND_LABEL}" finish "${status}"
    return "${status}"
}

function run_ut_command(){
    start_ut_command "$@" || return $?
    finish_ut_command
}

function goflags_has_gcflags(){
    local remaining=$1 LC_ALL=C
    # Go's quoted.Split scans bytes, recognizes quotes only at the start of
    # a field, and does not interpret escapes. Inspect complete arguments.
    local field_pattern=$'^[ \t\r\n]*(\'([^\']*)\'|"([^"]*)"|([^\'" \t\r\n][^ \t\r\n]*))'
    while [[ "${remaining}" =~ ${field_pattern} ]]; do
        case "${BASH_REMATCH[2]:-}${BASH_REMATCH[3]:-}${BASH_REMATCH[4]:-}" in
            -gcflags|-gcflags=*|--gcflags|--gcflags=*) return 0 ;;
        esac
        remaining=${remaining:${#BASH_REMATCH[0]}}
    done
    return 1
}

function configure_race_test_flags(){
    local go_flags
    GO_RACE_TEST_FLAGS=("${GO_TEST_VET_FLAGS}" -race)
    GO_NORACE_TEST_FLAGS=("${GO_TEST_VET_FLAGS}")
    case "${UT_RACE_COMPILE_DWARF}" in
        0)
            go_flags=$(go env GOFLAGS) || return 1
            # An explicit compiler option also preserves per-package overrides.
            if ! goflags_has_gcflags "${go_flags}"; then
                GO_RACE_TEST_FLAGS+=(-gcflags=all=-dwarf=false)
                GO_NORACE_TEST_FLAGS+=(-gcflags=all=-dwarf=false)
            fi
            ;;
        1) ;;
        *)
            logger "ERR" "UT_RACE_COMPILE_DWARF must be 0 or 1, got '${UT_RACE_COMPILE_DWARF}'"
            return 1
            ;;
    esac
}

function prepare_light_link_gate(){
    LIGHT_TOOL_FLAGS=()
    if ! [[ "${UT_LINK_PARALLEL}" =~ ^(0|[1-9][0-9]?)$ ]] ||
        (( UT_LINK_PARALLEL > 64 )); then
        logger "ERR" "UT_LINK_PARALLEL must be an integer from 0 through 64"
        return 1
    fi
    (( UT_LINK_PARALLEL == 0 )) && return 0
    # At most one test binary per package can link in each go test call.
    # The two race modes run sequentially. Avoid wrapping every tool when
    # even all selected packages together fit within the link budget.
    if (( $# > 0 && $# <= UT_LINK_PARALLEL )); then return 0; fi
    local go_flags
    go_flags=$(go env GOFLAGS) || return 1
    if [[ "$(uname -s)" != Linux ]] || ! command -v flock >/dev/null ||
        [[ "${go_flags}" == *-toolexec* ]]; then
        # Do not silently replace a caller's tool wrapper or admit six heavy
        # links on platforms without kernel-backed slot admission.
        (( light_stage_parallel <= 3 )) || light_stage_parallel=3
        (( light_parallel <= 3 )) || light_parallel=3
        logger "INF" "Link gate unavailable or external toolexec configured; cap light tasks at three"
        return 0
    fi
    local saved_term_trap term_pending=0 create_status=0
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    UT_LINK_DIR=$(mktemp -d "${G_WKSP}/ut-link-slots.XXXXXX") || create_status=$?
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 )); then
        cleanup_light_link_gate
        handle_ut_termination
    fi
    (( create_status == 0 )) || return "${create_status}"
    export UT_LINK_DIR UT_LINK_PARALLEL
    export UT_LINK_LOG="${UT_DIAGNOSTIC_DIR}/ut-link-admission.log"
    : > "${UT_LINK_LOG}"
    local slot
    for (( slot=0; slot<UT_LINK_PARALLEL; slot++ )); do
        if ! : > "${UT_LINK_DIR}/slot-${slot}"; then
            cleanup_light_link_gate
            return 1
        fi
    done
    # Go parses a quoted command string for -toolexec, not a shell command.
    LIGHT_TOOL_FLAGS=(-toolexec "bash '${BUILD_WKSP}/optools/ut_link_gate.sh'")
    checkpoint_ut_event "configured" "light-link" "Go link admission" "" \
        "task_parallel=${light_stage_parallel} link_parallel=${UT_LINK_PARALLEL}"
}

function cleanup_light_link_gate(){
    (( LIGHT_RACE_DRAIN_FAILED == 0 && CURRENT_UT_DRAIN_FAILED == 0 )) || return 125
    # Only after the light process group is drained: never unlink a live lease.
    if [[ -n "${UT_LINK_DIR}" ]]; then
        local slot
        for (( slot=0; slot<UT_LINK_PARALLEL; slot++ )); do
            rm -f "${UT_LINK_DIR}/slot-${slot}"
        done
        rmdir "${UT_LINK_DIR}" || true
        UT_LINK_DIR=""
    fi
    LIGHT_TOOL_FLAGS=()
}

function start_light_race(){
    ut_drain_failed && return 125
    if (( $# != 2 )); then
        logger "ERR" "start_light_race requires package scope and parallelism"
        return 2
    fi
    if [[ -n "${LIGHT_RACE_JOB_PID}" ]]; then
        logger "ERR" "start_light_race cannot start while another light helper is active"
        return 2
    fi

    local package_scope=$1
    local package_parallel=$2
    local saved_term_trap
    local term_pending=0
    LIGHT_RACE_REPORT="${G_WKSP}/${G_TS}-light-race-report.out"
    : > "${LIGHT_RACE_REPORT}"
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    checkpoint_ut_event "start" "light" "light race-test packages" "" \
        "parallel=${package_parallel} background=true"
    set -m
    go_test_race_rotated "${package_scope}" ${LIGHT_TOOL_FLAGS[@]+"${LIGHT_TOOL_FLAGS[@]}"} -short -v -json \
        -tags "${TAGS}" -p "${package_parallel}" -timeout "${UT_TIMEOUT}m" \
        > "${LIGHT_RACE_REPORT}" 2>> "${UT_STDERR}" &
    LIGHT_RACE_JOB_PID=$!
    set +m
    restore_ut_term_trap "${saved_term_trap}"
    checkpoint_ut_event "pid-start" "light" "light race-test packages" "" \
        "child_pid=${LIGHT_RACE_JOB_PID} parallel=${package_parallel}"
    if (( term_pending != 0 )); then
        handle_ut_termination
    fi
}

function consume_light_race_report(){
    (( LIGHT_RACE_DRAIN_FAILED == 0 && CURRENT_UT_DRAIN_FAILED == 0 )) || return 125
    if [[ -z "${LIGHT_RACE_REPORT}" ]]; then
        return 0
    fi

    # The helper is the sole writer until its PID is reaped.  Hold this same
    # boundary while publishing its private JSON so a TERM cannot append a
    # prefix and then cause a second append from the cancellation path.
    local saved_term_trap
    local term_pending=0
    local append_status=0
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    append_ut_report "${LIGHT_RACE_REPORT}" "${UT_REPORT}"
    append_status=$?
    if (( append_status != 0 )); then
        logger "ERR" "failed to consume light race report; preserving ${LIGHT_RACE_REPORT}"
        restore_ut_term_trap "${saved_term_trap}"
        if (( term_pending != 0 && UT_TERMINATING == 0 )); then
            handle_ut_termination
        fi
        return "${append_status}"
    fi
    rm -f "${LIGHT_RACE_REPORT}" "${LIGHT_RACE_REPORT}".*
    LIGHT_RACE_REPORT=""
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 && UT_TERMINATING == 0 )); then
        handle_ut_termination
    fi
}

function finish_light_race(){
    local status=0
    local report_status=0
    if [[ -z "${LIGHT_RACE_JOB_PID}" ]]; then
        (( LIGHT_RACE_DRAIN_FAILED == 0 )) || return 125
        return 0
    fi
    join_ut_owner LIGHT_RACE_JOB_PID LIGHT_RACE_DRAIN_FAILED || status=$?
    if (( status == 125 )); then return 125; fi
    checkpoint_ut_event "finish" "light" "light race-test packages" "${status}"
    consume_light_race_report
    report_status=$?
    cleanup_light_link_gate
    if (( report_status != 0 && status == 0 )); then
        status=${report_status}
    fi
    return "${status}"
}

# The plan wave builds its race test binary at this path. The warm build
# writes the same file with the same flags, so the wave's own go test -c finds
# it current (Go compares build IDs) and neither compiles nor links again.
function plan_race_test_binary_path(){
    printf '%s\n' "${G_WKSP}/${G_TS}-plan-race.test"
}

# The plan binary built without -race, for the roots outside this run's
# rotation bucket.
function plan_norace_test_binary_path(){
    printf '%s\n' "${G_WKSP}/${G_TS}-plan-race.norace.test"
}

# The plan test variant takes about 100 s to compile and link at the start of
# the heavy/plan wave. Build it during the light wave instead, at nice 19 so it
# only takes cycles the light wave leaves idle. It is a pure cache warmer: on
# any failure the plan wave builds exactly as before.
function start_plan_warm(){
    local plan_package=$1 saved_term_trap term_pending=0
    [[ "${UT_PLAN_WARM}" == 1 && -n "${plan_package}" && -z "${PLAN_WARM_PID}" ]] || return 0
    logger "INF" "Build the plan race test binary at low priority during the light wave"
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    set -m
    {
        nice -n 19 env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
            CGO_CFLAGS="${CGO_CFLAGS}" \
            CGO_LDFLAGS="${CGO_LDFLAGS}" \
            go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short -tags "${TAGS}" \
            -p 1 -c -o "$(plan_race_test_binary_path)" "${plan_package}" &&
        if [[ "${UT_RACE_SCOPE}" == rotate ]]; then
            nice -n 19 env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
                CGO_CFLAGS="${CGO_CFLAGS}" \
                CGO_LDFLAGS="${CGO_LDFLAGS}" \
                go test ${GO_MODULE_MODE} "${GO_NORACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short -tags "${TAGS}" \
                -p 1 -c -o "$(plan_norace_test_binary_path)" "${plan_package}"
        fi
    } > "${G_WKSP}/${G_TS}-plan-race-warm.out" 2>&1 &
    PLAN_WARM_PID=$!
    set +m
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 )); then handle_ut_termination; fi
}

# Wait for the warm build before the plan wave writes the same binary. A failed
# warm build only costs the plan wave its normal build.
function join_plan_warm(){
    [[ -n "${PLAN_WARM_PID}" ]] || return 0
    local warm_status=0
    wait "${PLAN_WARM_PID}" || warm_status=$?
    wait_for_ut_process_group "${PLAN_WARM_PID}" 20 || warm_status=125
    PLAN_WARM_PID=""
    if (( warm_status != 0 )); then
        logger "WRN" "plan race warm build exited ${warm_status}; the plan wave builds its own binary"
        tail -n 20 "${G_WKSP}/${G_TS}-plan-race-warm.out"
        rm -f "$(plan_race_test_binary_path)" "$(plan_norace_test_binary_path)"
    fi
    return 0
}

# Stop an unjoined warm build: the plan wave did not start.
function stop_plan_warm(){
    [[ -n "${PLAN_WARM_PID}" ]] || return 0
    terminate_ut_process_group "${PLAN_WARM_PID}" TERM
    wait "${PLAN_WARM_PID}" 2>/dev/null || true
    wait_for_ut_process_group "${PLAN_WARM_PID}" 20 || true
    PLAN_WARM_PID=""
}

function start_plan_race(){
    ut_drain_failed && return 125
    local package=$1
    join_plan_warm
    local saved_term_trap
    local term_pending=0
    PLAN_RACE_TEST_BINARY=$(plan_race_test_binary_path)
    PLAN_RACE_REPORT="${G_WKSP}/${G_TS}-plan-race-report.out"
    prepare_ut_helper_completion PLAN_RACE_JOB_PID PLAN_RACE_DRAIN_FAILED || return 125
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    set -m
    invoke_ut_helper PLAN_RACE_JOB_PID run_plan_race_shards "${package}" &
    PLAN_RACE_JOB_PID=$!
    set +m
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 )); then
        handle_ut_termination
    fi
}


function logger(){
    local level=$1
    local msg=$2
    local log=$LOG
    logger_base "$level" "$msg" "$log"
}

function report_active_ut_cases(){
    if [[ ! -s "${UT_REPORT}" ]]; then
        logger "ERR" "No Go test JSON is available to identify active UT cases"
        return 0
    fi

    local lifecycle_report="${UT_REPORT}.lifecycle"
    if [[ -s "${lifecycle_report}" ]]; then
        logger "ERR" "Active or incomplete UT cases from ${UT_REPORT}:"
        sed 's/^/[active_ut_cases] /' "${lifecycle_report}"
    else
        logger "ERR" "Unclassified UT cases from ${UT_REPORT}:"
        awk -f "${BUILD_WKSP}/optools/active_ut_cases.awk" "${UT_REPORT}" |
            LC_ALL=C sort |
            sed -e 's/^active UT /UT /' -e 's/^/[unclassified_ut_cases] /'
    fi
}

function report_slow_ut_cases(){
    local slow_report="${UT_DIAGNOSTIC_DIR}/top.txt"
    local slow_output=""
    local lifecycle_report="${UT_REPORT}.lifecycle"
    local -a lifecycle_args=(--active-out "${lifecycle_report}")
    local -a sources=() extra_reports=()
    local family report source live mode
    if [[ -n "${CURRENT_UT_PID}" ]] || (( CURRENT_UT_DRAIN_FAILED != 0 )); then
        lifecycle_args+=(--require-lifecycle-lf)
    fi
    if (( UT_TERMINATING != 0 )); then
        lifecycle_args+=(--failures)
        # Only still-owned reports were not transferred to UT_REPORT. Select
        # the same ready base or shards used by the report consumer.
        for family in LIGHT ENGINE PLAN PREBUILT; do
            mode=normal
            case "${family}" in
                LIGHT) report=${LIGHT_RACE_REPORT}; live=${LIGHT_RACE_DRAIN_FAILED}; [[ -z "${LIGHT_RACE_JOB_PID}" ]] || live=1 ;;
                ENGINE) report=${ENGINE_RACE_REPORT}; live=${ENGINE_RACE_DRAIN_FAILED}; [[ -z "${ENGINE_RACE_JOB_PID}" ]] || live=1 ;;
                PLAN) report=${PLAN_RACE_REPORT}; live=${PLAN_RACE_DRAIN_FAILED}; [[ -z "${PLAN_RACE_JOB_PID}" ]] || live=1 ;;
                PREBUILT)
                    report=${PREBUILT_RACE_REPORT}; live=${CURRENT_UT_DRAIN_FAILED}; mode=prebuilt-snapshot
                    if [[ -n "${CURRENT_UT_PID}" ]] || (( CLUSTER_PREBUILD_DRAIN_FAILED != 0 )); then live=1; fi ;;
            esac
            [[ -n "${report}" ]] || continue
            if ! collect_ut_report_sources "${report}" "${mode}"; then
                logger "ERR" "cannot select UT report sources: ${report}"
                continue
            fi
            for source in ${sources[@]+"${sources[@]}"}; do
                if (( live != 0 )); then
                    extra_reports+=(--live-source "${source}")
                else
                    extra_reports+=(--stopped-source "${source}")
                fi
            done
        done
    fi
    if [[ ! -s "${UT_REPORT}" && -z "${extra_reports[*]-}" ]]; then
        logger "ERR" "No Go test JSON is available to identify slow UT cases"
        return 0
    fi
    rm -f "${lifecycle_report}"
    if ! slow_output=$(python3 -B "${BUILD_WKSP}/optools/summarize_ut_slow_cases.py" \
        "${UT_REPORT}" "${lifecycle_args[@]}" ${extra_reports[@]+"${extra_reports[@]}"}); then
        logger "ERR" "failed to summarize slow UT cases from ${UT_REPORT}"
        return 0
    fi

    mkdir -p "${UT_DIAGNOSTIC_DIR}"
    printf '%s\n' "${slow_output}" > "${slow_report}"
    logger "ERR" "Slow or completed UT cases from ${UT_REPORT}:"
    printf '%s\n' "${slow_output}" | sed 's/^/[ut_summary] /' | tee -a "${G_WKSP}/${LOG}"
}

function snapshot_ut_diagnostics(){
    local destination="${UT_DIAGNOSTIC_DIR}"
    local source live_directory="" suffix target
    mkdir -p "${destination}"
    if [[ -f "${UT_REPORT}" && "${UT_REPORT}" != "${destination}/ut-report.json" ]]; then
        if [[ ! -e "${destination}/ut-report.json" ]] &&
            ! ln "${UT_REPORT}" "${destination}/ut-report.json" 2>/dev/null; then
            cp "${UT_REPORT}" "${destination}/ut-report.json"
        fi
    fi
    if [[ -f "${UT_CHECKPOINT}" && "${UT_CHECKPOINT}" != "${destination}/ut-checkpoint.log" ]]; then
        if [[ ! -e "${destination}/ut-checkpoint.log" ]] &&
            ! ln "${UT_CHECKPOINT}" "${destination}/ut-checkpoint.log" 2>/dev/null; then
            cp "${UT_CHECKPOINT}" "${destination}/ut-checkpoint.log"
        fi
    fi
    if [[ -f "${UT_STDERR}" && "${UT_STDERR}" != "${destination}/ut-stderr.log" ]]; then
        if [[ ! -e "${destination}/ut-stderr.log" ]] &&
            ! ln "${UT_STDERR}" "${destination}/ut-stderr.log" 2>/dev/null; then
            cp "${UT_STDERR}" "${destination}/ut-stderr.log"
        fi
    fi
    # These files are deliberately not merged into the authoritative report:
    # an owner that failed to acknowledge drainage may still be writing them.
    # A hard link makes the live, potentially partial data available to CI's
    # bounded diagnostic collector without copying or deleting the original.
    if [[ -n "${PREBUILT_RACE_REPORT}" ]] &&
        (( CURRENT_UT_DRAIN_FAILED != 0 || CLUSTER_PREBUILD_DRAIN_FAILED != 0 )); then
        for source in "${PREBUILT_RACE_REPORT}" "${PREBUILT_RACE_REPORT}".[0-9]*; do
            [[ -f "${source}" && ! -L "${source}" ]] || continue
            suffix=${source#"${PREBUILT_RACE_REPORT}"}
            if [[ -z "${suffix}" ]]; then
                suffix=.base
            elif ! [[ "${suffix#.}" =~ ^[0-9]+$ ]]; then
                continue
            fi
            if [[ -z "${live_directory}" ]]; then
                live_directory="${destination}/live-prebuilt-${G_TS}"
                if [[ -L "${live_directory}" || ( -e "${live_directory}" && ! -d "${live_directory}" ) ]]; then
                    logger "ERR" "invalid live prebuilt diagnostic directory; originals remain at ${PREBUILT_RACE_REPORT}"
                    break
                fi
                mkdir -p "${live_directory}" || {
                    logger "ERR" "cannot stage live prebuilt diagnostics; originals remain at ${PREBUILT_RACE_REPORT}"
                    break
                }
                if [[ ! -e "${live_directory}/origin.txt" && ! -L "${live_directory}/origin.txt" ]]; then
                    printf 'runner_timestamp=%s\nsource=%s\nstate=live, non-authoritative; writers may still change these files\n' \
                        "${G_TS}" "${PREBUILT_RACE_REPORT}" > "${live_directory}/origin.txt" ||
                        logger "ERR" "cannot write live prebuilt diagnostic origin: ${live_directory}"
                fi
            fi
            target="${live_directory}/live${suffix}.jsonl"
            if [[ -e "${target}" || -L "${target}" ]]; then
                if [[ -L "${target}" || ! "${source}" -ef "${target}" ]]; then
                    logger "ERR" "live prebuilt diagnostic already exists; original remains at ${source}"
                fi
                continue
            fi
            if ! ln "${source}" "${target}" 2>/dev/null; then
                logger "ERR" "cannot link live prebuilt diagnostic; original remains at ${source}"
            fi
        done
    fi
    logger "ERR" "UT diagnostic snapshot: ${destination}"
}

function start_ut_heartbeat(){
    local interval="${UT_HEARTBEAT_INTERVAL}"
    if ! [[ "${interval}" =~ ^[1-9][0-9]*$ ]]; then
        interval=60
    fi
    if [[ -n "${UT_HEARTBEAT_PID}" ]]; then
        return 0
    fi
    rm -f "${UT_HEARTBEAT_STATE}"

    local saved_term_trap
    local heartbeat_term_pending=0
    saved_term_trap=$(trap -p TERM)
    # Publish the helper owner before replaying TERM. A signal received after
    # the async spawn but before `$!` is assigned must not observe an empty
    # heartbeat PID and strand the new helper.
    trap 'heartbeat_term_pending=1' TERM
    (
        local heartbeat_sleep_pid=""
        local heartbeat_scan_pid=""
        local heartbeat_stop_requested=0
        local heartbeat_sleep_status=0
        function request_heartbeat_stop(){
            # A signal may arrive after the timer is spawned but before its
            # PID is published. Record the request and let the main loop
            # consume it after publication; never exit while ownership is
            # still being transferred.
            heartbeat_stop_requested=1
            if [[ -n "${heartbeat_sleep_pid}" ]]; then
                # The timer has no state or graceful-cleanup contract. Kill
                # the exact child so it cannot retain the runner's pipes.
                kill -KILL "${heartbeat_sleep_pid}" 2>/dev/null || true
            fi
            if [[ -n "${heartbeat_scan_pid}" ]]; then
                terminate_ut_process_group "${heartbeat_scan_pid}" KILL
            fi
        }
        function finish_heartbeat_stop(){
            # Do not restore default handling: another TERM/INT must not
            # interrupt the final wait and orphan the timer.
            trap '' TERM INT
            if [[ -n "${heartbeat_sleep_pid}" ]]; then
                kill -KILL "${heartbeat_sleep_pid}" 2>/dev/null || true
                wait "${heartbeat_sleep_pid}" 2>/dev/null || true
                heartbeat_sleep_pid=""
            fi
            if [[ -n "${heartbeat_scan_pid}" ]]; then
                terminate_ut_process_group "${heartbeat_scan_pid}" KILL
                wait "${heartbeat_scan_pid}" 2>/dev/null || true
                heartbeat_scan_pid=""
            fi
            rm -f "${UT_HEARTBEAT_STATE}" "${UT_HEARTBEAT_STATE}.out" "${UT_HEARTBEAT_STATE}.tmp."*
            exit 0
        }
        trap request_heartbeat_stop TERM INT
        while :; do
            if (( heartbeat_stop_requested != 0 )); then
                finish_heartbeat_stop
            fi
            sleep "${interval}" &
            heartbeat_sleep_pid=$!
            # Consume a stop received in the spawn-to-registration window.
            if (( heartbeat_stop_requested != 0 )); then
                finish_heartbeat_stop
            fi
            heartbeat_sleep_status=0
            wait "${heartbeat_sleep_pid}" || heartbeat_sleep_status=$?
            if (( heartbeat_stop_requested != 0 )); then
                # A trapped signal can interrupt wait before Bash has reaped
                # the child; the main loop remains the sole reaper.
                finish_heartbeat_stop
            fi
            heartbeat_sleep_pid=""
            if (( heartbeat_sleep_status != 0 )); then
                exit 0
            fi
            [[ "${UT_TERMINATING}" == 0 ]] || exit 0

            local latest stage label active_cases active_detail active_records unresolved_cases process_count memory report
            local -a helper_reports
            # A heartbeat can race a stage transition. Never read our own stale
            # stage back as the source of truth on the next tick.
            latest=$(awk '!/event=heartbeat / { latest=$0 } END { print latest }' "${UT_CHECKPOINT}" 2>/dev/null || true)
            stage=$(sed -n 's/.* stage=\([^ ]*\).*/\1/p' <<< "${latest}")
            label=$(sed -n 's/.* label=\(.*\) status=.*/\1/p' <<< "${latest}")
            [[ -n "${stage}" ]] || stage="unknown"
            [[ -n "${label}" ]] || label="unknown"
            # The heartbeat is forked before run_tests assigns the helper
            # report variables. Discover reports from the immutable run
            # workspace instead of relying on those later parent-shell values.
            helper_reports=(
                "${G_WKSP}/${G_TS}-light-race-report.out"
                "${G_WKSP}/${G_TS}-engine-race-report.out"
                "${G_WKSP}/${G_TS}-plan-race-report.out"
                "${G_WKSP}/${G_TS}-issues-race-report.out"
                "${G_WKSP}/${G_TS}-embedded-race-report.out"
                "${G_WKSP}/${G_TS}-embedded-batched-race-report.out"
            )
            # Own the finite scan as a group. A large first scan or fallback
            # must not outlive heartbeat cancellation or keep its pipes open.
            set -m
            (
                trap - TERM INT
                local -a heartbeat_reports=("${UT_REPORT}") sources=()
                for report in "${helper_reports[@]}"; do
                    if collect_ut_report_sources "${report}" 2>/dev/null && (( ${#sources[@]} > 0 )); then
                        heartbeat_reports+=("${sources[@]}")
                    fi
                done
                if ! python3 "${BUILD_WKSP}/optools/active_ut_incremental.py" \
                    --state "${UT_HEARTBEAT_STATE}" "${heartbeat_reports[@]}" 2>/dev/null; then
                    printf '%s\n' "UT lifecycle classification unavailable"
                fi
            ) > "${UT_HEARTBEAT_STATE}.out" &
            heartbeat_scan_pid=$!
            set +m
            if (( heartbeat_stop_requested != 0 )); then finish_heartbeat_stop; fi
            wait "${heartbeat_scan_pid}" || true
            if (( heartbeat_stop_requested != 0 )); then finish_heartbeat_stop; fi
            heartbeat_scan_pid=""
            active_records=$(< "${UT_HEARTBEAT_STATE}.out")
            active_cases=$(grep -c '^active UT case:' <<< "${active_records}" || true)
            active_detail=$(grep '^active UT case:' <<< "${active_records}" | LC_ALL=C sort -u | head -n 3 | paste -sd ';' - || true)
            unresolved_cases=$(grep -c '^unresolved UT case' <<< "${active_records}" || true)
            if [[ "${active_records}" == *"UT lifecycle classification unavailable"* ]]; then
                active_cases=unknown
                unresolved_cases=unknown
                active_detail="unclassified report; see raw UT diagnostics"
            fi
            local process_snapshot
            process_snapshot=$(ps -eo pid=,ppid=,rss=,comm= 2>/dev/null || true)
            process_count=$(awk 'NF { n++ } END { print n+0 }' <<< "${process_snapshot}")
            memory=$(cgroup_memory_metrics)
            # RSS is per process (shared pages may be counted more than once),
            # whereas cgroup memory also includes file cache and kernel memory.
            # Do not print command arguments, which may contain credentials.
            local top_rss
            top_rss=$(LC_ALL=C sort -k3,3nr <<< "${process_snapshot}" | awk 'NF && NR <= 8 { printf "pid=%s,ppid=%s,rss_kib=%s,comm=%s;", $1, $2, $3, $4 }' || true)
            memory+=" processes.top_rss=${top_rss:-unavailable}"
            logger "INF" "[ut_heartbeat] stage=${stage} label=${label} active_cases=${active_cases:-0} active=${active_detail:-none} unresolved_cases=${unresolved_cases:-0} processes=${process_count:-unknown} memory=${memory:-unknown} report=${UT_REPORT}"
            checkpoint_ut_event "heartbeat" "${stage}" "${label}" "" \
                "active_cases=${active_cases:-0} active=${active_detail:-none} unresolved_cases=${unresolved_cases:-0} processes=${process_count:-unknown} memory=${memory:-unknown}"
        done
    ) &
    UT_HEARTBEAT_PID=$!
    restore_ut_term_trap "${saved_term_trap}"
    checkpoint_ut_event "heartbeat-start" "${CURRENT_UT_STAGE}" "${CURRENT_UT_LABEL}" "" \
        "pid=${UT_HEARTBEAT_PID} interval=${interval}s"
    if (( heartbeat_term_pending != 0 )); then
        if [[ -z "${saved_term_trap}" ]]; then
            # With Bash's default TERM disposition there is no caller cleanup
            # handler to reap the newly published helper before re-signal.
            stop_ut_heartbeat
        fi
        # Replay the original caller disposition after publication. The real
        # runner's handler now observes UT_HEARTBEAT_PID and owns the cleanup.
        kill -TERM "$$"
    fi
}

function stop_ut_heartbeat(){
    if [[ -z "${UT_HEARTBEAT_PID}" ]]; then
        return 0
    fi
    kill -TERM "${UT_HEARTBEAT_PID}" 2>/dev/null || true
    local ticks=0
    while kill -0 "${UT_HEARTBEAT_PID}" 2>/dev/null && (( ticks < 20 )); do
        sleep 0.1
        ticks=$((ticks + 1))
    done
    if kill -0 "${UT_HEARTBEAT_PID}" 2>/dev/null; then
        kill -KILL "${UT_HEARTBEAT_PID}" 2>/dev/null || true
    fi
    wait "${UT_HEARTBEAT_PID}" 2>/dev/null || true
    UT_HEARTBEAT_PID=""
}

CGROUP_MEMORY_PATH=""
CGROUP_MEMORY_LIMIT="unknown"
CGROUP_MEMORY_HIERARCHY="unknown"
CGROUP_MEMORY_HIERARCHY_COMPLETE=0
CGROUP_MEMORY_EVENTS_HIERARCHICAL="unknown"

function cgroup_memory_log_escape(){
    local value=$1
    value=${value//%/%25}
    value=${value//|/%7C}
    value=${value//;/%3B}
    value=${value// /%20}
    value=${value//$'\t'/%09}
    value=${value//$'\n'/%0A}
    printf '%s' "${value}"
}

function cgroup_v2_memory_events_hierarchical(){
    local mountinfo_path=$1
    local cgroup_mount=$2
    if [[ ! -r "${mountinfo_path}" ]]; then
        return 1
    fi
    awk -v mount="${cgroup_mount}" '
        BEGIN {
            hierarchical = 1
        }
        $5 == mount {
            for (i = 1; i <= NF - 2; i++) {
                if ($i == "-" && $(i + 1) == "cgroup2") {
                    found = 1
                    if ($0 ~ /(^|[ ,])memory_localevents([, ]|$)/) {
                        hierarchical = 0
                    }
                }
            }
        }
        END {
            if (found && hierarchical != 0) {
                exit 0
            }
            exit 1
        }
    ' "${mountinfo_path}"
}

function resolve_cgroup_memory_boundary(){
    local leaf_path=$1
    local cgroup_root=$2
    local limit_file=$3
    local mountinfo_path=${4:-"/proc/self/mountinfo"}
    local current_path=${leaf_path}
    local best_path=${leaf_path}
    local best_limit=""
    local best_value=0
    local candidate_limit=""
    local candidate_value=0
    local hierarchy_complete=1
    local hierarchy_metrics=""
    local usage_file=""
    local peak_file=""
    local events_file=""
    local current_value="unknown"
    local peak_value="unknown"
    local event_value="unknown"
    local oom="unknown"
    local oom_kill="unknown"
    local failcnt="unknown"
    local event_name=""
    local event_count=""
    local escaped_path=""
    local boundary=""

    CGROUP_MEMORY_PATH=${leaf_path}
    CGROUP_MEMORY_LIMIT="unknown"
    CGROUP_MEMORY_HIERARCHY="none"
    CGROUP_MEMORY_HIERARCHY_COMPLETE=0
    CGROUP_MEMORY_EVENTS_HIERARCHICAL="not_applicable"
    if [[ "${leaf_path}" != "${cgroup_root}" && "${leaf_path}" != "${cgroup_root}/"* ]]; then
        return 0
    fi

    if [[ "${limit_file}" == "memory.max" ]]; then
        CGROUP_MEMORY_EVENTS_HIERARCHICAL=0
        if cgroup_v2_memory_events_hierarchical "${mountinfo_path}" "${cgroup_root}"; then
            CGROUP_MEMORY_EVENTS_HIERARCHICAL=1
        else
            hierarchy_complete=0
        fi
    fi

    # A child can inherit a hard limit from any visible ancestor, and a parent
    # can be under more pressure than its child because of sibling usage. Keep
    # every finite boundary's metrics for the A/B safety check; the tightest
    # limit is only a concise summary. On ties prefer the ancestor.
    while [[ "${current_path}" == "${cgroup_root}" || "${current_path}" == "${cgroup_root}/"* ]]; do
        if [[ -r "${current_path}/${limit_file}" ]]; then
            candidate_limit=$(< "${current_path}/${limit_file}")
            if [[ "${candidate_limit}" =~ ^[0-9]+$ ]]; then
                candidate_value=$((10#${candidate_limit}))
                # The v1 controller represents an unlimited limit as a very
                # large page-aligned integer rather than the literal "max".
                if [[ "${limit_file}" == "memory.limit_in_bytes" ]] &&
                    (( candidate_value >= 1152921504606846976 )); then
                    candidate_limit=""
                fi
                if [[ -n "${candidate_limit}" ]]; then
                    if [[ "${limit_file}" == "memory.max" ]]; then
                        usage_file="memory.current"
                        peak_file="memory.peak"
                        events_file="memory.events"
                    else
                        usage_file="memory.usage_in_bytes"
                        peak_file="memory.max_usage_in_bytes"
                        events_file="memory.failcnt"
                    fi

                    current_value="unknown"
                    peak_value="unknown"
                    event_value="unknown"
                    if [[ -r "${current_path}/${usage_file}" ]]; then
                        current_value=$(< "${current_path}/${usage_file}")
                        if ! [[ "${current_value}" =~ ^[0-9]+$ ]]; then
                            current_value="unknown"
                            hierarchy_complete=0
                        fi
                    else
                        hierarchy_complete=0
                    fi
                    if [[ -r "${current_path}/${peak_file}" ]]; then
                        peak_value=$(< "${current_path}/${peak_file}")
                        if ! [[ "${peak_value}" =~ ^[0-9]+$ ]]; then
                            peak_value="unknown"
                            hierarchy_complete=0
                        fi
                    else
                        hierarchy_complete=0
                    fi

                    if [[ "${limit_file}" == "memory.max" ]]; then
                        oom="unknown"
                        oom_kill="unknown"
                        if [[ -r "${current_path}/${events_file}" ]]; then
                            while read -r event_name event_count; do
                                case "${event_name}" in
                                    oom) oom=${event_count} ;;
                                    oom_kill) oom_kill=${event_count} ;;
                                esac
                            done < "${current_path}/${events_file}"
                        fi
                        if [[ "${oom}" =~ ^[0-9]+$ && "${oom_kill}" =~ ^[0-9]+$ ]]; then
                            event_value="oom=${oom},oom_kill=${oom_kill}"
                        else
                            hierarchy_complete=0
                        fi
                    else
                        failcnt="unknown"
                        if [[ -r "${current_path}/${events_file}" ]]; then
                            failcnt=$(< "${current_path}/${events_file}")
                        fi
                        if [[ "${failcnt}" =~ ^[0-9]+$ ]]; then
                            event_value="failcnt=${failcnt}"
                        else
                            hierarchy_complete=0
                        fi
                    fi

                    escaped_path=$(cgroup_memory_log_escape "${current_path}")
                    boundary="${escaped_path}|${candidate_limit}|${current_value}|${peak_value}|${event_value}"
                    if [[ -n "${hierarchy_metrics}" ]]; then
                        hierarchy_metrics="${hierarchy_metrics};${boundary}"
                    else
                        hierarchy_metrics=${boundary}
                    fi

                    if [[ -z "${best_limit}" ]] || (( candidate_value <= best_value )); then
                        best_path=${current_path}
                        best_limit=${candidate_limit}
                        best_value=${candidate_value}
                    fi
                fi
            elif [[ "${limit_file}" == "memory.max" && "${candidate_limit}" == "max" ]] ||
                [[ "${limit_file}" == "memory.limit_in_bytes" && "${candidate_limit}" == "-1" ]]; then
                :
            else
                hierarchy_complete=0
            fi
        elif [[ "${current_path}" != "${cgroup_root}" || -e "${current_path}/${limit_file}" ]]; then
            hierarchy_complete=0
        fi

        if [[ "${current_path}" == "${cgroup_root}" ]]; then
            break
        fi
        current_path=${current_path%/*}
        if [[ -z "${current_path}" ]]; then
            break
        fi
    done

    if [[ -n "${hierarchy_metrics}" ]]; then
        CGROUP_MEMORY_HIERARCHY=${hierarchy_metrics}
    fi
    CGROUP_MEMORY_HIERARCHY_COMPLETE=${hierarchy_complete}
    if [[ "${hierarchy_complete}" == "1" && -n "${best_limit}" ]]; then
        CGROUP_MEMORY_PATH=${best_path}
        CGROUP_MEMORY_LIMIT=${best_limit}
    fi
}

function cgroup_resource_breakdown(){
    local path="$1"
    # These counters overlap: file includes shmem, and kernel includes slab.
    # Preserve names rather than presenting their sum as total memory.
    local stat
    # These are the visible values at this scope, not a claim that an ancestor
    # or cpuset cannot impose a tighter effective CPU limit.
    if [[ -r "${path}/cpu.max" ]]; then
        printf ' cpu.visible_scope=%s' "$(cgroup_memory_log_escape "${path}")"
        awk 'NF == 2 { printf " cpu.max.quota=%s cpu.max.period=%s", $1, $2 }' "${path}/cpu.max"
    fi
    if [[ -r "${path}/cpuset.cpus.effective" ]]; then
        awk 'NF == 1 { printf " cpu.cpuset.effective=%s", $1 }' "${path}/cpuset.cpus.effective"
    fi
    for stat in memory.stat memory.events cpu.stat memory.pressure cpu.pressure io.pressure; do
        if [[ -r "${path}/${stat}" ]]; then
            awk -v prefix="${stat}" '
                prefix == "memory.stat" && $1 !~ /^(anon|file|shmem|kernel|slab|file_dirty|file_writeback|pagetables)$/ { next }
                /^(some|full) / {
                    for (i=2; i<=NF; i++) if ($i ~ /^total=/) printf " %s.%s.%s", prefix, $1, $i
                    next
                }
                NF == 2 { printf " %s.%s=%s", prefix, $1, $2 }
            ' "${path}/${stat}" 2>/dev/null || true
        fi
    done
}

function cgroup_memory_metrics(){
    local relative_path=""
    local cgroup_root="/sys/fs/cgroup"
    local cgroup_path=""
    local memory_current="unknown"
    local memory_peak="unknown"
    if [[ ! -r /proc/self/cgroup ]]; then
        return 0
    fi

    relative_path=$(awk -F: '$1 == "0" { print $3; exit }' /proc/self/cgroup)
    if [[ -n "${relative_path}" ]]; then
        if [[ "${relative_path}" == "/" ]]; then
            cgroup_path=${cgroup_root}
        else
            cgroup_path="${cgroup_root}${relative_path}"
        fi
        if [[ -r "${cgroup_path}/memory.current" ]]; then
            resolve_cgroup_memory_boundary "${cgroup_path}" "${cgroup_root}" "memory.max"
            if [[ -r "${CGROUP_MEMORY_PATH}/memory.current" ]]; then
                memory_current=$(< "${CGROUP_MEMORY_PATH}/memory.current")
            fi
            if [[ -r "${CGROUP_MEMORY_PATH}/memory.peak" ]]; then
                memory_peak=$(< "${CGROUP_MEMORY_PATH}/memory.peak")
            fi
            printf 'current=%s peak=%s memory.max=%s memory.leaf=%s memory.scope=%s memory.hierarchy_complete=%s memory.events_hierarchical=%s memory.boundaries=%s' \
                "${memory_current}" "${memory_peak}" \
                "${CGROUP_MEMORY_LIMIT}" "${cgroup_path}" "${CGROUP_MEMORY_PATH}" \
                "${CGROUP_MEMORY_HIERARCHY_COMPLETE}" "${CGROUP_MEMORY_EVENTS_HIERARCHICAL}" \
                "${CGROUP_MEMORY_HIERARCHY}"
            cgroup_resource_breakdown "${CGROUP_MEMORY_PATH}"
            return 0
        fi
    fi

    relative_path=$(awk -F: '$2 ~ /(^|,)memory(,|$)/ { print $3; exit }' /proc/self/cgroup)
    cgroup_root="/sys/fs/cgroup/memory"
    if [[ "${relative_path}" == "/" ]]; then
        cgroup_path=${cgroup_root}
    else
        cgroup_path="${cgroup_root}${relative_path}"
    fi
    if [[ -r "${cgroup_path}/memory.usage_in_bytes" ]]; then
        resolve_cgroup_memory_boundary "${cgroup_path}" "${cgroup_root}" "memory.limit_in_bytes"
        if [[ -r "${CGROUP_MEMORY_PATH}/memory.usage_in_bytes" ]]; then
            memory_current=$(< "${CGROUP_MEMORY_PATH}/memory.usage_in_bytes")
        fi
        if [[ -r "${CGROUP_MEMORY_PATH}/memory.max_usage_in_bytes" ]]; then
            memory_peak=$(< "${CGROUP_MEMORY_PATH}/memory.max_usage_in_bytes")
        fi
        printf 'current=%s peak=%s memory.limit_in_bytes=%s memory.leaf=%s memory.scope=%s memory.hierarchy_complete=%s memory.events_hierarchical=%s memory.boundaries=%s' \
            "${memory_current}" "${memory_peak}" \
            "${CGROUP_MEMORY_LIMIT}" "${cgroup_path}" "${CGROUP_MEMORY_PATH}" \
            "${CGROUP_MEMORY_HIERARCHY_COMPLETE}" "${CGROUP_MEMORY_EVENTS_HIERARCHICAL}" \
            "${CGROUP_MEMORY_HIERARCHY}"
    fi
}

function report_cgroup_memory_usage(){
    local label=$1
    local relative_path=""
    local cgroup_root="/sys/fs/cgroup"
    local cgroup_path=""
    local events=""
    local memory_current="unknown"
    local memory_peak="unknown"
    local resources=""

    if [[ ! -r /proc/self/cgroup ]]; then
        return 0
    fi

    relative_path=$(awk -F: '$1 == "0" { print $3; exit }' /proc/self/cgroup)
    if [[ -n "${relative_path}" ]]; then
        if [[ "${relative_path}" == "/" ]]; then
            cgroup_path=${cgroup_root}
        else
            cgroup_path="${cgroup_root}${relative_path}"
        fi
        if [[ -r "${cgroup_path}/memory.current" ]]; then
            resolve_cgroup_memory_boundary "${cgroup_path}" "${cgroup_root}" "memory.max"
            if [[ -r "${CGROUP_MEMORY_PATH}/memory.current" ]]; then
                memory_current=$(< "${CGROUP_MEMORY_PATH}/memory.current")
            fi
            if [[ -r "${CGROUP_MEMORY_PATH}/memory.peak" ]]; then
                memory_peak=$(< "${CGROUP_MEMORY_PATH}/memory.peak")
            fi
            if [[ -r "${CGROUP_MEMORY_PATH}/memory.events" ]]; then
                events=$(tr '\n' ' ' < "${CGROUP_MEMORY_PATH}/memory.events")
            else
                events="unknown"
            fi
            resources=$(cgroup_resource_breakdown "${CGROUP_MEMORY_PATH}" 2>/dev/null || true)
            logger "INF" "${label} cgroup memory: current=${memory_current} peak=${memory_peak} memory.max=${CGROUP_MEMORY_LIMIT} memory.leaf=${cgroup_path} memory.scope=${CGROUP_MEMORY_PATH} memory.hierarchy_complete=${CGROUP_MEMORY_HIERARCHY_COMPLETE} memory.events_hierarchical=${CGROUP_MEMORY_EVENTS_HIERARCHICAL} memory.boundaries=${CGROUP_MEMORY_HIERARCHY} events=${events} resources=${resources:-unknown}"
            return 0
        fi
    fi

    relative_path=$(awk -F: '$2 ~ /(^|,)memory(,|$)/ { print $3; exit }' /proc/self/cgroup)
    cgroup_root="/sys/fs/cgroup/memory"
    if [[ "${relative_path}" == "/" ]]; then
        cgroup_path=${cgroup_root}
    else
        cgroup_path="${cgroup_root}${relative_path}"
    fi
    if [[ -r "${cgroup_path}/memory.usage_in_bytes" ]]; then
        resolve_cgroup_memory_boundary "${cgroup_path}" "${cgroup_root}" "memory.limit_in_bytes"
        if [[ -r "${CGROUP_MEMORY_PATH}/memory.usage_in_bytes" ]]; then
            memory_current=$(< "${CGROUP_MEMORY_PATH}/memory.usage_in_bytes")
        fi
        if [[ -r "${CGROUP_MEMORY_PATH}/memory.max_usage_in_bytes" ]]; then
            memory_peak=$(< "${CGROUP_MEMORY_PATH}/memory.max_usage_in_bytes")
        fi
        local failcnt="unknown"
        if [[ -r "${CGROUP_MEMORY_PATH}/memory.failcnt" ]]; then
            failcnt=$(< "${CGROUP_MEMORY_PATH}/memory.failcnt")
        fi
        resources=$(cgroup_resource_breakdown "${CGROUP_MEMORY_PATH}" 2>/dev/null || true)
        logger "INF" "${label} cgroup memory: current=${memory_current} peak=${memory_peak} memory.limit_in_bytes=${CGROUP_MEMORY_LIMIT} memory.leaf=${cgroup_path} memory.scope=${CGROUP_MEMORY_PATH} memory.hierarchy_complete=${CGROUP_MEMORY_HIERARCHY_COMPLETE} memory.events_hierarchical=${CGROUP_MEMORY_EVENTS_HIERARCHICAL} memory.boundaries=${CGROUP_MEMORY_HIERARCHY} failcnt=${failcnt} resources=${resources:-unknown}"
    fi
}

function consume_race_report(){
    local report_variable=$1
    (( CURRENT_UT_DRAIN_FAILED == 0 )) || return 125
    case "${report_variable}" in
        ENGINE_RACE_REPORT) (( ENGINE_RACE_DRAIN_FAILED == 0 )) || return 125 ;;
        PLAN_RACE_REPORT) (( PLAN_RACE_DRAIN_FAILED == 0 )) || return 125 ;;
        PREBUILT_RACE_REPORT) (( CLUSTER_PREBUILD_DRAIN_FAILED == 0 )) || return 125 ;;
    esac
    local report=${!report_variable}
    local binary_variable=${2:-} binary=""
    if [[ -n "${binary_variable}" ]]; then binary=${!binary_variable}; fi
    [[ -n "${report}" ]] || return 0
    local saved_term_trap term_pending=0 append_status=0 report_owned=0 source=""
    if [[ -f "${report}" || -f "${report}.ready" ]]; then
        report_owned=1
    else
        for source in "${report}".*; do
            if [[ -f "${source}" ]]; then
                report_owned=1
                break
            fi
        done
    fi
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    append_ut_report "${report}" "${UT_REPORT}" || append_status=$?
    if (( append_status == 0 && report_owned != 0 )); then
        # Clear ownership before replaying TERM, even if unlink is interrupted.
        printf -v "${report_variable}" '%s' ''
        rm -f "${report}" "${report}".* "${report}-expired".*
        if [[ -n "${binary_variable}" ]]; then
            printf -v "${binary_variable}" '%s' ''
            [[ -z "${binary}" ]] || rm -f "${binary}" "${binary}-metadata" "${binary}-inventory"
        fi
    elif (( append_status != 0 )); then
        logger "ERR" "failed to consume race report; preserving ${report}"
    else
        # A status-125 discovery abort can retain the binary and its metadata
        # before any execution report exists. An append no-op is not proof
        # that those artifacts are safe to delete.
        logger "ERR" "race report has no published source; preserving ${report} and ${binary}"
    fi
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 && UT_TERMINATING == 0 )); then handle_ut_termination; fi
    return "${append_status}"
}

function consume_engine_race_report(){
    consume_race_report ENGINE_RACE_REPORT ENGINE_RACE_TEST_BINARY || return $?
    rm -f "${ENGINE_RACE_TEST_BINARY}" "${ENGINE_RACE_TEST_BINARY%.test}.norace.test" "${ENGINE_RACE_REPORT_READY}"
    ENGINE_RACE_TEST_BINARY=""
    ENGINE_RACE_REPORT_READY=""
}

function consume_plan_race_report(){
    consume_race_report PLAN_RACE_REPORT PLAN_RACE_TEST_BINARY
}

function start_engine_race(){
    ut_drain_failed && return 125
    if (( $# != 2 )) || [[ -n "${ENGINE_RACE_JOB_PID}" ]]; then
        logger "ERR" "start_engine_race requires package, shard count and no active helper"
        return 2
    fi

    local saved_term_trap
    local term_pending=0
    prepare_ut_helper_completion ENGINE_RACE_JOB_PID ENGINE_RACE_DRAIN_FAILED || return 125
    saved_term_trap=$(trap -p TERM)
    # The helper can publish its process only after Bash has assigned `$!`.
    # Defer TERM across that handoff so cancellation always sees and terminates
    # the exact engine process group before consuming its report.
    trap 'term_pending=1' TERM
    set -m
    invoke_ut_helper ENGINE_RACE_JOB_PID run_engine_race_shards "$1" "$2" &
    ENGINE_RACE_JOB_PID=$!
    set +m
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 )); then
        handle_ut_termination
    fi
}

function handle_ut_termination(){
    # A second TERM must not replace the owner while it drains independent groups.
    trap '' TERM
    if (( UT_TERMINATING != 0 )); then
        exit 143
    fi
    UT_TERMINATING=1
    local pid
    local termination_status=${1:-143} child_status=0
    if [[ -n "${CURRENT_UT_PID}" ]] && current_ut_command_is_prebuilt_helper; then
        # TERM is a wakeup, not the only record of cancellation. The helper
        # polls this request at PID-safe points even if a shell trap is delayed
        # or consumed during a publication/probe boundary. Completion remains
        # the separate authoritative acknowledgement of descendant drainage.
        if ! : > "${G_WKSP}/${G_TS}-owner-complete.CURRENT_UT_PID.cancel"; then
            termination_status=125
        fi
    fi
    checkpoint_ut_event "cancel" "${CURRENT_UT_STAGE}" "${CURRENT_UT_LABEL}" "143" \
        "current_pid=${CURRENT_UT_PID} light_pid=${LIGHT_RACE_JOB_PID} engine_pid=${ENGINE_RACE_JOB_PID} plan_pid=${PLAN_RACE_JOB_PID} prebuild_pid=${CLUSTER_PREBUILD_JOB_PID}"

    # Notify every group before waiting, so the concurrent plan/helper cleanup
    # gets the same grace window as the foreground writer.
    for pid in "${CURRENT_UT_PID}" "${LIGHT_RACE_JOB_PID}" "${ENGINE_RACE_JOB_PID}" "${PLAN_RACE_JOB_PID}" "${CLUSTER_PREBUILD_JOB_PID}" "${PLAN_WARM_PID}"; do
        [[ -n "${pid}" ]] && terminate_ut_process_group "${pid}" TERM
    done
    stop_ut_heartbeat

    if [[ -n "${CURRENT_UT_PID}" ]]; then
        logger "ERR" "UT cancellation: stopping ${CURRENT_UT_LABEL} child ${CURRENT_UT_PID}"
        # Leave the outer timeout's kill-after budget for descendants that do
        # not honour TERM; do not block the diagnostic path indefinitely.
        local current_grace_ticks=20
        # The prebuilt embedded helper owns an active test group and a
        # watchdog group. Its handler gives the active group five seconds to
        # stop before KILL, so the parent must not kill the helper on the same
        # deadline and orphan that independently admitted group.
        if current_ut_command_is_prebuilt_helper; then
            current_grace_ticks=${UT_HELPER_TERM_GRACE_TICKS}
        fi
        if ! wait_for_ut_process_group "${CURRENT_UT_PID}" "${current_grace_ticks}"; then
            # Do not wait unboundedly for a group that failed the drain check.
            # Its report, binary, and (for prebuilt execution) compile
            # directory remain owned by that live descendant for diagnostics.
            CURRENT_UT_DRAIN_FAILED=1
            termination_status=125
            logger "ERR" "UT cancellation: preserving current command artifacts because child ${CURRENT_UT_PID} did not drain"
        else
            child_status=0
            join_ut_owner CURRENT_UT_PID CURRENT_UT_DRAIN_FAILED 2>/dev/null || child_status=$?
            if (( child_status == 125 )); then
                # The join publishes an ownership failure before releasing
                # the PID, including helpers killed before acknowledging their
                # independently admitted groups.
                CURRENT_UT_DRAIN_FAILED=1
                termination_status=125
                logger "ERR" "UT cancellation: preserving current command artifacts because the command did not establish descendant drainage"
            fi
        fi
    fi
    # The warm build owns no report; only its process group must stop.
    if [[ -n "${PLAN_WARM_PID}" ]]; then
        wait_for_ut_process_group "${PLAN_WARM_PID}" 20 ||
            logger "ERR" "UT cancellation: plan warm build ${PLAN_WARM_PID} did not drain"
        PLAN_WARM_PID=""
    fi
    if [[ -n "${LIGHT_RACE_JOB_PID}" ]]; then
        if ! wait_for_ut_process_group "${LIGHT_RACE_JOB_PID}" "${UT_HELPER_TERM_GRACE_TICKS}"; then
            LIGHT_RACE_DRAIN_FAILED=1
            termination_status=125
            logger "ERR" "UT cancellation: preserving light race artifacts because child ${LIGHT_RACE_JOB_PID} did not drain"
        else
            child_status=0
            join_ut_owner LIGHT_RACE_JOB_PID LIGHT_RACE_DRAIN_FAILED 2>/dev/null || child_status=$?
            if (( child_status == 125 )); then
                LIGHT_RACE_DRAIN_FAILED=1
                termination_status=125
                logger "ERR" "UT cancellation: preserving light race artifacts because helper reported an undrained descendant"
            fi
        fi
    fi
    if (( LIGHT_RACE_DRAIN_FAILED == 0 )); then
        consume_light_race_report
        cleanup_light_link_gate
    else
        logger "ERR" "UT cancellation: preserving light race report and link leases while an owner is undrained"
    fi
    if [[ -n "${ENGINE_RACE_JOB_PID}" ]]; then
        if ! wait_for_ut_process_group "${ENGINE_RACE_JOB_PID}" "${UT_HELPER_TERM_GRACE_TICKS}"; then
            ENGINE_RACE_DRAIN_FAILED=1
            termination_status=125
            logger "ERR" "UT cancellation: preserving engine race artifacts because child ${ENGINE_RACE_JOB_PID} did not drain"
        else
            child_status=0
            join_ut_owner ENGINE_RACE_JOB_PID ENGINE_RACE_DRAIN_FAILED 2>/dev/null || child_status=$?
            if (( child_status == 125 )); then
                ENGINE_RACE_DRAIN_FAILED=1
                termination_status=125
                logger "ERR" "UT cancellation: preserving engine race artifacts because helper reported an undrained descendant"
            fi
        fi
    fi
    if [[ -n "${PLAN_RACE_JOB_PID}" ]]; then
        if ! wait_for_ut_process_group "${PLAN_RACE_JOB_PID}" "${UT_HELPER_TERM_GRACE_TICKS}"; then
            PLAN_RACE_DRAIN_FAILED=1
            termination_status=125
            logger "ERR" "UT cancellation: preserving plan race artifacts because child ${PLAN_RACE_JOB_PID} did not drain"
        else
            child_status=0
            join_ut_owner PLAN_RACE_JOB_PID PLAN_RACE_DRAIN_FAILED 2>/dev/null || child_status=$?
            if (( child_status == 125 )); then
                PLAN_RACE_DRAIN_FAILED=1
                termination_status=125
                logger "ERR" "UT cancellation: preserving plan race artifacts because helper reported an undrained descendant"
            fi
        fi
    fi
    if (( PLAN_RACE_DRAIN_FAILED == 0 )); then
        consume_plan_race_report
    else
        logger "ERR" "UT cancellation: preserving plan race report while an owner is undrained"
    fi
    if [[ -n "${CLUSTER_PREBUILD_JOB_PID}" ]]; then
        if ! wait_for_ut_process_group "${CLUSTER_PREBUILD_JOB_PID}" "${UT_HELPER_TERM_GRACE_TICKS}"; then
            CLUSTER_PREBUILD_DRAIN_FAILED=1
            termination_status=125
            logger "ERR" "UT cancellation: preserving embedded prebuild artifacts because child ${CLUSTER_PREBUILD_JOB_PID} did not drain"
        else
            child_status=0
            join_ut_owner CLUSTER_PREBUILD_JOB_PID CLUSTER_PREBUILD_DRAIN_FAILED 2>/dev/null || child_status=$?
            if (( child_status == 125 )); then
                CLUSTER_PREBUILD_DRAIN_FAILED=1
                termination_status=125
                logger "ERR" "UT cancellation: preserving embedded prebuild artifacts because helper reported an undrained descendant"
            fi
        fi
    fi
    if (( CURRENT_UT_DRAIN_FAILED == 0 && CLUSTER_PREBUILD_DRAIN_FAILED == 0 )); then
        # Keep preparation diagnostics until execution reporting has released
        # ownership, including discovery aborts that have no report to append.
        if consume_race_report PREBUILT_RACE_REPORT PREBUILT_RACE_TEST_BINARY &&
            [[ -z "${PREBUILT_RACE_REPORT}" && -n "${CLUSTER_PREBUILD_REPORT}" ]]; then
            cleanup_embedded_prebuild
        fi
    else
        logger "ERR" "UT cancellation: preserving prebuilt race report and binary while an owner is undrained"
    fi
    if (( ENGINE_RACE_DRAIN_FAILED == 0 )); then
        consume_engine_race_report
    else
        logger "ERR" "UT cancellation: preserving engine race report and binary while an owner is undrained"
    fi
    if (( ENGINE_RACE_DRAIN_FAILED == 0 )) && [[ -n "${ENGINE_RACE_TEST_BINARY}" ]]; then
        rm -f "${ENGINE_RACE_TEST_BINARY}" "${ENGINE_RACE_TEST_BINARY%.test}.norace.test"
        ENGINE_RACE_TEST_BINARY=""
    fi
    if (( PLAN_RACE_DRAIN_FAILED == 0 )) && [[ -n "${PLAN_RACE_TEST_BINARY}" ]]; then
        rm -f "${PLAN_RACE_TEST_BINARY}" "${PLAN_RACE_TEST_BINARY%.test}.norace.test"
        PLAN_RACE_TEST_BINARY=""
    fi
    if ut_drain_failed; then termination_status=125; fi
    logger "ERR" "UT runner terminating with status ${termination_status} at stage=${CURRENT_UT_STAGE} label=${CURRENT_UT_LABEL}; reporting work without terminal Go test events"
    logger "ERR" "UT checkpoint: ${UT_CHECKPOINT}"
    logger "ERR" "UT stderr: ${UT_STDERR}"
    tail -n 40 "${UT_CHECKPOINT}" | sed 's/^/[ut_checkpoint] /' | tee -a "${LOG}"
    if [[ -s "${UT_STDERR}" ]]; then
        tail -n 40 "${UT_STDERR}" | sed 's/^/[ut_stderr] /' | tee -a "${LOG}"
    fi
    snapshot_ut_diagnostics
    report_slow_ut_cases
    report_active_ut_cases
    exit "${termination_status}"
}

# Engine and embedded workers use the same measured partition and recovery
# path. The inventory remains authoritative even if a profile goes stale.
# Like shard_patterns and shard_counts, partition_layout belongs to the caller.
function partition_race_batches(){
    local inventory=$1 package=$2 batches=$3 parallel=$4 prebuilt_scope=${5:-}
    local profile=${UT_RACE_COST_PROFILE:-}
    partition_layout=contiguous
    if (( 10#${parallel} > 1 )); then
        partition_layout=roundrobin
        case "${package}" in
            github.com/matrixorigin/matrixone/pkg/tests/issues|\
            github.com/matrixorigin/matrixone/pkg/embed|\
            github.com/matrixorigin/matrixone/pkg/tests/dml|\
            github.com/matrixorigin/matrixone/pkg/tests/issues/isolated|\
            github.com/matrixorigin/matrixone/pkg/vm/engine/test) ;;
            github.com/matrixorigin/matrixone/pkg/tests/sqlintegration)
                if [[ "${batches}" == 4 && "${parallel}" == 4 ]]; then
                    partition_layout=cost-roundrobin
                fi
                ;;
            github.com/matrixorigin/matrixone/pkg/tests/upgrade)
                [[ -n "${prebuilt_scope}" ]] || profile="" ;;
            *) profile="" ;;
        esac
        if [[ -f "${profile}" && -r "${profile}" ]]; then
            if partition_race_test_inventory "${inventory}" "${batches}" cost-lpt "${package}" "${profile}"; then
                partition_layout=cost-lpt
                return 0
            fi
            if batched_race_cancel_requested; then return 125; fi
            logger "WRN" "${package} cost profile unavailable or invalid; use ${partition_layout} batches" >&2
        fi
    fi
    partition_race_test_inventory "${inventory}" "${batches}" "${partition_layout}"
}

function run_engine_race_shards(){
    local engine_package=$1
    local engine_race_shards=$2
    local partition_layout profiled_count=0
    local test_list="${G_WKSP}/${G_TS}-engine-race-tests.out"
    local build_log="${G_WKSP}/${G_TS}-engine-race-build.out"
    local metadata_file="${G_WKSP}/${G_TS}-engine-race-package.out"
    local engine_package_dir=""
    local engine_package_import=""
    local build_status=0
    local list_status=0
    local shard_status=0
    local shard=0
    local test_count=0
    local metadata_status=0
    local metadata_start_status=0
    local build_start_status=0
    local list_start_status=0
    local previous_term_trap=""
    local report_ready="${ENGINE_RACE_REPORT}.ready"
    local -a child_pids=(0)
    local -a shard_patterns
    local -a shard_counts

    # A TERM can arrive after a child has been forked but before `$!` is
    # copied into child_pids.  Mask TERM across that tiny handoff, then let the
    # normal helper trap terminate the now-registered process group.  This is
    # deliberately local to the engine helper: each build/list/test child has
    # the same ownership contract.
    function start_engine_child(){
        local slot=$1
        shift
        local saved_term_trap
        local term_pending=0
        local child_pid
        saved_term_trap=$(trap -p TERM)
        trap 'term_pending=1' TERM
        set -m
        "$@" &
        child_pid=$!
        child_pids[slot]=${child_pid}
        set +m
        restore_ut_term_trap "${saved_term_trap}"
        if (( term_pending != 0 )); then
            drain_engine_shards || exit 125
            return 143
        fi
        return 0
    }

    function run_engine_test_list(){
        cd "${engine_package_dir}" || return 2
        LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
            "${ENGINE_RACE_TEST_BINARY}" -test.short=true \
            -test.list='^(Test|Fuzz|Example)'
    }


    if ! [[ "${engine_race_shards}" =~ ^[1-9][0-9]*$ ]] ||
        (( engine_race_shards > ENGINE_RACE_SHARDS )); then
        logger "ERR" "engine race shard count must be 1 through ${ENGINE_RACE_SHARDS}, got '${engine_race_shards}'"
        return 2
    fi

    checkpoint_ut_event "start" "engine" "${engine_package}" "" "shards=${engine_race_shards}"
    previous_term_trap=$(trap -p TERM)
    function drain_engine_shards(){
        trap '' TERM
        terminate_ut_process_groups 20 "${child_pids[@]}" || return 125
        wait 2>/dev/null || true
        rm -f "${metadata_file}"
    }
    function cancel_engine_shards(){
        drain_engine_shards || exit 125
        publish_ut_helper_completion 143 || exit 125
        exit 143
    }
    trap cancel_engine_shards TERM
    start_engine_child 0 go list "${GO_LIST_FLAGS[@]}" \
        -f '{{.Dir}}{{"\t"}}{{.ImportPath}}' "${engine_package}" \
        > "${metadata_file}" 2>&1
    metadata_start_status=$?
    if (( metadata_start_status != 0 )); then
        restore_ut_term_trap "${previous_term_trap}"
        set +m
        checkpoint_ut_event "finish" "engine" "${engine_package}" "${metadata_start_status}" "phase=discover-start"
        return "${metadata_start_status}"
    fi
    wait "${child_pids[0]}"
    metadata_status=$?
    wait_for_ut_process_group "${child_pids[0]}" 20 || { trap '' TERM; exit 125; }
    child_pids=(0)
    if (( metadata_status != 0 )) ||
        ! IFS=$'\t' read -r engine_package_dir engine_package_import < "${metadata_file}"; then
        logger "ERR" "Failed to resolve package metadata for ${engine_package}"
        tail -n 200 "${metadata_file}"
        rm -f "${metadata_file}"
        restore_ut_term_trap "${previous_term_trap}"
        set +m
        checkpoint_ut_event "finish" "engine" "${engine_package}" "${metadata_status}" "phase=discover"
        if (( metadata_status != 0 )); then
            return "${metadata_status}"
        fi
        return 2
    fi
    rm -f "${metadata_file}"

    : > "${ENGINE_RACE_REPORT}"
    rm -f "${report_ready}" "${ENGINE_RACE_REPORT}".*
    start_engine_child 0 env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
        CGO_CFLAGS="${CGO_CFLAGS}" \
        CGO_LDFLAGS="${CGO_LDFLAGS}" \
        go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short -tags "${TAGS}" \
        -p 1 -c -o "${ENGINE_RACE_TEST_BINARY}" "${engine_package}" > "${build_log}" 2>&1
    build_start_status=$?
    if (( build_start_status != 0 )); then
        restore_ut_term_trap "${previous_term_trap}"
        set +m
        checkpoint_ut_event "finish" "engine" "${engine_package}" "${build_start_status}" "phase=build-start"
        return "${build_start_status}"
    fi
    wait "${child_pids[0]}"
    build_status=$?
    wait_for_ut_process_group "${child_pids[0]}" 20 || { trap '' TERM; exit 125; }
    child_pids=(0)
    if (( build_status != 0 )); then
        logger "ERR" "Failed to build race test binary for ${engine_package}"
        tail -n 200 "${build_log}"
        restore_ut_term_trap "${previous_term_trap}"
        set +m
        checkpoint_ut_event "finish" "engine" "${engine_package}" "${build_status}" "phase=build"
        return "${build_status}"
    fi
    # Rotation runs the roots outside this run's bucket from a binary built
    # without -race. The build is optional: on failure every root keeps the
    # race binary.
    rm -f "${ENGINE_RACE_TEST_BINARY%.test}.norace.test"
    if [[ "${UT_RACE_SCOPE}" == rotate ]]; then
        start_engine_child 0 env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
            CGO_CFLAGS="${CGO_CFLAGS}" \
            CGO_LDFLAGS="${CGO_LDFLAGS}" \
            go test ${GO_MODULE_MODE} "${GO_NORACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short -tags "${TAGS}" \
            -p 1 -c -o "${ENGINE_RACE_TEST_BINARY%.test}.norace.test" "${engine_package}" > "${build_log}.norace" 2>&1
        build_start_status=$?
        if (( build_start_status != 0 )); then
            restore_ut_term_trap "${previous_term_trap}"
            set +m
            return "${build_start_status}"
        fi
        wait "${child_pids[0]}"
        build_status=$?
        wait_for_ut_process_group "${child_pids[0]}" 20 || { trap '' TERM; exit 125; }
        child_pids=(0)
        if (( build_status != 0 )); then
            logger "WRN" "Failed to build ${engine_package} without -race; every root runs under -race"
            tail -n 50 "${build_log}.norace"
            rm -f "${ENGINE_RACE_TEST_BINARY%.test}.norace.test"
            build_status=0
        fi
    fi

    start_engine_child 0 run_engine_test_list > "${test_list}" 2>&1
    list_start_status=$?
    if (( list_start_status != 0 )); then
        restore_ut_term_trap "${previous_term_trap}"
        set +m
        checkpoint_ut_event "finish" "engine" "${engine_package}" "${list_start_status}" "phase=list-start"
        return "${list_start_status}"
    fi
    wait "${child_pids[0]}"
    list_status=$?
    wait_for_ut_process_group "${child_pids[0]}" 20 || { trap '' TERM; exit 125; }
    child_pids=(0)
    if (( list_status != 0 )); then
        logger "ERR" "Failed to list tests for ${engine_package}"
        tail -n 200 "${test_list}"
        restore_ut_term_trap "${previous_term_trap}"
        set +m
        checkpoint_ut_event "finish" "engine" "${engine_package}" "${list_status}" "phase=list"
        return "${list_status}"
    fi

    if ! partition_race_batches "${test_list}" "${engine_package_import}" "${engine_race_shards}" "${engine_race_shards}"; then
        logger "ERR" "Invalid or empty test inventory for ${engine_package}"
        restore_ut_term_trap "${previous_term_trap}"
        set +m
        return 2
    fi
    local -a race_packages=() race_dirs=() race_binaries=() race_patterns=() race_deadlines=() race_costs=() race_skips=()
    for (( shard = 0; shard < engine_race_shards; shard++ )); do
        (( shard_counts[shard] > 0 )) || continue
        race_packages+=("${engine_package_import}")
        race_dirs+=("${engine_package_dir}")
        race_binaries+=("${ENGINE_RACE_TEST_BINARY}")
        race_patterns+=("${shard_patterns[shard]}")
    done
    # Rotation: the shards run without -race and skip this run's bucket, which
    # one more job runs from the race binary.
    split_pooled_jobs_by_race_need || { restore_ut_term_trap "${previous_term_trap}"; return 1; }
    logger "INF" "Run ${test_count} tests in ${engine_package} across ${engine_race_shards} fresh race-detector processes (${partition_layout}, profiled=${profiled_count}/${test_count})"
    run_prebuilt_race_commands engine "${ENGINE_RACE_REPORT}" "${engine_race_shards}" "$((10#${UT_TIMEOUT} * 60 + 120))"
    shard_status=$?
    if (( shard_status == 125 )); then restore_ut_term_trap "${previous_term_trap}"; return 125; fi
    # Publish exactly one complete representation. Failed copies retain the
    # per-command reports for the parent's existing transactional consumer.
    if ! append_ut_report "${ENGINE_RACE_REPORT}" "${ENGINE_RACE_REPORT}" ||
        ! : > "${report_ready}"; then
        restore_ut_term_trap "${previous_term_trap}"
        return 1
    fi
    restore_ut_term_trap "${previous_term_trap}"
    checkpoint_ut_event "finish" "engine" "${engine_package}" "${shard_status}"
    return "${shard_status}"
}

function run_vet(){
    cd $BUILD_WKSP
    horiz_rule
    echo "#  BUILD WORKSPACE: $BUILD_WKSP"
    echo "#  SCA REPORT:      $SCA_REPORT"
    horiz_rule

    if [[ -f $SCA_REPORT ]]; then rm $SCA_REPORT; fi
    logger "INF" "Test is in progress... "
    LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" go vet ${GO_MODULE_MODE} -tags "${TAGS}" -unsafeptr=false ./pkg/... 2>&1 | tee $SCA_REPORT
    logger "INF" "Refer to $SCA_REPORT for details"

}

# Assign each compiled root to one binary before constructing any -test.run
# arguments. In particular a large rotation must never cross exec as one
# package-wide -test.skip or -test.run argument.
function partition_plan_test_inventory(){
    local -a dirs=("${plan_package_dir}") dir_roots=()
    local -a shard_patterns=() shard_counts=() shard_costs=() shard_unknown=()
    local -a roots=("" "") counts=(0 0)
    local all=1 rows kind name binary groups i pattern max_bytes test_count assigned=0
    if [[ "${UT_RACE_SCOPE}" == rotate && -x "${plan_norace_binary}" ]] && classify_race_roots; then
        all=0
    fi
    # Pass the selection on stdin. Source-only roots (e.g. other build tags)
    # do not create jobs, and a failed classifier keeps the full race scope.
    local selected=${dir_roots[0]:-}
    rows=$(LC_ALL=C awk -v all="${all}" '
        FILENAME == "-" { selected[$0] = 1; next }
        /^(Test|Fuzz|Example)/ { print (all || ($0 in selected) ? 1 : 0) "\t" $0; total++ }
        END { print "total\t" (total + 0) }
    ' - "${test_list}" <<< "${selected//|/$'\n'}") || return 2
    # read cannot distinguish EOF from an I/O error. Require the producer's
    # final count and check it against the jobs we actually queue.
    while IFS=$'\t' read -r kind name; do
        if [[ "${kind}" == total ]]; then
            plan_count=${name}
            break
        fi
        roots[kind]+="${name}"$'\n'
        counts[kind]=$((counts[kind] + 1))
    done <<< "${rows}" || return 2
    (( plan_count > 0 )) || return 2

    local LC_ALL=C
    for kind in 1 0; do
        (( counts[kind] > 0 )) || continue
        binary=${plan_test_binary}
        if (( kind == 0 )); then binary=${plan_norace_binary}; fi
        # Share the original shard budget proportionally, rounding each
        # nonempty class up so a small rotation still costs one race job.
        groups=$(( (counts[kind] * PLAN_RACE_SHARDS + plan_count - 1) / plan_count ))
        while true; do
            partition_race_test_inventory /dev/stdin "${groups}" roundrobin <<< "${roots[kind]}" || return 2
            if (( groups == 1 && counts[kind] == plan_count )); then
                shard_patterns[0]='^(Test|Fuzz|Example)'
            fi
            # Linux limits each argument to 32 pages including its terminator.
            # Check the encoded bytes, leaving room for the flag itself.
            max_bytes=0
            for pattern in "${shard_patterns[@]}"; do
                if (( ${#pattern} > max_bytes )); then max_bytes=${#pattern}; fi
            done
            if (( max_bytes <= 120 * 1024 )); then break; fi
            if (( groups == 64 || groups >= counts[kind] )); then
                logger "ERR" "plan test filter exceeds the argument limit"
                return 2
            fi
            groups=$((groups * 2))
            if (( groups > 64 )); then groups=64; fi
        done
        for i in "${!shard_patterns[@]}"; do
            (( shard_counts[i] > 0 )) || continue
            plan_patterns+=("${shard_patterns[i]}")
            plan_counts+=("${shard_counts[i]}")
            plan_binaries+=("${binary}")
            assigned=$((assigned + shard_counts[i]))
        done
    done
    (( assigned == plan_count )) || return 2
}

function run_plan_race_shards(){
    local plan_package=$1
    local test_list="${G_WKSP}/${G_TS}-plan-race-tests.out"
    local build_log="${G_WKSP}/${G_TS}-plan-race-build.out"
    local metadata_file="${G_WKSP}/${G_TS}-plan-race-package.out"
    local plan_test_binary
    plan_test_binary=$(plan_race_test_binary_path)
    local plan_package_dir=""
    local plan_package_import=""
    local build_status=0
    local list_status=0
    local metadata_status=0
    local shard_status=0
    local shard_exit_status=0
    local shard=0
    local plan_count=0
    local plan_child_pid=""
    local previous_term_trap=""
    local report_staging=""
    local active_count=0
    local next_shard=0
    local pid=""
    local scheduler_progress=0
    local plan_term_grace_ticks=20
    local -a plan_patterns=() plan_counts=()
    local -a shard_pids=()
    local -a shard_reports=()
    local -a plan_binaries=()
    local plan_norace_binary
    plan_norace_binary=$(plan_norace_test_binary_path)
    local plan_shards

    if ! [[ "${PLAN_RACE_SHARDS}" =~ ^[1-9][0-9]*$ ]] ||
        (( PLAN_RACE_SHARDS > 64 )); then
        logger "ERR" "PLAN_RACE_SHARDS must be an integer from 1 through 64, got '${PLAN_RACE_SHARDS}'"
        return 2
    fi
    if ! [[ "${PLAN_RACE_PARALLEL}" =~ ^[1-9][0-9]*$ ]] ||
        (( PLAN_RACE_PARALLEL > 4 )); then
        logger "ERR" "PLAN_RACE_PARALLEL must be an integer from 1 through 4, got '${PLAN_RACE_PARALLEL}'"
        return 2
    fi

    # The plan phase may run concurrently with the heavy phase. Keep its
    # process-group cleanup local to this helper so a cancelled parent cannot
    # strand the test binary after the helper's shell exits.
    previous_term_trap=$(trap -p TERM)
    # Drain scalar and shard groups together under one common deadline before
    # joining children or removing their artifacts.
    function cancel_plan_shards(){
        trap '' TERM
        terminate_ut_process_groups "${plan_term_grace_ticks}" "${plan_child_pid}" \
            ${shard_pids[@]+"${shard_pids[@]}"} || exit 125
        wait 2>/dev/null || true
        publish_ut_helper_completion 143 || exit 125
        exit 143
    }
    trap cancel_plan_shards TERM
    local plan_term_trap
    local term_pending=0
    plan_term_trap=$(trap -p TERM)
    if [[ -z "${PLAN_RACE_REPORT}" ]]; then
        PLAN_RACE_REPORT="${G_WKSP}/${G_TS}-plan-race-report.out"
    fi
    rm -f "${PLAN_RACE_REPORT}" "${PLAN_RACE_REPORT}".*
    checkpoint_ut_event "start" "plan" "${plan_package}" "" "shards=${PLAN_RACE_SHARDS}"
    # Resolve both metadata fields through one cancellable child. Keeping the
    # PID in plan_child_pid makes TERM ownership identical to build and shard
    # execution.
    term_pending=0
    trap 'term_pending=1' TERM
    set -m
    go list "${GO_LIST_FLAGS[@]}" \
        -f '{{.Dir}}{{"\t"}}{{.ImportPath}}' "${plan_package}" \
        > "${metadata_file}" 2>&1 &
    plan_child_pid=$!
    set +m
    restore_ut_term_trap "${plan_term_trap}"
    if (( term_pending != 0 )); then cancel_plan_shards; fi
    wait "${plan_child_pid}"
    metadata_status=$?
    wait_for_ut_process_group "${plan_child_pid}" 20 || { trap '' TERM; exit 125; }
    plan_child_pid=""
    if (( metadata_status != 0 )) ||
        ! IFS=$'\t' read -r plan_package_dir plan_package_import < "${metadata_file}"; then
        logger "ERR" "Failed to resolve package metadata for ${plan_package}"
        tail -n 200 "${metadata_file}"
        : > "${metadata_file}"
        restore_ut_term_trap "${previous_term_trap}"
        if (( metadata_status != 0 )); then
            return "${metadata_status}"
        fi
        return 2
    fi
    : > "${metadata_file}"

    # Compile and link the race-instrumented test binary once. Each shard still
    # runs in a fresh process, preserving race-detector and package-global
    # isolation without repeating the same link action for every shard.
    PLAN_RACE_TEST_BINARY="${plan_test_binary}"
    term_pending=0
    trap 'term_pending=1' TERM
    set -m
    LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
        CGO_CFLAGS="${CGO_CFLAGS}" \
        CGO_LDFLAGS="${CGO_LDFLAGS}" \
        go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short -tags "${TAGS}" \
        -p 1 -c -o "${plan_test_binary}" "${plan_package}" > "${build_log}" 2>&1 &
    plan_child_pid=$!
    set +m
    restore_ut_term_trap "${plan_term_trap}"
    if (( term_pending != 0 )); then cancel_plan_shards; fi
    wait "${plan_child_pid}"
    build_status=$?
    wait_for_ut_process_group "${plan_child_pid}" 20 || { trap '' TERM; exit 125; }
    plan_child_pid=""
    if (( build_status != 0 )); then
        logger "ERR" "Failed to build race test binary for ${plan_package}"
        tail -n 200 "${build_log}"
        checkpoint_ut_event "finish" "plan" "${plan_package}" "${build_status}" "phase=build"
        restore_ut_term_trap "${previous_term_trap}"
        return "${build_status}"
    fi

    # Rotation runs the roots outside this run's bucket from a binary built
    # without -race. The build is optional: on failure every root keeps the
    # race binary.
    if [[ "${UT_RACE_SCOPE}" == rotate ]]; then
        term_pending=0
        trap 'term_pending=1' TERM
        set -m
        LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
            CGO_CFLAGS="${CGO_CFLAGS}" \
            CGO_LDFLAGS="${CGO_LDFLAGS}" \
            go test ${GO_MODULE_MODE} "${GO_NORACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short -tags "${TAGS}" \
            -p 1 -c -o "${plan_norace_binary}" "${plan_package}" > "${build_log}.norace" 2>&1 &
        plan_child_pid=$!
        set +m
        restore_ut_term_trap "${plan_term_trap}"
        if (( term_pending != 0 )); then cancel_plan_shards; fi
        wait "${plan_child_pid}"
        build_status=$?
        wait_for_ut_process_group "${plan_child_pid}" 20 || { trap '' TERM; exit 125; }
        plan_child_pid=""
        if (( build_status != 0 )); then
            logger "WRN" "Failed to build ${plan_package} without -race; every root runs under -race"
            tail -n 50 "${build_log}.norace"
            rm -f "${plan_norace_binary}"
            build_status=0
        fi
    else
        rm -f "${plan_norace_binary}"
    fi

    # Test binaries normally execute with the package source directory as cwd.
    # Preserve that contract for both discovery and shard execution.
    term_pending=0
    trap 'term_pending=1' TERM
    set -m
    (
        cd "${plan_package_dir}" || exit 2
        LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
            "${plan_test_binary}" -test.short=true \
            -test.list='^(Test|Fuzz|Example)'
    ) > "${test_list}" 2>&1 &
    plan_child_pid=$!
    set +m
    restore_ut_term_trap "${plan_term_trap}"
    if (( term_pending != 0 )); then cancel_plan_shards; fi
    wait "${plan_child_pid}"
    list_status=$?
    wait_for_ut_process_group "${plan_child_pid}" 20 || { trap '' TERM; exit 125; }
    plan_child_pid=""
    if (( list_status != 0 )); then
        logger "ERR" "Failed to list tests for ${plan_package}"
        tail -n 200 "${test_list}"
        checkpoint_ut_event "finish" "plan" "${plan_package}" "${list_status}" "phase=list"
        restore_ut_term_trap "${previous_term_trap}"
        return "${list_status}"
    fi

    if ! partition_plan_test_inventory; then
        logger "ERR" "Cannot partition test inventory for ${plan_package}"
        checkpoint_ut_event "finish" "plan" "${plan_package}" "2" "phase=discover"
        restore_ut_term_trap "${previous_term_trap}"
        return 2
    fi
    plan_shards=${#plan_patterns[@]}
    logger "INF" "Run ${plan_count} tests in ${plan_package} across ${plan_shards} processes with process parallelism ${PLAN_RACE_PARALLEL} and test parallelism ${PLAN_TEST_PARALLEL}"
    # append_ut_report recovers partial reports in lexical order.
    local suffix_width=${#plan_shards}
    if (( suffix_width < 2 )); then suffix_width=2; fi
    for (( shard = 0; shard < plan_shards; shard++ )); do
        shard_reports[shard]="${PLAN_RACE_REPORT}.$(printf '%0*d' "${suffix_width}" "${shard}")"
        : > "${shard_reports[shard]}"
    done

    # Run fresh test binaries up to the configured process ceiling. Each
    # process writes an independent report, so a failed shard cannot leave a
    # partially interleaved JSON stream or hide another shard's status.
    set -m
    while (( next_shard < plan_shards || active_count > 0 )); do
        while (( next_shard < plan_shards && active_count < PLAN_RACE_PARALLEL )); do
            shard=${next_shard}
            next_shard=$(( next_shard + 1 ))
            logger "INF" "Run ${plan_package} race shard $(( shard + 1 ))/${plan_shards} (${plan_counts[shard]} tests)"
            mark_ut_stage "plan" "${plan_package} shard $(( shard + 1 ))/${plan_shards}" start "" "tests=${plan_counts[shard]}"
            term_pending=0
            trap 'term_pending=1' TERM
            (
                cd "${plan_package_dir}" || exit 2
                LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
                    go tool test2json -t -p "${plan_package_import}" \
                    "${plan_binaries[shard]}" -test.short=true -test.v=test2json \
                    -test.paniconexit0=true -test.count=1 \
                    -test.parallel="${PLAN_TEST_PARALLEL}" \
                    -test.timeout="${UT_TIMEOUT}m" \
                    -test.run="${plan_patterns[shard]}"
            ) > "${shard_reports[shard]}" 2>> "${UT_STDERR}" &
            shard_pids[shard]=$!
            restore_ut_term_trap "${plan_term_trap}"
            if (( term_pending != 0 )); then cancel_plan_shards; fi
            active_count=$(( active_count + 1 ))
            checkpoint_ut_event "pid-start" "plan" "${plan_package} shard $(( shard + 1 ))/${plan_shards}" "" "child_pid=${shard_pids[shard]} tests=${plan_counts[shard]}"
        done

        if (( active_count == 0 )); then
            continue
        fi

        # Bash 3.2 does not provide wait -n. Poll the owned children instead of
        # waiting for the first active index, so a later fast shard releases a
        # bounded slot without being held behind an earlier slow shard.
        scheduler_progress=0
        for (( shard = 0; shard < plan_shards; shard++ )); do
            if [[ -z "${shard_pids[shard]:-}" ]]; then
                continue
            fi
            pid=${shard_pids[shard]}
            if kill -0 "${pid}" 2>/dev/null; then
                continue
            fi
            wait "${pid}"
            shard_exit_status=$?
            wait_for_ut_process_group "${pid}" 20 || { trap '' TERM; exit 125; }
            shard_pids[shard]=""
            active_count=$(( active_count - 1 ))
            scheduler_progress=1
            mark_ut_stage "plan" "${plan_package} shard $(( shard + 1 ))/${plan_shards}" finish "${shard_exit_status}"
            if (( shard_exit_status != 0 )); then
                logger "ERR" "${plan_package} race shard $(( shard + 1 )) failed with status ${shard_exit_status}"
                shard_status=1
            fi
        done
        if (( scheduler_progress == 0 )); then
            sleep 0.05
        fi
    done
    set +m

    # Publish the complete ordered report only after every shard has been
    # reaped. The ready marker makes the base report authoritative to
    # append_ut_report; cancellation before the marker leaves shard reports
    # available for diagnostics and safe recovery.
    report_staging="${PLAN_RACE_REPORT}.tmp.$$"
    rm -f "${report_staging}"
    if ! : > "${report_staging}"; then
        logger "ERR" "failed to create plan race report staging file"
        restore_ut_term_trap "${previous_term_trap}"
        return 1
    fi
    for (( shard = 0; shard < plan_shards; shard++ )); do
        if ! copy_ut_report_chunk "${shard_reports[shard]}" >> "${report_staging}"; then
            logger "ERR" "failed to assemble plan race shard ${shard} report"
            rm -f "${report_staging}"
            restore_ut_term_trap "${previous_term_trap}"
            return 1
        fi
    done
    if ! mv -f "${report_staging}" "${PLAN_RACE_REPORT}"; then
        logger "ERR" "failed to publish plan race report"
        rm -f "${report_staging}"
        restore_ut_term_trap "${previous_term_trap}"
        return 1
    fi
    if ! : > "${PLAN_RACE_REPORT}.ready"; then
        logger "ERR" "failed to publish plan race report readiness marker"
        # Keep the complete base report and shard reports for append_ut_report
        # to recover if marker publication is interrupted.
        restore_ut_term_trap "${previous_term_trap}"
        return 1
    fi

    restore_ut_term_trap "${previous_term_trap}"
    checkpoint_ut_event "finish" "plan" "${plan_package}" "${shard_status}"
    return "${shard_status}"
}

# go test -json starts test binaries in argument order, so a long package late
# in the alphabet runs alone at the end of the light wave. Start profiled
# packages longest first; unprofiled ones keep their order after them. The
# result is the same package set, or the input unchanged.
function order_scope_by_cost(){
    local scope=$1 profile=$2 ordered
    if [[ -z "${profile}" || ! -f "${profile}" || ! -r "${profile}" ]]; then
        printf '%s\n' "${scope}"
        return 0
    fi
    ordered=$(printf '%s\n' "${scope}" | LC_ALL=C awk -F '\t' '
        FNR == NR {
            if ($0 !~ /^#/ && NF == 2 && $2 ~ /^[1-9][0-9]*$/) cost[$1] = $2
            next
        }
        $0 == "" { next }
        ($0 in cost) { print cost[$0] "\t" FNR "\t" $0; next }
        { print "0\t" FNR "\t" $0 }
    ' "${profile}" - | LC_ALL=C sort -t "$(printf '\t')" -k1,1nr -k2,2n | cut -f3-)
    if [[ "$(printf '%s\n' "${ordered}" | LC_ALL=C sort)" != \
        "$(printf '%s\n' "${scope}" | sed '/^$/d' | LC_ALL=C sort)" ]]; then
        logger "WRN" "light cost order changed the package set; keep the original order" >&2
        printf '%s\n' "${scope}"
        return 0
    fi
    printf '%s\n' "${ordered}"
}

function remove_packages_from_scope(){
    local scope=$1
    shift
    local package

    for package in "$@"; do
        scope=$(printf '%s\n' "${scope}" | grep -Fvx "${package}")
    done
    printf '%s\n' "${scope}"
}

# Build the exact binaries that the embedded stage can execute after the
# exclusive issues fixture exits. Every artifact is indexed by the immutable
# package order so package names containing path separators never become paths.
# Each package has a required primary binary. Mixed packages add an optional
# plain companion. An ordinary package with no selected race roots can use a
# plain primary directly. Batches still enumerate roots from the race binary.
function run_embedded_prebuild(){
    local package_scope=$1
    local package_parallel=$2
    local report_base=$3
    local package_index=0
    local entry_index=0
    local next_entry=0
    local mode parallel race_parallel=1 plain_parallel=4
    # Without a preceding light wave, both compiler caches can be cold.
    # Share four slots across the two builds only when engine cannot overlap.
    if [[ -n "${full_cluster_scope:-}" && -z "${light_test_scope:-}" &&
          "${shard_engine:-1}" == 0 && "${package_parallel}" == 2 ]]; then
        race_parallel=2
        plain_parallel=2
    fi
    local -a entry_packages=() entry_modes=()
    local package=""
    local output_path=""
    local package_report=""
    local child_status=0
    local wave_status=0
    local active_count=0
    local progress=0
    local term_pending=0
    local wave_term_trap=""
    local -a child_pids=(0)
    local -a packages=()
    local previous_term_trap=""

    if ! [[ "${package_parallel}" =~ ^[12]$ ]]; then
        return 2
    fi
    while IFS= read -r package; do
        [[ -n "${package}" ]] && packages+=("${package}")
    done <<< "${package_scope}"
    if (( ${#packages[@]} == 0 )); then
        return 0
    fi
    for (( package_index=0; package_index<${#packages[@]}; package_index++ )); do
        entry_packages+=("${package_index}")
        package=${packages[package_index]}
        if [[ "${pool_rotation:-}" == planned ]] && plain_pool_package "${package}"; then
            entry_modes+=(plain)
            continue
        fi
        entry_modes+=(race)
        if [[ "${UT_RACE_SCOPE}" == rotate && "${pool_rotation:-}" != all ]]; then
            entry_packages+=("${package_index}")
            entry_modes+=(companion)
        fi
    done

    previous_term_trap=$(trap -p TERM)
    function cancel_embedded_wave(){
        trap '' TERM
        terminate_ut_process_groups 20 "${child_pids[@]}" || exit 125
        wait 2>/dev/null || true
        publish_ut_helper_completion 143 || exit 125
        exit 143
    }
    trap cancel_embedded_wave TERM
    wave_term_trap=$(trap -p TERM)
    while (( next_entry < ${#entry_packages[@]} || active_count > 0 )); do
        while (( next_entry < ${#entry_packages[@]} && active_count < package_parallel )); do
            entry_index=${next_entry}
            package_index=${entry_packages[entry_index]}
            mode=${entry_modes[entry_index]}
            package=${packages[package_index]}
            output_path="${report_base}.package.${package_index}.test"
            package_report="${report_base}.build.${package_index}"
            if [[ "${mode}" == companion ]]; then
                output_path="${report_base}.package.${package_index}.norace.test"
                package_report="${report_base}.build.${package_index}.norace"
            fi
            if ! : > "${package_report}"; then
                trap '' TERM
                if ! terminate_ut_process_groups 20 "${child_pids[@]}"; then
                    exit 125
                fi
                wait 2>/dev/null || true
                restore_ut_term_trap "${previous_term_trap}"
                return 1
            fi
            checkpoint_ut_event "start" "embedded-prebuild" "${package}" "" \
                "package_index=${package_index} parallel=${package_parallel} compile_only=true mode=${mode}"
            # TERM must not observe a spawned but unregistered process group.
            term_pending=0
            trap 'term_pending=1' TERM
            set -m
            if [[ "${mode}" != race ]]; then
                # A plain primary replaces one race link and keeps its
                # compiler budget, including during the engine overlap.
                parallel=${race_parallel}
                if [[ "${mode}" == companion ]]; then parallel=${plain_parallel}; fi
                env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
                    CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
                    go test ${GO_MODULE_MODE} "${GO_NORACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short \
                    -tags "${TAGS}" -p "${parallel}" -timeout "${UT_TIMEOUT}m" \
                    -c -o "${output_path}" "${package}" > "${package_report}" 2>&1 &
            else
                env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
                    CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
                    go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} -short \
                    -tags "${TAGS}" -p "${race_parallel}" -timeout "${UT_TIMEOUT}m" \
                    -c -o "${output_path}" "${package}" > "${package_report}" 2>&1 &
            fi
            child_pids[entry_index]=$!
            set +m
            restore_ut_term_trap "${wave_term_trap}"
            checkpoint_ut_event "pid-start" "embedded-prebuild" "${package}" "" \
                "package_index=${package_index} child_pid=${child_pids[entry_index]} parallel=${package_parallel} compile_only=true mode=${mode}"
            if (( term_pending != 0 )); then
                cancel_embedded_wave
            fi
            active_count=$((active_count + 1))
            next_entry=$((next_entry + 1))
        done
        # Match the plan scheduler's Bash-3.2-compatible completion mechanism:
        # a later completed package releases its slot even if the first stalls.
        progress=0
        for (( entry_index=0; entry_index<next_entry; entry_index++ )); do
            [[ "${child_pids[entry_index]:-0}" != 0 ]] || continue
            if kill -0 "${child_pids[entry_index]}" 2>/dev/null; then continue; fi
            child_status=0
            wait "${child_pids[entry_index]}" || child_status=$?
            wait_for_ut_process_group "${child_pids[entry_index]}" 20 || { trap '' TERM; exit 125; }
            child_pids[entry_index]=0
            package_index=${entry_packages[entry_index]}
            mode=${entry_modes[entry_index]}
            if (( child_status != 0 )); then
                if [[ "${mode}" == companion ]]; then
                    # Optional: the package's jobs keep the race binary, and
                    # split_pooled_jobs_by_race_need reports the fallback.
                    # The build report reaches UT_STDERR at cleanup.
                    rm -f "${report_base}.package.${package_index}.norace.test"
                else
                    wave_status=1
                fi
            fi
            active_count=$((active_count - 1))
            checkpoint_ut_event "finish" "embedded-prebuild" "${packages[package_index]}" "${child_status}" \
                "package_index=${package_index} parallel=${package_parallel} compile_only=true mode=${mode}"
            progress=1
        done
        if (( active_count > 0 && progress == 0 )); then sleep 0.05; fi
    done
    restore_ut_term_trap "${previous_term_trap}"
    return "${wave_status}"
}

function start_embedded_prebuild(){
    ut_drain_failed && return 125
    local package_scope=$1
    local package_parallel=$2

    if [[ -n "${CLUSTER_PREBUILD_JOB_PID}" ]]; then
        logger "ERR" "embedded prebuild already has an active owner"
        return 2
    fi
    if [[ -z "${package_scope}" ]]; then
        return 0
    fi
    cleanup_embedded_prebuild || return 0
    # Disk exhaustion must only disable this optional optimization.
    local available_kb
    available_kb=$(df -Pk "${G_WKSP}" | awk 'END {print $4}')
    if ! [[ "${UT_PREBUILD_MIN_FREE_KB}" =~ ^[1-9][0-9]*$ ]]; then
        logger "WRN" "invalid UT_PREBUILD_MIN_FREE_KB=${UT_PREBUILD_MIN_FREE_KB}; use go test"
        return 0
    fi
    if ! [[ "${available_kb}" =~ ^[0-9]+$ ]] ||
        (( available_kb < UT_PREBUILD_MIN_FREE_KB )); then
        logger "WRN" "embedded prebuild requires ${UT_PREBUILD_MIN_FREE_KB} KiB free (available ${available_kb:-unknown}); use go test"
        return 0
    fi
    CLUSTER_PREBUILD_DIR=$(mktemp -d "${G_WKSP}/${G_TS}-embedded.XXXXXX") || return 0
    CLUSTER_PREBUILD_REPORT="${CLUSTER_PREBUILD_DIR}/prebuild.out"
    if ! : > "${CLUSTER_PREBUILD_REPORT}"; then cleanup_embedded_prebuild; return 0; fi
    mark_ut_stage "embedded-prebuild" "compile embedded-cluster packages" start \
        "" "parallel=${package_parallel} compile_only=true"
    local saved_term_trap
    local term_pending=0
    prepare_ut_helper_completion CLUSTER_PREBUILD_JOB_PID CLUSTER_PREBUILD_DRAIN_FAILED || return 125
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    set -m
    invoke_ut_helper CLUSTER_PREBUILD_JOB_PID run_embedded_prebuild "${package_scope}" "${package_parallel}" "${CLUSTER_PREBUILD_REPORT}" &
    CLUSTER_PREBUILD_JOB_PID=$!
    set +m
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 )); then handle_ut_termination; fi
    checkpoint_ut_event "pid-start" "embedded-prebuild" "compile embedded-cluster packages" "" \
        "child_pid=${CLUSTER_PREBUILD_JOB_PID} parallel=${package_parallel} compile_only=true"
}

function finish_embedded_prebuild(){
    local prebuild_status=0
    if [[ -z "${CLUSTER_PREBUILD_JOB_PID}" ]]; then
        (( CLUSTER_PREBUILD_DRAIN_FAILED == 0 )) || return 125
        return 0
    fi
    checkpoint_ut_event "join-start" "embedded-prebuild" "compile embedded-cluster packages" "" \
        "child_pid=${CLUSTER_PREBUILD_JOB_PID} compile_only=true"
    join_ut_owner CLUSTER_PREBUILD_JOB_PID CLUSTER_PREBUILD_DRAIN_FAILED || prebuild_status=$?
    checkpoint_ut_event "join-finish" "embedded-prebuild" "compile embedded-cluster packages" "${prebuild_status}" \
        "compile_only=true"
    mark_ut_stage "embedded-prebuild" "compile embedded-cluster packages" finish "${prebuild_status}"
    return "${prebuild_status}"
}

function cleanup_embedded_prebuild(){
    (( CLUSTER_PREBUILD_DRAIN_FAILED == 0 && CURRENT_UT_DRAIN_FAILED == 0 )) || return 125
    # Call only after the build helper and all its child groups are reaped.
    # Keep build diagnostics outside the disposable artifact directory.
    local package_report
    local saved_term_trap
    local term_pending=0
    saved_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    if [[ -n "${CLUSTER_PREBUILD_REPORT}" ]]; then
        for package_report in "${CLUSTER_PREBUILD_REPORT}".build.*; do
            if [[ -f "${package_report}" ]] && ! cat "${package_report}" >> "${UT_STDERR}"; then
                logger "ERR" "failed to preserve embedded build diagnostics; retained ${CLUSTER_PREBUILD_DIR}"
                restore_ut_term_trap "${saved_term_trap}"
                if (( term_pending != 0 && UT_TERMINATING == 0 )); then handle_ut_termination; fi
                return 1
            fi
        done
        if ! rm -f "${CLUSTER_PREBUILD_REPORT}" "${CLUSTER_PREBUILD_REPORT}".*; then
            logger "ERR" "failed to remove embedded build artifacts; retained ${CLUSTER_PREBUILD_DIR}"
            restore_ut_term_trap "${saved_term_trap}"
            if (( term_pending != 0 && UT_TERMINATING == 0 )); then handle_ut_termination; fi
            return 1
        fi
    fi
    if [[ -n "${CLUSTER_PREBUILD_DIR}" ]] && ! rmdir "${CLUSTER_PREBUILD_DIR}"; then
        logger "ERR" "failed to remove embedded build directory; retained ${CLUSTER_PREBUILD_DIR}"
        restore_ut_term_trap "${saved_term_trap}"
        if (( term_pending != 0 && UT_TERMINATING == 0 )); then handle_ut_termination; fi
        return 1
    fi
    CLUSTER_PREBUILD_DIR=""
    CLUSTER_PREBUILD_REPORT=""
    restore_ut_term_trap "${saved_term_trap}"
    if (( term_pending != 0 && UT_TERMINATING == 0 )); then handle_ut_termination; fi
}

# Abort work that was admitted alongside the exclusive issues stage. The
# caller may discard artifacts only after every companion owner has been
# reaped; otherwise a compiler or light test can outlive the runner and keep a
# cluster port, report, or link lease alive.
# Callers prepare race_packages, race_dirs, race_binaries, race_patterns and
# race_deadlines in their local scope, and optionally race_skips (a
# -test.skip pattern per job). A nonzero deadline is shared by all
# batches of that package; zero retains the ordinary per-package timeout.
function prebuilt_race_package_is_high_footprint(){
    # Synthetic package names are used by the shell scheduler harnesses; they
    # do not represent production embedded owners.
    case "$1" in
        github.com/matrixorigin/matrixone/pkg/embed|\
        github.com/matrixorigin/matrixone/pkg/tests/issues/isolated|\
        github.com/matrixorigin/matrixone/pkg/tests/sqlintegration)
            return 0
            ;;
        github.com/matrixorigin/matrixone/pkg/tests/arrowload|\
        github.com/matrixorigin/matrixone/pkg/tests/dml|\
        github.com/matrixorigin/matrixone/pkg/tests/partition|\
        github.com/matrixorigin/matrixone/pkg/tests/shard|\
        github.com/matrixorigin/matrixone/pkg/tests/sqlintegration/multicn|\
        github.com/matrixorigin/matrixone/pkg/tests/testutils|\
        github.com/matrixorigin/matrixone/pkg/tests/upgrade|\
        example/*)
            return 1
            ;;
        *)
            # A newly discovered embedded owner is conservatively treated as
            # high footprint until its cgroup trace is classified. That keeps
            # a package addition from silently reintroducing the known memory
            # overlap. The pooled wave runs it alone after the pool, so the
            # cost is that package's own time, not the whole wave's.
            return 0
            ;;
    esac
}

function run_prebuilt_race_commands(){
    local stage=$1 report=$2 parallel=$3 hard_timeout_seconds=$4
    local exclusive_high_footprint=${5:-0}
    local index candidate scheduled=0 active=0 high_footprint_active=0 progress status=0 child_status now remaining deadline watchdog_delay
    local -a skip_args=()
    local previous_term_trap term_pending=0
    local -a child_pids=() test_pids=() watchdog_pids=() started=()
    local -a reports=() expired=()
    if ! [[ "${exclusive_high_footprint}" =~ ^[01]$ ]]; then
        logger "ERR" "exclusive high-footprint admission must be 0 or 1, got '${exclusive_high_footprint}'" >&2
        return 2
    fi
    previous_term_trap=$(trap -p TERM)
    function stop_prebuilt_race_commands(){
        # Stopping is terminal: TERM must not interrupt pre-drain diagnostics
        # or replace the owner before its descendants are joined. In Bash 5.2,
        # a pending trap can also break command-substitution parsing here.
        trap '' TERM
        local expired_file index
        # A pre-drain copy is explicitly live and potentially partial. Hard
        # links stay attached to the writer; copy fallbacks are finalized below.
        for index in ${!test_pids[@]}; do
            if [[ "${test_pids[index]:-0}" != 0 ]]; then
                retain_prebuilt_race_failure "${reports[index]}" "${index}" live-potentially-partial
            fi
        done
        if ! terminate_ut_process_groups 20 ${child_pids[@]+"${child_pids[@]}"} >&2; then exit 125; fi
        wait 2>/dev/null || true
        # Watchdogs are now joined: a published failure remains authoritative
        # after a later successful sweep or another error.
        for expired_file in ${expired[@]+"${expired[@]}"}; do
            if [[ -e "${expired_file}.drain" ]]; then exit 125; fi
        done
        # Drain succeeded: copied snapshots now include every shutdown write.
        # Hard-linked targets already share the drained inode; only metadata is
        # appended for them.
        for index in ${!test_pids[@]}; do
            if [[ "${test_pids[index]:-0}" != 0 ]]; then
                retain_prebuilt_race_failure "${reports[index]}" "${index}" complete
            fi
        done
    }
    function cancel_prebuilt_race_commands(){
        stop_prebuilt_race_commands
        # Parent consumes the joined per-command JSON through append_ut_report.
        # No partial merge or success marker can hide interrupted commands.
        publish_ut_helper_completion 143 || exit 125
        exit 143
    }
    function prebuilt_race_cancel_requested(){
        (( term_pending != 0 )) ||
            batched_race_cancel_requested ||
            [[ -n "${UT_HELPER_COMPLETION:-}" && -e "${UT_HELPER_COMPLETION:-}.cancel" ]]
    }
    function retain_prebuilt_race_failure(){
        local source=$1 index=$2 destination target report_name=${report##*/} state=${3:-complete}
        [[ -f "${source}" ]] || return 0
        if [[ -z "${UT_DIAGNOSTIC_DIR:-}" ]]; then
            logger "ERR" "full failed batch report remains at ${source}" >&2
            return 0
        fi
        destination="${UT_DIAGNOSTIC_DIR}/failed-prebuilt-${G_TS}"
        target="${destination}/batch-$(printf '%02d' "${index}").jsonl"
        mkdir -p "${destination}" || {
            logger "ERR" "cannot create failed batch diagnostic directory; original remains at ${source}" >&2
            return 0
        }
        if [[ -e "${target}" && ! "${source}" -ef "${target}" ]]; then
            target=$(mktemp "${destination}/${report_name}-batch-$(printf '%02d' "${index}").jsonl.XXXXXX") || {
                logger "ERR" "cannot allocate a unique failed batch report name; original remains at ${source}" >&2
                return 0
            }
            rm -f "${target}" || {
                logger "ERR" "cannot prepare unique failed batch report ${target}; original remains at ${source}" >&2
                return 0
            }
        fi
        if [[ ! -e "${target}" ]]; then
            if ! ln "${source}" "${target}" 2>/dev/null; then
                if ! cp "${source}" "${target}"; then
                    logger "ERR" "cannot retain full failed batch report; original remains at ${source}" >&2
                    return 0
                fi
            fi
        fi
        printf 'package=%s batch=%s source=%s state=%s\n' \
            "${race_packages[index]}" "${index}" "${source}" "${state}" >> "${destination}/origin.txt"
        if [[ "${state}" == complete ]]; then
            logger "ERR" "full failed batch report retained: ${target} (source ${source})" >&2
        else
            logger "ERR" "live/potentially partial batch report retained: ${target} (source ${source})" >&2
        fi
    }
    # Keep one sticky TERM latch for the entire admission/drain lifetime.
    # Swapping traps around each $! publication creates a signal handoff
    # window. The trap only records intent; the owner cancels at safe points
    # after recording every newly admitted PID, never from inside a probe or
    # while a PID is still unpublished. Do not reset this latch between spawns.
    trap 'term_pending=1' TERM
    rm -f "${report}" "${report}".*

    while (( scheduled < ${#race_packages[@]} || active > 0 )); do
        if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi
        # The same admission owner enforces exclusion in both directions:
        # high-footprint work starts alone and keeps the wave until drained.
        while (( scheduled < ${#race_packages[@]} && active < parallel )); do
            if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi
            candidate=-1
            for (( index=0; index<${#race_packages[@]}; index++ )); do
                [[ "${started[index]:-0}" == 0 ]] || continue
                if (( exclusive_high_footprint == 1 && high_footprint_active > 0 )); then
                    continue
                fi
                if (( exclusive_high_footprint == 1 && active > 0 )) &&
                    prebuilt_race_package_is_high_footprint "${race_packages[index]}"; then
                    continue
                fi
                candidate=${index}
                break
            done
            (( candidate >= 0 )) || break
            index=${candidate}
            started[index]=1
            scheduled=$((scheduled + 1))
            now=$(date +%s)
            deadline=${race_deadlines[index]:-0}
            if (( deadline == 0 )); then deadline=$((now + 10#${UT_TIMEOUT} * 60)); fi
            remaining=$((deadline - now))
            reports[index]="${report}.$(printf '%02d' "${index}")"
            expired[index]="${report}-expired.${index}"
            rm -f "${expired[index]}"
            if (( remaining <= 0 )); then
                logger "ERR" "${race_packages[index]} exhausted its shared test timeout" >&2
                if ! : > "${reports[index]}"; then
                    logger "ERR" "failed to create timeout report for ${race_packages[index]}" >&2
                    status=125
                    scheduled=${#race_packages[@]}
                    break
                fi
                # The shared deadline can expire between two batches. Keep a
                # package-level failure event in the authoritative JSON so
                # report consumers see why the remaining roots were not run.
                if ! printf '{"Action":"output","Package":"%s","Output":"UT runner shared test timeout exhausted before batch execution\\n"}\n{"Action":"fail","Package":"%s","Output":"UT runner shared test timeout exhausted before batch execution\\n"}\n' \
                    "${race_packages[index]}" "${race_packages[index]}" >> "${reports[index]}"; then
                    logger "ERR" "failed to write timeout report for ${race_packages[index]}" >&2
                    status=125
                    scheduled=${#race_packages[@]}
                    break
                fi
                status=1
                retain_prebuilt_race_failure "${reports[index]}" "${index}"
                # Another package in the same pool has its own timeout and
                # should still run; the expired batch remains a hard failure.
                continue
            fi
            if ! exec 7>"${reports[index]}"; then
                stop_prebuilt_race_commands
                restore_ut_term_trap "${previous_term_trap}"
                return 1
            fi
            checkpoint_ut_event start "${stage}" "${race_packages[index]}" "" \
                "package_index=${index} prebuilt=true parallel=${parallel} timeout_seconds=${remaining}"
            # A job may exclude roots another job of its package runs
            # (split_pooled_jobs_by_race_need).
            skip_args=()
            if [[ -n "${race_skips[index]:-}" ]]; then skip_args=(-test.skip="${race_skips[index]}"); fi
            set -m
            (
                cd "${race_dirs[index]}" || exit 2
                env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
                    go tool test2json -t -p "${race_packages[index]}" \
                    "${race_binaries[index]}" -test.short=true -test.v=test2json \
                    -test.paniconexit0=true -test.count=1 -test.timeout="${remaining}s" \
                    -test.run="${race_patterns[index]}" ${skip_args[@]+"${skip_args[@]}"}
            ) >&7 &
            test_pids[index]=$!
            child_pids[index*2]=${test_pids[index]}
            exec 7>&-
            set +m
            if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi

            watchdog_delay=$((remaining + hard_timeout_seconds - 10#${UT_TIMEOUT} * 60))
            if (( watchdog_delay < 0 )); then watchdog_delay=0; fi
            set -m
            (
                sleep "${watchdog_delay}"
                if ut_process_group_alive "${test_pids[index]}"; then
                    : > "${expired[index]}"
                    logger "ERR" "prebuilt ${stage} package ${race_packages[index]} exceeded its hard timeout" >&2
                    terminate_ut_process_group "${test_pids[index]}" TERM
                    if ! wait_for_ut_process_group "${test_pids[index]}" 20 >&2; then
                        : > "${expired[index]}.drain"
                    fi
                fi
            ) >&2 &
            watchdog_pids[index]=$!
            child_pids[index*2+1]=${watchdog_pids[index]}
            set +m
            if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi
            active=$((active + 1))
            if (( exclusive_high_footprint == 1 )) && prebuilt_race_package_is_high_footprint "${race_packages[index]}"; then
                high_footprint_active=$((high_footprint_active + 1))
            fi
        done
        progress=0
        if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi
        for (( index=0; index<${#race_packages[@]}; index++ )); do
            [[ "${test_pids[index]:-0}" != 0 ]] || continue
            if [[ -e "${expired[index]}.drain" ]]; then
                stop_prebuilt_race_commands
            fi
            # Poll all owned groups, including the one-process path. A direct
            # wait can block forever while a descendant retains the pipe; the
            # watchdog must be able to enforce the shared deadline and report a
            # failed drain instead.
            if ut_process_group_alive "${test_pids[index]}"; then
                continue
            fi
            child_status=0
            wait "${test_pids[index]}" || child_status=$?
            if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi
            if ! wait_for_ut_process_group "${test_pids[index]}" 20 >&2; then
                stop_prebuilt_race_commands
                restore_ut_term_trap "${previous_term_trap}"
                return 1
            fi
            child_pids[index*2]=0
            terminate_ut_process_group "${watchdog_pids[index]}" TERM
            if ! wait_for_ut_process_group "${watchdog_pids[index]}" 20 >&2; then
                stop_prebuilt_race_commands
                restore_ut_term_trap "${previous_term_trap}"
                return 1
            fi
            wait "${watchdog_pids[index]}" 2>/dev/null || true
            # The watchdog can publish after the early poll check. Join it
            # before deciding whether this command completed normally.
            if [[ -e "${expired[index]}.drain" ]]; then stop_prebuilt_race_commands; fi
            child_pids[index*2+1]=0
            if [[ -e "${expired[index]}" ]]; then
                child_status=1
                # A TERM-aware test can exit zero after the watchdog has
                # expired it. Add a valid package-level fail event so report
                # consumers cannot turn that timeout into a green result.
                printf '{"Action":"output","Package":"%s","Output":"UT runner hard timeout\\n"}\n{"Action":"fail","Package":"%s","Output":"UT runner hard timeout\\n"}\n' \
                    "${race_packages[index]}" "${race_packages[index]}" >> "${reports[index]}"
            fi
            rm -f "${expired[index]}"
            if (( child_status != 0 )); then
                retain_prebuilt_race_failure "${reports[index]}" "${index}"
                status=1
                logger "ERR" "prebuilt ${stage} package ${race_packages[index]} failed with status ${child_status}" >&2
            fi
            checkpoint_ut_event finish "${stage}" "${race_packages[index]}" "${child_status}" \
                "package_index=${index} phase=execute prebuilt=true"
            test_pids[index]=0
            active=$((active - 1))
            if (( exclusive_high_footprint == 1 )) && prebuilt_race_package_is_high_footprint "${race_packages[index]}"; then
                high_footprint_active=$((high_footprint_active - 1))
            fi
            progress=1
        done
        if (( active > 0 && progress == 0 )); then sleep 0.1; fi
    done
    if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi
    restore_ut_term_trap "${previous_term_trap}"
    # TERM between the final poll and restoring the caller's trap belongs to
    # this dispatcher's latch. After restoration the caller keeps its own.
    if prebuilt_race_cancel_requested; then cancel_prebuilt_race_commands; fi
    return "${status}"
}

function run_prebuilt_embedded_tests(){
    local package_scope=$1 report_base=$2 hard_timeout_seconds=$3
    local deadline_package=${4:-} package_deadline=${5:-0}
    local package package_dir package_import package_index=0
    local package_parallel=${UT_EMBEDDED_PACKAGE_PARALLEL}
    local high_footprint_package='github.com/matrixorigin/matrixone/pkg/embed'
    local -a race_packages=() race_dirs=() race_binaries=() race_patterns=() race_deadlines=() race_costs=() race_skips=()
    while IFS= read -r package; do
        [[ -n "${package}" ]] || continue
        if [[ ! -x "${report_base}.package.${package_index}.test" ]] ||
            ! IFS=$'\t' read -r package_dir package_import < "${report_base}.package.${package_index}.meta" ||
            [[ -z "${package_dir}" || -z "${package_import}" ]]; then
            logger "ERR" "invalid prebuilt embedded artifact for ${package}" >&2
            return 1
        fi
        race_packages[package_index]=${package_import}
        race_dirs[package_index]=${package_dir}
        race_binaries[package_index]="${report_base}.package.${package_index}.test"
        race_patterns[package_index]='.*'
        race_deadlines[package_index]=0
        if [[ "${package}" == "${deadline_package}" ]]; then race_deadlines[package_index]=${package_deadline}; fi
        package_index=$((package_index + 1))
    done <<< "${package_scope}"
    # Keep the high-footprint shared-cluster package out of the first pooled
    # overlap. The package list is derived from go list, so move it to the
    # front together with its exact command tuple. The displaced first owner
    # takes its former slot; artifact filenames retain compilation order.
    # Preserve any shared deadline with its command; other packages start
    # their timeouts independently when the dispatcher admits them.
    for (( package_index = 0; package_index < ${#race_packages[@]}; package_index++ )); do
        if [[ "${race_packages[package_index]}" == "${high_footprint_package}" ]]; then
            if (( package_index != 0 )); then
                package=${race_packages[0]}
                race_packages[0]=${race_packages[package_index]}
                race_packages[package_index]=${package}
                package_dir=${race_dirs[0]}
                race_dirs[0]=${race_dirs[package_index]}
                race_dirs[package_index]=${package_dir}
                package=${race_binaries[0]}
                race_binaries[0]=${race_binaries[package_index]}
                race_binaries[package_index]=${package}
                package=${race_patterns[0]}
                race_patterns[0]=${race_patterns[package_index]}
                race_patterns[package_index]=${package}
                package=${race_deadlines[0]}
                race_deadlines[0]=${race_deadlines[package_index]}
                race_deadlines[package_index]=${package}
            fi
            break
        fi
    done
    if [[ "${pool_rotation:-}" == planned ]]; then
        split_pooled_jobs_by_race_need planned || return 1
    fi
    if (( 10#${package_parallel} > 1 )); then
        logger "INF" "Run embedded packages with bounded parallelism ${package_parallel}" >&2
        MO_TEST_CLUSTER_ADMISSION_POOL_SIZE="${package_parallel}" \
            run_prebuilt_race_commands embedded "${PREBUILT_RACE_REPORT:-${report_base}-execution}" \
                "${package_parallel}" "${hard_timeout_seconds}" 1
    else
        run_prebuilt_race_commands embedded "${PREBUILT_RACE_REPORT:-${report_base}-execution}" \
            1 "${hard_timeout_seconds}"
    fi
}

function batched_race_cancel_requested(){
    [[ "${BATCHED_RACE_ACTIVE:-0}" == 1 ]] || return 1
    (( ${BATCHED_RACE_TERM_REQUESTED:-0} != 0 || ${BATCHED_RACE_INVOKE_TERM_REQUESTED:-0} != 0 )) ||
        [[ -n "${UT_HELPER_COMPLETION:-}" && -e "${UT_HELPER_COMPLETION}.cancel" ]]
}

function run_race_inventory_with_deadline(){
    local directory=$1 binary=$2 inventory=$3 deadline=$4
    local pid now status=0 term_pending=0
    local previous_term_trap

    # A discovery child is an owned process group.  Every abort path must
    # either prove that group has drained before joining it, or return a
    # retained diagnostic state; an unconditional wait here can hang forever
    # when a descendant is stuck in an uninterruptible kernel wait.
    function abort_race_inventory(){
        local abort_status=$1
        terminate_ut_process_group "${pid}" TERM
        if ! wait_for_ut_process_group "${pid}" 20 >&2; then
            trap '' TERM
            logger "ERR" "race inventory process group ${pid} did not drain; retaining ${inventory}"
            exit 125
        fi
        wait "${pid}" 2>/dev/null || true
        restore_ut_term_trap "${previous_term_trap}"
        if (( term_pending != 0 )); then abort_status=125; fi
        return "${abort_status}"
    }

    previous_term_trap=$(trap -p TERM)
    trap 'term_pending=1' TERM
    if (( term_pending != 0 )) || batched_race_cancel_requested; then
        restore_ut_term_trap "${previous_term_trap}"
        return 125
    fi
    set -m
    (
        cd "${directory}" || exit 2
        LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" "${binary}" -test.short=true \
            -test.list='^(Test|Fuzz|Example)'
    ) > "${inventory}" 2>&1 &
    pid=$!
    set +m
    if (( term_pending != 0 )) || batched_race_cancel_requested; then
        abort_race_inventory 125
        return $?
    fi
    while ut_process_group_alive "${pid}"; do
        if (( term_pending != 0 )) || batched_race_cancel_requested; then
            abort_race_inventory 125
            return $?
        fi
        now=$(date +%s)
        if (( now >= deadline )); then
            abort_race_inventory 124
            return $?
        fi
        sleep 0.1
    done
    wait "${pid}" || status=$?
    restore_ut_term_trap "${previous_term_trap}"
    if (( term_pending != 0 )) || batched_race_cancel_requested; then status=125; fi
    return "${status}"
}

function run_race_test_batches(){
    local BATCHED_RACE_ACTIVE=1 BATCHED_RACE_TERM_REQUESTED=0
    local saved_batched_term_trap status=0
    saved_batched_term_trap=$(trap -p TERM)
    trap 'BATCHED_RACE_TERM_REQUESTED=1' TERM
    run_race_test_batches_impl "$@" || status=$?
    # Restore the caller's sticky trap before the final local check. TERM on
    # either side of this handoff is retained by one of the two latches.
    restore_ut_term_trap "${saved_batched_term_trap}"
    if batched_race_cancel_requested; then
        if (( status != 0 && status != 125 )); then
            logger "ERR" "batched UT preparation selected status ${status} before cancellation" >&2
        fi
        status=125
    fi
    return "${status}"
}

# The production fallback stays in the verified helper group so the parent can
# drain it even if the helper is killed before publishing a child PID. Direct
# callers without that owner retain the original foreground command semantics.
function run_batched_race_fallback(){
    local package=$1 fallback_timeout=$2 pid status=0
    local int_trap="" quit_trap="" ignore_int=0 ignore_quit=0 use_owned_group=0
    if batched_race_cancel_requested; then return 125; fi
    # Bash 3.2 cannot reset INT/QUIT after an asynchronous child inherits
    # ignored dispositions. Keep the foreground path on older shells and on
    # platforms whose process-group behavior has not been validated here.
    if (( BASH_VERSINFO[0] >= 5 )) &&
        [[ "${OSTYPE:-}" == linux* && "${BATCHED_RACE_LAUNCHED_FROM_START:-0}" == 1 &&
          "${BATCHED_RACE_OWNER_VERIFIED:-0}" == 1 && -n "${BATCHED_RACE_OWNER_PID:-}" ]]; then
        use_owned_group=1
        int_trap=$(trap -p INT) || use_owned_group=0
        quit_trap=$(trap -p QUIT) || use_owned_group=0
        case "${int_trap}" in
            '') ;;
            "trap -- '' SIGINT"|"trap -- '' INT") ignore_int=1 ;;
            "trap -- "*' SIGINT'|"trap -- "*' INT') ;;
            *) use_owned_group=0 ;;
        esac
        case "${quit_trap}" in
            '') ;;
            "trap -- '' SIGQUIT"|"trap -- '' QUIT") ignore_quit=1 ;;
            "trap -- "*' SIGQUIT'|"trap -- "*' QUIT') ;;
            *) use_owned_group=0 ;;
        esac
    fi
    if (( use_owned_group == 0 )); then
        if batched_race_cancel_requested; then return 125; fi
        env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
            go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" -count=1 -short -v -json -tags "${TAGS}" \
            -p 1 -timeout "${fallback_timeout}s" "${package}" || status=$?
        if batched_race_cancel_requested; then
            if (( status != 0 )); then logger "ERR" "${package} fallback exited with status ${status} during cancellation" >&2; fi
            return 125
        fi
        return "${status}"
    fi
    # Non-interactive Bash otherwise makes asynchronous jobs ignore INT and
    # QUIT. Recreate the dispositions the original foreground command would
    # inherit, including a caller that explicitly ignored either signal.
    set +m
    if batched_race_cancel_requested; then return 125; fi
    (
        trap - INT QUIT
        (( ignore_int == 0 )) || trap '' INT
        (( ignore_quit == 0 )) || trap '' QUIT
        exec env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
            go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" -count=1 -short -v -json -tags "${TAGS}" \
            -p 1 -timeout "${fallback_timeout}s" "${package}"
    ) 0<&0 &
    pid=$!
    while kill -0 "${pid}" 2>/dev/null; do
        if batched_race_cancel_requested; then
            # The helper's sticky TERM trap also receives this signal. Its
            # parent retains the group and applies the bounded drain/KILL.
            terminate_ut_process_group "${BATCHED_RACE_OWNER_PID}" TERM
            if ! kill -0 "${pid}" 2>/dev/null; then
                wait "${pid}" 2>/dev/null || status=$?
                if (( status != 0 )); then
                    logger "ERR" "${package} fallback exited with status ${status} during cancellation" >&2
                fi
            fi
            return 125
        fi
        sleep 0.1
    done
    # The parent joins this helper's group before accepting its acknowledgement.
    wait "${pid}" || status=$?
    if batched_race_cancel_requested; then
        logger "ERR" "${package} fallback selected status ${status} before cancellation" >&2
        terminate_ut_process_group "${BATCHED_RACE_OWNER_PID}" TERM
        return 125
    fi
    return "${status}"
}

# In the eight-batch embed profile, several minute-long tests can land in a
# late batch while other workers finish early. Match their current batches by
# root name because round-robin indices shift as tests are added.
function prioritize_slow_embed_batches(){
    local pattern root
    local -a first=() rest=()
    for pattern in "${race_patterns[@]}"; do
        for root in TestCloneCommitMutationTableCloneAcrossCNs TestCloneCommitMutationTableBranchAcrossCNs \
            TestCloneCommitMutationDatabaseCloneAcrossCNs TestCloneCommitMutationDatabaseBranchAcrossCNs \
            TestPublicationAccountLockScopes TestDataBranchDiffAcrossCheckpointGCAndRestart \
            TestCDCTargetGenerationContractsOnMO TestCDCSourceGenerationGuardAcrossCN \
            TestSnapshotDatabasePublicationReplayBoundaries TestDropAccountConcurrentPublicationGrant; do
            if [[ "${root}" =~ ${pattern} ]]; then
                first+=("${pattern}")
                continue 2
            fi
        done
        rest+=("${pattern}")
    done
    race_patterns=(${first[@]+"${first[@]}"} ${rest[@]+"${rest[@]}"})
}

# The pooled embedded wave estimates each job from the measured root profile so
# the longest work starts first across packages. A job also pays one process
# and shared-cluster startup. Unknown roots get a nominal cost; the estimate
# only orders jobs, it never selects or skips a root.
UT_POOL_JOB_OVERHEAD_MS=10000
UT_POOL_UNKNOWN_ROOT_MS=1000

# Audited packages that the pooled embedded wave batches instead of running
# as one job: one "package batches main-contract" line each. Set only by
# run_embedded_tests for the duration of its pooled dispatch.
UT_POOLED_BATCHED_PACKAGES=""

# Look up a package in UT_POOLED_BATCHED_PACKAGES; set the caller's
# pooled_spec_batches and pooled_spec_contract.
function pooled_batched_spec(){
    local wanted=$1 package batches contract
    while read -r package batches contract; do
        if [[ "${package}" == "${wanted}" ]]; then
            pooled_spec_batches=${batches}
            pooled_spec_contract=${contract}
            return 0
        fi
    done <<< "${UT_POOLED_BATCHED_PACKAGES}"
    return 1
}

# Print the profiled milliseconds and profiled root count of one package.
function pooled_package_profile_cost(){
    local package=$1 profile=${UT_RACE_COST_PROFILE:-}
    if [[ ! -f "${profile}" || ! -r "${profile}" ]]; then
        printf '0\t0\n'
        return 0
    fi
    LC_ALL=C awk -F '\t' -v package="${package}" '
        $1 == package && (NF == 3 || (NF == 4 && $4 ~ /^(single-cn|dual-cn)$/)) &&
            $3 ~ /^[1-9][0-9]*$/ { total += $3; count++ }
        END { printf "%d\t%d\n", total, count }
    ' "${profile}"
}

# Add one audited package to the pooled job list as cost-ordered batches. The
# caller owns race_* arrays and race_costs. A package whose batching cannot be
# established still runs completely as one pooled job: batching only splits the
# same root scope, so falling back to the whole package never drops a test.
function append_pooled_package_jobs(){
    local package=$1 binary=$2 directory=$3 batches=$4 parallel=$5 main_contract=$6
    local metadata="${binary}-metadata" inventory="${binary}-inventory"
    local test_file scan_status status=0 deadline index unknown profile_row
    local partition_layout test_count=0 profiled_count=0
    local -a shard_patterns=() shard_counts=() shard_costs=() shard_unknown=()
    case "${main_contract}" in
        independent|cleanup-only) ;;
        *) status=1 ;;
    esac
    if (( status == 0 )) && [[ "${main_contract}" == independent ]]; then
        # A TestMain may own cross-root assertions or process-wide state.
        if ! go list "${GO_LIST_FLAGS[@]}" -race -tags "${TAGS}" \
            -f '{{.Dir}}{{"\t"}}{{.ImportPath}}{{"\n"}}{{range .TestGoFiles}}{{.}}{{"\n"}}{{end}}{{range .XTestGoFiles}}{{.}}{{"\n"}}{{end}}' \
            "${package}" > "${metadata}"; then
            status=1
        else
            {
                IFS= read -r _ || status=1
                while (( status == 0 )) && IFS= read -r test_file; do
                    [[ -n "${test_file}" ]] || continue
                    scan_status=0
                    grep -Eq '(^|[^[:alnum:]_])TestMain([^[:alnum:]_]|$)' "${directory}/${test_file}" || scan_status=$?
                    # A match or an unreadable source both prevent splitting.
                    if (( scan_status != 1 )); then status=1; fi
                done
            } < "${metadata}" || status=1
        fi
    fi
    if batched_race_cancel_requested; then return 125; fi
    deadline=$(( $(date +%s) + 10#${UT_TIMEOUT} * 60 ))
    if (( status == 0 )); then
        run_race_inventory_with_deadline "${directory}" "${binary}" "${inventory}" "${deadline}" || status=$?
    fi
    if (( status == 0 )); then
        partition_race_batches "${inventory}" "${package}" "${batches}" "${parallel}" || status=$?
    fi
    if (( status == 125 )) || batched_race_cancel_requested; then return 125; fi
    rm -f "${metadata}" "${inventory}"
    if (( status == 0 )); then
        for (( index=0; index<batches; index++ )); do
            (( shard_counts[index] > 0 )) || continue
            unknown=${shard_unknown[index]:-0}
            if [[ "${partition_layout}" != cost-lpt ]]; then unknown=${shard_counts[index]}; fi
            race_packages+=("${package}")
            race_dirs+=("${directory}")
            race_binaries+=("${binary}")
            race_patterns+=("${shard_patterns[index]}")
            race_deadlines+=(0)
            race_costs+=($(( ${shard_costs[index]:-0} + unknown * UT_POOL_UNKNOWN_ROOT_MS + UT_POOL_JOB_OVERHEAD_MS )))
        done
        logger "INF" "Pool ${batches} ${package} batches with ${partition_layout} partition (roots=${test_count}, partition_counts=${shard_counts[*]})" >&2
        return 0
    fi
    profile_row=$(pooled_package_profile_cost "${package}")
    race_packages+=("${package}")
    race_dirs+=("${directory}")
    race_binaries+=("${binary}")
    race_patterns+=('.*')
    race_costs+=($(( ${profile_row%%$'\t'*} + UT_POOL_JOB_OVERHEAD_MS )))
    if (( status == 124 )); then
        # Listing roots outlived the package timeout. The dispatcher records
        # the expired package as a failure without starting it.
        logger "ERR" "${package} batching discovery exhausted its timeout" >&2
        race_deadlines+=("${deadline}")
    else
        logger "WRN" "${package} batching unavailable (status ${status}); pool the complete package as one job" >&2
        race_deadlines+=(0)
    fi
    return 0
}

# Reorder the pooled job arrays by descending estimated cost. Equal costs keep
# their discovery order.
function order_pooled_jobs_by_cost(){
    local index order
    local -a packages=() dirs=() binaries=() patterns=() deadlines=() costs=() skips=()
    order=$(for index in ${!race_packages[@]}; do
        printf '%s\t%s\n' "${race_costs[index]:-0}" "${index}"
    done | LC_ALL=C sort -t $'\t' -k1,1nr -k2,2n | cut -f2) || return 1
    for index in ${order}; do
        packages+=("${race_packages[index]}")
        dirs+=("${race_dirs[index]}")
        binaries+=("${race_binaries[index]}")
        patterns+=("${race_patterns[index]}")
        deadlines+=("${race_deadlines[index]}")
        costs+=("${race_costs[index]:-0}")
        skips+=("${race_skips[index]:-}")
    done
    (( ${#packages[@]} == ${#race_packages[@]} )) || return 1
    race_packages=(${packages[@]+"${packages[@]}"})
    race_dirs=(${dirs[@]+"${dirs[@]}"})
    race_binaries=(${binaries[@]+"${binaries[@]}"})
    race_patterns=(${patterns[@]+"${patterns[@]}"})
    race_deadlines=(${deadlines[@]+"${deadlines[@]}"})
    race_costs=(${costs[@]+"${costs[@]}"})
    race_skips=(${skips[@]+"${skips[@]}"})
}

# Print the packages among the given import paths that run under -race in
# this run: the rotation bucket of whole packages. Tests replace this
# function.
function list_race_rotation_packages(){
    local -a rotation=() profiles=()
    rotation=($(race_rotation_args)) || return 1
    if [[ -n "${UT_LIGHT_COST_PROFILE:-}" && -r "${UT_LIGHT_COST_PROFILE}" ]]; then
        profiles=(-profile "${UT_LIGHT_COST_PROFILE}")
    fi
    (cd "${BUILD_WKSP}" && go run ${GO_MODULE_MODE} ./optools/racyroots -packages \
        ${rotation[@]+"${rotation[@]}"} ${profiles[@]+"${profiles[@]}"} "$@")
}

# Choose which of the given packages run under -race in go_test_race_rotated:
# RACE_ROTATION_ALL=1 runs all of them (UT_RACE_SCOPE=all and every
# fallback), otherwise exactly those in RACE_ROTATION_PACKAGES.
function select_race_rotation_packages(){
    local selected="" package line
    RACE_ROTATION_ALL=1
    RACE_ROTATION_PACKAGES=""
    # When every selected package has a changed test, the bucket cannot
    # add anything. Prebuilt packages still rotate individual test roots.
    if [[ "${tests_only:-0}" == 1 ]]; then return 0; fi
    case "${UT_RACE_SCOPE}" in
        rotate) ;;
        all) return 0 ;;
        *)
            logger "WRN" "UT_RACE_SCOPE must be rotate or all, got '${UT_RACE_SCOPE}'; run every package under -race" >&2
            return 0
            ;;
    esac
    (( $# > 0 )) || return 0
    if ! selected=$(list_race_rotation_packages "$@"); then
        logger "WRN" "cannot select the package rotation bucket; run every package under -race" >&2
        return 0
    fi
    while IFS= read -r line; do
        [[ -n "${line}" ]] || continue
        for package; do
            [[ "${package}" == "${line}" ]] && continue 2
        done
        logger "WRN" "unexpected racyroots package '${line}'; run every package under -race" >&2
        return 0
    done <<< "${selected}"
    RACE_ROTATION_ALL=0
    RACE_ROTATION_PACKAGES=${selected}
    logger "INF" "Rotation selects $(grep -c . <<< "${selected}") of $# go test packages before impact filtering" >&2
}

# Use -count=1 for direct test invocations instead of invalidating unrelated
# Go test results. Prebuilt binaries already execute with -test.count=1.
# go_test_race_rotated SCOPE ARG...: go test the packages of SCOPE, those that
# select_race_rotation_packages chose with -race and the others without it, in
# two consecutive go test processes writing to stdout. ARG... (flags, no
# packages) goes to both. Returns the first failing status.
function go_test_race_rotated(){
    local scope=$1 package status=0 norace_status=0
    shift
    local -a race=() norace=()
    for package in ${scope}; do
        if [[ "${RACE_ROTATION_ALL:-1}" == 1 ||
              $'\n'"${RACE_ROTATION_PACKAGES}"$'\n' == *$'\n'"${package}"$'\n'* ]]; then
            race+=("${package}")
        else
            norace+=("${package}")
        fi
    done
    if (( ${#race[@]} > 0 )); then
        env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
            go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" -count=1 "$@" "${race[@]}" || status=$?
    fi
    if (( ${#norace[@]} > 0 )); then
        env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
            go test ${GO_MODULE_MODE} "${GO_NORACE_TEST_FLAGS[@]}" -count=1 "$@" "${norace[@]}" || norace_status=$?
        (( status != 0 )) || status=${norace_status}
    fi
    return "${status}"
}

# Print DIR<TAB>ROOT for every root in the given package directories that
# runs under -race in this run: the rotation bucket. Tests replace this
# function.
function list_racy_test_roots(){
    local -a rotation=()
    rotation=($(race_rotation_args)) || return 1
    (cd "${BUILD_WKSP}" && go run ${GO_MODULE_MODE} ./optools/racyroots ${rotation[@]+"${rotation[@]}"} "$@")
}

# Set RACE_TOUCHED_DIFF_FILE to a unified diff of the *_test.go files the
# change under test touches (see UT_RACE_TOUCHED), or leave it empty: then
# only the rotation bucket runs under -race. Never fails the run.
function prepare_race_touched_diff(){
    local base="" url="" merge_base="" head="" out depth
    RACE_TOUCHED_DIFF_FILE=""
    UT_MERGE_BASE=""
    [[ "${UT_RACE_SCOPE}" == rotate && "${UT_RACE_TOUCHED}" == 1 ]] || return 0
    if [[ -n "${UT_RACE_TOUCHED_DIFF}" ]]; then
        if [[ -r "${UT_RACE_TOUCHED_DIFF}" ]]; then
            RACE_TOUCHED_DIFF_FILE=${UT_RACE_TOUCHED_DIFF}
        else
            logger "WRN" "UT_RACE_TOUCHED_DIFF '${UT_RACE_TOUCHED_DIFF}' is not readable; race only the rotation bucket" >&2
        fi
        return 0
    fi
    if [[ -n "${UT_RACE_TOUCHED_BASE}" ]]; then
        base=${UT_RACE_TOUCHED_BASE}
    else
        read -r base url < <(github_event_pull_request_base) || true
        [[ -n "${base}" ]] || return 0
    fi
    if [[ -n "${url}" ]] && ! git -C "${BUILD_WKSP}" cat-file -e "${base}^{commit}" 2>/dev/null; then
        timeout 300 git -C "${BUILD_WKSP}" fetch -q --no-tags --depth=50 "${url}" "${base}" >&2 || true
    fi
    # A shallow checkout may not reach the merge base yet: deepen both sides.
    # Git 2.56 deepens only the history of the commits a fetch asks for, so
    # ask for HEAD too, from the checkout's remote (the PR's head repository,
    # which has it) or else from the base repository.
    head=$(git -C "${BUILD_WKSP}" rev-parse HEAD 2>/dev/null) || head=""
    for depth in 0 200 1000 5000; do
        if (( depth > 0 )); then
            [[ -n "${url}" && -n "${head}" && "$(git -C "${BUILD_WKSP}" rev-parse --is-shallow-repository 2>/dev/null)" == true ]] || break
            timeout 300 git -C "${BUILD_WKSP}" fetch -q --no-tags --deepen="${depth}" "${url}" "${base}" >&2 || break
            timeout 300 git -C "${BUILD_WKSP}" fetch -q --no-tags --deepen="${depth}" origin "${head}" >&2 ||
                timeout 300 git -C "${BUILD_WKSP}" fetch -q --no-tags --deepen="${depth}" "${url}" "${head}" >&2 ||
                break
        fi
        merge_base=$(git -C "${BUILD_WKSP}" merge-base "${base}" HEAD 2>/dev/null) && break
        merge_base=""
    done
    if [[ -z "${merge_base}" ]]; then
        logger "WRN" "cannot find the merge base with ${base}; race only the rotation bucket" >&2
        return 0
    fi
    out="${G_WKSP}/${G_TS}-race-touched.diff"
    if ! git -C "${BUILD_WKSP}" diff --no-color --no-ext-diff --no-renames -U0 "${merge_base}" HEAD -- '*_test.go' > "${out}"; then
        logger "WRN" "cannot diff against ${merge_base}; race only the rotation bucket" >&2
        rm -f "${out}"
        return 0
    fi
    UT_MERGE_BASE=${merge_base}
    RACE_TOUCHED_DIFF_FILE=${out}
    logger "INF" "tests touched since ${merge_base} run under -race: $(grep -c '^+++ b/' "${out}") test files changed" >&2
}

# Print the base commit and clone URL of the pull request of the GitHub
# Actions event that started this run, or nothing.
function github_event_pull_request_base(){
    local event=${GITHUB_EVENT_PATH:-} line=""
    [[ -n "${event}" && -r "${event}" ]] || return 0
    line=$(python3 -c 'import json, re, sys
base = (json.load(open(sys.argv[1])).get("pull_request") or {}).get("base") or {}
sha, url = base.get("sha") or "", (base.get("repo") or {}).get("clone_url") or ""
if re.fullmatch(r"[0-9a-f]{40}", sha) and re.fullmatch(r"(https|file)://[A-Za-z0-9./_-]+", url):
    print(sha, url)' "${event}" 2>/dev/null) || line=""
    [[ -z "${line}" ]] || printf '%s\n' "${line}"
    return 0
}

# Print the racyroots rotation flags, or nothing when rotation is off. A
# missing seed falls back to the pull request of the GitHub event, then to the
# commit under test, then to the UTC date. Seeding by PR rather than by commit
# keeps the share fixed for the PR's lifetime: pushing an empty commit or
# rebasing cannot re-roll it to dodge a race.
function race_rotation_args(){
    local mod=${UT_RACE_ROTATION} seed=${UT_RACE_ROTATION_SEED}
    if [[ -n "${RACE_TOUCHED_DIFF_FILE}" ]]; then
        printf -- '-touched\n%s\n' "${RACE_TOUCHED_DIFF_FILE}"
    fi
    if ! [[ "${mod}" =~ ^[0-9]+$ ]]; then
        logger "WRN" "UT_RACE_ROTATION must be a non-negative integer, got '${mod}'; use 1 (every root under -race)" >&2
        mod=1
    fi
    mod=$((10#${mod}))
    (( mod > 0 )) || return 0
    if [[ -z "${seed}" ]]; then
        seed=$(github_event_pull_request_number) || seed=""
        [[ -z "${seed}" ]] || seed="pr-${seed}"
    fi
    if [[ -z "${seed}" ]]; then
        seed=$(git -C "${BUILD_WKSP}" rev-parse HEAD 2>/dev/null) || seed=""
        [[ -n "${seed}" ]] || seed=$(date -u +%F)
    fi
    if ! [[ "${seed}" =~ ^[[:alnum:]._-]+$ ]]; then
        logger "WRN" "UT_RACE_ROTATION_SEED must be alphanumeric, got '${seed}'; use every root under -race" >&2
        mod=1
        seed=all
    fi
    logger "INF" "race rotation 1/${mod} with seed ${seed}" >&2
    printf -- '-rotate\n%s\n-seed\n%s\n' "${mod}" "${seed}"
    # The profile balances the buckets; without it every root is placed by
    # the hash of its name.
    if [[ -n "${UT_RACE_COST_PROFILE:-}" && -r "${UT_RACE_COST_PROFILE}" ]]; then
        printf -- '-profile\n%s\n' "${UT_RACE_COST_PROFILE}"
    fi
}

# Print the pull request number of the GitHub Actions event that started this
# run (a reusable workflow sees its caller's event), or nothing.
function github_event_pull_request_number(){
    local event=${GITHUB_EVENT_PATH:-} number=""
    [[ -n "${event}" && -r "${event}" ]] || return 0
    number=$(python3 -c 'import json, sys
pr = json.load(open(sys.argv[1])).get("pull_request") or {}
n = pr.get("number")
print(n if isinstance(n, int) and n > 0 else "")' "${event}" 2>/dev/null) || number=""
    [[ "${number}" =~ ^[1-9][0-9]*$ ]] && printf '%s\n' "${number}"
    return 0
}

# Fill one root pattern per directory in the caller's inventory. Validate the
# complete result before using it for either compilation or execution.
function classify_race_roots(){
    local position dir root roots
    if ! roots=$(list_racy_test_roots "${dirs[@]}"); then
        logger "WRN" "cannot select the rotation bucket; run every root under -race" >&2
        return 1
    fi
    dir_roots=()
    for dir in "${dirs[@]}"; do dir_roots+=(""); done
    while IFS=$'\t' read -r dir root; do
        [[ -n "${dir}${root}" ]] || continue
        if ! race_dir_position "${dir}" || ! [[ "${root}" =~ ^Test[[:alnum:]_]*$ ]]; then
            logger "WRN" "unexpected racyroots output '${dir} ${root}'; run every root under -race" >&2
            return 1
        fi
        dir_roots[position]+="${dir_roots[position]:+|}${root}"
    done <<< "${roots}"
}

# Ordinary packages run as one job. The primary and batched owners still
# need a race binary for their compiled inventory, even with an empty bucket.
function plain_pool_package(){
    local position
    [[ "$1" != "${primary}" ]] && ! batched_embedded_package "$1" &&
        race_dir_position "${BUILD_WKSP}/${1#github.com/matrixorigin/matrixone/}" &&
        [[ -z "${dir_roots[position]}" ]]
}

# Rewrite the job arrays in place. Incremental embedded pools have already
# classified the full inventory. Other callers classify available pairs here.
function split_pooled_jobs_by_race_need(){
    local index position norace divisor=${UT_NORACE_COST_DIVISOR} norace_jobs=0
    local count=${#race_packages[@]}
    local -a dir_split=()
    [[ "${1:-}" != all ]] || return 0
    case "${UT_RACE_SCOPE}" in
        rotate) ;;
        all) return 0 ;;
        *)
            logger "WRN" "UT_RACE_SCOPE must be rotate or all, got '${UT_RACE_SCOPE}'; run every root under -race" >&2
            return 0
            ;;
    esac
    if ! [[ "${divisor}" =~ ^[1-9][0-9]*$ ]]; then
        logger "WRN" "UT_NORACE_COST_DIVISOR must be a positive integer, got '${divisor}'; use 1" >&2
        divisor=1
    fi
    if [[ "${1:-}" != planned ]]; then
        local -a dirs=() dir_roots=()
        for (( index=0; index<count; index++ )); do
            if [[ ! -x "${race_binaries[index]%.test}.norace.test" ]]; then
                logger "WRN" "no binary without -race for ${race_packages[index]}; its job runs under -race" >&2
                continue
            fi
            race_dir_position "${race_dirs[index]}" || dirs+=("${race_dirs[index]}")
        done
        (( ${#dirs[@]} > 0 )) || return 0
        classify_race_roots || return 0
    fi
    for (( index=0; index<count; index++ )); do
        norace="${race_binaries[index]%.test}.norace.test"
        if [[ ! -x "${norace}" ]]; then
            [[ "${1:-}" == planned ]] || continue
            if ! plain_pool_package "${race_packages[index]}"; then
                logger "WRN" "no binary without -race for ${race_packages[index]}; its job runs under -race" >&2
                continue
            fi
            norace=${race_binaries[index]}
        fi
        if [[ "${1:-}" == planned ]]; then
            # The rotation inventory uses the workspace spelling. go list may
            # return a symlink alias of the same directory.
            race_dir_position "${BUILD_WKSP}/${race_packages[index]#github.com/matrixorigin/matrixone/}" || return 1
            [[ "${race_dirs[index]}" -ef "${dirs[position]}" ]] || return 1
        else
            race_dir_position "${race_dirs[index]}" || return 1
        fi
        if [[ -n "${dir_roots[position]}" ]]; then
            if [[ -z "${dir_split[position]:-}" ]]; then
                dir_split[position]=1
                append_racy_root_jobs "${index}" "${dir_roots[position]}" || return 1
            fi
            race_skips[index]="^(${dir_roots[position]})\$"
        else
            race_skips[index]=""
        fi
        race_binaries[index]=${norace}
        race_costs[index]=$(( ${race_costs[index]:-0} / divisor ))
        norace_jobs=$((norace_jobs + 1))
    done
    logger "INF" "Run rotated roots under -race in $(( ${#race_packages[@]} - count )) race jobs; ${norace_jobs} jobs run the other roots without -race" >&2
}

# Size the selected race work against this package's audited batches before
# their costs are discounted for the non-race binary. A regular rotation
# usually fits one batch. A broad test change can select the entire package.
function append_racy_root_jobs(){
    local index=$1 roots=$2 package=${race_packages[$1]} group cost
    local batches=1 jobs=0 largest=0 test_count=0 profiled_count=0
    local -a shard_patterns=() shard_counts=() shard_costs=() shard_unknown=()
    cost=$(racy_roots_profile_cost "${package}" "${roots}") || cost=0
    if [[ "${race_patterns[index]}" != '.*' ]] && batched_embedded_package "${package}"; then
        if [[ "${package}" == github.com/matrixorigin/matrixone/pkg/embed ]]; then
            # Reserve both shared topologies and three private batches.
            batches=5
        else
            for group in "${!race_packages[@]}"; do
                [[ "${race_packages[group]}" == "${package}" ]] || continue
                jobs=$((jobs + 1))
                if (( race_costs[group] > largest )); then largest=${race_costs[group]}; fi
            done
            if (( largest > 0 && cost > largest )); then
                batches=$(( (cost + largest - 1) / largest ))
                if (( batches > jobs )); then batches=${jobs}; fi
            fi
        fi
    fi
    if (( batches == 1 )) ||
        ! partition_race_test_inventory /dev/stdin "${batches}" cost-lpt "${package}" "${UT_RACE_COST_PROFILE:-}" <<< "${roots//|/$'\n'}" ||
        (( profiled_count < batches )); then
        shard_patterns=("^(${roots})\$")
        shard_counts=(1)
        shard_costs=("${cost}")
        shard_unknown=(0)
    fi
    for group in "${!shard_patterns[@]}"; do
        (( shard_counts[group] > 0 )) || continue
        race_packages+=("${package}")
        race_dirs+=("${race_dirs[index]}")
        race_binaries+=("${race_binaries[index]}")
        race_patterns+=("${shard_patterns[group]}")
        race_deadlines+=("${race_deadlines[index]:-0}")
        race_skips[${#race_packages[@]}-1]=""
        race_costs+=($(( shard_costs[group] + shard_unknown[group] * UT_POOL_UNKNOWN_ROOT_MS + UT_POOL_JOB_OVERHEAD_MS )))
    done
}

# Set position to the index of $1 in the caller's dirs array.
function race_dir_position(){
    for (( position=0; position<${#dirs[@]}; position++ )); do
        [[ "${dirs[position]}" == "$1" ]] && return 0
    done
    return 1
}

# Print the profiled milliseconds of the named roots (ROOT|ROOT...) of one
# package.
function racy_roots_profile_cost(){
    local package=$1 roots=$2 profile=${UT_RACE_COST_PROFILE:-}
    if [[ ! -f "${profile}" || ! -r "${profile}" ]]; then
        printf '0\n'
        return 0
    fi
    LC_ALL=C awk -F '\t' -v package="${package}" -v roots="${roots}" '
        BEGIN { n = split(roots, list, "|"); for (i = 1; i <= n; i++) wanted[list[i]] = 1 }
        $1 == package && ($2 in wanted) && (NF == 3 || (NF == 4 && $4 ~ /^(single-cn|dual-cn)$/)) &&
            $3 ~ /^[1-9][0-9]*$/ { total += $3 }
        END { printf "%d\n", total }
    ' "${profile}"
}

function run_race_test_batches_impl(){
    local package=$1 binary=$2 batches=$3 parallel=${4:-1}
    local child_go_budget=${5:-} main_contract=${6:-independent}
    local prebuilt_scope=${7:-} prebuilt_base=${8:-}
    local dispatch_hard_timeout=${9:-$((10#${UT_TIMEOUT} * 60 + 120))}
    local metadata="${binary}-metadata" inventory="${binary}-inventory"
    local directory import_path test_file scan_status deadline=0 status=0 index effective_go_flags
    local remaining fallback_timeout primary_job=batches
    local -a shard_patterns=() shard_counts=()
    local test_count=0 profiled_count=0
    local -a race_packages=() race_dirs=() race_binaries=() race_patterns=() race_deadlines=() race_costs=() race_skips=()
    local -a shard_costs=() shard_unknown=()
    # Preparation may finish without batch JSON (ordinary fallback or timeout).
    # Establish report ownership now; the dispatcher replaces it with partials
    # when execution starts. The parent consumes only after joining/draining.
    : > "${PREBUILT_RACE_REPORT}" || return 125
    if batched_race_cancel_requested; then return 125; fi
    # The base owns compiled binaries. A scope additionally requests dispatch
    # of the other ordinary packages alongside this package's batches.
    if [[ -n "${prebuilt_scope}" && -z "${prebuilt_base}" ]]; then
        return 2
    fi
    # Preparation may use the complete ordinary command only before any
    # selected test has executed. A runtime failure never reruns earlier roots.
    if ! effective_go_flags=$(go env GOFLAGS 2>/dev/null); then
        if [[ -n "${prebuilt_scope}" ]]; then
            logger "ERR" "cannot verify GOFLAGS for prebuilt package preparation" >&2
            return 1
        fi
        status=1
    fi
    if batched_race_cancel_requested; then return 125; fi
    if [[ -n "${GOFLAGS:-}" || -n "${effective_go_flags:-}" ]]; then
        if [[ -n "${prebuilt_scope}" ]]; then
            logger "ERR" "GOFLAGS changed during prebuilt package preparation" >&2
            return 1
        fi
        status=1
    fi
    case "${main_contract}" in
        independent|cleanup-only) ;;
        *) status=1 ;;
    esac
    if (( status == 0 )); then
        if ! go list "${GO_LIST_FLAGS[@]}" -race -tags "${TAGS}" \
            -f '{{.Dir}}{{"\t"}}{{.ImportPath}}{{"\n"}}{{range .TestGoFiles}}{{.}}{{"\n"}}{{end}}{{range .XTestGoFiles}}{{.}}{{"\n"}}{{end}}' \
            "${package}" > "${metadata}" ||
            ! IFS=$'\t' read -r directory import_path < "${metadata}" ||
            [[ -z "${directory}" || -z "${import_path}" ]]; then
            status=1
        elif [[ "${main_contract}" == independent ]]; then
            if batched_race_cancel_requested; then return 125; fi
            # A TestMain may own cross-root assertions or process-wide state.
            # A caller may opt in only after auditing its cleanup-only contract;
            # inventory and every batch still execute the real TestMain.
            {
                IFS= read -r _ || status=1
                while (( status == 0 )) && IFS= read -r test_file; do
                    [[ -n "${test_file}" ]] || continue
                    if batched_race_cancel_requested; then return 125; fi
                    scan_status=0
                    grep -Eq '(^|[^[:alnum:]_])TestMain([^[:alnum:]_]|$)' "${directory}/${test_file}" || scan_status=$?
                    # A match or an unreadable source both prevent splitting.
                    if (( scan_status != 1 )); then status=1; break; fi
                done
            } < "${metadata}" || status=1
        fi
    fi
    if batched_race_cancel_requested; then return 125; fi
    if (( status == 0 )); then
        if [[ -n "${prebuilt_base}" ]]; then
            [[ -x "${binary}" ]] || status=1
        else
            env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
                go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" ${GO_TEST_BINARY_FLAGS} \
                -short -tags "${TAGS}" -p 1 -c -o "${binary}" "${package}" >&2 || status=$?
        fi
    fi
    if batched_race_cancel_requested; then return 125; fi
    if (( status == 0 )); then
        deadline=$(( $(date +%s) + 10#${UT_TIMEOUT} * 60 ))
        run_race_inventory_with_deadline "${directory}" "${binary}" "${inventory}" "${deadline}" || status=$?
    fi
    local partition_layout=""
    if (( status == 0 )); then
        partition_race_batches "${inventory}" "${package}" "${batches}" "${parallel}" "${prebuilt_scope}" || status=$?
    fi
    if batched_race_cancel_requested; then return 125; fi
    if (( status == 124 || status == 125 )); then
        if (( status == 124 )); then
            logger "ERR" "${package} batching discovery exhausted its shared timeout" >&2
            if [[ -n "${prebuilt_scope}" && -n "${UT_POOLED_BATCHED_PACKAGES}" ]]; then
                # The pool also owns batched packages that must not fall back
                # to one whole-package process. Record only this package as
                # expired; the dispatcher reports it without starting it.
                rm -f "${metadata}" "${inventory}"
                primary_job=expired
                status=0
            elif [[ -n "${prebuilt_scope}" ]]; then
                # The dispatcher reports the expired package without starting
                # it, while preserving the independent packages' deadlines.
                rm -f "${metadata}" "${inventory}"
                status=0
                MO_TEST_CLUSTER_ADMISSION_POOL_SIZE="${parallel}" GOMAXPROCS="${child_go_budget}" \
                    run_prebuilt_embedded_tests "${prebuilt_scope}" "${prebuilt_base}" "${dispatch_hard_timeout}" \
                        "${package}" "${deadline}" || status=$?
                if (( status == 125 )) || batched_race_cancel_requested; then return 125; fi
                return 124
            else
                rm -f "${metadata}" "${inventory}" "${binary}"
            fi
        else
            logger "ERR" "${package} batching discovery canceled or could not establish drainage; refusing fallback" >&2
            logger "ERR" "retaining ${package} discovery diagnostics: ${metadata} ${inventory} ${binary}" >&2
        fi
        if [[ "${primary_job}" != expired ]]; then return "${status}"; fi
    fi
    if (( status != 0 )) && [[ -n "${prebuilt_scope}" && -n "${UT_POOLED_BATCHED_PACKAGES}" ]]; then
        # No test has run. Pool only this package as one complete job; the
        # batched packages keep their batches in the same pool.
        rm -f "${metadata}" "${inventory}"
        logger "WRN" "${package} batching unavailable; pool the complete package as one job" >&2
        primary_job=whole
        status=0
    fi
    if (( status != 0 )); then
        if (( deadline != 0 )); then
            remaining=$((deadline - $(date +%s)))
            if (( remaining <= 0 )); then
                logger "ERR" "${package} batching preparation exhausted its shared timeout; refusing a fresh fallback" >&2
                rm -f "${binary}"
                return 124
            fi
            fallback_timeout=${remaining}
        else
            fallback_timeout=$((10#${UT_TIMEOUT} * 60))
        fi
        if batched_race_cancel_requested; then return 125; fi
        if [[ -n "${prebuilt_scope}" ]]; then
            # No test has run. Keep the prebuilt package binaries and run the
            # complete ordinary pool if upgrade discovery or partitioning fails.
            rm -f "${metadata}" "${inventory}"
            logger "WRN" "${package} batching unavailable; run the complete prebuilt package pool" >&2
            MO_TEST_CLUSTER_ADMISSION_POOL_SIZE="${parallel}" GOMAXPROCS="${child_go_budget}" \
                run_prebuilt_embedded_tests "${prebuilt_scope}" "${prebuilt_base}" "${dispatch_hard_timeout}" \
                    "${package}" "${deadline}"
            return $?
        fi
        if batched_race_cancel_requested; then return 125; fi
        # No batch has executed and discovery is finished. Do not retain a
        # large prebuilt binary while the complete fallback links another one.
        rm -f "${metadata}" "${inventory}" "${binary}"
        if batched_race_cancel_requested; then return 125; fi
        logger "WRN" "${package} batching preparation unavailable; run the ordinary command with ${fallback_timeout}s remaining" >&2
        status=0
        run_batched_race_fallback "${package}" "${fallback_timeout}" || status=$?
        return "${status}"
    fi
    if [[ -n "${prebuilt_scope}" ]]; then
        local selected selected_dir selected_import selected_index=0
        local pooled_unknown pooled_profile pooled_spec_batches pooled_spec_contract
        while IFS= read -r selected; do
            [[ -n "${selected}" ]] || continue
            if ! IFS=$'\t' read -r selected_dir selected_import < "${prebuilt_base}.package.${selected_index}.meta" ||
                [[ -z "${selected_dir}" || "${selected_import}" != "${selected}" || ! -x "${prebuilt_base}.package.${selected_index}.test" ]]; then
                return 1
            fi
            if [[ "${selected}" == "${package}" && "${primary_job}" != batches ]]; then
                race_packages+=("${selected_import}")
                race_dirs+=("${selected_dir}")
                race_binaries+=("${prebuilt_base}.package.${selected_index}.test")
                race_patterns+=('.*')
                if [[ "${primary_job}" == expired ]]; then race_deadlines+=("${deadline}"); else race_deadlines+=(0); fi
                pooled_profile=$(pooled_package_profile_cost "${selected}")
                race_costs+=($(( ${pooled_profile%%$'\t'*} + UT_POOL_JOB_OVERHEAD_MS )))
            elif [[ "${selected}" == "${package}" ]]; then
                for (( index=0; index<batches; index++ )); do
                    (( shard_counts[index] > 0 )) || continue
                    race_packages+=("${import_path}")
                    race_dirs+=("${directory}")
                    race_binaries+=("${binary}")
                    race_patterns+=("${shard_patterns[index]}")
                    # The cost order can queue these batches behind most of
                    # the pool. Like every other pooled job, each batch gets
                    # the full timeout from its own start; a deadline taken at
                    # discovery expired them unstarted (run 49747562893).
                    race_deadlines+=(0)
                    pooled_unknown=${shard_unknown[index]:-0}
                    if [[ "${partition_layout}" != cost-lpt ]]; then pooled_unknown=${shard_counts[index]}; fi
                    race_costs+=($(( ${shard_costs[index]:-0} + pooled_unknown * UT_POOL_UNKNOWN_ROOT_MS + UT_POOL_JOB_OVERHEAD_MS )))
                done
            elif pooled_batched_spec "${selected}"; then
                append_pooled_package_jobs "${selected}" "${prebuilt_base}.package.${selected_index}.test" \
                    "${selected_dir}" "${pooled_spec_batches}" "${parallel}" "${pooled_spec_contract}" || return $?
            else
                race_packages+=("${selected_import}")
                race_dirs+=("${selected_dir}")
                race_binaries+=("${prebuilt_base}.package.${selected_index}.test")
                race_patterns+=('.*')
                race_deadlines+=(0)
                pooled_profile=$(pooled_package_profile_cost "${selected}")
                race_costs+=($(( ${pooled_profile%%$'\t'*} + UT_POOL_JOB_OVERHEAD_MS )))
            fi
            selected_index=$((selected_index + 1))
        done <<< "${prebuilt_scope}"
        split_pooled_jobs_by_race_need "${pool_rotation:-}" || return 1
        if [[ -n "${UT_POOLED_BATCHED_PACKAGES}" ]]; then
            # Batched packages share this pool: start the longest jobs first.
            order_pooled_jobs_by_cost || return 1
        fi
    else
        for (( index=0; index<batches; index++ )); do
            (( shard_counts[index] > 0 )) || continue
            race_packages+=("${import_path}")
            race_dirs+=("${directory}")
            race_binaries+=("${binary}")
            race_patterns+=("${shard_patterns[index]}")
            race_deadlines+=("${deadline}")
        done
    fi
    # LPT seeds batches with the most expensive roots first. Applying the
    # round-robin hints again can push a newly measured long test to the tail.
    # It reorders patterns only, so every job must share one command.
    if [[ -z "${prebuilt_scope}" && "${package}" == github.com/matrixorigin/matrixone/pkg/embed &&
          ${#race_skips[@]} == 0 &&
          "${batches}" == 8 && "${parallel}" == 4 &&
          ( "${partition_layout}" != cost-lpt || "${profiled_count}" == 0 ) ]]; then
        # All command fields except the root filter are identical in this pool.
        prioritize_slow_embed_batches
    fi
    # Execution alone owns the smaller CPU and cluster-admission budget.
    # Compilation, inventory and the caller retain their ordinary CPU budget.
    if [[ -n "${child_go_budget}" ]]; then
        local GOMAXPROCS=${child_go_budget}
        export GOMAXPROCS
    fi
    if [[ -n "${UT_POOLED_BATCHED_PACKAGES}" && -z "${GOGC+x}" ]]; then
        local GOGC=${UT_EMBEDDED_POOL_GOGC}
        export GOGC
    fi
    if [[ "${primary_job}" == batches ]]; then
        local profile_summary=""
        if [[ "${partition_layout}" == cost-lpt ]]; then
            profile_summary=", profiled=${profiled_count}/${test_count}"
        fi
        logger "INF" "Run ${batches} ${package} batches with bounded parallelism ${parallel} and ${partition_layout} partition (roots=${test_count}, partition_counts=${shard_counts[*]} before priority ordering${profile_summary})" >&2
    fi
    if batched_race_cancel_requested; then return 125; fi
    status=0
    MO_TEST_CLUSTER_ADMISSION_POOL_SIZE="${parallel}" \
        run_prebuilt_race_commands "${CURRENT_UT_COMMAND_STAGE:-serial}" "${PREBUILT_RACE_REPORT}" \
            "${parallel}" "${dispatch_hard_timeout}" || status=$?
    if (( status != 125 )) && ! batched_race_cancel_requested; then
        rm -f "${metadata}" "${inventory}"
    fi
    if [[ "${primary_job}" == expired ]] && (( status != 125 )); then return 124; fi
    return "${status}"
}

function batched_embedded_package(){
    case "$1" in
        github.com/matrixorigin/matrixone/pkg/embed|\
        github.com/matrixorigin/matrixone/pkg/tests/issues|\
        github.com/matrixorigin/matrixone/pkg/tests/dml|\
        github.com/matrixorigin/matrixone/pkg/tests/issues/isolated|\
        github.com/matrixorigin/matrixone/pkg/tests/sqlintegration)
            return 0 ;;
        *) return 1 ;;
    esac
}

# Owners without a measured concurrency policy run alone. Keep their
# whole-package rotation independent of admission to the shared pool.
function serial_cluster_package(){
    ! batched_embedded_package "$1" && prebuilt_race_package_is_high_footprint "$1"
}

function run_embedded_tests(){
    ut_drain_failed && return 125
    local package_scope=$1
    local prebuild_status=1
    local test_status=0
    local report_base="${CLUSTER_PREBUILD_REPORT}"
    local prebuild_scope=${package_scope} pooled_ordinary=0
    local hard_timeout_seconds=0
    local package_dir=""
    local package_import=""
    local ordinary_scope=${package_scope} package package_status=0 main_contract package_batches
    local upgrade_package=github.com/matrixorigin/matrixone/pkg/tests/upgrade
    local multicn_package=github.com/matrixorigin/matrixone/pkg/tests/sqlintegration/multicn
    local -a batched_packages=()
    local build_scope="" primary_binary="" serial_tail_scope="" pooled_batched_specs=""
    local primary="" primary_batches=4 primary_contract=independent pool_rotation=""
    local -a dirs=() dir_roots=()
    if [[ "${UT_EMBEDDED_BATCHES}" == 4 ]]; then
        for package in ${package_scope}; do
            if batched_embedded_package "${package}"; then batched_packages+=("${package}"); fi
        done
        if (( ${#batched_packages[@]} > 0 )); then
            ordinary_scope=$(remove_packages_from_scope "${ordinary_scope}" "${batched_packages[@]}")
        fi
    fi

    if [[ -n "${CLUSTER_PREBUILD_JOB_PID}" ]]; then
        finish_embedded_prebuild
        prebuild_status=$?
        if (( prebuild_status == 125 )); then return 125; fi
    elif [[ "${OSTYPE_PREFIX}" == linux && "${UT_PARALLEL}" == 8 &&
            "${UT_EMBEDDED_BATCHES}" == 4 && "${UT_EMBEDDED_PACKAGE_PARALLEL}" == 4 ]] &&
        { [[ -n "${full_cluster_scope:-}" ]] ||
            (grep -Fxq "${upgrade_package}" <<< "${ordinary_scope}" &&
             grep -Fxq "${multicn_package}" <<< "${ordinary_scope}"); }; then
        local pool_safe=1 effective_go_flags pooled_scope=""
        # An unclassified owner runs alone after the pool. It must not take
        # the measured packages out of the pool with it: that serialised the
        # whole wave and roughly doubled it when one new package appeared.
        for package in ${ordinary_scope}; do
            if prebuilt_race_package_is_high_footprint "${package}"; then
                serial_tail_scope+="${serial_tail_scope:+$'\n'}${package}"
            else
                pooled_scope+="${pooled_scope:+$'\n'}${package}"
            fi
        done
        if [[ -n "${serial_tail_scope}" ]]; then
            logger "WRN" "unclassified embedded-cluster packages run serially after the pool; classify them in prebuilt_race_package_is_high_footprint: ${serial_tail_scope//$'\n'/ }"
        fi
        # Prebuilt binaries must not bypass caller-supplied Go selection flags.
        effective_go_flags=$(go env GOFLAGS 2>/dev/null) || pool_safe=0
        if [[ -n "${GOFLAGS:-}" || -n "${effective_go_flags:-}" ]]; then pool_safe=0; fi
        if (( ! pool_safe )); then serial_tail_scope=""; fi
        if (( pool_safe )); then
            # Keep multi-CN first when present. Partial pools never add
            # unrelated owners just to enable batching.
            prebuild_scope=${pooled_scope}
            if grep -Fxq "${multicn_package}" <<< "${pooled_scope}"; then
                prebuild_scope="${multicn_package}"$'\n'"$(remove_packages_from_scope "${pooled_scope}" "${multicn_package}")"
            fi
            if grep -Fxq "${upgrade_package}" <<< "${pooled_scope}"; then primary=${upgrade_package}; fi
            # Link the audited packages in the same bounded wave and dispatch
            # their batches in the same pool, longest first. Sequential
            # package phases each ended with a tail of idle slots.
            build_scope=${prebuild_scope}
            for package in ${batched_packages[@]+"${batched_packages[@]}"}; do
                build_scope+="${build_scope:+$'\n'}${package}"
                package_batches=4
                # Shorter process generations reduce retained race-test memory.
                if [[ "${package}" == github.com/matrixorigin/matrixone/pkg/embed ||
                      "${package}" == github.com/matrixorigin/matrixone/pkg/tests/issues ]]; then
                    package_batches=8
                fi
                main_contract=independent
                if [[ "${package}" == github.com/matrixorigin/matrixone/pkg/tests/sqlintegration ]]; then
                    main_contract=cleanup-only
                fi
                # A partial pool need not contain upgrade. Any audited
                # batched member can own initial inventory discovery.
                if [[ -z "${primary}" ]]; then
                    primary=${package}
                    primary_batches=${package_batches}
                    primary_contract=${main_contract}
                fi
                pooled_batched_specs+="${pooled_batched_specs:+$'\n'}${package} ${package_batches} ${main_contract}"
            done
            # Compute the same buckets as the complete pool before linking.
            # Keep this plan local to the pool, including during engine overlap.
            if [[ -n "${full_cluster_scope:-}" && -n "${build_scope}" && "${UT_RACE_SCOPE}" == rotate ]]; then
                for package in ${full_cluster_scope}; do
                    if ! serial_cluster_package "${package}"; then
                        dirs+=("${BUILD_WKSP}/${package#github.com/matrixorigin/matrixone/}")
                    fi
                done
                pool_rotation=all
                if (( ${#dirs[@]} > 0 )) && classify_race_roots; then pool_rotation=planned; fi
            fi
            start_embedded_prebuild "${build_scope}" 2 || return $?
            # run_tests owns the engine variables; this runs only from there.
            if [[ -n "${CLUSTER_PREBUILD_JOB_PID}" && "${UT_ENGINE_DURING_PREBUILD}" == 1 &&
                  "${shard_engine:-0}" == 1 && "${ENGINE_STAGE_DONE}" == 0 ]] &&
                should_run_ut_stage heavy; then
                logger "INF" "Run the engine race wave while embedded binaries link"
                run_engine_stage "${engine_package}" "${engine_race_parallel}" || return 125
            fi
            if [[ -n "${CLUSTER_PREBUILD_JOB_PID}" ]]; then
                pooled_ordinary=1
                prebuild_scope=${build_scope}
                finish_embedded_prebuild
                prebuild_status=$?
                if (( prebuild_status == 125 )); then return 125; fi
                report_base=${CLUSTER_PREBUILD_REPORT}
            fi
        fi
    fi
    if (( prebuild_status == 0 )) && [[ -n "${report_base}" ]]; then
        local package=""
        local package_index=0
        if ! [[ "${UT_TIMEOUT}" =~ ^[1-9][0-9]*$ ]] ||
            ! [[ "${UT_EMBEDDED_HARD_TIMEOUT_SECONDS}" =~ ^[0-9]+$ ]]; then
            logger "WRN" "invalid embedded timeout configuration; use the authoritative complete-scope go test"
            prebuild_status=1
        elif (( UT_EMBEDDED_HARD_TIMEOUT_SECONDS > 0 )); then
            hard_timeout_seconds=${UT_EMBEDDED_HARD_TIMEOUT_SECONDS}
        else
            hard_timeout_seconds=$((10#${UT_TIMEOUT} * 60 + 120))
        fi
        while IFS= read -r package; do
            (( prebuild_status == 0 )) || break
            [[ -n "${package}" ]] || continue
            if [[ ! -x "${report_base}.package.${package_index}.test" ]]; then
                logger "WRN" "embedded prebuild did not publish a binary for ${package}"
                prebuild_status=1
                break
            fi
            if ! go list "${GO_LIST_FLAGS[@]}" -race -tags "${TAGS}" \
                -f '{{.Dir}}{{"\t"}}{{.ImportPath}}' "${package}" \
                > "${report_base}.package.${package_index}.meta" ||
                ! IFS=$'\t' read -r package_dir package_import \
                < "${report_base}.package.${package_index}.meta" ||
                [[ -z "${package_dir}" || "${package_import}" != "${package}" ]] ||
                [[ "${pool_rotation}" == planned && ! "${package_dir}" -ef "${BUILD_WKSP}/${package#github.com/matrixorigin/matrixone/}" ]]; then
                logger "WRN" "embedded prebuild metadata validation failed for ${package}; use go test"
                prebuild_status=1
                break
            fi
            if [[ "${package}" == "${primary}" ]]; then
                primary_binary="${report_base}.package.${package_index}.test"
            fi
            package_index=$((package_index + 1))
        done <<< "${prebuild_scope}"
    fi
    if (( prebuild_status == 0 )) && [[ -n "${report_base}" ]]; then
        PREBUILT_RACE_REPORT="${G_WKSP}/${G_TS}-embedded-race-report.out"
        if (( pooled_ordinary )) && [[ -n "${primary}" ]]; then
            UT_POOLED_BATCHED_PACKAGES=${pooled_batched_specs}
            run_ut_command embedded "pooled embedded-cluster race-test packages" \
                run_race_test_batches "${primary}" "${primary_binary}" "${primary_batches}" "${UT_EMBEDDED_POOL_PARALLEL}" 2 "${primary_contract}" "${prebuild_scope}" "${report_base}" "${hard_timeout_seconds}"
            test_status=$?
            UT_POOLED_BATCHED_PACKAGES=""
            (exit "${test_status}")
        else
            logger "INF" "Run embedded-cluster race-test packages from prebuilt binaries"
            run_ut_command embedded "prebuilt embedded-cluster race-test packages" \
                run_prebuilt_embedded_tests "${prebuild_scope}" "${report_base}" "${hard_timeout_seconds}"
        fi
        test_status=$?
        if (( test_status == 125 )); then return 125; fi
        consume_race_report PREBUILT_RACE_REPORT || test_status=1
        [[ -z "${PREBUILT_RACE_REPORT}" ]] || return 1
        if (( ! pooled_ordinary )); then
            cleanup_embedded_prebuild || return 1
            return "${test_status}"
        fi
        # Only a dispatched pool consumes the batched owners. Preparation
        # failures still need the original list for standalone execution.
        batched_packages=()
        ordinary_scope=${serial_tail_scope}
    elif [[ -n "${report_base}" ]]; then
        logger "WRN" "embedded prebuild failed with status ${prebuild_status}; use the authoritative complete-scope go test"
        cleanup_embedded_prebuild || return 1
        report_base=""
    fi
    # Reuse Go's package scheduler and the existing cluster lease pool. Keep
    # the complete wave serial if any owner requires high-footprint exclusion,
    # including unknown packages and the unbatched rollback scopes.
    if [[ -n "${ordinary_scope}" ]]; then
        local ordinary_parallel=${UT_EMBEDDED_PACKAGE_PARALLEL}
        local -a ordinary_env=()
        for package in ${ordinary_scope}; do
            if prebuilt_race_package_is_high_footprint "${package}"; then
                ordinary_parallel=1
                break
            fi
        done
        if (( ordinary_parallel > 1 )); then
            ordinary_env=(MO_TEST_CLUSTER_ADMISSION_POOL_SIZE="${ordinary_parallel}" GOMAXPROCS=2)
            # The upgrade suite outlasts the other packages in this pool.
            # Give Go its link and test work first when it is in the inventory.
            if grep -Fxq "${upgrade_package}" <<< "${ordinary_scope}"; then
                ordinary_scope="${upgrade_package}"$'\n'"$(remove_packages_from_scope "${ordinary_scope}" "${upgrade_package}")"
            fi
        fi
        if [[ "${ordinary_scope}" == "${serial_tail_scope}" ]]; then
            run_ut_command embedded "embedded-cluster race-test packages" \
                go_test_race_rotated "${ordinary_scope}" -short -v -json -tags "${TAGS}" -p 1 -timeout "${UT_TIMEOUT}m"
        else
            run_ut_command embedded "embedded-cluster race-test packages" \
                env ${ordinary_env[@]+"${ordinary_env[@]}"} LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
                go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" -count=1 -short -v -json -tags "${TAGS}" \
                -p "${ordinary_parallel}" -timeout "${UT_TIMEOUT}m" ${ordinary_scope}
        fi
        package_status=$?
        if (( package_status == 125 )); then return 125; fi
        if (( package_status != 0 )); then test_status=${package_status}; fi
    fi
    for package in ${batched_packages[@]+"${batched_packages[@]}"}; do
        # Publish ownership only after the preceding command has joined. Its
        # nonempty report selects the parent's prebuilt-helper drain protocol.
        PREBUILT_RACE_REPORT="${G_WKSP}/${G_TS}-embedded-batched-race-report.out"
        if [[ -n "${report_base}" ]]; then
            PREBUILT_RACE_TEST_BINARY="${report_base}.package.${package_index}.test"
            package_index=$((package_index + 1))
        else
            PREBUILT_RACE_TEST_BINARY="${G_WKSP}/${G_TS}-embedded-batched-race.test"
        fi
        main_contract=independent
        if [[ "${package}" == github.com/matrixorigin/matrixone/pkg/tests/sqlintegration ]]; then
            main_contract=cleanup-only
        fi
        package_batches=4
        # Shorter process generations reduce retained race-test memory without
        # increasing the active cluster budget. Only this package/four-worker
        # policy has complete inventory, wall, CPU and anonymous-memory evidence.
        if [[ "${package}" == github.com/matrixorigin/matrixone/pkg/embed &&
              "${UT_EMBEDDED_PACKAGE_PARALLEL}" == 4 ]]; then
            package_batches=8
        fi
        run_ut_command embedded "batched embedded-cluster race-test package ${package}" \
            run_race_test_batches "${package}" "${PREBUILT_RACE_TEST_BINARY}" "${package_batches}" "${UT_EMBEDDED_PACKAGE_PARALLEL}" 2 "${main_contract}" "" "${report_base}"
        package_status=$?
        if (( package_status == 125 )); then return 125; fi
        consume_race_report PREBUILT_RACE_REPORT PREBUILT_RACE_TEST_BINARY || return $?
        # A no-source consume deliberately preserves ownership for diagnosis.
        # Do not reuse those paths for the next package.
        [[ -z "${PREBUILT_RACE_REPORT}" && -z "${PREBUILT_RACE_TEST_BINARY}" ]] || return 1
        if (( package_status != 0 )); then test_status=1; fi
    done
    if [[ -n "${report_base}" ]]; then cleanup_embedded_prebuild || return 1; fi
    return "${test_status}"
}

function default_heavy_race_parallel(){
    # Only these overlap profiles have joined-wall and resource evidence. Both
    # leave two slots to the resource-heavy packages. Four plan processes
    # (about 1 GiB each) split 5,800 small roots whose largest takes under 30s;
    # with two, plan was the end-of-job tail at about three busy cores.
    if [[ "${OSTYPE_PREFIX}" == linux && "${UT_PARALLEL}" == 8 &&
          "${UT_OVERLAP_PLAN}" == 1 && "${PLAN_RACE_PARALLEL}" == 2 &&
          "${PLAN_RACE_SHARDS}" == 2 ]]; then
        printf '%s\n' 4
    elif [[ "${OSTYPE_PREFIX}" == linux && "${UT_PARALLEL}" == 8 &&
          "${UT_OVERLAP_PLAN}" == 1 && "${PLAN_RACE_PARALLEL}" == 4 &&
          "${PLAN_RACE_SHARDS}" == 4 ]]; then
        printf '%s\n' 6
    else
        printf '%s\n' 3
    fi
}

# cgo records CGO_LDFLAGS as linker directives, so every externally linked
# test binary uses gold. Go picks CC or CXX as the external linker; enable gold
# only when both accept it, so a host without gold keeps its default linker.
function enable_gold_linker(){
    [[ "${UT_GOLD_LINKER}" == 1 && " ${CGO_LDFLAGS} " != *' -fuse-ld='* ]] || return 0
    local probe_dir="" compiler="" status=0
    probe_dir=$(mktemp -d) || return 0
    printf 'int main(void) { return 0; }\n' > "${probe_dir}/probe.c"
    for compiler in "${CC:-cc}" "${CXX:-c++}"; do
        if ! "${compiler}" -fuse-ld=gold -x c "${probe_dir}/probe.c" \
            -o "${probe_dir}/probe" > /dev/null 2>&1; then
            status=1
            break
        fi
    done
    rm -rf "${probe_dir}"
    if (( status == 0 )); then
        CGO_LDFLAGS="${CGO_LDFLAGS} -fuse-ld=gold"
        logger "INF" "Link test binaries with gold"
    else
        logger "INF" "gold linker unavailable; keep the default linker"
    fi
}

# engine/test is dominated by serial fixture lifecycles inside one process.
# Build it once and split every discovered top-level test across fresh race
# processes. Run the complete engine wave before any resource-heavy package or
# embedded cluster starts: those lifecycles can otherwise delay the engine's
# ISCP progress and make watermark assertions depend on which runner process
# gets CPU first. Sets ENGINE_STAGE_STATUS; returns 125 only when draining.
function run_engine_stage(){
    local engine_package=$1
    local engine_race_parallel=$2
    local stage_status=0
    local report_status=0

    ENGINE_STAGE_DONE=1
    ENGINE_RACE_TEST_BINARY="${G_WKSP}/${G_TS}-engine-race.test"
    ENGINE_RACE_REPORT="${G_WKSP}/${G_TS}-engine-race-report.out"
    ENGINE_RACE_REPORT_READY="${ENGINE_RACE_REPORT}.ready"

    # Keep the helper in its own process group for cancellation, but wait for
    # it before admitting cluster or resource-heavy work. A failed engine still
    # releases the runner: all stages run and its status remains authoritative.
    start_engine_race "${engine_package}" "${engine_race_parallel}"
    join_ut_owner ENGINE_RACE_JOB_PID ENGINE_RACE_DRAIN_FAILED
    stage_status=$?
    if ut_drain_failed; then ENGINE_STAGE_STATUS=1; return 125; fi
    consume_engine_race_report
    report_status=$?
    if (( report_status != 0 )); then
        # A report transfer failure is a failed UT stage, even if all test
        # processes themselves exited successfully. The source is intentionally
        # retained for diagnostics.
        stage_status=1
    fi
    ENGINE_STAGE_STATUS=${stage_status}
    return 0
}

function prepare_ut_dependencies(){
    local selected=${1:-} skip_native=${2:-0} smoke=1
    prepare_ut_python "${selected}" || return 1
    # Only an accepted incremental plan can waive the independent wrapper
    # check. Native inputs, the wrapper itself and unknown changes run full.
    if [[ -n "${selected}" && "${MO_CL_CUDA:-0}" != 1 ]] &&
        ! grep -Fqx 'github.com/matrixorigin/matrixone/pkg/vectorindex/usearchex' <<< "${selected}"; then
        smoke=0
        if (( skip_native )); then
            # Do not inject the project's link flags into runtime/cgo or net.
            CGO_CFLAGS=""
            CGO_LDFLAGS=""
            logger "INF" "Selected tests need no MatrixOne native libraries"
            return 0
        fi
    fi
    mark_ut_stage "build" "native CGo prerequisites" start
    prepare_ut_native
    local cgo_status=$?
    mark_ut_stage "build" "native CGo prerequisites" finish "${cgo_status}"
    if (( cgo_status != 0 )); then
        return 1
    fi

    # Link a CGo package and run its search through the XCall SDK with the
    # same deterministic CPU wrapper documented for local development. This
    # catches drift between the native build and the wrapper before the full
    # UT matrix obscures it among unrelated package output. GPU builds have a
    # separate, explicit CUDA/cuVS link contract.
    if [[ "${MO_CL_CUDA:-0}" != "1" ]] && (( smoke )); then
        logger "INF" "Smoke test the deterministic CGo test wrapper"
        mark_ut_stage "build" "CGo wrapper smoke test" start
        if ! .agents/skills/mo-dev/scripts/mo-cgo-test \
            -count=1 -timeout=120s ./pkg/vectorindex/usearchex; then
            logger "ERR" "Deterministic CGo test wrapper smoke failed"
            mark_ut_stage "build" "CGo wrapper smoke test" finish 1
            return 1
        fi
        mark_ut_stage "build" "CGo wrapper smoke test" finish 0
    fi
    return 0
}

function prepare_ut_python(){
    # The light stage runs the Python adapter tests. The embedded stage runs
    # pkg/tests/upgrade, including worker-backed SQL tests.
    if [[ -n "${1:-}" ]] && ! grep -Eq '/pkg/(udf/python|tests/upgrade)$' <<< "$1"; then
        return 0
    fi
    if should_run_ut_stage light || should_run_ut_stage embedded; then
        mark_ut_stage "prepare" "prepare Python UDF dependencies" start
        prepare_python_udf_dependencies
        local python_udf_dependency_status=$?
        mark_ut_stage "prepare" "prepare Python UDF dependencies" finish "${python_udf_dependency_status}"
        if (( python_udf_dependency_status != 0 )); then
            return 1
        fi
    else
        logger "INF" "Skip Python UDF dependency preparation for UT_SHARD=${UT_SHARD}"
    fi
    return 0
}

function incremental_ut_base(){
    [[ "${UT_SHARD}" == all && "${UT_NIGHTLY}" == 0 && -n "${UT_MERGE_BASE}" ]] || return 0
    case "${UT_INCREMENTAL}" in
        auto) [[ -n "${GITHUB_EVENT_PATH:-}" && -z "${UT_RACE_TOUCHED_BASE}" &&
                 "${GITHUB_EVENT_NAME:-}" == pull_request* ]] || return 0 ;;
        1) ;;
        *) return 0 ;;
    esac
    printf '%s\n' "${UT_MERGE_BASE}"
}

# Restrict the already validated partition atomically, before any warmup.
function restrict_ut_packages(){
    local selected=${affected_scope} group i
    [[ -n "${selected}" ]] || return 0
    local -a groups=() names=(light_test_scope hnsw_package serial_test_scope cluster_test_scope
                              resource_heavy_test_scope engine_test_scope plan_package)
    for group in "${names[@]}"; do
        groups+=("$(grep -Fxf <(printf '%s\n' "${selected}") <<< "${!group}")")
    done
    if ! validate_complete_partition "incremental UT package" "${selected}" "${groups[@]}"; then
        # A test-only graph may omit unrelated cluster owners. Never
        # expand that graph into a full run on a broken partition.
        if [[ "${tests_only:-0}" == 1 ]]; then
            logger "ERR" "Inconsistent test-only partition"
            return 1
        fi
        affected_scope=""
        logger "WRN" "Incremental scope mismatch; keep the full UT plan"
        return 0
    fi
    logger "INF" "Incremental UT since ${UT_MERGE_BASE}: $(grep -c . <<< "${selected}") of $(grep -c . <<< "${test_scope}") packages"
    printf '%s\n' "${selected}" > "${UT_DIAGNOSTIC_DIR}/ut-packages.txt"
    # Preserve root bucket membership even when pruning whole packages.
    full_cluster_scope=${cluster_test_scope}
    if [[ "${UT_POOL_ISSUES}" == 1 && "${UT_ISSUES_BATCHES}" == 8 ]]; then
        full_cluster_scope+=$'\n'"${serial_test_scope}"
    fi
    for (( i=0; i<${#groups[@]}; i++ )); do
        printf -v "${names[i]}" '%s' "${groups[i]}"
    done
    test_scope=${selected}
    if [[ -z "${engine_test_scope}" ]]; then shard_engine=0; fi
}

function run_tests(){
    if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
    cd $BUILD_WKSP
    enable_gold_linker
    horiz_rule
    echo "#  BUILD WORKSPACE: $BUILD_WKSP"
    echo "#  SKIPPED TEST:    $SKIP_TESTS"
    echo "#  UT REPORT:       $UT_REPORT"
    echo "#  COVERAGE REPORT: $CODE_COVERAGE"
    echo "#  UT TIMEOUT:      $UT_TIMEOUT"
    echo "#  UT HARD TIMEOUT: $UT_HARD_TIMEOUT"
    echo "#  UT PARALLEL:     $UT_PARALLEL"
    echo "#  LIGHT PARALLEL:  $UT_LIGHT_PARALLEL"
    echo "#  LINK PARALLEL:   $UT_LINK_PARALLEL"
    echo "#  UT SHARD:        $UT_SHARD"
    echo "#  EMBEDDED PREBUILD: $UT_PREBUILD_EMBEDDED"
    echo "#  EMBEDDED BATCHES: $UT_EMBEDDED_BATCHES"
    echo "#  EMBEDDED PACKAGE PARALLEL: $UT_EMBEDDED_PACKAGE_PARALLEL"
    echo "#  NIGHTLY:         $UT_NIGHTLY"
    echo "#  INCREMENTAL:     $UT_INCREMENTAL"
    echo "#  RACE SCOPE: $UT_RACE_SCOPE (rotation 1/$UT_RACE_ROTATION, touched tests $UT_RACE_TOUCHED, no-race cost divisor $UT_NORACE_COST_DIVISOR)"
    echo "#  PLAN OVERLAP:    $UT_OVERLAP_PLAN"
    echo "#  LIGHT OVERLAP:   $UT_OVERLAP_LIGHT (parallel $UT_OVERLAP_LIGHT_PARALLEL)"
    echo "#  HELPER TERM GRACE: $UT_HELPER_TERM_GRACE_TICKS ticks"
    echo "#  CLUSTER ADMISSION: process lifecycle"
    echo "#  UT CHECKPOINT:   $UT_CHECKPOINT"
    echo "#  UT STDERR:       $UT_STDERR"
    echo "#  HEAVY/PLAN UT:   ${HEAVY_RACE_PARALLEL:-$(default_heavy_race_parallel)} total package slots"
    horiz_rule
    # Before any stage asks racyroots which tests run under -race.
    prepare_race_touched_diff
    mark_ut_stage "routing" "validate shard and package partition" start

    if ! list_ut_shard_stages "${UT_SHARD}" >/dev/null; then
        logger "ERR" "UT_SHARD must be all, light, issues, embedded, or heavy-plan; got '${UT_SHARD}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if ! validate_complete_partition \
        "UT stage" \
        "$(list_ut_shard_stages all)" \
        "$(list_ut_shard_stages light)" \
        "$(list_ut_shard_stages issues)" \
        "$(list_ut_shard_stages embedded)" \
        "$(list_ut_shard_stages heavy-plan)"; then
        logger "ERR" "Race-UT shard stages are not a complete disjoint partition"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if [[ "${SKIP_TESTS}" == "race" && "${UT_SHARD}" != "all" ]]; then
        logger "ERR" "split UT shards require race mode; got SKIP_TESTS=race with UT_SHARD=${UT_SHARD}"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if ! [[ "${UT_PREBUILD_EMBEDDED}" =~ ^[01]$ ]]; then
        logger "ERR" "UT_PREBUILD_EMBEDDED must be 0 or 1, got '${UT_PREBUILD_EMBEDDED}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if ! [[ "${UT_OVERLAP_PLAN}" =~ ^[01]$ ]]; then
        logger "ERR" "UT_OVERLAP_PLAN must be 0 or 1, got '${UT_OVERLAP_PLAN}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if ! [[ "${UT_OVERLAP_LIGHT}" =~ ^[01]$ ]]; then
        logger "ERR" "UT_OVERLAP_LIGHT must be 0 or 1, got '${UT_OVERLAP_LIGHT}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if ! [[ "${UT_OVERLAP_LIGHT_PARALLEL}" =~ ^[1-9][0-9]*$ ]] ||
        (( UT_OVERLAP_LIGHT_PARALLEL > 64 )); then
        logger "ERR" "UT_OVERLAP_LIGHT_PARALLEL must be an integer from 1 through 64, got '${UT_OVERLAP_LIGHT_PARALLEL}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if ! [[ "${UT_HELPER_TERM_GRACE_TICKS}" =~ ^[0-9]+$ ]] ||
        (( UT_HELPER_TERM_GRACE_TICKS < 41 || UT_HELPER_TERM_GRACE_TICKS > 240 )); then
        logger "ERR" "UT_HELPER_TERM_GRACE_TICKS must be between 41 and 240, got '${UT_HELPER_TERM_GRACE_TICKS}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if ! [[ "${UT_TIMEOUT}" =~ ^[1-9][0-9]*$ ]] ||
        [[ "${UT_ISSUES_BATCHES}" != 1 && "${UT_ISSUES_BATCHES}" != 4 && "${UT_ISSUES_BATCHES}" != 8 ]]; then
        logger "ERR" "race batching requires UT_ISSUES_BATCHES=1|4|8"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if [[ "${UT_ISSUES_BATCH_PARALLEL}" != 1 && "${UT_ISSUES_BATCH_PARALLEL}" != 2 &&
          "${UT_ISSUES_BATCH_PARALLEL}" != 3 && "${UT_ISSUES_BATCH_PARALLEL}" != 4 ]] ||
        [[ "${UT_ISSUES_BATCHES}" == 1 && "${UT_ISSUES_BATCH_PARALLEL}" != 1 ]]; then
        logger "ERR" "UT_ISSUES_BATCH_PARALLEL must be 1..4 and no greater than UT_ISSUES_BATCHES (1 requires parallel=1), got '${UT_ISSUES_BATCH_PARALLEL}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if [[ "${UT_EMBEDDED_BATCHES}" != 1 && "${UT_EMBEDDED_BATCHES}" != 4 ]]; then
        logger "ERR" "UT_EMBEDDED_BATCHES must be 1|4, got '${UT_EMBEDDED_BATCHES}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    if [[ "${UT_EMBEDDED_PACKAGE_PARALLEL}" != 1 && "${UT_EMBEDDED_PACKAGE_PARALLEL}" != 2 &&
          "${UT_EMBEDDED_PACKAGE_PARALLEL}" != 3 && "${UT_EMBEDDED_PACKAGE_PARALLEL}" != 4 ]]; then
        logger "ERR" "UT_EMBEDDED_PACKAGE_PARALLEL must be 1..4, got '${UT_EMBEDDED_PACKAGE_PARALLEL}'"
        UT_TEST_STATUS=1
        mark_ut_stage "routing" "validate shard and package partition" finish 1
        return 0
    fi
    mark_ut_stage "routing" "validate shard and package partition" finish 0

    local test_scope skip_native=0 tests_only=0
    mark_ut_stage "discovery" "resolve UT package scope" start
    if ! test_scope=$(go list "${GO_LIST_FLAGS[@]}" ./...); then
        logger "ERR" "Failed to resolve the complete UT package scope"
        UT_TEST_STATUS=1
        mark_ut_stage "discovery" "resolve UT package scope" finish 1
        return 0
    fi
    mark_ut_stage "discovery" "resolve UT package scope" finish 0
    test_scope=$(printf '%s\n' "${test_scope}" | grep -v 'driver/aoe' | grep -v 'engine/aoe' | grep -v 'pkg/catalog')
    if [[ -z "${test_scope}" ]]; then
        logger "ERR" "The complete UT package scope is empty"
        UT_TEST_STATUS=1
        return 0
    fi
    if [[ $SKIP_TESTS == 'race' ]]; then
        prepare_ut_dependencies || { UT_TEST_STATUS=1; return 0; }
        logger "INF" "Run UT packages with parallelism ${UT_PARALLEL} and process-lifecycle cluster admission"
        run_ut_command "all" "all packages" env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" go test ${GO_MODULE_MODE} ${GO_TEST_VET_FLAGS} -count=1 -short -v -json -tags "${TAGS}" -p ${UT_PARALLEL} -timeout "${UT_TIMEOUT}m" $test_scope
        UT_TEST_STATUS=$?
    else
        logger "INF" "Run UT with race check"
        if ! configure_race_test_flags; then
            logger "ERR" "Unable to configure the race UT compiler flags"
            UT_TEST_STATUS=1
            return 0
        fi
        local plan_package
        local engine_package
        local hnsw_package
        local engine_test_scope
        local serial_test_scope
        local cluster_test_scope affected_scope="" full_cluster_scope=""
        local resource_heavy_test_scope
        local light_test_scope
        local package
        local package_status=0
        local light_status=0
        local hnsw_status=0
        local serial_status=0
        local cluster_status=0
        local resource_heavy_status=0
        local engine_status=0
        local plan_status=0
        local report_status=0
        local resource_heavy_parallel=1
        local engine_race_parallel=1
        local shard_engine=1
        local light_started=0
        local overlap_light=0
        local light_stage_parallel=${UT_LIGHT_PARALLEL}
        local light_parallel=${UT_OVERLAP_LIGHT_PARALLEL}

        if ! [[ "${UT_PARALLEL}" =~ ^[1-9][0-9]*$ ]]; then
            logger "ERR" "UT_PARALLEL must be a positive integer, got '${UT_PARALLEL}'"
            UT_TEST_STATUS=1
            return 0
        fi
        if ! [[ "${UT_LIGHT_PARALLEL}" =~ ^[1-9][0-9]*$ ]] ||
            (( UT_LIGHT_PARALLEL > 64 )); then
            logger "ERR" "UT_LIGHT_PARALLEL must be an integer from 1 through 64, got '${UT_LIGHT_PARALLEL}'"
            UT_TEST_STATUS=1
            return 0
        fi
        if (( light_stage_parallel > UT_PARALLEL )); then
            light_stage_parallel=${UT_PARALLEL}
            logger "INF" "Cap light race parallelism to UT_PARALLEL=${UT_PARALLEL}"
        fi
        if (( light_parallel > UT_PARALLEL )); then
            light_parallel=${UT_PARALLEL}
            logger "INF" "Cap overlapping light package parallelism to UT_PARALLEL=${UT_PARALLEL}"
        fi
        if (( light_parallel > light_stage_parallel )); then
            light_parallel=${light_stage_parallel}
            logger "INF" "Cap overlapping light package parallelism to UT_LIGHT_PARALLEL=${light_stage_parallel}"
        fi

        local heavy_race_default
        heavy_race_default=$(default_heavy_race_parallel)
        if ! [[ "${HEAVY_RACE_PARALLEL:-${heavy_race_default}}" =~ ^[1-9][0-9]*$ ]] ||
            (( ${HEAVY_RACE_PARALLEL:-${heavy_race_default}} > 64 )); then
            logger "ERR" "HEAVY_RACE_PARALLEL must be an integer from 1 through 64, got '${HEAVY_RACE_PARALLEL}'"
            UT_TEST_STATUS=1
            return 0
        fi
        engine_race_parallel=${ENGINE_RACE_SHARDS}
        if (( engine_race_parallel > UT_PARALLEL )); then
            engine_race_parallel=${UT_PARALLEL}
        fi
        if [[ -n "${HEAVY_RACE_PARALLEL}" ]] &&
            (( engine_race_parallel > HEAVY_RACE_PARALLEL )); then
            engine_race_parallel=${HEAVY_RACE_PARALLEL}
        fi
        local HEAVY_RACE_PARALLEL=${HEAVY_RACE_PARALLEL:-${heavy_race_default}}
        if ! plan_package=$(go list "${GO_LIST_FLAGS[@]}" ./pkg/sql/plan); then
            logger "ERR" "Failed to resolve ./pkg/sql/plan"
            UT_TEST_STATUS=1
            return 0
        fi
        if ! engine_package=$(go list "${GO_LIST_FLAGS[@]}" ./pkg/vm/engine/test); then
            logger "ERR" "Failed to resolve ./pkg/vm/engine/test"
            UT_TEST_STATUS=1
            return 0
        fi
        if ! hnsw_package=$(go list "${GO_LIST_FLAGS[@]}" ./pkg/vectorindex/hnsw); then
            logger "ERR" "Failed to resolve ./pkg/vectorindex/hnsw"
            UT_TEST_STATUS=1
            return 0
        fi

        # The main issues package keeps its shared base cluster alive for most
        # of the test process, so it retains an exclusive runner. The isolated
        # issues package has no shared base and safely belongs to the embedded
        # group: runner-wide admission still serializes each complete cluster
        # lifecycle. Former logservice/TAE members allocate independent ports
        # with collision retry and belong in the normal parallel scope.
        if ! serial_test_scope=$(go list "${GO_LIST_FLAGS[@]}" \
            ./pkg/tests/issues); then
            logger "ERR" "Failed to resolve serial race-test packages"
            UT_TEST_STATUS=1
            return 0
        fi

        # Derive cluster owners from each race test binary's complete dependency
        # graph. This also catches packages that start a cluster through a test
        # helper, without relying on an incomplete directory allowlist.
        mark_ut_stage discovery "resolve UT test dependencies" start
        if ! discover_ut_packages "$(incremental_ut_base)" ${test_scope}; then
            mark_ut_stage discovery "resolve UT test dependencies" finish 1
            logger "ERR" "Failed to discover embedded-cluster race-test packages"
            UT_TEST_STATUS=1
            return 0
        fi

        mark_ut_stage discovery "resolve UT test dependencies" finish 0
        # Group precedence is exclusive > embedded cluster > resource heavy >
        # light. Keep every package in exactly one group even when its test
        # dependencies evolve.
        cluster_test_scope=$(remove_packages_from_scope \
            "${cluster_test_scope}" \
            "${plan_package}" \
            "${hnsw_package}" \
            ${serial_test_scope})

        # Dependency-based group precedence remains authoritative. If this
        # package ever starts owning an embedded cluster, keep it in that
        # serialized lifecycle group instead of running it a second time here.
        if printf '%s\n%s\n' "${serial_test_scope}" "${cluster_test_scope}" |
            grep -Fxq "${engine_package}"; then
            shard_engine=0
            engine_test_scope=""
            logger "INF" "Keep ${engine_package} in its higher-precedence race-test group"
        else
            engine_test_scope="${engine_package}"
        fi

        # TAE db tests have the longest tail in the two-slot heavy/plan overlap.
        if ! resource_heavy_test_scope=$(go list "${GO_LIST_FLAGS[@]}" \
            ./pkg/vm/engine/tae/db/test \
            ./pkg/fileservice \
            ./pkg/sql/plan/function \
            ./pkg/backup); then
            logger "ERR" "Failed to resolve resource-heavy race-test packages"
            UT_TEST_STATUS=1
            return 0
        fi
        resource_heavy_test_scope=$(remove_packages_from_scope \
            "${resource_heavy_test_scope}" \
            "${plan_package}" \
            "${engine_package}" \
            "${hnsw_package}" \
            ${serial_test_scope} \
            ${cluster_test_scope})

        light_test_scope=$(remove_packages_from_scope \
            "${test_scope}" \
            "${plan_package}" \
            "${engine_package}" \
            "${hnsw_package}" \
            ${serial_test_scope} \
            ${cluster_test_scope} \
            ${resource_heavy_test_scope})

        if ! validate_complete_partition \
            "UT package" \
            "${test_scope}" \
            "${light_test_scope}" \
            "${hnsw_package}" \
            "${serial_test_scope}" \
            "${cluster_test_scope}" \
            "${resource_heavy_test_scope}" \
            "${engine_test_scope}" \
            "${plan_package}"; then
            logger "ERR" "Race-UT package groups are not a complete disjoint partition"
            UT_TEST_STATUS=1
            return 0
        fi
        light_test_scope=$(order_scope_by_cost "${light_test_scope}" "${UT_LIGHT_COST_PROFILE:-}")
        # Admission and race selection are independent. Include serial
        # cluster owners in the original whole-package rotation inventory.
        local -a serial_owners=()
        for package in ${cluster_test_scope}; do
            if serial_cluster_package "${package}"; then serial_owners+=("${package}"); fi
        done
        select_race_rotation_packages ${light_test_scope} "${hnsw_package}" ${resource_heavy_test_scope} \
            ${serial_owners[@]+"${serial_owners[@]}"}

        restrict_ut_packages || { UT_TEST_STATUS=1; return 0; }
        prepare_ut_dependencies "${affected_scope}" "${skip_native}" || { UT_TEST_STATUS=1; return 0; }

        if should_run_ut_stage light && [[ -n "${light_test_scope}" ]]; then
            if ! prepare_light_link_gate ${light_test_scope} ${hnsw_package}; then
                UT_TEST_STATUS=1
                return 0
            fi
        fi
        : > "${UT_REPORT}"
        # HNSW owns native worker pools inside its test binary. It must finish
        # before another race wave starts. When the bounded light/issues
        # overlap is eligible, run HNSW first, then let the low-budget light
        # helper overlap only the exclusive issues package.
        if (( UT_OVERLAP_LIGHT == 1 && UT_PARALLEL > 1 )) &&
            should_run_ut_stage light && should_run_ut_stage serial &&
            [[ -n "${light_test_scope}" && -n "${serial_test_scope}" ]]; then
            overlap_light=1
            if [[ -n "${hnsw_package}" ]] && should_run_ut_stage hnsw; then
                logger "INF" "Run HNSW race-test package with exclusive runner CPU before light/issues overlap"
                run_ut_command "hnsw" "HNSW race-test package" go_test_race_rotated "${hnsw_package}" -short -v -json -tags "${TAGS}" -p 1 -timeout "${UT_TIMEOUT}m"
                hnsw_status=$?
                if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
            fi
            logger "INF" "Start light race-test packages in background with parallelism ${light_parallel}; overlap only with exclusive issues"
            if start_light_race "${light_test_scope}" "${light_parallel}"; then
                light_started=1
            else
                # A launch failure must not silently remove the light group
                # from the authoritative suite. Fall back to the original
                # foreground command so the package scope still executes.
                logger "ERR" "failed to start overlapping light race-test helper; retrying in foreground"
                run_ut_command "light" "light race-test packages" go_test_race_rotated "${light_test_scope}" ${LIGHT_TOOL_FLAGS[@]+"${LIGHT_TOOL_FLAGS[@]}"} -short -v -json -tags "${TAGS}" -p ${light_stage_parallel} -timeout "${UT_TIMEOUT}m"
                light_status=$?
                if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
                overlap_light=0
            fi
        else
            local light_run_scope=${light_test_scope} hnsw_in_light=0
            if [[ "${UT_HNSW_IN_LIGHT}" == 1 && -n "${light_test_scope}" && -n "${hnsw_package}" ]] &&
                should_run_ut_stage light && should_run_ut_stage hnsw; then
                hnsw_in_light=1
                light_run_scope=$(order_scope_by_cost \
                    "${light_test_scope}"$'\n'"${hnsw_package}" "${UT_LIGHT_COST_PROFILE:-}")
            fi
            if should_run_ut_stage light && [[ -n "${light_test_scope}" ]]; then
                if [[ -n "${plan_package}" ]] && should_run_ut_stage plan; then start_plan_warm "${plan_package}"; fi
                logger "INF" "Run light race-test packages with parallelism ${light_stage_parallel} (requested ${UT_LIGHT_PARALLEL}, global ${UT_PARALLEL}, hnsw included ${hnsw_in_light})"
                run_ut_command "light" "light race-test packages" go_test_race_rotated "${light_run_scope}" ${LIGHT_TOOL_FLAGS[@]+"${LIGHT_TOOL_FLAGS[@]}"} -short -v -json -tags "${TAGS}" -p ${light_stage_parallel} -timeout "${UT_TIMEOUT}m"
                light_status=$?
                if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
            fi

            if [[ -n "${hnsw_package}" ]] && should_run_ut_stage hnsw && (( hnsw_in_light == 0 )); then
                logger "INF" "Run HNSW race-test package with exclusive runner CPU"
                run_ut_command "hnsw" "HNSW race-test package" go_test_race_rotated "${hnsw_package}" -short -v -json -tags "${TAGS}" -p 1 -timeout "${UT_TIMEOUT}m"
                hnsw_status=$?
                if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
            fi
        fi

        # Compile the next embedded wave while the exclusive issues package is
        # exercising its already-started shared cluster. `go test -c` only
        # compiles and links; it does not execute TestMain or any test, so this
        # overlaps build/link work without creating another active cluster.
        # Fold issues into the embedded pool only where the pool runs: both
        # stages selected and the measured pooled profile. Otherwise, and for
        # every fallback inside the embedded stage, it remains a batched package.
        local pool_issues=0
        if [[ "${UT_POOL_ISSUES}" == 1 && "${OSTYPE_PREFIX}" == linux && "${UT_PARALLEL}" == 8 &&
              "${UT_EMBEDDED_BATCHES}" == 4 && "${UT_EMBEDDED_PACKAGE_PARALLEL}" == 4 &&
              "${UT_ISSUES_BATCHES}" == 8 && -n "${serial_test_scope}" ]] &&
            should_run_ut_stage serial && should_run_ut_stage embedded; then
            pool_issues=1
            logger "INF" "Run ${serial_test_scope//$'\n'/ } in the embedded-cluster pool"
        fi
        if (( UT_PREBUILD_EMBEDDED == 1 && pool_issues == 0 )) &&
            (( overlap_light == 0 )) &&
            should_run_ut_stage serial && should_run_ut_stage embedded &&
            [[ -n "${cluster_test_scope}" && -n "${serial_test_scope}" ]]; then
            # One compiler is the bounded companion to the running issues test
            # process. More compiler groups increase memory/CPU pressure and
            # make the overlap slower on the eight-core CI runner.
            start_embedded_prebuild "${cluster_test_scope}" 1
        fi

        if [[ -n "${serial_test_scope}" ]] && should_run_ut_stage serial && (( pool_issues == 0 )); then
            logger "INF" "Run exclusive race-test packages serially"
            for package in ${serial_test_scope}; do
                logger "INF" "Run exclusive race-test package ${package}"
                if (( UT_ISSUES_BATCHES > 1 )); then
                    PREBUILT_RACE_REPORT="${G_WKSP}/${G_TS}-issues-race-report.out"
                    PREBUILT_RACE_TEST_BINARY="${G_WKSP}/${G_TS}-issues-race.test"
                    local issues_go_budget=""
                    if (( UT_ISSUES_BATCH_PARALLEL > 1 )); then issues_go_budget=2; fi
                    run_ut_command serial "batched exclusive race-test package ${package}" \
                        run_race_test_batches "${package}" "${PREBUILT_RACE_TEST_BINARY}" "${UT_ISSUES_BATCHES}" \
                            "${UT_ISSUES_BATCH_PARALLEL}" "${issues_go_budget}"
                    package_status=$?
                    if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
                    consume_race_report PREBUILT_RACE_REPORT PREBUILT_RACE_TEST_BINARY || package_status=1
                else
                    run_ut_command "serial" "exclusive race-test package ${package}" env LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" go test ${GO_MODULE_MODE} "${GO_RACE_TEST_FLAGS[@]}" -count=1 -short -v -json -tags "${TAGS}" -p 1 -timeout "${UT_TIMEOUT}m" "${package}"
                    package_status=$?
                    if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
                fi
                if (( package_status != 0 )); then
                    serial_status=1
                    logger "ERR" "Exclusive race-test package ${package} failed with status ${package_status}"
                fi
            done
        fi

        if (( light_started == 1 )); then
            finish_light_race
            light_status=$?
            if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
            report_cgroup_memory_usage "Light/issues overlap"
        fi
        cleanup_light_link_gate

        # Cluster admission serializes service lifecycles, not whole test
        # processes: a waiting race binary still retains memory, and linking or
        # non-cluster work can contend with the admitted cluster. The prebuilt
        # path uses its bounded process pool; the authoritative fallback stays
        # as one complete command so HAKeeper and transactions do not compete
        # on constrained runners.
        if should_run_ut_stage embedded && [[ -n "${cluster_test_scope}" || "${pool_issues}" == 1 ]]; then
            logger "INF" "Run embedded-cluster race-test packages with bounded package parallelism ${UT_EMBEDDED_PACKAGE_PARALLEL}"
            if (( pool_issues == 1 )); then
                run_embedded_tests "${cluster_test_scope}"$'\n'"${serial_test_scope}"
            else
                run_embedded_tests "${cluster_test_scope}"
            fi
            cluster_status=$?
            if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
        fi

        if should_run_ut_stage heavy && (( shard_engine == 1 && ENGINE_STAGE_DONE == 0 )); then
            run_engine_stage "${engine_package}" "${engine_race_parallel}" ||
                { UT_TEST_STATUS=1; return 0; }
        fi
        if (( ENGINE_STAGE_DONE == 1 )); then
            engine_status=${ENGINE_STAGE_STATUS}
        fi

        # The plan race wave is independent after the engine wave has completed.
        # Reserve exactly its configured process count from the existing heavy
        # budget, so plan+resource work never exceeds the configured task cap.
        # If the budget cannot admit both waves, keep the phases sequential.
        if [[ -n "${resource_heavy_test_scope}" ]] && should_run_ut_stage heavy; then
            resource_heavy_parallel=${HEAVY_RACE_PARALLEL}
            if [[ -n "${plan_package}" ]] && (( UT_OVERLAP_PLAN == 1 )) && should_run_ut_stage plan &&
                [[ "${PLAN_RACE_PARALLEL}" =~ ^[1-9][0-9]*$ ]] &&
                (( PLAN_RACE_PARALLEL <= 4 && HEAVY_RACE_PARALLEL > PLAN_RACE_PARALLEL )); then
                resource_heavy_parallel=$(( HEAVY_RACE_PARALLEL - PLAN_RACE_PARALLEL ))
                logger "INF" "Start plan race wave before resource-heavy tests; reserve ${PLAN_RACE_PARALLEL} of ${HEAVY_RACE_PARALLEL} heavy slots"
                start_plan_race "${plan_package}"
            fi

            logger "INF" "Run remaining resource-heavy race-test packages with parallelism ${resource_heavy_parallel}"
            start_ut_command "heavy" "resource-heavy race-test packages" go_test_race_rotated "${resource_heavy_test_scope}" -short -v -json -tags "${TAGS}" -p ${resource_heavy_parallel} -timeout "${UT_TIMEOUT}m"
            finish_ut_command
            resource_heavy_status=$?
            if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
            report_cgroup_memory_usage "Resource-heavy UT"
        fi

        if [[ -n "${plan_package}" ]] && should_run_ut_stage plan; then
            if [[ -z "${PLAN_RACE_JOB_PID}" ]]; then start_plan_race "${plan_package}"; fi
            join_ut_owner PLAN_RACE_JOB_PID PLAN_RACE_DRAIN_FAILED
            plan_status=$?
            if ut_drain_failed; then UT_TEST_STATUS=1; return 0; fi
            consume_plan_race_report
            report_status=$?
            if (( report_status != 0 )); then
                plan_status=1
            fi
            rm -f "${PLAN_RACE_TEST_BINARY}" "${PLAN_RACE_TEST_BINARY%.test}.norace.test"
            PLAN_RACE_TEST_BINARY=""
        fi

        if (( UT_SHARD_ROUTING_ERROR != 0 || light_status != 0 || hnsw_status != 0 || serial_status != 0 || cluster_status != 0 || resource_heavy_status != 0 || engine_status != 0 || plan_status != 0 )); then
            UT_TEST_STATUS=1
        fi
    fi

    # run_ut.sh intentionally does not use errexit because post-processing must
    # still run after a failed package. Preserve go test's status explicitly so
    # a report-parser failure can never replace the authoritative test result.
    if (( UT_TEST_STATUS != 0 )); then
        logger "ERR" "go test failed with status ${UT_TEST_STATUS}; raw report: ${UT_REPORT}"
        snapshot_ut_diagnostics
        report_slow_ut_cases
        report_active_ut_cases
    fi

    # Take the acceptance snapshot only after plan/engine/heavy helpers and all
    # report writers have been joined. The caller stops the heartbeat next.
    report_cgroup_memory_usage "Final race UT"

    # The caller must continue into ut_summary even when go test failed.
    return 0
}

function ut_summary(){
  local report_path="${BUILD_WKSP}/ut-report"
  local analysis_status=0
  local report_validation_status=0
  local analysis_tool
  local failed_output=""
  local setup_summary=""
  local setup_status=0
  local report_validation=""
  local report_validation_level=INF
  local -a report_validation_args=()

  # Failure files belong to this analysis, not an earlier run in the checkout.
  # Preserve the previous generation beside the run-scoped raw report.
  if [[ -d "${report_path}/failed" ]]; then
    local previous_failed
    if ! previous_failed=$(mktemp -d "${UT_REPORT}.previous-failed.XXXXXX") ||
       ! mv "${report_path}/failed" "${previous_failed}/"; then
      logger "ERR" "failed to archive the previous UT analysis"
      exit 1
    fi
  fi
  # Keep the workflow's always-run report steps well-defined even when the
  # analyzer cannot parse a truncated/interleaved go test JSON stream.
  mkdir -p "${report_path}/failed/outputs"

  logger "INF" "UT checkpoint artifact: ${UT_CHECKPOINT}"
  if [[ -s "${UT_DIAGNOSTIC_DIR}/ut-link-admission.log" ]]; then
    awk '{ for (i=1; i<=NF; i++) if ($i ~ /^wait_seconds=/) {
        split($i, field, "="); count++; total+=field[2]; if (field[2]>max) max=field[2]
    }} END { printf "[ut_link_admission] links=%d wait_seconds_sum=%d wait_seconds_max=%d (overlapping waits, not wall savings)\n", count, total, max }' \
        "${UT_DIAGNOSTIC_DIR}/ut-link-admission.log"
  fi
  if [[ -s "${UT_CHECKPOINT}" ]]; then
    tail -n 40 "${UT_CHECKPOINT}" | sed 's/^/[ut_checkpoint] /'
  fi

  if [[ -s "${UT_REPORT}" ]]; then
    setup_summary=$(python3 "${BUILD_WKSP}/optools/summarize_ut_setup.py" "${UT_REPORT}" 2>&1)
    setup_status=$?
    if (( setup_status == 0 )); then
      while IFS= read -r line; do
        [[ -n "${line}" ]] && logger "INF" "${line}"
      done <<< "${setup_summary}"
    else
      logger "WRN" "failed to summarize fixture setup timings: ${setup_summary}"
    fi
  fi

  # Validate the raw Go event stream before handing it to the pinned analyzer.
  # The analyzer intentionally ignores pause/cont, while the validator treats
  # them as lifecycle transitions and also catches duplicate test roots across
  # plan shards.  A failed/cancelled run may end with a truncated report, so
  # completeness is required only when the test command itself succeeded.
  if (( UT_TEST_STATUS == 0 )); then
    report_validation_args+=(--require-complete --cost-checkpoint "${UT_CHECKPOINT}")
  fi
  report_validation=$(python3 "${BUILD_WKSP}/optools/validate_ut_report.py" \
    "${report_validation_args[@]}" "${UT_REPORT}" 2>&1)
  report_validation_status=$?
  (( report_validation_status == 0 )) || report_validation_level=ERR
  while IFS= read -r line; do
    [[ -n "${line}" ]] && logger "${report_validation_level}" "${line}"
  done <<< "${report_validation}"

  if ! analysis_tool=$(install_go_ut_analysis); then
    analysis_status=1
    logger "ERR" "failed to install go-ut-analysis"
  else
    (
      local analyzer_input="${UT_REPORT}"
      if [[ "${report_validation}" =~ [[:space:]]malformed=[1-9][0-9]*[[:space:]] ]]; then
        # Keep malformed fragments in the raw report. The pinned analyzer
        # needs a view containing only complete JSON objects.
        analyzer_input=$(mktemp "${UT_REPORT}.analyzer.XXXXXX") || exit 1
        trap 'rm -f "${analyzer_input}"' EXIT
        python3 "${BUILD_WKSP}/optools/validate_ut_report.py" --emit-analyzer-input \
          "${UT_REPORT}" > "${analyzer_input}" || exit 1
      fi
      "${analysis_tool}" test -f "${analyzer_input}" --first 10 --report-path "${report_path}" --stdout=false
    )
    analysis_status=$?
  fi

  if (( UT_TEST_STATUS != 0 || report_validation_status != 0 || analysis_status != 0 )); then
    logger "ERR" "UT diagnostics: go-test=${UT_TEST_STATUS}, report=${report_validation_status}, analysis=${analysis_status}"
    logger "ERR" "Last 200 Go build events (each truncated to 4096 bytes):"
    grep -E '"Action":"build-(output|fail)"' "${UT_REPORT}" | tail -n 200 | cut -c 1-4096
    logger "ERR" "Last 50 raw report lines (each truncated to 4096 bytes):"
    tail -n 50 "${UT_REPORT}" | cut -c 1-4096
    if [[ -s "${UT_STDERR}" ]]; then
      logger "ERR" "Last 50 UT stderr lines:"
      tail -n 50 "${UT_STDERR}" | cut -c 1-4096
    fi
  fi

  failed_output=$(find "${report_path}/failed/outputs" -type f -print -quit)
  if (( UT_TEST_STATUS == 0 && report_validation_status == 0 && analysis_status == 0 )) &&
     [[ -z "${failed_output}" ]]; then
    logger "INF" "UNIT TESTING SUCCEEDED !!!"
  else
    logger "ERR" "UNIT TESTING FAILED: go-test=${UT_TEST_STATUS}, report=${report_validation_status}, analysis=${analysis_status}"
    exit 1;
  fi
}

function post_test(){
    local dir=""
    while IFS= read -r dir; do
        [[ -n "${dir}" ]] || continue
        logger "WRN" "Remove $dir"
        rm -rf -- "${dir}"
    done < <(find pkg/vm/engine/aoe/test -mindepth 1 -maxdepth 1 -type d -print 2>/dev/null)
}

if [[ 'SCA' == $TEST_TYPE ]]; then
    horiz_rule
    echo "# Examining source code"
    horiz_rule
    run_vet
elif [[ 'UT' == $TEST_TYPE ]]; then
    trap handle_ut_termination TERM
    horiz_rule
    echo "# Running UT"
    horiz_rule
    start_ut_heartbeat
    run_tests
    stop_plan_warm
    if ut_drain_failed; then handle_ut_termination 125; fi
    stop_ut_heartbeat

    horiz_rule
    echo "# Post testing"
    horiz_rule
    post_test

    ut_summary
else
    logger "ERR" "Wrong test type"
    exit 1
fi
    
exit 0
