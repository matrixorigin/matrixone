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
source ./ut_tools.bash
go version

BUILD_WKSP=$(dirname "$PWD") && cd $BUILD_WKSP


LOG="$G_TS-$TEST_TYPE.log"
UT_TIMEOUT=${UT_TIMEOUT:-"15"}
UT_PARALLEL=${UT_PARALLEL:-"1"}
HEAVY_RACE_PARALLEL=${HEAVY_RACE_PARALLEL:-"3"}
# Give cluster owners a separate process budget on the eight-way CI
# runner. One slot keeps the original local and serial groups.
LIGHT_CLUSTER_SLOTS=${LIGHT_CLUSTER_SLOTS:-"2"}
if [[ "${GITHUB_ACTIONS:-}" == true && "${OSTYPE}" == linux* &&
      "${UT_PARALLEL}" == 8 && "${HEAVY_RACE_PARALLEL}" != 1 ]]; then
    HEAVY_CLUSTER_SLOTS=${HEAVY_CLUSTER_SLOTS:-"3"}
else
    HEAVY_CLUSTER_SLOTS=${HEAVY_CLUSTER_SLOTS:-"1"}
fi
PLAN_RACE_SHARDS=${PLAN_RACE_SHARDS:-"8"}
SCA_REPORT="$G_WKSP/$G_TS-SCA-Report.out"
UT_REPORT="$G_WKSP/$G_TS-UT-Report.out"
UT_FILTER="$G_WKSP/$G_TS-UT-Filter.out"
UT_COUNT="$G_WKSP/$G_TS-UT-Count.out"
CODE_COVERAGE="$G_WKSP/$G_TS-UT-Coverage.html"
RAW_COVERAGE="coverage.out"
IS_BUILD_FAIL=""
UT_TEST_STATUS=0
TAGS="matrixone_test"
GO_MODULE_MODE="-mod=readonly"
# CI runs the checked-out MatrixOne module, never a caller's Go workspace.
export GOWORK=off

THIRDPARTIES_INSTALL_DIR=${BUILD_WKSP}/thirdparties/install
CGO_CFLAGS="-I${BUILD_WKSP}/cgo -I${THIRDPARTIES_INSTALL_DIR}/include"
CGO_LDFLAGS="-Wl,-rpath,${THIRDPARTIES_INSTALL_DIR}/lib:${BUILD_WKSP}/cgo -L${THIRDPARTIES_INSTALL_DIR}/lib -L${BUILD_WKSP}/cgo -lmo -lusearch_c -lm"
LD_LIBRARY_PATH="${THIRDPARTIES_INSTALL_DIR}/lib:${BUILD_WKSP}/cgo"

if [[ -n "${MO_CL_CUDA:-}" ]] ; then
    if [[ ${MO_CL_CUDA} == "1" ]] ; then
         if [[ -z "${CONDA_PREFIX:-}" ]] ; then
		 echo "CONDA_PREFIX environment variable not found"
		 exit 1
	 fi

         CUDA_HOME=/usr/local/cuda
         CGO_CFLAGS="${CGO_CFLAGS} -I${CUDA_HOME}/include -I${CONDA_PREFIX}/include"
         CGO_LDFLAGS="${CGO_LDFLAGS} -L${CUDA_HOME}/lib64/stubs -lcuda -L${CUDA_HOME}/lib64 -lcudart -L${CONDA_PREFIX}/lib -lcuvs -lcuvs_c  -lstdc++"
         LD_LIBRARY_PATH="${LD_LIBRARY_PATH}:${CUDA_HOME}/lib64:${CUDA_HOME}/extras/CUPTI/lib64:${CONDA_PREFIX}/lib"
	 TAGS="${TAGS},gpu"
    fi
fi

if [[ -f $SCA_REPORT ]]; then rm $SCA_REPORT; fi
if [[ -f $UT_REPORT ]]; then rm $UT_REPORT; fi
if [[ -f $UT_FILTER ]]; then rm $UT_FILTER; fi
if [[ -f $UT_COUNT ]]; then rm $UT_COUNT; fi


function logger(){
    local level=$1
    local msg=$2
    local log=$LOG
    logger_base "$level" "$msg" "$log"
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

# Keep each go test command nonempty: an empty argument list would run
# the current directory. Record failures but still collect all phase reports.
function run_race_group() {
    local group=$1 parallel=$2 slots=$3
    shift 3
    (( $# > 0 )) || return 0
    # A test's deadline may start before it requests admission. Do not
    # spawn a fourth cluster owner just to wait behind the first three.
    if [[ "${group}" == heavy ]] && (( slots > 1 )); then
        if (( parallel > slots )); then parallel=${slots}; fi
        local -x GOMAXPROCS=${GOMAXPROCS:-2} GOGC=${GOGC:-50}
    fi
    logger "INF" "Run ${group} race-test packages: count=$# parallel=${parallel} cluster-slots=${slots} GOMAXPROCS=${GOMAXPROCS:-default} GOGC=${GOGC:-default}"
    local TIMEFORMAT="UT ${group} real=%3Rs user=%3Us sys=%3Ss"
    time MO_TEST_CLUSTER_ADMISSION_SLOTS="${slots}" LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
        CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" \
        go test ${GO_MODULE_MODE} ${race_gcflags} -short -v -json -tags "${TAGS}" -count=1 \
        -p "${parallel}" -timeout "${UT_TIMEOUT}m" -race "$@" >> "${UT_REPORT}" || UT_TEST_STATUS=1
}

function run_tests(){
    cd $BUILD_WKSP
    horiz_rule
    echo "#  BUILD WORKSPACE: $BUILD_WKSP"
    echo "#  SKIPPED TEST:    $SKIP_TESTS"
    echo "#  UT REPORT:       $UT_REPORT"
    echo "#  COVERAGE REPORT: $CODE_COVERAGE"
    echo "#  UT TIMEOUT:      $UT_TIMEOUT"
    echo "#  UT PARALLEL:     $UT_PARALLEL"
    echo "#  CLUSTER ADMISSION: process lifecycle"
    echo "#  HEAVY RACE UT:   $HEAVY_RACE_PARALLEL"
    horiz_rule

    local inventory test_scope
    if ! inventory=$(go list ${GO_MODULE_MODE} ./...) ||
        ! test_scope=$(grep -vE 'driver/aoe|engine/aoe|pkg/catalog' <<< "${inventory}"); then
        logger "ERR" "Failed to enumerate UT packages"
        exit 1
    fi

    # Make owns the native prerequisites. Preserve standalone script usage.
    if [[ "${UT_NATIVE_READY:-0}" != 1 ]]; then
        make cgo || exit 1
    fi

    # Compile and link a CGo-transitive package through the same deterministic
    # CPU wrapper documented for local development. This catches drift between
    # libmo's declared native dependencies and the wrapper before the full UT
    # matrix obscures it among unrelated package output. GPU builds have a
    # separate, explicit CUDA/cuVS link contract.
    if [[ "${MO_CL_CUDA:-0}" != "1" ]]; then
        # Packages without a Go import of cgo/lib.go still link libmo.
        # Keep its archive dependencies after -lmo, just like mo-cgo-test.
        local native_flags
        native_flags=$(go list ${GO_MODULE_MODE} -f '{{join .CgoLDFLAGS " "}}' ./cgo) || exit 1
        CGO_LDFLAGS="-Wl,-rpath,${THIRDPARTIES_INSTALL_DIR}/lib:${BUILD_WKSP}/cgo -L${BUILD_WKSP}/cgo -lmo ${native_flags}"
        logger "INF" "Smoke test the deterministic CGo test wrapper"
        if ! .agents/skills/mo-dev/scripts/mo-cgo-test \
            -count=1 -timeout=120s ./optools/testdata/mo_cgo_transitive; then
            logger "ERR" "Deterministic CGo test wrapper smoke failed"
            exit 1
        fi
    fi

    if [[ $SKIP_TESTS == 'race' ]]; then
        logger "INF" "Run UT packages with parallelism ${UT_PARALLEL} and process-lifecycle cluster admission"
        MO_TEST_CLUSTER_ADMISSION_SLOTS=1 LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" CGO_CFLAGS="${CGO_CFLAGS}" CGO_LDFLAGS="${CGO_LDFLAGS}" go test ${GO_MODULE_MODE} -count=1 -short -v -json -tags "${TAGS}" -p ${UT_PARALLEL} -timeout "${UT_TIMEOUT}m" $test_scope > $UT_REPORT
        UT_TEST_STATUS=$?
    else
        logger "INF" "Run UT with race check"
        local name value

        if ! [[ "${HEAVY_RACE_PARALLEL}" =~ ^[1-9][0-9]*$ ]] ||
            (( HEAVY_RACE_PARALLEL > 64 )); then
            logger "ERR" "HEAVY_RACE_PARALLEL must be an integer from 1 through 64, got '${HEAVY_RACE_PARALLEL}'"
            UT_TEST_STATUS=1
            return 0
        fi
        for name in LIGHT_CLUSTER_SLOTS HEAVY_CLUSTER_SLOTS; do
            value="${!name}"
            if ! [[ "${value}" =~ ^[1-4]$ ]]; then
                logger "ERR" "${name} must be an integer from 1 through 4, got '${value}'"
                UT_TEST_STATUS=1
                return 0
            fi
        done

        local module selected go_flags race_gcflags
        go_flags=$(go env GOFLAGS) || exit 1
        race_gcflags=$(race_compile_flags "${go_flags}")
        module=$(go list ${GO_MODULE_MODE} -m) || exit 1
        if [[ "${UT_INCREMENTAL:-auto}" == auto && "${UT_SHARD:-all}" == all &&
              "${UT_NIGHTLY:-0}" == 0 && "${MO_CL_CUDA:-0}" != 1 &&
              ( "${GITHUB_EVENT_NAME:-}" == pull_request || "${GITHUB_EVENT_NAME:-}" == pull_request_target ) ]]; then
            if selected=$(python3 optools/ut_impact.py "${TAGS}" <<< "${test_scope}") &&
                [[ -n "${selected}" ]]; then
                test_scope=${selected}
            else
                logger "WRN" "UT impact unavailable. Keeping the full race suite."
            fi
        fi

        local -a light=() serial=() heavy=() long_heavy=()
        local plan_package=""
        partition_race_packages "${module}" <<< "${test_scope}" || exit 1
        : > "${UT_REPORT}" || exit 1
        run_race_group light "${UT_PARALLEL}" "${LIGHT_CLUSTER_SLOTS}" "${light[@]}"
        run_race_group exclusive 1 1 "${serial[@]}"
        run_race_group heavy "${HEAVY_RACE_PARALLEL}" "${HEAVY_CLUSTER_SLOTS}" "${long_heavy[@]}" "${heavy[@]}"
        if [[ -n "${plan_package}" ]]; then
            run_plan_race_shards "${plan_package}" || UT_TEST_STATUS=1
        fi
    fi

    # run_ut.sh intentionally does not use errexit because post-processing must
    # still run after a failed package. Preserve go test's status explicitly so
    # a report-parser failure can never replace the authoritative test result.
    if (( UT_TEST_STATUS != 0 )); then
        logger "ERR" "go test failed with status ${UT_TEST_STATUS}; raw report: ${UT_REPORT}"
    fi

    # The caller must continue into ut_summary even when go test failed.
    return 0
}

function ut_summary(){
  local report_path="${BUILD_WKSP}/ut-report"
  local analysis_status=0
  local failed_output=""

  # Keep the workflow's always-run report steps well-defined even when the
  # analyzer cannot parse a truncated/interleaved go test JSON stream.
  mkdir -p "${report_path}/failed/outputs"

  if ! install_go_ut_analysis; then
    analysis_status=1
    logger "ERR" "failed to install go-ut-analysis"
  else
    go-ut-analysis test -f "${UT_REPORT}" --first 10 --report-path "${report_path}" --stdout=false
    analysis_status=$?
  fi

  if (( UT_TEST_STATUS != 0 || analysis_status != 0 )); then
    logger "ERR" "UT diagnostics: go-test=${UT_TEST_STATUS}, analysis=${analysis_status}"
    logger "ERR" "Last 200 Go build events (each truncated to 4096 bytes):"
    grep -E '"Action":"build-(output|fail)"' "${UT_REPORT}" | tail -n 200 | cut -c 1-4096
    logger "ERR" "Last 50 raw report lines (each truncated to 4096 bytes):"
    tail -n 50 "${UT_REPORT}" | cut -c 1-4096
  fi

  failed_output=$(find "${report_path}/failed/outputs" -type f -print -quit)
  if (( UT_TEST_STATUS == 0 && analysis_status == 0 )) &&
     [[ -z "${failed_output}" ]]; then
    logger "INF" "UNIT TESTING SUCCEEDED !!!"
  else
    logger "ERR" "UNIT TESTING FAILED: go-test=${UT_TEST_STATUS}, analysis=${analysis_status}"
    exit 1;
  fi
}

function post_test(){
    local aoe_test=$(find  pkg/vm/engine/aoe/test/* -type d -maxdepth 0)
    for dir in ${aoe_test[@]}; do
        logger "WRN" "Remove $dir"
        rm -rf $dir
    done
}

if [[ 'SCA' == $TEST_TYPE ]]; then
    horiz_rule
    echo "# Examining source code"
    horiz_rule
    run_vet
elif [[ 'UT' == $TEST_TYPE ]]; then
    horiz_rule
    echo "# Running UT"
    horiz_rule
    run_tests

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
