#!/bin/bash

# Copyright 2026 Matrix Origin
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

GO_UT_ANALYSIS_VERSION="v0.0.0-20250711025253-f31acb12d3b1"

function retry_command() {
    if (( $# < 3 )); then
        echo "Usage: retry_command MAX_ATTEMPTS DELAY_SECONDS COMMAND [ARG...]" >&2
        return 2
    fi

    local max_attempts=$1
    local delay_seconds=$2
    shift 2

    if ! [[ "${max_attempts}" =~ ^[1-9][0-9]*$ ]]; then
        echo "max_attempts must be a positive integer, got '${max_attempts}'" >&2
        return 2
    fi
    if ! [[ "${delay_seconds}" =~ ^[0-9]+$ ]]; then
        echo "delay_seconds must be a non-negative integer, got '${delay_seconds}'" >&2
        return 2
    fi

    local attempt
    local status
    for (( attempt = 1; attempt <= max_attempts; attempt++ )); do
        if "$@"; then
            return 0
        else
            status=$?
        fi

        if (( attempt == max_attempts )); then
            return "${status}"
        fi
        echo "command failed (attempt ${attempt}/${max_attempts}), retrying in ${delay_seconds}s..." >&2
        sleep "${delay_seconds}"
    done
}

function install_go_ut_analysis() {
    local max_attempts=${1:-3}
    local delay_seconds=${2:-5}

    retry_command "${max_attempts}" "${delay_seconds}" \
        go install "github.com/matrixorigin/go-ut-analysis@${GO_UT_ANALYSIS_VERSION}"
}

# Normal go test links discard DWARF. On CI avoid generating it in every
# race archive in the first place. Keep caller-supplied compiler flags and
# the developer's normal cache profile. Never export this to nested builds.
function race_compile_flags() {
    if [[ "${GITHUB_ACTIONS:-}" == true && "${UT_RACE_COMPILE_DWARF:-0}" == 0 &&
          "$1" != *-gcflags* ]]; then
        echo "-gcflags=all=-dwarf=false"
    fi
}

# Only go test can translate GOFLAGS (including go env -w) into test
# binary arguments. Use the ordinary package groups in that case.
function configure_race_pool() {
    local ci_pool=0
    if [[ "${GITHUB_ACTIONS:-}" == true && "${OSTYPE}" == linux* &&
          "${UT_PARALLEL}" == 8 && "${HEAVY_RACE_PARALLEL:-}" != 1 ]]; then
        ci_pool=1
    fi
    batch_race=0
    if [[ "${UT_RACE_BATCHES:-${ci_pool}}" == 1 && -z "$1" && "${MO_CL_CUDA:-0}" != 1 &&
          "${HEAVY_RACE_PARALLEL:-}" != 1 && "${HEAVY_CLUSTER_SLOTS:-}" != 1 ]] &&
        command -v python3 >/dev/null; then
        batch_race=1
        HEAVY_RACE_PARALLEL=${HEAVY_RACE_PARALLEL:-4}
        HEAVY_CLUSTER_SLOTS=${HEAVY_CLUSTER_SLOTS:-4}
    elif (( ci_pool )); then
        HEAVY_CLUSTER_SLOTS=${HEAVY_CLUSTER_SLOTS:-3}
    fi
    HEAVY_RACE_PARALLEL=${HEAVY_RACE_PARALLEL:-3}
    HEAVY_CLUSTER_SLOTS=${HEAVY_CLUSTER_SLOTS:-1}
}

# Keep embedded clusters out of the eight-way build and test wave. Start
# the longest packages first. Fixed-port services and first replay stay
# exclusive. The long packages have distinct test binary names.
function partition_race_packages() {
    local module=$1 pkg
    while IFS= read -r pkg; do
        if [[ "${batch_race:-0}" == 1 ]]; then
            case "${pkg}" in
                "${module}"/pkg/vm/engine/test|"${module}"/pkg/tests/dml)
                    long_heavy+=("${pkg}"); continue ;;
            esac
        fi
        if (( HEAVY_CLUSTER_SLOTS > 1 )); then
            case "${pkg}" in
                "${module}"/pkg/embed|"${module}"/pkg/tests/issues|"${module}"/pkg/tests/issues/isolated)
                    long_heavy+=("${pkg}"); continue ;;
                "${module}"/pkg/embed/clonecommit|"${module}"/pkg/tests/*|\
                "${module}"/pkg/proxy|"${module}"/pkg/util/test)
                    heavy+=("${pkg}"); continue ;;
            esac
        fi
        case "${pkg}" in
            "${module}"/pkg/sql/plan) plan_package=${pkg} ;;
            "${module}"/pkg/embed/clonecommit|"${module}"/pkg/embed/firstreplay|\
            "${module}"/pkg/logservice|"${module}"/pkg/vm/engine/tae/logstore|\
            "${module}"/pkg/vm/engine/tae/logstore/driver/logservicedriver|\
            "${module}"/pkg/tests/issues|"${module}"/pkg/tests/txnexecutor)
                serial+=("${pkg}") ;;
            "${module}"/pkg/sql/plan/function|"${module}"/pkg/tests/dml|\
            "${module}"/pkg/tests/shard|"${module}"/pkg/tests/partition)
                heavy+=("${pkg}") ;;
            "${module}"|"${module}"/*) light+=("${pkg}") ;;
            *) logger "ERR" "Unexpected UT package: ${pkg}"; return 1 ;;
        esac
    done
}

# Keep each go test command nonempty: an empty argument list would run
# the current directory. Record failures but still collect all phase reports.
function run_race_group() {
    local group=$1 parallel=$2 slots=$3
    shift 3
    (( $# > 0 )) || return 0
    # Start a process only when a cluster slot is available. Some tests
    # set their context deadlines before requesting admission.
    if [[ "${group}" == heavy ]] && (( slots > 1 )); then
        if (( parallel > slots )); then parallel=${slots}; fi
        local -x GOMAXPROCS=${GOMAXPROCS:-2} GOGC=${GOGC:-50}
    fi
    logger "INF" "Run ${group} race-test packages: count=$# parallel=${parallel} cluster-slots=${slots} GOMAXPROCS=${GOMAXPROCS:-default} GOGC=${GOGC:-default}"
    local TIMEFORMAT="UT ${group} real=%3Rs user=%3Us sys=%3Ss"
    local -x MO_TEST_CLUSTER_ADMISSION_SLOTS="${slots}"
    if [[ "${group}" == heavy && -n "${prebuilt}" ]]; then
        time python3 -B optools/ut_race_batches.py "${module}" "${TAGS}" "${UT_TIMEOUT}" \
            "${parallel}" "${UT_REPORT}" "${race_gcflags}" "${prebuilt}" "$@" || UT_TEST_STATUS=1
    else
        time go test ${GO_MODULE_MODE} ${race_gcflags} -short -v -json -tags "${TAGS}" -count=1 \
            -p "${parallel}" -timeout "${UT_TIMEOUT}m" -race "$@" >> "${UT_REPORT}" || UT_TEST_STATUS=1
    fi
}

function prebuild_race_binaries() {
    local directory=$1
    shift
    local TIMEFORMAT="UT prebuild real=%3Rs user=%3Us sys=%3Ss"
    time GOMAXPROCS=${GOMAXPROCS:-2} go test ${GO_MODULE_MODE} ${race_gcflags} \
        -c -ldflags=-w -race -short -tags "${TAGS}" -p 1 -o "${directory}/" "$@"
}

# Share one private, per-run build directory across the batch and planner
# drivers. The subshell owns its lifetime and returns the aggregate status.
function run_race_phases() (
    local module=$1 plan_package="" prebuilt="" build_pid="" build_dir
    local -a light=() serial=() long_heavy=() heavy=() binaries=()
    local UT_TEST_STATUS=0
    export LD_LIBRARY_PATH CGO_CFLAGS CGO_LDFLAGS
    partition_race_packages "${module}" || return 1
    : > "${UT_REPORT}" || return 1
    run_race_group light "${UT_PARALLEL}" "${LIGHT_CLUSTER_SLOTS}" "${light[@]}"

    # Overlap one linker with the exclusive group. Start no other tests
    # until that group finishes. Never use a partially successful build.
    if (( batch_race && ${#long_heavy[@]} )); then
        binaries=("${long_heavy[@]}")
        if [[ -n "${plan_package}" ]]; then binaries+=("${plan_package}"); fi
        build_dir=$(mktemp -d "${G_WKSP}/ut-race-XXXXXXXX") || return 1
        trap 'rm -rf -- "${build_dir}"' EXIT
        logger "INF" "Prebuild ${#binaries[@]} race binaries"
        prebuild_race_binaries "${build_dir}" "${binaries[@]}" &
        build_pid=$!
    fi
    run_race_group exclusive 1 1 "${serial[@]}"
    if [[ -n "${build_pid}" ]]; then
        if wait "${build_pid}"; then
            prebuilt=${build_dir}
        else
            logger "WRN" "Race prebuild failed. Running whole packages with go test."
        fi
    fi

    run_race_group heavy "${HEAVY_RACE_PARALLEL}" "${HEAVY_CLUSTER_SLOTS}" "${long_heavy[@]}" "${heavy[@]}"
    if [[ -n "${plan_package}" ]]; then
        run_plan_race_shards "${plan_package}" "${prebuilt}" || UT_TEST_STATUS=1
    fi
    return "${UT_TEST_STATUS}"
)

function run_plan_race_shards() (
    local plan_package=$1
    local test_list="${G_WKSP}/${G_TS}-plan-race-tests.out"
    local list_status=0
    local shard_status=0
    local test_name=""
    local shard=0
    local test_count=0
    local -a shard_patterns
    local -a shard_counts

    if ! [[ "${PLAN_RACE_SHARDS}" =~ ^[1-9][0-9]*$ ]] ||
        (( PLAN_RACE_SHARDS > 64 )); then
        logger "ERR" "PLAN_RACE_SHARDS must be an integer from 1 through 64, got '${PLAN_RACE_SHARDS}'"
        return 2
    fi

    local plan_dir binary_dir=${2:-} binary go_flags
    local parallel=${PLAN_RACE_PARALLEL:-1}
    if [[ -z "${PLAN_RACE_PARALLEL:-}" && "${OSTYPE}" == linux* &&
          "${UT_PARALLEL:-1}" == 8 && "${HEAVY_RACE_PARALLEL:-1}" != 1 ]]; then
        parallel=2
    fi
    if [[ "${parallel}" != 1 && "${parallel}" != 2 ]]; then
        logger "ERR" "PLAN_RACE_PARALLEL must be 1 or 2"
        return 2
    fi
    export MO_TEST_CLUSTER_ADMISSION_SLOTS=1 LD_LIBRARY_PATH CGO_CFLAGS CGO_LDFLAGS
    # Only go test translates GOFLAGS (including go env -w settings) into
    # test binary arguments. Keep discovery and execution on the same path.
    go_flags=$(go env GOFLAGS) || return 1
    if [[ -n "${go_flags}" ]]; then
        logger "INF" "Using go test for plan shards to preserve GOFLAGS"
        go test ${GO_MODULE_MODE} ${race_gcflags:-} -short -race -tags "${TAGS}" \
            -list '^(Test|Fuzz|Example)' "${plan_package}" > "${test_list}"
    else
        # Link once and run each shard in a fresh process.
        plan_dir=$(go list ${GO_MODULE_MODE} -tags "${TAGS}" -race -f '{{.Dir}}' "${plan_package}") || return 1
        [[ -d "${plan_dir}" ]] || return 1
        if [[ -z "${binary_dir}" ]]; then
            binary_dir=$(mktemp -d "${G_WKSP}/plan-race.XXXXXXXX") || return 1
            trap 'rm -rf -- "${binary_dir}"' EXIT
            go test ${GO_MODULE_MODE} ${race_gcflags:-} -c -ldflags=-w -race -tags "${TAGS}" -o "${binary_dir}/plan.test" "${plan_package}" || return 1
        fi
        binary="${binary_dir}/plan.test"
        # Match go test's package working directory, including for TestMain.
        (cd "${plan_dir}" && "${binary}" -test.short -test.list '^(Test|Fuzz|Example)') > "${test_list}"
    fi
    list_status=$?
    if (( list_status != 0 )); then
        logger "ERR" "Failed to list tests for ${plan_package}"
        tail -n 200 "${test_list}"
        return "${list_status}"
    fi

    for (( shard = 0; shard < PLAN_RACE_SHARDS; shard++ )); do
        shard_patterns[shard]='^('
        shard_counts[shard]=0
    done

    while IFS= read -r test_name; do
        case "${test_name}" in
            Test*|Fuzz*|Example*) ;;
            *) continue ;;
        esac
        shard=$(( test_count % PLAN_RACE_SHARDS ))
        if (( shard_counts[shard] > 0 )); then
            shard_patterns[shard]+='|'
        fi
        shard_patterns[shard]+="${test_name}"
        shard_counts[shard]=$(( shard_counts[shard] + 1 ))
        test_count=$(( test_count + 1 ))
    done < "${test_list}"

    if (( test_count == 0 )); then
        logger "ERR" "No tests discovered for ${plan_package}"
        return 2
    fi

    # GOFLAGS can request shared output files or custom execution. Keep
    # that path serial. Stream the first shard of each pair straight to
    # the report and buffer only its peer to prevent interleaved JSON.
    local -a pids=()
    local first=0 i output
    logger "INF" "Run ${test_count} tests in ${plan_package} across ${PLAN_RACE_SHARDS} fresh race-detector processes"
    for (( shard = 0; shard < PLAN_RACE_SHARDS; shard++ )); do
        if (( shard_counts[shard] == 0 )); then
            continue
        fi
        shard_patterns[shard]+=')$'
        logger "INF" "Run ${plan_package} race shard $(( shard + 1 ))/${PLAN_RACE_SHARDS} (${shard_counts[shard]} tests)"
        if [[ -n "${go_flags}" ]]; then
            go test ${GO_MODULE_MODE} ${race_gcflags:-} -short -v -json -tags "${TAGS}" \
                -p 1 -count=1 -timeout "${UT_TIMEOUT}m" -race \
                -run "${shard_patterns[shard]}" "${plan_package}" >> "${UT_REPORT}" || shard_status=1
            continue
        fi
        output=${UT_REPORT}
        if (( shard != first )); then output="${binary_dir}/${shard}.json"; fi
        (cd "${plan_dir}" && exec go tool test2json -t -p "${plan_package}" \
            "${binary}" -test.short -test.v=test2json -test.paniconexit0 -test.count=1 \
            -test.timeout="${UT_TIMEOUT}m" -test.run="${shard_patterns[shard]}") >> "${output}" &
        pids[shard]=$!
        if (( shard - first + 1 == parallel || shard + 1 == PLAN_RACE_SHARDS || shard + 1 == test_count )); then
            for (( i = first; i <= shard; i++ )); do
                wait "${pids[i]}" || shard_status=1
                if (( i != first )); then
                    cat "${binary_dir}/${i}.json" >> "${UT_REPORT}" || shard_status=1
                fi
            done
            first=$((shard + 1))
        fi
    done

    return "${shard_status}"
)

# The legacy Coverage workflow supplies its exact package scope and build tags.
# Classify test binaries, including external tests and indirect fixture users.
# Do not use -race here: Coverage builds the ordinary (non-race) variants.
function list_embedded_cluster_test_packages() {
    (( $# > 0 )) || return 2
    local packages
    local -a flags=(-buildvcs=false -test)
    if [[ -n "${TAGS:-}" ]]; then
        flags+=(-tags "${TAGS}")
    fi
    # Include direct admission users (e.g. service fixtures) as well as embed.
    local template='
        {{- if eq .ImportPath "github.com/matrixorigin/matrixone/pkg/embed.test" -}}
            {{.ImportPath}}
        {{- else if and (eq .Name "main") (not .ForTest) -}}
            {{- range .Deps -}}
                {{- if eq . "github.com/matrixorigin/matrixone/pkg/embed" "github.com/matrixorigin/matrixone/pkg/testutil/clusteradmission" -}}
                    {{$.ImportPath}}{{"\n"}}
                {{- end -}}
            {{- end -}}
        {{- end -}}'
    packages=$(go list ${GO_MODULE_MODE:-} "${flags[@]}" -f "$template" "$@") || return $?
    printf '%s\n' "$packages" | sed -n 's/\.test$//p' | LC_ALL=C sort -u
}
