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

# make ut already owns native preparation. Its invocation-local indication is
# accepted only with the existing source/platform/artifact provenance proof.
# Direct script calls, archives, and stale artifacts keep the build fallback.
function prepare_ut_native() {
    local accelerator optimization simsimd extra platform
    local goos goarch hostos hostarch
    local expected_accelerator=cpu expected_simsimd=0
    [[ "${MO_CL_CUDA:-0}" == 1 ]] && expected_accelerator=gpu
    [[ "${MO_CL_SIMSIMD:-0}" == 1 ]] && expected_simsimd=1
    IFS=: read -r accelerator optimization simsimd extra <<< "${UT_NATIVE_PREPARED:-}"
    if [[ -z "${extra}" && "${accelerator}" == "${expected_accelerator}" &&
          ( "${optimization}" == release || "${optimization}" == debug ) &&
          "${simsimd}" == "${expected_simsimd}" ]]; then
        if platform=$(go env GOOS GOARCH GOHOSTOS GOHOSTARCH); then
            read -r goos goarch hostos hostarch <<< "$(printf '%s' "${platform}" | tr '\n' ' ')"
            if [[ ( "${goos}" == darwin || "${goos}" == linux ) &&
                  "${goos}" == "${hostos}" && "${goarch}" == "${hostarch}" ]] &&
                ./cgo/mo-native-provenance verify "$PWD" \
                    "${goos}" "${goarch}" "${accelerator}" "${optimization}" "${simsimd}"; then
                printf '%s\n' '[ut_native] verified Makefile-prepared artifacts; reuse native preparation'
                return 0
            fi
        fi
    fi
    make cgo
}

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

    # Persistent runners may already have this exact tool. Inspect build
    # metadata without executing an unknown/stale binary; replacements are not
    # the pinned release. Missing or unreadable metadata falls back to install.
    local installed_tool
    local build_info
    if installed_tool=$(command -v go-ut-analysis) &&
       [[ -f "${installed_tool}" && -x "${installed_tool}" ]] &&
       build_info=$(go version -m "${installed_tool}" 2>/dev/null) &&
       printf '%s\n' "${build_info}" | awk -v version="${GO_UT_ANALYSIS_VERSION}" '
           $1 == "mod" && $2 == "github.com/matrixorigin/go-ut-analysis" && $3 == version { pinned = 1 }
           $1 == "=>" { replaced = 1 }
           END { exit !(pinned && !replaced) }
       '; then
        printf '%s\n' "${installed_tool}"
        return 0
    fi

    # Return the tool that Go installed, which may be outside PATH or shadowed
    # there by a stale version. Keep install diagnostics out of the path result.
    retry_command "${max_attempts}" "${delay_seconds}" \
        go install "github.com/matrixorigin/go-ut-analysis@${GO_UT_ANALYSIS_VERSION}" >&2 || return $?
    local tool_dir
    tool_dir=$(go env GOBIN) || return $?
    if [[ -z "${tool_dir}" ]]; then
        tool_dir=$(go env GOPATH) || return $?
        tool_dir="${tool_dir%%:*}/bin"
    fi
    printf '%s\n' "${tool_dir}/go-ut-analysis"
}

# Partition roots from the exact race binary. Keep each root indivisible so
# subtests, fuzz seeds and internal stress loops retain their ordinary selection.
# Callers own shard_patterns, shard_counts and test_count in their local scope;
# cost-lpt also returns profiled_count, and shard_costs/shard_unknown (profiled
# milliseconds and unprofiled roots per shard) for cross-package ordering.
# Bash dynamic scoping keeps this compatible with Bash 3.2.
function partition_race_test_inventory() {
    local inventory=$1 groups=$2 layout=$3 package=${4:-} profile=${5:-}
    local name escaped meta index=0 group width duplicates priority hint alternatives
    local cost first limit
    local -a starts=() limits=()
    local -a names=() ranked_names=() costs=() ranked_costs=() group_costs=() group_unknown=()

    shard_patterns=()
    shard_counts=()
    shard_costs=()
    shard_unknown=()
    test_count=0
    if ! [[ "${groups}" =~ ^[1-9][0-9]*$ ]] || (( groups > 64 )) ||
        [[ "${layout}" != roundrobin && "${layout}" != contiguous && "${layout}" != cost-roundrobin && "${layout}" != cost-lpt ]] ||
        [[ ! -r "${inventory}" ]]; then
        return 2
    fi
    while IFS= read -r name || [[ -n "${name}" ]]; do
        case "${name}" in Test*|Fuzz*|Example*) ;; *) continue ;; esac
        if [[ "${name}" == *$'\t'* || "${name}" == *' '* ]]; then
            echo "invalid runnable test name: ${name}" >&2
            return 2
        fi
        names+=("${name}")
    done < "${inventory}"
    (( ${#names[@]} > 0 )) || return 2
    duplicates=$(set -o pipefail; printf '%s\n' "${names[@]}" | LC_ALL=C sort | uniq -d) || return 2
    if [[ -n "${duplicates}" ]]; then
        echo "duplicate runnable test names: ${duplicates}" >&2
        return 2
    fi
    if [[ "${layout}" == cost-roundrobin ]]; then
        # Coarse race-UT timings balance the existing SQL-integration processes.
        # Hints only place roots discovered from the binary; unknown roots remain.
        # Go executes the selected roots in their original binary order.
        for (( priority=9; priority>=1; priority-- )); do
            for name in "${names[@]}"; do
                case "${name}" in
                    TestDatabaseDefaultsFailureAndRecovery|TestLegacyPartitionColumnLimitCopy) hint=9 ;;
                    TestHiddenIndexUserAccess|TestIssue30949PublicationSnapshotLifecycleAdmission) hint=8 ;;
                    TestDecimalIntegerDivPublicContracts|TestDatabaseCharsetInheritanceContract) hint=6 ;;
                    TestCollationsMetadataUpgrade|TestIntegerArithmeticWidth|TestTemporaryTablePhysicalNameIsSessionScoped) hint=5 ;;
                    TestCDCNoFullPublicTakeoverLifecycle|TestViewCheckOptionCanonicalization|TestTimestampDefaultDumpRoundtrip|TestDecimalHistoricalDumpRoundtrip|TestTemporalExplainIndexParity) hint=4 ;;
                    TestTenantAdminIndexReadBoundary|TestConcurrentRoleGrantCannotCommitCycleTwoCN) hint=3 ;;
                    *) hint=1 ;;
                esac
                if (( hint == priority )); then ranked_names+=("${name}"); fi
            done
        done
        (( ${#ranked_names[@]} == ${#names[@]} )) || return 2
        names=("${ranked_names[@]}")
    fi

    if [[ "${layout}" == cost-lpt ]]; then
        # Profile costs are positive milliseconds. An unprofiled root has
        # cost zero and stays after measured roots in binary order. Read the
        # profile once so a growing test inventory does not make this quadratic.
        profiled_count=0
        [[ -n "${package}" && -f "${profile}" && -r "${profile}" ]] || return 2
        local ranked_rows
        ranked_rows=$(
            set -o pipefail
            printf '%s\n' "${names[@]}" | LC_ALL=C awk -F '\t' -v package="${package}" -v groups="${groups}" '
                FILENAME == "-" { roots[++count] = $0; wanted[$0] = 1; next }
                $1 == package && ($2 in wanted) {
                    if ((NF != 3 && !(NF == 4 && $4 ~ /^(single-cn|dual-cn)$/)) ||
                        $3 !~ /^[1-9][0-9]*$/ || length($3) > 10 || ($2 in recorded)) {
                        failed = 1
                        exit 2
                    }
                    recorded[$2] = $3
                    fixture[$2] = $4
                    weight[$4] += $3
                    size[$4]++
                    total += $3
                }
                END {
                    if (failed) exit 2
                    # A topology change retires a cluster. Start with one batch
                    # per pool, then split the heaviest average batch. Rounding
                    # the three shares independently can lose isolation for
                    # every batch when the profile changes by just one root.
                    single = dual = other = 1
                    usePools = groups >= 3 && weight["single-cn"] && weight["dual-cn"] && weight[""]
                    for (n = 3; usePools && n < groups; n++) {
                        singleCost = single < size["single-cn"] ? weight["single-cn"] / single : 0
                        dualCost = dual < size["dual-cn"] ? weight["dual-cn"] / dual : 0
                        privateCost = other < size[""] ? weight[""] / other : 0
                        if (!(singleCost || dualCost || privateCost)) usePools = 0
                        else if (singleCost >= dualCost && singleCost >= privateCost) single++
                        else if (dualCost >= privateCost) dual++
                        else other++
                    }
                    # Preserve the worst-case load of nearest rounding: a pool
                    # just below 1.5 ideal batches used to receive one batch.
                    # Fall back to ordinary LPT for more extreme skew.
                    maxAverage = 1.5 * total / groups
                    usePools = usePools && weight["single-cn"] <= single * maxAverage &&
                               weight["dual-cn"] <= dual * maxAverage && weight[""] <= other * maxAverage
                    for (i = 1; i <= count; i++) {
                        name = roots[i]
                        first = 0
                        limit = groups
                        if (usePools && (name in recorded)) {
                            if (fixture[name] == "single-cn") limit = single
                            else if (fixture[name] == "dual-cn") {
                                first = single
                                limit = single + dual
                            } else first = single + dual
                        }
                        printf "%s\t%d\t%s\t%d\t%d\n", (name in recorded) ? recorded[name] : "0", i-1, name, first, limit
                    }
                }
            ' - "${profile}" | LC_ALL=C sort -t $'\t' -k1,1nr -k2,2n
        ) || return 2
        ranked_names=()
        ranked_costs=()
        while IFS=$'\t' read -r cost index name first limit; do
            starts+=("${first}")
            limits+=("${limit}")
            ranked_names+=("${name}")
            ranked_costs+=("${cost}")
            if [[ "${cost}" != 0 ]]; then profiled_count=$((profiled_count + 1)); fi
        done <<< "${ranked_rows}"
        (( ${#ranked_names[@]} == ${#names[@]} )) || return 2
        names=("${ranked_names[@]}")
        costs=("${ranked_costs[@]}")
        index=0
    fi

    width=$(( (${#names[@]} + groups - 1) / groups ))
    for (( group=0; group<groups; group++ )); do
        shard_patterns[group]=''
        shard_counts[group]=0
        group_costs[group]=0
        group_unknown[group]=0
    done
    for name in "${names[@]}"; do
        if [[ "${layout}" == cost-lpt ]]; then
            group=${starts[index]}
            for (( priority=group+1; priority<limits[index]; priority++ )); do
                if (( costs[index] == 0 )); then
                    # A partial profile says nothing about the cost of new
                    # roots. Spread them first by count so an old profile
                    # cannot funnel all new tests into one slow batch.
                    if (( group_unknown[priority] < group_unknown[group] ||
                          (group_unknown[priority] == group_unknown[group] && group_costs[priority] < group_costs[group]) )); then
                        group=${priority}
                    fi
                elif (( group_costs[priority] < group_costs[group] )); then
                    group=${priority}
                fi
            done
        else
            group=$(( index % groups ))
        fi
        if [[ "${layout}" == contiguous ]]; then group=$(( index / width )); fi
        # Names are literal roots, not caller-supplied regular expressions.
        escaped=${name//\\/\\\\}
        for meta in '.' '[' ']' '(' ')' '{' '}' '*' '+' '?' '^' '$' '|'; do
            escaped=${escaped//"${meta}"/\\"${meta}"}
        done
        if (( shard_counts[group] > 0 )); then shard_patterns[group]+=$'\n'; fi
        shard_patterns[group]+="${escaped}"
        shard_counts[group]=$(( shard_counts[group] + 1 ))
        if [[ "${layout}" == cost-lpt ]]; then
            group_costs[group]=$(( group_costs[group] + costs[index] ))
            if (( costs[index] == 0 )); then
                group_unknown[group]=$(( group_unknown[group] + 1 ))
            fi
        fi
        index=$((index + 1))
    done
    for (( group=0; group<groups; group++ )); do
        shard_costs[group]=${group_costs[group]}
        shard_unknown[group]=${group_unknown[group]}
    done
    for (( group=0; group<groups; group++ )); do
        # Factor the leading word of sorted literal roots. Large packages
        # approach Linux's per-argument limit even with multiple shards.
        # Stream the join rather than repeatedly rewriting a growing pattern.
        alternatives=${shard_patterns[group]}
        if (( shard_counts[group] > 1 )); then
            local sorted
            sorted=$(LC_ALL=C sort <<< "${alternatives}") || return 2
            alternatives=$(LC_ALL=C awk '
                {
                    match($0, /^(Test|Example|Fuzz)[A-Z]?[a-z]*/)
                    prefix = substr($0, 1, RLENGTH)
                    if (prefix != previous) {
                        printf "%s%s(", (NR == 1 ? "" : ")|"), prefix
                        previous = prefix
                    } else {
                        printf "|"
                    }
                    printf "%s", substr($0, RLENGTH+1)
                }
                END { if (NR) printf ")" }
            ' <<< "${sorted}") || alternatives=$(paste -sd '|' - <<< "${sorted}") || return 2
        fi
        shard_patterns[group]="^(${alternatives})$"
    done
    test_count=${#names[@]}
}

# list_embedded_cluster_test_packages prints every requested test package whose
# race test binary transitively depends on pkg/embed. Keep this derived from the
# Go test dependency graph: a hand-maintained directory list inevitably misses
# new embedded-cluster owners and lets them compete with parallel race tests.
function list_embedded_cluster_test_packages() {
    if (( $# == 0 )); then
        echo "Usage: list_embedded_cluster_test_packages PACKAGE [PACKAGE...]" >&2
        return 2
    fi

    local embed_package
    local discovered_packages
    local template
    local -a tags_args=()

    if [[ -n "${TAGS:-}" ]]; then
        tags_args=(-tags "${TAGS}")
    fi
    # Package discovery does not consume build metadata.  Disable VCS
    # stamping so this also works from source archives and temporary module
    # fixtures that do not have a .git directory (Go 1.24+ otherwise makes
    # `go list -test` fail while trying to obtain VCS status).
    local -a build_args=(-buildvcs=false)
    embed_package=$(go list ${GO_MODULE_MODE:-} "${build_args[@]}" "${tags_args[@]}" ./pkg/embed) || return $?

    template='{{ if eq .ImportPath "'"${embed_package}"'" }}{{ .ImportPath }}{{ "\n" }}{{ end }}{{ $owner := .ForTest }}{{ range .Deps }}{{ if eq . "'"${embed_package}"'" }}{{ $owner }}{{ "\n" }}{{ end }}{{ end }}'
    discovered_packages=$(go list ${GO_MODULE_MODE:-} "${build_args[@]}" -race -test \
        "${tags_args[@]}" -f "${template}" "$@") || return $?

    printf '%s\n' "${discovered_packages}" | sed '/^$/d' | LC_ALL=C sort -u
}

# list_ut_shard_stages is the single source of truth for the race-UT shard
# contract. Keep the all-suite path explicit so a newly introduced stage cannot
# run only in UT_SHARD=all while being silently absent from every CI shard.
function list_ut_shard_stages() {
    if (( $# != 1 )); then
        echo "Usage: list_ut_shard_stages SHARD" >&2
        return 2
    fi

    case "$1" in
        all)
            printf '%s\n' light hnsw serial embedded heavy plan
            ;;
        light)
            printf '%s\n' light hnsw
            ;;
        issues)
            printf '%s\n' serial
            ;;
        embedded)
            printf '%s\n' embedded
            ;;
        heavy-plan)
            printf '%s\n' heavy plan
            ;;
        *)
            echo "Unknown UT shard '$1'" >&2
            return 2
            ;;
    esac
}

function should_run_ut_stage() {
    if (( $# != 1 )); then
        echo "Usage: should_run_ut_stage STAGE" >&2
        UT_SHARD_ROUTING_ERROR=1
        return 2
    fi

    if ! list_ut_shard_stages all | grep -Fxq "$1"; then
        echo "Unknown UT stage '$1'" >&2
        UT_SHARD_ROUTING_ERROR=1
        return 2
    fi

    local selected_stages
    if ! selected_stages=$(list_ut_shard_stages "${UT_SHARD:-all}"); then
        UT_SHARD_ROUTING_ERROR=1
        return 2
    fi
    printf '%s\n' "${selected_stages}" | grep -Fxq "$1"
}

# validate_complete_partition proves that the supplied groups are a disjoint,
# complete partition of the authoritative item scope. It is cheap enough to run
# before every shard and makes routing or discovery drift fail closed instead of
# producing a green run with missing or duplicated coverage.
function validate_complete_partition() {
    if (( $# < 3 )); then
        echo "Usage: validate_complete_partition LABEL EXPECTED GROUP [GROUP...]" >&2
        return 2
    fi

    local label=$1
    local expected=$2
    shift 2
    local group
    local package

    {
        while IFS= read -r package; do
            if [[ -n "${package}" ]]; then
                printf 'expected\t%s\n' "${package}"
            fi
        done <<< "${expected}"

        for group in "$@"; do
            while IFS= read -r package; do
                if [[ -n "${package}" ]]; then
                    printf 'actual\t%s\n' "${package}"
                fi
            done <<< "${group}"
        done
    } | awk -F '\t' -v label="${label}" '
        $1 == "expected" { expected[$2]++; next }
        $1 == "actual" { actual[$2]++; next }
        END {
            failed = 0
            for (package in expected) {
                if (expected[package] != 1) {
                    print label " occurs " expected[package] " times in expected scope: " package > "/dev/stderr"
                    failed = 1
                }
                if (!(package in actual)) {
                    print "Missing " label " from partition: " package > "/dev/stderr"
                    failed = 1
                }
            }
            for (package in actual) {
                if (!(package in expected)) {
                    print "Unexpected " label " in partition: " package > "/dev/stderr"
                    failed = 1
                }
                if (actual[package] != 1) {
                    print label " occurs " actual[package] " times in partition: " package > "/dev/stderr"
                    failed = 1
                }
            }
            exit failed
        }
    '
}
