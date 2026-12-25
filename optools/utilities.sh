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

set -o nounset                                  # Treat unset variables as an error

# Avoid spawning date for every checkpoint and log record. Bash before
# 4.2 (including the macOS system shell) needs the external formatter.
function format_ut_time() {
    if (( BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 2) )); then
        printf -v "$1" "%($2)T" -1
    else
        printf -v "$1" '%s' "$(date "+$2")"
    fi
}

function logger_base() {
    if [[ $# != 3 ]]; then
        echo "The number of argument is incorrect"
        exit 1
    fi
    local level=$1
    local msg=$2
    local log="$G_WKSP/$3"
    local fn_stack=(${FUNCNAME[*]})
    local fn_name=""
    if [[ ${#fn_stack[*]} == 2 ]] && [[ 'mlog' == ${fn_stack[0]} ]]; then
        fn_name=${fn_stack[1]}
    else
        fn_name="${fn_stack[@]:0-2:1}"
    fi
    case $level in
        ERR|WRN|INF) ;;
        *) echo "Msg level is incorrect"; exit 1;;
    esac
    local timestamp
    format_ut_time timestamp '%Y-%m-%d %H:%M:%S %z'
    echo -e "[$timestamp] [$fn_name] [$level] $msg" | tee -a "$log"
}

function horiz_rule() {
    str='='
    num=60
    v=$(printf "%-${num}s" "$str")
    echo "#${v// /=}"
}

function get_container_id(){
	if [[ -f /proc/self/cgroup ]]; then
		local id
		IFS=/ read -r _ _ id _ < /proc/self/cgroup || return
		printf '%s\n' "${id:0:16}"
	else
		hostname
	fi
}

function cmd_timeout { 
    cmd="$1"; timeout="$2";
    grep -qP '^\d+$' <<< $timeout || timeout=60

    ( 
        eval "$cmd" &
        child=$!
        trap -- "" SIGTERM 
        (       
            sleep $timeout
            kill $child 2> /dev/null 
        ) &     
        wait $child
    )
}

format_ut_time G_TS '%Y%m%d%H%M%S'
G_STAGE="${UT_WORKDIR:-$HOME}/scratch"
G_CONT_ID=$(get_container_id)
G_WKSP=$G_STAGE/$G_CONT_ID
if [[ ! -d $G_WKSP ]]; then mkdir -p "$G_WKSP"; fi

OSTYPE_PREFIX=${OSTYPE%%[-(0-9)]*}
