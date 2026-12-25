#!/usr/bin/env bash
# Copyright 2026 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Build MO and this tool from the checkout, get the TPC-H generator, and compare
# MO with DuckDB. Usage: run.sh WORK_DIR [auto options, such as --scale 1]
# TPCH_TOOLS=DIR uses an existing generator; MO_BINARY=FILE skips building MO.
set -euo pipefail
[ $# -ge 1 ] || { sed -n '16,18s/^# //p' "$0"; exit 1; }
here=$(cd "$(dirname "$0")" && pwd)
source=$(cd "$here/../.." && pwd)
mkdir -p "$1"
work=$(cd "$1" && pwd)
shift
for tool in git go gcc g++ make systemd-run; do
  command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 1; }
done
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}

revision=32f1c1b92d1664dba542e927d23d86ffa57aa253
version=2.14.0
tools=${TPCH_TOOLS:-$work/dbgen}
if [ -n "${TPCH_TOOLS:-}" ]; then
  revision=${TPCH_TOOLS_REVISION:?set the generator commit}
  version=${TPCH_TOOLS_VERSION:?set the generator version}
elif [ ! -x "$tools/qgen" ] || [ ! -x "$tools/dbgen" ]; then
  [ -d "$tools" ] || git clone --quiet https://github.com/electrum/tpch-dbgen "$tools"
  git -C "$tools" checkout --quiet "$revision"
  # Make QGEN print row limits in the syntax that both engines use.
  sed -i 's/where rownum <= %d;/limit %d;/' "$tools/tpcd.h"
  make -C "$tools" MACHINE=LINUX DATABASE=ORACLE >"$work/dbgen.log" 2>&1 || { tail "$work/dbgen.log" >&2; exit 1; }
fi

# Build MO only when its source changed: a new binary cannot reuse loaded data.
binary=${MO_BINARY:-$source/mo-service}
build="user-supplied binary"
if [ -z "${MO_BINARY:-}" ]; then
  changes=$(git -C "$source" status --porcelain --untracked-files=no -- . ':!optools' ':!docs')
  build="make build"
  [ -z "$changes" ] || build="make build with uncommitted changes"
  state="$(git -C "$source" rev-parse HEAD) $(git -C "$source" diff HEAD -- . ':!optools' ':!docs' | sha256sum)"
  if [ ! -x "$binary" ] || [ "$(cat "$work/mo-build" 2>/dev/null)" != "$state $(sha256sum <"$binary")" ]; then
    make -C "$source" build
    echo "$state $(sha256sum <"$binary")" >"$work/mo-build"
  fi
fi
(cd "$here" && GOWORK=off go build -mod=readonly -o "$work/tpch-compare" .)
exec "$work/tpch-compare" auto --work-dir "$work" --tools-dir "$tools" --generator-revision "$revision" \
  --generator-version "$version" --mo-source "$source" --mo-binary "$binary" --mo-build "$build" "$@"
