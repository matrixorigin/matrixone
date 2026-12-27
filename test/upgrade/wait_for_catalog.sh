#!/usr/bin/env bash
# SQL can accept connections before the 4.2.9 -> 4.2.10 upgrade finishes.
# Check the latest attempt so an older Ready row cannot mask an upgrade.
set -euo pipefail

deadline=$((SECONDS + 120))
while (( SECONDS < deadline )); do
    catalog=$(mysql "$@" --batch --raw --skip-column-names -e '
        SELECT version, version_offset, state FROM mo_catalog.mo_version
        ORDER BY create_at DESC, version_offset DESC LIMIT 1')
    if [[ $catalog == $'4.0.6\t6\t2' ]]; then
        exit 0
    fi
    sleep 1
done
printf 'Expected ready catalog 4.0.6 offset 6, got [%s]\n' "${catalog:-missing}" >&2
exit 1
