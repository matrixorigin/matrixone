#!/usr/bin/env bash
# Use a disposable cluster. See docs/cn/json_array_upgrade_42.md.
set -euo pipefail

phase=${1:?expected seed, upgrade, rebuild or verify followed by mysql options}
shift
client=(mysql "$@" --batch --raw --skip-column-names)
sql() { "${client[@]}" -D json_array_upgrade -e "$1"; }
expect() {
    local actual
    actual=$(sql "$1")
    if [[ $actual != "$2" ]]; then
        printf '%s\nexpected [%s], got [%s]\n' "$1" "$2" "$actual" >&2
        exit 1
    fi
}

create_pairs() {
    sql "CREATE TABLE $1 (
        id INT PRIMARY KEY, a JSON, b JSON,
        same BOOL GENERATED ALWAYS AS (a = b) $2,
        KEY ix_same (same));
        INSERT INTO $1 (id,a,b) VALUES (1,'[]','[2]'),(2,'[]','[]');"
}

check_reads() {
    local table=$1 value=$2 ids=$3 hint query plan
    for hint in FORCE IGNORE; do
        query="SELECT id FROM $table $hint INDEX (ix_same) WHERE same=$value ORDER BY id"
        plan=$(sql "EXPLAIN $query")
        if [[ $hint == FORCE ]]; then
            grep -F "Index Table Scan on $table.ix_same" <<<"$plan"
        else
            grep -F "Table Scan on json_array_upgrade.$table" <<<"$plan"
            if grep -Fq 'Index Table Scan' <<<"$plan"; then
                echo "Unexpected index access for $query" >&2
                exit 1
            fi
        fi
        expect "$query" "$ids"
    done
}

if [[ $phase == seed ]]; then
    "${client[@]}" -e 'CREATE DATABASE json_array_upgrade'
else
    # The service accepts SQL before the target catalog upgrade completes.
    expect "SELECT state FROM mo_catalog.mo_version
            WHERE version='4.0.6' AND version_offset>=13
            ORDER BY version_offset DESC LIMIT 1" 2
fi
for kind in stored virtual; do
    table=pairs_$kind
    mismatch="SELECT id FROM $table IGNORE INDEX (ix_same) WHERE NOT (same <=> (a=b)) ORDER BY id"
    case $phase in
        seed)
            create_pairs "$table" "$kind"
            expect "$mismatch" ''
            check_reads "$table" true $'1\n2'
            ;;
        upgrade)
            expect "$mismatch" 1
            check_reads "$table" true $'1\n2'
            create_pairs "fresh_$kind" "$kind"
            check_reads "fresh_$kind" false 1
            check_reads "fresh_$kind" true 2
            sql "INSERT INTO $table (id,a,b) VALUES (3,'[]','[2]')"
            check_reads "$table" false 3
            ;;
        rebuild)
            sql "UPDATE $table SET a=a;
                 ALTER TABLE $table DROP INDEX ix_same;
                 CREATE INDEX ix_same ON $table(same);"
            ;;
        verify)
            expect "$mismatch" ''
            check_reads "$table" false $'1\n3'
            check_reads "$table" true 2
            ;;
        *) echo "Unknown phase $phase" >&2; exit 2 ;;
    esac
done
