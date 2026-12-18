#!/usr/bin/env bash
# Run on an isolated cluster. See docs/cn/uncompress_upgrade_42.md.
set -euo pipefail

phase=${1:?expected seed, upgrade or verify followed by mysql client options}
shift
client=(mysql "$@" --batch --raw --skip-column-names)
sql() { "${client[@]}" -D uncompress_upgrade -e "$1"; }
expect() {
    local actual
    actual=$(sql "$1")
    if [[ $actual != "$2" ]]; then
        printf '%s\nexpected [%s], got [%s]\n' "$1" "$2" "$actual" >&2
        exit 1
    fi
}

# An index hint alone does not prove which access path was used.
check_reads() {
    local length=$1 expected=$2 query plan hint
    for hint in FORCE IGNORE; do
        query="SELECT id FROM frames $hint INDEX (ix_n) WHERE n=$length ORDER BY id"
        plan=$(sql "EXPLAIN $query")
        if [[ $hint == FORCE ]]; then
            grep -F 'Index Table Scan on frames.ix_n' <<<"$plan"
        else
            grep -F 'Table Scan on uncompress_upgrade.frames' <<<"$plan"
        fi
        expect "$query" "$expected"
    done
}

case $phase in
    seed)
        "${client[@]}" -e 'SELECT VERSION()' | grep -F 'MatrixOne-v4.2.9'
        "${client[@]}" -e 'CREATE DATABASE uncompress_upgrade'
        sql "CREATE TABLE frames (
            id INT PRIMARY KEY, payload BLOB,
            n INT GENERATED ALWAYS AS (OCTET_LENGTH(UNCOMPRESS(payload))) STORED,
            KEY ix_n (n));
            INSERT INTO frames (id,payload) VALUES
            (1,COMPRESS(REPEAT('A',40000))),(2,COMPRESS('abc')),(3,NULL),(4,UNHEX('0100000007'));"
        expect 'SELECT n FROM frames ORDER BY id' $'NULL\n3\nNULL\nNULL'
        check_reads 40000 ''
        exit 0
        ;;
    upgrade)
        expect 'SELECT n,OCTET_LENGTH(UNCOMPRESS(payload)) FROM frames WHERE id=1' $'NULL\t40000'
        # Fresh COMPRESS writes zlib (empty string produces empty bytes).
        # Replay the old raw frame as a control alongside an empty-payload row.
        sql "INSERT INTO frames (id,payload) VALUES
             (5,COMPRESS(REPEAT('A',40000))),
             (6,COMPRESS(REPEAT('A',40))),
             (8,COMPRESS(''));
             INSERT INTO frames (id,payload) SELECT 7,payload FROM frames WHERE id=1;"
        expect 'SELECT id,n,OCTET_LENGTH(UNCOMPRESS(payload)) FROM frames WHERE id>=5 ORDER BY id' \
            $'5\t40000\t40000\n6\t40\t40\n7\t40000\t40000\n8\tNULL\t0'
        check_reads 40000 $'5\n7'
        check_reads 40 6
        sql 'UPDATE frames SET payload=payload;
             ALTER TABLE frames DROP INDEX ix_n;
             CREATE INDEX ix_n ON frames(n);'
        ;;
    verify) ;;
    *) echo 'expected seed, upgrade or verify' >&2; exit 2 ;;
esac

expect 'SELECT n FROM frames IGNORE INDEX (ix_n) ORDER BY id' $'40000\n3\nNULL\nNULL\n40000\n40\n40000\nNULL'
expect 'SELECT COUNT(*) FROM frames IGNORE INDEX (ix_n)
        WHERE NOT (n <=> CASE WHEN OCTET_LENGTH(payload) = 0 THEN NULL
                              ELSE OCTET_LENGTH(UNCOMPRESS(payload)) END)' 0
check_reads 40000 $'1\n5\n7'
check_reads 40 6
