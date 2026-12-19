#!/usr/bin/env bash
# Run on an isolated cluster. See docs/cn/uncompress_upgrade_42.md.
set -euo pipefail

phase=${1:?expected seed, upgrade, reencode or verify followed by mysql client options}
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
    local table=$1 index=$2 predicate=$3 expected=$4 hint query plan
    for hint in FORCE IGNORE; do
        query="SELECT id FROM $table $hint INDEX ($index) WHERE $predicate ORDER BY id"
        plan=$(sql "EXPLAIN $query")
        if [[ $hint == FORCE ]]; then
            grep -F "Index Table Scan on $table.$index" <<<"$plan"
        else
            grep -F "Table Scan on uncompress_upgrade.$table" <<<"$plan"
            if grep -Fq 'Index Table Scan' <<<"$plan"; then
                echo "Unexpected index access for $query" >&2
                exit 1
            fi
        fi
        expect "$query" "$expected"
    done
}

# Separate UNIQUE keys so each generated column must reject a duplicate.
create_keys() {
    sql "CREATE TABLE $1 (
        id INT PRIMARY KEY, s VARCHAR(12),
        n BIGINT GENERATED ALWAYS AS (OCTET_LENGTH(COMPRESS(s))) $2,
        h VARCHAR(128) GENERATED ALWAYS AS (HEX(COMPRESS(s))) $2,
        UNIQUE KEY uk_n (n), KEY ix_h (h));
        INSERT INTO $1 (id,s) VALUES (1,'Hello');"
}

rebuild_keys() {
    local table=$1
    # Require a real change in the writer, including on a zlib-to-zlib switch.
    expect "SELECT COUNT(*) FROM $table WHERE id=1 AND n<>OCTET_LENGTH(COMPRESS(s))
            AND h<>HEX(COMPRESS(s))" 1
    sql "UPDATE $table SET s=s;
         ALTER TABLE $table DROP INDEX uk_n;
         ALTER TABLE $table DROP INDEX ix_h;
         CREATE UNIQUE INDEX uk_n ON $table(n);
         CREATE INDEX ix_h ON $table(h);"
}

check_keys() {
    local table=$1 failure
    expect "SELECT id FROM $table WHERE s='Hello' AND n=OCTET_LENGTH(COMPRESS(s))
            AND h=HEX(COMPRESS(s))" 1
    check_reads "$table" uk_n "n=OCTET_LENGTH(COMPRESS('Hello'))" 1
    check_reads "$table" ix_h "h=HEX(COMPRESS('Hello'))" 1
    sql "INSERT INTO $table (id,s) VALUES (3,'a')"
    expect "SELECT id FROM $table WHERE s='a' AND n=OCTET_LENGTH(COMPRESS(s))
            AND h=HEX(COMPRESS(s))" 3
    sql "DELETE FROM $table WHERE id=3"
    # A new primary key and no other UNIQUE constraints isolate uk_n.
    if failure=$(sql "INSERT INTO $table (id,s) VALUES (2,'Hello')" 2>&1); then
        echo "Duplicate generated key accepted in $table" >&2
        exit 1
    fi
    grep -F 'ERROR 1062 ' <<<"$failure"
    expect "SELECT id FROM $table ORDER BY id" 1
}

case $phase in
    seed)
        "${client[@]}" -e 'SELECT VERSION()' | grep -F 'MatrixOne-v4.2.9'
        "${client[@]}" -e 'CREATE DATABASE uncompress_upgrade'
        sql "CREATE TABLE frames (
            id INT PRIMARY KEY, payload BLOB,
            n BIGINT GENERATED ALWAYS AS (OCTET_LENGTH(UNCOMPRESS(payload))) STORED,
            KEY ix_n (n));
            INSERT INTO frames (id,payload) VALUES
            (1,COMPRESS(REPEAT('A',40000))),(2,COMPRESS('abc')),(3,NULL),(4,UNHEX('0100000007'));"
        expect 'SELECT n FROM frames ORDER BY id' $'NULL\n3\nNULL\nNULL'
        check_reads frames ix_n n=40000 ''
        create_keys encoded_stored STORED
        create_keys encoded_virtual VIRTUAL
        check_keys encoded_stored
        check_keys encoded_virtual
        exit 0
        ;;
    upgrade)
        expect 'SELECT n,OCTET_LENGTH(UNCOMPRESS(payload)) FROM frames WHERE id=1' $'NULL\t40000'
        sql "INSERT INTO frames (id,payload) VALUES (5,COMPRESS(REPEAT('A',40000)))"
        check_reads frames ix_n n=40000 5
        sql 'UPDATE frames SET payload=payload;
             ALTER TABLE frames DROP INDEX ix_n;
             CREATE INDEX ix_n ON frames(n);'
        rebuild_keys encoded_stored
        rebuild_keys encoded_virtual
        create_keys encoded_fresh STORED
        ;;
    reencode)
        for table in encoded_stored encoded_virtual encoded_fresh; do
            rebuild_keys "$table"
        done
        ;;
    verify) ;;
    *) echo 'expected seed, upgrade, reencode or verify' >&2; exit 2 ;;
esac

expect 'SELECT n FROM frames IGNORE INDEX (ix_n) ORDER BY id' $'40000\n3\nNULL\nNULL\n40000'
expect 'SELECT COUNT(*) FROM frames IGNORE INDEX (ix_n)
        WHERE NOT (n <=> OCTET_LENGTH(UNCOMPRESS(payload)))' 0
check_reads frames ix_n n=40000 $'1\n5'
for table in encoded_stored encoded_virtual encoded_fresh; do
    check_keys "$table"
done
