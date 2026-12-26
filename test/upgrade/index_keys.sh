#!/usr/bin/env bash
# Disposable cluster only. Run seed on 4.2.9, upgrade once the catalog is ready
# on the new binary and verify after a restart. Pass mysql options after phase.
set -euo pipefail

phase=${1:?expected seed, upgrade or verify followed by mysql options}
shift
client=(mysql "$@" --batch --raw --skip-column-names)
db=index_key_upgrade
sql() { "${client[@]}" -D "$db" -e "$1"; }
expect() {
    local actual
    actual=$(sql "$1")
    if [[ $actual != "$2" ]]; then
        printf '%s\nexpected [%s], got [%s]\n' "$1" "$2" "$actual" >&2
        exit 1
    fi
}
reject() {
    local err
    if err=$(sql "$1" 2>&1) || [[ $err != *"ERROR $2 "* || $err != *"${3:-}"* ]]; then
        printf 'expected %s %s for %s, got [%s]\n' "$2" "${3:-}" "$1" "$err" >&2
        exit 1
    fi
}

case "$phase" in
    seed)
        "${client[@]}" -e "CREATE DATABASE $db"
        sql "CREATE TABLE bytes_src(id INT PRIMARY KEY, k VARBINARY(12));
             INSERT INTO bytes_src VALUES (1,0xc3a941),(2,0xc3a942),(3,NULL),(4,NULL);
             ALTER TABLE bytes_src ADD UNIQUE INDEX uk(k(2));
             CREATE TABLE floats_src(k DOUBLE PRIMARY KEY, id INT);
             INSERT INTO floats_src VALUES(-0.0,1),(0.0,2),(1.5,3)"
        exit 0
        ;;
    upgrade)
        expect "SELECT COUNT(*) FROM (SELECT LEFT(HEX(k),4) FROM bytes_src
                WHERE k IS NOT NULL GROUP BY LEFT(HEX(k),4) HAVING COUNT(*)>1) d" 1
        expect "SELECT COUNT(*) FROM (SELECT k+0 FROM floats_src
                GROUP BY k+0 HAVING COUNT(*)>1) d" 1
        reject "INSERT INTO bytes_src VALUES(5,0xabcd)" 20105 "offline rebuild"
        reject "REPLACE INTO bytes_src VALUES(1,0xabcd)" 20105 "offline rebuild"
        reject "UPDATE bytes_src SET k=0xabcd WHERE id=1" 20105 "offline rebuild"
        reject "DELETE FROM bytes_src WHERE id=1" 20105 "offline rebuild"
        reject "ALTER TABLE bytes_src ADD COLUMN extra INT, ALGORITHM=COPY" 1062
        expect "SELECT id,HEX(k) FROM bytes_src ORDER BY id" $'1\tC3A941\n2\tC3A942\n3\tNULL\n4\tNULL'

        # Only this fixture authorizes new values for these two owners.
        sql "CREATE TABLE bytes_dst LIKE bytes_src;
             INSERT INTO bytes_dst SELECT id,IF(id=2,0xabcd,k) FROM bytes_src;
             CREATE TABLE floats_dst LIKE floats_src;
             INSERT INTO floats_dst SELECT IF(id=1,-2.0,k),id FROM floats_src"
        ;;
    verify) ;;
    *) exit 2 ;;
esac

expect "SELECT id,HEX(k) FROM bytes_dst ORDER BY id" $'1\tC3A941\n2\tABCD\n3\tNULL\n4\tNULL'
reject "INSERT INTO bytes_dst VALUES(5,0xc3a942)" 1062
reject "INSERT INTO floats_dst VALUES(-0.0,4)" 1062
expect "SELECT id FROM floats_dst WHERE k=0" 2
expect "SELECT a.id,b.id FROM floats_dst a JOIN floats_dst b ON a.k=b.k ORDER BY a.id" $'1\t1\n2\t2\n3\t3'
