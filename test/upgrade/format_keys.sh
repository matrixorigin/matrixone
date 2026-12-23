#!/usr/bin/env bash
# Use a disposable cluster. Pass mysql connection options after the phase.
# Run seed on 4.2.9, stop all services, upgrade, wait for the catalog upgrade,
# run upgrade, restart the upgraded cluster, then run verify.
set -euo pipefail

phase=${1:?expected seed, upgrade or verify followed by mysql options}
shift
client=(mysql "$@" --batch --raw --skip-column-names)
db=format_key_upgrade
sql() { "${client[@]}" -D "$db" -e "$1"; }
expect() {
    local actual
    actual=$(sql "$1")
    if [[ $actual != "$2" ]]; then
        printf '%s\nexpected [%s], got [%s]\n' "$1" "$2" "$actual" >&2
        exit 1
    fi
}
duplicate() {
    local err
    if err=$(sql "$1" 2>&1) || [[ $err != *"ERROR 1062 "* ]]; then
        printf 'expected duplicate key for %s, got [%s]\n' "$1" "$err" >&2
        exit 1
    fi
}
check_key() {
    local table=$1 key=$2 hint
    duplicate "INSERT INTO $table(id,d) SELECT 3,d FROM $table WHERE id=1"
    duplicate "UPDATE $table SET d=$3 WHERE id=2"
    for hint in FORCE IGNORE; do
        expect "SELECT id FROM $table $hint INDEX(uk) WHERE g='$key' ORDER BY id" 1
        expect "SELECT id FROM $table $hint INDEX(uk) WHERE g='4' ORDER BY id" 2
    done
    expect "SELECT COUNT(*) FROM $table" 2
}
definition="(id INT PRIMARY KEY, d DECIMAL(6,1),
    g VARCHAR(30) GENERATED ALWAYS AS (FORMAT(d,0,'en_US')) STORED, UNIQUE KEY uk(g))"

case "$phase" in
    seed)
        "${client[@]}" -e "CREATE DATABASE $db"
        sql "CREATE TABLE tie $definition; CREATE TABLE control_case $definition;
            CREATE TABLE both_keys $definition;
            INSERT INTO tie(id,d) VALUES(1,2.5),(2,4.1);
            INSERT INTO control_case(id,d) VALUES(1,2.4),(2,4.1);
            INSERT INTO both_keys(id,d) VALUES(1,2.5),(2,3.1)"
        ;;
    upgrade)
        expect "SELECT FORMAT(CAST(2.5 AS DECIMAL(6,1)),0,'en_US')" 3
        check_key tie 2 2.5
        sql "ALTER TABLE tie ADD COLUMN extra INT DEFAULT 7, ALGORITHM=COPY;
            UPDATE both_keys SET d=d;
            CREATE TABLE fresh $definition;
            INSERT INTO fresh(id,d) VALUES(1,2.5),(2,4.1)"
        # Re-declaring the expression deliberately opts in to the new rule.
        # Both source values would now map to 3. A failed rebuild must leave
        # the old rows and their unique index intact.
        duplicate "ALTER TABLE both_keys MODIFY COLUMN g VARCHAR(30)
            GENERATED ALWAYS AS (FORMAT(d,0,'en_US')) STORED"
        ;;
    verify) ;;
    *) exit 2 ;;
esac

check_key tie 2 2.5
check_key control_case 2 2.4
for hint in FORCE IGNORE; do
    expect "SELECT id FROM both_keys $hint INDEX(uk) WHERE g='2'" 1
    expect "SELECT id FROM both_keys $hint INDEX(uk) WHERE g='3'" 2
done
if [[ $phase != seed ]]; then
    check_key fresh 3 2.5
fi
