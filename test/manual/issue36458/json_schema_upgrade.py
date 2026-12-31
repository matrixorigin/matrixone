"""Cold upgrade of JSON Schema expressions (#36458).

Use an empty, isolated database instance and PyMySQL. Set MO_TEST_PASSWORD.
Run "python3 json_schema_upgrade.py seed --port PORT" on the published
predecessor (v4.2.9). Stop it cleanly, start the candidate on the same
storage, then run the command with "verify". Record the release tag and
both binary revisions. Pre-change main only covers development snapshots.
"""

import argparse
import json
import os

import pymysql


def check(cur, query, expected):
    cur.execute(query)
    rows = cur.fetchall()
    if rows != expected:
        raise AssertionError((query, rows, expected))


def flags(cur, stored, current):
    # The planner materializes both generated columns on write. The view
    # below evaluates the current functions independently of these values.
    check(cur, "SELECT id, saved, virtual_flag, JSON_SCHEMA_VALID(s,doc) FROM docs ORDER BY id",
          tuple((i, flag, flag, current[i - 1]) for i, flag in enumerate(stored, 1)))
    check(cur, "SELECT id, ok FROM audit_docs ORDER BY id", tuple(enumerate(current, 1)))
    for value in (0, 1):
        query = f"SELECT id FROM docs FORCE INDEX (by_flag) WHERE saved={value} ORDER BY id"
        cur.execute("EXPLAIN " + query)
        plan = cur.fetchall()
        if not any("Index Table Scan on docs.by_flag" in row[0] for row in plan):
            raise AssertionError(plan)
        check(cur, query, tuple((i,) for i, flag in enumerate(stored, 1) if flag == value))
    cur.execute("SELECT id, saved_report, report FROM audit_docs ORDER BY id")
    rows = cur.fetchall()
    if len(rows) != len(stored):
        raise AssertionError(rows)
    for i, saved, report in rows:
        for raw, valid in ((saved, stored[i - 1]), (report, current[i - 1])):
            expected = {"valid": True}
            if not valid:
                keyword = "type" if i == 1 else "enum"
                expected = {"valid": False, "schema-location": "#", "document-location": "#",
                            "schema-failed-keyword": keyword,
                            "reason": f"The JSON document location '#' failed requirement '{keyword}' at JSON Schema location '#'"}
            if json.loads(raw) != expected:
                raise AssertionError((i, raw, expected))


def expect_violation(cur, statement, constraint):
    try:
        cur.execute(statement)
    except pymysql.MySQLError as exc:
        if f"Check constraint '{constraint}' is violated" not in str(exc):
            raise
    else:
        raise AssertionError(statement)


# Use the same write on both sides of the upgrade. The JSON string "1"
# fails the old letter pattern, but the new grammar ignores inline flags.
PATTERN_INSERT = """INSERT INTO letters VALUES (2, '"1"')"""


def seed(cur):
    cur.execute("CREATE DATABASE issue36458")
    cur.execute("USE issue36458")
    cur.execute("""CREATE TABLE letters (
        id INT PRIMARY KEY, doc JSON,
        CONSTRAINT letters_guard CHECK (JSON_SCHEMA_VALID('{"pattern":"(?i)^[a-z]+$"}',doc))
    )""")
    cur.execute("""INSERT INTO letters VALUES (1, '"Abc"')""")
    expect_violation(cur, PATTERN_INSERT, "letters_guard")
    cur.execute("""CREATE TABLE docs (
        id INT PRIMARY KEY, s VARCHAR(100), doc JSON, guard_doc JSON,
        saved BOOL GENERATED ALWAYS AS (JSON_SCHEMA_VALID(s,doc)) STORED,
        virtual_flag BOOL GENERATED ALWAYS AS (JSON_SCHEMA_VALID(s,doc)) VIRTUAL,
        saved_report JSON GENERATED ALWAYS AS (JSON_SCHEMA_VALIDATION_REPORT(s,doc)) STORED,
        KEY by_flag (saved),
        CONSTRAINT integer_guard CHECK (JSON_SCHEMA_VALID('{"type":"integer"}',guard_doc))
    )""")
    cur.execute("""CREATE VIEW audit_docs AS SELECT id, saved_report,
        JSON_SCHEMA_VALID(s,doc) AS ok, JSON_SCHEMA_VALIDATION_REPORT(s,doc) AS report FROM docs""")
    cur.execute("""INSERT INTO docs (id,s,doc,guard_doc) VALUES
        (1,'{"type":"integer"}','1.0','1.0'),
        (2,'{"enum":[9007199254740993]}','9007199254740992','1'),
        (3,'{"enum":[9007199254740993]}','9007199254740993','1')""")
    flags(cur, (1, 1, 1), (1, 1, 1))


def verify(cur):
    cur.execute("USE issue36458")
    cur.execute(PATTERN_INSERT)
    check(cur, """SELECT id, JSON_SCHEMA_VALID('{"pattern":"(?i)^[a-z]+$"}',doc),
                  JSON_SCHEMA_VALID('{"pattern":"^[A-Za-z]+$"}',doc) FROM letters ORDER BY id""",
          ((1, 1, 1), (2, 1, 0)))
    flags(cur, (1, 1, 1), (0, 0, 1))
    for statement in (
        """INSERT INTO docs (id,s,doc,guard_doc) VALUES (4,'{}','1','1.0')""",
        "UPDATE docs SET guard_doc='1.0' WHERE id=1",
    ):
        expect_violation(cur, statement, "integer_guard")
    cur.execute("""INSERT INTO docs (id,s,doc,guard_doc) VALUES
        (4,'{"enum":[9007199254740993]}','9007199254740992','1')""")
    flags(cur, (1, 1, 1, 0), (0, 0, 1, 0))
    cur.execute("UPDATE docs SET guard_doc='1', doc=doc WHERE id IN (1,2)")
    flags(cur, (0, 0, 1, 0), (0, 0, 1, 0))
    cur.execute("ALTER TABLE docs DROP INDEX by_flag")
    cur.execute("ALTER TABLE docs ADD INDEX by_flag (saved)")
    flags(cur, (0, 0, 1, 0), (0, 0, 1, 0))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("seed", "verify"))
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    with pymysql.connect(host="127.0.0.1", port=args.port, user="root",
                         password=os.environ["MO_TEST_PASSWORD"], autocommit=True) as db:
        with db.cursor() as cursor:
            (seed if args.phase == "seed" else verify)(cursor)
