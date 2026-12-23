#!/usr/bin/env python3
# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0 (the "License").
# You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
"""Read-only inventory for #35735. Requires PyMySQL and a tenant metadata reader.

Run once per tenant with DDL paused. The supplied account must see all target
tables. Output is JSON Lines. A finding is a review candidate, never a request
to change a row. Inspect full expressions, including indirect dependencies,
before deciding which columns and indexes need rebuilding. No data is scanned.
"""

import argparse
import getpass
import json
import re
import sys

import pymysql


def ident(name):
    return "`" + name.replace("`", "``") + "`"


def inventory(conn, database):
    query = """SELECT table_schema, table_name FROM information_schema.tables
               WHERE table_type = 'BASE TABLE' AND table_schema NOT IN
               ('information_schema','mo_catalog','mysql','system','system_metrics',
                'mo_task','mo_debug','mo_trace','performance_schema','sys')"""
    args = ()
    if database is not None:
        query += " AND table_schema = %s"
        args = (database,)
    with conn.cursor() as cur:
        cur.execute(query + " ORDER BY table_schema, table_name", args)
        tables = cur.fetchall()
        if database is not None and not tables:
            raise RuntimeError("No visible base tables in the requested database")
        for schema, table in tables:
            # 4.2.9 lacks CHECK_CONSTRAINTS and generation_expression may be
            # truncated. SHOW CREATE also retains composite index key order.
            cur.execute("SHOW CREATE TABLE " + ident(schema) + "." + ident(table))
            ddl = cur.fetchone()[1]
            if not re.search(r"\b(?:generated\s+always|check\s*\()", ddl, re.I):
                continue
            # Include all definitions on the table to retain transitive
            # dependencies and JSON comparisons without a literal [].
            yield {"schema": schema, "table": table, "ddl": ddl}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6001)
    parser.add_argument("--user", required=True)
    parser.add_argument("--database", help="restrict inventory to one database")
    args = parser.parse_args()
    with pymysql.connect(host=args.host, port=args.port, user=args.user,
                         password=getpass.getpass(), autocommit=True) as conn:
        count = 0
        for item in inventory(conn, args.database):
            print(json.dumps(item, ensure_ascii=False))
            count += 1
        print(f"Finished. {count} candidate tables. Review JSON comparisons, "
              "generated columns, CHECKs and dependent indexes.", file=sys.stderr)


if __name__ == "__main__":
    main()
