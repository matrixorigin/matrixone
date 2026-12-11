"""Validate tenant-local Hive aliases and authorization on a disposable MO lab."""

import json
import secrets
import sys
from pathlib import Path

import pymysql

from mo_reference import connect


def login(tenant, user, password):
    return pymysql.connect(host="127.0.0.1", port=16002, user=f"{tenant}:{user}",
                           password=password, autocommit=True, read_timeout=90)


def denied(cursor, sql, fragments):
    try:
        cursor.execute(sql)
    except pymysql.MySQLError as exc:
        message = str(exc).lower()
        if any(fragment in message for fragment in fragments):
            return
        raise
    raise AssertionError(f"unexpected success for {sql}")


def check(root):
    cfg = json.loads((root / "credentials.json").read_text())
    password = secrets.token_hex(24)
    tag = secrets.token_hex(4)
    tenants = [f"hive34069_{tag}_{suffix}" for suffix in ("a", "b")]
    created = []
    create = ("CREATE HIVE CATALOG lake WITH "
              "(metastore_uri='thrift://127.0.0.1:19083',storage_stage='hive_store')")
    alias = "CREATE EXTERNAL TABLE events FROM HIVE CATALOG lake DATABASE hive34069 TABLE events"
    scan = "SELECT id,region FROM reports.events ORDER BY id"
    stage_table = ("CREATE EXTERNAL TABLE reports.stage_paths (id int,region varchar(64)) "
                   "INFILE{'filepath'='stage://hive_store/events/','format'='parquet',"
                   "'hive_partitioning'='true','hive_partition_columns'='region'}")
    with connect(16002) as system, system.cursor() as syscur:
        try:
            for tenant in tenants:
                syscur.execute(f"CREATE ACCOUNT {tenant} ADMIN_NAME='admin' IDENTIFIED BY %s", (password,))
                created.append(tenant)
                with login(tenant, "admin", password) as conn, conn.cursor() as cur:
                    cur.execute("SHOW HIVE CATALOGS")
                    assert not cur.fetchall()
                    cur.execute("CREATE DATABASE reports")
                    cur.execute("USE reports")
                    cur.execute("CREATE STAGE hive_store URL=%s CREDENTIALS={'AWS_KEY_ID'=%s,"
                                "'AWS_SECRET_KEY'=%s,'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                                (f"s3://{cfg['bucket']}/", cfg['access_key'], cfg['secret_key'], cfg['endpoint']))
                    cur.execute(create)
                    cur.execute(alias)
                    cur.execute(stage_table)
                    cur.execute("CREATE ROLE lake_reader")
                    cur.execute("CREATE USER viewer IDENTIFIED BY %s", (password,))
                    cur.execute("GRANT lake_reader TO viewer")
                    cur.execute("GRANT SELECT ON TABLE reports.events TO lake_reader")
                    cur.execute("GRANT CREATE TABLE ON DATABASE reports TO lake_reader")
            # Both accounts intentionally own a catalog and alias with identical
            # names. A subscribed table must never rebind its publisher's
            # identity to the subscriber's local catalog and stage.
            with login(tenants[0], "admin", password) as source, source.cursor() as publisher:
                publisher.execute(f"CREATE PUBLICATION lake_pub DATABASE reports TABLE events, stage_paths ACCOUNT {tenants[1]}")
            with login(tenants[1], "admin", password) as dest, dest.cursor() as subscriber:
                subscriber.execute(f"CREATE DATABASE remote_reports FROM {tenants[0]} PUBLICATION lake_pub")
                denied(subscriber, "SELECT id FROM remote_reports.events", ("hive catalog aliases through a subscription",))
                denied(subscriber, "SELECT id FROM remote_reports.stage_paths", ("through a subscription",))
                subscriber.execute("DROP DATABASE remote_reports")
            with login(tenants[0], "admin", password) as source, source.cursor() as publisher:
                publisher.execute("DROP PUBLICATION lake_pub")
            with login(tenants[0], "viewer", password) as user, user.cursor() as reader, \
                    login(tenants[0], "admin", password) as admin, admin.cursor() as mgr:
                reader.execute("SET ROLE lake_reader")
                reader.execute(scan)
                assert reader.fetchall() == ((11, "west"), (22, "east"))
                for stmt in [create.replace("lake WITH", "other WITH"), "DROP HIVE CATALOG lake",
                             "SHOW HIVE CATALOGS", alias.replace("TABLE events FROM","TABLE reports.unauthorized FROM")]:
                    denied(reader, stmt, ("privilege", "permission", "account admin", "access denied"))
                # A local CREATE TABLE grant permits a normal table but cannot
                # map an ungranted HMS table, including during planning.
                reader.execute("CREATE TABLE reports.local_write (n int)")
                # An ordinary local CREATE TABLE grantee can use existing Stage
                # file access. Path discovery includes unregistered directories.
                reader.execute(stage_table.replace("reports.stage_paths", "reports.reader_stage"))
                reader.execute("SELECT id,region FROM reports.reader_stage ORDER BY id")
                assert reader.fetchall() == ((22, "east"), (33, "orphan"))
                private_alias = ("CREATE EXTERNAL TABLE reports.ungranted FROM HIVE CATALOG lake "
                                 "DATABASE hive34069 TABLE plain")
                denied(reader, private_alias, ("account admin",))
                denied(reader, "PREPARE map_private FROM '" + private_alias + "'", ("account admin",))
                denied(reader, "PREPARE map_missing FROM '" + private_alias.replace("CATALOG lake", "CATALOG no_such_catalog") + "'",
                       ("account admin",))
                denied(reader, "EXPLAIN " + private_alias, ("syntax",))
                # Preparation under an admin role does not carry that grant if
                # the same session changes role before execution.
                mgr.execute("GRANT lake_reader TO admin")
                mgr.execute("PREPARE admin_map FROM '" + private_alias + "'")
                mgr.execute("SET ROLE lake_reader")
                denied(mgr, "EXECUTE admin_map", ("account admin", "privilege"))
                mgr.execute("SET ROLE accountadmin")
                mgr.execute("DEALLOCATE PREPARE admin_map")
                mgr.execute("ALTER STAGE hive_store SET ENABLE=false")
                denied(reader, scan, ("disabled", "not enabled"))
                mgr.execute("ALTER STAGE hive_store SET ENABLE=true")
                reader.execute(scan)
                assert len(reader.fetchall()) == 2
                rotate = ("ALTER STAGE hive_store SET CREDENTIALS={'AWS_KEY_ID'=%s,"
                          "'AWS_SECRET_KEY'=%s,'AWS_REGION'='us-east-1','ENDPOINT'=%s}")
                mgr.execute(rotate, (cfg["access_key"], secrets.token_hex(32), cfg["endpoint"]))
                denied(reader, scan, ("denied", "credential", "signature", "forbidden", "403", "hive object"))
                mgr.execute(rotate, (cfg["access_key"], cfg["secret_key"], cfg["endpoint"]))
                reader.execute(scan)
                assert reader.fetchall() == ((11, "west"), (22, "east"))
                mgr.execute("DROP HIVE CATALOG lake")
                denied(reader, scan, ("does not exist",))
                mgr.execute(create)
                denied(reader, scan, ("replaced", "stale"))
            with login(tenants[1], "admin", password) as conn, conn.cursor() as cur:
                cur.execute(scan)
                assert cur.fetchall() == ((11, "west"), (22, "east"))
            print("PASS two-tenant isolation, subscription rejection, SELECT grants, admin-only metadata, stage revocation and credential rotation, stale identity")
        finally:
            for tenant in reversed(created):
                syscur.execute(f"DROP ACCOUNT {tenant}")


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve())
