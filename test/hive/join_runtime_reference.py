"""Check JOIN results and count physical S3 file opens with and without filters.

Run with spark-submit using the M2 lab environment. The same objects represent
different logical partitions through the catalog and the Stage path.
"""
import json
import secrets
import sys
from pathlib import Path

import boto3
from pyspark.sql import SparkSession
from mo_reference import connect
from partition_pruning_observer import observe_reads


def run(lab):
    cfg = json.loads((lab / "credentials.json").read_text())
    tag = "hiverf_" + secrets.token_hex(6)
    uri = f"s3a://{cfg['bucket']}/{tag}"
    s3 = boto3.client("s3", endpoint_url=cfg["endpoint"], region_name="us-east-1",
                      aws_access_key_id=cfg["access_key"], aws_secret_access_key=cfg["secret_key"])
    spark = (SparkSession.builder.appName("Hive JOIN file opens")
             .config("spark.hadoop.hive.metastore.uris", "thrift://127.0.0.1:19083")
             .enableHiveSupport().getOrCreate())
    counts = []
    failures = []
    objects = []
    partitions = 8
    copies = 8
    try:
        spark.sql(f"CREATE DATABASE {tag} LOCATION :u", args={"u": uri})
        spark.sql(f"CREATE EXTERNAL TABLE {tag}.events (id INT) PARTITIONED BY (p INT) "
                  "STORED AS PARQUET LOCATION :u", args={"u": uri + "/hms"})
        # Different payloads make a stale/inverted membership visible in results.
        for p in range(partitions):
            expected_id = 11 if p % 2 == 0 else 22
            src = next((lab / f"parquet-{expected_id}").glob("part-*.parquet")).read_bytes()
            for n in range(copies):
                key = f"{tag}/data/p={p}/{n}.parquet"
                s3.put_object(Bucket=cfg["bucket"], Key=key, Body=src)
                objects.append({"Key": key})
            spark.sql(f"ALTER TABLE {tag}.events ADD PARTITION (p={partitions-1-p}) LOCATION :u",
                      args={"u": f"{uri}/data/p={p}"})
        with observe_reads(cfg["endpoint"]) as (endpoint, events):
            with connect(16001) as conn, conn.cursor() as cur:
                cur.execute(f"CREATE DATABASE {tag}")
                cur.execute(f"USE {tag}")
                cur.execute(f"CREATE STAGE {tag} URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,"
                            "'AWS_SECRET_KEY'=%s,'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                            (f"s3://{cfg['bucket']}/{tag}/", cfg["access_key"], cfg["secret_key"], endpoint))
                cur.execute(f"CREATE HIVE CATALOG {tag} WITH (metastore_uri='thrift://127.0.0.1:19083',"
                            f"storage_stage='{tag}')")
                cur.execute(f"CREATE EXTERNAL TABLE reg FROM HIVE CATALOG {tag} DATABASE {tag} TABLE events")
                cur.execute("CREATE EXTERNAL TABLE pathscan (id INT, p INT) "
                            f"INFILE{{'filepath'='stage://{tag}/data/', 'format'='parquet', "
                            "'hive_partitioning'='true','hive_partition_columns'='p'}")
                cur.execute("CREATE EXTERNAL TABLE textscan (id INT, p LONGTEXT) "
                            f"INFILE{{'filepath'='stage://{tag}/data/', 'format'='parquet', "
                            "'hive_partitioning'='true','hive_partition_columns'='p'}")
            for port in (16001, 16002):
                with connect(port) as conn, conn.cursor() as cur:
                    cur.execute(f"USE {tag}")
                    cur.execute("CREATE TEMPORARY TABLE dim(p INT)")
                    cur.execute("INSERT INTO dim VALUES (5),(5),(NULL)")
                    for table in ("pathscan", "reg"):
                        query = f"SELECT e.id,e.p FROM {table} e JOIN dim d ON e.p=d.p ORDER BY e.id"
                        data_id = 22 if table == "pathscan" else 11
                        want = ((data_id, 5),) * (2*copies)
                        for off in (True, False):
                            cur.execute("SET SESSION optimizer_hints=%s", ("runtimeFilter=1" if off else "",))
                            cur.execute("EXPLAIN " + query)
                            logical = [r[0] for r in cur.fetchall()]
                            cur.execute("EXPLAIN PHYPLAN " + query)
                            physical = [r[0] for r in cur.fetchall()]
                            start = len(events)
                            cur.execute(query)
                            assert cur.fetchall() == want, (port, table, "inner")
                            opened = sorted({e["path"] for e in events[start:] if e["method"] == "GET" and
                                             e["path"].endswith(".parquet") and e["status"] in (200, 206)})
                            counts.append(dict(port=port, table=table, disabled=off, files=opened,
                                               logical=logical, physical=physical))
                            print(f"CN {port} {table} disabled={off} distinct_file_opens={len(opened)}", flush=True)
                        baseline, enabled = [len(r["files"]) for r in counts[-2:]]
                        if baseline != len(objects) or enabled < copies or enabled >= baseline:
                            failures.append((port, table, baseline, enabled))
                        cur.execute(f"SELECT COUNT(*) FROM {table} e LEFT JOIN dim d ON e.p=d.p")
                        assert cur.fetchone() == (len(objects)+copies,)
                        cur.execute(f"SELECT COUNT(*) FROM {table} e WHERE NOT EXISTS "
                                    "(SELECT 1 FROM dim d WHERE d.p=e.p)")
                        assert cur.fetchone() == (len(objects)-copies,)
                        cur.execute(f"PREPARE q FROM 'SELECT e.id,e.p FROM {table} e JOIN dim d "
                                    "ON e.p=d.p WHERE d.p>=? ORDER BY e.id'")
                        for threshold, rows in ((5,want), (6,()), (1,want)):
                            cur.execute("SET @t=%s", (threshold,))
                            cur.execute("EXECUTE q USING @t")
                            assert cur.fetchall() == rows
                        cur.execute("DEALLOCATE PREPARE q")
                    # Keep one matching value alongside an oversized native
                    # key. The optional file filter must PASS, while the join
                    # retains its authoritative hash table and exact results.
                    cur.execute("CREATE TEMPORARY TABLE wide_dim(p LONGTEXT)")
                    cur.execute("INSERT INTO wide_dim VALUES ('5'),(REPEAT('x',2097152))")
                    cur.execute("SELECT MAX(OCTET_LENGTH(p)) FROM wide_dim")
                    assert cur.fetchone() == (2097152,)
                    wide = "SELECT e.id,e.p FROM textscan e JOIN wide_dim d ON e.p=d.p ORDER BY e.id"
                    for lanes in ('default','one'):
                        if lanes == 'one':
                            cur.execute('SET max_dop=1')
                        for disabled in (True,False):
                            cur.execute("SET SESSION optimizer_hints=%s", ("runtimeFilter=1" if disabled else "",))
                            if not disabled:
                                cur.execute("EXPLAIN "+wide)
                                assert any('Runtime Filter Probe' in r[0] for r in cur.fetchall())
                            start = len(events)
                            cur.execute(wide)
                            assert cur.fetchall() == ((22,'5'),)*copies, (port,lanes,disabled)
                            opened = {e["path"] for e in events[start:] if e["method"] == "GET" and
                                      e["path"].endswith(".parquet") and e["status"] in (200,206)}
                            assert len(opened)==len(objects), (port,lanes,disabled,len(opened))
                        print(f"PASS wide TEXT fallback, matching result, {len(opened)} opens, CN {port}, {lanes}",flush=True)
                    cur.execute("DROP TABLE wide_dim")
                    cur.execute("DROP TABLE dim")
        assert not failures, failures
    finally:
        (lab / (tag + "-report.json")).write_text(json.dumps(counts, indent=2))
        with connect(16001) as conn, conn.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS {tag}")
            cur.execute(f"DROP HIVE CATALOG IF EXISTS {tag}")
            cur.execute(f"DROP STAGE IF EXISTS {tag}")
        spark.sql(f"DROP DATABASE IF EXISTS {tag} CASCADE")
        if objects:
            s3.delete_objects(Bucket=cfg["bucket"], Delete={"Objects":objects})
        spark.stop()


if __name__ == "__main__":
    run(Path(sys.argv[1]))
