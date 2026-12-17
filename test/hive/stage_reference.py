"""Run S3 Stage + path-discovered Hive partitions against the dedicated lab."""

import json
import secrets
import sys
from contextlib import ExitStack
from pathlib import Path

import boto3
import pymysql

from mo_reference import connect


def reject(cursor, sql, fragment):
    try:
        cursor.execute(sql)
        cursor.fetchall()
    except pymysql.MySQLError as err:
        assert fragment in str(err).lower(), (fragment, err)
        return
    raise AssertionError("unexpected success: " + sql)


def external(name, uri, columns):
    return (f"CREATE EXTERNAL TABLE {name} (id INT, region VARCHAR(64)) "
            f"INFILE{{'filepath'='{uri}', 'format'='parquet', 'hive_partitioning'='true',"
            f"'hive_partition_columns'='{columns}'}}")


def check(lab):
    cfg = json.loads((lab / "credentials.json").read_text())
    tag = "hivestage_" + secrets.token_hex(5)
    root, nested, fs_stage = tag + "_root", tag + "_child", tag + "_file"
    origin = f"stage://{nested}/p/"
    endpoint, key, secret, bucket = [cfg[k] for k in ("endpoint", "access_key", "secret_key", "bucket")]
    s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                      aws_access_key_id=key, aws_secret_access_key=secret)
    for version, region, n in [("a", "west", 11), ("b", "east", 22)]:
        part = next((lab / f"parquet-{n}").glob("part-*.parquet"))
        s3.upload_file(str(part), bucket, f"{tag}/{version}/dataset/p/region={region}/{n}.parquet")
    with ExitStack() as resources:
        cur = resources.enter_context(resources.enter_context(connect(16001)).cursor())
        reader = resources.enter_context(resources.enter_context(connect(16002)).cursor())
        cur.execute(f"CREATE DATABASE {tag}")
        try:
            cur.execute(f"USE {tag}")
            reader.execute(f"USE {tag}")
            cur.execute(f"CREATE STAGE {root} URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,"
                        "'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                        (f"s3://{bucket}/{tag}/a/", key, secret, endpoint))
            cur.execute(f"CREATE STAGE {nested} URL='stage://{root}/dataset/' ENABLE=true")
            cur.execute(f"CREATE STAGE {fs_stage} URL='file:///unused/' ENABLE=true")
            cur.execute(external("byname", origin, "region"))
            cur.execute(external("inferred", origin, "auto"))
            cur.execute("SHOW CREATE TABLE inferred")
            ddl = cur.fetchone()[1]
            assert origin in ddl and "region" in ddl
            assert all(item not in ddl for item in (endpoint, key, secret, bucket))
            cur.execute(ddl.replace("`inferred`", "`replayed`", 1))
            cur.execute("SELECT rel_createsql FROM mo_catalog.mo_tables WHERE reldatabase=%s "
                        "AND relname='inferred' AND account_id=current_account_id()", (tag,))
            raw = cur.fetchone()[0]
            assert origin in raw and all(item not in raw for item in (endpoint, key, secret, bucket))
            for client in (cur, reader):
                for table in ("byname", "inferred", "replayed"):
                    client.execute(f"SELECT id,region FROM {table} WHERE region='west'")
                    assert client.fetchall() == ((11, "west"),)
            for uri, error in [(f"stage://{root}/../private/", "dot segments"),
                               (f"stage://{root}/%2e%2e/private/", "dot segments"),
                               (f"stage://{root}/p/?x=1", "query"),
                               (f"stage://{fs_stage}/p", "s3-backed")]:
                reject(cur, external("invalid", uri, "region"), error)
            reader.execute("SET hive_partition_cache_ttl=300")
            reader.execute("PREPARE cached_scan FROM 'SELECT id,region FROM byname'")
            reader.execute("EXECUTE cached_scan")
            assert reader.fetchall() == ((11, "west"),)
            cur.execute(f"ALTER STAGE {nested} SET ENABLE=false")
            reject(reader, "EXECUTE cached_scan", "disabled")
            cur.execute(f"ALTER STAGE {nested} SET ENABLE=true")
            # Prepared SQL must rebind both the nested reference and the source root.
            cur.execute(f"ALTER STAGE {root} SET URL=%s", (f"s3://{bucket}/{tag}/b/",))
            reader.execute("EXECUTE cached_scan")
            assert reader.fetchall() == ((22, "east"),)
            # Rotating only the secret must also invalidate cached listings.
            rotate = (f"ALTER STAGE {root} SET CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,"
                      "'AWS_REGION'='us-east-1','ENDPOINT'=%s}")
            cur.execute(rotate, (key, secrets.token_hex(32), endpoint))
            try:
                reader.execute("EXECUTE cached_scan")
                reader.fetchall()
            except pymysql.MySQLError as err:
                assert any(x in str(err).lower() for x in ("403", "credential", "signature", "denied"))
            else:
                raise AssertionError("rotated credential was ignored")
            cur.execute(rotate, (key, secret, endpoint))
            reader.execute("EXECUTE cached_scan")
            assert reader.fetchall() == ((22, "east"),)
            cur.execute(f"DROP STAGE {root}")
            reject(reader, "EXECUTE cached_scan", "not found")
            print("PASS two CNs, explicit and inferred partitions, SHOW CREATE replay, no stored credentials,"
                  " bounded S3 roots, nested Stage rebinding, revocation and credential rotation")
        finally:
            cur.execute(f"DROP DATABASE {tag}")
            for name in (nested, root, fs_stage):
                cur.execute(f"DROP STAGE IF EXISTS {name}")


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve())
