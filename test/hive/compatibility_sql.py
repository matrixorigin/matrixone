"""Run with boto3 and PyMySQL after compatibility_fixture.py against the private lab."""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
from urllib.parse import parse_qs, unquote, urlsplit
import sys

import boto3
import pymysql
from mo_reference import connect


@contextmanager
def observe_reads(cfg, fixture):
    """Pass read-only requests to the private S3 lab; remove one fixture key on its first read."""
    backend = urlsplit(cfg["endpoint"])
    assert backend.scheme == "http" and backend.hostname == "127.0.0.1"
    bucket = cfg["bucket"]
    victim = f"{fixture['prefix']}/vanish/data"
    storage = boto3.client("s3", endpoint_url=cfg["endpoint"], aws_access_key_id=cfg["access_key"],
                           aws_secret_access_key=cfg["secret_key"], region_name="us-east-1")
    state = {"lists": [], "deleted": False, "s3_status": None}
    # Reinstall only the disposable victim so the SQL check can be repeated.
    storage.copy_object(Bucket=bucket, Key=victim,
                        CopySource={"Bucket": bucket, "Key": f"{fixture['prefix']}/evolved/region=b/000000_0"})

    class Observer(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # Presigned requests may contain credential material.

        def do_GET(self):
            target = urlsplit(self.path)
            path = unquote(target.path)
            qs = parse_qs(target.query)
            if "prefix" in qs:
                state["lists"].append(qs["prefix"][0])
            is_victim = path == f"/{bucket}/{victim}"
            if is_victim and not state["deleted"]:
                storage.delete_object(Bucket=bucket, Key=victim)
                state["deleted"] = True
            headers = dict(self.headers.items())
            upstream = http.client.HTTPConnection(backend.hostname, backend.port, timeout=30)
            try:
                upstream.request(self.command, self.path, headers=headers)
                res = upstream.getresponse()
                if is_victim:
                    state["s3_status"] = res.status
                self.send_response_only(res.status)
                for k, v in res.getheaders():
                    if k.lower() not in ("connection", "transfer-encoding"):
                        self.send_header(k, v)
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(res.read())
            finally:
                upstream.close()

        do_HEAD = do_GET

    server = ThreadingHTTPServer(("127.0.0.1", 0), Observer)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", state
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def rejected(cursor, statement, matches):
    try:
        cursor.execute(statement)
        cursor.fetchall()
    except pymysql.MySQLError as exc:
        if not any(m in str(exc).lower() for m in matches):
            raise
        return
    raise AssertionError("expected rejection: " + statement)


def check(lab):
    cfg = json.loads((lab / "credentials.json").read_text())
    oracle = json.loads((lab / "hive-compat-oracle.json").read_text())
    db = oracle["db"]
    stage = db + "_stage"
    catalog = db + "_catalog"
    with observe_reads(cfg, oracle) as (endpoint, state), connect(16001) as conn, conn.cursor() as cur:
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
        try:
            cur.execute(f"USE {db}")
            cur.execute(f"CREATE STAGE {stage} URL=%s CREDENTIALS={{'AWS_KEY_ID'=%s,'AWS_SECRET_KEY'=%s,"
                        "'AWS_REGION'='us-east-1','ENDPOINT'=%s} ENABLE=true",
                        (f"s3://{cfg['bucket']}/{oracle['prefix']}/", cfg["access_key"],
                         cfg["secret_key"], endpoint))
            cur.execute(f"CREATE HIVE CATALOG {catalog} WITH "
                        f"(metastore_uri='thrift://127.0.0.1:19083',storage_stage='{stage}')")
            for name in ("evolved", "empty_dir", "bad_file", "zero_bytes", "wrong_type", "empty_file", "vanish", "beyond", "bad_text", "bad_acid"):
                ddl = f"CREATE EXTERNAL TABLE {name} FROM HIVE CATALOG {catalog} DATABASE {db} TABLE {name}"
                if name == "bad_text":
                    rejected(cur, ddl, ("only ordinary hive parquet",))
                elif name == "bad_acid":
                    rejected(cur, ddl, ("transactional hive table",))
                else:
                    cur.execute(ddl)
            for port in (16001, 16002):
                with connect(port) as cn, cn.cursor() as reader:
                    reader.execute(f"USE {db}")
                    reader.execute("SELECT id,region,extra FROM evolved ORDER BY id")
                    assert [list(r) for r in reader.fetchall()] == oracle["expected"]
                    reader.execute("SELECT COUNT(*) FROM empty_dir")
                    assert reader.fetchall() == ((0,),)
                    reader.execute("SELECT COUNT(*) FROM empty_file")
                    assert reader.fetchall() == ((0,),)
                    rejected(reader, "SELECT * FROM wrong_type", ("incompatible with the parquet schema",))
                    rejected(reader, "SELECT * FROM zero_bytes", ("empty range", "parquet", "magic", "too small"))
                    before = list(state["lists"])
                    rejected(reader, "SELECT * FROM beyond", ("outside the configured stage",))
                    assert state["lists"] == before, "unauthorized LOCATION caused S3 listing"
                    rejected(reader, "SELECT * FROM bad_file", ("parquet", "magic", "too small"))
            rejected(cur, "SELECT * FROM vanish", ("file", "object", "not found", "404"))
            assert any(p.rstrip("/") == oracle["prefix"] + "/vanish" for p in state["lists"]), state
            assert state["deleted"] and state["s3_status"] == 404, state
            print("PASS both CNs match Spark evolution, empty, corrupt, ACID/TEXT, unauthorized LOCATION before LIST, actual 404 after LIST")
        finally:
            cur.execute(f"DROP DATABASE IF EXISTS {db}")
            cur.execute(f"DROP HIVE CATALOG IF EXISTS {catalog}")
            cur.execute(f"DROP STAGE IF EXISTS {stage}")


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve())
