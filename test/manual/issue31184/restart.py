"""Exercise catalog DDL across SIGKILL on an isolated local test cluster.

Start Log, TN and CN1 only. Install PyMySQL, then run from the cluster directory:
  python restart.py 6001 6002 ./mo-service -cfg cn2.toml
Use direct CN SQL ports and a fresh data directory. The remaining arguments
must launch CN2 in the foreground. Only that child is killed and restarted.
"""

import os
import subprocess
import sys
import time
import uuid

import pymysql


def connect(port):
    return pymysql.connect(host="127.0.0.1", port=port, user="dump",
                           password=os.getenv("MO_PASSWORD", "111"),
                           autocommit=True, connect_timeout=3, read_timeout=150)


def query(port, sql):
    with connect(port) as conn, conn.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def wait_for_sql(child, port):
    for _ in range(120):
        if child.poll() is not None:
            raise RuntimeError("CN2 exited during startup")
        try:
            query(port, "select 1")
            return
        except pymysql.OperationalError:
            time.sleep(0.5)
    raise TimeoutError("CN2 SQL startup")


def interrupt_stream(child, port, tag):
    with connect(port) as conn:
        cursor = conn.cursor(pymysql.cursors.SSCursor)
        cursor.execute(f"select /*{tag}*/ result, repeat('x',4096) "
                       "from generate_series(1,200000) g")
        if cursor.fetchone() is None:
            raise AssertionError("empty stream")
        for _ in range(20):
            if any(tag in str(row) for row in query(port, "show processlist")):
                child.kill()
                child.wait(timeout=15)
                # The peer is dead. Do not let PyMySQL drain a closed socket.
                cursor._result.unbuffered_active = False
                cursor.close()
                return
            time.sleep(0.05)
        raise AssertionError("stream not observed")


def run(survivor, owner, command):
    prefix = "ddl_" + uuid.uuid4().hex[:10]
    source, control, offline, online = [prefix + suffix for suffix in
                                        ("_src", "_ctl", "_off", "_on")]
    child = subprocess.Popen(command, stdout=sys.stderr)
    try:
        wait_for_sql(child, owner)
        query(owner, f"create database {source}")
        query(owner, f"create table {source}.t(id int primary key)")
        query(owner, f"insert into {source}.t values(1)")
        if query(survivor, f"select * from {source}.t") != ((1,),):
            raise AssertionError("cross-CN setup")
        query(survivor, f"create database {control}")
        query(survivor, f"drop database {control}")
        interrupt_stream(child, owner, prefix + "_stream")
        try:
            query(survivor, f"create database {offline}")
        except pymysql.MySQLError as error:
            if error.args[0] != 20702:
                raise
            print("Owner unavailable, DDL rejected", error)
        else:
            print("DDL succeeded during outage, check for allocator takeover")
            query(survivor, f"drop database {offline}")

        child = subprocess.Popen(command, stdout=sys.stderr)
        wait_for_sql(child, owner)
        # No warm-up DDL or client retry. Exercise both first attempts.
        errors = []
        for sql in (f"create database {online}", f"drop database {source}"):
            try:
                query(survivor, sql)
                print("OK", sql)
            except pymysql.MySQLError as error:
                errors.append((sql, error))
        if errors:
            raise AssertionError(errors)
        names = {row[0] for row in query(survivor, "show databases")}
        if names.intersection((source, control, offline, online)) != {online}:
            raise AssertionError("unexpected catalog state")
        query(survivor, f"drop database {online}")
    finally:
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=60)


if __name__ == "__main__":
    run(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3:])
