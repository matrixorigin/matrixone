"""Probe the committed setting on each side of the ADD read barrier."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import signal
import sys
import time

import pymysql

from recovery import peer, prepare, qa, query, SWITCH


def check_order(conn, point, stmt, reject):
    sql = qa.sql
    sql(f"SELECT add_fault_point('{point}','1:1::','wait',0,'')")
    sql(f"SELECT add_fault_point('probe_wait',':::','getwaiters',0,'{point}')")
    with ThreadPoolExecutor(max_workers=1) as executor:
        job = executor.submit(sql, stmt)
        try:
            deadline = time.monotonic() + 20
            while sql("SELECT trigger_fault_point('probe_wait')") != ((1,),):
                if job.done() or time.monotonic() > deadline:
                    raise RuntimeError(f"missing waiter {point}")
                time.sleep(.05)
            query(conn, "SET GLOBAL enable_instant_add_column=0")
            qa.equal("OFF committed at peer", query(conn, SWITCH), ((0,),))
            qa.equal(f"OFF committed with {point} held", sql("SELECT trigger_fault_point('probe_wait')"), ((1,),))
        finally:
            sql(f"SELECT remove_fault_point('{point}')")
            sql("SELECT remove_fault_point('probe_wait')")
        try:
            job.result(timeout=45)
        except pymysql.MySQLError as exc:
            if not reject or 'disabled by enable_instant_add_column' not in str(exc):
                raise
            qa.note("OFF before barrier rejected explicit")
        else:
            if reject:
                raise AssertionError("late Instant accepted")
            qa.note("OFF after barrier retained prior setting")


def run(binary, sha):
    prepare("barrier")
    with qa.cluster(binary, "target", sha), peer(binary, "peer", sha) as (conn, _):
        sql = qa.sql
        sql("CREATE DATABASE evolution")
        sql("SELECT enable_fault_injection()")
        try:
            for phase in ("before", "after"):
                table = f"t_{phase}"
                sql("SET GLOBAL enable_instant_add_column=1")
                sql(f"CREATE TABLE evolution.{table}(id INT PRIMARY KEY)")
                sql(f"INSERT INTO evolution.{table} VALUES(1)")
                check_order(conn, f"instant-add-{phase}-admission-lock:{table}",
                            f"ALTER TABLE evolution.{table} ADD v INT, ALGORITHM=INSTANT", phase == "before")
                expected = ((1,),) if phase == "before" else ((1, None),)
                qa.equal(f"{phase} rows", sql(f"SELECT * FROM evolution.{table}"), expected)
        finally:
            sql("SELECT disable_fault_injection()")
            sql("SET GLOBAL enable_instant_add_column=0")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, qa.stop_on_signal)
    run(Path(sys.argv[1]).resolve(), sys.argv[2])
