"""Stopped upgrade, CN loss and physical recovery for restricted Instant ADD.

Run on an isolated Linux host. See docs/guides/instant-add-column.md for
the pinned motr fixture, release digest, invocation and evidence directory.
"""

import argparse
from contextlib import contextmanager
import csv
import hashlib
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import pymysql

import issue_31433_upgrade as qa


BASE = ((1, 17), (2, 22), (3, 17))
EVOLVED = tuple(row + (None,) for row in BASE) + ((4, 17, 40),)
SELECT = "SELECT * FROM evolution.t ORDER BY id"
SWITCH = "SELECT CAST(@@global.enable_instant_add_column AS SIGNED)"
ADD = "ALTER TABLE evolution.t ADD COLUMN added INT DEFAULT NULL, ALGORITHM=INSTANT"


def prepare(name):
    for port in range(26701, 26791):
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind((qa.HOST, port))
    qa.RUN = Path(tempfile.mkdtemp(prefix=f"instant-{name}-", dir=Path.cwd()))
    (qa.RUN / "tmp").mkdir()
    qa.configs()
    qa.note("workdir", str(qa.RUN))


def connect(port):
    return pymysql.connect(
        host=qa.HOST, port=port, user="dump",
        password=os.environ.get("MO_QA_BOOTSTRAP_PASSWORD", chr(49) * 3),
        autocommit=True, connect_timeout=3, read_timeout=90, write_timeout=10,
    )


def query(conn, stmt):
    with conn.cursor() as cursor:
        cursor.execute(stmt)
        return cursor.fetchall()


@contextmanager
def peer(binary, phase, expected_sha):
    # Keep the peer's data, sockets, RPC range and identity separate from CN1.
    cfg = (qa.RUN / "cn.toml").read_text()
    for old, new in [
        ("9761714b", "9761714c"), ("26740", "26770"), ("26701", "26702"),
        ("./mysql.sock", "./peer.sock"), ('"./data"', '"./peer"'),
        ("./data/local", "./peer/local"),
    ]:
        if cfg.count(old) != 1:
            raise RuntimeError(f"unexpected CN template for {old}")
        cfg = cfg.replace(old, new)
    (qa.RUN / "peer.toml").write_text(cfg)
    env = dict(os.environ, GOMAXPROCS="2", GOMEMLIMIT="600MiB", TMPDIR=str(qa.RUN / "tmp"))
    env["LD_LIBRARY_PATH"] = str(binary.parent / "lib") + os.pathsep + env.get("LD_LIBRARY_PATH", "")
    with (qa.RUN / f"{phase}-peer.log").open("wb") as log:
        process = subprocess.Popen([binary, "-cfg", "peer.toml"], cwd=qa.RUN,
                                   env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 95
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    conn = connect(26702)
                except pymysql.MySQLError:
                    time.sleep(1)
                    continue
                with conn:
                    ((actual,),) = query(conn, "SELECT GIT_VERSION()")
                    if len(actual) < 7 or not expected_sha.startswith(actual.lower()):
                        raise AssertionError(f"unexpected peer version {actual}")
                    qa.note(f"{phase} CN2 binary", actual)
                    yield conn, process
                return
            raise RuntimeError(f"{phase} peer failed to start")
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=25)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if sys.exc_info()[0] is None:
                expected = -signal.SIGKILL if phase == "fault" else 0
                qa.equal(f"{phase} CN2 exit", process.returncode, expected)


def identity():
    ids = qa.sql("SELECT rel_id FROM mo_catalog.mo_tables WHERE account_id=0 "
                 "AND reldatabase='evolution' AND relname='t'")
    objects = qa.sql("SELECT object_name FROM metadata_scan('evolution.t','id') m ORDER BY object_name")
    if len(ids) != 1 or not objects:
        raise AssertionError((ids, objects))
    return ids, objects


def verified(path):
    data = path.read_bytes()
    if hashlib.sha256(data).digest() != Path(str(path) + ".sha256").read_bytes():
        raise AssertionError(f"checksum mismatch for {path}")
    return data


def restore_files(archive):
    # Full DISK-V2 backups only. Copy the manifest's files into a fresh shared
    # directory. Neither the source WAL nor its local caches follow the data.
    verified(archive / "mo_meta")
    hk = archive / "hakeeper/hk_data"
    verified(hk)
    tae = archive / "tae"
    manifest = verified(tae / "tae_list").decode().splitlines()
    if not manifest:
        raise AssertionError("empty backup")
    for name, size, digest, _, _ in csv.reader(manifest):
        if Path(name).is_absolute() or ".." in Path(name).parts:
            raise ValueError(name)
        target = qa.RUN / "data/shared" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(tae / name, target)
        with target.open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != digest or target.stat().st_size != int(size):
            raise AssertionError(f"bad backup entry {name}")
    with (qa.RUN / "log.toml").open("a") as config:
        config.write(f'\n[logservice.BootstrapConfig.restore]\nfile-path = "{hk}"\n')
    qa.note("verified backup entries", len(manifest))


def backup(name):
    archive = qa.RUN / name
    qa.sql(f"BACKUP '{name}' FILESYSTEM '{archive}' PARALLELISM '2'")
    verified(archive / "mo_meta")
    return archive


def run(old, new, sha):
    prepare("source")
    with qa.cluster(old, "release", qa.OLD_SHA), peer(old, "release", qa.OLD_SHA) as (cn, _):
        qa.sql("CREATE DATABASE evolution")
        qa.sql("CREATE TABLE evolution.t(id INT PRIMARY KEY, v INT DEFAULT 17)")
        qa.sql("INSERT INTO evolution.t(id) VALUES(1)")
        qa.sql("SELECT mo_ctl('dn','flush','evolution.t')")
        qa.sql("SELECT mo_ctl('dn','checkpoint','')")
        # One durable object and a committed tail after the checkpoint.
        query(cn, "INSERT INTO evolution.t VALUES(2,22)")
        qa.equal("release rows", qa.sql(SELECT), BASE[:2])
        qa.equal("release CDC preflight", qa.sql("SELECT COUNT(*) FROM mo_catalog.mo_cdc_task"), ((0,),))
        original = identity()
    shutil.copytree(qa.RUN / "data", qa.RUN / "stopped-data")
    with qa.cluster(new, "upgrade", sha):
        qa.equal("default off", qa.sql(SWITCH), ((0,),))
        qa.equal("upgrade rows", qa.sql(SELECT), BASE[:2])
        qa.equal("release object", identity(), original)
        qa.sql("INSERT INTO evolution.t(id) VALUES(3)")
        qa.equal("legacy default", qa.sql(SELECT), BASE)
        before = backup("before")
        qa.sql("SET GLOBAL enable_instant_add_column=1")
        with peer(new, "fault", sha) as (cn, process):
            stable = identity()
            query(cn, ADD)
            qa.equal("Instant preserves IDs", identity(), stable)
            query(cn, "INSERT INTO evolution.t(id,added) VALUES(4,40)")
            process.kill()
            process.wait(timeout=10)
        qa.equal("surviving CN", qa.sql(SELECT), EVOLVED)
        qa.sql("SET GLOBAL enable_instant_add_column=0")
        with peer(new, "rejoin", sha) as (cn, _):
            qa.equal("rejoined CN", query(cn, SELECT), EVOLVED)
            qa.equal("global off on peer", query(cn, SWITCH), ((0,),))
            query(cn, "INSERT INTO evolution.t(id,added) VALUES(5,50)")
        after = backup("after")
        qa.sql("INSERT INTO evolution.t(id) VALUES(6)")
    with qa.cluster(new, "restart", sha):
        qa.equal("source restart", qa.sql(SELECT), EVOLVED + ((5, 17, 50), (6, 17, None)))
    for name, archive, rows in [("before", before, BASE), ("after", after, EVOLVED + ((5, 17, 50),))]:
        prepare(name)
        restore_files(archive)
        with qa.cluster(new, name, sha):
            qa.equal(f"{name} switch", qa.sql(SWITCH), ((0,),))
            qa.equal(f"{name} physical restore", qa.sql(SELECT), rows)
            if name == "before":
                qa.sql("SET GLOBAL enable_instant_add_column=1")
                qa.sql(ADD)
                qa.sql("SET GLOBAL enable_instant_add_column=0")
                rows = tuple(row + (None,) for row in rows)
            qa.sql("INSERT INTO evolution.t(id,added) VALUES(7,70)")
            qa.equal(f"{name} restored writes", qa.sql(SELECT), rows + ((7, 17, 70),))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("sha")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, qa.stop_on_signal)
    run(args.release.resolve(), args.candidate.resolve(), args.sha)
