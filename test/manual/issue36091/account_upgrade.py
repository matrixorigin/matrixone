"""Cold upgrade of retained account recovery records (#36091, #31433).

Use an isolated host, PyMySQL and the local cluster helpers from matrixorigin/motr
at 5f05d4afd048b0c7e180dd5a3fa0d1799a9ef6a4 (#562). Both mo-service builds must
report their Git commits. Run in a scratch directory with ports 26701-26762 free:

    PYTHONPATH=/path/to/motr/.github/qa python3 /path/to/account_upgrade.py \
        /path/to/v4.2.9/mo-service /path/to/new/mo-service NEW_FULL_SHA

The printed directory retains the synthetic cluster, logs and checks.jsonl.
"""

import argparse
from datetime import datetime, timezone
from pathlib import Path
import signal
import socket
import tempfile

import pymysql

import issue_31433_upgrade as qa


LIVE = "qa36091_live"
REUSED = "qa36091_reused"
ORIGINAL = ((1, "before_snapshot"),)
REPLACEMENT = ((99, "new_owner"),)


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f +00:00")


def records(name, identity, active):
    qa.equal(f"{name} snapshot owner", qa.sql(
        f"SELECT obj_id FROM mo_catalog.mo_snapshots WHERE sname='s_{name}'"
    ), ((identity,),))
    qa.equal(f"{name} PITR owner and status", qa.sql(
        f"SELECT obj_id, pitr_status FROM mo_catalog.mo_pitr WHERE pitr_name='p_{name}'"
    ), ((identity, active),))


def seed(name):
    qa.open_account(name)
    identity = qa.account_id(name)
    qa.create_rows(name, ORIGINAL[0])
    qa.sql(f"CREATE SNAPSHOT s_{name} FOR ACCOUNT {name}")
    qa.sql(f"CREATE PITR p_{name} FOR ACCOUNT {name} RANGE 2 'h'")
    point = now()
    qa.sql("INSERT INTO qa_history.t VALUES (2, 'later')", name)
    records(name, identity, 1)
    return identity, point


def drop(name, recovery_owner):
    qa.sql(f"DROP ACCOUNT {name}")
    qa.absent_account(f"{name} dropped", name)
    records(name, recovery_owner, 0)


def check_replacement(identity, replacement, point):
    snapshot = f"RESTORE ACCOUNT {REUSED} {{SNAPSHOT='s_{REUSED}'}}"
    pitr = f"RESTORE ACCOUNT {REUSED} FROM PITR p_{REUSED}"
    for statement in (snapshot, f"{snapshot} TO ACCOUNT {REUSED}",
                      f"{pitr} '{point}'", f"{pitr} '{now()}'"):
        try:
            qa.sql(statement)
        except pymysql.MySQLError as exc:
            if exc.args[0] != 20101 or "account identity changed" not in str(exc):
                raise
            qa.note(statement, "account identity changed")
        else:
            raise AssertionError(f"unexpected success: {statement}")
        qa.equal("replacement identity", qa.account_id(REUSED), replacement)
        qa.rows("replacement rows", REUSED, REPLACEMENT)
    records(REUSED, identity, 0)


def recover(identity, point):
    qa.equal("upgraded identity", qa.account_id(LIVE), identity)
    qa.rows("upgraded rows", LIVE, ORIGINAL + ((2, "later"),))
    records(LIVE, identity, 1)
    drop(LIVE, identity)
    qa.sql(f"RESTORE ACCOUNT {LIVE} {{SNAPSHOT='s_{LIVE}'}}")
    restored = qa.account_id(LIVE)
    qa.note("snapshot restore ID", restored)
    qa.equal("new snapshot restore identity", restored != identity, True)
    qa.rows("snapshot recovery", LIVE, ORIGINAL)
    drop(LIVE, identity)
    qa.sql(f"RESTORE ACCOUNT {LIVE} FROM PITR p_{LIVE} '{point}'")
    recovered = qa.account_id(LIVE)
    qa.note("PITR restore ID", recovered)
    qa.equal("new PITR restore identity", recovered not in (identity, restored), True)
    qa.rows("PITR recovery", LIVE, ORIGINAL)
    return recovered


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    parser.add_argument("new_sha")
    args = parser.parse_args()
    for port in range(26701, 26763):
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind((qa.HOST, port))
    qa.RUN = Path(tempfile.mkdtemp(prefix="issue36091-", dir=Path.cwd()))
    print(qa.RUN, flush=True)
    (qa.RUN / "tmp").mkdir()
    qa.configs()
    signal.signal(signal.SIGTERM, qa.stop_on_signal)
    with qa.cluster(args.old.resolve(), "old", qa.OLD_SHA):
        live, live_point = seed(LIVE)
        old, old_point = seed(REUSED)
        # Leave both stale records on disk before the first upgraded boot.
        drop(REUSED, old)
        qa.open_account(REUSED)
        replacement = qa.account_id(REUSED)
        qa.equal("replacement has a new ID", replacement != old, True)
        qa.create_rows(REUSED, REPLACEMENT[0])
        qa.rows("replacement before upgrade", REUSED, REPLACEMENT)
        records(REUSED, old, 0)
    with qa.cluster(args.new.resolve(), "upgrade", args.new_sha):
        qa.equal("upgraded replacement identity", qa.account_id(REUSED), replacement)
        qa.rows("upgraded replacement", REUSED, REPLACEMENT)
        records(REUSED, old, 0)
        check_replacement(old, replacement, old_point)
        recovered = recover(live, live_point)
    with qa.cluster(args.new.resolve(), "restart", args.new_sha):
        qa.equal("recovered identity after restart", qa.account_id(LIVE), recovered)
        qa.rows("recovered rows after restart", LIVE, ORIGINAL)
        records(LIVE, live, 0)
        check_replacement(old, replacement, old_point)
        for name in (LIVE, REUSED):
            qa.sql(f"DROP PITR p_{name}")
            qa.sql(f"DROP SNAPSHOT s_{name}")
            qa.sql(f"DROP ACCOUNT {name}")
            qa.absent_account(f"{name} removed", name)
            for table, key, prefix in (("mo_pitr", "pitr_name", "p"), ("mo_snapshots", "sname", "s")):
                qa.equal(f"{name} {table} cleanup", qa.sql(
                    f"SELECT COUNT(*) FROM mo_catalog.{table} WHERE {key}='{prefix}_{name}'"
                ), ((0,),))


if __name__ == "__main__":
    main()
