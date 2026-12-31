"""Compare equal ordinary and evolved data on a quiet, isolated Linux host."""

import argparse
import base64
import math
import os
from pathlib import Path
import re
import signal
from statistics import median
import struct
import time
from urllib.request import urlopen

from recovery import connect, prepare, qa, query


# rows per flush, flushes, extra INT columns, rows left in the appendable tail
SHAPES = {
    "baseline": (8192, 1, 0, 0),
    "objects": (2048, 4, 0, 0),
    "blocks": (32768, 1, 0, 0),
    "wide": (8192, 1, 16, 0),
    "tail": (8191, 1, 0, 1),
}
BATCH = 20


def layout(conn, table):
    ((detail,),) = query(conn, f"SELECT mo_ctl('dn','inspect','object -vvvv -t evolution.{table}')")
    # The target's pkg/objectio.ObjectStats consists of a 60-byte name,
    # 13-byte extent, row/block counts, zone map, sizes and flags.
    stats = []
    for line in detail.split("DATA\n", 1)[1].split("summary:", 1)[0].splitlines():
        if not line.strip():
            continue
        raw = base64.b64decode(line.split()[-1], validate=True)
        if len(raw) != 154:
            raise AssertionError(f"unexpected ObjectStats size {len(raw)}")
        stats.append((raw[-1] & 1, struct.unpack_from("<I", raw, 77)[0]))
    return sorted(stats)


def seed(conn, table, shape, ordinary):
    rows, count, width, tail = shape
    extra = "".join(f", c{i} INT" for i in range(width))
    last = ", added INT" if ordinary else ""
    query(conn, f"CREATE TABLE evolution.{table}(id INT PRIMARY KEY{extra}{last})")
    query(conn, f"SELECT mo_ctl('dn','inspect','merge switch off -t evolution.{table}')")
    for chunk in range(count):
        lo = chunk * rows + 1
        query(conn, f"INSERT INTO evolution.{table}(id) SELECT * FROM generate_series({lo},{lo+rows-1}) g")
        query(conn, f"SELECT mo_ctl('dn','flush','evolution.{table}')")
    if tail:
        query(conn, f"INSERT INTO evolution.{table}(id) VALUES({count*rows+1})")
    return layout(conn, table)


def read_batch(conn, table, n):
    sql = f"SELECT SUM(id),COUNT(added),COUNT(*) FROM evolution.{table} WHERE id > 0"
    expected = ((n * (n + 1) // 2, 0, n),)
    start = time.perf_counter_ns()
    for _ in range(BATCH):
        result = query(conn, sql)
        if result != expected:
            raise AssertionError((table, result, expected))
    return (time.perf_counter_ns() - start) / BATCH / 1000


def counters():
    # The fixture starts exactly three children. Sample their physical I/O
    # and CN1's cumulative Go allocations outside the timed trials.
    pid = os.getpid()
    children = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
    if len(children) != 3:
        raise RuntimeError("expected LogService, TN and CN")
    result = {"read_bytes": 0, "write_bytes": 0}
    for child in children:
        for line in Path(f"/proc/{child}/io").read_text().splitlines():
            key, count = line.split(":")
            if key in result:
                result[key] += int(count)
    with urlopen("http://127.0.0.1:26762/debug/pprof/allocs?debug=1", timeout=30) as response:
        profile = response.read().decode()
    for key in ("Mallocs", "TotalAlloc"):
        result[key] = int(re.search(rf"^# {key} = (\d+)", profile, re.M)[1])
    return result


def compare(conn, name, shape, rounds):
    a, b = f"{name}_ordinary", f"{name}_evolved"
    n = shape[0] * shape[1] + shape[3]
    control = seed(conn, a, shape, True)
    candidate = seed(conn, b, shape, False)
    if sum(flag for flag, _ in candidate) != shape[3] or len(candidate) != shape[1] + shape[3]:
        raise AssertionError((name, candidate))
    if name == "blocks" and max(blocks for _, blocks in candidate) < 2:
        raise AssertionError("expected a multi-block object")
    qa.equal(f"{name} shape", candidate, control)
    start = time.perf_counter_ns()
    query(conn, f"ALTER TABLE evolution.{b} ADD added INT, ALGORITHM=INSTANT")
    ddl_us = (time.perf_counter_ns() - start) / 1000
    for table in (a, b):
        read_batch(conn, table, n)
    samples = []
    for i in range(rounds):
        # Rotate the position of B between two A observations.
        order = [(a, b, a), (b, a, a), (a, a, b)][i % 3]
        elapsed = [(table, read_batch(conn, table, n)) for table in order]
        left, right = [t for table, t in elapsed if table == a]
        evolved, = [t for table, t in elapsed if table == b]
        samples.append((left, right, evolved))
    qa.note(f"{name} per-query us A/A/B", samples)
    for table in (a, b):
        before = counters()
        for _ in range(5):
            read_batch(conn, table, n)
        after = counters()
        qa.note(f"{table} counters per query", {
            k: (after[k] - v) / (5 * BATCH) for k, v in before.items()
        })
    ordinary = [(x + y) / 2 for x, y, _ in samples]
    evolved = [z for _, _, z in samples]
    ratios = [b / a for a, b in zip(ordinary, evolved)]
    # Two-sided exact paired sign test, dropping ties.
    wins = sum(r < 1 for r in ratios)
    losses = sum(r > 1 for r in ratios)
    total = wins + losses
    p = min(1, 2 * sum(math.comb(total, i) for i in range(min(wins, losses) + 1)) / 2**total)
    qa.note(f"{name} result", {
        "instant_us": ddl_us, "median_us": [median(ordinary), median(evolved)],
        "qps": [1e6 / median(series) for series in (ordinary, evolved)],
        "aa_abs_pct": median(abs(x / y - 1) for x, y, _ in samples) * 100,
        "delta_pct": (median(ratios) - 1) * 100, "p": p,
    })


def run(binary, sha, rounds):
    prepare("bench")
    qa.note("load1", os.getloadavg()[0])
    with qa.cluster(binary, "bench", sha), connect(qa.PORT) as conn:
        query(conn, "CREATE DATABASE evolution")
        query(conn, "SET GLOBAL enable_instant_add_column=1")
        try:
            for name, shape in SHAPES.items():
                compare(conn, name, shape, rounds)
        finally:
            query(conn, "SET GLOBAL enable_instant_add_column=0")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("sha")
    parser.add_argument("rounds", type=int, choices=(15, 30), default=15, nargs="?")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, qa.stop_on_signal)
    run(args.candidate.resolve(), args.sha, args.rounds)
