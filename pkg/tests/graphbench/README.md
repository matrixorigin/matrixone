# GRAPH_TABLE benchmark harness

This package measures `GRAPH_TABLE` queries against hand-written SQL, as the
SQL/PGQ design's "Performance acceptance" section requires. It runs an
embedded MatrixOne cluster inside `go test`, so that one run can start
clusters of several sizes with production memory and spill limits. Each
dataset declares its property graphs with `CREATE PROPERTY GRAPH`, which the
harness runs on its SQL connection after loading the tables.

## What one run does

For every selected case, on one embedded cluster per `GRAPHBENCH_CNS` entry,
the harness does the following:

1. It creates the dataset's tables, loads the data, and flushes every table
   to storage. Then it declares the graphs and resolves the case parameters,
   such as the LDBC hub person.
2. It runs the graph query and every baseline once. Their results must be the
   same bag of rows. A mismatch fails the test.
3. It warms up, then runs the queries `GRAPHBENCH_RUNS` times each. The order
   rotates every round, so no query always runs first.
4. It runs `EXPLAIN ANALYZE` once and `EXPLAIN PHYPLAN ANALYZE`
   `GRAPHBENCH_PLAN_RUNS` times for each query.
5. It writes `graphbench-<dataset>-<time>.md` and `.json` to
   `GRAPHBENCH_OUT`.

Each case has a **matching** baseline. That is the hand-written SQL whose
plan the graph plan should equal, and it alone decides pass or fail. Further
baselines are labelled `alternative<N>` and are only references. Examples are
the three-scan form of a shared-scan hop, or a query that skips the endpoint
joins the graph definition implies.

### Acceptance rules (`report.go`)

- **Planning.** The graph's median `BuildPlan` time must not exceed the larger
  of baseline + 2 ms and baseline × 1.2.
- **Same plan shape.** This means the same counts of scan, join, build and
  exchange operators, and the same logical scans and joins. When the shapes
  match, all of the following must hold:
  - scanned rows per table are equal;
  - join output rows are equal;
  - network bytes are equal;
  - median latency is within 10%;
  - median memory is within 10%.
- **Regressions.** Any extra scan, join or exchange operator, or extra spill,
  is a regression even when the timings pass. A shape that differs from the
  matching baseline fails.

The verdicts are reported, not asserted. Only a result mismatch fails `go test`.

## Datasets

| `GRAPHBENCH_DATASET` | What it loads |
| --- | --- |
| `synthetic` | Deterministic data from `generate_series`, sized by `GRAPHBENCH_SCALE` (vertices, at least 3000). It covers every acceptance-matrix row: selective one hop (shared scan and separate edge table), 2 and 3 hops up (fan-in 1) and down (fan-out 10), a hub holding one in five `follows` edges, one label over three tables, and `(BIGINT, INT)` composite keys. |
| `ldbc` | LDBC SNB Interactive v1 **CsvComposite-LongDateFormatter** from `GRAPHBENCH_LDBC_DIR`. That is the directory holding `static/` and `dynamic/`. The cases cover friends (1 hop), friends of friends (2 hops) and 3 hops over undirected `knows`, from the hub person and a median person. They also cover `likes` and `has_creator` over the `message` label (posts and comments), and replies to the most-replied post. |
| `ldbc-fixture` | A few rows in the same CSV layout. Use it to smoke-test the LDBC loader without a download. |

### Downloading LDBC data

The official page is <https://ldbcouncil.org/benchmarks/snb/datasets/>. These
archives were checked on 2026-12-02:

| Scale | Archive | Size |
| --- | --- | --- |
| SF1 | <https://datasets.ldbcouncil.org/snb-interactive-v1/social_network-sf1-CsvComposite-LongDateFormatter.tar.zst> | 230 MB |
| SF10 | <https://datasets.ldbcouncil.org/snb-interactive-v1/social_network-sf10-CsvComposite-LongDateFormatter.tar.zst> | 2.5 GB |

```sh
curl -fLO <archive URL>
zstd -d -c social_network-sf1-CsvComposite-LongDateFormatter.tar.zst | tar -x
export GRAPHBENCH_LDBC_DIR=$PWD/social_network-sf1-CsvComposite-LongDateFormatter
```

**Format notes.**

- Every file has a header row and uses `|` as the delimiter.
- Timestamps are epoch milliseconds.
- `knows` stores each pair once, with the smaller id first. The cases match
  it in either direction.
- Hadoop `.crc` files are ignored.

**Row counts to check the load against.**

| Entity | SF1 | SF10 |
| --- | --- | --- |
| Person | 9,892 | 65,645 |
| knows | 180,623 | 1,938,516 |
| Post | 1,003,605 | 7,435,696 |
| Comment | 2,052,169 | 21,865,475 |

The downloadable data is about 90% of the generated network; the remaining
10% is the update streams.

**Licensing.** The LDBC generators are Apache-2.0. No official LDBC source
states a license for the datasets. LDBC's fair-use policy says unaudited
results must not be called "LDBC Benchmark" results, so describe these as
measurements on LDBC SNB data.

## Running on the DGX Spark

1. **Toolchain.** Install Go 1.27.1 (from `go.mod`), a C toolchain and GNU
   Make. Build the native libraries with `make cgo`. Linux arm64 is covered by
   the repository's `native-dependency-check` CI.
2. **Disk.** The embedded cluster keeps its data under `TMPDIR`. Point it at
   the NVMe drive, for example `export TMPDIR=/nvme/graphbench-tmp`.
3. **CPU.** The GB10 mixes performance and efficiency cores. Find the faster
   cores (higher `MAXMHZ` in `lscpu -e=CPU,MAXMHZ`, or a higher
   `/sys/devices/system/cpu/cpu*/cpu_capacity`). Pin the run to them with
   `taskset -c <list>`. Go and MatrixOne size their parallelism from the
   affinity mask. If you have `sudo`, set the `performance` CPU-frequency
   governor.
4. **Memory.** The 128 GB is shared with the GPU, so keep the GPU idle during
   runs (check `nvidia-smi`). Watch `free -g` during loading.
5. **Order of runs.**

   ```sh
   cd <repo>
   bench() {
     taskset -c "$PERF_CORES" .agents/skills/mo-dev/scripts/mo-cgo-test \
       -tags graphbench -count=1 -timeout=0 -v -run '^TestGraphBench$' ./pkg/tests/graphbench/
   }
   export GRAPHBENCH_OUT=$HOME/graphbench-results PERF_CORES=<list>

   # 1. Smoke: about a minute, checks the build and both topologies.
   GRAPHBENCH_DATASET=synthetic GRAPHBENCH_CNS=1,2 GRAPHBENCH_RUNS=3 bench
   GRAPHBENCH_DATASET=ldbc-fixture bench

   # 2. Synthetic, small and large scale, one and two compute nodes.
   GRAPHBENCH_DATASET=synthetic GRAPHBENCH_SCALE=10_000_000 GRAPHBENCH_CNS=1,2 bench
   GRAPHBENCH_DATASET=synthetic GRAPHBENCH_SCALE=100_000_000 GRAPHBENCH_CNS=1,2 bench

   # 3. LDBC SF1 and SF10.
   GRAPHBENCH_DATASET=ldbc GRAPHBENCH_LDBC_DIR=<sf1 dir> GRAPHBENCH_CNS=1,2 bench
   GRAPHBENCH_DATASET=ldbc GRAPHBENCH_LDBC_DIR=<sf10 dir> GRAPHBENCH_CNS=1,2 bench
   ```

   For the large synthetic scale, check the report's `Nodes` column. It must
   show `2 / 2` on the two-node rows. Otherwise the plans did not distribute,
   and the two-node numbers say nothing about data exchange. In that case,
   raise `GRAPHBENCH_SCALE` within memory rather than lowering planner
   thresholds.

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `GRAPHBENCH_DATASET` | `synthetic` | `synthetic`, `ldbc` or `ldbc-fixture` |
| `GRAPHBENCH_SCALE` | `3000` | synthetic vertices; data loads in batches of 5M rows |
| `GRAPHBENCH_LDBC_DIR` | | LDBC dataset root, for `ldbc` |
| `GRAPHBENCH_CNS` | `1` | compute-node counts, one cluster each, e.g. `1,2` |
| `GRAPHBENCH_WARMUP` | `2` | unmeasured runs per query |
| `GRAPHBENCH_RUNS` | `10` | measured runs per query; the design asks for at least 10 |
| `GRAPHBENCH_PLAN_RUNS` | `5` | `EXPLAIN PHYPLAN ANALYZE` runs per query |
| `GRAPHBENCH_CASES` | `.` | regular expression selecting case names |
| `GRAPHBENCH_OUT` | `$TMPDIR` | report directory |
| `GRAPHBENCH_QUERY_TIMEOUT_SECONDS` | `1800` | per-query timeout |

## Caveats

- At tiny scales, latency verdicts are noise. A 3000-vertex smoke run once
  reported 1.44× on a sub-millisecond query with 3 runs. Judge latency only at
  the real scales.
- Memory is MatrixOne's query `MemoryUsage` from `EXPLAIN PHYPLAN ANALYZE`,
  not process RSS.
- Network bytes come from the same statistics. They are zero when a plan
  stays on one node.
