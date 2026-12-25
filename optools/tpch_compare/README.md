# MatrixOne versus DuckDB TPC-H comparison

This standalone module implements the native CPU comparison in
[`docs/design/mo-duckdb-tpch-benchmark.md`](../../docs/design/mo-duckdb-tpch-benchmark.md)
and [#30569](https://github.com/matrixorigin/matrixone/issues/30569).
It does not change either engine. Its dependencies are isolated from MO's module.

Build with the Go version in this module and a C/C++ toolchain:

```sh
GOWORK=off go test -mod=readonly -count=1 ./...
GOWORK=off go build -mod=readonly -o tpch-compare .
```

The pinned official driver bundles DuckDB 2.0.1. For a symbolizable custom build,
use its supported `duckdb_use_static_lib` or `duckdb_use_lib` build tag and record
the exact native library identity. Keep the same optimized executable for timing
and profiling.

## Prepare immutable inputs

Supply an independently obtained, pinned TPC-H DBGEN/QGEN directory, including
`dists.dss`, `queries/1.sql` through `22.sql`, and SF1 `answers/q1.out` through
`q22.out`. Source code, generated data and reference answers are not vendored here.
Record the actual generator version separately from the workload specification.
TPC-H specification 3.0.1 and a DBGEN version string are different identities.

```sh
./tpch-compare prepare --work-dir /nvme/tpch/sf1 \
  --tools-dir /path/to/pinned/dbgen --scale 1 \
  --generator-revision COMMIT --generator-version VERSION
```

The destination must be new. Generate each scale once, then load its exact input
files into both engines. The manifest records the generator, distribution,
templates, raw QGEN output, reference files, and data hashes. Failed preparation
leaves an owned incomplete directory, never a valid manifest.

The reviewed syntax translations remove day-interval precision and attach
QGEN's separate row-limit directive. Q15 retains CREATE VIEW / SELECT / DROP VIEW
with private per-execution names. The canonical schema uses PARTSUPP
`(ps_partkey, ps_suppkey)` and LINEITEM `(l_orderkey, l_linenumber)` as primary keys
in MO.

### Why DuckDB has no primary keys

MO tables have the TPC-H primary keys and DuckDB tables have none. Keys must help the
queries to be worth their cost, and in DuckDB 2.0.1 they do not. SF100 on ten ARM64
cores, both databases loaded from the same files, average of five warm runs in two
sessions each:

| DuckDB 2.0.1, SF100 | Without keys | With keys |
|---|---:|---:|
| 22 queries, sum | 14.49 s | 14.57 s (+0.6%) |
| Load, statistics and checkpoint | 139 s | 588 s |
| Database file | 29.0 GB | 57.6 GB |

The plans were the same apart from row estimates. No query differed by more than 5%,
and the differences went both ways.

If keys make the queries faster in a later DuckDB version, DuckDB should use them. To
check after an upgrade, load one database with keys and one without from the same
files, compare the plans and the warm times of all 22 queries in alternating order,
then change `Table.ddl` and this section.

## Worker and correctness boundary

`worker --request request.json --response output/receipt.json` executes one
bounded operation. Its request specifies version 1, operation (`load`, `verify`,
`queries`), engine, dataset/output directories and a positive query deadline in
nanoseconds. Query requests also specify query numbers and repetitions. Output
directories and receipts must be new. Standalone worker receipts are diagnostic;
they do not by themselves establish isolated benchmark measurements.

Engine settings include `name` (`mo` or `duckdb`), `database`, `threads` and
`memory_bytes`. MO credentials come from a named `dsn_env`, never a result file.
Every MO connection sets session `agg_spill_mem` to 2 GiB (2147483648 bytes),
including connections for concurrent query streams, and records its effective
value in the worker receipt. This is an aggregation-worker threshold within the
campaign's total application memory cap. It uses an explicit threshold in place
of auto mode's adaptive spill policy. Published runs made with auto mode retain
their original configuration and results.
MO loading creates a new `tpch_compare_` database on an explicitly selected owned
loopback deployment. DuckDB uses a persistent database file. Both native CSV
load paths explicitly enable parallel reading. Loading creates the schema,
imports the files, gathers statistics and checkpoints. Benchmark loading performs
no correctness scans, input rehashing, catalog comparisons or relationship checks.
Correctness tests run separately from benchmark scripts. The explicit diagnostic
`verify` operation is available only when separately requested; benchmark
campaigns never invoke it.

Every query consumes through EOF, checks cursor errors, closes resources, and
captures typed rows. The timer includes conversion/capture and Q15's DDL. File
hashing is streamed; comparison runs outside the query clock. Capture is bounded
to 4 GiB per query and peer-group comparison to 64 MiB. Resource failure remains
a failure, rather than accepting partial results.

`compare --dataset DIR --left RECEIPT --right RECEIPT` verifies artifact hashes,
row counts, complete duplicate multiplicity, required ordering, and all values.
Only declared CHAR padding is normalized. Exact decimal operations stay exact.
Final AVG/division bounds come from qualified physical decimal scales plus a
`1e-12` relative floating-point allowance; missing scale/type coverage fails.
Qualification captures must respect the declared LIMIT. Unlimited diagnostic
receipts cannot be supplied as qualification results. To resolve a boundary tie,
run workers with `unlimited_diagnostic: true` for the affected limited queries
and repetitions on each unchanged database, then provide their receipts:

```sh
./tpch-compare compare --dataset DIR --left LEFT --right RIGHT \
  --left-unlimited LEFT_FULL --right-unlimited RIGHT_FULL
```

The two proof receipts must match each other in query selection and repetitions,
and match the qualification dataset and each engine's build. Proofs may cover
only the affected limited queries. Both unlimited results must agree before
the comparator checks the required preceding groups and legal boundary members
of each qualification capture. A missing or invalid proof leaves a differing
LIMIT result unresolved.

With `reference: true`, SF1 workers additionally check the pinned independent
answer files using TPC-H 3.0.1 clause 2.1.3.5: counts/singletons/quantity sums are
exact, monetary sums allow $100, and rounded AVG/ratios allow 1%. These reference
rules are distinct from the stricter full-precision cross-engine contract.
For VARCHAR fields, hash-verified input records recover the boundary between
data spaces and fixed-width answer-file padding. The published values are still
checked; added or removed data spaces and ambiguous input mappings fail.

Keep generated datasets, databases and raw captures outside Git. Large benchmark
campaigns are explicit operations; ordinary tests use only tiny fixtures.

Campaign mode `warm` runs the primary SF1/SF10/SF100 latency comparison: ten
balanced paired suites per scale, with the same budgets and warmup as `full`.
It prepares one checkpointed persistent image per engine/scale;
the three-replicate loading experiment, scaling, cache, and profiling studies
remain separate parts of `full`.

## Controlled measurement

Start from `campaign.example.json`, replace paths and build identities, and
reserve an exclusive host window. It defines the complete matrix from the
methodology. `sf1-smoke` mode requires only SF1 and runs one paired suite; its
report is explicitly separate from the full campaign.

```sh
./tpch-compare preflight --config /nvme/tpch/campaign.json
systemd-run --user --scope --unit=tpch-compare-prepare -p Delegate=yes \
  ./tpch-compare run --config /nvme/tpch/campaign.json --phase prepare
systemd-run --user --scope --unit=tpch-compare-measure -p Delegate=yes \
  ./tpch-compare run --config /nvme/tpch/campaign.json --phase measure --id baseline
./tpch-compare report --config /nvme/tpch/campaign.json \
  --run-dir /nvme/tpch/comparison/runs/baseline --output /nvme/tpch/report
```

`application_cpus` can list any number of CPUs, and `memory_bytes`, the budget of each
engine, can be any whole number of GiB from 4 up. Preflight requires 8 GiB of host
memory beyond it. The primary experiments use all CPUs and the whole budget; the CPU
and memory steps run below them. The CPUs must share one L3 cache unless
`allow_multiple_l3` is true, and the report states that setting.

systemd delegates only the `cpu`, `memory` and `pids` controllers to users by
default. The memory cap is always a cgroup limit. Without `cpuset` and `io`, the
runner binds each process with CPU affinity before it executes and reads storage
I/O from `/proc/PID/io`. A process could change its own affinity, so the runner
checks every thread each second and around the measured window. A thread allowed
outside the application CPUs fails the arm; one that restricts itself to a part of
them is listed in the report. The report states which mechanism was used. To use
the cgroup controllers, an administrator can delegate them until the next reboot:

```sh
sudo mkdir -p /run/systemd/system/user@.service.d
printf '[Service]\nDelegate=cpu cpuset io memory pids\n' |
  sudo tee /run/systemd/system/user@.service.d/delegate.conf
sudo systemctl daemon-reload
```

The runner manages private MO ports and deployment directories. One delegated
application cgroup contains every service and query worker. Its total memory and
CPU set are enforced before exec, including child threads. Swap is disabled for
that application. Controller work uses the other CCD. Source data and database
cache ownership are controlled without dropping the host's entire cache.

Preparation loads fresh databases and collects statistics and checkpoints.
Benchmark scripts perform no dataset scans, reference checks, cross-engine result
comparisons or correctness replays. Correctness tests and explicit diagnostic
commands are separate from every benchmark mode. Full mode uses three loads per
scale/engine and retains the first database.
Later load replicas are discarded only after their owned processes have joined;
all receipts remain. The pilot freezes symmetric query deadlines, throughput
wave lengths and the balanced schedule before scored runs.

Workers report progress through bounded pipes. Parent deadlines and cgroup
termination can stop a blocked driver independently. CPU/memory/I/O accounting
is gated around the measured queries, after connection setup and warmup. Eight
concurrent clients share one DuckDB instance and the original application budget.
A sampled disk guard checks allocated space and reserve every second; its disk
measurements are identified as observations rather than an exact filesystem
quota or unsampled peak. Runtime/cancellation errors and partial artifacts remain
failures. Each measurement invocation uses a new run identifier and preserves
earlier attempts.

The next arm is admitted only after managed process waits have finished and the
application cgroup is empty. Unproven cleanup in either a measured or warm-prime
arm stops the run after recording the failed attempt and terminal error. Ordinary
execution failures with completed process cleanup remain failed blocks and may
continue. Resolve any remaining owned processes before starting another attempt.

Reports contain Markdown, query CSV and whole-window resource CSV. Bootstrap
intervals resample paired blocks/waves, preserving dependencies among calls in a
concurrent wave. Missing or failed blocks invalidate the cell's score. Suite/wave
medians, sums of query medians and geometric mean speedups have separate labels.
Whole-window CPU or memory is never assigned to an arbitrary query.
All required load replicas' arm, request and worker receipts must also pass
identity, execution-status and resource checks before any report output is
created. Keep those receipts when archiving database images, executables or query
captures; reporting does not reopen the archived data.

## Profiling

```sh
systemd-run --user --scope --unit=tpch-compare-profile-pilot -p Delegate=yes \
  ./tpch-compare profile --config /nvme/tpch/campaign.json --id pilot --pilot
systemd-run --user --scope --unit=tpch-compare-profiles -p Delegate=yes \
  ./tpch-compare profile --config /nvme/tpch/campaign.json --id full \
  --baseline /nvme/tpch/comparison/runs/baseline
```

The pilot uses short SF1 Q1/Q6 windows. Full profiling collects three native
operator replays per query/scale and repeated-query CPU windows at SF10/SF100.
Each diagnostic and unprofiled control first executes and discards an unmeasured
target warm run, before collectors and the resource window start. Cold execution
is excluded from captured repetitions. These target-warm diagnostic windows
remain separate from the scored mixed-suite comparison.

Unprofiled/profiled/unprofiled controls expose perturbation. Allocation and wait
lenses run separately for the largest gaps and representative scan/join/aggregate
cases; selected SF10 cases also receive one-core controls. Baseline selection
uses the same configuration, request, worker, query and resource evidence checks
as timing reports. Incomplete cleanup stops profiling after preserving the failed
attempt; application and collector processes must join before the next arm.
An unjoined collector retains its private capture directory, recorded alongside
the collector PIDs, until its ownership can be resolved.

MO supplies a JSON physical plan and separate text EXPLAIN ANALYZE, because its
SQL interface rejects ANALYZE with JSON. DuckDB captures detailed JSON for each
actual statement, including separate Q15 create/query/drop files. Raw native
fields and metric meanings stay available alongside semantic work families.
Native operator timers are not whole-application OS CPU or a critical path.

The common CPU lens uses user-mode perf sampling and small PMU groups. Go
allocation/wait snapshots explain Go activity; DuckDB's Go-client heap is not
its C++ engine heap. Native allocation bytes remain unavailable without a
validated collector, and CPU samples do not count copied bytes.

Capture storage, individual artifacts and campaign disk use are bounded. CPU
postprocessing has a one-minute overall budget: full callgraph conversion gets
up to 30 seconds, leaf-only recovery up to 15 seconds, and optional rendering up
to 5 seconds within the remaining budget. On full conversion failure, raw data
and partial full output remain available; `perf script -G` can recover weighted
leaf attribution. `stacks.json` explicitly marks missing callgraph coverage, and
the attempt remains partial. Caller cancellation stops recovery and terminates
the owned symbolizer process group.

Folded display labels percent-escape percent signs, semicolons and line
separators. `stacks.json` retains exact raw symbols in exclusive-leaf keys and
in its `raw_symbols` map from escaped display label to original symbol. Native
plans, process roles, sample weights and artifact hashes support independent
analysis. Set `TPCH_COMPARE_FLAMEGRAPH` to a pinned standard FlameGraph
`flamegraph.pl` to export SVGs. A perf-capable host can explicitly run:

```sh
TPCH_COMPARE_PERF_INTEGRATION=1 go test -count=1 -run '^TestPerfCollectorIntegration$'
```

`python3 plot_report.py REPORT/queries.csv OUTPUT` exports comparison figures
offline; it requires Matplotlib separately. Generated captures, databases and
figures stay outside Git. Profiling does not compare query results or verify
loaded data.
