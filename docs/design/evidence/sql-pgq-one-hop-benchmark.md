# One-hop SQL/PGQ benchmark

With graph-specific lowering, the employee graph query and direct two-alias SQL produced matching logical join trees and physical operator shapes on one MatrixOne compute node. Both read 2,000,004 table-scan input rows per query. The explicit three-alias SQL read 3,000,006. [Queries and dataset](../sql-pgq-one-to-three-hops.md#week-2--plan-and-execute)

## Week 3 results with SQL-created graphs

The SQL client created `org_graph` in a fresh database before loading the benchmark. Each timed query used the same one million reports and two managers as week 2. All query forms returned 899 Robin and 100 Dana for Alice, and 899,101 Robin and 99,900 Dana for Staff. Each value below is the median of nine warm runs.

| Filter | Query | Rows returned | Build plan (ms) | Run (ms) | Client (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| Alice | Graph | 999 | 0.2258 | 3.572 | 4.257 |
| Alice | Three-alias SQL | 999 | 0.2600 | 5.288 | 5.933 |
| Alice | Two-alias SQL | 999 | 0.2228 | 3.735 | 4.357 |
| Staff | Graph | 999,001 | 0.2692 | 47.54 | 56.64 |
| Staff | Three-alias SQL | 999,001 | 0.3105 | 51.59 | 60.46 |
| Staff | Two-alias SQL | 999,001 | 0.2499 | 49.64 | 59.24 |

The SQL-created graph and the week 2 fixture both used two employee scans and one join for each filter. The three-alias SQL retained its third scan and second join. In the separate week 2 run on the same host, the graph execution medians were 3.729 ms for Alice and 48.51 ms for Staff. [Week 3 logical and analyzed physical plans](sql-pgq-one-hop-ddl-plans.txt.gz)

## Week 2 results with source scan reuse

All times are medians in milliseconds across nine measured rounds. **Build plan** covers binding and optimization. **Run** is the request's execution interval inside `Compile.Run`, including output to the client. **Client** starts before submitting the original query and ends after the client reads the result set through EOF.

| Filter | Query | Rows returned | Build plan (ms) | Run (ms) | Client (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| Alice | Graph | 999 | 0.2248 | 3.729 | 4.464 |
| Alice | Three-alias SQL | 999 | 0.2664 | 5.184 | 5.922 |
| Alice | Two-alias SQL | 999 | 0.2279 | 3.711 | 4.465 |
| Staff | Graph | 999,001 | 0.2410 | 48.51 | 57.82 |
| Staff | Three-alias SQL | 999,001 | 0.2662 | 52.00 | 60.71 |
| Staff | Two-alias SQL | 999,001 | 0.2193 | 48.80 | 58.48 |

The optimized graph reads each filtered employee's `manager_id` and joins directly to the manager's primary key. The physical plans for graph and direct SQL both used a range shuffle for that join. Their median execution times differed by 0.018 ms for `Alice` and 0.29 ms for `Staff` in this run. Both retained the expected manager frequencies. [Plans with source scan reuse, gzipped text](sql-pgq-one-hop-source-reuse-plans.txt.gz)

## Original week 2 baseline

| Filter | Query | Rows returned | Build plan (ms) | Run (ms) | Client (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| Alice | Graph | 999 | 0.2560 | 5.097 | 5.771 |
| Alice | Three-alias SQL | 999 | 0.2447 | 4.999 | 5.683 |
| Alice | Two-alias SQL | 999 | 0.2057 | 3.755 | 4.357 |
| Staff | Graph | 999,001 | 0.2751 | 50.38 | 59.57 |
| Staff | Three-alias SQL | 999,001 | 0.2616 | 52.84 | 62.52 |
| Staff | Two-alias SQL | 999,001 | 0.2228 | 47.04 | 56.47 |

All three forms returned 899 Robin and 100 Dana for `Alice`, and 899,101 Robin and 99,900 Dana for `Staff`. On the five-row regression fixture, each returned two Robin rows for `Alice` and zero rows for `Robin`. The fixture includes both a NULL manager ID and a dangling manager ID.

### Before source scan reuse

The graph and three-alias SQL first joined filtered employees to edge rows by employee ID using a range shuffle. Each intermediate match then joined to its manager by ID. The three-alias control writes the destination equality as `r.manager_id = m.id`, matching the graph lowering. In a separate plan check, commuting those operands caused MatrixOne to choose a range shuffle for the destination join as well.

Each three-scan plan read 3,000,006 table-scan input rows. The first and second joins each emitted 999 rows for `Alice` and 999,001 for `Staff`. The two-alias plan read 2,000,004 table-scan input rows and emitted the same result through one join. Its median execution was 1.24 ms faster than three-alias SQL for `Alice` and 5.80 ms faster for `Staff`. The archive contains the small graph fixture's `EXPLAIN` and all six benchmark queries' logical and analyzed physical plans, including per-worker row counts. [Full plan capture, gzipped text](sql-pgq-one-hop-plans.txt.gz)

## Reproduce

The November 30, 2026 run used MatrixOne base `4e50e2d1f0ee` with the working-tree changes through the respective week, Go 1.27.4, macOS 27.2.1, an 18-core Apple M5 Pro and 48 GiB RAM. The single-CN embedded configuration used its defaults, with one MySQL client over loopback and statement timing enabled. On this host the test command also used a temporary Go module file with a nil guard for the `go-m1cpu` CPU-frequency probe.

Run from the repository root with the MatrixOne native libraries built.

```sh
.agents/skills/mo-dev/scripts/mo-cgo-test -count=1 -timeout=12m -v \
  -run '^TestExplainOneHopGraphTable$' -bench '^BenchmarkOneHopGraphTable$' \
  -benchtime=1x ./pkg/tests/sqlintegration
```

One benchmark iteration loads two managers and one million reports into a fresh database. It checks the complete name frequencies for all six queries, warms each form three times per filter, then rotates which form runs first over nine measured rounds. A unique SQL comment forces a fresh plan on each execution. The benchmark matches the terminal statement timing to that query and verifies a positive planning duration. It collects `EXPLAIN PHYPLAN ANALYZE` after the timing rounds. [Benchmark implementation](../../../pkg/tests/sqlintegration/graph_table_benchmark_test.go)
