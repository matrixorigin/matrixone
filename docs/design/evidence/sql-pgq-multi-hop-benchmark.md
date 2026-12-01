# Explicit multi-hop SQL/PGQ benchmark

The SQL-created employee graph used three scans and two joins at two hops, and four scans and three joins at three hops. The direct SQL used the same scan counts for all six workloads. The SQL baseline that reads each edge separately used five and seven scans, respectively. [One-hop results](sql-pgq-one-hop-benchmark.md) · [All 52 logical and analyzed physical plans, gzipped text](sql-pgq-multi-hop-plans.txt.gz)

## Results

All forms produced the same complete frequencies for each starting filter. The downward graph uses the reversed SQL graph definition. The incoming query traverses the original definition with incoming arrows.

| Hops | Direction | Start | Final names and counts |
| ---: | --- | --- | --- |
| 2 | Up | Alice | Kim × 899 and Pat × 100 |
| 2 | Up | Staff | Kim × 899,101 and Pat × 99,900 |
| 2 | Down | Kim | Alice × 899 and Staff × 899,101 |
| 3 | Up | Alice | Lee × 999 |
| 3 | Up | Staff | Lee × 999,001 |
| 3 | Down | Lee | Alice × 999 and Staff × 999,001 |

The timing columns are medians over nine measured runs. Build includes binding and optimization, run measures the compiled plan through its output, and client measures submission through the last row. Peak memory is the maximum domain peak from a separate analyzed execution. Scan inputs sum rows entering table scans across workers. Intermediate rows sum the output of all physical join operators and subtract the final join output. This counts each intermediate once even when two branches feed the final join.

| Hops | Start | Query | Build (ms) | Run (ms) | Client (ms) | Peak (MiB) | Scan inputs | Intermediate rows |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | Alice | Graph | 0.2754 | 17.18 | 17.89 | 44.12 | 3,000,015 | 1,000,004 |
| 2 | Alice | Direct SQL | 0.2563 | 17.04 | 17.74 | 44.50 | 3,000,015 | 1,000,004 |
| 2 | Alice | Separate-edge SQL | 0.3408 | 21.58 | 22.45 | 79.69 | 5,000,025 | 2,001,007 |
| 2 | Staff | Graph | 0.3227 | 54.90 | 65.44 | 48.33 | 3,000,015 | 1,000,004 |
| 2 | Staff | Direct SQL | 0.3007 | 55.04 | 64.71 | 48.12 | 3,000,015 | 1,000,004 |
| 2 | Staff | Separate-edge SQL | 0.3932 | 59.05 | 69.61 | 83.67 | 5,000,025 | 2,999,009 |
| 2 | Kim | Graph | 0.3082 | 36.64 | 45.70 | 2.77 | 3,000,015 | 1 |
| 2 | Kim | Direct SQL | 0.2969 | 36.93 | 46.31 | 2.77 | 3,000,015 | 1 |
| 2 | Kim | Separate-edge SQL | 0.4157 | 41.08 | 49.26 | 50.00 | 5,000,025 | 900,002 |
| 2 | Kim | Incoming graph | 0.3087 | 36.75 | 45.79 | 2.94 | 3,000,015 | 1 |
| 3 | Alice | Graph | 0.3310 | 30.67 | 31.46 | 44.37 | 4,000,020 | 2,000,006 |
| 3 | Alice | Direct SQL | 0.2922 | 30.87 | 31.66 | 44.34 | 4,000,020 | 2,000,006 |
| 3 | Alice | Separate-edge SQL | 0.4161 | 41.87 | 42.86 | 85.81 | 7,000,035 | 4,001,011 |
| 3 | Staff | Graph | 0.3929 | 67.36 | 78.28 | 48.87 | 4,000,020 | 2,000,006 |
| 3 | Staff | Direct SQL | 0.3410 | 67.37 | 76.42 | 48.77 | 4,000,020 | 2,000,006 |
| 3 | Staff | Separate-edge SQL | 0.5108 | 82.48 | 94.01 | 87.40 | 7,000,035 | 4,999,013 |
| 3 | Lee | Graph | 0.3674 | 40.69 | 50.73 | 4.02 | 4,000,020 | 4 |
| 3 | Lee | Direct SQL | 0.3191 | 42.63 | 52.58 | 4.39 | 4,000,020 | 4 |
| 3 | Lee | Separate-edge SQL | 0.5105 | 46.35 | 55.23 | 51.28 | 7,000,035 | 1,000,008 |
| 3 | Lee | Incoming graph | 0.3828 | 40.31 | 50.29 | 3.83 | 4,000,020 | 4 |

## One-hop control on the multi-hop implementation

A fresh run of the original one-hop benchmark used its two managers and one million reports. All three forms returned 999 Alice matches and 999,001 Staff matches with the expected manager frequencies. Graph and direct SQL each used two scans and one join.

| Start | Query | Build (ms) | Run (ms) | Client (ms) |
| --- | --- | ---: | ---: | ---: |
| Alice | Graph | 0.2221 | 3.751 | 4.405 |
| Alice | Direct SQL | 0.2032 | 3.741 | 4.355 |
| Alice | Separate-edge SQL | 0.2515 | 5.21 | 5.869 |
| Staff | Graph | 0.254 | 47.88 | 58.42 |
| Staff | Direct SQL | 0.2273 | 47.01 | 56.86 |
| Staff | Separate-edge SQL | 0.2711 | 51.86 | 60.78 |

## Two-node three-hop fan-out

Starting at Lee and following three downward edges produced **1,000,000 rows** in both query forms, with 999 named Alice and 999,001 named Staff. Each logical plan had four employee scans and three inner joins. Two embedded compute nodes ran on the same host over loopback. The benchmark waited until the coordinator could schedule both nodes, flushed the employee data, and enabled forced multi-CN scan placement for both forms. This measures distributed execution under forced placement. [Benchmark implementation](../../../pkg/tests/sqlintegration/graph_table_benchmark_test.go)

| Query | Median planning (ms) | Median execution (ms) | Median client (ms) | Peak on one domain (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Three-hop `GRAPH_TABLE` | 1.238 | 43.07 | 57.24 | 4.77 |
| Direct SQL joins | 0.3247 | 44.14 | 52.81 | 4.77 |

In each `EXPLAIN PHYPLAN ANALYZE`, three broadcast operators on the coordinator reported nonempty output and identified the other CN as a receiver. In traversal order they broadcast one, two and two join-key rows, with operator output sizes of 8, 16 and 16 bytes. Those sizes measure the join keys at the operators. Total bytes on the wire, including returned rows and protocol overhead, were unmeasured. Both profiles recorded zero spill. The timings use three warm-ups and nine alternating measured runs per form.

To reproduce the two-node case on the same dataset, run

```sh
.agents/skills/mo-dev/scripts/mo-cgo-test -count=1 -timeout=12m -v \
  -run '^TestPropertyGraphCatalogLifecycle$/^three_hop_snapshot$' \
  -bench '^BenchmarkDistributedThreeHopGraphTable$' -benchtime=1x ./pkg/tests/sqlintegration
```

## Join order

For both upward filters, the optimizer joined the manager levels together before joining them to the filtered starting employees. At two hops, that first join emitted 1,000,004 rows even for Alice, whose final result contained 999 rows. At three hops, the optimizer joined levels two and three first, then level one, then the filtered employees. Graph and direct SQL produced the same intermediate row counts.

Downward traversal started with the filtered manager. Kim reached one intermediate manager before the final join returned 900,000 reports. Lee reached two intermediate managers at each of the first two levels before the final join returned one million reports. Incoming arrows on the original graph produced the same plans and counts as outgoing arrows on the reversed graph. The separate-edge SQL also joined each employee to its edge by primary key. The plan archive includes the join predicates, filters, and per-worker row counts for each form. [Full plans](sql-pgq-multi-hop-plans.txt.gz)

## Reproduce

The run used MatrixOne base `4e50e2d1f0ee` with the multi-hop working-tree changes, Go 1.27.4, macOS 27.2.1, an 18-core Apple M5 Pro and 48 GiB RAM. One SQL client connected over loopback to one embedded compute node. It loaded two managers and one million reports, added three more managers, and created the forward and reversed graphs in SQL. Each workload checked full result frequencies, warmed each query form three times, and rotated execution order across nine measured rounds with fresh plans. The benchmark captured physical profiles after the timed queries. The local run used the same temporary Go module override for the Mac CPU-frequency probe as the one-hop run. [Benchmark implementation](../../../pkg/tests/sqlintegration/graph_table_benchmark_test.go)

```sh
.agents/skills/mo-dev/scripts/mo-cgo-test -count=1 -timeout=15m -v \
  -run '^(TestExplainOneHopGraphTable|TestMultiHopGraphTable)$' \
  -bench '^Benchmark(OneHop|MultiHop)GraphTable$' -benchtime=1x ./pkg/tests/sqlintegration
```
