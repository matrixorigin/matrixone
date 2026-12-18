# GPU vector-index BVT cases

These cases exercise the GPU-backed vector index plugins (CAGRA, IVF-PQ)
and **require a CUDA-capable build / runtime** (`MO_CL_CUDA` enabled). They
are kept out of the main `test/distributed/cases` tree so the standard
CPU-only BVT run is not gated on a GPU.

| File | Algorithm | Path | Drives |
|---|---|---|---|
| `vector_cagra.sql`  | CAGRA  | `gpu_cases/vector/` | sync CREATE INDEX, DDL surface, exact-match search, drop/recreate lifecycle |
| `vector_ivfpq.sql`  | IVF-PQ | `gpu_cases/vector/` | sync CREATE INDEX, DDL surface, exact-match search, drop/recreate lifecycle |
| `vector_cagra_quantization.sql` | CAGRA | `gpu_cases/vector/` | `QUANTIZATION 'float16'`, `'int8'` and `'uint8'` — each round-trips through the catalog + exact-match search |
| `vector_ivfpq_quantization.sql` | IVF-PQ | `gpu_cases/vector/` | `QUANTIZATION 'float16'`, `'int8'` and `'uint8'` — each round-trips through the catalog + exact-match search |
| `vector_cagra_f16.sql` | CAGRA | `gpu_cases/vector/` | **vecf16 BASE column** (native half end-to-end): direct (half storage), `QUANTIZATION 'int8'`/`'uint8'` (native half→int8/uint8, no f32 detour) — catalog round-trip + exact-match search; query cast to vecf16(8) |
| `vector_ivfpq_f16.sql` | IVF-PQ | `gpu_cases/vector/` | same vecf16 BASE coverage as `vector_cagra_f16.sql` |
| `vector_pairwise_scan.sql` | (none) | `gpu_cases/vector/` | GPU **pairwise distance** on a NON-INDEX table scan: `ORDER BY l2_distance/l2_distance_sq/cosine_distance(col, query)` over 10k×128 SIFT rows routes the batch through `metric.PairwiseDistanceLaunch` (exact, deterministic) |
| `vector_pairwise_mode.sql` | (none) | `gpu_cases/vector/` | same non-index pairwise scan run under **`gpu_mode=1` (GPU) and `gpu_mode=0` (CPU)** for l2/l2sq/cosine/**inner_product** — results are byte-identical (GPU==CPU), and inner_product shows the negated score |
| `vector_matmul_gpu.sql` | (none) | `gpu_cases/vector/` | **`vector_matmul` on cuBLASLt** (vecf8 MXFP8 / vecf4 NVFP4 block-scaled matmul) under **`gpu_mode=1`/`0`**: identical top-k JSON in both modes (integer vectors, exact in both formats); grouping, a JSON user-variable query set, a 400k-row vecf8 table scored in GPU tiles by parallel pipelines, checked against `ORDER BY inner_product … LIMIT`; the plain types (vecf32, vecf16, vecbf16, vecint8, vecuint8) identical in both modes, and a 200k-row vecf32/vecint8/vecuint8 table checked the same way |
| `vector_ivfflat_mode.sql` | IVF-FLAT | `gpu_cases/vector/` | IVF-FLAT search under **`gpu_mode=1`/`0`** — the productl2 centroid-assignment brute-force (GPU vs CPU) returns identical results |
| `vector_gpu_edge.sql` | CAGRA | `gpu_cases/vector/` | edge cases: **NULL vectors** skipped by the build, **duplicate vectors** don't break the build; unique probes stay exact |
| `vector_cagra_metric.sql` | CAGRA | `gpu_cases/vector/` | every supported **metric** builds + searches: `vector_l2_ops` / `vector_l2sq_ops` / `vector_ip_ops` / `vector_cosine_ops` (no `l1` — validator-rejected); checks the nearest id and the score (inner_product comes back **negated**, `-1292`) |
| `vector_distance_semantics_gpu.sql` | CAGRA, IVF-PQ | `gpu_cases/vector/` | the GPU rows of `docs/sql/vector-distance-functions.md`: each `op_type` serves its SQL functions (`l2`/`l2sq` serve both `l2_distance` and `l2_distance_sq`); CAGRA returns the scalar function's values; `l1` is rejected by both |
| `vector_cuvs_ignored.sql` | CAGRA, IVF-PQ | `gpu_cases/vector/` | the CAGRA and IVF-PQ claims of `docs/design/20261028-index-ignored-rows.md`: rows the index cannot store (float16 overflow, squared L2 norm overflow) fail a build past `MAX_BAD_RECORDS` and are recorded within it; incremental sync stops past the limit and ALTER REINDEX restarts it; left-out rows that shorten the last sub-index, or a shard of a sharded build, go to the brute-force tail; a clone follows the limit; a search vector the index cannot store is rejected |
| `vector_ivfpq_metric.sql` | IVF-PQ | `gpu_cases/vector/` | same per-metric build/search/score coverage as `vector_cagra_metric.sql` |
| `vector_cagra_filter.sql` | CAGRA | `gpu_cases/vector/` | **INCLUDE-column pre-filter** across all 4 supported INCLUDE types — `INCLUDE (c_i32 int, c_i64 bigint, c_f32 float, c_f64 double)`; single- and multi-column `WHERE` predicates are pushed into the GPU search (predsJSON) and restrict the ANN candidate set — verifies both columns round-trip and the filter changes the nearest neighbor |
| `vector_ivfpq_filter.sql` | IVF-PQ | `gpu_cases/vector/` | same 4-type INCLUDE pre-filter coverage as `vector_cagra_filter.sql` |
| `vector_cagra_postfilter.sql` | CAGRA | `gpu_cases/vector/` | **post-filter on a NON-INCLUDE column** — a `WHERE` on a column absent from `INCLUDE` cannot be GPU-pushed, so the planner runs the ANN search for a candidate window then JOINs+filters at the DB. Verifies the post-filtered result equals the unfiltered ranked result ∩ predicate (exact when `LIMIT` ≥ rows so the window covers all), plus the mixed pre+post case and the small-`LIMIT` approximate window |
| `vector_ivfpq_postfilter.sql` | IVF-PQ | `gpu_cases/vector/` | same non-INCLUDE post-filter coverage as `vector_cagra_postfilter.sql` |
| `vector_cuvs_provider_query_vector.sql` | CAGRA, IVF-PQ | `gpu_cases/vector/` | a filtered top-k whose query vector comes from a **provider row** (#34376): the search runs per row in CROSS APPLY, with the membership (no INCLUDE) or the filter in the search (INCLUDE); `pre`, `iterative`, `auto` and the default return the `force` rows, `post` a short page; a provider of several rows keeps the exact sort |
| `vector_gpu_rowfetch_secondary_index.sql` | CAGRA, IVF-PQ | `gpu_cases/vector/` | the row fetch of a filtered search when the filter column has a **secondary index** (#34580): in `post`, `pre`, `iterative` and `auto`, and with `force index` in `post` and `pre`, the plan has no INDEX join, the row-fetch scan probes the candidate runtime filter and reads at most `LIMIT` rows |
| `vector_gpu_negative.sql` | CAGRA + IVF-PQ | `gpu_cases/vector/` | **validation guard rails** (expected errors): `op_type 'vector_l1_ops'` / unknown op_type rejected, `vecf64` column rejected, `QUANTIZATION 'float64'` rejected, **VARCHAR INCLUDE column** rejected, search dimension-mismatch rejected, **`vecbf16` base column rejected**, **`vecf16` base + `QUANTIZATION 'float32'` upcast rejected** |
| `vector_cagra_delete.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | **soft-delete**: `DELETE` a row, after CDC catch-up search excludes it and returns the next survivor (per-device deleted bitset) |
| `vector_ivfpq_delete.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | same soft-delete coverage as `vector_cagra_delete.sql` |
| `vector_cagra_ddl.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | **DDL/DML lifecycle** on an indexed table: ALTER ADD/DROP COLUMN, TRUNCATE, re-INSERT, reindex — each table-rewrite triggers a CDC rebuild (SLEEP(30)) after which search recovers |
| `vector_ivfpq_ddl.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | same DDL/DML lifecycle coverage as `vector_cagra_ddl.sql` |
| `vector_cagra_async.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | ASYNC build via InitSQL + ISCP CDC INSERT/DELETE/UPDATE into the tag=1 overflow |
| `vector_ivfpq_async.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | ASYNC build via InitSQL + ISCP CDC INSERT/DELETE/UPDATE into the tag=1 overflow |
| `vector_cagra_dml_irregular.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | **DML on the new DML planner (#21790 / #21791 / #33108)** on a table with a CAGRA index and a sync FULLTEXT index: point / predicate / join / multi-table DELETE, primary-key UPDATE, rolled-back DELETE, delete + reinsert of one key, `DELETE ... WHERE TRUE`; parent DELETE / UPDATE / REPLACE cascading to a CAGRA-indexed child. FULLTEXT has no orphan or missing key after each statement; after CDC catch-up an exact-match probe returns the expected id |
| `vector_ivfpq_dml_irregular.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | same DML coverage as `vector_cagra_dml_irregular.sql` |
| `vector_cagra_load.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | real 128-dim SIFT data: build over 10k rows, append another 10k via CDC, search both layers |
| `vector_ivfpq_load.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | real 128-dim SIFT data: build over 10k rows, append another 10k via CDC, search both layers |
| `vector_cagra_snapshot.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | **named-snapshot search (#27927)**: a `{snapshot=...}` top-k reads the HISTORICAL index (loaded through a read txn cloned at the snapshot TS, cached under a TS-suffixed key) instead of the current one — before the fix it searched the current index and the snapshotted base table filtered every hit away, returning EMPTY. Also asserts the current-index answer is unchanged afterwards, i.e. the historical entry never displaces it |
| `vector_ivfpq_snapshot.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | same named-snapshot search coverage as `vector_cagra_snapshot.sql` |
| `vector_cagra_copy_alter.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | **COPY ALTER keeps a base index (#29011)**: `ALTER TABLE ... ADD COLUMN` skips the whole index clone (SkipWholeIndex), so the replacement hidden tables start empty; CagraSync only appends tag=1 chunks, so without the REINDEX seed from `AlterCopyInitSQL` the replacement index would hold no tag=0 sub-index at all. Asserts a tag=0 base before AND after the ALTER, plus correct search, row count and the new column |
| `vector_ivfpq_copy_alter.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | same COPY ALTER base-index coverage as `vector_cagra_copy_alter.sql` |
| `vector_cagra_async_rename.sql` | CAGRA | `gpu_cases/pessimistic_transaction/vector/` | **A pending ASYNC build survives COPY ALTER and renames (#33280 / #33278)**: with the InitSQL held by the `processInitSQLNewTxn` fault point, `ADD COLUMN`; `RENAME TABLE` + `RENAME COLUMN`; a clone renamed before its restore runs (with a control clone); and renames of the primary key, vector column, INCLUDE column and table. Asserts the stored InitSQL vars carry the new names, the job reaches stage 1, the index has a tag=0 base, exact-match probes on base and post-DDL rows, and an INCLUDE filter on the renamed column |
| `vector_ivfpq_async_rename.sql` | IVF-PQ | `gpu_cases/pessimistic_transaction/vector/` | same coverage as `vector_cagra_async_rename.sql`; base-row probes assert a near neighbour (lossy PQ codes) |
| `vector_cagra_sharded.sql` | CAGRA | `gpu_cases/vector/` | `distribution_mode 'sharded'` (2-way + 3-way) via `gpu_multi_simulation` — shard split + top-k merge, exact-match search |
| `vector_ivfpq_sharded.sql` | IVF-PQ | `gpu_cases/vector/` | `distribution_mode 'sharded'` (2-way) via `gpu_multi_simulation` — per-shard codebook + merge, exact-match search |
| `vector_cagra_replicated.sql` | CAGRA | `gpu_cases/vector/` | `distribution_mode 'replicated'` via `gpu_multi_simulation` — full-copy replicas, load-balanced search |
| `vector_ivfpq_replicated.sql` | IVF-PQ | `gpu_cases/vector/` | `distribution_mode 'replicated'` via `gpu_multi_simulation` — full-copy replicas, load-balanced search |

## Distribution modes on a single GPU (`gpu_multi_simulation`)

The `*_sharded.sql` / `*_replicated.sql` cases exercise the multi-GPU dispatch
paths (`distribution_mode 'sharded'` / `'replicated'`) on a one-GPU host. The
test-only session variable `gpu_multi_simulation = N` makes the index present
**N logical GPUs all mapped to physical device 0** (`[0,0,…]`), so the shard /
replica fan-out, merge, and per-rank locking run for real — see
`pkg/vectorindex.SimulateDevices`. The same value must be set for the
`CREATE INDEX` and the `SELECT` so build and search agree on the topology; each
case resets it to `0` at the end. This validates the **orchestration** logic,
not true multi-device behavior (separate VRAM / NVLink / real parallelism).

SHARDED needs enough rows: the splitter rounds each shard down to a multiple of
**32 rows** (word-aligned deleted bitset), so a shard with < 32 rows is empty.
The sharded cases therefore use **128 rows** (64/64 for 2-way, 32/32/64 for
3-way); the replicated cases keep the 20-row set since each replica is a full
copy. Per-rank index/dataset state is keyed by logical **rank** (not device id)
so the N copies coexist on device 0 instead of colliding.

## Layout convention

Cases that depend on **ISCP / async-index CDC** (they `CREATE INDEX ... ASYNC`
and `SELECT SLEEP(...)` to let the CDC consumer catch up) live under
`pessimistic_transaction/vector/`. The pure synchronous-build cases live in
`gpu_cases/vector/`.
| `vector_cagra_null_vector_rank.sql` | CAGRA | `gpu_cases/vector/` | **NULL-vector rule (#33766 / #33769, #33770)** on a CAGRA index with an INCLUDE column: BY RANK in `auto` (EXPLAIN shows `Adaptive Top`) / `post` / `pre` / `force`, DESC, another metric, OFFSET paging, and index-served queries without BY RANK return no NULL-vector row; a filter the index does not serve leaves `post` short and `auto` falls back to a full page, and with fewer qualifying rows than `LIMIT` `auto` returns its terminal `force` branch (ids equal `force`, no NULL-vector row); without an index serving the query NULL-vector rows stay. After the build, a NULL row inserted and a vector set to NULL through CDC are never candidates and the new vector is the top-1. Index-mode probes assert properties (NULL flag, filter), not approximate ranks; exact ids only for `force`, an exact-match control and the CDC tail top-1 |
| `vector_ivfpq_null_vector_rank.sql` | IVF-PQ | `gpu_cases/vector/` | same coverage as `vector_cagra_null_vector_rank.sql`; the base-row control asserts a near neighbour (lossy PQ codes) |
| `vector_cuvs_auto_iterative.sql` | CAGRA, IVF-PQ | `gpu_cases/vector/` | **auto = iterative (#34036, #34106)**: `auto` and the default without `BY RANK` (`enable_vector_auto_mode_by_default`) plan `Iterative: true` with and without a filter, never `force`; a filter outside the INCLUDE columns goes through a SEMI-join membership and fills the page where `post` returns none; IVF-PQ `post` at `nprobe=1` is short where `auto` is full; a membership of 9800 keys in two dense runs 10^9 apart (a paged bitmap) returns only qualifying rows and never an excluded one |

## Sync vs async

Without the `ASYNC` keyword, `cagra_create` / `ivfpq_create` runs inline in
the user's CREATE INDEX txn (the session blocks until the cuVS model is
built) and the CDC task is registered `startFromNow=true`. With `ASYNC`, the
build SQL is stashed as `ConsumerInfo.InitSQL` and executed at the first CDC
iteration; later DML flows through the same CDC stream into the storage
table's tag=1 brute-force overflow.

## Determinism

### Quantization

The `*_quantization.sql` cases exercise the `QUANTIZATION` clause (vectors
stay `vecf32`; only the GPU index's internal storage type changes):
`'float16'` is a near-lossless bit-level f32→f16 conversion, while `'int8'`
is a **learned scalar quantizer** that samples the data for min/max and maps
the range to 256 levels (lossy). Because int8 resolution depends on the data
range, these cases use a tight, well-separated integer set (1..20) so each
value maps to a distinct level and the exact-match probe stays the unique
top-1. Do **not** reuse the wide-range sentinel data (100…800) from the
async/load cases under int8 — adjacent levels would collapse and the result
would not be reproducible.

CAGRA and IVF-PQ are **approximate** indexes — the graph / PQ build is
thread- and floating-point-order dependent, so only the **top-1 exact-match
neighbor** is guaranteed stable across runs. Every search in these cases
probes a vector that either exactly matches an indexed row, or is
overwhelmingly nearest to a single row living in the exact brute-force
overflow. Do not add `LIMIT > 1` assertions over approximate neighbors — the
lower ranks are not reproducible.

## Data

The `*_load.sql` cases use the real SIFT dataset shipped under
`test/distributed/resources/vector/`:
`sift128_base_10k.csv.gz` (10k rows, built into the main index) and
`sift128_base_10k_2.csv.gz` (10k more rows, appended via CDC into the
overflow). Each query vector is itself a dataset member, so its zero-distance
exact match is the deterministic top-1. The remaining cases use small
synthetic `vecf32(8)` data inline.

## Generating `.result`

The `.result` files are produced with mo-tester against a GPU-enabled MO. The
async cases include `SELECT SLEEP(30)` between each DML and its verifying
search to absorb the 10s ISCP sync interval.
