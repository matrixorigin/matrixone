# Filtered vector search: post, pre, iterative and auto for every vector index

Owner issue: #28988. Branch `bug_28988`, based on main with IndexSearchScan for all index
searches (#29746). Every claim in "Claims" names the black-box test that proves it.

Status: proposed.

Design trigger: configuration semantics (new `BY RANK` options and session variables), a wire
contract change (one MORPC bump), a plugin extension point (search capabilities), a GPU hot
path, and more than five owning packages.

## Problem and invariant

A vector top-k with a relational filter,

```sql
SELECT id FROM t WHERE category = 1 ORDER BY l2_distance(v, '[0,0]') LIMIT 10;
```

searches the vector index for a fixed candidate budget and then applies the filter. When the
nearest candidates fail the filter, the page comes back short or empty while qualifying rows
exist:

- the issue fixture (1,000 rows, the nearest 500 have `category = 0`): hnsw returns 0 of 10 rows;
  the exact path returns ids 501..510;
- a 100k × 128-d benchmark with a ~5% filter: recall@10 is 0.18 for hnsw and 0.33 for ivfflat in
  the default mode, against 0.998 for pgvector 0.8 with an iterative scan.

`mode=pre|post|auto` (`BY RANK WITH OPTION`) is honored by ivfflat only; hnsw, cagra and ivfpq
check for `force` alone and ignore every other mode. Under a fulltext `MATCH` they skip the
vector index and run an exact sort.

### Non-goal: no mode returns exactly `LIMIT` rows in general

Approximate search under a filter can return fewer than `LIMIT` rows while qualifying rows
exist. This design narrows *when* that happens, makes the budget visible and tunable, and states
the remaining cases per algorithm and mode in the short-page matrix. `mode=force` (exact search
without the index) is the only mode that never returns a short page.

### Goals

1. `mode=pre` on every vector index: the filter runs inside one index search.
2. `mode=iterative` on every vector index: `pre` whose search widens while the page is short,
   up to a cap the user can set.
3. `mode=auto` on every vector index.
4. Hybrid fulltext + vector top-k on hnsw uses both indexes.
5. The knobs and the filter the index search applies are visible in `EXPLAIN`.
6. With `gpu_mode` on, the cagra and ivfpq searches and their widening never fall back to a CPU
   search.

Success criteria: the issue fixture returns ids 501..510 through the index in `pre` and
`iterative` on hnsw, a full page in `pre` and `iterative` on cagra, and ids 501..510 in
`iterative` on ivfpq and ivfflat; every short-page cell a fixture reaches has a test; queries
without a mode or knob return the rows they return on main.

## Precedent

| System | Mechanism |
|---|---|
| pgvector 0.8 | `hnsw.iterative_scan` / `ivfflat.iterative_scan`: the index scan is a resumable iterator; the executor filters each tuple and keeps pulling until `LIMIT` is met or `hnsw.max_scan_tuples` (total tuples produced) / `ivfflat.max_probes` is reached. The page can be short at the cap. With `iterative_scan = off`, one scan of `hnsw.ef_search` / `ivfflat.probes` is filtered once. |
| Vespa | `targetHits` (internal candidates) with `approximate-threshold` / `filter-first-threshold` chosen from the estimated hit ratio. |
| Lucene / OpenSearch | filtered HNSW (bitset during traversal), internal budget `num_candidates`, output `k`. |
| Weaviate, Qdrant, Milvus | allow-list or bitset pre-filter during graph search; exact scan below a cardinality cutoff. |
| cuVS CAGRA | bitset filter; `search_params.filtering_rate` (auto) widens the internal `itopk` from the filter rate. |

pgvector filters each tuple while its scan runs, so the scan learns how many rows qualify: in
MatrixOne's terms that is `iterative`. MatrixOne's `post` filters in the join after the index
search has returned, like pgvector with `iterative_scan = off`; its `pre` is the filter inside one
search. usearch (hnsw) and cuVS (cagra, ivfpq) return a fixed top-k per call and expose no resume
or list-subset API, so their widening restarts the search with larger knobs. ivfflat has a
resumable cursor (`IvfSearchCursor`), so its widening continues.

## Semantics

### Modes

| mode | meaning |
|---|---|
| `post` | one index search; filters on the primary-key column run inside it, every other filter (INCLUDE columns too) after it |
| no option (default) | `post`, except that filters on INCLUDE columns also run inside the index search; on ivfflat and hnsw `auto` while `enable_vector_auto_mode_by_default` is on (the default) |
| `pre` | the filter runs inside one index search (per algorithm below) |
| `iterative` | `pre` whose search widens while the page is short, up to `max_itopk` / `max_nprobe` |
| `include` | alias of `iterative` on every index (ivfflat's earlier name for it, #24168) |
| `auto` | ivfflat: one search selected from the filter and its estimated selectivity (below); hnsw: `iterative` with a filter (exact over at most 10000 keys), otherwise one index search (2026-12-09); cagra, ivfpq: `iterative` with or without a filter, with no exact search over a small filter; with a filter the PRE scans cannot both evaluate, one index search (2026-12-09) |
| `force` | exact search over the rows whose vector is not NULL, without the vector index |

How each index runs the filter inside its search:

| | `pre` | `iterative` |
|---|---|---|
| hnsw | membership: the keys of the filtered rows (PRE shape) | membership, widening |
| ivfflat | INCLUDE-column and primary-key filters in the search; any other filter through membership | as `pre`, widening |
| cagra, ivfpq | INCLUDE-column and primary-key filters in the GPU search; any other filter through membership, ANDed into the GPU filter mask | as `pre`, widening |

`mode=include` is accepted as an alias of `iterative` for compatibility. Every vector index supports `pre`,
`iterative` and `auto`; the capability check is by interface (below), so an index that supports
neither membership nor an index filter rejects them.

### NULL vectors

A NULL vector is never a nearest-neighbor candidate: no index holds an entry for it that a
search returns. "The vector" of a query is each column argument of the distance function of
its first `ORDER BY` key, or of the select-list expression that key names.

| query | rows whose vector is NULL |
|---|---|
| `BY RANK`, any mode, either direction, with or without an index; joins, `UNION`, `GROUP BY` and window functions included (a window function is computed over the rows whose vector is not NULL) | never returned |
| no `BY RANK`; the first key is an ascending distance function, the query has `LIMIT`, and the column has a vector index whose metric serves the function | never returned, whichever plan runs: the index search, an `auto` branch, the exact sort |
| no `BY RANK`, otherwise (`DESC`, another metric, no index on the column, no `LIMIT`, not a distance function) | returned in SQL order |

`force` is the exact result over the rows whose vector is not NULL; `auto`'s qualifying rows
are those rows. `LIMIT` and `OFFSET` count only those rows: pages of one query in any mode
concatenate to the larger page, and `auto` returns `min(LIMIT, max(m - OFFSET, 0))` rows for
`m` qualifying rows; on ivfflat only while no explicit `max_nprobe` below the number of lists is
reached. A NULL query vector makes every distance NULL; comparing it with `force` is
the oracle.

### Knobs

Set in `BY RANK WITH OPTION`, one `key=value` per string literal, by index family:

```sql
... ORDER BY l2_distance(v, q) LIMIT 10 BY RANK WITH OPTION 'mode=iterative', 'itopk=200', 'max_itopk=5000';
```

| family | knob | meaning |
|---|---|---|
| graph: hnsw, cagra | `itopk`, `max_itopk` | internal candidate list (search breadth): start / cap |
| IVF: ivfflat, ivfpq | `nprobe`, `max_nprobe` | lists probed: start / cap; `max_nprobe = n_lists` probes every list |
| IVF: ivfflat, ivfpq | `itopk`, `max_itopk` | candidates returned from the probed lists: start / cap |

A knob outside the index's family is an error; values are positive integers, `nprobe` at most
80000 (the `probe_limit` range), and a cap is at least its start. An unknown key, or a string
literal that is not one `key=value` pair, is an error. `LIMIT` rows are
returned; the knobs only size the internal search.

With `itopk` set, the candidate budget of a search is `max(itopk, LIMIT)`, lowered to
`max_itopk`; without it, the budget is `LIMIT` in every mode, plus 2 + ⌈`LIMIT`/250⌉ when the
membership is a bloom filter, for its false positives (2026-12-11, 2026-12-12); with `itopk` the
budget is at least that.
`pre` and `post` run one search with that budget. Otherwise the caps bound only the widening of `iterative`. A
budget above the indexed rows searches every row: hnsw and ivfpq bound it by the index rows,
ivfflat by the rows of the probed lists.

Defaults and precedence (most specific wins):

| knob | SQL option | session variable | index parameter | built-in |
|---|---|---|---|---|
| `itopk` | `itopk` | `vector_itopk` | `ef_search` (hnsw), `itopk_size` (cagra) | `LIMIT` (+2 with a bloom membership) |
| `max_itopk` | `max_itopk` | `vector_max_itopk` | — | `iterative`: 20000 (hnsw), 1024 (cagra) |
| `nprobe` | `nprobe` | `probe_limit` | — | `probe_limit` default |
| `max_nprobe` | `max_nprobe` | `vector_max_nprobe` | — | `iterative`: every list |

The session variables default to 0 (unset). `probe_limit` keeps its name, range, default and
plan-time read. The plan carries only the SQL options. `vector_itopk`, `vector_max_itopk` and
`vector_max_nprobe` are read for every execution and never stored in a reusable plan: a scan on
the session's CN reads them when it builds its search request, and the coordinator writes them
into the per-message copy of a scan it sends to another CN. A `SET` after `PREPARE` applies to
the next `EXECUTE`. A session knob is written only into a scan of an algorithm that uses it
(`itopk`, `max_itopk`: vector indexes; `max_nprobe`: ivfflat, ivfpq).

### Which knob acts, per mode

| | `iterative` | `pre` | `post` |
|---|---|---|---|
| hnsw | `itopk` start, `max_itopk` cap | `itopk` | `itopk` |
| cagra | `itopk` start, `max_itopk` cap; cuVS `filtering_rate` (auto) scales the internal list | `itopk` | `itopk` |
| ivfpq | `nprobe` start, `max_nprobe` cap; `itopk` per round | `nprobe`, `itopk` | `nprobe`, `itopk` |
| ivfflat | `nprobe` start, `max_nprobe` cap; `itopk` matters with a bloom membership | `nprobe`, `itopk` | `nprobe`, `itopk` |

A knob with no effect in the chosen mode is accepted, so the same SQL runs in every mode.

### Predictive start

In `iterative` with a membership set, the selectivity is exact: `|S|` qualifying keys over `N`
indexed rows (hnsw) or `n_lists` lists (ivfflat).

- hnsw starts at the candidate budget, at most `max_itopk`: usearch returns only members, so the
  selectivity does not raise it (2026-12-11).
- ivfflat starts at the larger of `nprobe` and `n_lists · budget / |S| × 2`, at most `max_nprobe`.
- cagra starts at the candidate budget and leaves cuVS `filtering_rate` on auto, so the filter
  rate is applied once, by cuVS. `max_itopk` caps what MatrixOne passes; cuVS may scale its
  internal list above it.
- ivfpq starts at `nprobe`: its filter runs in the GPU search, which reports no qualifying count
  before the search.

## Per algorithm

### hnsw (CPU, usearch)

- Search: `HnswModel.Search` per sub-index, merged into a global top-k
  (`pkg/vectorindex/hnsw/search.go`). With a membership set it calls
  `usearchex.FilteredSearchUnsafeWithMembership`: a C predicate tests each usearch key (the
  BIGINT primary key) against the membership filter (cbitmap or sorted64), one cgo crossing per
  sub-index search. usearch navigates through non-matching nodes and keeps only matching keys.
- Knob mapping: usearch searches with `max(itopk, ef_search)`, so a larger count widens the beam
  for that call without changing the shared index's `ExpansionSearch`.
- `pre`: one membership search with the candidate budget.
- `iterative`: `hnsw.IterativeSearch` (`pkg/vectorindex/hnsw/iterative.go`) restarts with
  `itopk × 2` up to `max_itopk`, bounded by the indexed rows, until `LIMIT` rows (at most `|S|`)
  are found. An exact empty key set returns no rows without searching.
- Plan: `pre`, `iterative`, a membership join or a fulltext `MATCH` filter build the PRE shape,
  also for a query vector from a provider row, whose search runs per row in APPLY (PRE plan
  shape, below).
- `auto` (and a query without `BY RANK` while `enable_vector_auto_mode_by_default` is on):
  with a filter or a membership join, `iterative`: the PRE plan, which searches the membership
  keys exactly when at most `vector_membership_ratio` (default 0.01) of the table's rows pass
  (2026-12-11) and otherwise widens the filtered graph search. If the final round still
  returns fewer than `min(LIMIT, |S|)` keys, `auto` replaces it with one exact membership
  search in the same index, even when table statistics are unavailable. Explicit
  `iterative` stops at its cap. Without a filter, or with a filter the PRE scans cannot both
  evaluate, one index search. It never runs `force`: the index is maintained asynchronously, and only an explicit
  `mode=force` reads the table (#29889) (2026-12-09 decision: no `ADAPTIVE_TOP`).
  `enable_vector_prefilter_by_default` applies to ivfflat only.
- Ranking: exact distances on the stored vectors.

### cagra (GPU, cuVS)

- Search: cuVS CAGRA with a per-query bitset built by `build_filter_host_mask`
  (`cgo/cuvs/index_base.hpp`) from `FilterJSON` (the filters on INCLUDE columns and the primary
  key the mode admits) AND the membership AND not-deleted. The membership (`mo_membership_t`,
  `cgo/membership.h`, shared with usearch) is the key set of a PRE plan, built in C memory by
  `docfilter.NewForC` for every C/C++ consumer (hnsw, cagra, ivfpq): a cbitmap when its span
  bitmap is eligible, else the smaller estimate of a CRoaring bitmap (128 B per 2^16-value
  container + 4 B per key) and a sorted64 array (8 B per key). The estimate is reserved with
  the CN memory admission before the build and released by the last `Free`, as for cbitmap.
  The consumers accept only memberships in C memory (`docfilter.CMembershipOf`): these
  three, or a C bloom filter for usearch. cuVS takes only the three exact ones
  (`docfilter.CExactMembershipOf`); neither receives a bloom filter, the keys being int64). A Go-owned sorted64 is an error, never
  searched as no membership.
  `eval_filter_bitmap_cpu_fused` (`cgo/cuvs/filter.hpp`) tests each row's `host_ids` key in
  the same pass as the predicates, so one bitset reaches cuVS, with no allocation for the
  membership: each structure's `contains` (cbitmap's is inline and branch-free on the
  value), CRoaring a roaring lookup, sorted64 a binary search. An index without `host_ids` rejects a membership.
  The search's filter mask and the delete-bitmap copy ANDed into it (rows/8 bytes of CPU
  memory each) are reserved with the CN memory admission for the duration of the search
  when together they are 1 MiB or more (`vectorindex.AdmitFilterMask`); a refusal fails the
  query. In `pre` and `iterative`, and under a membership join or a `MATCH` filter, a filter
  outside the INCLUDE columns builds the PRE shape; in the default mode and `post` it runs
  after the search, in the join. A distance range predicate (`l2_distance(v, q) < K`) runs
  on the search output and never builds the PRE shape.
- Knob mapping: `itopk_size = max(itopk, LIMIT)`; `filtering_rate` stays auto.
- Limit: one cuVS CAGRA search returns at most 1024 keys. `itopk` or `max_itopk` above 1024 as
  a SQL option is an error; a session `vector_itopk` or `vector_max_itopk` above 1024 is lowered
  to 1024, so a value set for hnsw does not fail cagra queries. The `iterative` default cap is
  1024.
- `iterative` (`ScanOptions.Iterative`): `cagra.IterativeSearch`
  (`pkg/vectorindex/cagra/iterative.go`) restarts with `itopk × 2` up to `max_itopk`, bounded by
  the indexed rows, until `LIMIT` rows qualify, or every member of a smaller membership.
- `auto` (and a query without `BY RANK` while `enable_vector_auto_mode_by_default` is on):
  `iterative`, with or without a filter (`resolveCuvsAutoMode`, `pkg/sql/plan/apply_indices_cuvs.go`).
  INCLUDE-column and primary-key filters run in the search; any other filter builds the PRE
  shape and reaches the search as membership. A filter the PRE scans cannot both evaluate (a
  volatile or sequence expression) runs one index search, keeping the INCLUDE filters in the
  search. It never runs `force`:
  the index is maintained asynchronously, and only `mode=force` reads the table (#29889). There
  is no exact search over a small membership: a filter that leaves fewer qualifying rows than
  the graph search finds within `max_itopk` returns a short page.
- Ranking under a filter: a full page can miss nearer qualifying rows when the filter removes
  the rows between the query and them. On 1,000 rows on one line, `graph_degree` 8 and
  `id between 501 and 1000` from the origin, `pre` and `iterative` return 583, 617, 631, 647, 673
  with the default `itopk_size` 64 and 501..505 with `itopk` 256. `iterative` widens on the row
  count, so it does not widen a full page; a larger `itopk` is the remedy.
- Ranking: exact distances on the stored vectors.

### ivfpq (GPU, cuVS)

- Search: cuVS IVF-PQ with the same per-query bitset as cagra. cuVS fills the slots the probed
  lists cannot fill with rows the bitset excludes; the host post-filter
  (`apply_host_post_filter_locked`) replaces each of them with a sentinel whenever a filter is
  present, so a filter the probed lists do not hold returns no row instead of an error.
- Knob mapping: `n_probes = nprobe`; `k` = the candidate budget, at most the rows the probed
  lists hold: the sum of the `n_probes` smallest lists, empty ones included, or the smallest
  non-empty list when that sum is 0 (`ivf_probed_rows_lower_bound`, `cgo/cuvs/index_base.hpp`;
  also the GPU ivf_flat index). Asked for more, cuVS returned slots that are not neighbors: none
  at all after smaller searches, real ids with wrong distances on ivf_pq, or an id repeated with
  an infinite distance on ivf_flat; the intermittent "vector
  magnitude is too large" error was seen only on such searches (2026-12-09). The cap is computed
  per search from its `n_probes`: a larger `nprobe`, and each `iterative` round, raises it. Being a
  lower bound, it can return fewer rows than the probed lists hold; `post` may then be short,
  `iterative` widens.
- Filters: as cagra, membership included; the host post-filter also drops slots the
  membership excludes.
- `iterative` (set as for cagra): `ivfpq.IterativeSearch` (`pkg/vectorindex/ivfpq/iterative.go`)
  restarts with `nprobe × 2` up to `max_nprobe` (every list when unset), until `LIMIT` rows
  qualify, or every member of a smaller membership, or every indexed row. The list count is
  that of the built index (`MultiGpuIvfPq.NLists`), not the catalog option; a generation with
  only the CDC overflow has no list, its first round searches every row and is the last. The
  rounds are at most `log2(n_lists) + 1`; doubling saturates, and a canceled statement ends
  them (as for cagra and hnsw). `ivf_pq::search` has no list-subset or resume API, so each
  round re-scans the earlier lists; with doubling, all rounds cost at most about twice the
  final round. `max_nprobe = n_lists` probes every list. IVF-PQ requires `lists`: an index
  declared without it, inline in `CREATE TABLE` or by `CREATE INDEX`, is refused
  (`TestInlineVectorIndexWithoutOptionsUsesParamsFromTree`, `TestIterativeSearchTerminates`,
  `vector_ivfpq_iterative_overflow.sql`).
- `auto`: as cagra: `iterative`, with no exact search over a small filter. The rounds double
  `nprobe` up to `max_nprobe` (every list when unset), so a page is short only when an explicit
  `max_nprobe < n_lists` is reached; the last round ranks by PQ distance.
- Ranking: PQ distances (approximate) in every mode, including `n_probes = n_lists`; the index
  holds PQ codes only.

### ivfflat (CPU, GPU centroids)

- Search: `IvfflatSearchIndex.Search` (`pkg/vectorindex/ivfflat/search.go`): the
  `IvfSearchCursor` ranks the centroids once; a round scans the next lists' entries with the
  membership set and the filters the index search evaluates (INCLUDE columns and the primary
  key), up to its row limit.
- Filters in the search: a single-column primary key in every mode; INCLUDE columns in every
  mode but `post` (default, `pre`, `iterative`, `auto`). A filter on an INCLUDE
  column in the search admits only qualifying entries, so a round returns more qualifying rows
  than when the filter runs after it.
  No membership join is built when the index search evaluates every filter. Otherwise the
  membership producer scan applies every filter, those the index search evaluates included, so
  the key set holds only rows that pass all of them. A membership set of 100 keys or fewer
  (`exactPkFilterThreshold`) scans those keys in every list.
- `pre`, `post` and the default mode search one round of `nprobe` lists. With a filter, `pre`
  and `iterative` select once the entries that pass the filters on INCLUDE columns and the
  primary key and, when the membership set is exact, whose key it holds, as
  `20261207-ivfflat-include-filter-selection.md` describes, and search that selection;
  `iterative` rounds extend their lists until they hold the round's row limit. A bloom
  membership, and the membership of a `pre` search with no filter on INCLUDE columns or the
  primary key, is applied while the probed lists are scanned, without a selection.
- `auto`: one search; no `ADAPTIVE_TOP` is built:
  - no filter but `v IS NOT NULL` and distance ranges on the sort's distance function, which the
    index search applies: `iterative`, whose first round is `post`'s and whose further rounds
    run only while the page is short (2026-12-09);
  - filters only on INCLUDE columns and the primary key: `iterative`, deciding at run time. The
    first round selects the entries of the index version that pass the filters, reading the
    entries' INCLUDE and key columns, not their vectors. A count of 0 returns no rows. The
    first round searches every list, an exact search over the entries that pass, when it reads
    no more blocks than the lists the round chose, or than `vector_auto_exact_blocks`
    (default 0); otherwise the
    index rounds run, each
    round's lists extended until they hold `ivf_candidate_factor` (default 4) × the round's row
    limit of passing entries. `EXPLAIN ANALYZE` shows `Vector Index Auto Decision: counted_rows=N decision=exact|index`, with
    N summed over the searches of every CN and, when they decide differently, the number of
    searches per decision (`decision=exact:1,index:1`).
  - other filters, from their estimated selectivity `s` (`Stats.Selectivity`), at plan time:
    fewer than `LIMIT × 2` rows in the table or estimated to pass the filters (`s` × the table's
    rows), `force`; otherwise `iterative`. `auto` never runs `post` for a query with
    a filter. The `iterative` search then decides at run time as above, counting the entries
    that pass the filters on INCLUDE columns and the primary key and whose key the exact
    membership set holds; with a bloom membership it runs the index rounds without counting.
    With no filter on INCLUDE columns or the primary key, it selects only when the membership
    set holds at most `vector_membership_ratio` (default 0.01) of the table's rows;
    a larger set is applied while scanning the lists of the membership rounds (2026-12-11).

  A query without a `BY RANK` option runs `auto` while `enable_vector_auto_mode_by_default`
  is on (the default). For filters on other columns the estimate decides speed, not the rows:
  `iterative` widens until the page is full and `force` is exact, but a `post` chosen from an
  estimate above the real selectivity can return a short page. Estimates are accurate for
  primary-key ranges; an equality on a skewed column is estimated at 1/NDV and `<>` at 0.9,
  whatever the data. With `QUANTIZATION`, the exact search over the entries ranks by their
  quantized vectors.
- `iterative`: `ivfflat.IterativeSearch` (`pkg/vectorindex/ivfflat/iterative.go`) runs in the
  reader (`plan_reader.go`). Each further round continues the cursor with twice the previous
  round's lists (at most 4096 per round) until the reader holds the candidate budget (at most
  `|S|` for an exact set), all lists are probed, or the lists probed reach `max_nprobe`. A
  search split across CNs (one reader per CN, for large entries tables) widens on each CN's
  reader over that CN's partition, until the reader holds the candidate budget, so `auto` is
  short only at an explicit `max_nprobe` (2026-12-09). An iterative search never splits into
  local readers (local DOP): it widens on one reader.
- Centroid ranking: the rounds walk one permutation of the centroid ids
  (`completeCentroidRanking`). A query vector whose centroid distances tie or are not numbers
  (a zero vector under cosine) has its duplicate centroids dropped and the missing lists appended
  in id order, so each list is scanned once.
- `EXPLAIN ANALYZE` prints the rounds (`round_count`).
- Ranking: exact on the stored entries; quantized entries (`quantization` option) rank by the
  quantized values.

### Ranking precision by storage type

| storage | ranking |
|---|---|
| native f32 / f16 / bf16 / int8 / uint8 columns | exact on the user's values (hnsw, cagra, ivfflat) |
| scalar-quantized storage of an f32/f16 column | exact on the quantized values |
| ivfpq | PQ-approximate |

## Short-page matrix

"Short" means fewer than min(`LIMIT`, qualifying rows). A cell reads "short when ...".

| | post | pre | iterative | auto | force |
|---|---|---|---|---|---|
| hnsw | the filter rejects more candidates than the one search returned | the one search misses qualifying nearest rows | `max_itopk` reached first | never | never |
| cagra | as hnsw | the one search misses qualifying rows | `max_itopk` reached | as `iterative` | never |
| ivfpq | as hnsw, over `nprobe` lists | the `nprobe` lists hold too few qualifying rows | `max_nprobe < n_lists` reached | as `iterative`; never with `max_nprobe` unset | never |
| ivfflat | as ivfpq | the `nprobe` lists hold too few qualifying rows, also when only a few rows pass a filter on INCLUDE columns and the primary key (it runs in the search; no exact membership set); never for 100 keys or fewer through membership | `max_nprobe < n_lists` reached, or the search split across readers; never for 100 keys or fewer | an explicit `max_nprobe < n_lists` reached by the index search it selects; never with `max_nprobe` unset | never |

`auto` runs the one search it selects on every index and never runs `force`; `force` is never
short. hnsw's and cagra's `iterative` is short only when `max_itopk` is reached, ivfpq's only
when an explicit `max_nprobe < n_lists` is. Qualifying rows exclude rows whose vector is NULL (NULL vectors, above).

## Architecture

### Two layers

- **Regular search**: the algorithm's single search call (Go reader, plus the C++ engine for
  cagra and ivfpq): query, knobs and filter in, candidates out.
- **Iterative search**: one Go file per algorithm, `pkg/vectorindex/<algo>/iterative.go`. It owns
  the start, the rounds and the caps; each round is the regular search (for cagra and ivfpq a cgo
  call into cuVS). It computes no distances. A scan that is not `iterative` calls the regular
  search directly.
- Each policy implements `searchplugin.IterativeSearchHooks` (`pkg/indexplugin/search/hooks.go`):
  `StartRound` returns the first `Round{ITopK, NProbe}` from the request and the `SearchStats`
  known to the caller (indexed rows, members, lists, lists probed); `NextRound` returns the next
  round after one that returned too few rows, or stops.

### Capabilities

Optional search-plugin interfaces next to `CandidateBudgetHooks`:

```go
type MembershipHooks interface{ SupportsMembership() bool }   // hnsw, ivfflat, cagra, ivfpq
type IndexFilterHooks interface{ SupportsIndexFilter() bool } // cagra, ivfpq, ivfflat
```

`pre`, `iterative` and `auto` need either. They replace the algorithm-name
checks in `vectorIndexSupportsContext` (`pkg/sql/plan/apply_indices.go`) and
`apply_indices_vector.go`. The mode check runs after an index proves it serves the query, so an
index the planner does not use cannot reject the query.

### PRE plan shape

```
INNER JOIN(scan, SEMI(IndexSearchScan, filtered scan → PROJECT pk))
```

with a membership runtime filter (`UseMembershipFilter`, `MustApply`) from the filtered scan to
the `IndexSearchScan`, passed to the reader as `Request.MembershipFilter`. One builder,
`buildVectorPreFilterJoin` (`pkg/sql/plan/apply_indices_vector_pre.go`), serves every vector
index; ivfflat passes its IVF-only steps as hooks. ivfflat, cagra and ivfpq pass the filters
their index search evaluates to the copied scan too (`producerFilters`), so the key set holds
only rows that pass every filter. The hash build of the membership join builds one key set
and every reader shares it: the hnsw, cagra and ivfpq readers take it with
`vectorindex.ShareMembership` and reject `MembershipFilterRequired` without a filter. An
integer primary key (every hnsw, cagra and ivfpq index) gets an exact set, and the membership
is required; an integer key never gets a bloom filter, and memory admission refusing its set
publishes no membership when it is optional and fails the statement when it is required. Any
other key (ivfflat only) gets a bloom filter, and the membership is optional for the producer;
an ivfflat search whose planned membership was not published fails the statement, since
without it the search would fill its candidates with rows the join removes (2026-12-12):
the join removes its false positives, so a page can be short (2026-12-09 decision: no exact
non-integer key set, whatever the key count, the small-set scan included: a few keys are not a
small set, since one key can be 1 MB, while a bloom filter's size depends on the key count only). The bloom filter
is sized for the rows it is tested against, whether or not the join keeps its key check: its
false positives over them are at most 0.1% of its keys, and its rate at most 0.1%, with at most 4 hash functions
(2026-12-12). The fulltext
readers keep their pushed top-K with a bloom membership too: the rows they return are the
leading rows of the exact answer, and a page can be short (2026-12-09 decision).

The exact integer set is collected from every input batch of the hash build, before the
batch is retained, into a paged bitmap. When the join runs on one CN with several build
pipelines, a `MembershipCollect` at the top of each build pipeline collects instead, in
parallel, readies its set at the end of its input and passes its batches on; the hash build
merges the sets once its input ends, and fails a required membership, or publishes none for an
optional one, when a collector failed or did not report. On several CNs each CN's hash build
collects what it receives, and the set never leaves its CN. A join that builds a membership is
never shuffled: it builds its set once, from its whole build side (2026-12-10).

The set is a paged bitmap (`20261210-paged-bitmap.md`): it holds any key distribution within
about 9 bytes per key, reserves every allocation with memory admission, and is sorted once,
in the merge. At the end the set is a cbitmap when its span bitmap is no larger than a sorted
key array, else the paged bitmap itself.
A left SEMI join that probes only
for key presence (one equality, the same key type on both sides; the PRE membership join) tests
probe keys against that exact set: the hash build then builds no hash map, and with a required
membership keeps no build batches either (`HashBuildMembershipProbe` in the hash build's
operator stats). Without an exact set it builds the hash map as before.

A query vector from a provider row that returns at most one row (#29702) puts the search under
`CROSS APPLY(provider, IndexSearchScan)`, the left side of the membership join, on every vector
index. On cagra and ivfpq, a filter on INCLUDE columns runs inside each row's search and builds
no membership. The APPLY receives the membership once per run, at its first provider row, and
every row's search applies it as a literal query vector's search does, so each row's page is
filled from qualifying rows. The membership is built on the APPLY's CN: a required membership
needs one complete producer with every APPLY on its CN, or the statement fails, and an APPLY
that carries one never runs on another CN (2026-12-16, #34376).

The PRE shape evaluates the scan's filters twice, in the membership producer and on the
row-fetch scan, and the membership join in both. When either reads a sequence function or a
volatile expression (`nextval`, `rand()`, ...), every index leaves the query to the exact sort,
which evaluates it once per row, as `auto` runs `force` for such a region.

### Auto

`auto` resolves to one search plan per index when the plan is built: ivfflat
(`apply_indices_ivfflat.go`), hnsw (`apply_indices_hnsw.go`), cagra and ivfpq
(`resolveCuvsAutoMode`, `apply_indices_cuvs.go`). No plan holds more than one candidate search
for a vector top-k, and none runs `force` at run time (2026-12-09: the `ADAPTIVE_TOP` node and its
operator are removed). Each index search binds under its own alias (`mo_<algo>_alias_N`, the
smallest unused `N`).

### Hybrid fulltext + vector

A `MATCH` in the scan's filters is one more filter the PRE shape evaluates in the filtered scan.
hnsw builds the PRE shape for it, so its hybrid top-k uses both indexes and returns the exact
matching rows; so do cagra and ivfpq, whose GPU mask ANDs the matching keys. ivfflat keeps its
post-filtered behavior. On every index the PRE shape runs a filter-only `MATCH` once, in the
membership producer: the row-fetch scan drops it once both primary-key joins are built (#30178,
shared by `buildVectorPreFilterJoin`). A `MATCH` whose score the query also reads runs on both.

### Post: one search

The residual filter runs in the join above the `IndexSearchScan`, after the search has returned,
so the search cannot count the rows that survive it and has no signal to widen on. Only
primary-key predicates run inside it: every index entry carries the key (`__mo_index_pri_col` on
ivfflat, `host_ids` on cagra and ivfpq). A short `post` page is filled by `iterative`, or by
`auto`.

### Row fetch

Both shapes read the result rows from the base table by key: the candidate keys reach the
row-fetch scan as a runtime filter, whatever their count, so the scan reads only the candidate
rows. A secondary index on a filtered column replaces that scan only when it covers the query
(an index-only scan); a join through the index is not planned on it, on every index, and
`FORCE INDEX` / `USE INDEX` hints do not apply to it (they apply to the query's other scans
of the table, the membership producer among them). When the planner puts the row fetch on the
build side of the join (the filtered rows are estimated fewer than the candidates), it reads
the filtered rows without the candidate filter (2026-12-13).

### End-to-end flow (iterative on cagra)

1. The planner serializes the filters on INCLUDE columns and the primary key to `FilterJSON`
   and sets `Iterative` when no other filter remains on the scan.
2. `CagraSearch.Search` runs the rounds of `cagra/iterative.go`, each the regular search
   through cgo.
3. C++ builds the per-query bitset (filter AND not-deleted) under the shared lock and uploads
   it; cuVS searches with no MatrixOne lock held.
4. While fewer than `LIMIT` keys came back and the cap allows, step 2 repeats with doubled
   `itopk`.
5. The candidates join back to the table; the top `LIMIT` rows are returned.

## GPU policy

With `gpu_mode` on, cagra and ivfpq search and widen on the GPU only; a GPU out-of-memory error
is returned as an error. The relational filtered scan, the host-side mask build
(`build_filter_host_mask`) and hnsw are CPU by design. `force` is the exact sort without the
index and is unchanged by this design. ivfflat's PRE with a required membership and several
partitions routes its centroid search on the CPU (`ivfflat/plan_reader.go`).

## Compatibility

- **Wire**: `IndexSearchScan.internal_topk`, `max_internal_topk` and `max_nprobe` (`nprobe` is the
  IVF algorithms' existing `algo_options` probe count) with a dedicated MORPC version,
  `vectorscan.SearchKnobsProtocolVersion`. A scan carrying any of them, from the SQL option or a
  session variable, requires that version on every CN that runs it; a scan without them requires
  `vectorscan.IndexSearchScanProtocolVersion`. The knob epoch is not shared with any other
  feature, so a CN at an earlier epoch, including one that has other features of the same
  cumulative series, is refused at placement, at the send-time destination re-probe and on the
  execution-stream handshake.
- **Membership**: no version change; an older hnsw, cagra or ivfpq reader refuses
  `MembershipFilterRequired`, so a CN of an older build fails a PRE plan instead of ignoring the
  filter. The cuVS filtered-search C functions take a `mo_membership_t`; the XCall SDK, libmocuvs and the Go
  bindings ship together.
- **Defaults**: the default mode is unchanged; widening runs only under `mode=iterative`.
  `mode=include`, ivfflat's earlier name for it (#24168), stays accepted as an alias of `iterative`,
  so existing queries keep running.
- **Scan options**: `iterative` is a field of the hnsw, cagra, ivfpq and ivfflat `algo_options`
  JSON. A CN of an older build ignores it: hnsw, cagra and ivfpq search once; ivfflat widens a
  scan marked multi-round (`BucketExpandStep`) and searches a membership scan once.
- **Observability**: `EXPLAIN` prints `Candidate Limit`, ivfflat's and ivfpq's `NProbe`, the SQL
  options `Internal Top-K`, `Max Internal Top-K` and `Max NProbe` when set, and the filter the
  search applies (`Index Filter`: ivfflat's pre-filters; cagra's and ivfpq's `FilterJSON` as SQL).
  Session-variable values are not in the plan and are not printed.

## Resources and performance

- **Membership filter (hnsw)**: built once per reader through the docfilter memory admission,
  shared read-only by the sub-index searches, freed when the reader closes.
- **GPU mask**: built per query; never written into the shared delete bitsets or their device
  caches, and never bumps their version. `id_to_index_` is not used.
- **Rounds**: bounded by the caps, about `log2(cap / start)`. A cagra/ivfpq `iterative` search
  builds the host mask once (`prepare_bitset`: one pass over `host_ids`, one mask per index,
  shard and overflow) and every round searches with it; the deletes are those when it is built.
  ivfpq rounds re-scan earlier lists, about twice the final round in total; ivfflat rounds do
  not re-scan.
- **No lock is held across a GPU call** (`CLAUDE.md`).

## Alternatives

| Alternative | Decision |
|---|---|
| A fixed over-fetch multiplier only | Rejected: the issue's 0/10 and recall 0.18 come from it. Removed for vector indexes 2026-12-11: the budget is `LIMIT`. |
| An exact tier inside `pre` for small qualifying sets, or an `exact` option | Rejected: `pre` is a filtered ANN; `mode=force` is the exact path. |
| One generic iterative search for all algorithms | Rejected: knobs and widening differ (restart vs continue, beam vs probes); one policy per algorithm. |
| The widening loop in C++ | Rejected: the loop is policy, kept in Go next to the other algorithms'; C++ keeps the single search. |
| Membership key sets in the cagra/ivfpq C++ mask | Accepted: the mask pass already visits every row for the predicates and deletes; the membership adds one probe per row whose predicates pass (a cbitmap bit test inline, a CRoaring or sorted64 `contains`), no allocation and no GPU code. |
| Membership format for C/C++ consumers | cbitmap first, else the smaller estimate of CRoaring and a C sorted64, all in C memory and admitted before the build. A Go-owned sorted64 copied into C++ would double the memory, and CRoaring alone is about 90 B per key when every key has its own container (11x sorted64). Go consumers (ivfflat, fulltext) keep cbitmap or Go sorted64. |
| ivfpq exact ranking (decode codes, or read raw vectors) | Rejected: decoded PQ codes are approximate; raw vectors need a table read inside the index path. |
| cagra and ivfpq exact search over a small filter (the mask's pass count before the search; cagra gathers the member rows of its device dataset, ivfpq probes every list) | Rejected (2026-12-09): `auto` runs `iterative` only; cagra may return a short page at `max_itopk` (decision log). |
| Widening in `post` | Rejected: re-running a compiled search means restarting a running scope tree, and unrolled rounds repeat the table join. `iterative` and `auto` fill a short `post` page. |
| pgvector's `max_scan_tuples` name | Rejected: `max_itopk` / `max_nprobe` match the per-round knobs of usearch and cuVS; `max_itopk` ≈ `max_scan_tuples` for the final round, `max_nprobe` = `ivfflat.max_probes`. |

## Claims

`cases/` and `gpu_cases/` are under `test/distributed/`.

| # | Claim | Black-box test |
|---|---|---|
| 1 | A query without a mode or knob returns the rows it returns on main, on all four indexes, except an ivfflat query vector that ties every centroid (claim 15). | the existing case files that create an ivfflat, hnsw, cagra or ivfpq index under `cases/vector/` and `gpu_cases/vector/` |
| 2 | `pre`, `iterative` and `auto` are accepted on hnsw, ivfflat, cagra and ivfpq; `include` is accepted on every index as an alias of `iterative` and returns its rows. | `cases/vector/vector_filtered_search_modes.sql` (hnsw, ivfflat), `gpu_cases/vector/vector_filtered_search_knobs_gpu.sql` (cagra, ivfpq) |
| 3 | `itopk` and `max_itopk` are accepted on every vector index, `nprobe` and `max_nprobe` on ivfflat and ivfpq only; values must be positive integers with a cap at least its start. | `cases/vector/vector_filtered_search_knobs.sql`, `gpu_cases/vector/vector_filtered_search_knobs_gpu.sql` |
| 4 | `EXPLAIN` shows `Internal Top-K`, `Max Internal Top-K`, `Max NProbe` and `NProbe` from the SQL options. | `cases/vector/vector_filtered_search_knobs.sql`, `gpu_cases/vector/vector_filtered_search_knobs_gpu.sql` |
| 5 | A `SET vector_itopk` or `SET vector_max_nprobe` after `PREPARE` applies to the next `EXECUTE` and stops applying once reset; the SQL option wins over the session variable. | `cases/vector/vector_filtered_search_knobs.sql` |
| 6 | With one search, `itopk` covering the index returns a full page on the issue fixture where the default budget returns none, on all four indexes (ids 501..510 on all but cagra, whose graph build is not deterministic); `max_itopk` lowers `itopk`. | `cases/vector/vector_filtered_search_knobs.sql` (hnsw, ivfflat), `gpu_cases/vector/vector_filtered_search_knobs_gpu.sql` (cagra, ivfpq) |
| 7 | `post` runs one search: `max_itopk` and `max_nprobe` without `itopk` do not change its rows. | `cases/vector/vector_filtered_search_knobs.sql` |
| 8 | `post` runs only primary-key filters inside the index search; the default mode also runs INCLUDE-column filters there (cagra, ivfpq, ivfflat); ivfflat `pre` and `iterative` also run them there, `pre` without a membership join when every filter is on an INCLUDE column or the primary key; ivfflat `post` with a filter on an INCLUDE column runs `force` when its page is empty. | `cases/vector/vector_filtered_search_ivfflat.sql`, `gpu_cases/vector/vector_filtered_search_gpu.sql` |
| 9 | The issue fixture returns ids 501..510 in `pre` and `iterative` through the hnsw index, for l2 on a five-sub-index table and for cosine, where the default mode returns none. | `cases/vector/vector_filtered_search_hnsw.sql`, `cases/vector/vector_filtered_search_modes.sql` |
| 10 | With the filter on an INCLUDE column, the issue fixture returns a full page in `pre` and `iterative` on cagra, and ids 501..510 in `iterative` on ivfpq where `pre` with `nprobe=1` returns none; with a filter outside the INCLUDE columns `pre` and `iterative` run it through membership and return the `force` rows. | `gpu_cases/vector/vector_filtered_search_gpu.sql` |
| 11 | `iterative` (hnsw, ivfflat) and `pre` (hnsw) return zero rows for zero qualifying rows, all qualifying rows when fewer than `LIMIT` qualify, and the `force` rows when exactly or more than `LIMIT` qualify, with periodic, `IN`, combined and `NULL` filters, `OFFSET` and a prepared `LIMIT`. | `cases/vector/vector_filtered_search_hnsw.sql`, `cases/vector/vector_filtered_search_ivfflat.sql` |
| 12 | Each short-page cell a fixture reaches: with `max_nprobe` below what the filter needs the `iterative` page is short on ivfflat and ivfpq, and with the cap raised it fills; ivfflat and ivfpq `pre` search one round and are short on the issue fixture; ivfflat `pre` with a filter on INCLUDE columns and the primary key that 10 rows pass is short where `iterative` fills; hnsw `iterative` fills at `max_itopk` = `LIMIT`. | `cases/vector/vector_filtered_search_ivfflat.sql`, `gpu_cases/vector/vector_filtered_search_gpu.sql`, `cases/vector/vector_filtered_search_hnsw.sql` |
| 13 | A bare `auto` top-k on hnsw runs `iterative` PRE with a filter and one index search without one, never `ADAPTIVE_TOP` or `force`: it returns the qualifying nearest rows where every nearest row fails the filter, also with a prepared `LIMIT`, inside an outer query and with more than one output column; on cagra and ivfpq it runs `iterative` with and without a filter, never `force`, also as the default without `BY RANK`, and returns a full page where `post` is short. | `cases/vector/vector_filtered_search_hnsw.sql` (hnsw), `gpu_cases/vector/vector_filtered_search_gpu.sql`, `gpu_cases/vector/vector_cuvs_auto_iterative.sql` (cagra, ivfpq) |
| 14 | A hybrid `MATCH` + vector top-k on hnsw uses the fulltext index and the vector index through the PRE shape and returns the rows of the table without a vector index, also with a query vector from a provider row; on ivfflat a query vector from a provider row returns the rows of the table without a vector index. cagra and ivfpq use the PRE shape under `MATCH` and for a primary-key join with another table, and search per row in `CROSS APPLY` with a query vector from a provider row: cagra returns the rows of the table without a vector index, ivfpq a full page of matching rows ranked by PQ distance. | `cases/vector/vector_hybrid_fulltext.sql` (hnsw), `gpu_cases/vector/vector_hybrid_fulltext_gpu.sql` (cagra, ivfpq) |
| 15 | ivfflat rounds scan each list once: a query vector that ties every centroid (a zero vector under cosine) returns no duplicate rows in `iterative`. | `cases/vector/vector_filtered_search_ivfflat.sql` |
| 16 | ivfflat `pre` and `iterative` build the membership key set from every filter: an INCLUDE-column filter narrows the keys as well as the index search. | `cases/vector/vector_filtered_search_ivfflat.sql` |
| 17 | An ivfpq search whose filter on an INCLUDE column admits no row in the probed lists returns no row instead of an error, in the default mode, `pre` and `iterative`. | `gpu_cases/vector/vector_filtered_search_gpu.sql`; `cgo/cuvs/test/ivf_pq_test.cu` `FilterEmptyInProbedListsPadsWithSentinels` |
| 18 | `EXPLAIN` shows the filter the cagra and ivfpq search applies as SQL (`Index Filter`). | `gpu_cases/vector/vector_filtered_search_gpu.sql` |
| 19 | On a cagra index over more than 1024 rows where fewer than `LIMIT` rows qualify, `iterative` returns the qualifying rows; `itopk` or `max_itopk` above 1024 is an error as an SQL option and lowered to 1024 as a session variable. | `gpu_cases/vector/vector_cagra_itopk_limit.sql` |
| 20 | On cagra and ivfpq a filter outside the INCLUDE columns in `pre` and `iterative` builds the PRE shape, whose producer scan also applies the INCLUDE filter, and the default mode does not; `iterative` fills the page with qualifying rows (the `force` rows, up to PQ ranking on ivfpq) and an `id IN (subquery)` membership join returns the `force` rows; the GPU mask ANDs a cbitmap, CRoaring, sorted64 or paged bitmap membership with the predicates and deletes, also on a shard slice, and rejects other kinds and an index without `host_ids`. | `gpu_cases/vector/vector_filtered_search_gpu.sql`; `cgo/cuvs/test/filter_test.cu` `EvalFilterMembershipTest`, `cagra_test.cu` / `ivf_pq_test.cu` `FilteredSearchAppliesMembership`; `pkg/common/docfilter/cmembership_test.go` `TestNewForCPicksByEstimate`, `TestNewForCAdmissionDenied` |
| 21 | `pre` and `iterative` with a `nextval` filter return the `force` rows and advance the sequence once per row, on all four indexes. | `cases/vector/vector_filtered_search_hnsw.sql`, `cases/vector/vector_filtered_search_ivfflat.sql`, `gpu_cases/vector/vector_filtered_search_gpu.sql`; `pkg/sql/plan/vector_pre_replay_test.go` `TestVectorPreVolatileFilterRunsOnce` |
| 22 | `itopk` at the largest unsigned 64-bit value returns `LIMIT` rows on hnsw, ivfflat (INCLUDE columns) and ivfpq, in the default mode and `pre`; on cagra it is an error (above 1024). | `cases/vector/vector_filtered_search_knobs.sql`, `gpu_cases/vector/vector_filtered_search_gpu.sql`; `pkg/vectorindex/ivfflat` `TestIvfSearchIncludeModeOversizedRoundLimit`, `TestSortAndLimitExactResultsOversizedLimit`, `TestScanEntriesOversizedLimitKeepsStorageTopK` |
| 23 | Rows whose vector is NULL: a `BY RANK` query returns none in `auto`, `post`, `pre` and `force`, under `DESC`, through an alias, an argument alias, a join, `UNION ALL`, `GROUP BY` and a window function in the select list (whose values match the `v IS NOT NULL` query), and `LIMIT`/`OFFSET` pages count only rows with a vector; without `BY RANK` an ivfflat-indexed column returns none in the default mode, `pre`, implicit `auto`, with a tie-break key and over a join; `DESC`, another metric, an unindexed column and no `LIMIT` keep them. | `cases/vector/vector_null_vector_rank.sql`, `cases/vector/vector_ivf_equi_join.sql`; `pkg/sql/plan/apply_indices_vector_null_test.go` (hnsw, ivfflat plans) |
| 24 | A paged bitmap returns exactly the keys added (count, range, membership, iteration, ascending key list, serialization) for dense, sparse, clustered, duplicated and NULL keys, at any thresholds; with a byte budget it stops at a row and resumes there, never holding more than the budget; merging collectors' sets gives the set of all their keys, with at most a few reservations per merge. | `tests/test_pbitmap.c`, `tests/test_pbitmap_comb.c` of github.com/cpegeric/pbitmap (the design against a sorted reference and a sorted64 build, single and 8 collectors); `pkg/common/docfilter/cbitmap_test.go` `TestPagedBitmap*`; `pkg/sql/colexec/membershipcollect/collect_test.go` |
| 25 | A join that builds a membership is not shuffled however large its build side; the same join without a membership is. | `pkg/sql/plan/shuffle_test.go` `TestDetermineShuffleForJoinKeepsMembershipBuildWhole` |
| 26 | A query vector from a provider row that returns at most one row: hnsw and ivfflat `pre`, `iterative`, `auto` and the default return the `force` rows when the nearest rows fail the filter, and no rows when no row qualifies; `post` returns a short page. The search inside the APPLY probes the membership, required for an integer key; a received membership is shared by every row's search and released with the APPLY's run. | `cases/vector/vector_filtered_search_hnsw.sql`, `cases/vector/vector_filtered_search_ivfflat.sql`, `cases/vector/vector_hybrid_fulltext.sql`; `pkg/sql/plan/apply_indices_provider_child_limit_test.go` `TestProviderChildPreFilterBuildsMembership`; `pkg/sql/colexec/vectorscan/membership_test.go`; `pkg/sql/compile/runtime_filter_topology_apply_test.go` |
| 27 | On cagra and ivfpq, a query vector from a provider row that returns at most one row searches the index per row in `CROSS APPLY`: without the filter column in INCLUDE each row's search probes the membership built through the SEMI join, with it the search evaluates the filter. `pre`, `iterative`, `auto` and the default return the `force` rows when the nearest rows fail the filter, and on cagra also when qualifying rows are among the nearest (ivfpq ranks those by PQ distance); `post` returns a short page, a provider of several rows keeps the exact sort, and no rows return when no row qualifies. | `gpu_cases/vector/vector_cuvs_provider_query_vector.sql`; `pkg/sql/plan/apply_indices_provider_child_limit_test.go` `TestProviderChildCuvsSearchRunsPerProviderRow`, `TestProviderChildPreFilterBuildsMembership` |

## Decision log

- No mode is described as returning exactly `LIMIT` rows; the design documents per algorithm and
  mode when a page can be short. `mode=force` is the exact path; there is no exact tier inside
  `pre` and no `exact` option.
- The default mode is unchanged. `post` is one search with only primary-key filters inside it;
  there is no `post` widening.
- `pre` is the filter inside one search; widening is `iterative` (pgvector's iterative scan).
  `include`, ivfflat's earlier name for it, is an alias of `iterative` on every index. `auto`'s
  middle branch is `pre`.
- ivfflat `pre` runs filters on INCLUDE columns in the index search, as the default mode,
  `iterative`, cagra and ivfpq do; only filters on other columns go through membership. Before
  this design ivfflat `pre` sent them through membership.
- cagra and ivfpq run `pre` and `iterative` on their GPU filter of INCLUDE columns and the
  primary key, and any other filter through membership ANDed into the same mask.
- The ivfpq host post-filter runs whenever a filter is present: IVF-PQ pads with excluded rows
  whenever the probed lists hold fewer than `LIMIT` qualifying rows, not only when the whole
  index does.
- Knobs by family, set in SQL options and session variables, the SQL option first. `probe_limit`
  stays `nprobe`'s session default.
- The `iterative` `max_itopk` default is 20000 (pgvector's `hnsw.max_scan_tuples` default) on hnsw
  and 1024 on cagra, the most keys one cuVS CAGRA search returns. cagra rejects a SQL `itopk` or
  `max_itopk` above 1024 and lowers a session value above it: the session variables are shared
  with hnsw.
- One Go iterative search per algorithm on top of the regular search, including the GPU indexes;
  hnsw, cagra and ivfpq restart, ivfflat continues its cursor; cagra leaves `filtering_rate` on
  auto; ivfpq's end state is `n_probes = n_lists` with PQ ranking.
- With `gpu_mode` on, cagra and ivfpq never fall back to a CPU search.
- A session knob is written only into a scan of an algorithm that uses it, so a fulltext search
  does not require `vectorscan.SearchKnobsProtocolVersion`.
- 2026-12-03 (#33766, #33769): rows whose vector is NULL follow "NULL vectors" above. One rule
  for every mode and plan replaces per-path behavior, under which `auto` returned NULL-vector
  rows only when it fell back to the exact sort and `force` returned them while index modes did
  not. The NULL-candidate scan of #33597 is reverted (#33768). Without `BY RANK` the rule keys on
  the index existing for the column and metric, not on the plan the optimizer picks, so the
  rows do not depend on statistics. A query that no index can serve keeps SQL semantics.
- 2026-12-07 (#34029): `post` is one index search on every index, IVF-Flat included: the
  IVF-Flat empty-page `force` fallback of explicit `post` with a filter on an INCLUDE column
  (#29204) is removed, so an empty `post` page is returned as is.
- 2026-12-07 (#34036): ivfflat `auto` runs one search. No filter: `post` (`iterative` since
  2026-12-09, so a short first round widens). Filters only on
  INCLUDE columns and the primary key: `iterative`, which counts the entries that pass them and
  searches every list exactly when that reads no more blocks than the lists the first round
  chose. Other filters: `iterative`, or `force` when the table, or the rows estimated to pass,
  are fewer than `LIMIT × 2`. It
  no longer builds `ADAPTIVE_TOP` or scales `nprobe` by the selectivity.
  `enable_vector_auto_mode_by_default` is on by default, so a query without `BY RANK` on an
  ivfflat index runs `auto`. hnsw follows on 2026-12-09, cagra and ivfpq on 2026-12-09
  (below).
- 2026-12-08 (#34036): with a filter, ivfflat `auto` never runs `post`; `vector_auto_post_selectivity`
  is removed. With the filter selected once, the index search over the selection is faster than
  `post` at every selectivity measured (0.1% to 99% on 1M rows) and returns full pages.
  `pre` and `iterative` with filters only on INCLUDE columns and the primary key search the
  selection too. ivfflat `auto` may return a short page only at an explicit `max_nprobe` below
  the number of lists.
- 2026-12-09 (#34036): cagra and ivfpq `auto`, and their default while
  `enable_vector_auto_mode_by_default` is on, run `iterative` with and without a filter, as
  ivfflat; hnsw keeps one index search without a filter. With no index building it, `ADAPTIVE_TOP` (plan node, `adaptivetop`
  operator, the multi-region `force` rewrite) is removed; plan node number 57 and operator type
  65 stay reserved.
- 2026-12-09 (#34036): cagra and ivfpq `auto` have no exact search over a small filter; they
  run `iterative` only. hnsw measures the member keys from its stored vectors and ivfflat
  counts its entries, but on cagra and ivfpq a filter on INCLUDE columns or the primary key is
  evaluated in C++, inside the cuVS mask build, so the Go policy has no count of the passing rows
  before it chooses a round; only a membership has one. An exact search would need GPU code:
  the mask's pass count returned before the search and, for cagra, the member rows gathered
  from its device dataset (ivfpq keeps no raw vectors, so its exhaustive search, every list,
  still ranks by PQ distance). Instead cagra widens `itopk` up to `max_itopk` (1024, at most the
  indexed rows), and may return a short page: a filter whose qualifying rows the graph search
  does not reach within that cap. ivfpq widens `nprobe` up to every list unless `max_nprobe`
  caps it.
- 2026-12-09 (#34106 review): a membership on a non-integer key (varchar primary key) is a bloom
  filter, not an exact set, whatever the key count: a small key set, and the scan of every list
  that ivfflat runs for it, use the bloom filter too. A key count does not bound an exact
  set's size, since one varchar key can be 1 MB (100 keys, 100 MB); a bloom filter's size
  depends on the key count only. Its false positives can take candidate
  slots inside the index search, before the top-K is cut, so such a page may be short; integer
  keys, which every hnsw, cagra and ivfpq index and most ivfflat tables have, get an exact set.
- 2026-12-09 (#34106 review): a hash build that takes collected membership keys
  (`MembershipGroup`) is the root of a merge scope, which runs single-parallel, so it is never
  duplicated; the operator duplication does not copy the group.
- 2026-12-10 (#34106): the exact integer set is the paged bitmap of `20261210-paged-bitmap.md`
  (8192-key pages, thresholds set at create, never turned into key vectors, sorted once in the
  merge); the hash build no longer copies it into CRoaring or sorted64.
- 2026-12-10 (#34106): a join that builds a membership is never shuffled. IVF-Flat builds its
  PRE shape before join ordering, and from about 2M build rows a hash shuffle split the build:
  the default mode failed to compile and `pre` failed its runtime-filter topology check.
- 2026-12-11: a vector search asks for `LIMIT` candidates in every mode (`pre`, `iterative`,
  `post`, `auto` and its one-search fallbacks), plus 2 when its membership is a bloom filter,
  for the bloom filter's false positives; the post-filter over-fetch is removed for vector
  indexes and fulltext2 (classic fulltext keeps it). The hnsw `iterative` first round is the candidate budget, not
  `k · N / |S| × 2`. The over-fetch sized an in-search filter as if it ran after the search:
  on 10M wiki rows hnsw `iterative` took 17 s at 1% selectivity (2,000 members requested)
  against `pre`'s 89 ms, at recall 1.0 against 0.995. `post` returns a short page whenever the
  nearest candidates fail its filter; rows deleted since the last sync of an asynchronous index
  can shorten the page of a search with no filter.
- 2026-12-11 (accepted, eventual consistency): a search whose candidates the join drops after
  it returns a short page and does not widen. That is `post`, `auto`'s one-search fallbacks (a
  query vector per row, a filter the PRE scans cannot both evaluate, a cagra or ivfpq PRE shape
  that cannot be built) and a search with no filter on an index that has not synced deletes.
  The search cannot see what the join drops, so `iterative` does not widen there. A per-row
  query vector getting the membership inside each search is #34376.
- 2026-12-16 (#34376): cagra and ivfpq search per provider row too, as hnsw and ivfflat do: the
  rewrite takes the provider's vector column as the query vector and puts the search under
  `CROSS APPLY`; the plugins already read the query vector and the membership from each row's
  request.
- 2026-12-16 (#34376): a query vector from a provider row builds the PRE shape on hnsw and
  ivfflat, and every row's search in the APPLY applies the membership, so it is no longer one
  of `auto`'s one-search fallbacks. A provider of several rows keeps the exact sort (#29702). The membership is required for an integer key, as for a
  literal query vector. The APPLY receives it on the CN that builds it; a query with such an
  APPLY runs on one CN.
- 2026-12-12 (#34195 review): a bloom membership is sized for the rows it is tested against,
  so that their false positives are at most 0.1% of its keys. A fixed 0.1% rate let a few keys
  among many rows pass more false positives than members: with 11 members over 1M varchar-key
  rows, ivfflat `pre` read every list, kept 12 false positives as its candidates and returned
  an empty page where `force` returned 10 rows. The rate is at most 0.1% and the hash count at
  most 4, so a large key set keeps its size and speed (750K keys over 1M rows: 7.5e-4). Each
  probe position is `fmix64(low + i·high)`: plain double hashing of a small filter shared
  positions across keys whatever the rate. The same sizing holds whether the bloom filter
  replaces the join's key check or the join keeps it (INCLUDE filters checked by the index, a
  filter applied only by the membership's scan, or a membership join of the query copied into
  the producer).
- 2026-12-12 (#34195 review): a bloom filter replaces the join's key check only when the row
  fetch re-checks everything the producer applies. A membership join of the query (`IN`/`EXISTS`
  subquery, SEMI join) copied into the producer is not re-checked by the row fetch, so the join
  keeps its key check: otherwise a false positive is returned as a row that fails that join.
- 2026-12-12 (#34195 review): the sizing bounds, and does not remove, the short page of the
  2026-12-09 decision (no exact non-integer key set). A search with a bloom membership asks for
  2 + ⌈`LIMIT`/250⌉ candidates beyond its limit, so a page is short only when the matches reach
  the limit and more false positives than that rank above one of them. With the matches spread
  over the distances, about 0.1% of `LIMIT` false positives rank above the page: a short page
  occurs in about 4e-10 of the queries at `LIMIT` 10, 4e-6 at 100 and 8e-5 at 1000. A fixed 2
  left 8% of `LIMIT` 1000 pages short. Slack for the worst case (every match farther than every
  false positive, 0.1% of the keys) is rejected: at 1M keys a `LIMIT` 10 search would read back
  about 1,200 candidates. The public AUTO contract (`docs/cn/vector_search.md`) promises
  `min(LIMIT, m)` rows for an integer primary key only; for any other key it states this
  bounded short page.
- 2026-12-12 (#34195 review): an ivfflat search whose planned membership was not published
  (memory admission refused the bloom filter, or its build failed) fails the statement, as a
  required integer set does. Searching without it fills the candidates with rows that pass the
  index's INCLUDE filters but not the others, and the join returns a short or empty page.
- 2026-12-12 (#34195 review): memory admission covers the structures that grow with the data
  (memberships, filter masks, the delete-bitmap copy). A search's own buffers, sized by its
  limit or by the vector dimension, are ordinary allocations: the hnsw result keys and
  distances (`LIMIT` entries) and the exact search's one stored-vector buffer (at most
  dimension × 8 bytes, freed when the search returns).
- 2026-12-13 (#34195 review): the GPU IVF cap counts empty lists in its sum. cuVS selects lists
  by centroid distance whatever their size and assigns the rows to the trained centers in a
  separate step (`kmeans::predict`, not balanced), so a list is empty when its center coincides
  with another, as with duplicate rows, and may be probed; leaving it out of the sum let the
  cap exceed the rows probed. With `n_probes` or more empty lists that sum is 0, which returned
  no row at all, so a sum of 0 becomes the smallest non-empty list: a search whose probes hold
  a non-empty list gets at most the rows it probes, and a search whose probes are all empty
  lists returns no row (ivf_flat; ivf_pq broke such ties toward the non-empty list in every
  probe run). The cap works around a cuVS bug: cuVS documents that a k above the rows its
  probed lists hold fills the rest with `kOutOfBoundsRecord` (`ivf_common.cuh`), which MO maps
  to no row, but ivf_flat enqueues the slots past a list's end with an index inside the next
  probed list, so they come back as a repeated real id with an infinite distance, and ivf_pq
  returns real ids with wrong distances, or none, depending on the searches before. The cap is
  kept until cuVS returns `kOutOfBoundsRecord` for those slots. The GPU IVF search is
  designed and measured against the wiki 1M baseline; empty lists come from toy indexes
  (duplicate rows, few rows per list), for which the floor only keeps a page from being empty
  and no per-query bound is computed. Acceptance on such an index is that a search neither
  crashes nor errors and returns no slot that is not a neighbor; a short page, or an empty one
  when every probed list is empty, is accepted.
- 2026-12-13: the row-fetch scan of a vector search takes a secondary index only as an
  index-only scan. A join through the index carried the index's runtime filter in place of the
  candidate keys, so the scan read every row the filter matched, with its vector: on wiki 1M,
  hnsw with a 2% `file_id` filter read 2.9 GiB per query (9.6 QPS at concurrency 8 in `pre`,
  67 after; 10 to 145 in `post`). hnsw, cagra and ivfpq always read the vector (their row fetch
  checks it is not NULL), so a non-covering index never helps them; ivfflat keeps an index that
  covers the query.
- Accepted costs: members without an index entry (NULL vectors, rows not yet indexed) make an
  hnsw, cagra or ivfpq `iterative` search widen to its cap; a cagra or ivfpq `iterative`
  search does not see a delete made between its rounds; the first ivfflat round is not capped
  at 4096 lists;
  session knobs are resolved per row in a correlated APPLY.
