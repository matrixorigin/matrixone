# IVF-Flat INCLUDE filters: one filter pass, per-block selection, exact selectivity

Owner issue: #34036. Builds on `20261012-filtered-vector-search.md` (modes, `auto`, the
short-page matrix).

Status: implemented in #34041.

## Problem

A filtered top-k on an IVF-Flat index has to choose between two searches before it runs:

- the **exact search**, over every entry that passes the filter;
- the **index search**, over the probed lists, with the filter applied inside the search.

The right choice depends on how many rows pass. The planner's estimate is accurate for
primary-key ranges, but not for an equality on a skewed column (1/NDV) or for `<>` (a fixed 0.9).

The first version of #34041 counted the passing entries in a separate scan, then ran the chosen
search, which evaluated the filter again: **the filter was evaluated twice.**

## Scope

- IVF-Flat searches with a filter: `auto`, the default (no `BY RANK` option), `pre` and
  `iterative`. Only `auto` and the default choose between the exact and the index search.
- Filters on INCLUDE columns and the primary key are evaluated on the entries table. Other
  filters (and joins or subqueries that restrict the rows) reach step 1 as the membership set
  of the PRE plan (`20261012-filtered-vector-search.md`): the keys of the base-table rows that
  pass them.
- `pre` with no filter on INCLUDE columns or the primary key applies its membership while its
  probed lists are scanned, as in `20261012-filtered-vector-search.md`: it neither counts nor
  extends, so a pass over every entry would only add cost.
- Only an exact membership reaches step 1. A bloom membership (a non-integer primary key) keeps the path of
  `20261012-filtered-vector-search.md`: it is applied while the probed lists are scanned, and
  no selection, count or exact decision is made.
- The planner's `auto` choice for other filters is unchanged (`force` on a small estimate,
  otherwise `iterative`); the `iterative` search it chooses now counts at run time and
  decides as below.

## Decisions

- 2026-12-07: the filter is evaluated on the IVF-Flat entries table, not the base table.
  - Each entries row holds the list id, the primary key, the vector and every
    `__mo_index_include_<col>` value, so the filter and the vectors share row positions.
  - The entries table's objects are held in the index-file cache, and DML, the change log and
    ALTER TABLE maintain its INCLUDE columns.
- 2026-12-07: **the filter is evaluated once**. The selectivity comes from its complete result,
  and both searches consume that result rather than re-evaluating the filter.
- 2026-12-07: **the filter result is complete**. Like a hash build, it runs to the end before the
  decision. A scan that stops when a budget is exceeded is rejected.
- 2026-12-07: **the result of a flushed block is a bitmap of its passing rows**, keyed by the
  block. The memory is bounded whatever the selectivity, and parallel parts merge by union with
  nothing to deduplicate.
- 2026-12-07: `post` and `pre` keep their exact meaning. Only `auto` and the default decide from
  the selectivity.
- 2026-12-08: the exact search runs when it reads no more blocks than the lists the first round
  chose, or than `vector_auto_exact_blocks` (default 0), replacing
  `vector_auto_exact_selectivity` (a share of the table's rows). The exact
  search's cost follows the blocks that hold a passing row, not the rows. The planner's
  estimate is not used.
- 2026-12-08: the exact search also runs when at most `vector_auto_exact_rows` (default 10,000)
  entries pass. With a cache that holds the vectors (4 GB on 1M × 768-D), exact over 10,000
  entries costs about 2 ms more than the index search and returns every nearest row.
- 2026-12-08: step 2 extends a round's lists until they hold `ivf_candidate_factor` (default 4) ×
  the round's row limit of passing rows, so the round scores more candidates than it returns.
- 2026-12-08: step 1 also applies an exact membership set: an entry is selected when it passes
  the filters on INCLUDE columns and the primary key and its key is in the set. The count, the
  exact decision and the list extension use that combined result. A bloom membership is not
  selected: its false positives would inflate the count and fill the exact search's top-k with
  rows the PRE join removes.
- 2026-12-08: `pre` with only a membership keeps applying it while scanning its probed lists. At
  1M entries step 1 added 1.2–2.6 ms to it and returned the same rows.
- 2026-12-09: a non-integer primary key gets a bloom membership, never an exact key set. Its
  filters on other columns are applied while scanning, with no count or exact decision, and a
  page can be short.
- 2026-12-08: `pre` and `iterative` search the selection too, keeping their meaning: `pre` searches
  its `probe` lists once, without extending them; `iterative` extends each round's lists. With a
  filter, `auto` runs the index search over the selection or the exact search, never `post`.
- 2026-12-11: the exact search no longer runs from a row count; `vector_auto_exact_rows` is
  removed and only the block rule decides. On 10M wiki rows (bf16, a 12 GB cache that does not
  hold the vectors), 1,000 entries spread over the index passed: the count chose exact, which
  read every list (1,921 entry blocks, no cache hits) in 2.7 s, against about 0.2 s for the index
  search over 12,500 spread entries. Measured on 10M; 1M fits in the cache and hides the reads.
- 2026-12-11: an `iterative` or `auto` search whose only filter is the membership set selects
  only when the set holds at most `vector_membership_ratio` (default 0.01) of the table's
  rows (the plan's row count); a larger set is applied while scanning, with the
  membership rounds. On 10M rows with a filter on a non-INCLUDE column, `iterative` took
  12–14 ms without the selection at 1%–50% and 26–41 ms with it, at the same recall from 2% on;
  at 1% the selection raised recall from 0.505 to 0.54. `1` always selects, `0` never (the
  same variable sets hnsw's exact search). A search with
  filters on INCLUDE columns or the primary key always selects.
- 2026-12-08 (review): `pre` keeps the selection although it uses no count. On 1M entries with a
  filter on an INCLUDE column, `pre` took 3.3, 4.0 and 5.3 ms at 1%, 10% and 50% with the
  selection and 10.3, 10.8 and 11.4 ms reading its `nprobe` lists, decoding the same vector
  bytes. Step 1 reads every block of the index version, so its cost grows with the index, not
  with `nprobe`.
- 2026-12-08 (review): `auto` returns `min(LIMIT, max(m - OFFSET, 0))` rows unless an explicit
  `max_nprobe` below the number of lists (`nprobe = max_nprobe` included) is reached: that cap is
  a cost limit the user chose, and `auto` may return a short page at it, as `iterative` does.
  With `max_nprobe` unset the index search may extend over every list, so the page is full.

## Design

### Stage 1: the selection (complete, with a barrier)

The entries table's current index version is scanned in parallel over blocks, and the filter is
evaluated. With an exact membership set, the primary keys of the rows that pass the filter (every
row of the version when there is no other filter) are tested against it, and only the rows whose
key it holds pass. The scan splits its ranges into the in-memory part and the persisted blocks:
- **persisted blocks** are read by several readers, which read the filter's columns, then only
  the centroid id, and with a membership the primary key, of the passing rows. The block reader hands each block's passing rows to the
  selection as their offsets in the block (`ReaderFilterRequest.SelectedRows`) and builds no row
  id column; a reader that does not do so returns the row id, which gives the same block and
  offset. Neither the vector column nor the INCLUDE columns the filter does not read are read.
- **the in-memory part** is read by one reader, which also reads the vector column, since those
  rows cannot be read again by position.

The selection holds, for the statement:
- **per flushed block with at least one passing row:** its `BlockInfo`, a bitmap of its passing
  rows by offset (1 bit per row, 1 KB per block), and the runs of consecutive passing rows of one
  list, as offset ranges `[start, end)` in offset order;
- **the unflushed passing rows:** their scalar columns and vectors, copied;
- **the passing rows of each list**, flushed and unflushed, and their total.


| Data | Output of stage 1 |
|---|---|
| Flushed block (committed object, or an object the transaction has already written to storage) | A block selection: the bitmap and the runs. A run ends where the next passing row has another centroid. In a sorted block that is one run per centroid; an appendable (unsorted) block can have more. A block with no passing row produces nothing. |
| Unflushed rows (in-memory TN rows, the transaction's own unwritten rows) | The passing rows' scalar columns and vectors, copied. These rows arrive in mixed batches with no `BlockInfo` and cannot be read again by position. |

The **exact count** is the number of set bits plus the unflushed passing rows. Stage 1 also
counts the passing rows of each list, flushed and unflushed.

### Decision

- A count of 0 returns no rows.
- In the first round of `auto`, after step 2 chooses the round's lists, the exact search runs
  when the blocks that
  hold a passing row are no more than the blocks that hold a passing row of the chosen lists, or
  than `vector_auto_exact_blocks` (default 0). A block read decodes the block's whole vector
  column when it is not cached, so the exact search then costs no more reads, or the reads the
  session allows.
- Otherwise the index search runs.
- 2026-12-09 (review): `max_nprobe` caps the lists the index search extends to. The exact search
  is not a list search: it scores the passing entries in the blocks above, and runs with any
  `max_nprobe`.

### Rounds: steps 2 and 3

The search runs in rounds, as the iterative mode does. Each round runs step 2, then step 3. The
exact search is one round over every list.

**Step 2: choose the lists and the rows (no reads).**
- The round starts with its probed lists, the next ones in rank order (at least `probe` lists
  in the first round).
- `iterative` and `auto` add the following lists in rank order until the round's lists hold at
  least `ivf_candidate_factor` × the round's row limit of passing rows, from the per-list
  counts, or until the rounds' lists reach `max_nprobe`. A list with no passing row adds
  nothing. `pre` searches its `probe` lists once.
- When that takes every list, the round is the exact search.
- For each block that holds a run of a chosen list, the rows to read are a bitmap operation
  over at most 8192 bits:
  - **exact:** `selected = Rows`;
  - **index:** `selected = Rows AND (OR of the [Start, End) ranges of the chosen lists)`.

**Step 3: read and score.**
- A task reads each block's rows in `selected` (`blockio.BlockDataReadInner` with
  `selectRows`) and keeps a local top-k: through the storage vector Top-N, which reads only the
  selected rows' vectors and copies only the block's nearest rows, for an ascending order and a
  distance range it supports; otherwise by scoring the read rows. Tasks run in parallel, and the
  first error stops them.
- The unflushed rows of the chosen lists join the candidates.
- The local top-ks are merged.

Without a distance range, a round whose lists hold the row limit returns the row limit, so the
first round returns k rows whenever k rows pass. A distance range can drop chosen rows; a short
round is then followed by the next round, as in the iterative mode.

The filter is not evaluated again, the centroid column is not read again, and no SQL or relation
scan runs.

## Resolved points

- **Where list rows are contiguous.** A block is sorted by `__mo_cpkey_col` when its object's
  sorted flag is set (`BlockInfo.IsSorted()`). The flag is set on TN-merged objects, on
  non-appendable objects from TN flushes, and on CN-written objects of a table with a sort key.
  In a sorted block the rows of one (version, centroid) share a key prefix and form one run.
  Appendable blocks are in append order and can have several runs per centroid, at most one per
  passing row. A run contains no passing row of another centroid, so
  `Rows AND (OR of the probed centroids' runs)` is exact for either kind.
- **Scan ownership.** Stage 1 is a scanner entry point of its own. It holds the entries objects
  in the index-file cache until stage 2 ends, and builds several readers over the persisted
  blocks of one `RelData` and one over its in-memory part. Their rows are disjoint, so their
  results are concatenated. Stage 2 needs only the blocks' `BlockInfo`: flushed blocks are
  immutable, and the in-memory rows were copied in stage 1.
- **Top-N.** For an ascending order and a distance range the storage Top-N supports (no lower
  bound, and no upper bound under affine quantization), step 3 uses the storage vector Top-N, the
  operator the index scan uses, built by the same `objectio.NewVectorIndexTopOp`. Otherwise it
  scores the read rows with the index's distance function, applies any distance range and keeps
  the top-k in either order. The exact source-domain range filter runs after either. Each task
  keeps its own top-k, and the tasks' results are merged.
- **The statement's own writes.** Both stages use the scan's `TxnOffset`, the statement boundary.
  Writes made by the current statement are invisible to both stages, so no "written since
  stage 1" check is needed. In-memory and workspace rows are taken from stage 1 and are never
  read again.
- **Visibility between the stages.** The `RelData`'s partition state is copy-on-write, so the
  captured state does not change. Flushed blocks are immutable, and stage 2's selected-row read
  does not re-check visibility. Stage 1 already applied it.
- **Objects removed in between.** A merge or flush that retires an object does not delete its
  file until a later checkpoint plus the GC TTL (1 hour by default). A statement that runs shorter
  than that can always read stage 1's blocks in stage 2.

## Invariants

- The filter, and the membership test, are evaluated once per statement.
- The count is exact at the query's snapshot, including the transaction's own writes up to the
  statement.
- The exact search returns the same rows as `mode=force` over the index's data. With
  `QUANTIZATION`, it ranks by the entries' quantized vectors.
- Stage 1 memory is one bit per row of each flushed block with a passing row, plus its runs, the
  per-list counts and the unflushed passing rows, and is reserved through CN memory admission.

## Constraints

- **Same layout:** stage 2 reads over stage 1's `RelData` and its captured partition state. A
  fresh read of the ranges can show a different physical layout for the same snapshot, for
  example rows flushed in between.
- **Same CN:** stage 2 runs on the CN that ran stage 1. Unflushed data stays on the local CN.
- **Partitioned searches:** a search split across CNs builds one selection per CN, with the
  membership that CN receives, over the stored objects of that CN's partition and, on the CN that owns them, the unflushed rows. Each
  CN chooses its lists, decides exact or index, and runs its rounds from its own counts; the
  CNs' top-k are merged as for any partitioned search.
- **Statement length:** stage 2 relies on stage 1's objects not being deleted. A retired object's
  file is deleted only after a later checkpoint plus the GC TTL, so a statement must finish within
  the GC TTL, which is already required of any long scan.
- **Row positions:** they are valid only within the statement and the snapshot. They are never
  stored.

## Open: the exact search's block decoding

The exact search's cost follows the blocks that hold a passing row, not the rows: a block read
decodes the block's whole vector column, about 25 MB at 768 dimensions. On 1M rows, 100 passing
rows in 64 blocks decoded 1.59 GB for 300 KB of vectors (about 80 ms warm). The selected-row read
already uses the storage vector Top-N, which decodes only the chunks of selected rows when the
column is chunked; TN flush and merge do not write chunked columns, and vector columns barely
compress (0.98). The cost appears only when the vector columns are not cached: with a 4 GB
memory cache on the same 1M rows, the exact search over 100 to 10,000 entries takes 4–6 ms.
Chunked or uncompressed vector columns are a storage change, to investigate separately. Until
then the exact search runs only when it reads no more blocks than the index search.

## Memory admission

- Stage 1 reserves its memory through CN memory admission before it holds it: each flushed
  block's selection (its bitmap and runs), each batch of in-memory rows, and the per-list counts.
- Step 2 reserves each round's rows-to-read bitmaps (1 KB per block read) and releases them after
  step 3, keeping the reservation.
- It reserves in growing steps: at least 1 MiB, and at least what it already holds. A
  selection takes O(log n) reservations, and all are released when the statement's search
  ends.
- A refusal fails the statement, like every other admission refusal of a vector search.
  Falling back to another search under memory pressure is not attempted.
- Stage 2 holds one block's selected rows per task, as any scan reader does.

## Execution statistics

`EXPLAIN ANALYZE` counts the steps on the execution line, with the time and rows of each
(`selection_filter_time_ns`, `selection_rows`, `selection_list_time_ns`, `selection_list_rows`,
`selection_search_time_ns`), and in the entries counters:
- step 1: its readers, the blocks in its ranges, the blocks it reads, and the rows its filter
  reads and passes;
- steps 2 and 3, each round: the blocks it reads, the rows it scores, the rows it
  returns, and its time.

## Alternatives rejected

- **The planner's estimate as the decision:** wrong for skewed equality and `<>`.
- **A count scan followed by a filtered search:** evaluates the filter twice. This was the first
  version of #34041, which this design replaced.
- **A scan that stops when a budget is exceeded:** leaves the result incomplete and wastes the
  partial work.
- **A key set from the base table (hash build) for the exact search:** the entries table cannot be
  sought by key, and the build deduplicates keys a single scan never repeats. It remains the path
  for filters on non-INCLUDE columns.
- **Row ids from the base table:** they do not address entries rows.

## Validation

- Each exact search returns the same rows as `mode=force`; on wiki_all 1M, every filter of at
  most 10,000 rows returns recall 1.0 and no filter returns a short page.
- The filter runs once per statement: the unit tests' relation scanner fails any scan after the
  selection, and reads only passing rows.
- Selection memory is charged to admission and released; the unit tests' memory pools report no
  leak, and 960 queries on 1M rows leave goroutines, mpool and off-heap memory flat.
- The search splits across CNs (two CN processes on MinIO): each CN selects its own blocks, and
  the vector BVT passes.
- Unflushed rows (an uncommitted insert, a recent TN append) are counted and returned.
- Rows written earlier in the same transaction are counted and returned; rows written by the
  statement itself are not seen by either stage.
