# IVF-Flat INCLUDE filters: one filter pass, per-block selection, exact selectivity

Owner issue: #34036. Builds on `20261012-filtered-vector-search.md` (modes, `auto`, the
short-page matrix).

Status: proposed.

## Problem

A filtered top-k on an IVF-Flat index has to choose between two searches before it runs:

- the **exact search**, over every entry that passes the filter;
- the **index search**, over the probed lists, with the filter applied inside the search.

The right choice depends on how many rows pass. The planner's estimate is accurate for
primary-key ranges, but not for an equality on a skewed column (1/NDV) or for `<>` (a fixed 0.9).

The current implementation (#34041) counts the passing entries in a separate scan, then runs the
chosen search, which evaluates the filter again. **The filter is evaluated twice.**

## Scope

- IVF-Flat `auto` and the default (no `BY RANK` option).
- Filters that read only INCLUDE columns and the primary key.
- Other filters keep the plan-time path of `20261012-filtered-vector-search.md`.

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

## Design

### Stage 1: the selection (complete, with a barrier)

The entries table's current index version is scanned in parallel over blocks, and the filter is
evaluated. The scan reads the INCLUDE, key and centroid-id columns. It also requests the vector column, marked
unused, so that:
- **flushed blocks** do not load the vector column;
- **in-memory batches**, which are read with every requested column before the filter runs,
  already carry the vectors.

```go
// SelectionResult is a filter's complete result over the entries table.
type SelectionResult struct {
	Blocks   []BlockSelection // flushed blocks with at least one passing row
	InMemory *batch.Batch     // passing unflushed rows: key, centroid id, vector
	Count    uint64           // set bits across Blocks + rows of InMemory
}

// BlockSelection is the passing rows of one flushed block.
type BlockSelection struct {
	Block objectio.BlockInfo // the block id and its location
	Rows  *bitmap.Bitmap     // passing rows, by offset (1 bit per row)
	Lists []ListRange        // the block's rows per centroid, in offset order
}

// ListRange is the rows of one centroid in a block: offsets [Start, End).
type ListRange struct {
	CentroidID int64
	Start, End uint32
}
```

| Data | Output of stage 1 |
|---|---|
| Flushed block (committed object, or an object the transaction has already written to storage) | A `BlockSelection`. In a sorted block the rows of one centroid are contiguous, and `Lists` records their offset ranges. An appendable (unsorted) block keeps one bitmap per centroid instead. A block with no passing row produces nothing. |
| Unflushed rows (in-memory TN rows, the transaction's own unwritten rows) | The passing rows' keys, centroid ids and vectors, kept in `InMemory`. These rows arrive in mixed batches with no `BlockInfo` and cannot be read again by position. |

The **exact count** is the number of set bits plus the unflushed passing rows. The count of one
list is the set bits within its ranges.

### Decision

- A count of 0 returns no rows.
- A count of at most `vector_auto_exact_selectivity` × the table's rows takes the exact search.
- Otherwise the index search runs.

### Stage 2: consume the selection (block reads, not SQL)

```go
// SearchSelection reads the vectors of the selected rows and returns the k nearest.
// centroidIDs restricts the search to those lists; nil searches every list (exact).
func SearchSelection(ctx, sel *SelectionResult, centroidIDs []int64, query, metric, k, …) (keys, distances)
```

- For each `BlockSelection`, the rows to read are a bitmap operation over at most 8192 bits:
  - **exact:** `selected = Rows`;
  - **index:** `selected = Rows AND (OR of the [Start, End) ranges of the probed centroids)`.
- A block whose `selected` is empty is skipped unread.
- Otherwise one task per block reads that block's vector column for `selected` and keeps a local
  top-k (`blockio.BlockDataReadInner` with `selectRows`, then `objectio.TopNVector`). Tasks run in
  parallel.
- `InMemory` is filtered by centroid id the same way, and its rows join the candidates.
- The local top-ks are merged.

The filter is not evaluated again, the centroid column is not read again, and no SQL or relation
scan runs.

## Resolved points

- **Where list rows are contiguous.** A block is sorted by `__mo_cpkey_col` when its object's
  sorted flag is set (`BlockInfo.IsSorted()`). The flag is set on TN-merged objects, on
  non-appendable objects from TN flushes, and on CN-written objects of a table with a sort key.
  In a sorted block the rows of one (version, centroid) share a key prefix, so they are
  contiguous and `ListRange` applies. Appendable blocks are in append order, so their
  `BlockSelection` keeps one bitmap per centroid instead of ranges. Stage 2's
  `Rows AND (OR of the probed centroids)` works on either form.
- **Scan ownership.** Today the IVF-Flat relation scanner computes its ranges, holds the entries
  objects and builds one reader within a single call. Stage 1 gets its own entry point that keeps
  the `RelData` and the object holds until stage 2 ends, and builds several readers over the
  same `RelData`. Their blocks are disjoint, so their results are concatenated. Only one reader
  owns the in-memory part.
- **Top-N.** `objectio.TopNVector` supports float32, float64, bf16, f16, int8 and uint8 entries,
  and the L2 (ranked by its square), L2-squared, inner-product (negative), cosine and L1 metrics.
  It is ascending only, and it applies the distance range before the heap. Each stage 2 task uses
  its own top-N operator, and the tasks' results are merged. A descending order, or a distance
  range that `storageDistanceRange` does not support (a lower bound, or an upper bound under
  affine quantization), keeps the current path.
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

- The filter is evaluated once per statement.
- The count is exact at the query's snapshot, including the transaction's own writes up to the
  statement.
- The exact search returns the same rows as `mode=force` over the index's data. With
  `QUANTIZATION`, it ranks by the entries' quantized vectors.
- Stage 1 memory is at most one bit per flushed entries row, plus the unflushed passing rows, and
  is reserved through CN memory admission.

## Constraints

- **Same layout:** stage 2 reads over stage 1's `RelData` and its captured partition state. A
  fresh read of the ranges can show a different physical layout for the same snapshot, for
  example rows flushed in between.
- **Same CN:** stage 2 runs on the CN that ran stage 1. Unflushed data stays on the local CN.
- **Statement length:** stage 2 relies on stage 1's objects not being deleted. A retired object's
  file is deleted only after a later checkpoint plus the GC TTL, so a statement must finish within
  the GC TTL, which is already required of any long scan.
- **Row positions:** they are valid only within the statement and the snapshot. They are never
  stored.

## What exists and what is missing

| Piece | State |
|---|---|
| A per-block read of selected rows, and top-N over them (`blockio.BlockDataReadInner` with `selectRows`; `HandleOrderByLimitOnIVFFlatIndex` / `objectio.TopNVector`) | exists, reachable only inside the block reader |
| A filter result as a bitmap (`engine.ReaderFilterResult.Mask`) | exists |
| An early-column filter read (`LateMaterializationReader.ReadWithFilter`) | exists |
| The current block's `BlockInfo` passed with each filter result | missing |
| A late column marked `ReaderColumnUnused` left unloaded for flushed blocks (today `ColumnUses` applies only to early columns) | missing |
| A stage 1 scan entry point that keeps the `RelData` and object holds, with several readers | missing |
| `SearchSelection`: block reads of selected rows with top-N, over stage 1's `RelData` | missing |
| The index search consuming the selection instead of the filter | missing |

## Alternatives rejected

- **The planner's estimate as the decision:** wrong for skewed equality and `<>`.
- **A count scan followed by a filtered search:** evaluates the filter twice. This is the current
  #34041 implementation, which this design replaces.
- **A scan that stops when a budget is exceeded:** leaves the result incomplete and wastes the
  partial work.
- **A key set from the base table (hash build) for the exact search:** the entries table cannot be
  sought by key, and the build deduplicates keys a single scan never repeats. It remains the path
  for filters on non-INCLUDE columns.
- **Row ids from the base table:** they do not address entries rows.

## Validation

- Each search, for a selective INCLUDE filter, returns the same rows as `mode=force`.
- A filter's evaluation counter proves it runs once per statement.
- Memory stays at one bit per flushed row across selectivities from 0.1% to 100%.
- Unflushed rows (an uncommitted insert, a recent TN append) are counted and returned.
- Rows written earlier in the same transaction are counted and returned; rows written by the
  statement itself are not seen by either stage.
