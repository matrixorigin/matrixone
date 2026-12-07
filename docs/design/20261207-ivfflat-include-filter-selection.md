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

The entries table's current index version is scanned in parallel over blocks. The scan reads only
the INCLUDE and key columns, and evaluates the filter.

| Data | Output of stage 1 |
|---|---|
| Flushed block (committed object, or an object the transaction has already written to storage) | A bitmap of the passing rows, with the block's `BlockInfo`. A block with no passing row produces nothing. |
| Unflushed rows (in-memory TN rows, the transaction's own unwritten rows) | The passing rows' keys and vectors, kept directly. These rows are read in mixed batches with no `BlockInfo` and cannot be read again by position. |

The **exact count** is the number of set bits plus the unflushed passing rows.

### Decision

- A count of 0 returns no rows.
- A count of at most `vector_auto_exact_selectivity` × the table's rows takes the exact search.
- Otherwise the index search runs.

### Stage 2: consume the selection

- **Exact search:** one task per block that has set bits. The task reads that block's vector
  column for the set rows only, computes their distances and keeps a local top-k. The unflushed
  rows from stage 1 join that top-k, and the local top-ks are merged.
- **Index search:** the probed lists' blocks are read with the same bitmaps instead of the filter.
  The unflushed rows from stage 1 join the candidates.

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
- **Writes to the entries table:** a statement that writes the entries table it searches keeps the
  current path, because a selection taken in stage 1 would not see writes made between the
  stages.
- **Row positions:** they are valid only within the statement and the snapshot. They are never
  stored.

## What exists and what is missing

| Piece | State |
|---|---|
| A per-block read of selected rows, and top-N over them (`blockio.BlockDataReadInner` with `selectRows`; `HandleOrderByLimitOnIVFFlatIndex` / `objectio.TopNVector`) | exists, reachable only inside the block reader |
| A filter result as a bitmap (`engine.ReaderFilterResult.Mask`) | exists |
| An early-column filter read (`LateMaterializationReader.ReadWithFilter`) | exists |
| The current block's `BlockInfo` passed with each filter result | missing |
| A reader capability that reads the selected rows of given blocks over a given `RelData` | missing |
| The unflushed-row path that keeps passing rows' vectors in stage 1 | missing |
| The index search consuming per-block bitmaps instead of the filter | missing |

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
- A statement that writes the entries table keeps the current path.
