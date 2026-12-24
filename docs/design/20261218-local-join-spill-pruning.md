# Pruning impossible matches during local join spill

Revision 1 · [#26768](https://github.com/matrixorigin/matrixone/issues/26768) ·
implementation: the local automatic spill series (`perf/auto-spill-local-parallel`).

A nonempty spill bucket proves very little: a few build keys can populate
every bucket while almost none of the probe rows match. Writing and reading
those rows costs I/O, memory and CPU. A larger cache cannot remove that work;
rescanning the build for an exact index adds a pass and unbounded key state.

## Decision

Use the hashes already computed on the first partitioning pass. Record two
bits per hash in a bounded bitmap, using bits independent of the bucket.
Absence rejects a row; presence **never** proves a match. All survivors go
through the unchanged exact join including its duplicate and NULL handling.

Only a single local shuffle consumer that discards unmatched probe rows can
use this: an inner or positive left semi join over matching physical integer
columns, without residual expressions or diagnostics. The compiler passes a
local hint; the reader checks eligibility again. No hint over the wire. Do
not change forced thresholds, file formats, repartitioning or recovery.

## Lifetime and limits

- Allocate only on automatic spill, **before** draining any retained batch.
  Record every retained and subsequent build key. Never start a partial
  filter or recreate one after discarding it.
- Charge the existing allocation account at most 1/16 of the triggering
  limit, capped at 2 MiB per lane (256 MiB for 128 lanes). Round down to a
  power of two; skip below 4 KiB or on failed admission. Never draw on
  recovery reservations. Work is linear in the input with no new waits.
- The build owns the summary until it moves with the files into the
  single-use payload. Failed publication, a rejected transfer, cancellation
  and an unclaimed message release it at the current owner. The consumer
  frees it on leaving the initial scatter, including errors.
- Release the summary on buffer pressure or an unproductive full probe
  batch. Resume normal partitioning without changing earlier decisions.
  Saturation or collisions can only add work. Disabling the hint restores
  the previous path; no migration or new session setting is required.

## Verification

Compare exact results and multiplicities with and without pruning, including
duplicates, empty intersections, NULLs, collisions and multiple batches.
Check account release on success, failure and abandonment. Check forced spill
and joins that must retain misses. Measure actual spill volume and time on
both selective and high-hit joins with the same hard budget. Inspect
`HashBuildSpillKeyFilters` and `JoinSpillProbeMissRows` separately from the
number of exact matches.
