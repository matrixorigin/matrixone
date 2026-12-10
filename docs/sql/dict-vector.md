# DICT vector class

A DICT vector stores a low-cardinality column as 1-byte codes plus a small
dictionary. It is a new vector class, built and understood inside
`pkg/container/vector`, with no change to the `Vector` struct. The first user
is the memory cache of column data, which this design targets for TPC-H Q19.

## Problem and goals

TPC-H SF100 Q19 takes 415 ms alone with everything cached, but 1,110-1,270 ms
in the warm turns of the full 22-query suite (DuckDB: 337 ms). The gap is one
column: `l_shipinstruct` (CHAR(25)) misses the memory cache on 73,456 of 73,844
lineitem blocks, so each run decodes 14.3 GB. No other TPC-H query reads it, so
frequency-based admission never keeps it.

The cause is the cached form, not the data. Strings are cached as 24-byte
varlenas per row, so `l_shipinstruct` takes 13,737 MiB in memory for 4 distinct
values. On disk it is 1,724 MiB lz4 (3.01 B/row); a 1-byte code is 1 B/row.

| Column | Rows | Distinct | Disk, lz4 | Cached today | Cached as DICT |
| --- | --- | --- | --- | --- | --- |
| l_shipinstruct CHAR(25) | 600,037,902 | 4 | 1,724 MiB | 13,737 MiB | ~573 MiB |
| l_shipmode CHAR(10) | 600,037,902 | 7 | 1,968 MiB | 13,737 MiB | ~573 MiB |

Goals:

- Cache low-cardinality columns as 1-byte codes plus a small dictionary.
  Across the eight low-NDV lineitem columns this saves about 50 GB and brings
  the suite's working set to about 55 GiB, under a 64 GB cache.
- Keep the cached form zero-copy: a scan borrows it as a read-only vector, as
  today.
- Run predicates such as `l_shipinstruct = 'DELIVER IN PERSON'` once per
  dictionary entry instead of once per row.
- Target: in-suite Q19 near its cached 415 ms, and about 2 s less per warm
  suite turn.

## Requirements

1. No nested vector, and no field added to or changed in `Vector`. A new class
   value, DICT, is the only flag.
2. `data` holds only 1-byte codes, one per row. Code 0xFF means NULL. The
   dictionary lives in `area`.
3. The wire format is generic: the same bytes serve the memory cache, shuffle
   and spill. A cached column stays one contiguous allocation.
4. Encode only when the type is wider than 2 bytes, the dictionary has fewer
   than 255 entries, and it has fewer entries than 2% of the vector's rows.
5. All DICT handling lives in the vector package. Operators should not change.
6. Accessors that return a whole raw slice flatten the vector in place. Every
   flatten is charged to the statement's pool, and its memory is reused where
   possible.
7. Expression evaluation, comparisons above all, runs on the dictionary,
   without raw-slice access or flattening.
8. On a disk read, the object-level NDV decides whether to encode.
9. Reading non-dictionary vectors must not get slower.

## Format

A DICT vector is `class = DICT` (2), with 1-byte codes in `data` and the
dictionary in `area`. Every other field keeps its FLAT meaning.

```
data: [ n x uint8 code ]                 0xFF = NULL row; any other code < ndv
area: [ header, 8 B ][ ndv entries x typeSize ][ long-string bytes, varlen only ]
       ndv   u32       starts at offset 8, so
       flags u32       8-byte aligned
```

- **Codes.** `data` is exactly `length` bytes. A row is NULL if and only if its
  code is 0xFF. The null bitmap `nsp` is still kept and stays authoritative, so
  null checks work unchanged.
- **Entries.** Entries use the FLAT encoding of the type: `T` values for fixed
  types, 24-byte `Varlena`s for strings. A long string's offset is absolute
  within `area`. So a FLAT view of the dictionary is just
  `data = area[8 : 8+ndv*size]`, `area = area`, `length = ndv`, built without
  copying.
- **Header.** `ndv` is needed because for strings it cannot be derived from
  `len(area)`. `flags` bit 0 says the entries are sorted and distinct. The
  encoder always sets it; results built by other code may not. Two sorted,
  distinct dictionaries with equal bytes are the same dictionary, so appending
  one such DICT vector to another moves only codes.
- **Wire.** The framing does not change:
  `class | type | length | data | area | nulls | sorted`. A cached column is one
  contiguous entry: `[IOEntry header][frame][codes][area][nulls]`. A binary
  older than this change rejects class 2 with "invalid vector class" instead of
  misreading it.
- **In-memory class `dictRef`** (3). It is never written to the wire;
  MarshalBinary writes it as DICT. It marks a DICT vector whose `data` and
  `area` point into memory someone else owns (the cache), while `mp` names the
  statement pool a flatten is charged to. See "Charging the statement pool".

Example: one 8,192-row block of `l_shipinstruct` is 8,192 B of codes plus
8 + 4 x 24 = 104 B of area. FLAT, it is 196,608 B.

## Eligibility and the NDV check

`vector.EncodeDict` encodes a vector only when all three hold: the type is at
least 4 bytes wide, the vector has at most 254 distinct values, and it has
fewer distinct values than 2% of its rows. It stops as soon as it has seen more
than `min(254, floor(2% x n))` distinct values, so a failed attempt costs a few
hundred hash lookups, not a full pass.

For an 8,192-row block, 2% allows at most 163 entries. Short blocks allow
fewer: the last block of an object (for example 2,405 rows, at most 48) may stay
FLAT. Batches under 50 rows never qualify.

**Disk reads use the object NDV.** The block reader (`readOneBlockWithMeta`)
already holds the object's metadata. For each user column it reads the
object-level `ColumnMeta.Ndv()` and decides before looking at the data
(`dictColumnCandidate`):

| Object NDV | Action on each block |
| --- | --- |
| Type is 1 or 2 bytes, an array, JSON, TS, Rowid or Blockid | Never try. |
| 0 (objects written without NDV) | Never try. |
| 0 < NDV <= `min(254, 2%)` of the block's rows | Try. The HLL estimate is exact at these sizes; the encoder still checks the block. |
| Larger | Never try. FLAT columns pay nothing. |

Block-level `ColumnMeta` NDV is always 0, so the object's is the only estimate.

TPC-H lineitem, measured on the SF100 data: `l_shipinstruct` (4), `l_shipmode`
(7), `l_quantity` (50), `l_discount` (11), `l_tax` (9), `l_linenumber` (7),
`l_returnflag` (3) and `l_linestatus` (2) qualify. Keys, prices, dates and
comments never attempt.

## Vector package behavior

Every vector API either handles DICT directly or flattens the vector in place.
Only whole-slice accessors flatten.

| API family | DICT behavior | Copies data? |
| --- | --- | --- |
| `MarshalBinary*`, `UnmarshalBinary*`, validation | Native. Validation checks the header, that every code is < ndv or is 0xFF exactly on NULL rows, that flagged dictionaries are sorted and distinct, and that varlenas stay inside `area`. | No |
| `Window`, `CloneWindow`, `Dup` | Window: a DICT vector without a pool slices its codes and shares `area`; one with a pool is flattened first. `Dup` and `CloneWindow` return FLAT copies. | Codes only |
| `GetFixedAt*`, `GetBytesAt`, `GetStringAt`, `Foreach*` | `dict[codes[i]]` | No |
| Function wrappers (`GenerateFunction*Parameter`) | A DICT wrapper serves `GetValue` and `GetStrValue` through the dictionary. `UnSafeGetAllValue` (8 callers) flattens. | No |
| `Union*`, `UnionByMask`, `Gather`, `Shuffle`, `Shrink` | Rows are expanded into a FLAT destination; the source stays DICT. A DICT destination is flattened first. Appending only codes to a DICT destination with an equal dictionary is a later step. | Codes only |
| `Append*` onto DICT | The value is in the dictionary: append its code. Otherwise flatten, then append. | Usually no |
| Compare and sort helpers | Through the dictionary | No |
| `MustFixedCol*`, `MustVarlenaRawData`, `ToSlice*`, `UnsafeGetRawData` | Flatten in place, then return the slice | Yes |

### Flatten in place

Flattening allocates `n x typeSize` bytes, plus the long-string bytes for
strings, from `v.mp`. It expands the codes, sets `class = FLAT`, and frees the
codes and dictionary if the vector owned them. From then on the vector is an
ordinary owned FLAT vector. The `Must*` accessors panic on allocation failure
like any other pool OOM; the variants that return an error return it.

Flatten is a compatibility path, not part of the model: a DICT row is one
indirection, and the vector package and its callers should read through it.
Flatten exists so that existing code keeps working. When profiling shows a
flatten as a CPU or memory hotspot, that call site learns the dictionary and
the flatten goes away there; the flatten counters (`DictFlattenCounts`) point
at the candidates.

### Ownership

| Vector | Owner of codes and dictionary | Owner after a flatten |
| --- | --- | --- |
| Borrowed from the memory cache (`dictRef`) | The cache entry, pinned by the borrower until it reuses or drops the vector | The query: the pool it was borrowed with |
| Built for spill or shuffle | Its pool, like any vector | The same pool |
| No pool (a read-only view) | Someone else | Cannot flatten; `ChargeFlattenTo(mp)` makes it a borrowed vector first |

A flattened vector is always owned by a query's pool. A window of a DICT vector
with a pool flattens the source first, because a later flatten would free the
codes the window reads. objectio's scoped cache views (`CachedColumnScope`)
bind DICT entries with `ChargeFlattenTo` and free them with that pool.

### Charging the statement pool

Today a borrowed cache vector is read-only because `mp == nil`, so a flatten
would have no pool to charge. `TryBorrowCachedVector` already receives `dm`, the
statement's accounted pool for that destination. For a DICT cache entry it sets
`v.mp = dm` and `class = dictRef`.

- `IsReadOnly()` becomes `mp == nil || class == dictRef`. The direct
  `v.mp == nil` checks in the package call it instead.
- `Free` releases nothing for `dictRef`: the cache owns `data` and `area`. The
  cache pin is released by the lender, as today.
- After a flatten the vector is owned, so `Free` returns the buffer to the
  statement pool.

### Reusing the flatten buffer

The loader gives this for free. After a flatten, the vector owns a buffer. When
the reader resets it for the next block, it is no longer empty, so the borrow
is declined and the copy path (`CopyCachedVectorAll`) runs. The copy path
expands a DICT entry straight into the retained buffer when it is large enough
(about 5 us per 8,192 x 24 B block, today's copy cost), and otherwise copies
the entry as DICT.

Net effect: a column that some consumer reads as a raw slice stays FLAT in one
reused buffer for the rest of the scan. Columns nobody flattens stay zero-copy.

### Sharing

Flattening writes the vector header during a read. That is safe while a vector
belongs to one goroutine, which holds for scan output. Anything that shares a
vector read-only across goroutines must flatten first; phase 1 checks this with
`-race` on the TPC-H and BVT paths. A debug-build counter per call site records
where flattens happen.

## Expressions on the dictionary

What is built:

- **Function arguments.** `GenerateFunction*Parameter` and
  `ReuseFunction*Parameter` return a DICT wrapper for a DICT argument. Its
  `GetValue` and `GetStrValue` read through the dictionary, so every function
  runs on DICT input unchanged and without a flatten, except the 8 callers of
  `UnSafeGetAllValue`.
- **Scan filters.** objectio's `ExactScanFilter` reads raw slices of cached
  views, so on DICT it would flatten every block and make Q6 slower. It has its
  own DICT case: it evaluates the comparison over the dictionary once per block,
  then looks up each code. For Q19, `l_shipinstruct = 'DELIVER IN PERSON'`
  compares 4 strings per block instead of 8,192.

Not built yet: a hook in `FunctionExpressionExecutor.Eval`
(`pkg/sql/colexec/evalExpression.go`) that runs a function once per dictionary
entry when exactly one argument is DICT and the others are constant, then maps
the results back to rows by code (code 0xFF takes the function's result on a
constant NULL). It must skip functions that are not deterministic or depend on
row position, and fall back to the row path if the dictionary pass errors,
because an entry may occur only in rows a CASE excludes. Today such
expressions run row by row through the DICT wrapper.

## FLAT vectors stay as fast

On the FLAT path, every hot accessor runs the same instructions as today.

- **Accessors.** `GetFixedAt*`, `ToSlice*` and `MustFixedCol*` already branch on
  `class == CONSTANT`. That one test becomes `class != FLAT`, and both CONSTANT
  and DICT move to a slow path that is not inlined. Union, Gather, Window and
  Unmarshal get the same change to the class check they already make.
- **`MustFixedColAsSlice`** (3 callers, aggregation executors on their own
  result vectors) has no class check. Those vectors are never DICT, so it gets a
  debug-build assert and no new release-build branch.
- **Disk reads.** Columns that the NDV check rules out are never hashed.
- **Expressions.** One class check per argument per batch.

**Verification:**

- Microbenchmarks of the FLAT path, compared before and after with benchstat:
  GetFixedAt, ToSlice, MustFixedCol, GetBytesAt, Union, UnionByMask, Window,
  UnmarshalBinary.

  Measured 2026-12-08, one Cortex-X925 core, median of 10 interleaved runs per
  binary, 8,192 rows per vector:

  | Benchmark | Base | DICT branch | Change |
  | --- | --- | --- | --- |
  | GetFixedAt (int64, every row) | 17.27 us | 17.17 us | -0.6% |
  | MustFixedCol | 202.6 ns | 202.6 ns | 0 |
  | GetBytesAt (varchar, every row) | 30.23 us | 27.90 us | -7.7% |
  | String function parameter, every row | 14.13 us | 14.13 us | 0 |
  | UnionByMask int64 / varchar | 804 / 1,143 ns | 805 / 1,151 ns | +0.1% / +0.7% |
  | Union by sels | 546 ns | 538 ns | -1.5% |
  | UnionBatch | 6.02 us | 6.01 us | 0 |
  | WindowInto (64 windows) | 731 ns | 688 ns | -5.9% |
  | UnmarshalBinaryTrusted (one vector) | 69.6 ns | 70.5 ns | +1.3% |
  | AppendFixed (every row) | 56.1 us | 54.4 us | -3.1% |

  Two changes were needed to get there. `checkMP`, called on every appended
  row, has an inlined fast path for an owned FLAT or CONSTANT vector; without
  it, AppendFixed was 5.5% slower. Window tests the class once for both the
  flatten and the CONSTANT case. The UnmarshalBinary cost is the DICT dispatch,
  one branch per vector decoded (not per row); about 0.4 ns of it is code
  layout, since the build without the dispatch is still 0.5% over base.
- The TPC-H SF100 suite with encoding turned off, against the current branch.
- Both must stay within noise before any DICT code is enabled.

## Changes outside the vector package

None of these are operators.

| Where | Change |
| --- | --- |
| objectio column cache constructor (`dictColumnConstructor`) | For a column that passes the NDV check, on a miss: decompress to scratch, validate, `EncodeDict`, and marshal into an exact-size cache allocation. If the block does not qualify, the ordinary constructor runs. The DICT entry is marked validated whatever its type. |
| `objectio.TryBorrowCachedVector` | Borrow a DICT entry as `dictRef` charged to the borrower's pool. |
| objectio copy path (`CopyCachedVector*`, `MaterializeCachedVectorWindow`) | The Union paths expand a DICT entry into the destination, which may be the retained buffer. |
| objectio `ExactScanFilter` | A DICT case: compare once per dictionary entry, then look each row's code up. No flatten. |
| Cache binders without a pool: `DecodeCached`, `MustVectorToCached`, `CachedColumnScope.With`, `SearchCachedVector`, block top-n | They take the caller's pool. A DICT entry is bound as `dictRef` charged to it, and the caller frees what it bound with that pool. The `BlockReader.Load*` and `LoadColumns2` loaders do this in the `release` they already return, so their callers do not change. Without a pool, binding a DICT entry is an error. |
| Function parameter wrappers (`vector`) | Read a DICT argument through the dictionary. |
| Remote cache, shuffle to other CNs | No gate: upgrades are shutdown-only, so every peer in a cluster runs the same binary and reads DICT. |

The memory cache key is path, offset and size, and it says nothing about the
form of the entry, so once one reader caches a block DICT, every reader of
that extent (merge, checkpoint, top-n, CDC) gets DICT. That is why every cache
binder takes a pool. Readers with the `SkipAllCache` policy never see cache
entries. A remote-cache peer's DICT entry does not match the expected decoded
size, so it is skipped and read again.

The cache charges an entry at its backing allocation, and a DICT entry is
allocated at exactly its size, so a resident DICT block costs its real size.
`CachedDataSize`, the size admission and the shared-decode fill predict before
the entry exists, is the DICT size too: the written size for a column stored
DICT, otherwise an estimate from the block's rows and the object's NDV
(`vector.DictMarshalSizeEstimate`), short only by long-string bytes. The
admission policy is unchanged.

### Stored on disk

Table data is written DICT where a block's values allow it, with the same rule
as above (DICT strictly smaller than any plain encoding of the block's rows is
also required, so long strings can keep a column plain). No configuration: it is
on for all new table data, and old objects are read as before, so there is no
upgrade step. A binary without DICT cannot read the new objects (shutdown
upgrade only, no downgrade).

| Where | Change |
| --- | --- |
| Object writer (`SetDictColumns`) | Encodes each eligible column of a data block and writes it instead of the plain one. The original sizes in the object's summary, of the whole object and of each column, stay the plain sizes, because merge, `metadata_scan` and the planner's column sizes (`disttae/stats.go`) read them as decoded sizes. Only the block's column extents record the size actually written. A DICT column never takes the chunked form. |
| Writers that opt in | CN `CNS3Writer` data sinker (insert, `LOAD DATA`), TN flush and flush-tail, TN merge. Tombstones, checkpoint, GC, ETL and query-result files stay plain: several of their readers take raw slices without a pool. |
| Readers | A column stored DICT goes into the cache as it is, with no encoding. `objectio.Decode`, the pool-less decoder (`LoadOneBlock`, publication, the object tool), expands it to plain form. `LoadColumns2` without a vector pool charges flattens to `objectio.DictPool()`. The windowed reader does not stream a DICT column. |
| Telling the forms apart | A column is DICT exactly when its written size is below rows × type size (`writtenAsDict`); the writer guarantees it. |

Plans therefore do not depend on the storage form. (A first version let the
object's column summary carry the DICT size, and 7 of the 22 TPC-H plans
changed with it.)

Spill is local to one process and needs no gate. `MarshalBinary` writes a DICT vector as
DICT; it does not encode FLAT vectors for shuffle or spill.

## Measured on TPC-H SF100

2026-12-08, Cortex-X925 cores 5-9 and 15-19, 64 GB memory cache, OS page cache
of the data dropped before each run, two turns of Q1-Q22:

| | Base | DICT |
| --- | --- | --- |
| Warm turn total | 23.83 s | 21.95 s |
| Warm Q19 | 1,177 ms | 443 ms |
| Cold turn total | 36.7 s | 37.7 s |

The cold turn pays for encoding once per cached block. Only Q16 flattens
(2,454 borrowed vectors per turn). Profiling found two hotspots, both fixed:

- Copying selected DICT rows out row by row through a closure took half of
  Q1's CPU. Unions and gathers now use typed table kernels (`dictGather`) for
  fixed values of 4, 8 or 16 bytes and for strings whose dictionary entries
  are all inline: a 256-entry table maps every code, NULL to zero, so the loop
  is one load per row with no branch.
- The encoder compared each row with `bytes.Equal`. Values of 4 and 8 bytes
  are now compared as integers (`dictScanInt`).

With columns stored DICT (2026-12-08, `tpch_100g` reloaded by each binary the
same way, one run each). Of lineitem, 8 columns are stored DICT:
`l_linenumber`, `l_quantity`, `l_discount`, `l_tax`, `l_returnflag`,
`l_linestatus`, `l_shipinstruct`, `l_shipmode`. Their compressed size on disk
went from 10.3 GB to 3.5 GB and their decoded size from 50.4 GB to 4.9 GB.
Loading lineitem took 141 s against 150 s.

Seven queries (Q2, Q5, Q7, Q8, Q10, Q15, Q20) got different plans on the two
loads. Storage form is not the cause: two DICT loads, one whose column
summaries carried DICT sizes and one with plain sizes, give the same 22 plans.
The plain load's plans are the outliers (Q10, for one, loses the shuffle REUSE
of its GROUP BY, the symptom of stale statistics on the small tables after a
load). The totals below are over the other 15, whose plans are identical:

| 15 queries | Base | DICT in cache only | DICT on disk |
| --- | --- | --- | --- |
| Cold turn | 28.13 s | 29.55 s | 23.66 s |
| Warm turn | 17.76 s | 15.96 s | 15.62 s |

With plain sizes in the column summaries (lineitem reloaded in 131 s), two runs
gave 24.61 s and 23.11 s cold, and 16.12 s and 15.66 s warm, on the same 15.

Cold Q1 went from 6.2 s to 4.4 s, Q12 from 2.2 s to 1.2 s, Q19 from 1.7 s to
0.9 s.

Warm Q17 is about 130 ms slower in every DICT run; the DICT gather is 3% of
its CPU and it flattens nothing, so the cause is still open.

## Phases and tests

Phase 1 is built in this order. Steps 1 to 4 are code and unit tests;
performance runs start at step 5.

1. **Vector package.** The DICT and `dictRef` classes, `EncodeDict`, flatten in
   place, the accessors, wire format, union and window. Tests: randomized round
   trips (encode, marshal, unmarshal, flatten), every accessor checked for equal
   results on FLAT and DICT input, NULLs, short blocks, and validation that
   rejects corrupt codes, headers and offsets.
2. **FLAT benchmark check.** The microbenchmarks above, before anything
   produces DICT.
3. **objectio.** The constructor with the NDV check, borrowing as `dictRef`,
   buffer reuse on the copy path, and the `ExactScanFilter` DICT case.
4. **Expression hook** (not built yet), with tests for strict and non-strict functions on NULL,
   and for the error fallback.
5. **Measurements:** cached bytes per lineitem column; Q19, Q12, Q6 and Q1; the
   full suite at 16 and 64 GB; the flatten counters; `-race` on the TPC-H and
   BVT paths.

Phase 2 adds encoding in `MarshalBinary` for shuffle and spill, behind the
version gate. Phase 3 adds DICT fast paths where the flatten counters point,
such as hash aggregation keys, and DICT results from functions.

**Open risks:**

- A vector shared across goroutines and flattened by one of them is a data
  race. The `-race` sweep must cover broadcast dispatch, spool and shared
  hash-build batches.
- Hash aggregation on a DICT key (Q1's `l_returnflag`, `l_linestatus`) flattens
  every block until phase 3. That adds about 2-5 us per block over today's
  zero-copy borrow, against fewer cache misses; it must be measured.
- Whether the reader's reset between blocks keeps the flattened buffer (needed
  for reuse) is not yet verified.
