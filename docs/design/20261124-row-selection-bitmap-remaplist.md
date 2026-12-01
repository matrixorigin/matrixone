# Row selection: bitmaps and RemapList

2026-11-24

Replace every row-selection index list with a bitmap, and move every reordering list (sort, gather, buckets) into one RemapList type, so each query allocates each structure once and never converts between them.

## Decisions

1. **A bitmap is the only representation of "which rows survive".** `[]int64` sels used as a filter, `[]uint8` flags in `UnionBatch`, and the `[]bool` select list in expression evaluation are all replaced by `bitmap.Bitmap`. `Shrink([]int64)` and the use of `Union(sels)` for filtering go away.
2. **Lists stay only where rows are reordered or repeated.** Sort and top permutations, join gathers, hash buckets and inverse (old→new) maps move into one `RemapList` type with one gather kernel. A bitmap cannot express these, and a list should not be used for anything else.
3. **A selection is owned or borrowed by its batch, like a vector.** A batch carries storage for its own selection. A producer, or a consumer that narrows a selection, fills its output batch's storage; a consumer that forwards a selection unchanged, and every view, borrows the input's bitmap read-only until the producer's next `Call`, exactly as batches already borrow vectors. Copy only to modify. `Clean` frees only the batch's own storage. A batch never pins anything: whoever lends memory to a batch keeps it alive (decision 4). Every other bitmap and every RemapList keeps one owner: the operator or reader that produces it allocates it once (sized for the largest batch), re-initializes it per batch without reallocating, and frees it in `Free`.
4. **The lender keeps borrowed memory alive; the batch holds no leases.** A borrowed (read-only) vector is valid until its producer's next `Call`. Memory the producer owns (the Arrow reader's record, a native result window) needs no lease: the producer keeps it until it reuses or releases the batch. Only memory from a shared resource, such as the FileService cache, is pinned, and the producer holds the pins, not the batch. A consumer that keeps a batch longer copies it.
5. **Each phase is its own PR with a benchmark.** The work is split so each step removes a conversion and can be measured on its own.
6. **RemapList lives in its own package, `pkg/common/remaplist`.** A bitmap stays only "which rows survive"; the package that reorders rows is separate and depends only on `mpool`.

## Findings

The code base holds four representations of the same row selection, and the hottest path converts between them up to four times per batch.

| Representation | Where it lives | Main consumers |
| --- | --- | --- |
| `[]int64` sels (also `[]int32`) | filters, DML, storage search functions, delete lists | `Vector.Shrink`, `Vector.Union`, `Batch.Shrink` |
| `bitmap.Bitmap` | batch selection (`Batch.SetSelection`), delete masks, join matched rows | `ShrinkByMask`, `Contains`, iterators |
| `[]uint8` flags | intersect, intersectall, minus, minusall, aggregation state | `Vector.UnionBatch(..., flags)` |
| `[]bool` select list / `FunctionSelectList` | expression evaluation | about 600 per-row checks in `pkg/sql/plan/function` |

The filtered table scan converts one selection at every hop:

1. The predicate's bool vector becomes `[]int64` (`table_scan/reader_selection.go`, `compactPredicateRows`).
2. blockio turns the sels into the published bitmap (`publishBatchSelection`, `InitWithRows`).
3. Each downstream predicate or projection expands it to `[]bool` (`ExpandBools`).
4. Each function node under a partial selection turns the `[]bool` back into `[]int64`, gathers its inputs and scatters its result (`evalSelectedRows`).
5. A consumer that needs flat rows converts the bitmap to `[]int64` again and calls `Union` (`SelectionRows`, `CompactInto`).

Other findings:

- **The function select list is dead weight.** A partial selection always takes `evalSelectedRows`, which calls the function with a nil list. Function bodies only ever see "all rows", yet every call copies the list row by row into `FunctionSelectList` (`evalExpression.go`, around line 1917).
- **The storage read path turns delete masks into lists.** `BlockDataReadInner` and `blockDataReadWithFilter` convert the delete bitmap to `[]int64` with `ToI64Array` and then call `Shrink(neg)` per column. The code carries a `TODO: avoid this transformation`, and `ShrinkByMask` already exists.
- **Storage search functions are bitmaps in disguise.** The PK filter's bloom-filter hit bytes and `combineOffsetFuncs`' dense marks array are converted to `[]int64`. The tombstone chain then runs up to five `DeleteFunc(Contains)` passes over those sels per block.
- **Bitmap re-initialization allocates on main.** There, `Bitmap.InitWithSize` calls `make` on every call, so the filter allocates a new selection bitmap for every batch. #33144 fixes this: `InitWithSize` on an owned bitmap clears and reuses its words when they are large enough (`resetWords`), as `InitWithRows` already did.
- **Bucket splitting is implemented three times.** shuffle appends into `[][]int32`, spill runs a counting sort into a flat array plus offsets (`classifyRows`), and partition keeps a flat `[]int64` plus boundaries.
- **The vector has six gather entry points.** `Union`, `UnionInt32`, `Shuffle`, `ShuffleWithBuf`, `UnionMulti` and `TryUnionFlatFixedRows` each have their own per-type switch over the same copy.

## Where sels are used today

About 110 call sites are pure row selection (ascending, unique) and can become bitmaps; about 30 reorder or repeat rows and become RemapLists; about 10 are contiguous ranges that should be a window copy. Counts are approximate call sites outside tests, from a survey of main.

| Area | Row selection (bitmap) | Reorder or repeat (RemapList) | Contiguous range (window) |
| --- | --- | --- | --- |
| blockio read path | delete masks (`ToI64Array` → `Shrink` neg), filter sels, TopN input, membership staging | — | — |
| readutil, disttae | PK search functions, bloom-filter hits, tombstone chain, workspace delete lists | logtail-replay sorts (`change_handle.go`) | `change_handle.go` identity sels |
| objectio, TAE | `CompactByBitmap`, `DedupSortedBatches`, backup and GC partitions | mergesort `SortBlockColumns`, merge and transfer maps | checkpoint reader identity sels, objectio window copy |
| table_scan, filter, projection | predicate results, `SelectionRows` → `Union` compaction | — | — |
| DML operators | constraint_util, multi_update, preinsert, preinsertunique, lockop, s3writer | — | offset |
| joins | matched-row bitmaps at finalize, semi/anti probe rows | probe and build gathers (`inner_payload`, `rightRows`, `GetSels`) | — |
| set operators, aggregation | `UnionBatch` byte flags | group-by row → group mapping (out of scope) | — |
| sort, top, window | — | order, mergeorder, top, mergetop, window permutations | — |
| shuffle, partition, spill | — | `[][]int32` buckets, `classifyRows`, partition selections | — |
| expression evaluation | `[]bool` select list, `FunctionSelectList` | — | apply, `Values` identity sels |
| frontend | data_branch hashdiff, `mysql_cmd_executor` bool → `Shrink` | — | — |

Three sites need care: the hash-join left rows are ascending but stay paired one-to-one with the right-side gather; the vector TopN rows are ascending but stay paired with a `dists` array; and `data_branch_hashdiff.go:573` relies on an `ORDER BY` for ascending input to `Shrink`.

## Design: bitmap as the row selection

The batch selection that already exists is the starting point, with one change: the selection's storage moves from the producing operator into the batch, and a batch's selection is either its own or borrowed, under the rule batches already follow for vectors.

**How the batch selection works on main.** `Batch.SetSelection(sel)` stores a pointer; the batch never owns the bitmap, and the physical row count is `sel.Len()`. The filter's `ctr.selection.rows`, table_scan's `ctr.selection.rows`, and the reader's `ReaderFilterRequest.PublishSelection` (owned by table_scan) are the owners. A consumer may read the bitmap until the producer's next `Call`, the same lifetime as the batch's vectors. projection and evalProjection forward the input's pointer unchanged. Only operators that declare `vm.SelectionConsumer` (filter and projection today) receive a selected batch; every other consumer gets compacted rows, and pSpool rejects a selected batch.

**Why change it.** A batch owns the vectors it creates and frees them in `Clean`, and it may also hold its input's vectors read-only until the producer's next `Call`; it copies a vector only to modify it. The selection was the exception: its storage always belonged to an operator, so the batch could only borrow it. Moving the storage into the batch makes the selection follow the same rule as the vectors, lets `Clean` release it, and removes the producers' separate selection state. Nothing is copied that is not copied today.

| Site | Main | Owned or borrowed |
| --- | --- | --- |
| table_scan / blockio | fills table_scan's bitmap, passed as `PublishSelection` | fills the output batch's own selection; same work |
| filter | copies the input's bitmap into its own `s.rows`, then narrows it | copies it into its output batch's own selection, then narrows it; same work |
| projection, evalProjection | forward the input's pointer | borrow the input's selection; unchanged |
| views (`ViewInto`) | share the parent's pointer | borrow the parent's selection; unchanged |

**The batch API.**

```go
// OwnSelection returns the batch's own selection storage, cleared and sized to
// physicalRows, with its words allocated from mp. The caller fills it (or
// copies an input selection into it and narrows it) and then publishes it with
// SetSelection. It fails only when mp cannot allocate the words; the batch is
// then left unselected.
func (bat *Batch) OwnSelection(mp *mpool.MPool, physicalRows int) (*bitmap.Bitmap, error)
// SetSelection publishes sel as the batch's logical rows. sel is either the
// batch's own storage (from OwnSelection) or a borrowed bitmap that stays valid
// and unmodified until the producer's next Call.
func (bat *Batch) SetSelection(sel *bitmap.Bitmap)
func (bat *Batch) Selection() *bitmap.Bitmap // read-only; nil when the batch is not selected
func (bat *Batch) ClearSelection()           // not selected; keeps the storage
// FreeSelection drops the selection and returns the own storage's words to
// their pool, for a batch that is never Cleaned (a view kept in operator state).
func (bat *Batch) FreeSelection()
func (bat *Batch) HoldsSelectionMemory() bool // the own storage still holds pool words
```

A producer handles the error like any other allocation failure in `Call`:

```go
sel, err := out.OwnSelection(mp, physicalRows)
if err != nil {
	return nil, err
}
// fill sel ...
out.SetSelection(sel)
```

The batch owns its selection exactly when `Selection()` is its own storage; no flag records it.

**Rules.**

- Every row-selection producer publishes its result as the output batch's selection instead of compacting into a list.
- A consumer that forwards a selection unchanged borrows it (`SetSelection(input.Selection())`).
- A consumer that narrows a selection copies the input's bitmap into its output batch's own storage and clears bits there. It never modifies a bitmap it borrowed.
- A consumer that needs flat rows compacts with a gather by mask; it never converts the bitmap to a list.
- A view borrows everything: the parent's vectors, `extraBuf` and selection. `ViewInto` borrows the parent's selection and `PhysicalView` clears it. A view is dropped, never cleaned.
- A batch copied by value (`b := *bat`) shares its original's storage, so it must never fill its own selection; it may only borrow. The by-value copies in the batch codecs are short-lived and never selected.
- Selected batches still stop at pipeline roots, codecs and spools (`vm.ConfigureSelectionEdges`, `errSelectedBatch`, pSpool's check). Whether a selection should ever cross those boundaries is a separate decision.
- Bitmaps that are not about the current batch keep their own owner and the producer rule: the join's matched-row bitmap covers the build side and is sized once when the build finishes; the reader's delete mask is reused for every block.

**Ownership and allocation.** A batch holds at most 8192 rows, so a full selection bitmap is 128 words (1 KiB).

1. A batch's own selection storage lives in the batch and is reused for every batch it carries. Producers reuse their output batches, so in practice it is allocated once per producer.
2. The words come from the pool passed to `OwnSelection`. Each call with the same pool clears the existing words and reuses them when their capacity covers the new row count, and reallocates from the pool otherwise. A call with a different pool (a new execution) first returns the old words to their pool.
3. The batch's release paths return the words to their pool: `Clean`, `FreeWindow` and `CleanOwned`. A batch that is never Cleaned, such as a filter's output view kept in operator state, calls `FreeSelection` when its owner is freed or reset. `ClearSelection`, `SetRowCount` and `CleanOnlyData` keep the words for the next batch.
4. An operator whose output batch owns selection words frees them in `Reset` as well as `Free`, since nothing reads the output after `Reset`. Its allocation-account checks count those words as live memory (`HoldsSelectionMemory`).

Other bitmaps and RemapLists follow the producer rule: the owner allocates once, in `Prepare` or on the first `Call`, re-initializes per batch, and frees in `Free`.

Both rules fit the pool-owned bitmaps of #33144, where every bitmap has one owner that frees it. For a batch's own selection that owner is the batch.

Operations that treat physical rows as the logical rows (`Shrink`, `ShrinkByMask`, `Permute`, `Union*`, `CloneTo`/`Clone`/`Dup`, `CloneSelectedColumnsTo`, `Append*`) return an error on a selected batch, like the codecs. A caller compacts first.

**Borrowed vectors and pins.** Selections and vectors follow the same lending rule, and so does the memory under a borrowed vector:

| Lender | What it lends | How it keeps it alive |
| --- | --- | --- |
| table_scan via blockio | columns borrowed from the FileService cache | the scan's `ReaderFilterRequest` holds the cache pins in an `objectio.CachePins` (`Pins`), a plain list of cache entries and their capacity reservations. The reader releases them before it reuses the output batch for the next block; the scan releases them in `Reset` and `Free`. Borrowing is opt-in: only columns the request explicitly retains (`ColumnUses`) are borrowed, so a caller that keeps batches (ivfflat) gets owned copies. |
| Arrow external reader | columns aliasing its record batch | retains the record it published from until `ReleaseBatch`, only when the batch has a borrowed (read-only) column; a fully materialized batch borrows nothing, so its record is not kept while the next one is read. Varlen descriptors live in its reusable `arrowbridge.Descriptors` scratch |
| sirius | columns aliasing the native result window | nothing: the window stays valid for the callback that consumes and cleans the batch |

Every path that keeps a batch past the producer's next `Call` already copies: pSpool, the remote codec, spill, and operators that buffer their input.

**Primitives to add to `pkg/common/bitmap`.**

| Primitive | Replaces | Used by |
| --- | --- | --- |
| `InitWithSize` that reuses words (done in #33144: reuses words from the same pool when their capacity suffices) | per-batch `make` | every owner |
| Build from a bool vector, a word at a time | per-row `Add` loops | filter, table_scan, frontend, DML |
| `Vector.UnionByMask` / `Batch.UnionByMask` (append selected rows) | `Union(sels)` used as a filter, `UnionBatch` flags | compaction at every boundary |
| Compose (map a selection over live rows back to physical rows) | rank/select loops over the delete mask | blockio (`read.go:1270`, `positionsOfSelectedRows`), `compactInvisibleAppendRows` |
| Take the first N set bits | positional split of `ls.sels` | disttae workspace reads |

**The verified core.** `bitmap.go` is formally verified with Gobra (`pkg/common/bitmap/gobra`). A new primitive that works on words (build from bools, compose, take first N) is verified too, with a contract stated in terms of `Has`, and the PR runs `gobra/verify.sh`. New primitives live in `bitmap_select.go`, which `verify.sh` verifies with `bitmap.go` loaded but leaves out of the runs for `bitmap.go`'s own members, so they do not change existing proofs' context. Code that needs `unsafe`, generics, or vector types stays out of the core: `UnionByMask` belongs to the vector package and only reads the bitmap through its verified methods.

**Expression evaluation.** `ExpressionExecutor.Eval` takes the bitmap instead of `[]bool`. `evalSelectedRows` gathers its inputs by mask and scatters the result by mask. The per-call copy into `FunctionSelectList` goes away, and the list becomes nil or a single "all rows" flag.

PR 4 does this:

- `Eval(proc, batches, sel *bitmap.Bitmap)`. nil selects every row. Filter, projection and table_scan pass their selection bitmap directly, so `Batch.SelectionMask` (the `ExpandBools` conversion) is gone.
- IF, CASE, COALESCE and JSON ELT build each branch's rows in two executor-owned bitmaps (`branchRows`, `branchScratch`), allocated from the executor's pool on first use and freed in `Free`. COALESCE narrows the remaining rows with each argument's NULL bitmap a word at a time.
- `evalSelectedRows` gathers with `UnionByMask` and scatters with the new `Vector.ScatterByMask`, its inverse: fixed-width values a word at a time, unselected rows marked NULL a run at a time.
- A kernel is called only when every row is selected, so it receives one constant all-rows `FunctionSelectList` instead of a per-call copy. It stays non-nil: some kernels choose their path by whether the list is nil.

`BenchmarkEvalSelection` (one 8192-row batch, µs, PR 3 → PR 4):

| expression | all rows | half | tenth |
| --- | --- | --- | --- |
| `a + b` | 52.9 → 52.8 | 218 → 84 | 29.7 → 19.7 |
| `IF(a > 0, a + b, b)` | 317 → 207 | 573 → 257 | 94 → 63 |
| `CASE` with two conditions | 294 → 202 | 750 → 282 | 144 → 73 |
| `COALESCE(a, b)` | 84 → 40 | 250 → 55 | 38 → 14 |

The kernels' own masking paths (`FunctionSelectList` with `AnyNull`) are no longer reached from the executor. PR 6b removes them.

**Remaining selections (PR 5).** Each of these sites built an ascending list a row at a time and then shrank or gathered by it. Each now builds a bitmap owned by the operator (allocated once, freed in `Reset` and `Free`) and uses `ShrinkByMask` or `UnionByMask`:

- DML: the INSERT IGNORE NULL-PK filter (`IgnoreFill.DropNullPkRows`, whose kept rows are the complement of the key's NULL bitmap), DELETE's row-id dedup, the MULTI_UPDATE target and ODKU filters (the ODKU one straight from its bool column), PREINSERT's target selector, PREINSERT_UNIQUE's accepted rows and LOCK_OP's SKIP LOCKED rows.
- MERGE_CTE's newly inserted rows, which the CTE cache filters by. TIME_WINDOW's non-NULL time rows and the Iceberg delete filter.
- table_scan's Apply path (`evalFilter`) now works on the same bitmaps as the Select path. Each predicate builds its bitmap with `InitWithBools`, the batch shrinks in place by mask, and the kept rows over the input compose with `InitDeposit`. It returns `ReaderFilterResult.Mask`, so only the membership and exact-scan producers still return lists. The selection bitmaps come from the process pool, not the scan's output allocation.
- OFFSET keeps a contiguous tail, so it copies that window instead of copying the batch and shrinking it.
- The frontend's `SHOW VARIABLES` and `SHOW COLLATION` WHERE filters use `colexec.InitBoolSelection`, which also treats a NULL or constant condition correctly. Before, NULLs were ignored and a constant condition kept only row 0.

`InitWithBools` now packs eight bools per multiply (`packBools`, trusted by the Gobra proof with a contract), about 4x faster than a bit at a time. On table_scan's eager filter (`BenchmarkBooleanFilterSelection`, 8192 rows, µs, PR 4 → PR 5): all rows true 12.0 → 2.0, a quarter NULL 31.9 → 21.5, all false 2.15 → 2.06, two thirds true 8.9 → 10.2. The last is slower because the in-place mask shrink of a 1-byte column costs more than shrinking by a list.

Left for later: the set operators' `[]uint8` flags (built per 256-row hash chunk, so a bitmap needs an offset gather and showed no clear gain), the join gathers (RemapList, PR 10), `data_branch_hashdiff` (its removal lists come from conflict checks and one relies on ORDER BY), and the storage and TAE sites (logtail replay, checkpoint reader, collector, GC). PR 6 removes the list APIs, which forces the rest.

**Removing the list APIs (PR 6).** `Vector.Shrink(sels, negate)`, `Batch.Shrink` and the negate form of `nulls.FilterInPlaceOrdered` are gone. Every caller that built a delete list or a selection a row at a time now fills a bitmap and calls `ShrinkByMask`:

- TAE: `containers.vectorWrapper.Compact` (from its roaring deletes), the sorted-batch dedup, the GC executor (which already held a bitmap and listed it twice), and the backup reader's visible rows and tombstone ranges.
- disttae: `deleteBatch`'s CN rows and workspace deletes, the workspace entry shrink (its pending delete offsets may be unordered and repeat; the mask takes each once, so the sort and compact are gone), and the object rewrite's per-block deletes (`blockio.CopyBlockData` takes a mask).
- Logtail replay (`change_handle.go`): the cancelled-change filter and the three commit-time filters.
- readutil's PK `IN` normalization drops NULL rows through a copy of the null bitmap.
- IVF-FLAT's relation filters build their kept rows with `InitBoolSelection` and return `ReaderFilterResult.Mask`.
- `data_branch_hashdiff` turns its probe and conflict lists into a mask once (`shrinkBatchByRowList`). The LCA probe no longer relies on `ORDER BY` for ascending rows.

One keep-only gather by list stays, as `Vector.ShrinkByRows(sels, mp)`: rows that arrive as a list from a storage search, a membership filter or a TopN (see "Storage search results stay lists"). Its callers are blockio's reader selection, scoped owned read and TopN winner positions, and table_scan's local-domain membership. PR 7 folds it into the RemapList gather.

**Removing the function select list (PR 6b).** The kernels' `FunctionSelectList` masking paths, dead since PR 4, are gone, and so is the type: a function implementation is `func(parameters, result, proc, length) error` and evaluates every row it is given. The change was made mechanically. Every check was folded with the value the executor has passed since PR 4 (non-nil, nothing masked), then the parameter and its arguments were dropped. Row-skip helpers that became constant were inlined and deleted. Constant folding and zone-map evaluation used to pass a nil list. Folding both ways shows one kernel that took a different path for nil: string equality used a header-compare fast path (`compareVarlenaEqual`) only then. That path is deleted, so folding now takes the same path as execution. Tests whose subject was masked or all-NULL selections are removed with the code they tested.

## Design: RemapList

Every list that reorders or repeats rows does one of five things, and the first four fit one type.

| Pattern | Today | Examples |
| --- | --- | --- |
| Permute one batch | `[]int64` filled with 0..n-1, sorted by `pkg/sort`, applied by `Shuffle` / `ShuffleWithBuf`, nulls remapped by `nulls.Filter` | order, mergeorder, top, mergetop, window, mergesort `SortBlockColumns`, logtail-replay sorts |
| Gather from one source, with repeats | `Union(left)`, `UnionMulti(row, cnt)` | hash-join probe side (`inner_payload`) |
| Gather from many source batches | global row ids (`GetSels`, `[]int32`) or `[]FixedSourceRow{batch,row}` | hash-join build side, `JoinBatches` |
| Split into buckets | `[][]int32` per bucket; flat ids + offsets; flat `[]int64` + boundaries | shuffle (`BatchSet.Union`), spill (`classifyRows`), partition |
| Inverse map (old row → new row, -1 if dropped) | `mapping []int`, transfer maps | mergesort `ReshapeBatches`, aobj merger, transfer |

**The type** lives in its own package, `pkg/common/remaplist` (`list.go`). The concept is called RemapList in this document; the Go type is `remaplist.List`, so callers do not write `remaplist.RemapList`. The package imports only `mpool`; the gathers that read a list live in the vector and batch packages.

```go
// List maps output rows to source rows: output row i is source row Rows()[i].
// Rows may be in any order and may repeat. Optional bucket offsets split it into
// contiguous runs, one per bucket.
type List struct {
    rows []int64        // source row per output row; words from mp
    offs []int64        // bucket boundaries; nil when there are no buckets
    mp   *mpool.MPool   // owner's pool; allocated once, reused, freed once
}

func (r *List) Init(mp *mpool.MPool, capacity int) error
func (r *List) Free()
func (r *List) Reset()                    // length 0, keep capacity
func (r *List) Identity(n int) error      // 0..n-1, the starting point for a sort
func (r *List) Append(row int64) error
func (r *List) Repeat(row int64, n int) error
func (r *List) Rows() []int64             // pkg/sort sorts this in place
func (r *List) BuildBuckets(ids []uint64, buckets int) error // the one counting sort; ids[i] is row i's bucket
func (r *List) Bucket(b int) []int64
func (r *List) InvertInto(srcRows int, dst *List) error // old→new with -1, for mergesort/transfer
```

`InvertInto` writes into another list the caller owns, so the inverse map follows the same allocate-once rule instead of taking a heap slice.

**Consumers.** One gather, `Vector.Union(src, rows []int64, mp)` plus `Batch.Union`, replaces `UnionInt32` and the gather inside `Shuffle`, and remaps the null bitmap in the same pass so `nulls.Filter(sels)` disappears. An in-place permutation is a gather into scratch followed by a swap, which is what `Shuffle` does today. `BatchSet.AppendSels` (formerly `BatchSet.Union`), the spill scatter and partition's materialization take `Bucket(b)`.

**Choices.**

- **Element type `int64`.** The row index's width does not change speed, measured pinned to one core: gathering 8192 `int64` values in random order takes 7.5 µs with `int32` rows and 7.1 µs with `int64` rows (2.17 and 2.21 ms for 1M rows), and sorting a permutation of 8192 rows takes 456 and 457 µs (109 ms for 1M rows either way). The cost is in the data moved and compared, not in the index. `int64` has no 2^31-row cap on whole-input sorts (order, window, partition), and it is what most code already uses: `pkg/sort`, `Union`, every `Shuffle` caller, the top heaps. `int32` would save only memory, 32 KB per 8192-row list. The few `int32` lists (spill row ids, shuffle buckets, `UnionInt32`) move to `int64`.
- **`pkg/sort` stays as it is**, sorting `[]int64`.
- **Many-source gathers use global row ids** (`batch<<13 | row`, as `JoinBatches` decodes them) instead of `[]FixedSourceRow`.
- **Inverse maps get only `InvertInto`.** They point the other way and are used only by TN merge and transfer, so their structure stays.
- **Location: its own package, `pkg/common/remaplist`.** Putting it next to bitmap would share the pool-ownership helpers, but would mix "which rows survive" with "which rows go where". The few lines of pool handling (allocate `int64` words from `mp`, free them) are duplicated instead. The package stays outside the Gobra proof.
- **Ownership** follows the bitmap rule: one owner allocates once per query, re-initializes per batch, frees in `Free`. Lists for whole-input sorts are sized once, when the input is complete.

**The type and the gather (PR 7).** `pkg/common/remaplist` has `List` with `Init`, `Free`, `Reset`, `Identity`, `Append`, `Repeat`, `Len` and `Rows`. `BuildBuckets`/`Bucket` come with their first user in PR 8, and `InvertInto` in PR 11. `Vector.Union(src, rows []int64, mp)` and `Batch.Union` are the one gather kernel. `UnionInt32` is the same kernel for the `int32` lists until PR 8 moves them. `ShrinkByRows` keeps its entry in the vector type-ops table.

- **Values.** Fixed-width values are copied by one typed loop per payload width (1, 2, 4, 8 and the wide 12–32 byte types), NULL rows included. A NULL row's value is never read, so copying it keeps the loop branch-free.
- **NULLs.** `gatherNulls` builds each output word of the NULL bitmap in a register, 64 output rows at a time, reading the source words directly. It publishes the word with the new Gobra-verified `Bitmap.OrWord`, instead of a `Contains` and an `Add` per row. The varlena loops read the destination's new NULL words inline to skip NULL rows. A read-only (view) source bitmap is read through `Word`.

`BenchmarkUnionRows`: 8192 source rows, gathered into a reused destination, µs (PR 6b → PR 7), the minimum of five interleaved runs pinned to one core. The machine was shared with another load, so read the ratios rather than the times. One row in ten is NULL in the `-null` cases. `perm` is a random permutation; `half` keeps a random half in order.

| column | perm | half |
| --- | --- | --- |
| int64, no NULLs | 5.92 → 6.01 | 2.61 → 2.61 |
| int64 | 60.6 → 17.6 | 31.3 → 7.7 |
| int32 | 59.8 → 16.2 | 31.0 → 8.0 |
| decimal128 | 63.3 → 21.5 | 32.1 → 11.2 |
| varchar (inline) | 93.1 → 48.0 | 45.8 → 22.3 |

`BenchmarkPermute` puts the same 8192 rows in a random order in place, µs: `Shuffle` against a `Union` into a scratch vector and a swap. The gather is as fast as Shuffle or faster for every type except int32, where they are within noise: int64 8.7 → 5.7, int64 with NULLs 21.1 → 18.0, int32 15.6 → 16.6, decimal128 25.4 → 10.1, varchar 33.0 → 23.5. That is the case for PR 9 replacing `Shuffle` with the gather kernel.

**Buckets (PR 8).** The counting sort is `remaplist.SplitBuckets(ids, rows, offs)`: `ids[i]` is the bucket of row i, and it writes the rows grouped by bucket, ascending within each bucket, with the boundaries in `offs`. `List.BuildBuckets(ids, buckets)` and `Bucket(b)` run it on List-owned storage. The function form exists because spill and shuffle charge their row buffers to an allocation account (`GrowAccountedSlice`, `MakeSliceAccounted`), which a List's plain pool allocation would bypass. The ids replace the hashes in place, so no extra buffer is needed. With at most 32 buckets (and at least 256 rows), `SplitBuckets` counts and places the rows in four contiguous lanes, each with its own counters and cursors on the stack. With few buckets, consecutive rows mostly hit one counter, and every increment waited for the store before it; four lanes make four independent chains. On 8192 rows the split went from 13.0 to 7.5 µs at 2 buckets, 14.7 to 7.4 at 4, 9.8 to 7.2 at 16 and 9.6 to 7.6 at 32; more buckets keep the one-lane loop. A bitmap per bucket was measured as the alternative and rejected: at 2–16 buckets it only matched the list after this change, and at 64 or more buckets its gather costs 3–6× more, because every bucket's gather scans a batch-length bitmap.

- **Spill** (`classifyRows`) turns each hash into `(hash>>shift)&mask` and calls `SplitBuckets`. The scatter gathers each bucket with `Union`.
- **Hash-build spill** had its own copy of the same counting sort; it now turns each hash into its low bits and calls `SplitBuckets`.
- **Group spill** had a third copy. `computeBucketIndex` already overwrites the hashes with bucket numbers, so it calls `SplitBuckets` on them directly.
- **Shuffle, complete key** (`enqueueOwnedKey`) turns each hash into `hash % buckets`, which also tells it when every row is in one bucket. It used to take the modulo twice per row.
- **Partition** (`finalize`) calls `List.BuildBuckets` on its 1-based group ids with `groupCount+1` buckets. The sort rejects an id above the group count and bucket 0 must stay empty, which validates every id in the same pass; the separate validation pass is gone. It gathers with `Batch.Union`.
- **The typed shuffle kernels keep appending per bucket.** They compute a bucket per row and append the row straight to that bucket's slice. Writing the bucket ids first and then sorting was slower in a prototype: 8192 random `int64` keys, 4–256 buckets, 19.2–19.7 µs appending against 25.5–32.0 µs. The appends overlap with the hash computation, while a separate pass cannot. A counting sort pays only when the ids exist before the split.
- **The `int32` row lists become `int64`:** shuffle's buckets (the kernels, `ShufflePool.tryWrite`, `BatchSet.AppendSels`), the spill row ids, and group spill's rows through the aggregate spill writers (`SaveSpillIntermediateRows`, `MarshalSelectedRowsTo`, `WriteSelected*Rows`). Group spill's recovery floor now reserves 8 bytes per row id. `UnionInt32` is gone, and the gather kernel takes only `[]int64`.

Measured, pinned to one core, minimum of five or more runs (old is PR 7, which still had `int32` row ids here):

| step | old | new |
| --- | --- | --- |
| split 4096 hashes into 32 buckets, alone | 8.1 µs | 5.6 µs |
| split 4096 hashes into 4 buckets, alone | 8.4 µs | 8.6 µs |
| complete-key shuffle split, 8192 rows, 4 / 24 / 64 buckets | 37.9 / 40.0 / 38.9 µs | 32.0 / 26.3 / 26.1 µs |
| `BenchmarkSpillScatterAccounting` (whole scatter) | 231–233 µs | 230–234 µs |
| `BenchmarkHashPartition` (whole operator, 64K rows, 1 / 64 / 1024 groups) | 1.78 / 2.06 / 2.09 ms | 1.76 / 2.07 / 2.14 ms |

The whole-operator numbers are within 2.5%: the split is a small part of a spill scatter or a partition. The partition's counting sort alone costs the same as before (271 µs before, 277 µs after, for 65536 rows in 1024 groups).

**Sorts (PR 9).** `Vector.Permute(rows, mp)` and `Batch.Permute` apply a sort's permutation in place on the gather kernel: the value loop per payload width, NULLs a word at a time. They replace `Shuffle` and `Batch.Shuffle`; every caller already had `[]int64` rows, so `pkg/sort` and the callers' row lists are unchanged. `Vector.PermuteWithScratch` replaces `ShuffleWithBuf` for the TN merge sort: it gathers into a Go-heap scratch the caller keeps and copies back, so the column is not reallocated per sort. A scratch that overlaps the vector's own data is replaced rather than kept (the old code handled that alias only for the identity permutation). The identity permutation of the full length is a no-op, the common case when a sort sees data that is already in order. An untyped (ANY) vector keeps `Shuffle`'s rules: only its NULLs and length follow the rows, a constant takes the new length, and one holding values is rejected. `Batch.Permute` rejects a selected batch, as `Batch.Shuffle` did.

Measured, pinned to one core, minimum of five runs, PR 8 → PR 9:

| benchmark | old | new |
| --- | --- | --- |
| permute 8192 rows, random order, int64 / int64 with NULLs | 3.5 / 8.6 µs | 3.5 / 8.7 µs |
| same, decimal128 / varchar with NULLs | 22.6 / 28.9 µs | 22.7 / 29.0 µs |
| same with a reused scratch (`PermuteWithScratch`), decimal128 / varchar | — | 10.9 / 13.4 µs |
| scratch permute of already sorted input, int64 / varchar | 2.7 / 4.3 µs | 1.1 / 1.1 µs |
| scratch permute in reverse order, int64 / varchar | 2.9 / 6.7 µs | 2.7 / 6.8 µs |
| `BenchmarkTopUnaccountedResident` / `TopAccountedResident` | 1124 / 1139 µs | 1114 / 1126 µs |
| `BenchmarkReviewSmallVarlenTop` | 5783 µs | 5694 µs |
| mergetop, `BenchmarkMergeTopUnaccountedResident` | 15.9 ms | 16.0 ms |
| order, `BenchmarkOrderUnaccountedResident` | 8.79 ms | 8.81 ms |
| mergeorder, `BenchmarkOrder` / `MergeOrderUnaccountedResident` | 3029 / 724 µs | 3016 / 723 µs |
| TN `BenchmarkSortBlockColumns` | 636 µs | 638 µs |

The operators are flat: the permutation is a small part of a sort. (`order`'s `BenchmarkOrder` panics with "mismatched multi-column semantic types" before and after this change, so it is left out.)

**Joins (PR 10).** The probe side already gathers with `Union` over one probe batch. The build side is the many-source case: a matched build row is an ordinal over all build batches, so one output column takes rows from several source vectors. `Vector.UnionRowsFrom(srcs, rows, mp)` gathers row `rows[i]` of `srcs[i]`. When every source is a flat vector of the destination's type, it takes one pass per column: NULLs a word at a time, the fixed-width value loop per payload width, and varlena payloads copied into an area grown once for the whole call. Any other source (a constant, a different type, the destination itself) falls back to `UnionOne` per row, with the same result. A row outside its flat source is an error and leaves the destination unchanged. The hash join decodes ordinals into (batch, row) once per output chunk and uses it for every build column, varlena included. `TryUnionFlatFixedRows`, its `FixedSourceRow` type and the run-wise varlena fallback are gone.

Measured, pinned to one core, minimum of six interleaved runs, PR 9 → PR 10. `BenchmarkHashJoinDuplicateFanout` joins 64 probe rows against 4 × 8192 build rows with 128 matches per key, for 8192 output rows and 3 build columns:

| benchmark | old | new |
| --- | --- | --- |
| fanout, int64 | 78.9 µs | 69.5 µs |
| fanout, decimal128 | 109.1 µs | 81.2 µs |
| fanout, varchar of 8 bytes (inline) | 134.8 µs | 115.3 µs |
| fanout, varchar of 48 bytes | 287.2 µs | 255.3 µs |
| `BenchmarkHashJoinUniqueProjection`, 256 rows from alternating build batches, int32 / decimal128 / varchar | 2.87 / 4.20 / 18.3 µs | 2.58 / 3.33 / 15.4 µs |
| `BenchmarkHashJoinSmallDuplicatePayload`, `HashJoinMembershipProjection`, `RightExistentialRepeatedKeys` | | within ±1.5% |

Single-batch projections still go through `Union` and are unchanged. These runs were on a shared machine with other work running, so only the interleaved minimums are compared.

**Inverse maps (PR 11).** `List.InvertInto(srcRows, dst)` writes the old row → new row map of a forward list into a list the caller owns: `srcRows` entries, -1 for every source row the list leaves out. A repeated or out-of-range source row is an error. The TN merges that feed transfer are its users. `MergeAObj` (merge of appendable objects by sort key) and `ReshapeBatches` (no sort key) used to copy each kept row with `UnionOne` per column and fill a `[]int` map by hand. Now the heap, or the scan in input order, only records the kept rows as global row ids in a List. The columns are then gathered one at a time per output block with `UnionRowsFrom`, and `InvertInto` derives the map, which comes from the merge's pool and is freed by the merge's release function. The map is `[]int64`, so `UpdateMappingAfterMerge` takes `[]int64`. `AddSortPhaseMapping` stays as it is: it inverts straight into the transfer slab's `TransferDestPos` entries, and an `int64` map in between would be an extra pass.

Measured, pinned to one core, minimum of five interleaved runs, PR 10 → PR 11. The input is 4 appendable batches of 8192 rows with an interleaving int64 sort key, an int64, a decimal128 and a varchar column, with every 10th row deleted:

| benchmark | old | new |
| --- | --- | --- |
| `BenchmarkMergeAObjGather` | 1864 µs, 265 KB Go heap | 1020 µs, 134 KB |
| `BenchmarkReshapeBatchesGather` | 1282 µs, 266 KB | 632 µs, 134 KB |

## Implementation plan

Eleven PRs in two tracks, bitmap and RemapList, each removing a conversion or a duplicate and each measured with its own benchmark. The tracks are independent until the last cleanup. Moving the selection's storage into the batch and the pins out of it comes first, in the `Batch` cleanup PR (#33184, issue #33182). For the selection, it adds `OwnSelection`, makes blockio and filter fill their output batch's own selection, turns `ReaderFilterRequest.PublishSelection` into a flag, and removes the producers' own selection bitmaps; projection and evalProjection already borrow and do not change. For pins, it removes `Batch.leases`: the scan's request holds the cache pins, the Arrow reader retains its record and owns its descriptor scratch, and sirius needs none. With no lender left that needs a shared ref-counted lease, it also removes `pkg/container/bufferlease`: the runtime-filter `KeyPayload` keeps a private reference count, and cache pins are an `objectio.CachePins` list.

| # | Track | PR | What changes | Measured by |
| --- | --- | --- | --- | --- |
| 1 | Bitmap | Primitives | build from bool vector word-wise; `UnionByMask`; compose; take-first-N (`InitWithSize` reuse is already in #33144); all Gobra-verified, in `bitmap_select.go` | bitmap microbenchmarks; filter allocation count per batch; `gobra/verify.sh` |
| 2 | Bitmap | Storage read path | delete masks via `ShrinkByMask`; TAE `CompactByBitmap` stops building lists; `UnionBatch` moves NULLs a word at a time (`OrShifted`); mask loops read owned words directly. Storage search results became bitmaps in a follow-up (see "Storage search results are bitmaps") | shrink, `UnionBatch` and gather microbenchmarks; block read with deletes |
| 3 | Bitmap | Scan, filter, projection | the selection stays a bitmap from blockio through filter and projection; compaction uses `UnionByMask` | filtered scan benchmark; conversions per batch reach zero |
| 4 | Bitmap | Expression evaluation | `Eval` takes the bitmap; `evalSelectedRows` gathers and scatters by mask; the `FunctionSelectList` copy goes away | expression benchmarks under partial selection |
| 5 | Bitmap | Remaining selections | DML operators, join finalize, set operators' `[]uint8` flags, frontend loops; contiguous ranges become window copies | per-operator benchmarks; BVT |
| 6 | Bitmap | Remove list APIs | delete `Shrink([]int64)` and the negate form of `FilterInPlaceOrdered`; a keep-only `ShrinkByRows` stays for search and TopN lists | build and full test run |
| 6b | Bitmap | Remove function select list | delete `FunctionSelectList`, the kernels' masking paths and the kernel parameter | build and full test run |
| 7 | RemapList | Type and gather | new package `pkg/common/remaplist` with `remaplist.List`; one gather kernel behind `Vector.Union` / `Batch.Union` with the null remap in the same pass | gather microbenchmarks against `Union` and `Shuffle` |
| 8 | RemapList | Buckets | spill, hash-build spill, group spill, the complete-key shuffle and partition use the one counting sort (`SplitBuckets` / `BuildBuckets`); the typed shuffle kernels keep their fused append (measured); their `int32` lists become `int64` and `UnionInt32` goes away | shuffle and spill benchmarks |
| 9 | RemapList | Sorts | order, mergeorder, top, mergetop, window, mergesort, logtail and publication sorts apply their permutation with `Permute` / `PermuteWithScratch` on the gather kernel; remove `Shuffle` and `ShuffleWithBuf` | sort and top-k benchmarks |
| 10 | RemapList | Joins | the probe side keeps `Union`; build gathers over several batches use `UnionRowsFrom` (per-row source and row); `TryUnionFlatFixedRows` goes away | hash-join benchmarks; TPC-H join queries |
| 11 | RemapList | Inverse maps | `InvertInto`; `MergeAObj` and `ReshapeBatches` record the kept rows in a List, gather columns with `UnionRowsFrom` and derive the transfer map with `InvertInto` | merge benchmarks |

Every PR follows the same checks:

- New code allocates its bitmap or RemapList once per owner and frees it once. Tests run the owner on a pool and assert `CurrNB()` returns to zero after `Free`, as the #33144 tests do.
- Converted call sites must pass strictly ascending input. `ShrinkByRows` and `nulls.FilterInPlaceOrdered` do not check it. PR 1 added a race-build assertion for the conversion; #33464 removed it.
- Unit tests for each package the PR touches, the affected BVT cases, and a before/after benchmark in the PR description.

## Storage search results are bitmaps

PR 2 kept the storage search results as `[]int64`, on a gather microbenchmark. A follow-up converted them and measured the whole chain instead. The PK and bloom/membership searches, the cached varlen search, the commit-ts filter, `ApplyTombstones` and the `Tombstoner`, the block read path, the TopN candidate input and the in-memory workspace scan all take a `*bitmap.Bitmap`. A search sets bits in a cleared bitmap its caller owns (`vector.SearchFunc`, `objectio.ReadFilterSearchFuncType`).

Why the gather microbenchmark misled:

- **The producers did not build lists natively.** OR-ed PK disjuncts and multi-term cached searches already marked rows in a dense array and then compacted it. Sorted range searches wrote out every row of the range. `pk > x` returned rows in descending order, so `ApplyTombstones` sorted every result.
- **With a bitmap these become cheap.** A range is one `AddRange`, and a sorted `<`/`>` sets its prefix or suffix once. Disjuncts OR into one bitmap. A result is a set, so it needs no sort and holds no duplicates.
- **The tombstone chain gets cheaper.** A persisted pass is `AndNot` over the smaller side. A sorted in-memory pass merges the selected rows with the block's deletes, galloping, when the selection is smaller than the deletes; otherwise it walks the deletes.
- **Downstream composition is word-wise.** The residual filter's kept rows map back to physical rows with `InitDeposit`, ordered limits use `KeepFirstN`, and live rows are the complement of the delete mask.

Measured with `BenchmarkStorageSearchChain` (readutil): a persisted block of 8192 rows, a sorted int64 PK and int64 and varchar payloads, read through `BlockDataRead`. Every seventh row is deleted in the `tomb_7` cases, through the production `FastApplyDeletesByRowIds` on both sides. The figures are medians of 6 alternating runs on an Apple M2 Max; the spread is at most 6%.

| case (sorted block) | main | bitmaps | allocated |
| --- | --- | --- | --- |
| `pk = c` | 2.5 µs | 2.8 µs | 1.9 → 2.0 KB |
| `pk in (16)` | 3.2 µs | 3.7 µs | 2.2 → 2.0 KB |
| `pk in (16)`, deletes | 7.7 µs | 4.1 µs | 2.2 → 2.0 KB |
| range, 82 rows | 2.8 µs | 2.8 µs | 2.6 → 2.0 KB |
| range, 4096 rows | 18.2 µs | 7.4 µs | 35 → 2.0 KB |
| range, 4096 rows, deletes | 51.2 µs | 17.8 µs | 35 → 2.0 KB |
| `pk >= c`, 4096 rows | 27.9 µs | 12.1 µs | 130 → 2.0 KB |
| two ranges OR-ed, 1600 rows | 15.7 µs | 4.9 µs | 81 → 2.0 KB |

On unsorted blocks (linear searches) every case is 1–53% faster, and every read allocates the same 2.0 KB. The search bitmap comes from objectio's reusable bitmap pool (`GetSearchBitmap`). The one loss is a sorted point or IN lookup without deletes, at about 0.3–0.5 µs. Most of that is the gather's scan for the few set bits among a block's 128 words.

### Mask gather (issue #33444)

`UnionByMask` had a fixed cost of about 330 ns even for one row (`BenchmarkMaskGatherByCount`, 8192 rows). Three sources:

- **`CountRange`.** It counted the whole mask when the mask's own count already answers.
- **Per-word branching.** Every word was read through an indirect reader, including the all-zero words.
- **No early stop.** The loop kept scanning after the last selected row.

The gather now works as follows:

- **Owned words.** It reads an owned mask's words directly, with the last word's tail clear taken out of the loop, and stops once every selected row is copied.
- **Per-word strategy.** It picks one for each nonzero word:
  - a full word is one copy;
  - a sparse word (under 16 rows) is the plain loop, inline;
  - a word that is mostly runs (a range result) copies run by run;
  - a dense scattered word is split into two 32-row halves. Their `x &= x-1` chains are independent, so the CPU overlaps them (loop unrolling for ILP).

| rows selected of 8192 | list `Union` | mask before | mask after |
| --- | --- | --- | --- |
| 1 | 7 ns | 324 ns | 29 ns |
| 16 scattered | 12 ns | 350 ns | 79 ns |
| 64 scattered | 35 ns | 374 ns | 127 ns |
| 128 in one run | 70 ns | 367 ns | 45 ns |
| 1024 in one run | 539 ns | 463 ns | 173 ns |
| 4096 scattered | 2.1 µs | 4.1 µs | 2.6 µs |

A hybrid was tried: gather a selection of up to K rows by position, from a list collected out of the mask. At K = 32, and at smaller K, it lost or tied against the optimized mask path at every count, for both int64 and varchar. Collecting the positions takes the same word scan the gather does, and then adds a second pass. A hybrid that pays off would have to keep a small selection as a list inside `Bitmap` itself, so that no word scan is needed. That changes the Gobra-verified core and every bitmap user, and it would save at most the 20–60 ns scan per gathered column. It is left as an open question.

## Risks and open questions
## Risks and open questions

- **Silent wrong rows.** A selection that was not really ascending, now applied as a bitmap, keeps the wrong rows without an error. Nothing checks this at run time: the race-build ascending assertion used during the conversion was removed in #33464. Mitigation: review of each call site, and the three known exceptions (join left rows, TopN with `dists`, `data_branch_hashdiff.go:573`) handled explicitly.
- **Sparse selections.** A point lookup is 1 element as a list and 128 words as a bitmap. That is bounded, but hot loops must iterate words, not bits.
- **Dependency on #33144.** The ownership rule assumes pool-owned bitmaps with an explicit `Free`. If #33144 changes, the allocation details here change with it.
- **Batches copied by value.** A by-value copy of a `Batch` shares its original's selection storage. Once PR 1 makes re-initialization reuse words, a copy that filled its own selection would overwrite the original's. Mitigation: the rule above, and the only by-value copies today are short-lived codec views that are never selected.
- **Join hot path.** PR 10 touches the most performance-sensitive code; it goes last and only with a benchmark showing no regression.
