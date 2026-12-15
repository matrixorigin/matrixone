- Status: draft
- Start Date: 2026-12-11
- Authors: fengttt
- Implementation PR:
- Issue for this RFC: #34391 (parent #9779)

# One aggregate framework, and user-defined aggregates on it

# Summary

`CREATE AGGREGATE` lets users define an aggregate from functions, as in
PostgreSQL. The functions can be user-defined or builtin:

```sql
CREATE [OR REPLACE] AGGREGATE name (input_type [, ...]) (
    SFUNC       = sfunc,
    STYPE       = state_type | (state_type [, ...]),
    [ COMBINEFUNC = combinefunc, ]
    [ INITCOND  = initial_condition | (initial_condition [, ...]), ]
    [ FINALFUNC = finalfunc ]
);
```

A user-defined aggregate (UDA) runs on exactly the executor, operators, two-phase
plans, spill and memory accounting that builtin aggregates use. A UDA without
COMBINEFUNC gives up two-phase plans and spill (below). Like a UDF, a UDA
differs from a builtin only in where it is defined (the catalog), how it is
registered (when a statement is bound, not at process start) and how it is resolved
(by catalog lookup). Everything after resolution is generic.

That is not possible today. `pkg/sql/colexec/aggexec` (40,020 non-test lines) has no
aggregate contract: each aggregate is a hand-written executor reached through a
closed `switch` on compile-time ids. This RFC therefore has two parts:

1. **Framework.** Replace the per-aggregate executors with one contract. An
   aggregate has typed state columns plus INIT, STEP, COMBINE and FINAL. One
   generic executor runs every aggregate, and a registry maps function ids to
   definitions. Capabilities that the planner and operators read from names and
   id switches become properties of the definition.
2. **UDA.** Add multi-value returns, `RETURNS (t1, ..., tN)`, to `CREATE FUNCTION`, add
   `CREATE/DROP AGGREGATE`, store aggregates in the routine catalog, and resolve
   them at bind time into a definition that the generic executor runs. SFUNC,
   COMBINEFUNC and FINALFUNC may each be a user-defined function in any language
   (SQL, Python, Starlark, jq) or a builtin scalar function. Both kinds are bound
   as ordinary calls, so the aggregate code has no case for either.

Decisions already taken:

- COMBINEFUNC is optional. An aggregate without it is accepted, but its partial
  states cannot be merged, so:
  - it never runs in two phases (partial, then merge). The planner runs it in one
    stage on one worker, as it runs the percentiles and an ordered GROUP_CONCAT;
  - it cannot spill. When its group operator crosses the memory budget, the query
    fails with an out-of-memory error that names the aggregate and says it cannot
    spill because it has no COMBINEFUNC. The operator does not spill the other
    aggregates either: spill saves the whole operator state.
- STYPE may be several columns. With `STYPE = (t1, t2, t3)`, COMBINEFUNC is
  `f(x1, x2, x3, y1, y2, y3) RETURNS (t1, t2, t3)`.
- A function may return several values, declared `RETURNS (int, double)` or, with
  optional names, `RETURNS (sum double, cnt bigint)`. This is a `CREATE FUNCTION`
  feature, not something private to aggregates. Its purpose is the multi-column
  state, and `f(x).1` or `f(x).sum` extracts one value, for testing and debugging.
- SFUNC, COMBINEFUNC and FINALFUNC resolve to exactly the functions general SQL
  exposes, UDFs or builtins, provided the types fit: `SFUNC = '+'` and
  `SFUNC = 'GREATEST'` work, and `'PLUS'` does not. Strict functions follow
  PostgreSQL's NULL rules.
- DISTINCT is handled by the framework for every aggregate, as it is for builtins
  today. The routine-level `EXECUTE` privilege covers aggregates.

# Motivation

- #34391 asks for UDAs. They must not be a second, slower aggregate engine with its
  own spill, wire format and planner rules. Every special case that the builtins
  carry today would otherwise have to be rebuilt for them, or would silently fail to
  apply to them.
- The current aggregate code has the bad designs listed below. Each one costs
  maintenance on its own, and together they are what makes a catalog-defined
  aggregate impossible.

## Current design and its defects

All paths are under `pkg/sql/colexec/aggexec/` unless qualified. The lines were
checked at `ecae66fac61`.

**D1. There is no aggregate contract, only shared storage.**

- `aggExec` (aggState.go:2652) provides chunked state vectors, a saved-argument arena
  and a serializer. It says itself: "Fill, BulkFill, BatchFill, and Flush are
  implemented by each agg function" (aggState.go:2948).
- So every aggregate hand-writes `Fill`, `BulkFill`, `BatchFill`, `Merge`,
  `BatchMerge`, `Flush` and `SetExtraInformation` (types.go:125-180). Each one also
  repeats the group-id-to-chunk arithmetic, as in count2.go:81-89.
- `aggInfo` (aggState.go:110-156) describes types and flags, never behaviour. Nothing
  in the framework knows what INIT, STEP, COMBINE or FINAL means.

**D2. Identity is a compile-time id, and dispatch is a closed switch.**

- `function_id.go` copies SQL overload ids as constants, for example
  `AggIdOfSum int64 = 183 << 32`.
- `makeSpecialAggExec` (types.go:540-658) switches over them. `makeGroupAgg`
  intercepts SUM before that switch (types.go:466-476).
- An aggregate that exists only in a catalog row cannot get an id or a case.

**D3. Merging requires the concrete type.**

- Every `BatchMerge` starts with `next.(*concreteExec[T,A])`, for example
  count2.go:76 and sumavg2.go:698.
- `Merge(next, g1, g2)` carries the comment "XXX: WTF." (types.go:150). It duplicates
  `BatchMerge` one row at a time.
- `Fill`, `BulkFill` and `BatchFill` are three entry points for one operation.

**D4. Optional capabilities are discovered by type assertion.**

- There are about 15 of them: sourcePreservingMerger, windowSlidingAggregator,
  windowPrefixState, singleGroupReuse, RowCountFiller, Int64DecimalFiller,
  bindRowFill, ExactCountDistinctSpillState, DistinctArgumentDrain,
  BatchCapacityPreflight, SpillStateCodec, canonical-distinct-wire setters, and so
  on (types.go:185-335).
- `MakeGroupAgg` refuses any executor that is not a `GroupAggFuncExec`
  (types.go:480).
- `aggExec.Size()` panics (aggState.go:3345).

**D5. `SetExtraInformation(any)` is two unrelated channels behind one untyped
argument.** The interface comment (types.go:153-160) calls it "a bad hack". It
carries both of these:

- configuration bytes: the group_concat separator and ORDER BY header magic
  (concat2.go:1251-1318), percentile fraction and direction, vector_matmul options,
  quantile level;
- statistics partial results from MergeGroup (group/mergeGroup.go:178): an int64 for
  COUNT, a `T` for MIN/MAX.

It is a no-op for most aggregates and panics in four window executors (window.go:197,
348, 606, 798). The configuration is built at compile time by a switch on function
**name** (compile/operator.go:2111).

**D6. Generic code and the planner branch on ids and names.**

- Inside aggexec:
  - aggState.go:319 picks the arena size by `aggId == AggIdOfCountColumn`;
  - empty_result.go:32-51 switches on ids to say what an aggregate returns on empty
    input;
  - dense_narrow.go:89 type-asserts `*countColumnExec`;
  - window_snapshot.go:110 keeps an id whitelist.
- Outside aggexec:
  - about 50 `ObjName == "sum"`-style rules;
  - single-stage gates by name (compile.go:8443, 8701-8740);
  - `RequiresSingleStageDistinctAgg` (plan/distinct_agg.go:47);
  - `aggregateDependsOnInputOrder` (query_builder.go:990), which hard-codes
    group_concat and json_*agg;
  - window dispatch by name (window/window.go:576);
  - group_concat hooks in Group, Window and TimeWin construction
    (group/helper.go:1764-1773).
- A UDA gets none of these answers right by default. Some defaults are unsafe: an
  order-sensitive SFUNC would have its input order discarded.

**D7. The same aggregate is written many times.**

- SUM has six STEP/COMBINE/FINAL implementations: sum64, sum128, sumAvgExec,
  sumAvgDecExec, sumDecimal64Fast and sumDecimal128Fast. They are chosen by three
  separate type switches. The SUM/AVG family totals 5,922 lines.
- AVG has three finalizations: sumavg2.go:749/951, the decimal Flushes, and
  `AvgFromSum` with `avgFinalFor` (avg_finish.go:60-116). The third re-derives the
  other two for the AVG-to-SUM+COUNT rewrite.
- MEDIAN has three state representations, bitmap has two, and group_concat DISTINCT
  has three mechanisms.
- `capacity_preflight.go:1804-3112` (about 1,300 lines) re-implements the STEP
  winner logic of seven aggregates so that it can reserve memory up front.

**D8. There are two frameworks and two DISTINCT mechanisms.**

- Window functions and MEDIAN do not use `aggExec`. They use
  `singleAggInfo`/`multiAggInfo` (runtime_agg_info.go), `optSplitResult` (result.go)
  and their own serializer (runtime_agg_serde.go).
- DISTINCT is either the arena skiplist / fixed index in `aggExec`, or `distinctHash`
  (distinct.go).
- `distinctHash.merge` refuses to merge non-empty state (distinct.go:80-85). So
  unaccounted DISTINCT group_concat, json agg and median cannot run in two phases.
- group_concat and json agg set `aggInfo.isDistinct=false` and keep a private
  DISTINCT flag (concat2.go:767, 780).
- Rank and value window functions implement the aggregate interface only to return
  errors: `valueWindowExec` errors on BatchFill, Merge and Save (window.go:939-965).
- `NTH_VALUE` ignores `n` and returns FIRST_VALUE (window.go:1191-1196).

**D9. There is wire compatibility nobody consumes.**

- The generic codec still reads and discards three retired string trailers
  (aggState.go:43-48, 3268-3311).
- It has distinct wire tags -1, -2 and -3, a legacy canonical-key wire, legacy float
  key re-canonicalization in decode, merge and spill, and a group_concat source-row
  trailer.
- Intermediate state is in-cluster RPC, and the upgrade contract says such RPC has
  no mixed-version obligations
  (`.agents/skills/mo-dev/references/upgrade-compatibility.md`, "In-cluster RPC").
  Spill files are process-local.
- The legacy *constructors* are dead too:
  - `legacyVarianceState`, `legacyDecimalSumState` and `legacyDecimalSumResult` are
    always `false` from every exported constructor (types.go:380-445);
  - the `...WithLegacyTextMinMax` constructors have no callers outside aggexec;
  - `newSumDecimal64Exec` has no production caller.

**D10. The intermediate format is untyped.**

- Partial states travel as positional bytes in a batch's `ExtraBuf`
  (group/exec2.go:1410). The receiving CN rebuilds executors from the function id
  and argument types alone.
- A state column such as AVG's `(sum, count)` is written through the generic
  vector codec. Opaque state is written as size-prefixed blobs.
- `avg_tw_cache` finalizes `(sum, count)` into a 16-byte CHAR, which `avg_tw_result`
  parses back (avg_tw_cache2.go:209-212).

# Technical Design

## 1. The aggregate contract

Every aggregate, builtin or user-defined, is described by one value:

```go
// Package aggexec.
type AggregateDef struct {
    Args   []types.Type
    Result types.Type
    State  []StateColumn        // N >= 1
    Init   []InitValue          // per state column: Zero, Null, or a constant
    Step   StepFunc             // required
    Combine CombineFunc         // nil: single stage, cannot spill (section 2.3)
    Final  FinalFunc            // nil: N == 1 and State[0].Type == Result; the column is the result
    Inverse StepFunc            // optional: sliding windows; nil = recompute the frame
    Props  AggregateProps
}

type StateColumn struct {
    Type  types.Type            // a SQL type; varlena allowed
    Kind  StateKind             // Typed (default) | Object | SavedArgs
    Codec ObjectCodec           // Kind == Object only: new/marshal/unmarshal/free/size
    Saved SavedArgsSpec         // Kind == SavedArgs only: distinct, order-by keys
}

// Vectorised over the rows of one batch. groups[i] is the group of row i,
// GroupNotMatched skips the row; several rows may share a group, and must be
// folded into it in row order.
type StepFunc    func(s *States, groups []uint64, args []*vector.Vector) error
// Folds src group srcStart+i into dst group dstGroups[i]; src may be consumed.
type CombineFunc func(dst *States, dstGroups []uint64, src *States, srcStart int) error
// Writes one result row per group of chunk c into out.
type FinalFunc   func(s *States, c int, out *vector.Vector) error

type AggregateProps struct {
    EmptyResult     EmptyResultKind // replaces empty_result.go's id switch
    OrderSensitive  bool            // replaces aggregateDependsOnInputOrder's name list
    SingleStage     bool            // replaces the ObjName single-stage gates; true when Combine is nil
    WindowMode      WindowMode      // cumulative / full-partition / sliding (needs Inverse)
    VarlenaGrowth   GrowthBound     // replaces per-aggregate preflight (section 2.3)
    StatsSeed       StatsSeedFunc   // optional: storage-statistics partials (section 3.2)
}
```

`States` is the executor's view of the N columns. It offers typed accessors that
resolve the chunk and row once, outside any per-row loop. These are the only way a
Step, Combine or Final function touches state.

What the contract deliberately leaves out:

- **No `Fill`, `BulkFill` or single-row `Merge`.** Row and bulk forms are batch calls
  with special `groups` vectors (one group, or one row).
- **No DISTINCT, ORDER BY or "save the arguments" flag in the aggregate.** These
  become state kinds and wrappers owned by the framework (section 2.4).
- **No opaque `any` channel.** Configuration is decoded once per executor, by the
  definition's `Configure` (section 3.2).

Specialization is kept, but moved: the fast SUM paths (int64 lanes, dense
direct-index sums, narrow decimal state, run detection) become alternative `Step`
and `Combine` kernels. The factory picks one per overload when it builds the
definition. One SUM definition with several kernels replaces six executors, each
with its own merge, flush, serializer and preflight.

### 1.1 Object state, configuration and runtime

Phase 3 builds the Object kind and two optional hooks:

- **Object columns.** `StateColumn{Kind: StateObject, Object: &ObjectSpec{...}}`
  is the last state column, at most one per definition. Each group holds an
  `AggObject` (`MarshaledSize`/`MarshalTo`/`UnmarshalFromReader`/`Size`/`Free`),
  made by `ObjectSpec.New` the first time a row or a partial state reaches the
  group. A group without one is empty and encodes as zero bytes. `Strict` means a
  row with a NULL argument does not reach its group. `ReserveFill` and
  `ReserveMerge` reserve whatever Step and Combine will grow the objects by.
  Under an allocation account, the executor makes the missing objects in the
  preflight but keeps them pending: a group takes its object only when Step or
  Combine reaches it, so a preflight changes no value and Group may spill after it
  and retry the unit.
- **`Configure func([]byte) error`** takes the encoded `AggregateConfig` before
  any row. The executor merges only states whose configurations hash equal, and
  whose argument and result types are equal (Object-only states have no typed
  columns to compare).
- **`Runtime AggRuntime`** is what an executor holds outside its groups: a charged
  configuration, a device engine, rows Step buffers before they reach their groups.
  The executor gives it the allocation account, adds its `Size`, frees it, and
  calls `Sync` before it reads its groups: to flush or save them, and as a merge
  source. VECTOR_MATMUL keeps its GPU engine and tile there.
- **`Props.NoDistinct`** rejects DISTINCT for an aggregate that never took it.

HLL (APPROX_COUNT, APPROX_COUNT_DISTINCT, HLL_ADD_AGG, HLL_MERGE_AGG),
BITMAP_CONSTRUCT_AGG, BITMAP_OR_AGG, APPROX_PERCENTILE and VECTOR_MATMUL are
definitions over Object columns.

### 1.2 SavedArgs state, as built

Phase 3 builds the SavedArgs kind without a spec:

- **The column.** `StateColumn{Kind: StateSavedArgs}` is the definition's only
  column. The executor keeps each group's argument rows in `aggExec`'s saved
  arguments, deduplicated when the query says DISTINCT. A row with a NULL argument
  is not kept. Combine is the executor's union, so the definition has none.
- **Step and Final.** `Step` is `SaveArgs`, or a function that checks the rows and
  then calls `States.Save`; quantileExactWeighted checks its weights this way.
  Final reads a group through `States.SavedRows` and `States.EachSaved`; a row of
  several arguments splits with `SplitSaved`. `States.Context` is the context of
  the running Flush, for a long Final to stop on.
- **One group, dense.** A single-group executor (no GROUP BY, or a window) of one
  fixed-width argument keeps its rows in segments of up to 262,144 values instead
  of the skiplist, and its Final selects in place. The two forms merge and
  serialize into each other. MEDIAN and the ordered percentiles take this path.
- **Spilling.** A definition's `Runtime` may be an `AggSpiller`: the executor
  calls `Grown` after each batch it takes, and the spiller may move the saved
  arguments to disk. A spilled state is no partial result: the executor refuses
  to save one, or merge from one. Numeric PERCENTILE_CONT and PERCENTILE_DISC
  keep their sorted runs this way when the group operator or a window configures
  it (`ConfigureOrderedPercentileSpill`).
- **Encoded entries.** A column with an `Encode` saves one entry per row that
  the definition makes (`RowEncoder`: `Size`, negative for a row it skips, and
  `Append`), with `SaveEncoded` as Step. The executor keeps every row in input
  order and leaves DISTINCT to Final (`States.Distinct`). With `EncodeDistinct`,
  the executor instead keeps each distinct entry once, in the order of its first
  row and with that row's `Tag` (`EachSavedTagged`). GROUP_CONCAT encodes its
  source row, concatenated fields and ORDER BY fields, and sorts in Final; this
  replaces the spec's order-by keys. GROUP_CONCAT(DISTINCT) keeps distinct
  entries, the source row being the tag. Ordered, an entry is a value with its
  order-by fields, so a value can have several; at a batch boundary, once the
  state has doubled, the runtime keeps only the first of each value in the order,
  as Final does. Its memory stays within about twice the distinct values.
- **Source rows.** A GROUP_CONCAT entry carries the row it came from, for its
  truncation warnings. A process that does not know its rows' positions in the
  statement (a remote CN) saves row 0 and numbers its warnings locally. The
  wire switches and the provenance trailer are gone.
- **Not yet.** `Distinct(def)`: `groupAggExec` still does its work
  (`flushDistinct`).

MEDIAN, PERCENTILE_CONT, PERCENTILE_DISC, quantileExactWeighted, GROUP_CONCAT,
JSON_ARRAYAGG and JSON_OBJECTAGG are definitions over a SavedArgs column. Their
DISTINCT partials merge (D8). JSON_OBJECTAGG(DISTINCT) removes duplicate pairs
for every value type.

## 2. One executor

`groupAggExec` is the only executor. It is generic over `AggregateDef` and owns:

1. **Storage.** State is kept in chunks of `AggBatchSize` groups, with growth,
   pre-allocation and standby reuse, exactly as `aggState` does today. Init values
   are applied when a chunk grows: zero, all-NULL, or a constant broadcast. Narrow
   decimal state (narrow_state.go) becomes a framework encoding of a Typed decimal
   column, widened on overflow and always wide on the wire.
2. **The calls.** It invokes `Step`, `Combine` and `Final`. It does not hide
   aggregate-specific logic.
3. **Serialization (section 2.2), spill, allocation accounting and preflight
   (section 2.3).**
4. **The rest of today's executor interface.** Operators keep a single
   `AggFuncExec`-shaped interface. It shrinks to `GroupGrow`/`PreAllocate`,
   `BatchFill`, `BatchMerge`, `Flush`, `Save`/`Load` (partial and spill), `Size`
   and `Free`. Each method is implemented once.

### 2.1 Operator call sites

- **Group.** It calls `BatchFill(offset, groups, args)`. The `Int64DecimalFiller`
  and `RowCountFiller` probes (group/types2.go:1111-1120) become kernels: the
  operator passes the pre-evaluated int64 argument and the row counts in an
  optional `FillHints` struct, and the definition's Step decides whether it uses
  them.
- **MergeGroup and spill reload.** They call `BatchMerge` = `Combine`. Neither
  ever sees an aggregate without `Combine`: it runs in one stage and never spills.
- **Window** uses `Step` (cumulative), `Step`+`Final` (full partition), or
  `Inverse` (sliding). It is described in section 2.5.
- The COUNT(*) BulkFill fast path (group/exec2.go:604) and the membership witness
  stay as optimizations of COUNT's own Step kernel, not as id checks in the
  operator.

### 2.2 Intermediate and spill format

A chunk's state serializes as:

- its N state columns, each through the vector codec (`MarshalBinaryTo`);
- for Object columns, `Codec.Marshal` per group, size-prefixed;
- for SavedArgs columns, the arena records.

The header holds a magic number, the chunk count and the state-column count. That
is the whole format.

All retired trailers, distinct tags (-1, -2, -3), legacy canonical keys and float
re-canonicalization are deleted (D9). Nothing persists this format, and in-cluster
peers run the same binary.

That format is the spill format. Partial results do not use it (phase 6c): a
partial Group sends its states as ordinary batch columns after the group keys,
one row per group, instead of `ExtraBuf` bytes:

- a state column goes as itself, in its declared type (a narrow decimal chunk is
  widened first);
- an Object column goes as a VARBINARY column holding each group's
  `Codec.Marshal`, NULL for a group without an object;
- a SavedArgs state goes as one VARBINARY column holding each group's saved
  arguments.

The executor's `PartialTypes`, `PartialColumns` and `LoadPartial` produce and
consume these columns. MergeGroup splits a batch into its keys and the states
of its aggregates, loads the states and combines them. The hash mode and key
nullability that the header used to carry are computed by the partial Group
from its plan node. Compile copies them to the MergeGroup it pairs with the
Group, and they reach a remote CN in the pipeline's `Group` message. Remote
batches are decoded, and their column types admitted, like any other batch.
This removes D10.

### 2.3 Memory accounting and preflight

Fixed-width state columns have a known cost per group. Varlena growth is bounded by
a declared property rather than by re-running the STEP logic:

- **`GrowthArgBytes`:** a group's state can grow by at most the argument bytes routed
  to it. This covers MIN/MAX, ANY_VALUE, MAX_BY and binary bitops.
- **`GrowthBounded(n)`:** at most `n` bytes per group per batch. This covers HLL
  (16 KiB fixed) and the KLL sketch.
- **`GrowthUnbounded`:** saved arguments and bitmap. The executor measures the
  growth after each Step and charges it, and the operator spills when the budget
  is crossed. That is the protocol saved-argument aggregates use today.
- **`GrowthReserved`:** the definition computes the new states before the Step
  (`ReserveFill`, `ReserveMerge`) and reserves their bytes; the Step applies what
  it computed. This is how a UDA with a varlena state column runs (section 5.5).

Spill needs `Combine`: spilled partial states are merged back on reload. When an
operator holds an aggregate without `Combine` and crosses its budget, it does not
spill. It fails the query with an out-of-memory error that names the aggregate and
says it cannot spill (no COMBINEFUNC). It must check this before it writes any
spill file, so the failure leaves nothing to clean up beyond the normal cancel
path.

This deletes the per-aggregate preflight code (capacity_preflight.go:1804-3112).
Today's generic preflight (capacity_preflight.go:44, 66) becomes the only
implementation.

### 2.4 DISTINCT, ORDER BY and saved arguments

- **SavedArgs state kind.** `SavedArgs` is a framework-owned per-group bag of
  argument rows: today's arena skiplist and fixed-width distinct index, without the
  aggregate-id special cases.
  - Its spec says whether the bag is distinct and which order-by keys it keeps.
  - Combine is a union or append.
  - Final receives each group's rows deduplicated and in order.
  - Spill is the executor's.
- **Aggregates that keep their arguments.** MEDIAN, PERCENTILE_CONT/DISC,
  quantileExactWeighted, GROUP_CONCAT and JSON_ARRAYAGG/OBJECTAGG become SavedArgs
  definitions whose real work is in Final.
- **DISTINCT is a wrapper, not a flag.** `Distinct(def)` is a definition with one
  SavedArgs{distinct} column. Its Final runs `def.Step` over each group's distinct
  rows into a scratch state, then runs `def.Final`. COUNT(DISTINCT) keeps its exact
  drain and spill path (distinct_spill.go) as the wrapper's specialization for
  COUNT.
- **Builtins today, made generic.** This is how builtin DISTINCT already works:
  `aggExec` saves each group's distinct arguments (`saveArg` with `isDistinct`)
  and folds them at Flush (sumavg2.go:787). The wrapper does the same without
  per-aggregate code, and the planner treats DISTINCT the same way it does now.
  Every aggregate gets DISTINCT, and a UDA uses it unchanged:
  `my_agg(DISTINCT x)` needs no UDA-specific code. It lands in phase 1, because
  the aggregates ported there (COUNT, SUM, AVG, VAR) already support DISTINCT.
- **Phase 1 runs the wrapper in the executor.** The `Distinct(def)` definition needs
  the SavedArgs state kind, which lands in phase 3. Until then `groupAggExec` keeps
  each group's distinct arguments itself and, at Flush, does the wrapper's work:
  it runs `def.Step` over the group's distinct rows into a scratch state sized to
  the chunk's groups, then `def.Final` (`flushDistinct`, groupagg.go). COUNT
  counts the saved rows. Phase 3 moves this into `Distinct(def)` unchanged in
  behavior.
- **Deleted:** `distinctHash` (distinct.go) and its refusal to merge (D8), the three
  group_concat DISTINCT mechanisms, and the `isDistinct` override on group_concat
  and json agg.

### 2.5 Window functions

- **Aggregates used as window functions** go through the same definition: running
  Step for cumulative frames, Step+Final for full partitions, and Inverse when
  sliding is declared.
- **Rank and value functions are not aggregates** (ROW_NUMBER, RANK, DENSE_RANK,
  PERCENT_RANK, CUME_DIST, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE).
  They move to a small `WindowFunc` contract in `colexec/window`. That deletes
  `singleAggInfo`, `multiAggInfo`, result.go and runtime_agg_serde.go (D8). The
  NTH_VALUE bug is fixed in a separate change first.

## 3. Registry, configuration and properties

### 3.1 Registry

```go
type AggregateFactory func(args []types.Type, cfg AggregateConfig) (*AggregateDef, error)
func RegisterAggregate(fid int32, f AggregateFactory)
```

- Builtins register in `init()`, keyed by the existing function id (fid). Ids stay
  frozen as the function-id contract requires.
- `function_id.go`'s `AggIdOf*` copies and `makeSpecialAggExec` are deleted. Planner
  and compile code reaches a definition through `function.GetAggregateDef(overloadID,
  args, cfg)`.
- Return types move from aggexec into the registered definition. That removes
  `plan/function`'s import of aggexec return-type helpers, which coupled
  registration and execution in both directions.
- The same registry entry serves UDAs: one hidden builtin aggregate `__mo_uda`,
  whose factory builds the definition from the UDA descriptor in its config
  (section 5.4). That is the only "registration" a UDA needs at run time.

### 3.2 Configuration and statistics partials

- **Configuration.** `AggregateConfig` is a typed proto message per aggregate kind:
  group_concat separator, max_len and ORDER BY; percentile fraction and direction;
  vector_matmul options; quantile level; UDA descriptor.
  - The binder produces it, instead of compile-time name switches that strip
    arguments (compile/operator.go:2111).
  - The factory decodes it once.
  - `AggregateConfigType` gains a case per kind. `constructTimeWindow`'s dropped
    config type (operator.go:1903) goes away with the switch.
- **Statistics partials.** They become `Props.StatsSeed`: a function that writes a
  statistics value (min, max or count) into a group's state through the normal
  Combine.
- **`SetExtraInformation` is deleted.**

Phase 2 implements this as follows:

- `plan.Function.agg_config` is an `AggregateConfig` message with a oneof:
  group_concat (separator, ORDER BY keys), percentile (fraction, direction,
  whether written WITHIN GROUP), quantile level, vector_matmul (topk, queries,
  options) and ewm (decay and policies). `AggregateConfigType` is gone.
- The config holds expressions, not values. A fraction or a decay can be a
  prepared parameter, a variable or a real-time expression, and
  `group_concat_max_len` and the GPU mode are session state. Compile evaluates the
  config once per execution and encodes the bytes the pipeline ships; the
  executor's `Configure([]byte)` decodes them. Plan walkers that reach
  parameters (`VisitExprTree`, the parameter rules) and expression identity
  (structural hash and equality) include the config.
- The binder resolves a call with all its arguments, then moves the config out
  (`SplitAggregateConfig`). From then on `Args` are the data arguments. Planner
  rewrites rebind a function from its name and `Args`, so the catalog resolves
  each configured aggregate from its data arguments too, to the same overload and
  return type.
- Statistics seeding is `SeedStatistics(value)` on the executor.

### 3.3 Properties instead of name rules

Each planner and compile rule in D6 that asks "is this aggregate X" either becomes a
question about a property or keeps an explicit fid check:

| Today | Becomes |
|---|---|
| `GetEmptyResultKind(aggID)` switch | `Props.EmptyResult` |
| `aggregateDependsOnInputOrder` name list | `Props.OrderSensitive` |
| `hasOrderedGroupConcat`, `hasOrderedSetPercentile`, `hasQuantileExactWeighted` (by ObjName) | `Props.SingleStage` |
| `RequiresSingleStageDistinctAgg` | Same rule as today, read from the definition (DISTINCT and not COUNT), so builtins and UDAs get the same plan. Whether a two-phase DISTINCT plan is worth adding is a separate decision |
| `FullPartitionWindowAggregate` whitelist, window dispatch by name | `Props.WindowMode` |
| `PlanGroupAggregates` AVG→SUM+COUNT sharing | AVG's definition declares that its state is SUM's state plus COUNT's state. The planner shares identical state columns between aggregates in one node, and `avgFinalFor` goes away |

Phase 2 keeps these properties in a table keyed by aggregate id
(`aggexec.TraitsOf`), not in an `AggregateDef`: the definition arrives with the
Object/SavedArgs port in phase 3, and the table moves into it then.

AVG state sharing is done in phase 2 without waiting for that. AVG's definition
keeps SUM's state, in SUM's type for every argument type, plus a count, so AVG and
SUM overflow alike. Before, AVG chose its own accumulator: int64 for INT where SUM
uses Decimal128, Decimal128 for DECIMAL(17..28) where SUM uses Decimal256, and
Decimal256 for an integer with a constant expression's precision. `finishAvg` is
AVG's one finalization, and `avgFinalFor` is gone. Since the states are the same,
a group operator may finish an AVG without DISTINCT from a SUM and a COUNT
(`PlanGroupAggregates`), and does so where that is faster: when SUM over the
argument has a count-free executor (`groupSum64`, `groupSum128`), or when the query
already has that SUM. Otherwise the AVG executor, which fills the sum and the
count in one pass, is faster; it fills a decimal sum in an int64 until the sum
overflows, as SUM's executor does. BenchmarkAvgQuery compares both for each
argument type. AVG over DECIMAL(17..28) now pays for SUM's Decimal256 state.

Rewrites that are semantically about one builtin stay. Examples are COUNT(*)
witness, MIN/MAX via statistics and `left_join_count`. They switch on **fid**, not
on ObjName, so a UDA can never be mistaken for them. CREATE AGGREGATE also refuses
builtin function names (section 5.2).

Phase 2 implements this with `plan.BuiltinFunctionID` and `plan.IsBuiltinFunction`.
They read the id from `Func.Obj` and refuse a routine call. Rules that look at an
unbound call, such as the rollup cost estimates, resolve the name once with
`function.GetAggregateFunctionIdByName` and switch on the id, so aliases (`std`,
`variance`) share one answer. Name checks that remain are the binder's, before a call
is resolved, and the switches over scalar and aggregate names together that decide
result types.

## 4. Multi-value returns in CREATE FUNCTION

This plumbing exists so that aggregates work with a multi-column state. With
`STYPE = (t1, t2, t3)`, SFUNC must hand back three new state values, and
COMBINEFUNC has the shape

```sql
combinefunc(x1 t1, x2 t2, x3 t3, y1 t1, y2 t2, y3 t3) RETURNS (t1, t2, t3)
```

where `x` and `y` are the two states being merged and the result is the merged
state. A function declared `RETURNS (t1, ..., tN)` returns N values per call, one
per state column. It is still one call per row: think of the result as one typed
tuple, a model rather than a new SQL type.

```sql
CREATE FUNCTION avg_step(s double, c bigint, x double) RETURNS (double, bigint)
LANGUAGE starlark AS
'def f(s, c, x):\n    if x == None: return (s, c)\n    return ((s or 0.0) + x, (c or 0) + 1)'
HANDLER 'f';
```

- **Grammar.** `func_return` accepts `column_type`, or a parenthesized list whose
  items are `column_type` or `ident column_type`. A name is optional, as in
  `RETURNS (sum double, cnt bigint)`.
  - Either every value is named or none is. Names are unique, compared
    case-insensitively like column names.
  - `tree.ReturnType` holds a list of `{Name, Type}`. A single type stays a
    one-element unnamed list, formatted as today.
  - A name that is also a type keyword (`date`, `text`) can make an item read two
    ways until the next token. LALR(1) can decide it: a `,` or `)` after the word
    means it was a type, and a type after it means it was a name. The parser tests
    must show no new grammar conflicts. If that fails, such names must be quoted
    with backticks.
- **Catalog.** `retType` (varchar(20)) cannot hold a list. For N > 1 it holds
  the marker `TUPLE(N)`, and the routine body holds the values: their exact
  types (oid, width, scale, charset) and names, in order (`returns` in the
  Starlark and jq bodies; `return_types`, the Arrow descriptors, and
  `return_names` in place of `return_type` in the Python body; for SQL, an
  outermost body marker `{mo_sql_udf_returns_v1:<json>}` around the existing
  policy markers). Revision rows do the same with `rettype` and the body, so
  every revision, clone and restore carries the values, names included, with no
  change, and the body of a single-value function is unchanged. There is no
  schema change, only a new value convention.
- **What the fingerprints cover.** The Starlark, jq and SQL definition
  fingerprints hash the whole body, so they cover the value types and names. The
  Python definition fingerprint and signature metadata hash the handler and
  runtime digests, the argument descriptors and the return descriptors: every
  value's type, but not `return_names`. The names live only in the revision
  body. A cached plan still sees a rename: `CREATE OR REPLACE` publishes a new
  revision, and plan-cache validation compares revisions, so the statement
  rebinds and `f(x).name` resolves against the new names. Leaving the names out
  keeps the fingerprint of every existing Python function unchanged.
- **Language contract.**

  | Language | Returns N values as |
  |---|---|
  | Starlark | a tuple or list of length N |
  | Python | a tuple (or list) of length N per row, `None` for all NULL (vectorized mode: a tuple of N arrays) |
  | jq | exactly one output, an array of length N |
  | SQL | a body `select e1, ..., eN` |

  For SQL, value k is column k of the body as a derived table, so an
  aggregate, DISTINCT, ORDER BY or LIMIT over all N values keeps its meaning;
  a body that is one row of expressions (no FROM, WHERE, GROUP BY, HAVING,
  DISTINCT, ORDER BY, LIMIT or WITH) binds `select ek`, which the planner
  inlines like a single-value body. Value k is cast to its declared type. A
  body of another shape is a bind error.
  For Python, a call of value k sends the worker every value's descriptor
  (`returns`) and k (`value_index`); the worker checks every value and returns
  value k, so the Arrow result keeps one column.
  A wrong count or a wrong value type is a runtime error that names the routine.
  NULL in any position is SQL NULL. Each value goes through the per-type readers
  and writers scalar UDFs already use (for example, finite floats).
- **Plan and execution.**
  - The bound call lists its N result types in a new repeated
    `plan.Function.return_types`.
  - A `MultiExpressionExecutor` evaluates the arguments once and asks the function
    for N result vectors, one per state column, through a new overload entry,
    `newMultiOp`.
  - Only the script UDF builtins (`__mo_starlark_udf`, `__mo_jq_udf`), the Python
    `ExternalRoutineEval` and SQL bodies implement it. A SQL body is N ordinary
    expression executors.
  - The aggregate executor writes result vector i into state column i.
- **Scope.** An N-value function is used as an aggregate's SFUNC or COMBINEFUNC,
  and through value extraction (below). Using a whole N-value call where a scalar
  is expected is a bind error: "f returns 2 values; use f(...).k to pick one".
  Comparing whole results can be added later without changing this plumbing.

### 4.1 Value extraction: `f(x).k` and `f(x).name`

`f(x).k` is value k (1-based) of an N-value call, as an ordinary scalar of type
`tk`. When the function names its values, `f(x).name` picks a value by name.
Position always works, named or not. These forms are the way to test and debug
SFUNC and COMBINEFUNC by hand:

```sql
CREATE FUNCTION avg_step(s double, c bigint, x double) RETURNS (sum double, cnt bigint) ...;
SELECT avg_step(NULL, 0, x).sum, avg_step(NULL, 0, x).2 FROM t;
```

Value names are for this syntax only. Aggregates map an SFUNC or COMBINEFUNC
result to state columns by position, and the language contract is positional
too: Starlark and Python return a tuple, jq an array.

- **Lexing.** The scanner turns `.1` into a number token when a digit follows
  the dot (scanner.go:313), so `f(x).1` arrives as a function call followed by
  the `FLOAT` token `.1`. `f(x). 1` arrives as `'.'` and an integer. The grammar
  accepts both after a function call:
  - `function_call '.' INTEGRAL`;
  - `function_call FLOAT`, when the token's text is `.` followed by
    digits only;
  - `function_call '.' ident` for a name. `.sum` lexes as `'.'` and an identifier,
    so no special case is needed. Anything else, such as `.1e3` or `.5.2`, is a syntax error.

  A number token never follows a function call in valid SQL today, so neither
  rule changes the meaning of an existing statement. The parser tests must show
  that the grammar has no new conflicts, and that `t.1`, `1.5` and
  `select f(x) .5` keep their current meaning or error.
- **AST.** A new `tree.ValueOf{Call *FuncExpr, Index int, Name string}`. Exactly
  one of Index and Name is set. It formats back as written (`f(x).k` or
  `f(x).name`), so views and `SHOW CREATE` round-trip.
- **Binding.** The call is bound as usual. Each of these is a bind error:
  - the call is not an N-value function;
  - `k` is outside `1..N`;
  - the name is unknown, or the function has no names (the error lists the names
    it does have).

  A name resolves to its position when the statement is bound. Otherwise the result is the same
  `plan.Function` with one new field, `value_index = k`, and type `tk`. To the
  rest of the planner that is a normal scalar function call: constant folding,
  pushdown and remote execution need nothing new. A SQL-body function binds
  straight to its expression `ek`.
- **Execution.** The function-call executor sees `value_index`. It calls the same
  `newMultiOp` that aggregates use, keeps vector k as its result, and frees the
  other N-1 vectors. The function is still evaluated once per row and once per
  occurrence: `f(x).1, f(x).2` calls `f` twice. That is acceptable for testing
  and debugging. Sharing one evaluation is left to common-subexpression
  elimination, if it is ever needed.
- **Names and later changes.** Value names are part of the function's
  definition fingerprint, so renaming them invalidates cached plans. A view that
  uses `f(x).sum` is stored as text and re-bound. After
  `CREATE OR REPLACE FUNCTION` renames `sum`, the view fails with the
  unknown-name error, the same way it would fail if a column it used were
  renamed.
- **Effort.** Three grammar alternatives, an optional name in the return list, one
  AST node, a binder check and a branch in the function-call executor, all on top
  of phase 4's plumbing.

### 4.2 Whole N-value results (phase 6d)

Today a whole N-value call where a scalar is expected is a bind error. Phase 6d
gives it a meaning. **A whole call `f(x)` is a row value, as `(f(x).1, ...,
f(x).N)`.** It is not a new SQL type: no column, vector or wire type holds it, and
it cannot be stored. MatrixOne already evaluates row constructors in the binder,
by rewriting them into scalar expressions. 6d reuses that.

**Where it is accepted:**

- **Comparison**, against another N-value call or a row constructor of N items:
  - `=`, `<=>`, `!=`, `<`, `<=`, `>`, `>=`. Each has the row semantics MatrixOne
    already uses for `(a, b) op (c, d)`: element-wise, lexicographic for
    ordering, and SQL NULL rules (`(1, NULL) = (1, 2)` is NULL).
  - `IN` with a list of rows or a subquery of N columns.
  - Arity must match. A mismatch is the existing "two tuples have different
    length" error.
- **Passing on, with `f(x).*`**, which spreads the N values into a list:
  - **In a select list:** N columns. Each is named by its value name, or `f.k`
    when the function has no names. The rows can then feed a derived table,
    `INSERT ... SELECT`, a view or a CTE as ordinary columns.
  - **In a function's argument list:** N arguments. Examples are
    `combine(f(x).*, g(y).*)`, and a UDF taking an SFUNC's output, which is how
    COMBINEFUNC and SFUNC are tested by hand.
  - **In a row constructor:** `(f(x).*, z)` has N+1 items.
- **Still a bind error:** anywhere else a single value is required (arithmetic,
  a scalar argument, CAST, a select-list item without `.*`, ORDER BY, GROUP BY,
  DISTINCT). The message keeps "use f(...).k to pick one" and adds "or
  f(...).* to spread it". ORDER BY, GROUP BY and DISTINCT over a whole result
  can be added later as N keys, with no new machinery.

**Binding.** The binder knows N once the function resolves. It rewrites a whole
call into the item list `f(x).1, ..., f(x).N` (`tree.ValueOf` nodes) *before*
the row-constructor code runs. Comparison, IN and argument lists then need no
new logic. `f(x).*` is a new grammar arm, `function_call '.' '*'`; the parser
tests must show no new conflicts, and that `t.*` keeps its meaning. A SQL-body
function expands straight to its expressions `e1 ... eN`, as §4.1 does for one
value.

The binder learns N by binding the call where the row appears and reuses that
binding as value 1. Where it cannot bind in place — a select list, which is
expanded before its scope is set up, and the arguments of an aggregate or a
window function, which bind in a scope of their own — it learns N with a probe
that records nothing, so there `.*` refuses arguments that hold an aggregate, a
window function, a subquery or another user-defined function (write
`f(x).1, ..., f(x).N` instead). When an `f(x).k` of the same call was already
bound in the query block (a GROUP BY key, say), N is known and the whole call
binds no probe: each `f(x).k` binds on its own and meets its group key as when
written by hand. The values of `.*` in a select list are column headings, not
aliases, so ORDER BY, GROUP BY and HAVING do not resolve value names.

**Evaluating once.** The rewrite produces N calls that differ only in
`value_index`. Evaluated as written, a script UDF would run N times per row,
and a non-deterministic one could return values from different calls. The
expression compiler therefore groups calls that have the same function,
overload and argument expressions and differ only in `value_index`, within
one expression and across the lists an operator evaluates together on a
batch: a projection's list, a filter's predicates, and a group's keys with its
aggregate arguments (a UDA's SFUNC, COMBINEFUNC and MINVFUNC lists likewise).
A group shares one evaluation of the arguments and of the call, which yields
all N vectors (`newMultiOp`, §4), kept until the next batch. When a filter
compacts the batch between predicates, the kept vectors are compacted with it.

The first request evaluates its own rows. Under short-circuit AND/OR and CASE,
a later request for rows already evaluated reuses them; a request for other
rows evaluates only the rows not yet evaluated and adds them. So a row is
evaluated at most once per batch, the picks of a row always agree, and a row
that the query would skip is never evaluated: no error can appear that would
not appear today.

Not grouped: calls whose arguments hold a volatile function (`f(rand()).1` and
`f(rand()).2` are two calls, as written); sort keys and join conditions, which
only order or match rows and output no value of the call; Python routines,
whose worker returns the one value asked for; builtin calls (one value) and
SQL-body calls (inlined expressions).

**Not in 6d:** a stored or declared row type (`CREATE TYPE`, a column of a
composite type); a whole result as a UDA's return value (FINALFUNC stays
single-valued); whole results across a remote boundary other than as their N
scalar columns. The runtime carries none of these, so nothing in this design
blocks adding them later.

**Tests:**

- parser: `.*` round trips, and no new conflicts;
- binder:
  - every accepted form and every refused form;
  - arity errors;
  - a SQL-body function;
  - names in `.*` columns;
- executor:
  - a script UDF counted to run once per row under `=`, `<`, IN and `.*`;
  - a short-circuit case (`x IS NOT NULL AND f(x) = (1, 2)`) never calls f on
    a NULL row;
  - a non-deterministic UDF yields consistent values;
- BVT `udf/multi_value_whole.sql`.

## 5. User-defined aggregates

### 5.1 Syntax and validation

```sql
-- UDFs for a two-column state
CREATE AGGREGATE my_avg (double) (
    SFUNC = avg_step, STYPE = (double, bigint),
    COMBINEFUNC = avg_combine, FINALFUNC = avg_final,
    INITCOND = (NULL, 0)
);
-- builtins only: '+' and greatest are strict, so NULL rows are skipped (below)
CREATE AGGREGATE my_sum (bigint) (SFUNC = '+', STYPE = bigint, COMBINEFUNC = '+');
CREATE AGGREGATE my_max (double) (SFUNC = greatest, STYPE = double, COMBINEFUNC = greatest);
-- mixed: UDF transitions, builtin final
CREATE AGGREGATE my_avg2 (double) (
    SFUNC = avg_step, STYPE = (double, bigint), COMBINEFUNC = avg_combine,
    FINALFUNC = '/', INITCOND = (0, 0)
);
-- no COMBINEFUNC: one stage, no spill
CREATE AGGREGATE my_last (bigint) (SFUNC = last_step, STYPE = bigint);
DROP AGGREGATE [IF EXISTS] my_avg (double);
```

With `STYPE = (s1, ..., sN)` and input types `a1..aM`, `CREATE AGGREGATE` checks
these shapes. Every `s` and `a` below is a type:

| Function | Called as | Must return | Required |
|---|---|---|---|
| SFUNC | `sfunc(s1..sN, a1..aM)` | exactly `(s1..sN)` | yes |
| COMBINEFUNC | `combinefunc(s1..sN, s1..sN)`: state x, then state y | exactly `(s1..sN)`, the merged state | no; without it the aggregate runs in one stage and cannot spill (section 5.5) |
| FINALFUNC | `finalfunc(s1..sN)` | one column `r`, which is the result type | required unless N == 1; without it the result type is `s1` |

**Which functions may be referenced.**

- A function reference is a name, written bare or as a string literal, and
  matched case-insensitively: `SFUNC = greatest` and `SFUNC = 'GREATEST'` are the
  same. It is resolved the way a SQL call `name(args...)` with those argument
  types is resolved, in the same order the binder uses today: builtins first,
  then UDFs in the aggregate's database (base_binder.go:5493). A qualified
  `db.name` always means a UDF.
- **Exactly the functions general SQL exposes.** Any function a SQL statement can
  call works, provided its types fit (below). Operators are referenced by their
  SQL symbol: `'+'`, `'-'`, `'*'`, `'/'`, `'%'`. There are no extra names, so
  `'PLUS'` is rejected as an unknown function, just as `select plus(1, 2)` is.
  Names keep their SQL meaning: `'div'` is integer division and `'/'` is real
  division.
- **Builtins.** Any user-callable builtin *scalar* function or operator may be
  referenced. Aggregates, window functions, table functions and the internal
  hidden builtins (`__mo_*`, `plan.Function_INTERNAL`) are refused. A builtin has
  one output, so it can be SFUNC or COMBINEFUNC only when N == 1. It can be
  FINALFUNC for any N.
- **UDFs** in any language: SQL, Python, Starlark or jq. With N > 1 a UDF used as
  SFUNC or COMBINEFUNC must be declared `RETURNS (s1, ..., sN)` (section 4).
- **Argument types** follow normal call resolution, including the implicit casts a
  builtin overload or a UDF overload (`ResolveUdf`'s cast cost) would get. Those
  casts become part of the bound call. **Return types must equal the state types
  exactly**, because a cast there would silently change the state. For example,
  `'+'` over `decimal(10,2)` returns a wider decimal, so the error says which type
  the function returns and that STYPE must be that type.

**INITCOND.** A literal, or a parenthesized list of N literals, each cast to its
state type when the aggregate is created. When INITCOND is absent, every column
starts NULL.

**NULL handling follows PostgreSQL's strict rules, decided per function.**

- A function is *strict* if it is a builtin with `plan.Function_STRICT` (most
  builtins and operators are), or a UDF declared `RETURNS NULL ON NULL INPUT`
  (the null policy UDFs already record).
- A non-strict SFUNC is called for every row, NULL arguments included, and handles
  NULL itself.
- A strict SFUNC:
  - Rows with any NULL aggregated argument are skipped, and the state is unchanged.
  - When the state is still NULL, the first non-skipped row's argument *becomes*
    the state, with no call. That needs N == 1, M == 1 and `a1` = `s1`. Otherwise a
    strict SFUNC needs an INITCOND with no NULL in it. This is why `my_sum` and
    `my_max` above need no INITCOND.
- A strict COMBINEFUNC is not called when one side is NULL: the other side is the
  result, because a NULL state means "no rows yet".
- A strict FINALFUNC returns NULL for a NULL state.

**Options deferred, as in the issue:** SORTOP, PARALLEL and ordered-set
aggregates. `agg(x ORDER BY y)` (section 5.6) and the moving-aggregate options
(section 5.7) came in phase 6.

### 5.2 Catalog

- **Main row.** A UDA is a row in `mo_user_defined_function`:
  - `type = 'AGGREGATE'`; the column exists, and today it is always `'FUNCTION'`;
  - `language = 'aggregate'`;
  - `args` and `arg_types` hold the inputs;
  - `retType` and `return_descriptor` hold the result.
- **Body.** The body is versioned JSON:

  ```json
  {"definition_schema_version": 1,
   "stype": [{"oid": 31}, {"oid": 23}], "initcond": [null, "0"],
   "sfunc":       {"db": "d", "name": "avg_step",    "arg_types": ["double", "bigint", "double"]},
   "combinefunc": {"db": "d", "name": "avg_combine", "arg_types": ["double", "bigint", "double", "bigint"]},
   "finalfunc":   {"builtin": "/"},
   "result": {"oid": 31}}
  ```

  An aggregate without COMBINEFUNC has no `combinefunc` key. Types are stored as
  in a multi-value function's body (oid, width, scale), and INITCOND values as
  the text of their SQL literals, cast to the state types at CREATE and at bind.
  A UDF reference stores `db`, `name` and the argument types its catalog row
  lists (its signature). A builtin reference stores only the builtin's name: its
  argument types are always the state and input types, so the name re-resolves
  to the same overload. `result` is the result type CREATE resolved; a bind that
  resolves another type fails.
- **Revisions.** These use `mo_function_revisions` as for functions. `CREATE OR
  REPLACE AGGREGATE` publishes a new revision.
- **UDF references are by (db, name, exact signature), not `function_id`.** Clone and
  restore republish functions under new ids (the clone path recomputes revision 1),
  so an id reference would need remapping in every copy path. A signature reference
  survives copies unchanged. Replacing a function's *body* changes the aggregate's
  behaviour, as in PostgreSQL, where an aggregate references the function's oid.
- **Dependencies** exist only on UDF references. Builtins cannot be dropped.
  - `DROP FUNCTION` of a function that an aggregate references is refused, and the
    error names the aggregate.
  - `CREATE OR REPLACE FUNCTION` that changes such a function's return types is
    refused.
  - Bind re-validates every signature in any case, because the catalog can still be
    changed concurrently or by restore.
- **Naming.** Within a database a name is either a function or an aggregate,
  regardless of arguments. An aggregate may not take a builtin function name.
  Scalar resolution (`ResolveUdf`) filters out `type='AGGREGATE'` rows, and
  aggregate resolution reads only those rows.
- **Copy paths include aggregates:** clone database (within and across
  accounts), account and database snapshot restore, and `SHOW FUNCTION STATUS`
  (MatrixOne has no `SHOW CREATE FUNCTION`).
  - Restore copies `mo_user_defined_function` rows wholesale. Its validation of
    restored heads includes the `aggregate` language, whose revisions use the
    in-process contract.
  - Clone rebuilds each row; a row's type follows from its language, so a cloned
    aggregate stays an AGGREGATE.
  - Clone points a reference to a UDF of the source database at the target
    database's copy, as it rewrites SQL function bodies; other references are
    kept. The clone's dependency walker reads the same references, so an
    aggregate whose UDF the clone omits is omitted too.
- **Privileges.** These reuse the function rules: creating needs the privilege
  CREATE FUNCTION needs, and calling an aggregate checks the routine-level
  `EXECUTE` privilege (object type `objectTypeFunction`, authenticate.go:2639) on
  the aggregate's row. There is no separate `GRANT ... ON AGGREGATE` object type.
  The three functions run with the aggregate's security type.

### 5.3 Resolution

Today `GetFunctionIsAggregateByName` (base_binder.go:3759) decides whether a call is
an aggregate before any catalog lookup, so a UDA would bind as a scalar UDF. The
same static predicate is used about 12 more times, in AST pre-passes before binding:
query_builder.go:9408/9430, having_binder.go:162, bind_context.go:710,
rollup_cost.go, graph_expr.go and frontend/rewrite_rule.go.

- **One probe per name per statement.** A name in a database is one kind of
  routine, so whether a call is an aggregate is a property of its name. Before the
  arguments of a call of a non-builtin name bind, the binder asks
  `IsUda(name, database)`, one catalog read, and the builder keeps the answer for
  the rest of the statement. The compiler contexts that wrap another (view
  regeneration, view schema, dependency capture) forward it, as they forward
  `ResolveViewUdf`. A cached plan does not probe again.
- **One predicate everywhere.** The AST pre-passes use
  `builder.isAggregateName(name) = builtin || isUda(name)`: the HAVING alias rules,
  the qualification of aggregate arguments (so `my_agg(a)` in HAVING is the
  projection's `my_agg(t.a)`), the pending-aggregate marker of a query block and
  the grouping-set ORDER BY rule. The ROLLUP-with-window-function rewrite has no
  builder and still uses the builtin names.
- **Not callable.** `__mo_uda` is rejected by name in SQL text, as the script
  builtins are. The grammar has no `DISTINCT` for a non-builtin name; `OVER`
  came in phase 6 (section 5.7).
- **Binding a UDA call.**
  - `BindAggFunc` casts the arguments to the input types, with the cast-cost rules
    `ResolveUdf` uses for overloads.
  - It binds the function calls (two when COMBINEFUNC is absent) as ordinary
    calls over synthetic column references. A builtin reference goes through the normal builtin function
    binding (`function.GetFunctionByName`, with its implicit casts), and so does an
    operator such as `'+'`. A UDF reference goes through the existing
    `bindFuncExprImplUdf`: a SQL body is expanded as a macro, Python becomes a
    `RoutineCall`, and Starlark and jq become hidden builtins with the body as a
    constant. No builtin-specific or language-specific aggregate code is added.
    - SFUNC over `$0..$N+M-1`, which are the state columns followed by the
      arguments.
    - COMBINEFUNC over `$0..$2N-1`, when it is given.
    - FINALFUNC over `$0..$N-1`.
  - It records plan dependencies (`recordRoutinePlanDependency`) for the aggregate's
    revision and the revision of each referenced UDF, so cached plans are
    invalidated when any of them changes. Builtin references add no dependency.
  - Each bound call also records whether it is strict (section 5.1). For a
    builtin, that is `plan.Function_STRICT` on the resolved overload. For a UDF,
    it is the null policy of the pinned revision.

### 5.4 Plan representation and remote CNs

- A UDA call is `plan.Function{Obj: EncodeOverloadID(UDA, 0), ObjName: "__mo_uda",
  Args, AggConfig: {uda: UdaConfig{definition: marshal(UdaDefinition)}}}`. The
  definition is bytes, so plan walkers do not visit its expressions: their column
  references are the aggregate's state and arguments, not columns of the query.

  ```proto
  message UdaDefinition {
    string name = 1;                      // db.name, for EXPLAIN and errors
    int64 function_id = 2;
    uint64 revision = 3;
    repeated Type state_types = 4;
    repeated Expr initcond = 5;           // one cast constant per state column
    repeated Expr sfunc = 6;              // one per state column, over state ++ args
    repeated Expr combinefunc = 7;        // optional, over state ++ state
    Expr finalfunc = 8;                   // optional, over state
    bool sfunc_strict = 9;
    bool combinefunc_strict = 10;
    bool finalfunc_strict = 11;
  }
  ```

  A multi-value UDF gives one call per value (`f(...).k`). The columns are
  `ColRef{RelPos: 0, ColPos: i}`; while binding they carry a marker, so an
  expression that reads a column of the query (a SQL body naming a column), a
  query, a parameter or a variable is an error.
- The descriptor travels inside the existing `pipeline.Aggregate.config` bytes, so
  remoterun needs no new field. A receiving CN calls the registry with the
  `__mo_uda` fid, and its factory builds the definition with no catalog access. The
  revisions are pinned by the plan, exactly as the bodies of script UDFs are.

### 5.5 How the definition runs a UDA

The group or merge group operator builds one *program* per UDA (package
`udaexec`) when it prepares, from the `UdaDefinition` in the plan. The program
holds the compiled SFUNC, COMBINEFUNC and FINALFUNC executors, and the
operator's executors of that aggregate share it; Reset readies it for the next
execution and the operator frees it. It is not the definition's `Runtime`:
scratch executors made on the same definition free their runtime.

The program's factory returns an ordinary `AggregateDef`:

- **State:** the N state columns, varlena ones first, plus a hidden BOOL column
  that marks a group *touched*. All are `InitNull`. An untouched group's state is
  the INITCOND, which the program substitutes when it loads the group, so the
  framework needs no per-column constant initializer.
- **Final:** evaluates FINALFUNC over the state columns of a chunk.
- **Combine:** evaluates COMBINEFUNC over `(dst rows, src rows)` and writes the N
  outputs back into dst. Without COMBINEFUNC, Combine is nil: merging such
  states fails with "no combine function", the planner runs the aggregate in
  one stage (traits come from `TraitsOfCall(id, config)`), and the group
  operator does not spill it; the memory budget fails the query instead.
- **Step.** Rows that reach Step may share a group, and the semantics are
  sequential per group. Let `m` be the largest number of rows any group has in
  the call.
  - `m == 1`: one SFUNC call over `(state[groups[i]], row i)` writes the new states
    back. This is the common case for high-cardinality GROUP BY.
  - `m > 1`:
    1. one SFUNC call over `(INIT, row i)` for every row, which turns each row into
       a state;
    2. an ordered pairwise reduction per group with COMBINEFUNC, merging adjacent
       states only, in ⌈log₂ m⌉ vectorized rounds (at most 13 for 8,192 rows);
    3. one COMBINEFUNC call folds each group's batch state into its stored state.

  - Strict SFUNC: rows with a NULL argument make no SFUNC call. When INITCOND is
    NULL, a row's own argument value is its state (the "first input becomes the
    state" rule). An untouched state is the identity in the reduction: no
    COMBINE call is made for it, and the other side is copied. A strict COMBINE
    keeps the left state when either side has a NULL.

  Without COMBINEFUNC, `m > 1` takes `m` rounds instead: round k makes one SFUNC
  call over `(state[g], row)` for the k-th row of every group g that has at least
  k rows in the call, and writes the new states back. That is sequential per
  group and needs no combine law, but it costs `m` calls; with one group (no
  GROUP BY) that is one call per row.

  With COMBINEFUNC, the reduction is correct when COMBINE is associative and
  agrees with SFUNC, `combine(s, sfunc(init, x)) = sfunc(s, x)`. PostgreSQL
  requires the same of a combine function for parallel aggregation, and the
  two-phase plan relies on the same law anyway. Because only adjacent states
  merge, row order within a call is preserved. Across batches and CNs the order is unspecified, as for any aggregate
  without ORDER BY.

- **Buffering.** An evaluation's cost is mostly per call (a Python call is an
  RPC), and the group operator steps 256 rows at a time. Each executor's
  runtime therefore keeps Step's rows, in the program's pool, until it has 8,192
  of them or its groups are read (`Sync`: before flush, save, and use as a merge
  source or destination). Under an allocation account, a varlena state is not
  buffered (below).
- **Varlena state** is `GrowthReserved`: `ReserveFill`/`ReserveMerge` compute
  the new states before the call, reserve their bytes, and keep them as a
  pending set that the following Step or Combine applies. Preflight may name
  groups the operator has not grown yet; they are untouched.
- **SFUNC and COMBINEFUNC** are N expressions, one per state column. Common
  subexpressions are shared, so a multi-value UDF called by all N is evaluated
  once per call.

Props for a UDA:

- `EmptyResult: Unsupported`, so the planner does not synthesize an empty-input
  value from user code; an empty input gives the INITCOND (through FINALFUNC);
- `SingleStage` and `OrderSensitive`: false with COMBINEFUNC or a call ORDER BY
  (section 5.6), true otherwise. An aggregate without COMBINEFUNC takes its rows
  in order, one at a time, so the planner keeps an ORDER BY that feeds it (as
  for GROUP_CONCAT);
- `VarlenaGrowth: Reserved` if any state column is varlena.

DISTINCT is not supported for a UDA: the grammar admits it only for builtin
names. OVER is, since phase 6 (section 5.7).

Each Step, Combine and Final call is one vectorized call: one builtin function
call, one Starlark or jq loop, or one Python RPC per buffered batch. An
aggregate built only from builtins (`my_sum` above) therefore runs at
expression-evaluation speed with no interpreter in the loop. A Python call
costs about 85 ms whatever its rows (the worker's per-call process), so a
Python UDA makes about ⌈log₂ m⌉ + 2 calls per 8,192 rows.

### 5.6 ORDER BY in a call (phase 6)

`my_agg(x, y ORDER BY k1 [ASC|DESC], k2 ...)` runs the aggregate over each
group's rows in key order.

- **Syntax.** The grammar takes an ORDER BY after the arguments of any
  unqualified call. The binder keeps it for GROUP_CONCAT and UDAs and refuses
  it on any other function ("abs takes no ORDER BY"). NULLs sort as ORDER BY
  sorts them: first ascending, last descending.
- **Binding.** The keys bind as GROUP_CONCAT's do, through the same code: an
  integer literal is an argument position (ORDER BY 1, as GROUP_CONCAT takes
  it; PostgreSQL would sort by the constant), a literal key is dropped, ENUM and
  SET sort by their stored value and RuneX as the string type it stands for.
  A key that is not an argument becomes an argument after the aggregate's own.
  `UdaConfig` records the aggregate's argument count and the keys
  (`AggregateOrderKey`, which GROUP_CONCAT's configuration now uses too).
- **Execution.** udaexec wraps the aggregate's definition in
  `aggexec.OrderedDef`: one SavedArgs column whose entries are every argument
  of each row, NULLs included (the SFUNC's strictness decides what a NULL
  does). Combine is the executor's union of rows. Final, per chunk, sorts each
  group's rows by the keys and steps them, a unit at a time, into a scratch
  state of the aggregate, then runs its Final. Rows with equal keys come in no
  particular order.
- **Properties.** A call with an ORDER BY sorts its own rows, so it is neither
  single stage nor order sensitive, whether or not the aggregate has a
  COMBINEFUNC: its partial states merge, it runs in two stages and it spills.
  It is not shared across grouping sets (as an ordered GROUP_CONCAT is not).
- **Not supported:** DISTINCT with ORDER BY (the grammar has no DISTINCT for a
  UDA), WITHIN GROUP, and an ORDER BY in a window call.

### 5.7 Window calls and moving aggregates (phase 6)

`my_agg(x) OVER (...)` runs a UDA as a window function, and the options

```sql
CREATE AGGREGATE name (args) (SFUNC = ..., STYPE = ...,
    MSFUNC = f, MINVFUNC = g, MSTYPE = t | (t1, ..., tN)
    [, MFINALFUNC = h] [, MINITCOND = v | (v1, ..., vN)])
```

give it a moving definition, which a frame whose start moves runs in O(1) a
row, as PostgreSQL's moving-aggregate mode.

- **Syntax.** The grammar takes OVER after any unqualified call; the binder
  routes it to the window binder for a UDA, and refuses it on a function that
  is not a window function ("abs is not a window function"). The moving
  options parse into `AggregateOptions.Moving`, whose MSFUNC, MSTYPE,
  MFINALFUNC and MINITCOND are its SFunc, SType, FinalFunc and InitCond, and
  MINVFUNC its InvFunc. MSFUNC, MINVFUNC and MSTYPE come together; MINITCOND
  has one literal per MSTYPE value.
- **Validation** (section 5.1's rules, with "M" names in errors). The moving
  definition has a state of its own: MSFUNC and MINVFUNC take it and the
  arguments and return it exactly; it must have the aggregate's result type
  (MFINALFUNC's, or its one state value); MSFUNC and MINVFUNC are both strict
  or both not; a strict MSFUNC needs a MINITCOND with no NULL unless the first
  argument can become the state. The catalog body keeps it as `moving`, a
  body with `invfunc`, whose functions `References` walks, so DROP FUNCTION
  refuses a function a moving definition calls ("the MINVFUNC of aggregate
  ...") and CREATE OR REPLACE FUNCTION may not change what it returns.
- **Plan.** `UdaDefinition.moving` is the bound moving definition, whose
  `invfunc` is MINVFUNC. Only a window call resolves and carries it, so a
  REPLACE of one of its functions that breaks its rules (MSFUNC and MINVFUNC
  strict alike) fails window calls of the aggregate, not the others.
- **Execution.** The window operator builds the call's `udaexec.Program`, and
  an executor from it as from a builtin's definition. A frame of the whole
  partition evaluates the aggregate once a partition (`WindowFullPartition`); a
  running frame takes its prefix snapshot path (which syncs the runtime's
  buffered rows first) or, with a COMBINEFUNC, whose merge keeps its source,
  the cumulative one; any other frame is evaluated per row. For a ROWS or RANGE frame whose start moves, an aggregate with
  a moving definition (and no ORDER BY in the call) runs that instead, on the
  sliding path builtin SUM and AVG take: `SlidingAdd` steps the entering row
  with MSFUNC, `SlidingRemove` takes the leaving one out with MINVFUNC, and
  Combine copies the frame's state to the output row's group. A strict
  MSFUNC and MINVFUNC skip a row with a NULL argument; the last row out leaves
  the MINITCOND. A MINVFUNC that returns NULL for every state value cannot take
  the row out (PostgreSQL's rule): the window starts the frame over and adds
  its rows. It does so too when a strict MINVFUNC would see a state with a NULL,
  which a strict MSFUNC left alone. MSFUNC may not return a state of all NULL,
  an error, as in PostgreSQL. Without a moving definition such a frame is
  evaluated per row.

## 6. Performance

The aggregate paths are on TPC-H's critical path (Q1, Q18 and others). These rules
apply to every phase:

- **Builtin kernels keep their fast paths.** Int64 lanes, dense direct-index sums,
  narrow decimals and run detection are moved, not rewritten. The cost added per
  batch is one indirect call per aggregate (`def.Step`), replacing today's interface
  call.
- **No per-row closures.** No per-row interface dispatch. No type switches inside row
  loops. `States` accessors resolve the chunk and row outside the loop.
- **Memory follows the operator memory rule.** UDA scratch vectors and synthetic
  batches are allocated once per executor, reused across batches, and freed on Free,
  including on cancel.
- **Gates.** Each migration phase must show no regression beyond noise. It is checked
  with focused aggexec microbenchmarks (BatchFill and BatchMerge per aggregate and
  type) and TPC-H SF50 on the fast cores, compared with the parent commit: per-query
  warm time and peak CN memory. An aggregate that TPC-H does not run is measured on
  its own, against the parent commit.

## 7. Compatibility

- **Function ids and overload ids** of builtin aggregates are unchanged. `__mo_uda`
  takes the next free id, as `__mo_starlark_udf` and `__mo_jq_udf` did.
- **Intermediate and spill formats** change freely (D9). No mixed-version obligation
  applies.
- **Catalog.** There is no DDL change. New values appear: `type='AGGREGATE'`,
  `language='aggregate'`, the `TUPLE(N)` retType marker, and list-valued return
  descriptors. Older binaries never see them, because the cluster runs one binary.
  Restore from a snapshot taken by an older version contains no such rows.
- **SQL behaviour** of every builtin aggregate is unchanged, apart from the
  NTH_VALUE bug fix, which ships separately with its own tests.

# Implementation plan

Each phase is one or more PRs. It must leave the tree green and ships with its own
tests. Phases 4 and 5 depend only on phase 1, so the UDA work can proceed in parallel
with phases 2 and 3.

**Phase 0: delete dead code and fix bugs (no new abstractions).**

- Delete:
  - the dead legacy constructors and flags (`legacyVarianceState`,
    `legacyDecimalSumState`, `legacyDecimalSumResult`,
    `...WithLegacyTextMinMax`, `newSum*LegacyStateExec`, `newSumDecimal64Exec`);
  - the retired wire trailers, the distinct wire tags, the legacy canonical keys and
    float re-canonicalization, and the commented-out debug blocks.
- Fix NTH_VALUE. Delete the single-row `Merge` (all callers move to `BatchMerge`).
  Make `aggExec.Size` real.
- Tests: the existing aggexec, group and window suites; NTH_VALUE BVT cases.
- Benefit: thousands of lines removed. Every later phase is smaller.

**Phase 1: contract, executor and registry, with the fixed-state aggregates ported.**

- Add `AggregateDef`, `States`, `groupAggExec` and the registry.
- Add the SavedArgs{distinct} state kind and the `Distinct(def)` wrapper (section
  2.4). The aggregates ported in this phase need them for DISTINCT, as they use
  `aggExec`'s saved arguments today.
- Port COUNT, the whole SUM/AVG family (one definition with selected kernels), MIN,
  MAX, ANY_VALUE, MAX_BY, BIT_*, VAR/STDDEV and avg_tw_*. For avg_tw_*, the cache
  state becomes two typed columns instead of the 16-byte CHAR packing.
- Delete their executors, their preflight sections, `makeSpecialAggExec`'s cases for
  them, and the `AggIdOf*` constants they used.
- Tests:
  - a generic conformance suite that every definition runs: Step then Final versus a
    row-at-a-time oracle; Step split over random partitions and then Combine, versus
    a single Step; save then load round trip; spill and reload; growth accounting;
    empty input; DISTINCT through the wrapper;
  - existing BVT;
  - benchmark gate (section 6).

**Phase 2: typed configuration, properties and statistics seeding.**

- Add `AggregateConfig` messages bound by the binder. Delete
  `constructAggregateConfigWithError`'s name switch and `SetExtraInformation`.
- Add `Props`. Convert the D6 sites: empty result, order sensitivity, single-stage
  gates, window mode, AVG state sharing. Convert ObjName rules for builtins to fid
  checks.
- Tests: planner tests per property, built on counterexamples (a fid that looks like
  a builtin by name but is not one; a UDA-shaped definition with each property).

**Phase 3: Object state, the remaining SavedArgs aggregates, ORDER BY, window
contract.**

- Port HLL, bitmap, approx_percentile and vector_matmul onto Object columns.
- Port median, the percentiles, quantileExactWeighted, group_concat and the json
  aggregates onto SavedArgs.
- The remaining per-executor DISTINCT (group_concat, the json aggregates, median)
  moves onto SavedArgs and `Distinct(def)`.
- Move rank and value window functions to `WindowFunc`.
- Delete `distinctHash`, runtime_agg_*.go and result.go, along with the remaining
  executors and `aggExec` itself.
- Tests: conformance suite; group_concat and percentile spill BVT; DISTINCT in two
  phases for every aggregate; benchmark gate.

**Phase 4: multi-value returns, `RETURNS (t1, ..., tN)`, in CREATE FUNCTION.**

- Grammar, `tree.ReturnType`, catalog convention, fingerprint, `plan.Function`
  `return_types`, `MultiExpressionExecutor`, and `newMultiOp` for Starlark, jq,
  Python and SQL. A bind error in scalar context.
- Optional value names in `RETURNS (...)`, and value extraction `f(x).k` and
  `f(x).name` (section 4.1), including the grammar-conflict check and view
  round-trip.
- Clone, snapshot and restore of multi-value functions.
- Tests: per language, arity and type mismatch, NULL positions; parser round trip;
  `f(x).k` for each language, `k` out of range, `.k` on a single-value function,
  `.k` in WHERE, GROUP BY and a view; lexer cases (`f(x).1`, `f(x). 1`,
  `f(x).1e3`); named values: `.name` with case differences, an unknown name, a
  name on an unnamed function, mixed named and unnamed items (refused), duplicate
  names (refused), type-keyword names (`date date`), a view broken by a rename;
  BVT.

**Phase 5: CREATE/DROP AGGREGATE.**

- Grammar and AST, frontend DDL, catalog rows and revisions, dependency checks on
  DROP and REPLACE FUNCTION, the naming rules.
- `ResolveAggregates` and the statement-level predicate.
- `BindAggFunc` for UDAs, `plan.UdaDefinition`, the `__mo_uda` registry factory, and
  the Step adapter. DISTINCT comes from the phase 1 wrapper.
- SHOW, clone, snapshot and restore.
- Tests:
  - unit tests of the Step adapter against a row-at-a-time oracle, with skewed group
    distributions (m = 1, m = batch, mixed);
  - strict rules against PostgreSQL's documented behaviour: NULL rows skipped,
    first input becomes the state, strict COMBINE with NULL states, a strict
    SFUNC with N > 1 and no INITCOND refused;
  - without COMBINEFUNC: the Step rounds against the oracle with m = 1, m = batch
    and mixed; the plan is single-stage on a multi-CN launch (no partial/merge
    pair); crossing a small memory budget fails the query with the cannot-spill
    out-of-memory error and writes no spill file, while the same query with a
    COMBINEFUNC spills and succeeds;
  - builtin references: operators by symbol (`'+'`), `'PLUS'` rejected as
    unknown, named builtins bare and quoted in any letter case (`greatest`,
    `'GREATEST'`), `'div'` meaning integer division, implicit argument casts,
    return-type mismatch (decimal `+`), a refused aggregate, window or internal
    builtin, a builtin as FINALFUNC for N > 1, a UDF shadowed by a builtin name,
    and `db.name` forcing the UDF;
  - BVT per function language, and for builtin-only and mixed aggregates, covering
    GROUP BY, no GROUP BY, DISTINCT, two-phase
    on a multi-CN launch, spill under a small memory budget, a window aggregate,
    cancel during a long SFUNC, plan-cache invalidation on CREATE OR REPLACE
    FUNCTION, and DROP FUNCTION refusal.

**Phase 6.** `agg(x ORDER BY y)` for UDAs on SavedArgs (6a, section 5.6).
UDA window calls and MSFUNC/MINVFUNC (6b, section 5.7). Partial states as batch columns (6c, section 2.2). Whole
N-value results in general SQL: comparison, passing them on (6d).

# Drawbacks

- Phases 1 and 3 rewrite code on hot paths with long histories. The conformance suite
  and benchmark gates are what keep that safe. Each port must delete the old
  executor in the same PR, so the tree never carries two implementations of one
  aggregate.
- A UDA's per-batch cost is several user-code calls (SFUNC plus up to ⌈log₂ m⌉+1
  COMBINE rounds when groups repeat within a batch). That is still vectorized, and
  far cheaper than row-at-a-time invocation.
- An aggregate without COMBINEFUNC runs in one stage on one worker, takes up to
  `m` SFUNC calls per batch, and fails a query that would need to spill. Users who
  care about scale must supply a COMBINEFUNC; the cannot-spill error says so.

# Rationale / Alternatives

- **A separate UDA executor beside today's executors.** This is the smallest change,
  but it adds a 30th executor with its own spill, wire and preflight, and it leaves
  every D6 rule wrong for UDAs. It is rejected by the requirement that UDAs use the
  builtin framework.
- **Row-at-a-time SFUNC.** This is simple and exact without the combine law, but it
  needs one language call per row. When COMBINEFUNC is given, the combine law is
  required anyway for two-phase plans and spill, so the vectorized adapter costs
  nothing in generality.
- **Per-group rounds (the k-th row of every group in round k).** This is exact
  without the combine law. It needs m SFUNC calls per batch, and m = 8,192 with no
  GROUP BY. It is used only for an aggregate without COMBINEFUNC, where the
  pairwise reduction is not available.
- **Requiring COMBINEFUNC.** This keeps every UDA two-phase and spillable, but it
  rejects aggregates that PostgreSQL accepts, including ones whose state has no
  natural merge. Accepting them single-stage and failing on spill is the smaller
  restriction.
- **Allowing only UDFs as transition functions.** This is simpler to specify, but
  it forces users to wrap `+` or `greatest` in a UDF, which is slower and adds
  catalog dependencies. Binding references as ordinary calls makes builtins free.
- **Ignoring strictness (every SFUNC sees every row).** Builtins return NULL on
  NULL input, so one NULL row would make a builtin-based state NULL for the rest
  of the group. PostgreSQL's strict rules fix that, and both builtins (`STRICT`
  class) and UDFs (null policy) already carry the needed flag.
- **Referencing functions by `function_id`.** This is PostgreSQL's choice (oid). It
  breaks under clone and restore, which re-key functions.
- **Carrying the UDA by catalog id and resolving on each CN.** This needs catalog
  access in executors, and revisions could differ between CNs. Carrying the bound
  expressions in the plan matches how script UDFs already travel.

# Unresolved Questions

None at present.

# Resolved Questions

- **Function references** are bare names or string literals, matched
  case-insensitively. They resolve to exactly the functions general SQL exposes,
  provided the types fit: `SFUNC = '+'` and `SFUNC = 'GREATEST'` work, and
  `SFUNC = 'PLUS'` is rejected because SQL has no `plus` function (section 5.1).

- **DISTINCT for UDAs** is handled by the framework, the same way DISTINCT is
  handled for builtin aggregates today (section 2.4). It ships with phase 5.
- **Privileges.** The routine-level `EXECUTE` privilege is enough for now. There is
  no separate aggregate object type (section 5.2).
