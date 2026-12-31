# Early runtime-filter domains

Owner: #30844; implementation: replacement of #32098; series: #32379 / #30838.
Status: implementation scope and completed-cardinality admission amendment approved
by the requester on 2026-11-09 ("approve. go on").
Risk: R3, planner/compiler/reader ownership, synchronization and hot-path work.
This design is independent of dictionary vectors and cache PR #32093.

## Problem and invariant

The retained SF100 Q9 execution emits 600,037,902 LINEITEM rows into a two-key
join. The existing #32098 candidate admits only one-key local joins and tests
membership after scan output is constructed. Its independent benchmarks do not
demonstrate a useful Q9 gain. Historical instruction and CPU measurements are
motivation, not acceptance of current main or this replacement.

An optional domain may reject a row only when its key cannot occur in a
successful exact join. It must be a complete superset of the required build-key
projection at the same statement snapshot. The exact join and all its equality
conditions remain authoritative. A partial build, missing producer, malformed
binding, budget refusal, spill or failed optional construction cannot prove
absence. Genuine query errors and cancellation retain their original outcome.

The first implementation supports read-only, uncorrelated, unshared single-step
SELECT trees, plain same-type int16/int32/int64/uint16/uint32/uint64 keys, ordinary
equality and INNER joins. It preserves join order, estimates, physical placement
and the runtime-filter disable hint. It does not force single-CN execution.
Prepared, multi-CN, volatile/error-sensitive paths, outer/anti/null-safe joins,
limits and other unproven boundaries stay on ordinary execution.

Precedent is DuckDB 1.5.6's pinned
[join-filter pushdown](https://github.com/duckdb/duckdb/blob/069cc9f9b5be802405797faecc284961b07c70ef/src/optimizer/join_filter_pushdown_optimizer.cpp).
Its optional filter is not a replacement for SQL equality. MO additionally needs
explicit complete-worker and colocated-delivery proofs for its pipeline scopes.

## Logical proof and plan annotation

Analyze the optimized, finalized query using structural column lineage. Reuse the existing
deep-runtime-filter tree and truncation-safety checks. Track equality lineage by
binding identity, never by table/column spelling. Start with a selective build
domain already produced for an equijoin. An ancestor INNER join may apply a
single component of a composite key as a necessary condition when lineage proves
it. Filters and direct column projections are transparent only where the existing
safety checks prove that skipping input cannot suppress observable errors.

For Q9, filtered PART.p_partkey is a necessary domain for both PARTSUPP.ps_partkey
and LINEITEM.l_partkey. The former feeds the PART join; the latter also feeds the
ancestor composite supplier/part join. A domain from filtered PART is allowed to
contain keys later removed by other build-side joins: extra keys cause false
positives, not false negatives. No SQL-specific names or values enter the rule.

Store candidate domains in a new optional Query annotation, separate from
RuntimeFilterProbeList/BuildList readiness messages. Each descriptor identifies
the originating join, source scan and source column, immutable integer key type,
and target scan/column pairs and known probe NDV cost hints. NDV affects profitability,
never the equality proof. Column identities use the finalized scan schema,
not a pre-remap expression slot. Include descriptors in deep-copy contracts.
Recompute/revalidate endpoints before physical binding; missing or changed nodes
disable a candidate before physical execution.

Older readers ignore this annotation and therefore create no new wait. Old plans
without it use ordinary execution. This is not a new runtime RPC message or a
dictionary wire format. Compilation removes unsupported annotations before scope
serialization; local pointer bindings never cross a CN.

Annotations are optimization hints, not authority: compilation rederives the
key/type/lineage and dependency proof from the current plan. Invalid or stale
annotations disable the optimization. Handles and reservations belong to one
statement generation and cannot be shared across tenants, snapshots or sessions.

## Delivery and readiness

Compile binds a candidate only after actual scopes and placement exist. Verify
one statement generation/message board, complete actual source-worker identities,
colocated scan consumers, and an acyclic start/wait graph. The producer must be
independent of every scan waiting for its domain and started concurrently before
those waits. Reuse existing topology enumeration rather than inferring producer
count from probe fanout. A safe logical equality is insufficient without this
physical proof.

Keep the existing shuffle readiness and HashJoin join-map contracts. Optional
membership has its own completion; it does not replace a dependency notification
or add a wait for unrelated/large hash builds. If natural readiness cannot be
proven, disable the candidate. Do not add a global barrier or polling timer.

For a scan-sourced domain, TableScan collects keys after its ordinary filters
have accepted rows and owns completion. Require that source to have no incoming
runtime-filter wait or prerequisite probe. This makes filtered dimension keys
available before unrelated large build/probe work finishes. For a join-sourced
domain, each HashBuild worker adds keys from its input batches and completes
its part when its input ends.

Bind completed membership to TableScan before its first batch. PR1 applies it to
eager scan output before shuffle/routing. Existing static/residual predicates
continue to execute with their established error and NULL semantics. Later reader
integration uses ReaderFilterRequest/ReadWithFilter; it is a separate enabling PR.

A [scan shared by paired EXISTS tests](paired-exists-scan.md) needs every
visible row to establish which values occur under a key. A runtime filter
from another join may reject a candidate that still matters to both tests.
The shared scan applies that filter only after the group is complete.

### Projecting a prefix test before a local shuffle

In TPC-H Q14 the only use of the part type above the join is
`SUM(CASE WHEN p_type LIKE 'PROMO%' THEN ... ELSE ... END)`. The probe
scan can evaluate the predicate after applying the join's build-key filter.
The shuffle and join then carry a nullable boolean. The join still emits
every match, including duplicates. The aggregate keeps the original
`CASE`, its treatment of NULL and all decimal arithmetic.

[The compiler](../../pkg/sql/compile/local_runtime_filter_domain.go) makes
this choice after scheduling. A logical filter alone gives no assurance
that the workers can install it. A direct, single-step SELECT needs one
local CN, a message board and one valid join-build domain targeting the
probe scan of a shuffled inner equijoin. A distributed shuffle or a
prepared plan keeps the string. The compiler copies the scan, join and
aggregate for this compilation and rechecks the domain. The copies share
the original analysis counters. A retry starts from the original plan.

[The projection rule](../../pkg/sql/plan/probe_prefix.go) checks that the
string has a single use at each step, including hidden references. It
accepts the evaluator's `general_ci` VARCHAR prefix path with a nonempty
ASCII literal prefix, one trailing `%` and no other wildcard or escape.
This matters because a row that fails the join can still reach the
projection. Evaluating the prefix on such a row cannot introduce a
data-dependent error.

The rule estimates surviving probe rows from the build cardinality and
probe key distinct count. It moves the test only if that estimate fits
within the estimated join output. If the runtime filter passes every
row through, the scan can evaluate more prefixes than expected. The exact
join still decides which rows contribute to the sum.

In the single-CN SF100 comparison for [#36924](https://github.com/matrixorigin/matrixone/pull/36924),
Q14 shuffle output fell from 339.41 to 172.58 MiB and mean elapsed time
from 367.11 to 301.03 ms across four paired starts. Those savings depend
on placement and filter selectivity.

## One domain, one physical filter

Each execution generation owns one split-block Bloom filter (`BlockedFilter`)
per domain. All producers share the same blocks. The filter starts with at
least 10 bits per expected key, targeting about 1% false positives.

Scan-sourced domains use a 10% threshold for the ratio of source rows to
probe NDV. A bounded filtered source may qualify even when its estimate
exceeds 10% because each target can check the completed source's actual PK
row count. Join-sourced domains use `JoinBuildDomainMaxPass`. Unknown or
invalid probe NDV uses PASS.
If the observed source count already fails every target's ratio, stop optional
construction and publish PASS early, restoring ordinary scan overlap. Partial
counts never authorize membership rejection or an empty-domain result.

Before allocating the filter, reserve its backing memory, coordinator state
and bounded build and probe scratch within the execution budget and the 64 MiB
query cap. Underestimating cardinality can reduce effectiveness but must never
cause false negatives.
The [bitmap for ordered join keys](#testing-ordered-join-keys-against-a-bitmap)
is the one allocation outside this cap and has its own limit.

### Concurrent Bloom filter construction

A single producer writes directly with `BlockedFilter.AddVector`. Multiple
producers can add keys concurrently under the domain read lock
([#34380](https://github.com/matrixorigin/matrixone/pull/34380)). They share
64 stripe locks over contiguous ranges of blocks. Filters with fewer than
64 blocks use one stripe per block. Even a short batch can touch most
stripes. Flushing at each batch boundary would repeatedly take the same
locks for a few keys at a time.

Since [#36327](https://github.com/matrixorigin/matrixone/pull/36327), each
concurrent producer buffers hashes of non-NULL keys across batches in its
existing 128 KiB of private scratch. Each stripe has one 64-bit count and
room for 255 hashes. When a buffer fills, the producer takes just that
stripe's lock, sets the bits for all 255 hashes and clears the count. The
scratch retains no input vectors. Each producer checks cancellation before
adding a vector and releases the domain read lock before downstream work.

`LocalDomainSource.Complete(false)` takes the domain write lock, excluding
adds and `Close`. While the domain is active, it flushes the producer's
remaining hashes before counting that producer as finished. Only the last
producer can shrink the filter in place, check profitability including false
positives and publish membership. Shrinking keeps the original allocation.
An incomplete producer calls `Complete(true)` to switch the domain to PASS.
Producers discard pending hashes on PASS or after close. Repeated completion
does no work.

### Sizing a small, selective Bloom filter

At ten bits per key, about 1% of absent keys can pass the Bloom filter.
When the build covers less than 0.5% of the estimated distinct probe
keys, false positives can outnumber true matches. Each extra candidate
can cost the reader a row copy and the join another lookup.

[PR #36945](https://github.com/matrixorigin/matrixone/pull/36945) lets
the last producer retain more active blocks in this case. The build must
have at most 65,536 rows and no planned bitmap trial. For sizing only,
`LocalDomain.fitBloom` adds a quarter of the observed row count, rounded
down, to the argument of `Shrink`. This targets 12.5 bits per key
when the existing allocation permits it. The profitability check still
uses the actual build count and the resulting false-positive rate.

Block counts round up to powers of two. The larger target may round to
the same size, as in TPC-H Q17, where both 20,031 and 25,038 fit in
32 KiB. When the target crosses a boundary, the filter can retain twice
as many active blocks, up to 128 KiB. Probes can touch more cache lines.
The backing array and peak reservation stay unchanged.
`TestLocalDomainSelectiveFilterFit` covers the thresholds, bitmap trials
and the original allocation limit.

In the single-CN SF100 comparison, Q19 was the only query with a change
in active bytes. Its 48,185 build keys used 128 KiB instead of 64 KiB.
Of 600,037,902 probes, 1,606,166 passed, down from 6,621,171. The exact
join still checks every candidate. Mean Q19 time across four paired
starts fell from 257.35 to 228.92 ms.

### Probing repeated join keys

On the Bloom path, `LocalDomainProbe.Test` calls
`BlockedFilter.TestFixedVectorInto` for integer join keys. A zero in the
output mask means the key is absent or NULL. A one means the key may
match. A constant vector needs at most one probe for all its rows.

Ordered scans often contain long runs of equal keys. Within each chunk,
the probe keeps one key per run, hashes it as it checks the filter and
copies the answer to every row in the run. If more than half the rows
start a run, the probe checks the rest of the vector directly. This
avoids repeating the extra passes when adjacent keys rarely match.

Since [#36496](https://github.com/matrixorigin/matrixone/pull/36496), the
probe also checks short inputs directly when there are fewer than eight
physical keys without SIMD or fewer than 16 with SIMD. For batches that
use runs, up to 64 keys need only 64 slots for keys, run numbers and
answers. This reduces the amount of memory cleared on entry. The full
stack frame is still reserved. Larger batches reuse 1,024 slots across
chunks, including the final partial chunk.

On ARM64 with SIMD, the probe copies answers back 16 rows at a time.
Run numbers start at zero and advance by at most one per row. The first
run number in a group cannot exceed the first row's index in the chunk,
so a 16-byte read from that position fits in the full answer array.
Subtracting the first run number modulo 256 gives offsets from 0 to 15
even across a byte boundary. The scalar loop handles any remaining rows.

### Probing four integer keys at a time on ARM64

With Go 1.27 SIMD on ARM64, the blocked Bloom probe checks four keys
at a time when a call contains at least 40 keys
([#37104](https://github.com/matrixorigin/matrixone/pull/37104)).
The count is taken after run compaction or after gathering selected
rows. For example, a selection of 257 rows sends 256 keys to the first
call and one to the second. Short calls and the last one to three keys
of a longer call use the single-key loop.

Each key still selects its own block. Three pairwise unsigned maximum
instructions reduce the missing bits to one 32-bit word per key in input
order. A zero word means all required bits were present. Testing for
zero before narrowing the answers to bytes ensures that a missing bit
at position 31 still rejects the key.

The gain depends on the workload. With ten workers continuously probing
one 32 MiB filter, captured Q9 keys took 16.68 ns per row, up from
11.80 ns. In a separate SF100 comparison with four concurrent Q9
sessions on ten cores, mean query latency fell from 6,293 to 6,139 ms
across six paired server starts.

### Sharing an exact bitmap between a scan and its join

In TPC-H Q3, the customer join only asks whether an order belongs to a
customer in the selected segment. A Bloom hit can be a false positive.
An exact bitmap answers the question with one bit per key in the build
range. [PR #37108](https://github.com/matrixorigin/matrixone/pull/37108)
lets the scan and join share that bitmap and skip the customer hash table.

[The compiler](../../pkg/sql/compile/local_runtime_filter_domain.go)
requires one local build source and checks
[every join that consumes its map](../../pkg/sql/colexec/hashjoin/exact_key_set.go).
Each must compare two integer columns of the same type for equality,
return only probe columns and have no other join condition. For an
inner join, `HashOnPK` guarantees at most one match per probe row. A left
semi join needs only existence but uses the same uniqueness check. Shuffle,
separate runtime filters and adjacent joins that can share lookup
iterators keep the ordinary build.

At the end of input, a candidate build finishes copying keys before
releasing the scan. Under the domain lock,
[`TryExactKeySet`](../../pkg/sql/colexec/runtimefilter/exact_key_set.go)
checks the non-NULL count against the domain and measures the key range
before writing any bitmap bits. It visits batches from both ends so an
outlier in the last batch can rule out the bitmap early. An empty set, a
count mismatch or a range that fails `bitmapFits` leaves the ordinary
build available. Spill, budget refusal and a live scan fallback also
prevent replacement.

The builder fills the bitmap in the reserved Bloom storage. Only after
the last write does it mark the bitmap ready. `Complete` then wakes the
scan workers. A failed fill wakes them with PASS and propagates the
failure. The domain and join map hold separate references to the same
immutable bitmap. The scan can stop filtering at any batch, so the join
tests every incoming key. NULL never matches. Two orders for the same
matching customer still produce two rows.

`Join Key Bitmap` in verbose EXPLAIN marks a candidate. In
`EXPLAIN PHYPLAN ANALYZE`, `HashBuildExactKeySet` counts builds that
skipped the hash table. Across four paired starts on one CN at SF100,
mean Q3 time fell from 667.52 to 568.39 ms, saving 99.13 ms (14.85%).

### Testing ordered join keys against a bitmap

A Bloom filter spreads neighboring keys over all its blocks, up to 32 MiB,
even when the scan reads the keys in order. In a bitmap, neighboring keys
share cache lines. Since
[#37173](https://github.com/matrixorigin/matrixone/pull/37173)
(commit `28f813fac7`), one domain per query can build an exact bitmap in
addition to its complete Bloom filter. Unlike the
[bitmap shared with the join](#sharing-an-exact-bitmap-between-a-scan-and-its-join),
it only filters the scan. The hash table is still built and the join still
checks every match.

**Planning.** After binding the ordinary domains,
[`planOrderedBitmap`](../../pkg/sql/compile/local_runtime_filter_domain.go)
picks the domain with the largest estimated gain. A candidate needs all of
these:

- ARM64, and a direct, unprepared SELECT placed on one CN.
- An INNER join on one non-negative BIGINT key that leads the sort order of
  both the probe table and the table supplying the build key. The build side
  is itself a join, and build and scan each have at least two workers.
- One target scan with this domain as its only filter. No other bitmap may
  be planned for the domain.
- A scan that runs to the end and is expected to keep more than a third of
  its rows after its own filters.
- Range-shuffle statistics for the build key. The sampled minimum and
  maximum, rounded outward, set the bitmap's range.

[`OrderedBitmapCost`](../../pkg/sql/colexec/runtimefilter/local_domain_ordered.go)
weighs the estimated probe saving against clearing and filling the bitmap.
It also derives the number of build rows at which the gain is used up.

**Admission.** `PrepareOrderedBitmap` allocates and clears the bitmap before
any pipeline starts. The charge, including metadata, is at most 80 MiB. That
covers a range of about 640 million key values. It comes on top of the
64 MiB cap for ordinary domains, so the worst case is 144 MiB per query.

[`ReserveOptionalMemory`](../../pkg/vm/process/execution_resource_budget.go)
requires room for the charge plus a margin of 64 MiB and a second charge.
The query budget must have that much left. The CN budget and the measured
free memory must also cover the margins of other admitted bitmaps. All
limits are checked against one memory sample under the budget lock. If a
configured free-memory measurement is unavailable, the bitmap is refused.
Only other bitmaps see the margin: ordinary requests can still use it.

**Build and fallback.** Producers add every batch to the Bloom filter and
set bitmap bits with atomic ORs. The bitmap is discarded if a batch contains
NULLs or is constant, a key falls outside the range, or the build reaches
the row limit. Stale statistics can therefore cost the optimization but not
a match. The last producer publishes the bitmap together with the Bloom
filter. A refused or discarded bitmap leaves the Bloom filter in use, and
PASS for the domain also drops the bitmap.

**Probe.** The scan uses the bitmap for a flat, non-NULL batch of at least
1,024 rows from a sorted block whose first and last keys differ by at most
eight times the row count. Each key is range checked. All other batches,
including rows already selected by an earlier predicate, use the Bloom
filter.

**Results.** TPC-H SF100 on Linux ARM64, warm data, one CN and ten cores,
four paired starts with ten runs each:

| Query | Before (ms) | After (ms) | Change (ms) | 95% interval (ms) | Change |
|---|---:|---:|---:|---:|---:|
| Q3 | 546.2 | 402.0 | -144.2 | -151.9 to -136.5 | -26.4% |
| Q5 | 502.5 | 423.5 | -79.0 | -95.8 to -62.2 | -15.7% |
| Q9 | 1,637.1 | 1,536.9 | -100.2 | -113.5 to -86.8 | -6.1% |

Each of the three charged 75.5 MB and spent 11.6 to 14.2 ms clearing the
bitmap, which the times include. The six control queries did not use it.
Their changes ranged from -11.9 to +4.0 ms. With admission forced to refuse
the bitmap, Q3 took 546.4 ms against 552.3 ms before the change.

**Limits.** Block order and density are known only during the scan. If no
block qualifies, the query pays for clearing and filling without a gain.
Ordinary work can also use up the margin after admission and still come
under memory pressure.

`EXPLAIN PHYPLAN ANALYZE` shows `RuntimeDomainOrderedRefused` when admission
fails. Otherwise it shows `RuntimeDomainOrderedBytes`, `ClearNs`, `FillNs`,
`WaitNs` or `NoWait`, and `Ready` with the same prefix. `Ready` means that
the bitmap was published, not that any batch used it.

### Domain state transitions

| State | Event | Result |
|---|---|---|
| candidate | topology/admission fails | disabled; ordinary execution |
| admitted | first valid preparation | allocate once and register actual workers |
| building | producer adds keys | bounded writes; not visible to probes |
| building | all workers finish and flush | publish complete membership, prove emptiness or use PASS if unprofitable |
| building | optional refusal/spill/unsupported state | PASS; release after workers stop |
| any live state | real build error/cancel | propagate primary outcome and unblock consumers |
| sealed/PASS/failed | scopes stop/reset | close generation, free filter/scratch/reservation once |

DROP requires complete successful evidence of no joinable keys. Duplicate
completion is idempotent; inconsistent identities are errors. Compile owns final
cleanup after builders and consumers stop, before closing allocation accounts.
Close/cancel notification must not depend on a blocked producer or consumer.

## Diagnostics and cost model

HashBuild and TableScan each add the final flush time returned by `Complete`
to the producer's `RuntimeDomainBuildElapsedNs` exactly once. Domain build
time sums the producers' add and flush times, including stripe lock waits,
and the final shrink and profitability check. Concurrent work can make this
sum exceed wall time.

Retain per-domain admission/rejection reason, estimated/actual build rows, producer
completion, construction time and bytes, rows tested/rejected, and downstream
shuffle/probe rows. Render these in the native diagnostics actually collected by
the harness; storing an unrendered ExtraStat is insufficient. Counters add per
batch, not atomics per row. Do not log keys or high-cardinality values.

Construction is O(build rows), membership O(probe rows times hashes), with one
shared filter plus bounded scratch. Expected benefit is fewer payload rows copied,
shuffled and probed. Key scanning and block decompression may remain unchanged.
No scan-byte or speedup claim follows merely from rejecting rows.

## Alternatives and delivery

The status quo is cheap but retains the measured excess work. The old optional
shuffle-only filter is safe within its envelope but acts too late and misses
composite/reused cases. Broadcasting exact IN keys is cardinality-limited; a
partition-local filter is unsafe before routing without a separate partition
proof. The selected complete-domain scan binding provides a necessary predicate
without a join-order rewrite or cross-CN fan-in protocol. Remove the superseded
shuffle-only producer/consumer hook in #32098 rather than running both.

Deterministic UTs cover lineage, duplicate/NULL/empty domains, extra composite
conditions, aliasing, unsupported predicates, worker identities, partial build,
spill, budget refusal, cancellation and reset. Tiny SQL/BVT oracles compare the
unchanged query with an optimization-disabled control; native work diagnostics
prove actual scan delivery separately from correctness.

Q9 is the predeclared primary workload. Require attributable row/work reduction
and a negative upper 95% paired wall-time bound at SF10 and SF100 memory profiles.
All 22 queries and Total must meet the agreed regression gate in memory and disk
profiles. Cold full suites are excluded; five independent process pairs; identical
settings; Holm query checks with raw intervals published; separate Total check;
no SF100 spills. Benchmark scripts execute/drain and collect resources, never
verify datasets or reference results. No current speedup is claimed.

The original design covered single-CN binding, same-type integer domains,
one shared filter with serialized construction and ordinary fallback. The
concurrent build described above supersedes that serialization. Logical join
rewrites and cache policy changes remain out of scope. A material deviation
requires review of the affected design before implementation/delivery.

## Admission amendment review

The live SF10 Q9 plan estimates filtered PART at 400,000 / 2,000,000 rows
(20%), so the former estimate-only 10% gate prevented activation. The requester
approved using completed source cardinality while retaining the 10% NDV ratio,
64 MiB query cap, unchanged estimates/placement and the full Q9/all22 acceptance
protocol. Single-column PK source rows conservatively bound distinct build keys.
Each probe checks actual completed rows against its own known finite NDV; an
unprofitable or invalid target uses PASS. Early PASS is allowed when every
target is already unprofitable; it never establishes absence. Source workers
still execute ordinary query work and propagate their errors.

Design review: PASS before implementation of the amendment. The source remains
independent, partial membership remains invisible, memory geometry is unchanged,
and final gain/regression evidence is still required. Capture estimate/observed
rows, filter bytes, completion and per-target PASS reasons in physical stats.

## Eager-stage profitability envelope

Earlier eager-domain revisions showed a confirmed Q9 gain alongside a confirmed
Q10 regression. Q10 already performs selective return-flag filtering in the scan;
post-filter membership cannot eliminate that string-comparison work and adds
source construction/synchronization. A bounded coalescing experiment reduced
native calls but still failed the unchanged end-to-end gate; its buffering is
removed and the failed evidence is retained.

This eager-scan stage admits only targets without existing row, block or runtime
scan filters. Existing filtered reader paths keep ordinary execution and overlap.
The separately planned reader integration can compose membership before their
predicates/payload construction. This is a structural consumer-cost boundary,
with no query/table-specific names and no acceptance-rule change. Single-source
geometry, complete-domain correctness, memory cap, estimates and join placement
are unchanged. Refinement review: PASS before this narrower admission is enabled.
