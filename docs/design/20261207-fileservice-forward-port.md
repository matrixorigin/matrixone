# Forward-port FileService contracts from 4.2-dev

Tracking: #32985, source PR #33675. Target baseline `9c9b7200af5fffcc2b7b0f5d613dbb75fb1e38aa`.
Reviewed release precedent: [`reuse-cache-admission.md` at `88f1d9642cc`](https://github.com/matrixorigin/matrixone/blob/88f1d9642ccce83b5c283151d69e37f20c767621/docs/design/reuse-cache-admission.md), accepted in #33675. This document is the **main-specific integration proposal**, scope accepted for full non-release-specific forward-port; implementation review remains required. The implementation is a series of independent PRs, not a reverse cherry-pick of the release squash.

## Problem and scope

Main already owns S3-FIFO, non-evicting late-scan admission, jemalloc arenas, index-file caching, per-table prefetch feedback, statement pin admission, storage range leases, and RSS-pressure recovery. Preserve these mechanisms. Do not import the release's mmap or RPC-generation compatibility work. Shared ANALYZE / plan-cache review fixes form a separate closure, compared against main #33093.

Main still keys a decoded value by path, offset and physical size alone. It declares that a conversion can suppress raw destinations, and uses separate codec/validator metadata for scoped sharing. `LocalFS.Replace` and mutators can change an object's bytes, while an earlier read can subsequently publish its result. File locality and backend rate are also different boundaries, not one process-wide property. The release's later review established contracts and regression tests for these cases; main-specific reproduction and evidence are required before claiming a fix there.

The first independent maintenance slice ports create-only local publication and directory FD ownership, per-cache download/range cost estimation, and the bounded sparse planner for ordered buffered vectors. It preserves main's 2–4-entry fast path, HDFS envelope, mixed destination behavior and index-file cache. It neither changes the wire format nor claims to finish the following cross-owner work.

## B. Explicit value identity and generation-safe publication

### Invariants

* A cache hit or an in-flight decode must identify the representation, not merely the source extent: identity is canonical object name, physical offset and size, plus a stable format including conversion parameters and validation contract. A converter without a reusable format still executes; its value is never published, advertised or shared. Raw physical bytes and validated/decompressed data cannot satisfy one another's destinations.
* Every fill or borrowed decode belongs to exactly one source generation. A delete or completed replacement retires prior generations before returning. No old fill may become newly visible afterward. A read already holding its immutable result can finish/release it without waiting for the mutator. A cache miss or admission rejection is not a storage failure.
* Warm resident reads need no new registry or generation allocation. No change to actual allocator backing charge, admission/eviction policy, pressure cancellation, pin budget, or reference ownership.

### Owner and state transitions

Use a named constructor descriptor (format, decode, optional peer validator) rather than independent codec and function-pointer guesses. ObjectIO creates descriptors for canonical column validation, decompressed raw extent, and scoped conversion; it includes algorithm, expected size and any output/validation parameters. Cache-only APIs retain their explicit value lookup contract, while normal file reads accept a value hit only when the requested destination is the converted value. A request for raw Data/Writer/Reader must use the physical tiers even if the conversion is cached. Audit each current main caller, including `DecodeFromBytes`, scoped block/top-N reads, metadata reads, peer RPC and signed HTTP reads. Keep the pin admission and validated vector owner contracts. Direct metadata/other S3-FIFO users with a fixed semantic key do not need a new independent generation or descriptor.

Add an optional `Representation` field to the cache-key message at unused field number 4, thread it through peer lookup and gossip, hashing/equality, cache-only queries, and shared decode keys. Unknown/unverified peer format is a miss, not guessed canonical data. Do not overload the existing size field or invent a function-pointer identity; a closure can capture parameters and raw/decoded bytes can have equal lengths. Cache data is not durable database state. Shutdown upgrade only: regenerate checked-in protobufs for both producer and consumer, no per-feature RPC gate; old peer/cache data is cold/disposable, not a persistent catalog change.

Use the release's sharded registry of active exact-name source generations, with one owner per fill and one retained reference per borrowed decode/async publication. Register only on a cacheable miss or sharing path before the source is read. A deletion detaches and atomically marks the generation invalid; new work uses another token. Empty active-generation maps do not retain names forever. Release the reference at successful publication/borrow release, cancellation, conversion failure, or optional publication failure. A generation must be included in transient decode sharing so a new read cannot borrow bytes from a retired source. The bound is proportional to outstanding fills and borrowers, not historic path count.

An invalidation check must share the publication linearization boundary: memory insertion checks the token under its existing index/queue locks, including conditional no-evict publication; disk insertion checks it under the existing path update owner before installing the staged file. A check only at function entry is insufficient. Rather than hold an object lock during I/O, invalidation invalidates the token, retires disk sources (including pending download and range publication), then clears memory/peer entries for that exact canonical object. This order prevents an old disk source filling memory after the corresponding memory clear. The authoritative storage result retains its error identity even when optional cleanup encounters errors. Local successful replace and mutations that partially write before failing both retire affected cached sources; a failed staging write before publication leaves prior caches intact. Readers holding an old source are not forced to wait or release before the mutator completes. Existing main disk-cache `readGenerations` still guards re-indexing of open local disk files and complements, rather than replaces, the source generation. Preserve main's LRU prefetch read-share accounting and held index-file entries.

Group disposable data disk range files by a canonical object directory if necessary for exact-name deletion before index loading, including in-flight sibling fills. Use the same full-file cache layout; never move durable table/index files. Treat old range layout as disposable, reclaim it through startup cleanup/eviction. Do not place index-file cache entries into the range hierarchy. Delete on every terminal path only if no sibling owner still needs the directory. A cross-instance mutable object whose lifetime is not pinned cannot safely use shared late-scan caches; caller-supplied pin contract is limited to verified transactional immutable snapshot objects. Do not change normal snapshot reads or introduce a distributed invalidation protocol into this port.

### Verification

Before implementation, port the relevant #33675 public-API regression to main with its original API: both raw/decoded warm-up orders, equal-length different converter results, no stable-format reuse, remote validator failure, stale source fill after delete/replace/mutate including a partially failing writer, independent unrelated path. Control conversion progress with a callback or barrier (no sleeps). Verify held values and native accounting at last release. Test pending disk publication and startup indexing using a disposable cache directory. Verify cold and memory-hit pin-admission, pressure, `DecodeFromBytes`, shared decoded lease and late-scan cases on main; benchmark warm hit and concurrent update against the same main revision. Acceptance: identical raw and converted values to authoritative no-cache reads, exactly-once ownership discharge, no stale publication, no new warm-hit allocation/lock, and no unexplained material hot-path regression. Main's existing new tests are regression controls.

## C. Logical delivery and bounded storage I/O

### Invariants and scope

One IOEntry owns the delivery of its requested logical extent. A fixed-size read that consumes the entire request requires the requested bytes and reports a short object distinctly from transport errors. `ReadAtMostEntry` for datalink treats the length as a maximum (including EOF before the maximum), never allocates the maximum merely to discover EOF. Standalone reader stays lazy and may close early; writer streams with bounded work. A combined writer+reader replays exactly the bytes accepted by the writer, not a second GET of an object which might have been replaced. Conversion sees the exact extent and cannot erase raw output. Optional admission, validation, or async publication cannot turn a delivered read into a misleading success or failure.

The first maintenance slice handles ordered buffered sparse reads only. The further generalization to unordered requests, small eager destinations and mixed stream destinations needs this delivery contract first. Reuse the release range planner's merge of overlaps, gap ranking, at most eight GETs for buffered work, and streaming discard of skipped holes. Small eager batches are at most 256 KiB; preserve caller delivery order, context cancellation, and error precedence, including the first HTTP 416, later proven short extent, actual response-body errors, HDFS seek semantics, and writer callback errors. Direct reader/writer paths do not allocate large buffers. If large dual outputs need replay, an anonymous temporary file is owned by the returned reader and closed on every early error/cancel; no unbounded background worker or persistent file. A complete zero-origin small prefix can use one lookahead byte to establish EOF and populate the existing full-file cache; never cache a mere prefix as the whole object. Avoid extra HEADs or repeated GETs. Keep `ReadWaitTracker` and actual consumed-byte metrics, native allocation errors and main's existing stream-close and IO merge contracts.

### Verification

Use the release public read tests (fixed vs at-most across EOF, empty backup files, 416 vs 404, actual body/close error, caller buffers, dual outputs, small adjacent writes, unordered sparse windows, partial hit, and cancellation) with the main pinned client/backends. Preserve main's existing ordered small sparse tests and HDFS seek fallback. Add a real datalink/LOAD_FILE SQL/public consumer check and backend stream reader tests. Benchmarks: count GET and transferred bytes, allocations and peak buffer for dense, sparse, lazy and mixed cases, not just elapsed time. No claim about production S3 performance without measurement.

## Alternatives and delivery

* Reverse cherry-pick all of #33675: rejected; replaces target-specific allocator, index-file cache and other later main ownership improvements, combines unrelated planner work.
* Only add a format field or one deletion lock: insufficient; misses the first ownership boundary, publishing after an invalidation check can still race, and locking across object I/O serializes unrelated work.
* Versioned generation + descriptor, then independent delivery integration: selected because data identity and publication are closed together, while range planning is orthogonal to cache algorithms. Tradeoff: protocol/API consumers and hot paths must be reviewed and tested together; this is not a mechanical port.

Design triggers: public/wire and cache layout contracts, cross-owner lifecycle and hot paths. R3 review, shutdown-upgrade compatibility, focused regression and race tests plus affected-package SCA are mandatory before implementation delivery. Each later PR links the exact approved revision, with main-specific deviation review. No change to durable database format or user configuration defaults. Mmap and release-only RPC generation compatibility are excluded. Shared optimizer fixes are included as an independent closure: preserve main's current sampling, table generation, function IDs, schema/view validity, and add prefix-frequency statistics only where missing. Validate bounded collection, plan reuse/invalidation, and sampled/analyzed interval ranking using the original review regressions.

## D. Independent optimizer review closure

The schema/view ownership corrections (65a0ba8a9a, 78d3c893b4) apply to the main session cache. Main already captures expanded catalog dependencies before scan elimination and resolves their object, database, version, snapshot and publication identity in `checkModify`. The remaining fix is to retire rather than immediately free an AST borrowed by a running request, and to deny ordinary cache admission for rebindable subscription/named-snapshot dependencies even when no scan node remains. The existing generation owner retains and eventually frees the stale AST; a refreshed request owns all its replacements. The existing main validation tests and explicit retire/rebind tests prove this independently of index selection.

The prefix-frequency ranking group (5dea6a3242, b34f5582d5, c4b10717d7, 94f1908f8f, 1d6dc5f1555) is a separate capability, not a release-only fix and not an S3-FIFO dependency. Main's `manual_analyze.go` and `disttae/analyze.go` own bounded, sampled/full-scan collection and publish through GlobalStats with generation admission; main's point-index chooser (`apply_indices.go`) compares **physical work intervals**, including backfill capacity. Transplanting the release SQL aggregation, function IDs, subscription-based sketch owner or frequency-only winner would bypass those owners. A follow-up design must integrate with the existing collector, not add a second ANALYZE implementation:
- Collect only complete eligible ordered index prefixes whose columns were requested; encode equality values with exactly the index comparison domain. Keep a bounded mergeable frequency sketch and explicit population/observed counts. Do not combine independent column passes into fictitious joint measurements.
- Bind every measurement to the exact table schema/content generation of the statement's scan; reject publication when that proof cannot be established, and reject reuse when content or statistics generation changes. Preserve main's existing optimizer stats dependency on both the presence and absence of usable statistics.
- Map sketch bounds (including unobserved population) into the current work-cost interval and require strict separation of every alternative. When bounds overlap, keep native ranking and its tie behavior. No extra storage GET on the planning hot path, no fallback to stale frequency-only observations, no bypass of backfill capacity.
- Prove sample/full-scan, skew and overlap, mutation/recreate during ANALYZE, session replan/reuse, missing prefix coverage, bounded memory and no user-visible ANALYZE result shape changes. A separate design-first review is necessary before implementation; the current FileService correction does not claim this capability is already ported.

## E. Rebase onto FileService cache v2 and durable retirement

Main merged #33544 after the first review. Its single range-fill/publisher model owns disk-cache publication, eviction, per-storage scheduling and range selection. Keep that owner and its layout, rather than reintroducing the v1 staging/downloading locks, v1 whole-file estimator or range-window planner. Preserve the independent reviewed value identity, caller delivery, memory generation and local publication contracts; local disk reads borrow v2's own publication fence until their updates are submitted.

### Review counterexample and invariant

After authoritative deletion succeeds, unlinking a cached extent may fail. The previous PR read the old extent both before and after a cache reopen. V2 retires cached ranges in memory and fences publication, but a subsequent loader cannot infer that a physical file was stale. Therefore a durable retirement intent must precede any authoritative mutation which can leave old cache bytes. Losing the ability to establish that intent fails the mutation before storage changes; losing the ability to unlink or sync the cached bytes keeps the affected object ineligible for all cache reads, including after restart. This is a rare cache-filesystem error trade-off, not an ordinary cache admission decision.

Use a reserved cache metadata directory with one object retirement marker. Normal markers encode the relative identity in their filename; long keys use a hashed name with synced contents. Persist the directory once per batch, not a data-file sync per common object. Readers consult an atomic count and independent concurrent membership view; no reader waits on metadata I/O. The v2 publisher retains responsibility for ordering and removal. A marker is cleared only after physical removal/quarantine and parent-directory sync, all mutation reservations have ended, no eviction still owns old physical data, and the cache has proof that no unindexed old bytes remain. The marker's removal itself need not be synced: resurrection produces only an unnecessary cache miss. Directory-sharing defers cleanup until participating owners have drained and the remaining owner can re-establish physical and memory-generation proof. An incomplete startup scan does not permanently prevent retirement cleanup: the publisher can prove the affected object's physical namespace independently, without rerunning startup indexing. Recovered markers exclude old bytes before reindexing. A failed permission check or cancellation never becomes a stale hit.

Validation: force actual unlink permission errors, recreate the object, read before and after reopening, restore permission and retry cache cleanup, and prove fresh reads become cacheable again. Force intent-creation failure and prove authoritative storage was not mutated. Reuse the v2 publication, coalesced deletion, staging, startup, shared-directory and cancellation regressions. A failed cache deletion can be asynchronous in v2; the durable intent, rather than the return code of the background remover, is the safety boundary.

### Recovery durability and bounded retry

An empty startup scan is not a durable deletion proof: a prior unlink can have succeeded while directory sync failed, including when the parent itself has disappeared. For a recovered range intent, one begun while the initial scan was running, or an intent whose initial cache scan was incomplete, the object publisher enumerates the object's shard and probes the exact matching v2 range names (including nested paths). It removes unindexed old extents and syncs the surviving matching directory chains to the cache root, including an empty or missing shard. The exact index-entry directory has the analogous direct removal/ancestor-sync proof. Ordinary retirements begun after a complete load retain the known-range removal path. The loader checks the observed inode on the object publisher before marking it stale, so a replacement published while the loader was paused is preserved. The proof runs outside the global marker mutex and is accepted only against the same mutation generation.

One publisher-owned retry is outstanding at a time, with at most 64 keys attempted per 30-second interval; initial recovery also schedules at most 64. Pending markers are traversed in finite snapshots so persistent failures cannot starve later keys. Recovery does not reindex unrelated cache files or require a global successful rescan. A failed proof leaves the marker in force, and Close cancels and joins the retry worker. This permits progress after a transient scan or directory-sync failure without another restart or unbounded queued retries.

Regressions inject a directory-sync failure after unlink, reopen after the parent disappears, require a fresh successful sync before removing the intent, simulate an incomplete startup walk with a physically present unknown extent, and verify automatic recovery and later deletes without reindexing. A generation barrier test ensures a proof from an earlier deletion cannot clear a later mutation.

## F. Rebase onto W-TinyLFU admission (#34090)

Main replaced the S3-FIFO admission policy, reader block-count cutoff, non-evicting decode reservations, and ChargeGuard handoff with W-TinyLFU frequency admission and atomic reservation claims. Keep the native implementation and its tests; the earlier late-scan/pinned-lifetime and ChargeGuard-specific changes are superseded and are not reintroduced. The independent representation identity is used consistently for lookup, frequency/admission decisions, publication, and remote cache transfer. The source-generation check remains inside the index shard immediately before charging or claiming a reservation. Preserve main's split-column encoding and exact-size allocations, including the uncompressed generic constructor. The disk retirement and local publication contracts are unchanged by the memory policy replacement.

## G. Shared-directory retirement reclamation

A directory may have had multiple independent range indexes. Keep the historical sharing bit only as a requirement for physical namespace proof, not a permanent prohibition on retirement reclamation. A membership epoch changes on every join and drained leave; ordinary new mutations of an exclusive survivor can clear their markers with physical proof even if a former peer left unknown extents. Existing markers spanning a membership change additionally require invalidating the surviving memory cache's read generation outside the publisher and discarding its possibly stale live range index on the publisher. Both proofs are tied to the mutation generation and membership epoch; a new peer or mutation invalidates them. The existing bounded retry worker handles historical markers once only one drained owner remains. No new admission coordination is introduced while multiple owners are live.

A context-limited Close retains membership until the actual terminal drain completes; one background waiter completes that shutdown when the caller returns early. The direct memory fast path honors the same marker guard as ordinary FileService reads. Tests hold an independent peer removal through canceled Close, prove old indexed and unindexed extents and decoded memory cannot survive recovery, and verify later uncached deletes do not accumulate markers. A membership-ABA barrier tests the proof gate.

## H. Main integration decision to review: scope, durability and deletion cost

Decision requested for the current main-specific retirement design (E–G):
accept the local durability boundary and its mutation-path cost, not the
already reviewed 4.2 implementation by analogy. This is a proposal for
explicit design approval; the approval is not implied by #33675 or by CI.

### Ownership and failure model

- The ordinary deployment has one process/owner per cache directory. Sharing
  supported by the existing v2 registry means independent caches **within
  one process**, with the same absolute directory path and compatible cache
  layout. The shared intent owner and membership epoch are process-local;
  neither different processes nor directory aliases are coordinated. A
  continuously shared directory with an unbounded stream of mutable names is
  not a bounded steady-state reclamation mode: markers remain until safe
  proof (including an exclusive drained survivor where required). Persistent
  filesystem failure can also retain markers. The retry queue is bounded;
  the durable set is proportional to unresolved distinct retired objects,
  not the configured cache byte capacity. Drain the peer or repair the
  filesystem to regain reclamation. This is a deliberate safety-first
  boundary; a hard cap that drops unproved markers is not safe.
- A cache file is disposable, but stale bytes are not a valid cache hit.
  Fences and an in-memory invalidation alone cannot survive process restart
  after an authoritative delete followed by failed/undurable removal. The
  intent is a small write-ahead record, not a second cache index. Persist
  it before mutation; clear it only after physical namespace durability and
  owner/generation proof. If publication fails, do not mutate storage. If
  cleanup fails, keep the object ineligible. Whole-cache discard on every
  reopen would lose good warm data and would still need a live-process
  quarantine. Synchronously removing and syncing every old extent before
  mutation would move all reclamation I/O onto the caller. A journal/group
  commit is possible but adds a new recovery and admission protocol.
- The per-directory intent mutex covers marker creation, directory sync and
  the active mutation reservation, plus brief metadata transitions/removal
  of the marker. It does not cover object-store I/O, decoding, or the
  per-object physical verification and directory sync in the publisher.
  Common names need one directory fsync per **Delete batch**, not one per
  marker (long hashed names also need content fsync). Range-cache deletion
  records even an uncached name because absence from the index is not
  proof of physical absence. Reads do not acquire the intent mutex: the
  ordinary zero-marker path checks an atomic count, and nonzero counts use
  the canonical-name concurrent membership view. That is not a claim of
  zero overhead during sustained GC. Index entries may skip intent when
  exact-directory absence and no pending fence prove there is no old data.

### Measured cost and acceptance boundary (2026-12-11)

Local matched comparison on Linux amd64, Go 1.27.1, GOMAXPROCS=8, real ext4
on NVMe, no race instrumentation or fsync stubs: main
`a3333e8511e542c937e33ba65e4b7f2d3d499eca` vs the rebased implementation
`f36010ff4609320afc56d93fc3a3f96877e4c33a`. The subsequent main init-logging
commit #34309 does not change the measured retirement implementation.

Use a real S3FS with its local disk object-storage backend and a 64 MiB disk
cache, no memory cache. Wait for startup load. Prepare 4 KiB objects;
resident cases insert exactly one range per object via synchronous
DiskCache.Update, cold cases skip cache writes and have no range. Confirm
the expected range state before timing. Time S3FS.Delete, and separately
the elapsed wall time from starting a wave to all calls returning **and**
publisher flush. Exclude setup. The smaller cases use three warmup waves
and 100 (single) / 30 (32 paths) / 20 (8 workers) measured waves per run,
in base/head/head/base order. Report the range of the two run medians
in ms, rather than selecting the faster run.

| Cache state; workers × paths | Delete P50 main → PR (ms) | Wave + publisher drain P50 main → PR (ms) |
|---|---:|---:|
| Cold; 1 × 1 | 0.10 → 2.98–3.01 | 0.13 → 3.05–3.07 |
| Cold; 1 × 32 | 0.28–0.43 → 3.26–3.28 | 0.32–0.46 → 3.50–3.56 |
| Resident; 1 × 1 | 0.11–0.12 → 2.98–3.05 | 0.20 → 5.98–6.00 |
| Resident; 1 × 32 | 0.28–0.29 → 3.28–3.30 | 0.66 → 89.87–90.92 |
| Resident; 8 × 32 | 1.05–2.02 → 29.04–29.34 | 3.76–4.78 → 739.19–745.87 |

The small-batch data isolates the approximately 3 ms fixed intent sync
cost on this filesystem. Batching amortizes it, but contention and physical
range removal are not free. To exercise the actual default TN GC shape
(`pkg/vm/engine/tae/db/gc/v3/deleter.go`: four workers, 1,000 paths per
batch, 10-minute per-batch timeout), a separate probe creates the
authoritative test files directly before timing, uses the same verified
cache residency and timed public Delete calls, and measures three waves
after one warmup:

| 4 workers × 1,000 paths | Delete P50 / P95 main → PR | Wave + publisher drain P50 main → PR |
|---|---:|---:|
| Cold | 18.5 / 20.6 ms → 93.2 / 145.3 ms | 18.9 → 99.7 ms |
| All resident (one range/object) | 213 / 222 ms → 9.17 / 9.96 s | 221 ms → 10.77 s |

The latter P95 is descriptive (12 calls, effectively the maximum), not a
production percentile. The cost comes from two different boundaries:
publication of the batch intent under the directory mutex; and a durable
directory sync for each retired physical range on the asynchronous
publisher. The existing bounded 512-job removal queue can backpressure
Delete before it returns when reclamation cannot keep up. Therefore this
is not a guaranteed constant-latency asynchronous delete. The fully
resident four-worker wave drains about 370 ranges/s on the local test
filesystem, compared with about 18k/s on the unmodified baseline. This
worst-case synthetic rate does not establish actual production GC rate.

The correctness rationale and the small normal-batch cost are clear, but
the fully resident large-GC result is a material regression. Do **not**
infer acceptable deletion performance for arbitrary workloads from the
absence of read-path mutex contention or from CI. The acceptance decision
needs either a workload bound showing that real resident-range retirement
rates stay comfortably below the measured cleanup capacity, or a refined
durability strategy. A candidate is to coalesce removed names by parent
directory and sync each affected directory once before clearing the
corresponding intents; preserve the existing per-object publication fence,
error/restart proof and bounded queue. This was the design correction chosen and implemented in section I below.
No production latency or throughput result is asserted by this local probe.

## I. Bounded batched retirement durability

The section H resident-GC regression is not a necessary cost of the
write-ahead retirement intent. It has two causes: a separate fsync after
each range unlink, interleaved with further metadata mutations, and the
LRU's ordinary eviction callback scheduling a second physical removal of
a range the publisher has already durably removed.

Keep the pre-mutation intent, generation checks, physical namespace proof,
and existing 512-job publisher admission bound. Do not add a worker,
journal, unbounded sweep, timer, or deferred proof registry.

- An explicit range-delete job has a distinct kind. At dequeue, the
  publisher combines at most 64 consecutive **ready** range-delete
  jobs, each with no taken owner or earlier submitted publication.
  Index-directory jobs, arbitrary removal callbacks, and a deletion
  blocked behind an existing publisher are not coalesced. The batch
  holds each selected object's existing publisher ownership. A new
  publication for one of them cannot enter between unlink and sync.
  Both queue admission and each original pending count retain their
  meaning; release all original jobs after the batch so Flush/Close
  cover physical and durable completion. Up to four existing workers
  may hold batches; scratch is proportional to the ranges of at most
  64 objects per active batch.
- For a batch (including one object with multiple ranges), snapshot
  the selected stale and live paths once, unlink all of them, then sync
  each distinct affected parent directory once. Reuse the existing
  missing-parent/ancestor proof. Physical unlink and sync errors keep
  the affected range stale and the corresponding intent retained; a
  different directory's successful removal can finish independently.
  Only after the proof release its indexed range and accounting. The
  existing generation/active-reservation/shared-owner checks still
  gate marker reclamation. Startup, incomplete namespace proof,
  shared-directory recovery, and cancellation sweep retain their
  conservative existing paths.
- A durably removed file needs only LRU index/accounting release:
  `DeleteAfterRemoval` runs postEvict exactly once but skips
  prepareEvict's redundant physical-removal callback. Ordinary
  eviction and a removal without durability proof keep their existing
  callback. Already pending independent evictions still gate intent
  cleanup.

This batches namespace mutations before durability confirmation, rather
than merely hiding their latency by dropping publisher backpressure. The
fixed 64-object bound trades a short, bounded group-service interval for
actual reduction of filesystem sync work; no wait to form a batch is
added when the queue is empty.

### Follow-up measurement

Repeat the section H real-filesystem probes with unchanged settings and
one range per resident object. Main-side FileService source was unchanged
from the earlier measurement; the final candidate implementation is
`c3be6136f70543962498d2be6fb3d474d8b16c3b`, based on `c06f035648`.
Measurements are local developer-host probes, not isolated production
benchmarks. For the final candidate GC probe (three waves, 12 calls):

| 4 workers × 1,000 paths | Delete P50 main / original PR / batched | Full wave drain P50 main / original PR / batched |
|---|---:|---:|
| Cold | 18.5 / 93.2 / 73.2 ms | 18.9 / 99.7 / 79.2 ms |
| Resident | 213 ms / 9.17 s / 394 ms | 221 ms / 10.77 s / 533 ms |

Two earlier batched iterations with the same sync/accounting mechanism
produced resident Delete P50 of 256–290 ms and drain P50 of 339–440 ms.
The final run is reported rather than the fastest run. On the smaller
resident 32-object case, the batched implementation at `51baa41475`
had 3.27 ms foreground P50 and 6.25 ms complete drain (previously
3.28–3.30 ms / 89.87–90.92 ms); eight concurrent 32-object batches had
25.2 ms foreground and 52.0 ms drain (previously 29.04–29.34 ms /
739–746 ms). The final change after this smaller probe only explicitly
typed the queued range-delete job and removed the redundant foreground
closure slice.

The final 4,000-resident-object wave reduced foreground latency by about
96% and total drain by about 95% compared with the original retirement
implementation. It still costs more than main, including the durable
intent sync and remaining per-directory operations; the cold small-batch
~3 ms intent cost is not removed. Do not infer a production SLA or
unlimited sustainable retirement rate from these measurements. Correctness
is tested at the shared directory, sync failure, later retry, independent
blocked-object ordering, LRU callback/accounting and existing queue/close
boundaries. Main-specific design approval is still requested.
