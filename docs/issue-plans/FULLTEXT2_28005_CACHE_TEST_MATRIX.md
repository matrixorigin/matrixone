# FULLTEXT2 #28005 cache contract and test matrix

## Issue requirement and current implementation

[#28005](https://github.com/matrixorigin/matrixone/issues/28005) requires CDC to
persist tail frames while leaving warm cache entries resident and immutable
until ordinary stale/TTL eviction. Warm searches must be able to finish without
waiting for a CDC-triggered refresh. The
[QA result](https://github.com/matrixorigin/matrixone/issues/28005#issuecomment-6598390813)
records a failure against that requirement. A product decision is pending on
whether to restore strict retention or adopt reader-safe idle refresh and
update the issue's acceptance criteria. The decision must also account for
the post-commit visibility requested in #30401.

### Current implementation after #30606

A reader uses an immutable FULLTEXT2 index generation. An ordinary, successful
CDC flush that commits new tail segments may retire the current cache entry on
the CN running the consumer when the entry is idle. A cache miss reloads from
durable index storage using the MATCH query's transaction read point. It can
load the new tail only if that read point can see the tail transaction's commit.
For example, a REPEATABLE READ transaction whose read point was established
before the tail commit still loads the index state visible at that read point.
An empty flush or a failed transaction does not trigger this eviction. A search
already using the cached generation can finish on it, and ordinary CDC leaves
named-snapshot entries alone.

If the current entry is busy when CDC attempts eviction, it can remain warm
until a later successful non-empty flush finds it idle or normal cache
maintenance retires it. A different querying CN does not receive this eviction.
Its warm entry can converge through generation checks during cache maintenance
or through normal replacement. After the application commits an INSERT, UPDATE,
or DELETE, a query can still observe the previous indexed state while CDC
applies the change. Measure visibility from both the application commit and the
subsequent tail commit. The single-CN #30401 checkpoint records visibility for
that deployment.

## Pending QA checks

The CDC and visibility rows below characterize the current implementation.
An observed CDC-triggered idle eviction still fails the strict-retention
requirement. If strict retention is restored, compare busy and idle warm
generation identities before and after a successful non-empty flush,
including a successful retry. Verify durable tail and watermark advancement,
continued warm reads without waiting for refresh, and the exact MATCH IDs
after ordinary stale/TTL replacement at a read point that sees the tail
commit. If idle refresh is adopted, use the current-implementation outcomes
below after the revised acceptance criteria are recorded in #28005.

### CDC and query visibility

| Scenario | Existing evidence | Remaining deployment evidence |
| --- | --- | --- |
| Non-empty commit and local idle entry | `TestRunFulltext2RefreshesIdleCacheAfterNonEmptyCDCFlush` drives one encoded INSERT through the consumer with a mocked SQL executor and transaction. It checks a warm read during the blocked commit, idle eviction after commit, and replacement with a test backend. | On the consumer CN, identify the loaded generation before and after the tail commits. With a read point that can see the tail commit, check exact matching IDs and disappearance of old matches for INSERT, UPDATE, and DELETE. |
| Transaction visibility on cache reload | Source inspection of `reader.start` and `SqlProcess.txnForRun` shows ordinary MATCH index-load SQL uses the query transaction. | Establish a REPEATABLE READ read point before the tail commit. Confirm a cache miss after local eviction and assert the exact pre-commit matches. In an independent reload with a read point that sees the tail commit, assert the exact post-commit matches. |
| Busy reader and named snapshot | `TestEvictIdleCache` checks idle eviction and missing-key behavior. `TestRemoveIdleEvictsIdleButKeepsBusyAndSnapshots` checks that busy and named-snapshot entries stay resident. `TestAppendDuringSearchIsVisibleToTheNextSearch` holds a search across the commit: it keeps its result, and the next search finds the append. | Hold a search on the warm generation across a real commit. Check the old search result, later local convergence, and the same historical result for a named snapshot. |
| Successful empty tail flush | Source inspection of `RunFulltext2` shows that a tail batch updates the watermark in the flush transaction and only a successful flush with segments attempts eviction. | Commit an empty tail batch whose upper bound exceeds the starting watermark. Assert that the persisted watermark reaches that upper bound, no new tail frames are committed, and the same warm generation stays resident through the flush. |
| Failed tail flush and retry | Source inspection of `RunFulltext2` and `RunTxnWithSqlContext` shows that a failure in the transaction callback takes the rollback path and the consumer returns before eviction. | Inject a failure after staging tail writes and the watermark update, before commit, and confirm rollback. Assert that the persisted watermark, durable tail, and warm generation retain their pre-flush state. Retry the same non-empty batch successfully and assert the intended watermark, one committed set of tail changes, local idle eviction, and exact MATCH IDs after reload at a read point that sees the retry commit. |
| Remote CN and routine replacement | FULLTEXT2 `IsStale` checks both the loaded base timestamp and tail generation. | Warm both CNs and identify the consumer CN. Record when the other CN first loads the new generation, and verify expiry or stale replacement and exact results there and through Proxy. |

### Lifecycle and resource cleanup

These checks apply under either CDC policy. Identify the exact mappings,
file-cache holds, and operation-owned temporary files before the transition.
At the relevant owner completion point, verify the retired mappings are
gone, holds are released, and operation-owned temporary files are removed.
A shared index-file cache entry may remain on disk under its own retention
policy. Verify that a retired owner no longer pins it and that it can be
reclaimed under that policy once the remaining owners release their holds.
Use per-resource evidence such as Linux process maps, file paths and cache
hold observations.

| Scenario | Pending verification |
| --- | --- |
| Ordinary stale/TTL eviction | Observe retirement of the exact warm generation and cleanup after any in-flight readers finish. Confirm the replacement generation produces the expected MATCH IDs. |
| MERGE and REBUILD | For each operation, check cleanup of operation-owned resources at completion and of old generations when they retire. Observe retirement on each CN under its own invalidation or replacement path, then check the first correct query on both CNs and through Proxy. |
| Graceful shutdown and restart | Observe CN cache teardown and release of generation-owned resources during graceful shutdown. After CN and Proxy restart, check recovery and the first correct query on each route. |
| Cancellation and partial load failure | Exercise a canceled waiter during load/replacement and a load canceled or failed after acquiring resources. Check bounded completion, release by the failed load owner, and the first correct query after retry. On Linux, run `TestFulltext2SearchLoadTailFailureReleasesOwnedMmap` and retain the before/after `/proc/self/maps` evidence for the acquired mapping. The component test uses a controlled tail error and a test index file. Deployment cleanup remains pending. |

Record the immutable build, topology, reader and consumer placement,
configuration, observed generations, SQL results, and resource evidence.
The deployment checks above remain pending.

## Historical strict-retention tests

The material below records earlier execution against strict retention in its
original test environment. The issue's acceptance decision and current-build
QA remain pending.

### Frozen inputs

| Item | Value |
| --- | --- |
| MatrixOne source | `b922526ecb40f70e02f59e68b83ba3996a7325e5` |
| Native CGo artifact | `cgo/libmo.dylib`, SHA256 `3f68244e6ba8f75bc24947bd14ba7c0b41620ae9b8a5eed6e64c9d0b3c549cc9` |
| Candidate CGo wrapper | `.agents/skills/mo-dev/scripts/mo-cgo-test`, SHA256 `eab1f3b8d0622bec00e86b9f4ded7f1718e7d78f21f69b7442138ec9d1e981ea` |
| Test worktree | `/Users/violet/.codex/worktrees/ft2-qa-sql-20260911` |
| Runner checkout | `/tmp/ft2-qa-mo-tester-20260911`, SHA `334d3e124bbfbdcd6b5cc63439278d172c72b706` |
| Runner jar | SHA256 `f60ecd676ba52b8ea6b2d4f79130257929bab6057378141c90ce25aa30166a8c` |
| Cache key | The writer's exact `w.cfg.IndexTable`, `__store` in the unit fixture |
| CDC input | A non-empty `Fulltext2SqlWriter` INSERT encoded by `ToSql`, decoded and tokenized by the real `RunFulltext2`/`TailBuilder` |

### Acceptance mapping

| Case ID | Acceptance requirement | Executable entry and assertion | Developer result | QA remaining |
| --- | --- | --- | --- | --- |
| FT2-28005-CACHE-001 | A non-empty CDC flush must not evict or refresh a warm cache entry. | `pkg/iscp/fulltext2_consumer_cache_test.go`, `TestRunFulltext2KeepsWarmCacheOnNonEmptyCDCFlush`: real writer blob, real `RunFulltext2`, exact-key warm cache identity, recorded tail `INSERT`, watermark callback, and a commit channel barrier. A reader completes while commit is blocked; candidate `Load` and warm `Destroy` counters stay zero. | **PASS**. RC 0, `ok pkg/iscp 1.645s`; race RC 0, `ok pkg/iscp 2.782s`. Logs: `/tmp/ft2-cache-cgo-final3-20260911.log`, `/tmp/ft2-cache-race-final2-20260911.log`. | Live TKE must repeat with a real CN/Proxy and durable index tables, then verify the service's deployed cache generation. |
| FT2-28005-CACHE-002 | A later ordinary cache sweep may retire the entry and load a replacement. | Same test: explicitly expires the warm wrapper, calls `HouseKeeping`, asserts the original backend `Destroy` count is one, then searches with a replacement backend and asserts one replacement `Load` plus new identity. | **PASS**, included in the case above. | TKE must repeat after the permitted visibility boundary and record the generation/load transition. |
| FT2-28005-CACHE-003 | A base mmap acquired before a tail-load failure must be released before the load returns. | Linux-only `pkg/fulltext2/storage_mmap_linux_test.go`, `TestFulltext2SearchLoadTailFailureReleasesOwnedMmap`: valid serialized base, real `LoadAllBases`/`LoadFromStorage`, tail SQL failure, `/proc/self/maps` records the newly acquired `ft2idx` mapping before the failure and waits with a deadline for those exact lines to disappear. | **NOT_RUN (macOS)**. The Linux build and `/proc/self/maps` execution remain pending on a Linux CGo lane. The portable existing `TestFreeSegsReleasesMmap` was separately run PASS. | Run this case on Linux and retain the before/after map artifact; do not substitute RSS or a nil slice. |
| FT2-28005-CACHE-004 | Waiting-reader cancellation, failed replacement, and cleanup remain bounded. | Existing `pkg/vectorindex/cache` cases: `TestSearchCancelledReaderDoesNotWaitForAnUnrelatedReader`, `TestSearchIntoCancelledReaderDoesNotWaitForAnUnrelatedReader`, `TestVectorIndexCacheSearchRetriesSupersededLoad`, `TestVectorIndexCacheSearchIntoRetriesSupersededLoad`, and `TestVectorIndexSearchWaitersRetrySupersededLoad`. | **PASS**. RC 0, `ok pkg/vectorindex/cache 1.009s`; log `/tmp/ft2-cache-generic-20260911.log`. | QA should repeat the same cases in the target build and include cancellation during actual CN load/replacement. |
| FT2-28005-CACHE-005 | MERGE, REBUILD, CN restart, Proxy restart, query cancellation, and load failure must recover and return a correct first query. | Existing TKE lifecycle harness is the required entry; this worktree adds no fake substitute for those deployment transitions. | **NOT_RUN**. | Run each operation with an operation return, service recovery, and first-correct-query terminal record. |
| FT2-28005-CACHE-006 | 129 may report warm-read performance; CDC concurrency and lifecycle stay in integration. | mo-load/129 workload and adapter. No 129 changes are in this cache worktree. | **NOT_RUN**. | Establish the fixed-corpus warm-read baseline and report drift/ratio; do not claim a performance acceptance from this unit case. |

### Commands and evidence

The candidate-local CGo wrapper was used so its repository identity resolves to
this worktree. Raw output is retained in the paths above.

```sh
cd /Users/violet/.codex/worktrees/ft2-qa-sql-20260911
./.agents/skills/mo-dev/scripts/mo-cgo-test -count=1 \
  -run '^TestRunFulltext2KeepsWarmCacheOnNonEmptyCDCFlush$' ./pkg/iscp
./.agents/skills/mo-dev/scripts/mo-cgo-test -race -count=1 \
  -run '^TestRunFulltext2KeepsWarmCacheOnNonEmptyCDCFlush$' ./pkg/iscp
./.agents/skills/mo-dev/scripts/mo-cgo-test -count=1 \
  -run '^(TestSearchCancelledReaderDoesNotWaitForAnUnrelatedReader|TestSearchIntoCancelledReaderDoesNotWaitForAnUnrelatedReader|TestVectorIndexCacheSearchRetriesSupersededLoad|TestVectorIndexCacheSearchIntoRetriesSupersededLoad|TestVectorIndexSearchWaitersRetrySupersededLoad)$' \
  ./pkg/vectorindex/cache
./.agents/skills/mo-dev/scripts/mo-cgo-test -count=1 \
  -run '^TestFreeSegsReleasesMmap$' ./pkg/fulltext2
./.agents/skills/mo-dev/scripts/mo-cgo-test -vet=all -run '^$' -count=1 \
  ./pkg/iscp ./pkg/fulltext2 ./pkg/vectorindex/cache
```

The focused vet-only command returned **RC 0** (`/tmp/ft2-cache-vet-20260911.log`);
the `[no tests to run]` output is deliberately not counted as a test PASS.

The ordinary host `go test` path was attempted and is
`BLOCKED_ENVIRONMENT` because the local CGo symbols (`C.mo_cbitmap_*` and
`C.mo_croaring_*`) are unavailable without the wrapper/native artifacts. A
Linux cross-build with `CGO_ENABLED=0` was also not treated as evidence: its
platform-dependent `gojieba` and allocator CGo dependencies do not compile.

The five existing cache cancellation/replacement cases provide reusable
bounded-wait and cleanup coverage. The new #28005 case deliberately holds the
commit only until the warm read completes, releases the barrier in cleanup, and
joins `RunFulltext2` before destroying the test cache. The Linux mmap case has
the same explicit one-second observation deadline. No test infers cache
invalidation, mmap release, or correctness from elapsed time or RSS.

### Final consolidated execution

After the cleanup-order review repair, focused CGo execution exited 0 (`/tmp/ft2-cache-cgo-final7-20260911.log`). The final test file SHA256 is `ec4559a6e17622fbe73983f9b7bf988b4fbabc90189751793f852bb924fae29c`. Focused race sampling, 100 repetitions of the exact test under race, and the owning `pkg/iscp` race package all exited 0. Evidence: `/tmp/ft2-cache-adaptive-sample-20260911.jsonl`, `/tmp/ft2-cache-adaptive-stress-20260911.log`, `/tmp/ft2-consolidated-iscp-race-20260911.log`. The sample's per-test elapsed value rounded to zero; the adaptive count used its cap of 100 for the 30-second budget. Earlier focused logs above are historical, not the final cleanup revision's race binding.

A read-only Go overlay restoring the historical non-empty-CDC cache Remove returned exit 1 at the warm-cache Destroy assertion (`/tmp/ft2-cache-preflight-control-20260911/`). The overlay was never applied to the candidate. This establishes detection of the old invalidation mechanism; it does not substitute for deployed CDC or lifecycle execution.
