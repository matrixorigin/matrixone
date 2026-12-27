# AUTO_INCREMENT ownership on 4.2 (#30466 and #34328)

Owner approval is required for merge. This design covers the standalone
allocator change on 4.2-dev, including the DDL and storage boundaries.

## Explicit reset and implicit COPY

MySQL 8.0 ALTER TABLE sets a requested next AUTO_INCREMENT value subject
to existing rows. A local counter assignment cannot invalidate reserved
blocks on another CN. Invalidating the entire cache at statement start
also exposes an uncommitted reset and loses the previous range on abort.

1. Under the ALTER transaction, `pkg/sql/compile/ddl.go` checks TN fence
   support before querying data. For each user auto column it matches the
   final column by ID, bounds the offset by the larger of the requested
   predecessor and the maximum positive stored value, and checks the final
   type. The MAX query can scan the table once per column. COPY must also
   preserve the source allocation floor when carrying the sequence forward.
   Under the DDL lock it can reclaim only a contiguous unused suffix held
   by this CN at the same epoch. A gap ends reclamation.
2. The compiler pairs each SetOffset with an ordered catalog request.
   DistTAE assigns the successor epoch. TAE accepts only the next uint32
   epoch and rejects overflow. Offsets and the catalog change commit
   together. Independent reservations and manual-ID `UpdateMinValue` calls
   lock the allocator row before verifying the table cache's epoch against
   the catalog in the same transaction. An epoch mismatch requests a retry
   before the offset can change. Updates in the creating transaction use
   its own uncommitted allocator rows.
   A stale writer must retry from fresh metadata. All columns in one reset are
   validated and applied together, then one replacement cache is built.
   INSTANT renames update the allocator row by stable `col_index` and keep
   resident cache keys synchronized, including rollback.
3. In incrservice, (transaction ID, table ID) owns one lazy reset and one
   close registration across replacement ALTERs. ALTER alone reserves no
   block. Private DML uses its own cache first, avoiding a wait on its own
   promotion. On statement failure discard the reset and restore any saved
   creator cache. Rollback retires private state, leaving committed state
   intact. A stale callback cannot consume a replacement registration.
4. Commit makes the epoch authoritative. Unlock can precede the close
   callback. Register a pending promotion for private reservations so
   same-epoch callers can join it. On committed close retire older epochs,
   publish the unused suffix only if still current and never evict a
   successor. Reload advances a separate local generation. Keep the minimum
   epoch fence while older builders can return. Retired caches close after
   the last borrower releases them.
5. One cold builder per (table, generation, epoch) performs storage I/O
   outside the service mutex. Column reads and new or resumed reservations
   keep the initiating caller's context values. The service owns build
   cancellation independently of caller cancellation and deadlines. The
   independent column read has a service-owned three-minute timeout.
   Every caller waits with its own context. Transaction-owner reservations and
   updates run in owner-serialized work outside the public allocator queue, so
   a public row-lock wait cannot block the transaction that owns that lock.
   Recheck ownership under the mutex before publishing and signal waiters on
   every exit. For a durable grant with CommitVisibilityError retain the
   range, CommitTS and waiter. The SQL store first retries visibility for
   up to 30 seconds in a detached context. If visibility still fails, the
   column cache retains the grant. Each later attempt uses the context of
   the operation resuming it, with a 30-second cap. Never issue a second
   allocation for that grant.
   If a later column fails, keep the reserved prefix and resume at the
   unfinished column. Uncommitted failures follow transaction rollback. A COPY
   replacement includes an explicit table seed before generated backfill, so
   newly added auto columns start at the requested value.
6. SHOW TABLE STATUS uses CurrentValue. On a miss, read offsets unlocked
   with a three-minute timeout that honors earlier caller deadlines.
   Caller cancellation and service shutdown interrupt the read. Recheck
   the cache and pending build under the mutex. Join a racing reservation
   to report its next value. Metadata reads never initiate reservations.

A manual INSERT raises the cache's exclusive lower bound under the column
lock that removes its explicit keys. Every arriving grant respects that
bound. The durable update runs outside the column lock. The allocator
buffers 1,024 actions for a single consumer. Public queue admission waits
for capacity, the submitting caller's cancellation, or the allocator's
operation budget or shutdown. If the caller cancels before admission, live
waiters can submit again. An accepted public action uses a bounded allocator
context that carries the caller's tenant and epoch. The cache retains its
result even if the submitting caller leaves. Waiters on a shared refill
can cancel independently. The synchronous fallback collects an accepted
reservation before returning so the cache can retain any committed range.
A detached visibility wait can delay unrelated queued actions. Private
reservations use the transaction owner's context.

Space scales with resident table columns, active reset owners and in-flight
build keys. Each unfinished column retains at most one pending grant.
Warm inserts use the existing range cache. The service owns one goroutine
per active cold build key, even if the first caller leaves. Waiters share
its completion channel and receive the same storage error if the build fails.
Close stops admission and cancels cold builds and CurrentValue miss reads
before joining builders without holding the mutex. Shutdown returns
ErrTxnNeedRetryWithDefChanged to callers whose contexts are still active.
   Close then retires caches and closes the allocator and store. A saturated
   uint64 grant is represented as an explicit exhausted state and does not
   retry forever or advertise an already consumed terminal value.
Main has separate range-cache, prefetch and pending
commit machinery. This branch uses the 4.2 column caches and generation
fences, including COPY offset handling in `pkg/incrservice/alter_copy.go`.

Use shutdown upgrade only. Existing tables start at epoch zero. Back up and
restore catalog epochs and allocator rows at the same snapshot. Restart
rebuilds caches from durable offsets and can leave gaps. Gapless sequences
are outside the contract. Keep ALTER privileges and tenant-scoped catalog
resolution. On unsupported TN, overflow or stale epoch, surface the error,
check the cluster version and table definition, and refresh the transaction
before retrying. A visibility failure warrants checking logtail progress.

| Acceptance criterion | Deterministic tests |
| --- | --- |
| Respect stored maxima, reject unsupported TN and overflow, discard canceled resets | `pkg/sql/compile` — TestAppendAlterAutoIncrementReqsRespectsMax, TestAppendAlterAutoIncrementReqsRejectsLegacyTNBeforeQuery, TestAppendAlterAutoIncrementReqsRejectsNarrowedOverflow, TestAppendAlterAutoIncrementReqsDiscardsResetAfterCancellation |
| Abort restores ownership, delayed close preserves successors, stale allocation fails | `pkg/incrservice` — TestInsertValuesRollbackDiscardsPrivateEpoch, TestResetClosePreservesSuccessorEpoch, TestAllocateChecksLockedCatalogEpoch |
| Manual-ID updates from an old CN leave the successor offset intact | `pkg/incrservice` — TestUpdateMinValueRejectsStaleEpoch |
| Manual key exclusion survives a racing refill, and canceling one warm-cache caller leaves other waiters live | `pkg/incrservice` — TestManualFloorClipsConcurrentRefill, TestWarmRefillWaitersSurviveCallerCancellation, TestPublicRefillQueueSaturationCancellation |
| One tinyint reservation, no lost grants or stuck waiters, SHOW sees the next value | `pkg/incrservice` — TestColdEpochSharesTinyIntReservation, TestColdEpochWaiterLifecycle, TestColdReservationSurvivesCommitVisibilityError, TestColdReservationSurvivesHiddenKeyFailure, TestCurrentValueRechecksColdReservation |

Before rollout, also restart after a committed reset and restore a matching
snapshot. Verify the next generated key exceeds the stored maximum and no
old-epoch writer succeeds.

## COPY and DELETE boundaries

For COPY without an explicit reset, the maximum stored row alone would
reuse an issued ID after DELETE. The persisted offset alone would strand
the complete local reservation. Match inherited columns by stable ID,
walk adjacent unused ranges backwards from the durable bound and count
the separate terminal uint64 once. An issued terminal value, another CN's
tail, a stale epoch or an ambiguous in-flight refill cannot be reclaimed.
A failed COPY rolls back its DDL and discards the staged reset. The
source ranges are inspected without advancing them. TestAlterCopyOffset
and TestAlterCopyOffsetTerminal cover the suffix and its boundary.

Only the DELETE optimization passes the original table ID and epoch
through the internal replacement CREATE. Client TRUNCATE retains the
existing transaction boundary and starts a new sequence. The logical
table owns the allocator across its partitions.

## Shutdown compatibility for ALTER

The ALTER plan uses Action tag 14 and uint64 new_offset at tag 1, as on
main. The catalog already has uint32 auto_incr_epoch at TableDef tag 38
in v4.2.9 and 4.2-dev. The ALTER change adds no durable encoding, catalog
migration, error number or function overload. Stop all services before the
binary swap. Mixed versions and downgrade are unsupported.

## Recovering committed counter retirements

[Issue #36228](https://github.com/matrixorigin/matrixone/issues/36228) and
[PR #36253](https://github.com/matrixorigin/matrixone/pull/36253) cover a
different failure. A CN can die after DROP commits and before its local
worker removes the old counter. A longer shutdown drain cannot survive a
crash. Deleting the counter in the DDL transaction can conflict with a
reservation committed after its SI snapshot (error 20619).

### Ownership and retry

- Write the physical table ID and account ID to the sys table
  `mo_catalog.mo_increment_gc` in the DDL transaction. A failed journal
  write fails the DDL. Rollback publishes no retirement. Table IDs are
  globally unique, so a replacement with the same name is independent.
- Any CN can resume committed work. The worker reads up to 256 IDs per
  page in descending order and starts a new sweep after the last page.
  The idle scan costs one read per minute per CN. The backlog scales with
  unprocessed retirements. If it keeps growing, inspect cleanup errors,
  transaction availability and logtail progress before intervening.
- For a non-sys tenant, lock its account row for share before claiming
  work. DROP ACCOUNT takes the exclusive lock and removes outstanding
  retirements in its transaction. Claim by deleting the exact table and
  account pair. Only a successful claimant deletes that tenant's counter
  rows, in the same transaction. A failed transaction leaves both for retry.
  After a committed delete, retry visibility with the saved commit timestamp.
  A missing table name never authorizes cleanup.

### Upgrade and rollback

1. Stop the 4.2.9 cluster and take a consistent full backup before starting
   any 4.2.10 service. Retain the corresponding 4.2.9 binaries.
2. Fresh bootstrap and the shared cluster migration in
   [#36273](https://github.com/matrixorigin/matrixone/pull/36273) install
   the journal when #36253 is included. Keep traffic stopped until catalog
   `4.0.6` advances from offset 5 to 6 in state 2. Verify the sys table and
   existing tenant views. Resume an interrupted upgrade on the same build.
   Unpublished development layouts may require a rebuild. Audit pre-upgrade
   orphans offline by account and physical ID. There is no automatic backfill.
3. Restart 4.2.10 with pending entries intact. Recovery does not require
   a successful final flush. Do not replay the journal independently from
   a tenant snapshot or delete pending entries by hand.
4. In-place downgrade is unsupported even when the journal is empty.
   To roll back, stop all target services, restore the full pre-upgrade
   backup and start 4.2.9. This discards all later writes, including DDL
   and its pending retirements.

Verify both crash points on a stopped copy of 4.2.9 data. Interrupt the
upgrade before readiness and check it completes once. Then kill the CN
after a committed DROP with a pending entry. After restart, both the old
counter and the journal row must disappear. Recreate the name and check
that new IDs stay distinct and unrelated counters survive.
