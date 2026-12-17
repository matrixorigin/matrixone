# AUTO_INCREMENT and prepared session migration on 4.2

## 1. Scope and review triggers

PHP compatibility series #34155 brings two design decisions to 4.2 in
#34583. Both meet complexity triggers.
The allocator also crosses the 500-line threshold in incrservice alone
(787 additions and 351 deletions excluding tests).

| Owner | User-visible failure to prevent | Design trigger |
| --- | --- | --- |
| #30466, SQL compiler, incrservice and storage | An INSERT uses a range reserved before an ALTER reset, or exhausts a small integer column by reserving the same block twice | New ALTER capability, persistent catalog state, cross-service concurrency and recovery |
| #30909, Proxy and frontend | A PHP connection moves to a CN with different transaction defaults, or waits forever after a failed reply | Change to session ownership, wire response tracking and transfer lifecycle |

The other routine PHP compatibility fixes in #34583 correct behavior within
existing contracts. They introduce no separate ownership or protocol change
and are ordinary bug fixes outside this gate.

## 2. Review boundary

Review this file at its immutable commit in #34583. Record the revision,
reviewer and approval decision in the PR before implementation approval.
Re-review changes to the invariants below. The comparison uses 4.2 at
`2ef5a64067` and main at `c581b52fb0`. @XuPeng-SH approved the design in
[review 6365527010](https://github.com/matrixorigin/matrixone/pull/34583#pullrequestreview-6365527010).

## 3. Contracts and verification

### #30466 — choose the next value once per table epoch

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
   A stale writer must retry from fresh metadata.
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
   Every caller waits with its own context.
   Recheck ownership under the mutex before publishing and signal waiters on
   every exit. For a durable grant with CommitVisibilityError retain the
   range, CommitTS and waiter. The SQL store first retries visibility for
   up to 30 seconds in a detached context. If visibility still fails, the
   column cache retains the grant. Each later attempt uses the context of
   the operation resuming it, with a 30-second cap. Never issue a second
   allocation for that grant.
   If a later column fails, keep the reserved prefix and resume at the
   unfinished column. Uncommitted failures follow transaction rollback.
6. SHOW TABLE STATUS uses CurrentValue. On a miss, read offsets unlocked
   with a three-minute timeout that honors earlier caller deadlines.
   Caller cancellation and service shutdown interrupt the read. Recheck
   the cache and pending build under the mutex. Join a racing reservation
   to report its next value. Metadata reads never initiate reservations.

The allocator buffers 1,024 actions for a single consumer. When the queue
fills, producers wait for space, caller cancellation or allocator shutdown.
Cancellation returns the context cause and shutdown returns a retry error.
A detached visibility wait can therefore delay unrelated queued actions.

Space scales with resident table columns, active reset owners and in-flight
build keys. Each unfinished column retains at most one pending grant.
Warm inserts use the existing range cache. The service owns one goroutine
per active cold build key, even if the first caller leaves. Waiters share
its completion channel and receive the same storage error if the build fails.
Close stops admission and cancels cold builds and CurrentValue miss reads
before joining builders without holding the mutex. Shutdown returns
ErrTxnNeedRetryWithDefChanged to callers whose contexts are still active.
Close then retires caches and closes the allocator and store.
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
| One tinyint reservation, no lost grants or stuck waiters, SHOW sees the next value | `pkg/incrservice` — TestColdEpochSharesTinyIntReservation, TestColdEpochWaiterLifecycle, TestColdReservationSurvivesCommitVisibilityError, TestColdReservationSurvivesHiddenKeyFailure, TestCurrentValueRechecksColdReservation |

Before rollout, also restart after a committed reset and restore a matching
snapshot. Verify the next generated key exceeds the stored maximum and no
old-epoch writer succeeds.

### #30909 — keep an unreplayable session on its CN

The MySQL 8.0 classic protocol orders commands and replies. COM_STMT_EXECUTE
carries an ID and parameters. An OK does not reveal all session effects.
Replaying only previously observed SET text can silently change the next
transaction. Reconstructing SQL from parameters would require duplicating
CN semantics and retaining client data.

| Event | Tunnel transition |
| --- | --- |
| First packet of a response-bearing command | Claim one slot once. Track result, prepare metadata and local infile phases through the final reply, including MORE_RESULTS. Overlap makes attribution ambiguous and prevents reuse. |
| Binary EXECUTE | Set replayUnsafe immediately. Completion frees the slot but the session stays pinned even on ERR or later CLOSE. Indirect EXECUTE and CALL also lack a safe SET journal. |
| Direct SET | Stage one pending entry. Only the expected successful reply sequence confirms it. A failed prefix or result-count mismatch makes replay unsafe. |
| Silent COM_STMT_CLOSE or SEND_LONG_DATA | Claim no reply slot. Set silentPending until an ordered response establishes a boundary. An ambiguous ERR poisons replay and reuse. QUIT cannot prove the boundary. |
| COM_STATISTICS | Consume its single text or error packet and preserve the prior transaction state. |
| Proxy consumes KILL locally | Release only the slot claimed for this command. No CN reply will arrive. A pipelined generation remains unsafe. |

The server pipe reserves at most one transfer barrier after the tracked
request ends outside a transaction with transfer intent. It serializes
WaitGroup Add against client Wait with transferMu. The client holds that
mutex while waiting and checks transferFailed before forwarding. The
server never takes that mutex to release. After forwarding the response
and attempting synchronous transfer it releases once. On write failure,
cancellation or early return, deferred cleanup publishes failure before
Done. A queued QUIT wakes and stops. A refused migration can leave the
original connection serving requests. It is distinct from a failed write.

The request tracker adds constant space per tunnel and no command queue
or worker. The SET journal retains up to 64 KiB of confirmed SQL per
client. Within each interval between ordering barriers, an identical
literal SET moves to the end in a linear scan. Expression and parser-mode
barriers retain their place and cannot be crossed by coalescing.
The cap and these tighter replay rules harden the approved design, which
specified unbounded retention and universal duplicate movement. Journal
overflow, uncertain completion, or a replayed write with unproven inputs
pins the session. Pinning reduces load-balancing options for long-lived clients. Transfer
refusal leaves session data on its owning CN. Backend pooling independently
requires clean reply attribution and normal reset and tenant checks. Replay copies
the confirmed journal under the boundary lock, then releases it before
network I/O. Each migration attempt copies and replays all retained entries
in order, with work linear in entry count and SQL bytes sent. On transport
failure close the tunnel, inspect proxy errors and reconnect with a fresh
session. Do not retry an execution whose outcome is unknown.

4.2 already contains #34356 (`bf93e48cd3`). Extend its request boundary
and pipe synchronization in place. Main tracks statement IDs, CLOSE
tombstones and pending long data for CN reconciliation. This branch accepts
pinning without importing that protocol. No new packet, configuration,
persisted session or upgrade migration is required. Shutdown drops tunnels.

Run these tests under race detection in `pkg/proxy` before rollout.

| Acceptance criterion | Tests |
| --- | --- |
| Binary execution stays pinned, direct SET confirms once, local KILL releases its slot | TestIndirectSetPinsMigration, TestSequentialSetRequestBoundary, TestTunnelRequestBoundaryTracker |
| Silent traffic cannot confirm the wrong SET or permit early transfer | TestSilentCommandOrdering, TestSilentCommandErrorCannotConfirmSet, TestSilentCommandTransferBarrier |
| Statistics preserves eligibility and a failed or canceled write wakes QUIT exactly once | TestCOMStatisticsPreservesTransferEligibility, TestStatisticsWriteFailureReleasesQueuedQuit |

## 4. Decision record

- Scope covers both subsystems in #34155 and #34583 under the triggers above.
- Proposed tradeoffs are epoch-fenced range reuse with possible restart gaps
  and conservative session pinning with fewer migration opportunities.
- @XuPeng-SH approved the design in review [6365527010](https://github.com/matrixorigin/matrixone/pull/34583#pullrequestreview-6365527010).
  No technical question is deferred to implementation.
- Check implementation deviations against this record after design approval.
