# COPY ALTER admission on 4.2.9-hotfix (revision 2)

Scope: #28319, #29208, upstream #33759 (906309a4b0), hotfix series
`fix/429-copy-alter-33759` on ebd6e677c7. No new storage format, table,
tenant privilege, or configurable feature. This is not a DATA BRANCH DELETE fix.

## Problem and choices

The system SNAPSHOT registry row exists even with no named snapshot.
An unrelated tenant's long transaction must not hold up an independent
COPY, while an incompatible snapshot/PITR publication must never pass a
shared holder. In 4.2.9, even the physical copy holds the global writer.

* Lower application concurrency bounds the queue, but still serializes copies.
* Moving only standalone copies before publication (#29798) leaves explicit
  multi-statement tenant migrations serialized. Removing the gate races
  owner creation and history reclamation.
* Follow the 4.2-dev protocol, including the exact-lock dependencies of
  #32987, instead of importing unrelated publication, restore, authorization,
  enum or optimizer features. Keep hotfix table replacement and task semantics.

## Invariants and failure handling

1. The transaction holds the source name, data and index locks through commit
   or rollback. Only independent ordinary pessimistic RC copies qualify.
   Standalone copies without prior DDL may defer exclusive admission. Explicit
   user transactions on nonpartitioned, nontemporary tables without incoming
   or outgoing FKs take a shared gate. Other paths retain exclusive admission.
   Recheck source ID and schema version under the advanced snapshot; abort
   on conflict. Do not repeat physical work under a retained publication lock.
2. Use the system registry point and matching owner keys in the same SQL lock
   group as competing operations. Exact points must not escalate to ranges or
   use a proxy representative. Carry exactness through planner, pipeline and
   remote lock owner. Split oversized batches under a common wait deadline.
   Retain partial acquisitions for transaction cleanup on timeout/cancel.
   Keep hotfix remote cleanup and route consistency; do not switch from
   proxy representation to direct ownership in the middle of a lock lifetime.
3. Give queued exclusive publishers priority over new exact readers.
   A promoter retains its shared lock while waiting for other holders;
   a competing promotion fails with deadlock. Preserve prior commit timestamps.
   Cancelled waiters cannot block later eligible readers. No extra background
   work, detached retries or independent lock lifetime.
4. Re-read protected owners before publishing. Preserve the successor edge
   and retention snapshot in the same transaction, retire only its source;
   ordinary DROP and GC must still check system and tenant history. Never
   create duplicate background indexing tasks for the temporary replica.

## Compatibility, limits and release checks

Use existing 4.2-dev protobuf field numbers (LockOptions.ExactRows 12,
plan.LockTarget.require_exact_rows 18, pipeline.LockTarget.require_exact_rows 13).
Absent fields do not request exact semantics. An old lock owner can report
success on promotion while retaining shared mode (old hotfix reproduced
three times). Require an explicit owner acknowledgement for exact locks
(Result.ExactRowsLocked, wire field 11), set only on completed acquisition.
After recording possible locks for cleanup, reject unacknowledged success
as a transaction conflict, including forwarded locks. Never retry as a
non-exact request. Do not require this acknowledgement for ordinary locks.

This check protects the lock RPC, not arbitrary mixed-version plans or
old background lineage collectors. During upgrades and rollback drain DDL
and transactions, isolate the old cohort from the new one before admitting
work, and finish CN replacement before TN. Allow a maintenance interruption.
Test mixed owner rejection/recovery as a defense against accidental overlap,
not as an endorsement of serving mixed DDL. No WAL or checkpoint migration.
Verify old readers and GC after downgrade, including tenant-only snapshots;
do not assume safe reclamation from startup alone.

One lock record per distinct owner key, bounded batches, transaction-owned
storage. Lineage scans scale with graph size and historical timestamps.
Concurrent COPY multiplies working sets; cap migration workers externally.
Do not enable 128 production workers based on synthetic small tables.

Require exact lock round trips, queue/promotion/timeout/cancellation race
tests, remote owner and proxy, mixed FK, ordinary DDL and DML controls,
and multi-CN SQL with a held transaction, commit, rollback, live snapshots
and historical reads. Compare old and candidate on isolated host 50; check
independent tenant completion, no silent wrong results, panic or residual
locks. Require separate release qualification for heavy tables, ordinary TP
P95/P99 (investigate >15% regression), resource peaks, upgrade/rollback and
post-rollback reclamation. Reject the hotfix if safe isolation cannot be
maintained. Do not merge or release as part of the backport.
