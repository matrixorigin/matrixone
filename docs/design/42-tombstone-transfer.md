# Tombstone transfer and failed output ownership in 4.2

## Problem and contract

Concurrent tombstone rewrites and data merge or flush can transfer one deletion
more than once, or overlook a deletion. A merged object must reflect every
committed deletion exactly once, including rewrites that overlap the two
transfer scans. Failure must not publish partial results or delete files owned
by a committed operation. See [#31853](https://github.com/matrixorigin/matrixone/issues/31853)
and the upstream [design and fix](https://github.com/matrixorigin/matrixone/pull/27278).
The original production duplicate's exact first writer has not been proven.

Concurrent copies of a CN merge request can pass an unlocked source check and
register the same output in different transactions. Rolling one back can remove
the other's catalog entry and file. The 4.2 backport must preserve released
data, use the existing catalog,
transaction and scheduler owners, and avoid restricting healthy work. The
existing flag does not distinguish a CN replacement from a TN copy; range
scanning or deduplication alone cannot infer that origin. The four-slot cleanup reservation in the initial backport violates the last
requirement: ordinary merge and flush jobs can fail admission when it fills.

## Deletion ownership and transfer

CN-created tombstone drops carry their origin on the drop version before it is
published. Rollback restores the previous version; WAL and checkpoint replay
preserve the origin. Appendable drop versions own their persisted rows, while
an immutable CN source continues to own rows copied by TN until a committed
CN drop supersedes that source. Range scans retain their existing timestamps.

A transaction entry records transferred source block IDs and row offsets across
both scan phases. Publish offsets to the set only after their transfer succeeds.
The 4.2 `NoTransfer` marker denotes a row absent from the merge snapshot and is
skipped; invalid mappings remain errors. On scan failure, close partial batches
and undo any transfer state created by the failed entry. The set is local to an
active entry and grows with the distinct deleted rows it actually transfers.

## Output lifetime

The producer owns fresh merge and flush output names until successful transaction
entry registration. It records each name before a write can publish, and on
error or panic settles its writers, releases temporary resources and deletes
unregistered outputs before leaving the existing task. After registration the
entry owns its outputs. Rollback stages exact names in the transaction and the
commit or rollback caller drains them after transaction completion, including
partial rollback during an otherwise successful commit. Pre-WAL, WAL and apply
workers do not wait for file deletion. Before rolling back catalog entries, the
existing table rollback owner first tears down each registered merge or flush
entry's transient transfer pages and delete maps; its normal forward rollback
then releases source and output catalog ownership. This prevents a retry from
inheriting a stale page or losing its new mapping. The extra entry walk occurs
only on rollback and performs no I/O. Entries that commit do no output cleanup
I/O; an otherwise successful transaction can still contain a partial rollback.
The scheduled task rolls back its private transaction on a panic before commit,
while it owns the input scopes, then preserves the panic. Once commit begins,
retain files when its result is uncertain.

CN may clean its own fresh output before sending it. After dispatch, a request
cannot prove that its file name is exclusive, even after registration: another
request could have been accepted, or could register the same name after rollback
releases the catalog entry. Keep and report CN-produced outputs on rejection and
rollback. Temporary booking files are disposed of separately after consumption.

Catalog admission must independently protect logical ownership. Under the
existing object-list lock, revalidate the source version observed by the drop
conflict check before publishing its drop. Reject an output object ID already
present in the target table before live creation; replay retains its existing
replacement semantics, and different tables may intentionally share physical
objects. Do not hold the catalog lock while waiting for a transaction or doing
file I/O. Serialize CN merge writes within the same transaction through the
existing transaction-service lock; ordinary writes retain their current path.
A busy merge admission uses the existing retriable shard-not-found response.

An admission failure before mutation leaves the transaction usable. If a CN
merge fails or panics after staging a catalog mutation, retain its first failure
on the existing transaction store. `Freeze` returns that failure before WAL,
so the normal commit caller rolls back the transaction rather than committing
partial source drops or outputs. The per-transaction error is allocated only on
this failure path. The payload's producer snapshot must match the incoming
transaction request snapshot, and an already loaded TN transaction must not
start after that producer snapshot. Reject a mismatch before mutation, so an
older merge output cannot omit newer deletes. Normal CN merge production already
supplies that snapshot. This is not a durable request-deduplication protocol.

Flush snapshots use stable input object names. A child is eligible only for a
live in-memory appendable input; track attempts at the actual write. On definite
abort, cancel and join all children, roll back staged catalog changes and delete
only attempted snapshot files while the task still owns the input scopes.
Committed snapshots and historical readers retain their files. A subsequent task
can reuse the same name after the previous task releases its scope. The object
writer may replace an abandoned same-name file; a final error alone does not
identify its generation.

Cleanup uses the existing file service with one two-minute operation deadline
and up to three attempts per name, independent of a canceled request. The
deadline bounds elapsed time only if the provider honors cancellation. A missing
file is already settled. Exhaustion
is logged with the filename and does not overwrite the transaction's result.
The failing producer or transaction caller may be delayed by the cleanup budget;
slow storage can therefore delay other work sharing that producer pool. No new
scheduler, reservation, worker or durable queue is needed. The transient name
list is bounded by outputs of active failed transactions. Cancellation and
joining cannot guarantee removal after a process crash, permanent file-service
failure, a remote write completing after cancellation, or any failed CN merge
after dispatch whose file ownership is uncertain. Checkpoint GC cannot recover unpublished names; durable orphan reconciliation is outside this fix.

## Upgrade and operation

4.2.9 writes no CN-drop bit in the reserved object-stat flag byte. The new bit
uses an unused position without changing object-stat width. Old clear-bit CN and
TN drops are indistinguishable, so historical provenance is not reconstructed:
the new scanner can return a retained clear-bit source that 4.2.9 skipped.
Shutdown upgrade ends old active merge/flush windows; new windows start after
restart, so retained pre-upgrade source creation timestamps precede their scan
ranges. This does not retroactively repair duplicates already persisted. Newly
committed CN drops persist their provenance in existing WAL and checkpoint
records. Shutdown upgrade, restart and restoring a pre-upgrade backup must read
old objects and support new writes; no mixed-version
operation or downgrade is supported. Take a backup before upgrading and restore
it with the old binary if rollback is necessary; post-backup writes are then lost.
No protocol gate or catalog migration is introduced.

## Validation

Exercise CN-to-TN and CN-to-CN rewrites, cross-phase overlap and replacement-only
deletes, rollback and replay, invalid mapping and `NoTransfer`. Use real rows
and both merge and flush. Open an artifact written by the published 4.2.9 release
on the upgraded binary with retained CN and TN drop histories; check old reads,
new deletes, WAL and checkpoint restart, and restore a release backup. Exercise
simultaneous and repeated CN payloads, including disjoint sources sharing an
output ID; ensure a losing request cannot remove the winning catalog entry or
file. Test an admission failure after an earlier mutation followed by commit,
and reject a producer/request snapshot mismatch without catalog mutation. Hold
rollback at the ownership boundary and verify a retry cannot publish until old
transfer state has been removed; its new mapping must survive old rollback.
Test a
committed snapshot alongside a failed writer and same-scope retry. Inject
publication error and panic, cancellation, scheduler shutdown, pre-WAL failure
and partial rollback; use barriers to show slow deletion does not block unrelated
transaction processing. Run the existing concurrent CRUD and flush regressions
with race detection. Check the existing security and file-service boundaries
remain unchanged; no new external input or authorization path is introduced.
