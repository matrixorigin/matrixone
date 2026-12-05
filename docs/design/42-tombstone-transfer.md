# Tombstone transfer and failed output ownership in 4.2

## Problem and contract

Concurrent tombstone rewrites and data merge or flush can transfer one deletion
more than once, or overlook a deletion. A merged object must reflect every
committed deletion exactly once, including rewrites that overlap the two
transfer scans. Failure must not publish partial results or delete files owned
by a committed operation. See [#31853](https://github.com/matrixorigin/matrixone/issues/31853)
and the upstream [design and fix](https://github.com/matrixorigin/matrixone/pull/27278).
The original production duplicate's exact first writer has not been proven.

The 4.2 backport must preserve released data, use the existing catalog,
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
workers do not wait for file deletion. Entries that commit do no output cleanup
I/O; an otherwise successful transaction can still contain a partial rollback.
The scheduled task rolls back its private transaction on a panic before commit,
while it owns the input scopes, then preserves the panic. Once commit begins,
retain files when its result is uncertain.

CN may clean its own fresh output before sending it. After dispatch, an error in
one TN request does not prove that an earlier or concurrent request did not
register the same names. Keep and report these outputs on an unsuccessful
pre-registration TN request; do not delete possibly owned files. The ordinary CN
sender retries only a shard-not-found result before storage handles the request,
but the receiver must remain safe on duplicate delivery. After registration,
definitive entry rollback owns cleanup. Booking files are temporary input and
are disposed of separately after consumption, not as evidence of output ownership.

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
failure, a remote write completing after cancellation, or an unsuccessful CN
request whose ownership is uncertain. Checkpoint GC cannot recover unpublished names; durable orphan reconciliation is outside this fix.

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
a repeated CN payload and confirm an accepted output survives the failed retry.
Test a
committed snapshot alongside a failed writer and same-scope retry. Inject
publication error and panic, cancellation, scheduler shutdown, pre-WAL failure
and partial rollback; use barriers to show slow deletion does not block unrelated
transaction processing. Run the existing concurrent CRUD and flush regressions
with race detection. Check the existing security and file-service boundaries
remain unchanged; no new external input or authorization path is introduced.
