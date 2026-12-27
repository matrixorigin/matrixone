# Protecting active reads during checkpoint GC

A CN that loses its HAKeeper heartbeat can still read shared storage. In
#36104, a merge replaced 32 objects while a SELECT still needed them. The
routing table could contain only an idle CN by the time TN reclaimed the
old objects. The reader failed with error 20405.

## Safety contract

For the exact global checkpoint selected for deletion, an active snapshot at
or before its end blocks reclamation. The check applies even if the cleaner
has already scanned the entire window. Missing membership, an incomplete
identity, an unavailable process or a failed probe also leaves the GC
watermark and compaction unchanged. The next pass retries. A grace period
cannot establish that an existing read is finished.

Before starting its engine, each CN registers a random process generation,
service ID and query address in HAKeeper. Registration requires a committed
acknowledgment. The registry survives Raft replay and snapshots. Routing
expiry has no effect on it. A new process using the same address and ID gets
its own entry. Every routed process must have an entry, and every reply
must identify the expected process. A live, disconnected reader can become
idle and let GC proceed without rejoining routing.

A successful shutdown closes ingress, stops producers, joins frontend,
pipeline and engine work and checks for outstanding snapshots before
releasing that exact entry. A lost acknowledgment or failed shutdown can
leave an entry behind. Admission fails at 4,096 entries rather than evicting
unconfirmed processes. Heartbeats never add entries. Duplicate commands
are idempotent, and retirement invalidates old registration attempts.

A user transaction can acquire a snapshot while waiting for an execution
slot. The CN samples queued readers before active readers. A promotion
publishes the transaction to the active set before releasing the queue
lock. This protects the original SI snapshot across admission. RC can
advance its snapshot at the first statement. Cancellation releases the
queued snapshot without consuming a slot.

## Remote execution and checkpoint admission

The coordinator can release a transaction before an RPC has finished on a
worker. Each fragment acquires a local snapshot pin before the logtail wait.
A pipeline owns that pin until its handler exits. A decoded shard reader
owns its pin through the last read and process cleanup. Independent pins
allow multiple fragments to share a transaction ID. Failed admission drops
the pin immediately. No normal transaction needs an extra RPC.

A pin alone misses requests that arrive after the worker has been sampled.
For a candidate checkpoint ending at E, TN uses one ten-second budget.

1. Read the authoritative roster and sample every generation. If the
   minimum is at or below E, leave the window intact. The coordinator can
   still legitimately dispatch more work using that snapshot.
2. With no remaining such owner, advance the remote admission cutoff
   through E in HAKeeper. This costs at most one new replicated state
   change per advancing checkpoint. The revision and cutoff must still
   match when a CN registers. A new CN installs the cutoff before accepting
   requests. If the registry already covers E, skip directly to step 3.
3. Read the current roster, including any new generations. Every endpoint
   must match the target identity before installing the fence. The worker
   serializes the fence with admission under one mutex. An existing
   fragment keeps its pin and delays GC. A late fragment at or below the
   fence fails before opening a table. Check both the acknowledged cutoff
   and the minimum for every generation before deleting anything.

Partial progress may leave a conservative cutoff. A retry repeats the
final sweep. It cannot authorize deletion from the cutoff alone. This
assumes ordinary local snapshot admission does not backdate a new live
transaction into a reclaimable window. Historical object retention for
explicit time travel remains the responsibility of snapshots and PITR.
This design covers background reclamation and leaves the SQL retention
policy unchanged.

## Operation after an unclean exit

An unreachable reader can stall GC across the cluster. Monitor shared
storage growth and the TN log fields `start-gc-watermark` and
`end-gc-watermark` on `GC-TRACE-PROCESS`. Compare the generations named
in the GC failure, CN startup logs and this query as sys moadmin.

```sql
SELECT mo_ctl('cn', 'gc_readers', 'list');
SHOW BACKEND SERVERS;
```

1. Restore connectivity for a live CN. Let active work finish. A missing
   route, a failed connection and a replacement at the same endpoint are
   each insufficient to establish that the process is dead.
2. For an unclean exit, independently verify termination or isolation of
   that exact process and fence its shared storage access through the
   deployment control plane. Prevent it from resuming. Record the evidence
   and the generation with the incident. If there is any doubt, stop here.
3. Read the registry again. Confirm all three fields against that evidence.
   Once the old route has expired or been replaced, the system administrator
   may attest to fencing with the following command. Replace all placeholders
   with the exact values. Incorrect attestation can cause data loss.

```sql
SELECT mo_ctl('cn', 'gc_readers',
  'retire-fenced <CNID> <Generation> <QueryAddress> CONFIRM-PROCESS-AND-STORAGE-FENCED');
```

4. By default a registered replacement must answer at the old address.
   A connection error or a two-second probe timeout blocks retirement.
   For a permanently offline address, first verify the external fencing
   record for the exact process. Only then append ` offline-fence=<record-id>`
   inside the parameter string. This permits a connection error or probe
   timeout while the command itself is still active. It cannot override a
   canceled or expired command, a live reader, an unidentified reply or a
   matching route. Use a non-secret record ID of 1 to 128 ASCII characters.
   Start with a letter or digit and use only letters, digits, dots, hyphens,
   underscores and colons. The CN logs the reference and caller. The
   operator is responsible for its validity. MatrixOne cannot verify the
   external record.
5. After a timeout, inspect the registry again before retrying. A missing
   entry needs no further action. Verify that any replacement is still
   registered. Check that the GC watermark advances after the next
   eligible checkpoint and all older readers finish.

## Upgrade, restore and rollback

Perform a planned shutdown for 4.2. Drain queries and stop all old CNs
first. Upgrade HAKeeper, TN and every CN together. Compare the registry to
the deployment inventory and verify replies before normal traffic resumes.
Mixed versions cannot establish this invariant. An old CN can return an
empty minimum after observing an unassigned transaction.

Preserve the registry and its cutoff on normal HAKeeper or TN restart. A cold restore
requires complete isolation of the old deployment and its access to the
restored storage. Verify the timeline, inventory and process identities
before permitting reclamation. Never use an old roster as evidence that a
process in a different deployment has finished. Before downgrading, stop
admission, drain and account for every registered generation. Old binaries
cannot safely replay new Raft commands. Use a consistent pre-upgrade restore
point with the old binary set, with the new deployment fully fenced.
