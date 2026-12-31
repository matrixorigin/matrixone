# Recovering GC after an unclean CN exit

A CN can continue serving an existing SELECT after HAKeeper stops routing
requests to it. Before reclaiming a global checkpoint, the TN asks both
listed CNs and retained CN processes about their active snapshots.

Automatic GC protects object versions whose lifetime overlaps a reported
reader snapshot. An idle transaction can retain the versions visible at
its snapshot while GC reclaims versions created and retired later. After
the reader ends, a subsequent eligible global checkpoint can reclaim
the retained versions. A statement keeps its authorization snapshot
between independent reads, even when it has no open transaction. The
manual command still uses the minimum, including live admissions.

A missing response, a different process generation at the same address
or a CN that has yet to apply the checkpoint end prevents reclamation.
An incomplete snapshot report also defers the pass, even if its minimum
is empty or newer than the checkpoint. Upgrade CNs before the TN. Wait
for old generations to drain before expecting automatic GC to resume.
Incomplete reports can also occur when a CN has over 4,096 old
snapshot points, when the TN receives over 65,536 points, or when a
statement has advanced too many times to account for every old view.
Look for GC-deferred-incomplete-reader-snapshots and check old transactions
before investigating missing generations.

## Diagnose a stalled checkpoint

Read `GetClusterDetails` from HAKeeper. `CNStores` contains current members.
`RetainedGCReaders` contains processes that left membership without reporting
a completed drain. Each entry identifies a UUID, query address and
`ViewMetadataAdmissionGeneration`. Retention survives HAKeeper restart and
has no time limit. Repeated crashes can accumulate entries and delay object
and checkpoint cleanup across the cluster.

- For a live process, restore connectivity to its query service and HAKeeper.
  The TN can poll the old process even before it rejoins. Once its readers
  finish, it no longer pins the checkpoint. The same generation rejoining
  moves back into the ordinary member list.
- A graceful CN shutdown reports the drain after ingress and active work
  stop. Its route may remain visible until normal membership expiry.
  HAKeeper persists the highest retired generation per CN UUID so a late
  heartbeat cannot bring back a retired reader. Older readers still
  registered under that UUID keep their protection until individually
  drained or fenced.
- A crash or a lost final heartbeat may leave an unreachable process in
  `RetainedGCReaders`. Follow the recovery procedure below only after
  verifying that this exact process can no longer read shared storage.

## Confirm retirement of a fenced process

1. Use the deployment control plane to verify termination of the old process
   or permanently fence its access to storage. A timeout, an unreachable
   address, or a replacement using the same UUID is insufficient. If the
   process could resume, keep the protection.
2. Re-read `RetainedGCReaders` and match the UUID and nonzero generation
   against the fenced process. Using the administrative
   `logservice.ProxyHAKeeperClient`, submit the pair together.

   ```go
   err := client.DeleteCNStore(ctx, pb.DeleteCNStore{
       StoreID:            reader.UUID,
       FencedGCGeneration: reader.ViewMetadataAdmissionGeneration,
   })
   ```

   Here `pb` is `pkg/pb/logservice`. Never omit the generation. A zero
   generation invokes ordinary route deletion.
3. Check the error and read back the membership. Confirm the retained pair
   has disappeared and any replacement is still listed. Current members,
   unknown pairs and repeated requests do not change the retirement state.
   The next eligible GC pass checks all
   remaining readers before deleting files.
