# Legacy CN session retirement in a stopped 4.2 upgrade

- Status: draft, pending independent design approval
- Revision: 1
- Issue: [#30496](https://github.com/matrixorigin/matrixone/issues/30496)
- Implementation: [PR #34235](https://github.com/matrixorigin/matrixone/pull/34235)
- Review driving revision 1: [confirmation after an interrupted proposal](https://github.com/matrixorigin/matrixone/pull/34235#pullrequestreview-6330033248)

## Retirement authority

The 4.2 HAKeeper snapshot cannot prove that a legacy CN has stopped serving SQL.
Even when its registration expires or a new process claims its UUID, the old
process may still have sessions. Orphan GC needs authoritative evidence before
it can drop a table whose owner is missing from the inventory.

For the supported stopped upgrade, the deployment operator confirms that all
legacy CN processes have permanently stopped, including removed and
partitioned CNs, and disables their restart. The operator stops all old
HAKeeper replicas and enables the upgrade setting on the replacement replicas.
The setting defaults to off. This procedure supports stopped upgrades from 4.2.
A rollback to 4.2 uses the complete stopped backup.

Only HAKeeper Raft commits the confirmation. The first commit retires the
generationless legacy registrations and deletion evidence and persists a
one-time confirmation in the snapshot. Replays have no additional effect.
Modern generation evidence and overflow continue to gate GC. Legacy traffic
after confirmation invalidates the stop assumption and blocks GC. A sweep
still requires a complete current CN inventory.

## Confirmation and recovery decision

The checker proposes the confirmation while the setting is enabled and the
replicated flag is false. The proposer can time out after the entry commits.
The authoritative operator readback is the elected checker's linearizable
read of `StoppedLegacyCNSessionsConfirmed`. If true, it logs
`stopped legacy CN session confirmation verified` with the deployment ID and
Raft term. Each checker process reports at most once per observed leader term.
The checker uses its existing periodic state read. It sends no additional
read RPC and makes no further confirmation proposal after observing the flag.

The setting stays enabled across interruption until the operator observes
the readback. A subsequent elected process can report the same durable flag
after restart or failover. A failed proposal with an uncommitted flag remains
eligible for a later checker pass.
See the [upgrade guide](../guides/upgrade-4.2-to-main.md#retire-legacy-temporary-table-owners).

## Acceptance

- A restored 4.2.9 HAKeeper snapshot blocks orphan GC until confirmation. GC
  then reclaims the orphan and preserves the live table.
- An already committed confirmation is visible to a checker that did not
  submit it. A repeated checker pass in the same term emits no duplicate.
- Modern undrained generations, overflow and subsequent legacy traffic each
  still block GC.
