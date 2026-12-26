# 4.2.9-hotfix: load-aware placement of new Proxy connections

Owner: Proxy maintainers. Tracking: [#35456](https://github.com/matrixorigin/matrixone/issues/35456).
This standalone backport implements **only the new-login part** of
[#35473](https://github.com/matrixorigin/matrixone/pull/35473) (9ed77346ff) on
4598bcf3b8. The original design (c7f96387bd) included a stop condition if
moving existing sessions required a wider migration protocol. The hotfix
owner approved limiting delivery to placement after that condition was found.

## Scope decision

Many small label groups sharing eligible CNs can all select the same first
CN, even when each group is balanced in isolation. Keep the minimum count
within each eligible group as the first rule, then use this Proxy's view of
aggregate connections and sustained pressure. A global coordinator or an RPC
per login would add a new availability dependency. Routing to the lowest CPU
alone could concentrate small groups on a CN using a stale sample.

A pool already split 4/4 with 3/1 active sessions is **not** corrected by
new-login hints alone. On the old CN protocol, the Proxy replays deduplicated
SET statements rather than transferring a snapshot of user variables and role
state. In a two-CN control, an ordinary handoff changed a UUID and changed
a twice-incremented session variable from 3 to 2. New reasons to move existing
sessions would increase exposure. Do not add active or idle moves, change
the transfer target policy, or change CNs, authentication, or wire formats.
Existing migration limitations remain. Revisit moves only with a separately
reviewed state-preserving protocol.

## Routing and ownership

1. Preserve the current tenant and label rules, explicit plugin choices,
   breaker, cooldown, and half-open probes. A cache hit, a single eligible
   candidate and an explicit plugin selection bypass the tie breaker.
2. Under the existing manager lock, choose the minimum label-group count
   including placeholders. Among ties prefer fewer established plus pending
   connections on this Proxy, preserving existing candidate order on ties.
   Ordinary transfers reserve too but still select by label count alone.
   The chosen CN owns one pending slot until connection registration, failure
   or cancellation. A non-reserving path may not consume another login's slot.
   No lock spans a dial or handshake. Delete zero pending counters.
3. Observe the existing HAKeeper refresh; publish an immutable snapshot keyed
   by CN. Require two advancing high samples (>=90%) after establishing a
   baseline; clear at <=80%. Never extend freshness on a repeated tick.
   Expire at 30s and reset on changed uptime or tick regression. Only prefer
   a demonstrably cooler candidate within the same group minimum and at most
   one above the best total. Fall back to counts for inconclusive comparisons.
   A failed refresh does not block login on another RPC.
4. At most two linear passes over eligible CNs per new selection, O(CNs) per
   refresh, one live snapshot plus readers, counters bounded by outstanding
   selections. No new per-query accounting, goroutine, queue or persisted state.

## Rollout and verification

Both options default to true, as upstream. Start with `load-aware = false`
to keep the old policy, then enable on one Proxy. `resource-aware = false`
disables only pressure hints. Restart after configuration changes. Drain
sessions before restarting; an interrupted COMMIT requires reconciliation,
not automatic replay. For binary rollback remove both new keys and restore
the old Proxy. No change to CN/TN, data, WAL, catalog, or backup formats.

Test group minima, concurrent reservations, failure and cancellation, skipped
reservations, stale/invalid/conflicting heartbeats, concurrent refresh,
recovery probes and both switches. Run Proxy normal and race tests, focused
race stress, vet and incremental lint. On 50 compare same-limit two-CN
runs against 4598bcf3b8 with distinct labels, concurrent logins, persistent
sessions, disabled switches and rollback. Require improved aggregate balance,
no new SQL failures, no lost or duplicated acknowledged writes, bounded RSS
and throughput and p95/p99 within the agreed 15% budget. Separate login
evidence from existing-session migration controls.
