# 4.2.9-hotfix: Proxy load balancing backport

Review before implementation. Owner: Proxy maintainers. Tracking: [#35456](https://github.com/matrixorigin/matrixone/issues/35456).
Series: this design followed by one isolated hotfix PR adapting
[#35473](https://github.com/matrixorigin/matrixone/pull/35473) at 9ed77346ff to 4598bcf3b8.
The implementation PR must link the exact approved design commit.

## Problem and choice

With eight sessions on two CNs a 4/4 connection split can hide a sustained
3/1 split of four busy sessions. Small label groups also skew totals. Reduce
sustained skew **without** changing admissible targets, transaction boundaries
or the outcome of a client command. This is local to one Proxy, not a cluster
coordinator, a single-query splitter, or a cure for CPU throttling or Logtail lag.

- Keeping count-only placement cannot correct existing skew. Login-only hints
  avoid migration risk but cannot correct long-lived pools.
- Routing directly to the least busy CN can violate label fairness and cause
  oscillation with stale heartbeats. Do not add per-login RPCs or a coordinator.
- Use the upstream bounded policy with existing heartbeat information. Preserve
  upstream defaults and config dump: omitted load-aware and resource-aware mean
  true. Explicit load-aware=false disables both additions; resource-aware=false
  disables pressure hints only. Configure load-aware=false **before** the first
  production switch; enable initially on a single isolated Proxy after validation.

## Ownership and failure boundaries

1. Snapshot only eligible built-in targets from the current tenant/user/label
   rules. Explicit plugin choices remain authoritative. Never bypass drain,
   breaker, recovery probes or #34989 late-result fencing. Within the minimum
   label count, include pending reservations and break ties by Proxy totals,
   retaining fair order for ties. Manager owns reservations until registration,
   cancellation or failure, releasing once on every terminal path. Check login,
   auth, handshake, disconnect and transfer failure, including plugin delegation.
2. Publish immutable CN samples from the existing cluster refresh; no extra RPC.
   Require advancing ticks in the same incarnation, two high samples (>=90%),
   clear at <=80%, expire at 30s without progress. Invalid, missing, stale,
   conflicting or equal pressure cannot override count-based selection. Allow a
   cooler eligible alternative only within one total connection. Pressure alone
   cannot initiate a transfer. On restart rebuild state, never inherit history.
3. Only active, uncached built-in sessions are eligible for pool moves with
   rebalancing enabled. Count completed responses atomically per tunnel. Every
   tick snapshot registered sessions up to a sequence cutoff; release the manager
   lock before routing or taking tunnel locks. Group by eligible set, preserving
   per-label limits and ordinary corrections. An active session needs at least
   max(2, ceil(interval in seconds)) completions. Low nonzero traffic is neither
   idle nor active (#35781); do not tune this in the backport. Require skew >=2
   and a feasible pair in two consecutive samples. Per pool permit one active
   move, then two intervals of cooldown, or at most eight improving idle moves.
4. Carry only the required routing snapshot, registration sequence, origin and
   drain-vs-rebalance intent protections of #33569, failure deferral of #33389,
   and safe response guard of #34356. Do not import separate PHP/authentication
   changes or broaden obsolete-route migration. No manager lock across I/O.
   A move is a best-effort hint expiring within one interval. Reject on full
   delivery queue, stale sequence, changed target set, unhealthy destination,
   busy locks, conflicting intent or closure. Drain wins. At execution recheck
   the live registration and route. Idle requires no request in flight. Active
   may await the next safe response, never transfer during a command, ambiguous
   packet stream, multi-result response or transaction. Validate this against
   the hotfix response classifier, not just a timestamp. One transfer owns the
   tunnel; clear ownership on success, timeout, close and failure. Keep normal
   transfer deadlines and preserve the source until successful handoff; close
   an unsafe connection rather than replaying SQL or guessing a COMMIT outcome.
   Preserve session state, prepared statements and connection ID. Block if this
   requires a wider protocol or authentication change.
5. Bound history to the preceding pass and live eligible pools, at most quadratic
   CN pairs per pool. Per pass snapshot O(sessions), resolve once per label/user,
   rank candidates O(C log C) per pool plus feasible pair/group checks. On the
   response path only constant accounting; no per-query metric labels, new
   workers, RPCs or unbounded queue. Keep stop/cancel independent of transfer.

## Compatibility, rollout and acceptance

Proxy-only. No storage, catalog, auth, backup, WAL, heartbeat or client wire
format change. Old CNs without usable samples fall back to counts. Old and new
Proxies track independent pools; don't assume shared accounting. Drain sessions
before restart. Restart with load-aware=false to revert policy; for binary
rollback remove both new config keys, restore previous Proxy and reconnect.
Do not retry unknown commits. No database restore or CN/TN upgrade required.

Before delivery: focused deterministic tests for points 1-5 (including stale
delivery after reconnect and concurrent drain), Proxy package normal/race,
adaptive focused race, vet and incremental lint. On 50 only, isolated two-CN
SQL tests with active transfer and cache off: 4/4 sessions, active 3/1 and
1/3 must converge to 2/2, tied and single busy controls must not churn. Check
cache-on, plugin routing, multiple labels, two proxies, old/missing samples,
target loss, refresh delay, cancellation, session variables, prepared statements,
transactions and interrupted COMMIT against an independent journal. Require zero
misroutes, lost or duplicated acknowledged operations, new SQL errors in stable
operation or leaked reservations. Compare with 4598bcf3b8 at identical limits:
throughput, login and query p95/p99 within 15%, bounded RSS, no new timeouts.
Measure CPU split, transfer attempts/failures and cooldown; disable on regression.
Exercise config rollback and binary rollback before widening. Proxy maintainers
own rollout and sign-off; stop for review if any prerequisite exceeds this scope.
