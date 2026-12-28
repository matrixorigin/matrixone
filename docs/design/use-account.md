# USE ACCOUNT

[MOI requirement #36262](https://github.com/matrixorigin/matrixone/issues/36262) · [4.2-dev implementation #36264](https://github.com/matrixorigin/matrixone/pull/36264) · main counterpart tracked by the same issue

## Decision and scope

The MOI requirement owner chose a trusted management connection, selection by
account name, and whole-transaction rollback on suspension. MOI had thousands
of QA connections across tenant pools and needed compensating writes for work
that belongs in one database transaction. One pool per cluster can serve this
work. MatrixOne can cover transactional DML within that cluster. External
services and DDL retain their existing transaction semantics.

Only the management service holds the authenticated `sys:dump` credentials.
Do not expose that pool to tenants, proxy arbitrary client SQL through it, or
use untrusted strings to build identifiers. A tenant user named dump has no
switching capability. The caller must already be trusted to operate every
target. Selection changes execution account ID like the internal SQL executor,
preserving the login identity, roles, authorization catalog, and transaction
owner. It never prompts for another password. Changing the authenticated user
would discard the transaction being shared.

```sql
BEGIN;
USE ACCOUNT tenant_a;
INSERT INTO app.orders (id, amount) VALUES (42, 100);
USE ACCOUNT tenant_b;
INSERT INTO app.ledger (order_id, amount) VALUES (42, 100);
COMMIT;
USE ACCOUNT sys;
```

Send a top-level statement via COM_QUERY. Names follow identifier rules,
including backticks, with no numeric ID form. Some mysql clients interpret
USE locally. Use `mysql --binary-mode` for noninteractive scripts with those
clients. While a non-sys account is selected, use queries, transactional
DML, transaction control, ordinary database selection, session variables,
temporary tables, prepared statements and diagnostics. The server checks
prepared SQL before planning and again on execution. It rejects management
operations including snapshots, PITR, role changes, permanent DDL and
`SET GLOBAL` before implicit commit. Return to `sys` for system administration.
A snapshot bound to the login account in a tenant catalog would otherwise
let a separate tenant login read system data after the management session ends.

## Session and transaction ownership

- The frontend resolves the name in the system catalog and accepts only an
  open account. Remember its ID and version. An unsuccessful switch leaves
  the selection intact. If the target is missing or closed, fail the
  statement and roll back the whole transaction, including earlier writes
  in other accounts. A change clears the default database, prepared
  statements, privileges and cached plans. Reselecting the same generation
  keeps the database. Drop temporary tables before switching.
- The selected account survives commit and rollback. A successful change of
  login, connection reset or disconnect releases it. A switched connection
  stays on its CN. Every statement in a multi-statement request must use the
  current selection. Role rules always use the login catalog.
- A transaction retains every selected account it uses, including previous
  selections after switching to another account or back to sys. The frontend
  owns this set until commit, rollback or session teardown. Repeated use of
  one generation needs one entry. Savepoints cannot revive a retired account.
- Suspension or deletion invalidates that generation. The existing CN
  account notification must reach transactions involving the target even when
  the login belongs to sys. Abort the entire transaction, release its locks,
  and report failure to the management client. An idle client must learn of
  a server-initiated rollback before executing further work. A later OPEN
  cannot revive that transaction. A dropped and recreated name must be
  selected explicitly. Between transactions reject stale use, permit explicit
  restoration to sys or reset, and never redirect failed work to sys.
- DROP can wait for existing DML locks. Its notification follows successful
  deletion. To interrupt transactions before deleting a tenant, suspend it
  first.
- A notification can be delayed or lost. Check the participants at the
  commit boundary against committed system state independent of the user's
  snapshot. Serialize the decision with administrative changes to the same
  account rows. A suspension that takes effect first prevents commit. If
  commit wins, suspension affects subsequent work. Holding those locks from
  the first USE would let an idle transaction block suspension.

The additional state is proportional to distinct accounts in active management
transactions. Idle selections retain one identity. Account changes use existing
CN notifications. Checks belong to statement and transaction boundaries,
never the row loop. Ordinary sessions need no extra catalog reads. Cleanup
is owned by the existing transaction and connection paths, including errors,
cancellation and server shutdown.

## Pool contract and deployment

Reserve a single physical connection for the complete operation. In Go, use
a dedicated sql.Conn, begin the transaction on it and keep it reserved through
cleanup. Check every switch and stop on the first error. Roll back on failure,
then restore sys or reset before returning the connection. Close alone may
return the same selected session to another borrower. USE ACCOUNT sys does
not reset arbitrary session variables. After timeout or cancellation use a
fresh bounded cleanup context. Discard the physical connection if cleanup
cannot be confirmed. Resolve an unknown commit outcome before retrying.

Use the repository's shutdown upgrade procedure. Enable the MOI path only
after every CN serving the pool supports it. Mixed-version routing is outside
this contract. On rollback, stop new work and drain the pool first. No new
wire command, CN–TN protocol, persistent format or restart state is needed.

## Acceptance

Run the tenant BVT both independently and after the temporary table group.
Verify independent tenant login visibility after commit and rollback. Suspend
A from a separate connection after writes to A and B, including after a switch
to sys. Require a failure, reopen A and check that neither write survived.
Also cover retained selections, deletion, reuse after errors, stale notifications
after reopen, implicit commit and multi-CN delivery. Check pool reuse under
ordinary SQL failures and cancellation through a real driver.
