# USE ACCOUNT

[MOI requirement](https://github.com/matrixorigin/matrixone/issues/36262)

MOI can share a connection pool across tenants in one MatrixOne cluster.
A client authenticated as `sys:dump` selects the execution account by name.
Backticks follow identifier rules. The server resolves the name against
`mo_catalog.mo_account` in sys and checks that the account is open at switch
time. A failed lookup leaves the selection intact.

```sql
BEGIN;
USE ACCOUNT tenant_a;
INSERT INTO app.orders (id, amount) VALUES (42, 100);
USE ACCOUNT tenant_b;
INSERT INTO app.ledger (order_id, amount) VALUES (42, 100);
COMMIT;
USE ACCOUNT sys;
```

If a write fails, roll back on the same connection. The selection survives both
commit and rollback. With Go's database/sql, reserve a single sql.Conn for the
whole operation, including cleanup after the transaction. Restore sys or reset
the session before returning it to the pool. Discard the connection if cleanup
fails. A driver may reuse session variables, so treat the pool as privileged
and keep credentials and SQL execution within the trusted service.

Send the statement as SQL via COM_QUERY. Some mysql CLI versions handle USE
locally and pass only the first word as a database name. When feeding a script
to such a client, use `mysql --binary-mode` in noninteractive mode.

## Session behavior

- Retain the authenticated principal, role, transaction owner and authorization
  catalog. Change the account ID for statement execution, including subsequent
  statements in the same request. The current account functions reflect the
  selected tenant.
- A change clears the default database, prepared statements, privilege cache
  and cached plans. Repeating the same selection keeps the default database.
- Drop temporary tables before switching. A switched connection remains on its
  CN while it has a non-default execution account. Reset, successful change-user
  and disconnect discard the selection.
- Ordinary DDL keeps its existing transaction rules. Cross-tenant atomicity here
  covers transactional DML. No changes to CN–TN interfaces or persisted data.

The regression script in `test/distributed/cases/tenant/use_account.sql` covers
access checks, same-name tables, rollback after a failed second write, commit
visibility through independent tenant logins, and session state.
