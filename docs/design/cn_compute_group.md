# Compute groups for CNs

- Status: implemented
- Issue: [#25451](https://github.com/matrixorigin/matrixone/issues/25451)
- Replaces: `docs/rfcs/00000000_compute_group_execution.md` and its acceptance matrix

## Goal

Run the queries of a connection on a chosen set of CNs, for example 2 of 100.
A cluster that does not configure groups behaves exactly as it does today.

## Configuration

A CN gets its group from its own config file:

```toml
[cn]
compute-group = "analytics"
compute-group-account = "acc1"   # optional
```

| `compute-group` | `compute-group-account` | The CN serves |
|---|---|---|
| not set | not set | the same connections and queries as today |
| `analytics` | `acc1` | only account acc1, as group `analytics` |
| `analytics` | not set | every account that asks for `analytics` (shared group) |
| not set | `acc1` | nothing: the CN refuses to start |

- A group is all CNs with the same account and group name. Nothing else
  creates it, and it disappears with its last CN.
- CNs join and leave a running cluster as they do without groups. A CN joins its
  group with its first heartbeat, and the first CN of a group creates it. See
  "Joining and leaving".
- The identity is the pair (account, group). Two accounts can both have an
  `analytics` group, and these share no CN.
- With mutual TLS, the certificate of the CN must also name the group, see
  [the design](tn_connection_security.md#step-2-the-compute-group-in-the-certificate).
  Otherwise the config file alone decides.
- The values are read once at startup. No command changes them; `mo_ctl` label
  updates do not touch them. To move a CN, change the file and restart it.
- Group names use letters, digits, `_` and `-`, up to 64 characters, and are
  compared without case.

## Connecting through the proxy

The client names the group in the user name, where the proxy already reads
labels, or in a MySQL connection attribute:

```
mysql -h proxy -u 'acc1:user1?compute_group=analytics' -p
jdbc:mysql://proxy:6001/db?connectionAttributes=compute_group:analytics
```

If both are present, they must agree. `compute_group` is not used for label
matching.

1. The proxy looks for working CNs with (acc1, analytics).
2. If acc1 has no such group, it looks for a shared group `analytics`.
3. If there is none, the login fails: `compute group 'analytics' does not exist
   or is not available to account 'acc1'`. The text is the same if another
   account has the group, so a client cannot probe for names.
4. If the group exists but no CN in it can accept connections, the login fails
   with an "unavailable" error. The proxy never picks a CN outside the group.

Without `compute_group`, the proxy chooses among CNs that have no group, with
the same rules as today.

A connection keeps the group that it got at its login: both the account and the
name. If acc1 later gets its own group `analytics`, new connections use it, and
the connections in the shared group stay there. The proxy moves them only to
other CNs of the shared group.

The account name is not verified yet when the proxy routes. This is safe: the
CN authenticates the user and then checks the account itself, as below.

## Connecting to a CN directly

After it authenticates the user, a CN with a group checks:

1. If the CN has an account, the user's account must be the same. Otherwise the
   login fails.
2. If the client named a group, it must be the group of this CN.

The session then carries the CN's group, whether or not the client named one.
The same check runs for connections from the proxy. Internal service users
(task service, logger, proxy) are exempt, because the cluster needs them on
every CN.

## Running queries

The session's group always comes from the CN, never from the client.

- **Session on a CN with a group:** a multi-CN query uses only CNs of the same
  (account, group). Labels are not considered inside a group. There is no
  fallback to other CNs.
- **Session on a CN without a group:** CNs with a group are removed from the
  candidates. The rest is today's code.

Internal and background SQL follows the CN on which it runs. The planner still
decides whether a query needs several CNs. A small query runs on the connected
CN, which is in the group. `query_max_workers` still limits the number of CNs.

## Joining and leaving

A new CN needs no command. The proxy uses it after its next refresh (2 seconds
by default), and the queries of other CNs after theirs (10 seconds).

A CN that stops tells HAKeeper, and HAKeeper removes it 30 seconds after the
last heartbeat. A group exists from the registration of its first CN until the
removal of its last one. While none of its CNs can serve, for example during the
restart of the only one, clients get the "unavailable" error. They do not fall
back to a shared group with the same name.

Other CNs and the proxy can use a stopped CN until their next refresh, and these
queries fail. This is the same without groups. To avoid it, drain the CN first
with `select mo_ctl('cn', 'workstate', '<uuid>:2')`, wait until its connections
have moved and the refresh intervals have passed, and then stop it. The proxy
moves connections only inside the group, so the connections on the only CN of a
group cannot move and end with the CN.

## Implementation

The group and account are new fields next to the labels, not labels, because
label updates replace the whole label map.

| Place | Change |
|---|---|
| `cnservice.Config` | two settings and their validation |
| `CNStoreHeartbeat`, `CNStoreInfo`, `CNStore`, `metadata.CNService` | two string fields; the heartbeat fills them and HAKeeper copies them |
| `clusterservice` | the `ComputeGroup` type, its validation, and the lookup of the account's own group or the shared one |
| Proxy | read `compute_group` and make it part of the label hash, so that cached connections and rebalancing stay in the group; apply the group in new routing, transfer, cache reuse, rebalancing and plugin selection |
| Frontend login | the direct connection checks; the session keeps the CN's group |
| `disttae` candidate pool | keep only the CNs with the group of this CN, before the label rules |
| Task scheduling | see below |
| `SHOW BACKEND SERVERS` | show the group in the `Labels` column as `compute_group:acc1/analytics;`, and list the groups that the account can use |
| Scheduling EXPLAIN | the resolved pool is `compute-group:acc1/analytics` |
| `shardservice` | put no shards on a CN with a group |
| `util.AddressFunc` | internal connections avoid CNs with a group if there are others |

The label rules in `disttae/route` skip CNs with a group, so every caller of
these rules does too. Commands that address all CNs, such as `KILL`,
`SHOW PROCESSLIST` and cache control, stay as they are.

`UPGRADE ACCOUNT` through the proxy runs as `sys` on each CN without a group. It
changes the catalog, so the CNs with a group do not need to run it.

**Background tasks.** HAKeeper and the daemon task runner choose CNs by the
`account` label. A CN with an account and a group is treated as if it had that
account label. It runs tasks of its own account and no others. A CN in a shared
group runs none.

**Upgrade.** Upgrade the whole cluster, including the proxies, before setting a
group. An older proxy ignores the new fields and could send other connections to
a CN with a group; that CN would reject the wrong account.

## Limits

- **The group belongs to the connection.** An application that needs small
  transactions on one group and large queries on another opens two connections.
  A connection on a TP CN cannot send one large query to an AP group.
- **No default group.** An account that owns a group still has to name it, or
  its connections go to CNs without a group.
- **Keep some CNs without a group.** Ordinary logins, `sys` administration and
  background tasks need them. The proxy has no other place to send these.
- **Shards stay outside.** If sharded tables are in use, a query from a group
  reads their shards on CNs without a group.
- **No limit on load.** A group decides where queries run, not how many.
- **A shared group is open to every account.** It has no permission list.

A session setting or a statement hint can be added later on the same groups. It
would remove the first limit.

## Tests

1. No groups configured: the existing proxy, routing and scheduling tests pass
   unchanged.
2. Two accounts with the same group name: each reaches only its own CNs.
3. Unknown group, another account's group, and a group whose CNs are all
   draining: the login fails with the right error.
4. Direct connection: right account, wrong account, wrong group name, internal
   service user.
5. A multi-CN query from a group, and one from a CN without a group: EXPLAIN and
   the execution trace show only the expected CNs.
6. Transfer, rebalancing and cached connections stay in the group, also after
   the account gets its own group with the name of the shared one.
7. The first CN of a group joins and leaves a running cluster. A CN restarted
   with another group: new connections follow the new value.
8. `mo_ctl` label update: the group does not change.
9. Tasks: a dedicated CN runs only its account's tasks; a shared group runs none.
