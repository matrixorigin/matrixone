# Operating restricted Instant ADD COLUMN

MatrixOne can append one nullable column without rewriting historical data.
Old rows read as NULL in the new column. A later change to the column default
affects future writes only. The account switch `enable_instant_add_column`
defaults to **OFF**. It controls admission of new Instant ADD operations.

## Before enabling

1. Complete the [stopped upgrade](upgrade-4.2-to-main.md) on all services.
   Keep a verified, complete pre-upgrade backup. Check the deployed builds on
   each compute node with `SELECT GIT_VERSION()`. Do not mix service versions.
2. Check the account, table definition, publications and CDC tasks. Use a
   persistent ordinary user table and a pessimistic, read-committed session
   with autocommit enabled. End any explicit transaction first.
3. Budget for COPY if the application omits the algorithm. For a large table
   with a strict maintenance window, request `ALGORITHM=INSTANT` explicitly.
   This avoids an unexpected rebuild. DDL still takes locks and can wait for
   concurrent transactions.

Use a single trailing nullable column with an omitted default or literal
`DEFAULT NULL`. Column positioning, compound alterations, non-NULL defaults,
NOT NULL, temporary or partitioned tables, CHECK constraints and foreign keys
in either direction are outside this path. Ordinary default/BTREE and UNIQUE
indexes are supported. Functional, full-text, spatial, vector and MASTER
indexes are outside this path.

A table covered by CDC or a publication, or a subscription table, is
ineligible. Published views can also exclude other tables in the database.
Check both directions before changing a publication or attaching a consumer
to an evolved table. The server rechecks the committed switch and coverage
at execution, including on an existing connection to another compute node.
The read barrier during admission determines which committed setting applies.
An OFF committed before that barrier prevents Instant ADD. An ADD already
past the barrier can finish after OFF returns. Drain outstanding DDL before
assuming that all Instant ADD activity has stopped.

## Enable for one account and verify

Use an administrator in the intended account. Record the previous setting
before changing it. The setting applies across the account. The example uses
a fresh scratch table in a selected test database and assumes the switch was
initially off.

```sql
SELECT @@global.enable_instant_add_column;
CREATE TABLE instant_probe (id INT PRIMARY KEY);
INSERT INTO instant_probe VALUES (1), (2);
SET GLOBAL enable_instant_add_column = 1;
ALTER TABLE instant_probe ADD COLUMN score INT DEFAULT NULL, ALGORITHM=INSTANT;
INSERT INTO instant_probe VALUES (3, 42);
SELECT id, score FROM instant_probe ORDER BY id;
SET GLOBAL enable_instant_add_column = 0;
SELECT COUNT(*), COUNT(score) FROM instant_probe;
DROP TABLE instant_probe;
```

Expect `(1, NULL)`, `(2, NULL)`, `(3, 42)` and then counts `(3, 1)`.
If the client stops midway, restore the account setting before cleanup.
For a persisted table, compare its catalog ID and live object names on both
sides of the ALTER during a quiet interval. An Instant ADD retains both.
Independent compaction can replace objects.

## Rejection, fallback and recovery

- An unsupported explicit request reports the reason. Check the setting,
  transaction mode, column definition and table eligibility before retrying.
  An implicit request can use COPY where supported. If eligibility changes
  after planning, automatic COPY requires the first transaction to roll back
  and release its locks synchronously. On a retryable error, check the schema
  before retrying the entire statement.
- To stop new Instant ADD operations, run
  `SET GLOBAL enable_instant_add_column = 0` in the affected account. Check
  the result on another compute node. Existing evolved tables still support
  reads, writes, recovery and compaction. Disabling the switch leaves their
  schema history in place.
- CLONE and snapshot RESTORE can materialize full rows for evolved tables.
  Reserve space for the copy. DUMP TABLE and LOAD TABLE reject evolved
  layouts. To return a table to ordinary dense storage, plan a full rewrite
  with `ALTER TABLE t ALGORITHM=COPY`. Check free space and dependent
  workloads first. Verify row counts, historical NULLs and new writes afterward.
- After the first Instant ADD, never point older binaries at these data
  directories. Neither switching off nor rebuilding a table makes a downgrade
  safe. Returning to the previous release requires restoring the complete
  pre-upgrade backup. Reconcile writes since that backup before switching over.

## Reproduce the qualification

Use a private Linux x86-64 host with Python 3.11+, PyMySQL, and an empty
scratch directory. Use the same [motr fixture](https://github.com/matrixorigin/motr/blob/5f05d4afd048b0c7e180dd5a3fa0d1799a9ef6a4/.github/qa/issue_31433_upgrade.py)
as the account upgrade test. Put that revision's `.github/qa` on
`PYTHONPATH`. Reserve ports 26701–26790 and run one test at a time. The
scripts start their own processes and leave the synthetic data, service
logs and `checks.jsonl` under the working directory. Use a short path for
Unix sockets. No existing cluster is required.

Use [v4.2.9](https://github.com/matrixorigin/matrixone/releases/tag/v4.2.9)
asset `mo-v4.2.9-linux-x86_64.zip` with SHA-256
`7d567c88cdcc1ea610e122df67340941865a8116ea876f17eb775855dd072737`.
Extract its libraries beside the service. Build the target with its Git
commit embedded. Set `MO` to the checkout, `OLD` and `NEW` to absolute service
paths and `SHA` to the full target build commit.

```sh
python3 "$MO/test/manual/issue33035/recovery.py" "$OLD" "$NEW" "$SHA"
python3 "$MO/test/manual/issue33035/admission.py" "$NEW" "$SHA"
python3 "$MO/test/manual/issue33035/benchmark.py" "$NEW" "$SHA" 15
```

The recovery test stops the released services before starting the target
on the same data. It checks a persisted object, a post-checkpoint write,
the old default, the switch and the identity of objects across ADD. It kills
a second compute node after an acknowledged write, checks the survivor,
rejoins the node and restarts the deployment. Two independent full physical
backups bracket ADD. Each restore uses a fresh DISK-V2 directory, the
checksummed TAE manifest and HAKeeper backup. A later marker row must be
absent. These steps exercise a local multi-process deployment.

The admission test pauses ADD before and after the admission lock and read
barrier. A second compute node commits OFF while the first remains paused.
It checks both the explicit error before admission and the stored row after
a successful ADD. Fault injection runs only on the disposable cluster.

Run the benchmark on an idle host. Each shape has the same rows and final
columns in the ordinary and evolved cases. It checks live object statistics,
warms both tables, then rotates two ordinary reads and one evolved read per
round. Each sample averages 20 verified aggregate queries on one connection.
The report includes ADD duration, median query latency, throughput, ordinary
repeat variability, paired change and a two-sided sign test. The separate
allocation and physical I/O samples include background service activity and
profiling overhead. Use 30 rounds to investigate noise. A single DDL timing
describes that run only.
