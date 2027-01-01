# Stopped upgrade from 4.2 to main

This procedure upgrades a stopped 4.2 deployment directly to current `main`,
whose final catalog is `4.0.10` at offset `3`. The `main` binary runs all
intermediate catalog migration steps. Intermediate development versions,
mixed-version operation and downgrade are outside this upgrade contract.
Existing data and snapshots in 4.2 remain in scope.

Before starting any new-version service, connect to the running 4.2 deployment
as a system administrator and check for CDC tasks across all accounts:

```sql
SELECT account_id, task_id, task_name, state
FROM mo_catalog.mo_cdc_task
ORDER BY account_id, task_id;
```

The current CDC executor cannot safely continue a 4.2 task: 4.2 did not record
the source generation and target identity needed to validate its watermark.
This includes paused and failed tasks. Securely export any required task
configuration and watermarks, decide how to rebuild the target, and remove all
such tasks using 4.2 before upgrading. Log in as an administrator of each task's
own account and run `DROP CDC TASK <name>` there; a system-account session does
not drop another account's task. `DROP CDC` removes task metadata and
watermarks. Return to the system account and confirm the query above is empty.
Complete the snapshot preflight below while the 4.2 system account is still
accessible. Then stop and drain every old CN, complete the legacy metric CSV
preflight below, and take a verified backup of the complete stopped deployment
before starting the new version. Recreate CDC after upgrading against a clean or independent
target; the old watermark does not prove that target is safe to resume.

Enable automatic catalog upgrade for this stopped migration. If it was disabled,
restore the setting after the upgrade. The per-object upgrade input limit
defaults to 64 MiB; if startup reports that an object exceeds it, provision
sufficient memory and set the same higher `cn.upgrade-catalog-object-limit` on
all upgrading CNs before retrying. This limit does not bound total engine memory.

The new CN also rejects startup if tasks remain. This is a last safety check,
not a replacement for the preflight: by then a new logservice may already have
written log entries that 4.2 cannot read. If that happens, restore the complete
pre-upgrade backup before restarting 4.2; do not assume the old binary can
restart directly. An interrupted upgrade may already have committed earlier
catalog work, and the check prevents subsequent work rather than undoing it.

System-account and cluster snapshot/PITR restores are rejected before changes
when the historical CDC watermark catalog lacks the columns required by the
current version. Restoring that older catalog would also break newly created CDC
tasks. Keep these historical backups and use a compatible recovery procedure;
the upgrade itself does not require restoring them. The schema check does not
quiesce running CDC or prove that restored task metadata matches an external
target. Stop and drain CDC and plan target reconstruction before restoring
account or cluster snapshots/PITR; do not resume from an unverified watermark.

Historical Iceberg snapshots and PITR also require special care. The restore
preflight rejects historical metadata that cannot be rebound to the target
account or recreated objects. Database and table restores reject Iceberg tables
that would otherwise be omitted or overwritten. These checks do not establish
that concurrent Iceberg operations have stopped. Until restore is coordinated
with all in-flight Iceberg operations, stop and drain Iceberg workloads before
restoring a historical snapshot or PITR. Verify with the remote catalog that
any commits with an unknown outcome have resolved; a network error can leave a
remote commit pending after its local operation exits. Do not treat an empty
metadata or job table as proof that remote writes have finished.

## CN snapshot readers from 4.2-dev

Stop new work and drain all CN snapshot readers before stopping the source
deployment. Keep the source HAKeeper available until every CN has completed
its shutdown and reported its drain. On the source version, a system
administrator can inspect the registry with
`SELECT mo_ctl('cn', 'gc_readers', 'list');`. If a CN exited without confirming
its drain, verify that the exact process cannot resume and isolate its access
to shared storage before clearing its registration.
Follow the [4.2-dev fencing procedure](https://github.com/matrixorigin/matrixone/blob/dc95d6fd2c38b16b8d538491f5034c3239ff1b21/docs/design/20261227-gc-reader-protection.md)
while the source deployment is still running. Verify that each CN shuts down
without a reader-drain error, then stop TN, LogService and any proxies and take
a complete backup before starting the target binaries.

If TN reports undrained 4.2-dev CN readers after the upgrade, object garbage
collection stays blocked. Stop all target services, restore the complete
pre-upgrade backup and restart the source version. Reconcile the outstanding
readers there, complete a clean shutdown and take a new backup before retrying.
Restoring the backup discards all changes made after it was taken.

## Legacy metric CSV preflight

After stopping the 4.2 metric importer and draining the old producers, record
the storage keys and SHA-256 digests of the remaining legacy metric CSV files.
Keep this inventory with the stopped deployment backup. Check whether each file
was already imported. A file produced after an uncertain SQL outcome, or left
behind after a failed deletion, may already be present in the database.

For every file verified as undelivered, place a digest-bound replay approval
beside the original object using the
[legacy metric CSV recovery procedure](../design/20261126-metric-batch-delivery.md#legacy-csv-during-a-shutdown-upgrade).
Keep files with uncertain delivery outcomes and their inventory entries for
reconciliation. The upgraded importer retains legacy CSV files without a
matching approval. Use the original key and bytes for approved replays.

## Floating-point `BIT_COUNT` after upgrade

Existing generated columns keep their v4.2.8 `BIT_COUNT` bindings on later
reads and writes. New expressions use the conversion of their operand: a
FLOAT or DOUBLE field and a real literal round to even, while an explicit
floating cast truncates. Other floating arithmetic uses signed integer
conversion and reports an out-of-range error. Floating casts retain the
existing MatrixOne saturation behavior outside their integer range; MySQL can
report an error for those values. A direct `IF` or `CASE` uses the selected
arm's conversion.
When a grouped selector cannot be safely replayed, such as a volatile or
warning-producing condition, `BIT_COUNT` instead uses the grouped value's
conversion. The same applies in `ONLY_FULL_GROUP_BY` when the selector's
source columns are not group-determined.

New generated columns may persist floating `BIT_COUNT` overloads that v4.2.8
cannot execute. Returning to v4.2.8 requires restoring the complete pre-upgrade
backup; restoring it discards all changes made after that backup.

A floating `IF` or `CASE` exposed as a derived-table column is read as a
field, even if the optimizer removes that projection. For example, with two
rows `(id, d) = (1, 3.9), (2, 3.9)`, the direct expression
`BIT_COUNT(IF(id=1,d,CAST(d AS DOUBLE)))` returns `1, 2`; selecting the same
`IF` as `x` in a derived table and evaluating `BIT_COUNT(x)` returns `1, 1`.
MySQL can use different conversion semantics when it implicitly merges or
materializes a derived table. Explicit materialization boundaries such as
`LIMIT` also expose a field. The no-op `OFFSET 0` is normalized away and does
not create a materialization boundary.

## Restore a verified v4.2 physical table dump

A physical v1 table dump records schema and object checksums. It omits the
source build and executable expression bindings. Use your source records to
establish that the archive and affected expressions were authored by a GA
release from `v4.2.0` through `v4.2.9` or by one of the verified hotfixes
listed below. Obtain the SHA-256 of the original `manifest.json` from your
verified backup records. The checksum identifies the archived bytes. The
source records establish their provenance.

| GA family | Verified exact hotfix labels |
| --- | --- |
| `v4.2.1` | `v4.2.1-hotfix-20260902`, `v4.2.1-hotfix-20260909`, `v4.2.1-hotfix-20260916`, `v4.2.1-hotfix-20261025`, `v4.2.1-hotfix-20261026`, `v4.2.1-hotfix-20261029`, `v4.2.1-hotfix-20261030`, `v4.2.1-hotfix-20261103`, `v4.2.1-hotfix-20261115`, `v4.2.1-hotfix-20261117` |
| `v4.2.6` | `v4.2.6-hotfix-20261021`, `v4.2.6-hotfix-20261025` |
| `v4.2.8` | `v4.2.8-hotfix-20261114`, `v4.2.8-hotfix-20261119`, `v4.2.8-hotfix-20261124` |

Use the recorded hotfix label for these archives. The source-only
`v4.2.1-hotfix-20261104` tag lacks a verified release artifact. The
`v4.2.8-hotfix-20261126` and `v4.2.8-hotfix-20261127` releases added an explicit
column charset marker to their v1 fingerprints. For archives outside the
verified families, recover the original source and re-export a bound dump.

Run as a restore administrator with the exact source release label. The
target must be empty if it exists. With a verified manifest, LOAD can also
recreate the target from the source definition.

```sql
LOAD TABLE restored FROM '/archive/table'
  WITH RELEASE 'v4.2.8' CHECKSUM '<manifest-sha256>';
```

This option verifies the released schema fingerprint and each object
checksum. It can recover `BIT_COUNT` on a FLOAT or DOUBLE column, including
unary plus and minus on floating operands, or on explicit FLOAT and DOUBLE
casts of supported numeric operands. In generated columns and CHECK
comparison operands, addition, subtraction and multiplication of verified
counts and nonnegative integer literals are supported when every intermediate
result is nonnegative and exactly representable in DOUBLE. CHECK predicates
can combine verified comparisons, BETWEEN predicates and boolean constants
using AND, OR, XOR and NOT. An anonymous CHECK uses its released name only
for matching the archive fingerprint. A supported folded numeric DEFAULT
retains the value produced by the released binding.

A matching target can contain numeric columns and supported native types,
including BOOLEAN, DATE, TIME, DATETIME, TIMESTAMP, YEAR, UUID, BINARY,
VARBINARY, JSON, VECF32 and VECF64. Schemas with these additional native
types must be collation-independent. JSON and vector columns can carry data
and have a NULL default. Persisted expressions that depend on their
conversion or comparison are outside the verified scope. A verified v1
archive can also contain a legacy bytewise VARCHAR payload. Create a matching
empty target with `COLLATE=utf8mb4_bin`, or use a bytewise database default
when LOAD creates the table. The text columns must retain the revision-zero
bytewise comparison, including distinctions for trailing spaces. The
verified text scope covers payload columns with an implicit or direct NULL
default and independently encoded keys. A CHECK may test a bytewise VARCHAR
column with `IS NULL` or `IS NOT NULL` and their `IS UNKNOWN` equivalents.
It may also compare that column to an ordinary string literal using `=`
or `<>`. Both the original SQL and the bound expression must prove the
predicate reads the column directly. A CHECK can also compare a native
integer column with an integer literal in either operand order. Both the
released and current comparisons must preserve the column's full range,
the literal's exact value, and NULL behavior. Boolean combinations can
include these verified predicates. Composite primary keys must reproduce
the released key order and schema fingerprint.
Secondary indexes also require matching relation fingerprints and object
checksums. Differences in historical schema rendering can prevent a match,
for example when a MEDIUMINT column rendered as INT in the release hash.
Ambiguous expression bindings or column scope cause the restore to fail.

For a v1 table with `PERIOD_ADD` or `PERIOD_DIFF` in a generated column,
CHECK constraint or expression default, use the verified release and
manifest checksum above. The SQL alone cannot establish which arithmetic
produced the archived rows. An unqualified restore rejects this ambiguity
with error 20301. A new dump records the bound expressions in a v3 archive.

After a shutdown upgrade, retained expressions, views and SQL functions
keep the earlier PERIOD behavior. For example, `PERIOD_ADD(999912, 1)`
returns NULL in an old definition and 1000001 in a new definition.
Markerless views and SQL functions use the released overload selection,
including truncation of fractional DOUBLE operands. Current definitions
use integer parameter conversion before executing the numeric PERIOD
kernel. For example, with a DOUBLE month offset of 1.5, a released
`PERIOD_ADD(202401, d)` returns 202402 and a current definition returns
202403. Replacing a view or function explicitly selects the current
behavior. `SHOW CREATE VIEW` emits SQL without the catalog's
`numeric_period` marker. Executing that SQL as a new view, or reauthoring a
SQL function from its decoded body, selects the current policy. A
catalog-aware restore retains the original marker and policy. Markerless
definitions written by intermediate main development builds cannot identify
their integer parameter policy from catalog SQL alone.

ADD PARTITION on LIST or RANGE tables involving PERIOD verifies that the
combined definition reproduces the existing physical predicates. If the
historical predicates differ, the extension is rejected before partition
metadata changes. Recreate the table with the intended partition semantics
before extending it.

If COPY cannot preserve the stored operand types without loss, redefine
the affected expression explicitly after checking the expected row values.

For an archive with uncertain provenance, recover an authoritative source
copy. Upgrade that copy to a version that writes bound dumps, then export a
new archive.

## Ambiguous snapshot ownership

Some old system table snapshots can have names also used by branch protection.
An administrator must determine each snapshot's ownership from independent
records; its name alone does not prove ownership. If ownership cannot be
established, keep the upgrade stopped rather than guessing.

Before stopping the 4.2 CNs, stop snapshot and branch operations, including
background jobs that modify them. Keep them stopped until the old deployment
is shut down. From the new source tree, use a system-account connection to
produce a complete template:

```sh
optools/upgrade-4.2-preflight.sh decisions.ndjson \
  --defaults-extra-file=/secure/path/mysql-client.cnf
```

The MySQL option file must be readable only by the administrator and contain
the connection details and credentials; configure TLS according to the source
deployment. The script requires a MySQL-compatible client, `jq` and GNU
coreutils. It reports the CDC task count and writes a private file without
overwriting an existing path. Its temporary disk use is proportional to the
number and size of snapshot and branch records; `TMPDIR` chooses the scratch
filesystem. It scans both source catalogs, and its 16 MiB sort setting does not
bound database-server or total process memory. Failures before publication leave
no output file. If interruption races with publication, a complete file may
already exist: inspect it before proceeding. Choose a new path when regenerating.

Review each template record by UUID and replace its `"decision":null` with
`"user"` or `"branch"`. Do not change the remaining fields or their order in the
file; do not automatically classify records by name. A template containing
only the header needs no decisions. Keep the header target at `4.0.7`, the
intermediate catalog step that consumes the file:

```json
{"format":"matrixone-catalog-snapshot-decisions-v1","target":"4.0.7"}
```

Preserve every field and its exact value, including explicit `null` values and
the entire edge object. Decimal IDs and timestamps are strings. Records are
sorted by snapshot name, with no duplicate names. For example:

```json
{"catalog_account_id":"0","snapshot_id":"01a17d34-05f1-752c-acbd-52c7a8fe04fe","name":"__mo_branch_42","timestamp":"123","level":"table","account_name":"sys","database_name":"db","table_name":"t","object_id":"9","prior_kind":"user","edge":{"table_id":"42","parent_id":"9","clone_ts":"123","creator":"0","level":"table","table_deleted":false},"decision":"branch"}
```

Stop and drain all CNs. Publish the completed file using the new binary and
a CN configuration pointing at the deployment's shared file service:

```sh
mo-service -cfg /path/to/cn.toml -catalog-upgrade-decisions /path/to/decisions.ndjson
```

The command publishes `SHARED:/catalog-upgrade/4.0.7/decisions.ndjson`. If
publication fails, repair the file and rerun the command before restarting the
CNs. The publisher rejects incomplete or invalid decisions before writing. The
`4.0.7` step rechecks the preimages; a changed snapshot or edge is
rejected instead of applying a stale decision. If preflight was not run, the
startup diagnostic reports at most 128 undecided snapshots per attempt; use a
restored 4.2 backup to run the complete preflight, or assemble and republish
the complete ordered decision file from the diagnostics while all CNs remain
stopped. Preserve earlier decisions when retrying after partial progress.

## File-service configuration

Check every file-service configuration of the 4.2 deployment while it is stopped,
before starting the new version:

- `concurrency` and `max-conns-per-host` set from 1 to 7: change them to 0 (the
  default) or to 8 or more. The new version rejects 1 to 7 and the file service does
  not start. Other values start as before.
- `concurrency` and `max-conns-per-host` no longer cap the connections of streams
  (LOAD and external tables, backup, dump, export and other entries read as a stream),
  in the configuration or in a SQL file path's options. Streams use a connection pool
  of their own: a process has at most the room of each file service plus
  max(256, `GOMAXPROCS` × 16) stream connections to an endpoint in use at once. If the
  endpoint or a proxy in front of it limits connections per client, raise that limit
  by the stream bound before starting the new version.
- `fix-missing`: the setting is removed. A `fix-missing` key is ignored, and the
  `-fs-fix-missing` flag and `MO_FS_FIX_MISSING` no longer exist. Lost objects are
  recovered from the backup.
- Disk cache: the new version removes at startup every cache file not named as a range
  file, including the whole-object files 4.2 wrote, and the cache refills on use. Copy
  the cache directory before starting the new version if those files are needed.
- Index-file cache: new in this version. On each CN, the SHARED file service with a disk
  cache also keeps index files (HNSW, IVF, CAGRA, fulltext) in an index-file cache of its
  own, apart from `disk-capacity`: by default up to 8 GiB in `<disk-path>-index-file`.
  Make sure the CN's volume has room for both, or set `index-file-disk-capacity` (`"1B"`
  disables the cache) and `index-file-disk-path` (a directory that does not overlap
  `disk-path`) in that file service's cache configuration, or lower `disk-capacity`.

## Retry and resource limits

A successful migration preserves the logical identities and exact-object grants
of existing information-schema objects. Restarting or repeating an upgrade on an
already-current account does not rebuild those objects. Failed transactions roll
back together; work committed by earlier transactions remains and is checked
again on retry.

The page/object limit bounds retained SQL result payload, not query execution,
index construction or total transaction memory. Login upgrades with a supplied
transaction keep that transaction's atomicity and aggregate workspace. Foreign-key
reconciliation currently scans the directory per child table; a large FK catalog
can require substantial upgrade time and repeated scanning after interruption.
