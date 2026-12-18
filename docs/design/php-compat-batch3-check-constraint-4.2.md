# CHECK enforcement and constraint discovery on 4.2

## 1. Scope and review triggers

PHP compatibility batch 3 (#34675) brings #34450 to `4.2-dev`. A client
inspecting a 4.2.9 table can see a rejected write but cannot discover the
responsible CHECK in `information_schema.TABLE_CONSTRAINTS`. Disabling a
predicate must preserve its definition for introspection and later validation.
Reporting YES while existing rows violate it would make that promise false.

The invariant is one committed schema per table version. Its named predicates
and enforcement exceptions determine SHOW CREATE, discovery and validation
together. This crosses SQL planning, catalog persistence, CN/TN DDL and tenant
upgrade boundaries. The new ALTER behavior and durable metadata each trigger
design review. Unrelated PHP fixes are outside this record.

## 2. Review boundary and compatibility contract

This maintenance record covers CHECK enforcement, stopped upgrades and the
Round 7 lock proxy corrections.
Review this file at its immutable revision before approving #34675.
The reference behavior is
MySQL 8.0 named CHECK enforcement, including error 3819 for a false predicate.
SQL UNKNOWN still passes. Ordinary ALTER and DML privileges apply. Resolve
names within the target table and read the catalog in the caller's tenant.

### Keep definitions and store exceptions

`proto/api.proto` keeps bound predicates in `SchemaExtra.checks` (18) and adds
`not_enforced_checks` (25), a repeated list of canonical names. The logical
zero value is `NotEnforced=false` for every name. An old record omits field
25, so the empty list enforces every old CHECK without rewriting tables.
Main uses field 24 for `copy_column_origins`, a length-delimited message.
Both fields can be present in the same wire payload, with each branch
skipping fields it does not read.
A positive enforced flag defaulting to false would silently weaken old data.
The update-constraint request carries the names in field 2. The plan uses
internal `mo_check_not_enforced` properties (`pkg/pb/plan/checks.go`).
Case-insensitive ALTER lookup returns the original spelling. SHOW CREATE uses
the complete definition list and appends NOT ENFORCED where appropriate.

`mo_show_visible_bin(extra_info, 8)` decodes the same schema into a JSON
object. Start every defined name at YES and mark only matching exceptions
NO. No definitions yield an empty object. The view adds one CHECK row per
key via unnest and UNION ALL, retaining existing index rows and excluding
temporary tables. Filter the CHECK branch on
`tbl.account_id = current_account_id()` before exposing metadata. The sys catalog can see
same-named tables from multiple accounts. DISTINCT would still expose
another tenant's differently named or differently enforced constraints.
Parsing saved SQL would depend on its availability and original SQL mode.
Mode 7 already means `generatedDefaultExtra` on main.
Using 8 keeps persisted view SQL unambiguous when a later binary reads an
older catalog, including the 4.0.6 to 4.0.7 transition. This avoids a
mixed-version interpretation conflict. Deployment requires full shutdown.

### Preserve the meaning of bound expressions

A stored CHECK, DEFAULT or generated expression can depend on the released
function result. Fresh SQL uses new overloads for changed results.

| Function | Argument order | Persisted v4.2.9 overloads after upgrade | Fresh SQL overloads |
| --- | --- | --- | --- |
| COMPRESS | varchar, char, text, blob | 387/0–3, raw DEFLATE | 387/4–7, MySQL zlib |
| UNCOMPRESS | blob, varchar, char, text | 388/0–3, MySQL zlib or raw DEFLATE, NULL on empty input | 388/4–7, MySQL zlib or raw DEFLATE, empty result on empty input |
| UNCOMPRESSED_LENGTH | blob, varchar, char, text | 389/0–3, NULL below four bytes, full 32-bit header otherwise | 389/4–7, zero through four bytes, masked 30-bit header otherwise |
| COMPRESS_V2 | varchar, char, text, blob | — | 639/0–3, raw DEFLATE |
| UNCOMPRESS_V2 | varchar, char, text, blob | — | 640/0–3, raw DEFLATE |
| PERIOD_ADD | Seven released numeric signatures in catalog order | 375/0–6, released period parsing and DATETIME month addition | 375/7–13, numeric MySQL period arithmetic |
| PERIOD_DIFF | Same order as PERIOD_ADD | 376/0–6, released period parsing | 376/7–13, numeric MySQL period arithmetic |

Persisted UNCOMPRESS reads raw DEFLATE from released COMPRESS and MySQL zlib
from fresh COMPRESS. Upgraded generated columns and their indexes can
therefore evaluate both old payloads and new writes. A persisted CHECK
using `UNCOMPRESS('') IS NULL` still sees NULL from UNCOMPRESS. Persisted
UNCOMPRESSED_LENGTH still returns NULL on an empty BLOB, so a CHECK that
requires its length to be positive sees UNKNOWN. Fresh SQL sees zero.
Fresh COMPRESS and all UNCOMPRESS paths use the 64 MiB decoded size limit.
Both frame formats require the exact advertised length and stream EOF.
The raw frame ends at DEFLATE EOF, and the MySQL zlib frame includes a
checked Adler-32 trailer. Readers reject extra bytes after the frame.
Follow the [UNCOMPRESS shutdown upgrade procedure](../cn/uncompress_upgrade_42.md)
for persisted results affected by the former partial read.
Reserve 387/4–7, 388/4–7, 389/4–7, 375/7–13 and 376/7–13 on main with
identical semantics before supporting an upgrade there. Keep those reservations separate from the view
decoder's mode number.

CREATE LIKE, TRUNCATE and HASH or KEY partition growth pass the catalog's bound CHECK
and generated expressions to the internal CREATE. COPY carries inherited
CHECK inputs by column ID as it builds the replacement. It rejects a rename
or removal of a referenced column even if another clause adds a column with
the old name. INPLACE RENAME also checks dependencies. CHANGE and DROP
COLUMN require COPY. ALTER CHECK on SQL-only legacy metadata uses COPY to
materialize the definitions and exceptions together. An explicit INPLACE
request for that table requires COPY. A generated-only table rejects
repartitioning before creating a replacement, since COPY needs a writable
column projection.

The replacement CREATE inherits the final COPY bindings. It matches CHECKs
by constraint name and normalized predicate SQL, and generated expressions
by column name and normalized SQL. New predicates and changes to a referenced
column's type bind against the replacement schema. Explicit generated
redefinitions bind again and recompute stored values during COPY, including
when the expression text is unchanged. The textual CREATE supplies
enforcement and generated storage mode. Child partitions inherit the
replacement table's bindings.

### Share only owner-confirmed row grants

The proxy uses the owner's lock result to admit a shared cache representative.
The owner sets `Result.SharedRow` (field 12) for a successful single-row
request whose resulting lock is shared and matches the exact key. Field 11
is already used on main. A shared request that reenters an exclusive hold,
or joins a covering range, stays in its transaction's owner ledger. Followers
of an unshareable result acquire through the owner under their own contexts.

Proxy handoff transfers the exact representative key before publishing the
new representative. A failed RPC retains the existing handoff retry state.
A cancelled or expired leader ends its pending generation and wakes followers.
Repeated requests from the leader's transaction receive the leader's error.
A distinct live follower retries with its own wait policy and deadline.
A confirmed rejection before admission returns the existing transaction retry
signal so the caller can resolve the current binding. Following an uncertain
send, a distinct follower can acquire from the owner subject to the binding
fence. The leader's transaction retains cleanup for its own uncertain grant.
A cancelled follower exits through its waiter. Failed and unshareable batches
are removed before the proxy admits another generation.

The proof adds a scalar to the successful result and uses the acquisition's
existing key and lock mode under the owner mutex. An ordinary cache hit uses
the existing owner grant. Two-service tests
check X reentry and range release. A waiter-registration barrier exercises
leader cancellation without relying on scheduler ordering.

### Refresh every tenant's stored view

The release tag v4.2.9 (`0b4ae73bd9`, commit `6c05e42f9f`) computes
4.0.6 offset 5 from four tenant entries and one cluster entry. PR #34764
installs the declared COLUMNS and prefix-aware STATISTICS views at
4.0.6/8. Both starting versions can still have the index-only
TABLE_CONSTRAINTS view. In `pkg/bootstrap/versions/v4_0_6`, `upgrade.go`
sets VersionOffset to 10 to converge the two offset 9 histories, and
`tenant_upgrade_list.go` appends
`upgradeCheckConstraintsView` at `tenantUpgEntries[9]` after the two /8
entries. The handler checks the full list for every account, including sys.
The view checks keep the /8 definitions in place when they are already current.

CheckFunc reads lowercase `table_constraints` with the account ID and
compares the stored definition with the exact fresh-install DDL from
`pkg/util/sysview/predefined.go`. Skip an identical view. Otherwise drop
if present and recreate in the upgrade transaction. Propagate lookup or
DDL errors and retry against committed state. Preserve historical DDL for
older upgrade steps. Verify cluster readiness in sys and query the view
separately in each tenant before resuming traffic.

## 3. State transitions and failure handling

| Request | Work and publication rule |
| --- | --- |
| Disable one CHECK | Default INPLACE. Emit DisableCheck with the resolved name. Relaxing a predicate cannot invalidate stored rows. Explicit COPY remains possible. |
| Enable one CHECK | Require COPY. Build a separate definition with that exception removed. Reinsert every row under the DDL lock, then publish the replacement atomically. Reject forced INPLACE because a metadata change alone cannot validate history. |
| Unknown name | Fail during resolution before altering the source. |
| Validation fails | Abort COPY on 3819. The original table, violating rows and NO survive. Repair or delete offending rows and retry the ALTER. |

For INPLACE, `pkg/sql/compile/ddl.go` sends the updated exception list.
`pkg/vm/engine/disttae/txn_table.go` saves the old constraint and extraInfo,
copies the schema extra and clones the names to protect shared cache readers.
It increments tbl.version for an existing table and sends the change to TN.
Rollback restores the old constraint and extraInfo. TAE applies the names in
`pkg/vm/engine/tae/catalog/schema.go` and preserves them when cloning in
`pkg/vm/engine/tae/catalog/table.go`.
No row rewrite or allocator replacement occurs, so disabling introduces no
COPY gap. Restart and failed writes can independently leave sequence gaps.

HASH and KEY partition growth rebuild from the original CREATE statement,
which can predate INPLACE ALTER. Before formatting replacement SQL, match
inline and table CHECKs in declaration order against the catalog, including
generated names, and restore their current enforcement. Reject a mismatched
definition list. Emit NOT ENFORCED explicitly because omitting the clause
defaults to enforcement. Validate this with both valid and violating rows.

INSERT, INSERT IGNORE, UPDATE, ON DUPLICATE KEY UPDATE and REPLACE must
use only enforced predicates on the relevant candidate row. IGNORE retains
its existing violation handling. Both ODKU action images and repeated updates
must agree with the ordinary constraint builder. Other enabled checks still
apply. Filtering at plan construction reuses definitions when properties
are absent. Otherwise it can scan properties per check and allocate one
slice of check references. View decoding builds a map per schema and emits
one row per named check. Exception storage scales with disabled name bytes.
INPLACE work scales with metadata. COPY requires a full scan, predicate
evaluation and replacement storage including indexes. Budget space and
lock time for that work. No new background worker or retry queue is needed.

After interruption, rely on transactional catalog and table recovery.
Before commit the previous version must remain authoritative. After commit
reload definitions and exceptions together from durable schema metadata.
Restore data and catalog from one consistent snapshot. If SHOW, the view
and DML disagree, keep writes stopped and inspect the account's view DDL,
upgrade state and recovered table definition. Downgrade and rolling upgrade
are outside the contract.

## 4. Verification matrix and decision

The stopped upgrade used the official v4.2.9 tag and one data directory
through three clean starts. Both sys and tenant_u34450 used the same
database, table and constraint names. The initial run on `f8639cfae1`
returned duplicate CHECK rows in sys. The account filter above resolved
that failure. The original stopped upgrade ran on `304c717d45` at the
pre-merge candidate offset. The table records that behavior and identifies
the current target. The stopped upgrade, COPY, TRUNCATE and restart results
for /9 are recorded in the Round 6 receipt.

| Boundary | Observed result |
| --- | --- |
| Release 4.0.6/5 | READY. Four AUTO_INCREMENT tables accepted 10, rejected 0 with 3819 and reported only PRIMARY. |
| Stopped upgrade to the original CHECK offset (4.0.6/9) | READY, 2 of 2 accounts complete. All four retained (1, 10), reported exactly one CHECK with YES and rejected 0. |
| INPLACE disable | Both tenants saw NO and NOT ENFORCED in SHOW CREATE and inserted −5. Separate same-boot probes generated IDs 1 then 2 across ALTER. The old tables allocated 20001 after restart. |
| Failed and successful enable | Both failed with 3819 and retained (1, 10), (20001, −5) and NO. Deleting −5 allowed explicit COPY. Both returned YES and rejected −9. |
| Restart at the CHECK offset (now /9) | Still READY with 2 of 2 accounts complete. Both enabled tables rejected −9. Both disabled tables kept −5, reported NO and NOT ENFORCED and accepted −9. All three servers exited 0. |
| Persisted COMPRESS | In both tenants the original VARCHAR CHECK on prefix 2800000072 accepted forty A bytes before upgrade, after upgrade and after restart. Fresh SQL produced 2800000078 on the candidate. UNCOMPRESS read both frames. |
| Other writes and partition growth | With CHECK disabled, INSERT IGNORE, UPDATE, duplicate-key UPDATE and REPLACE accepted negative values. Two HASH tables grew from two to four partitions in sys, one with a negative row and one with only valid data. Both kept NO and accepted another negative row. |
| Development offset and retries | TestUpgradeCheckConstraintsViewFromOffset8 checks that /9 replaces the index-only view once and keeps the current definition on retry. |

TestAlterCheckEnforcement covers forced INPLACE rejection on enable and
source preservation. TestCheckEnforcementJSON checks empty and malformed
metadata and ignores unknown names. TestPartitionCreatePreservesCheckEnforcement
checks inline and table constraints for HASH and KEY. The clean restart
demonstrates persistence. Crash injection and snapshot restore remain
separate recovery checks.

**Decision — REQUEST_CHANGES pending external approval.** The proposed
tradeoffs are metadata-only disable, validation and replacement cost on
enable, and preserving released expression bindings alongside new ones.
Record the approved revision, reviewer and decision on #34675 before
implementation approval. Re-review deviations from these contracts.
