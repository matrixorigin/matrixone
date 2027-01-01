# Rename a logical index

[Issue #23392](https://github.com/matrixorigin/matrixone/issues/23392) and
[PR #29174](https://github.com/matrixorigin/matrixone/pull/29174) cover the
[MySQL 8 ALTER syntax](https://dev.mysql.com/doc/refman/8.0/en/alter-table.html)
`RENAME {INDEX | KEY} old TO new`. The original statement fails in the parser.
The 4.2-dev implementation in #36328 establishes the maintenance-line contract.

## Identity and commit

A name belongs to one logical index. The planner binds clauses left to right
against its evolving definition using the normal index namespace. A plugin
can own several physical members. Rename all members together, leaving key
parts, visibility, uniqueness and hidden storage intact. A missing key,
duplicate destination or reserved PRIMARY name fails the statement.
Use the existing ALTER action with the same oneof tag (16) as 4.2-dev.
No persisted catalog layout or cluster upgrade step changes.

A standalone rename runs under the ordinary INPLACE DDL locks. Rebuilding the
table just to rename an index could recast legacy values and would scale with
user data. Update the catalog and live constraint in the caller's transaction.
The rename does no user-row I/O. Mixed ALTER statements which already require
COPY use the replacement schema and its existing index maintenance path.
Only an explicit COPY consisting of index renames and hints can preserve
direct, unchanged TEXT values above today's assignment limit. Other ALTER
statements retain their released assignment rules, including strict errors
and non-strict truncation for legacy TINYTEXT.

A name is valid at one clause boundary. Follow the source index through
renames for algorithm selection and dependent column drops. A functional
index owns its generated columns even when it is dropped by a new name.
An ADD must backfill from the same source column that the final index
identifies. If an earlier column rename affects a key part, included
column or stored primary key, use COPY and reject explicit INPLACE.
Pending keys receive their ordinary inferred names before a subsequent RENAME.
Their key parts, functional expressions and included columns follow later
column renames, even if a different column takes the previous spelling.
Published relations, replicas and temporary tables follow their existing
ALTER admission rules.

A child FK follows the same physical UNIQUE key through name swaps.
A new self-reference starts from the key selected at its ADD clause,
including a UNIQUE declared earlier in the statement. Pending FK columns
on the altered table follow column renames. COPY validates the chosen key
against the final schema. If no key was available or the chosen key was
removed, COPY resolves the reference against the surviving keys. Check
constraint names in clause order from the original schema. Both algorithms
check existing rows using the final table and column names.
REINDEX remains a standalone statement and resolves the current name.
The existing table-row lookup for ALTER also reads the creator and creation
time. The engine still supplies the owner for replacement operations.

## Maintenance and failure

Use the plugin's existing CDC and scheduled-update descriptors. A job name
is part of the ISCP primary key. Drain the old runtime using the DDL fence,
retire its exact generation and carry its checkpoint into a fresh generation
of the destination name in the same transaction. Preserve the watermark,
status, schedule and initializer. Template execution obtains the current
name from the job. Never replace arbitrary text inside initializer SQL.
An old worker cannot update the successor through the old key. Reuse the
transaction's fence release and recovery paths on cancellation or rollback.
Ordinary indexes require no ISCP work. There is no new worker or polling.

## Verification

Check the original statement, quoted names, alias chains, collisions,
rollback, unique enforcement and reuse through MySQL sessions. Compare
catalog and hidden-table identities, payload bytes and SHOW output. Check
mixed column changes and COPY, plugin searches, maintenance after a write,
generation reuse and rollback. A missing row, changed data, a stale name,
or an advanced checkpoint without processing the input falsifies the design.
