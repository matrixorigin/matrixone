# Partition management on 4.2

Issue #31320 covers MySQL 8.0 partition management and explicit partition
selection. MatrixOne retains transactional DDL. The examples below use the
partition key forms supported by the 4.2 routing expressions.

## Changing the layout

```sql
create table h (id int primary key, v int, key k(v)) partition by hash(id) partitions 2;
alter table h add partition partitions 2;
alter table h coalesce partition 3;

create table r (id int primary key) partition by range columns (id)
  (partition p0 values less than (10), partition p1 values less than (20));
alter table r add partition (partition p2 values less than (30));
select id from r partition (p0, p2) as chosen;
alter table r truncate partition p0, p2;
alter table r drop partition p1;
```

HASH and KEY counts change the modulo in every routing predicate. The
existing replacement transaction rebuilds the table and its indexes, then
swaps the replacement into place. This requires space for an indexed copy.
The count must remain between 1 and 8192. Declared names follow their
ordinal through a resize. For example, with `(partition p1, partition p0)`,
p1 owns remainder zero. New children default to pN and a collision rejects
the ADD. For older catalogs containing generated p0 through pN, named reads,
SHOW CREATE and TRUNCATE recover declared names from the original CREATE
by position. They preserve the stored physical names and IDs. Inconsistent
counts and duplicate declarations prevent that recovery.

Older HASH and KEY tables created without a count may have no children.
To let DROP clean them up, an empty catalog must match the parent ID, original
method and omitted count. Older versions could store names without creating
any partitions. Cleanup requires no child mappings or physical tables under
either generated or declared names. New definitions use the declared names
or default to one partition. An empty historical layout
rejects non-empty writes because there is no physical destination.

RANGE and LIST changes retain the logical table and unaffected physical
children. The ordered partition catalog is authoritative after the first
in-place change. ADD binds only the proposed predicates against
the current columns. RANGE checks the last retained boundary and each new
successor. LIST compares each new value against earlier values with null-safe
equality. Retained operands must be independent of table rows before
constant evaluation. Deterministic CASE bounds remain legal. DROP discards the named
children, renumbers survivors and changes only the first surviving RANGE
predicate after each gap. For example, after the DROP above, 11 belongs to
p2. LIST DROP does no pairwise value comparisons.

## Transactions and cached relations

The executor locks the database, the table catalog entry, the source table
and then the tenant's `mo_partition_metadata` row by its uint64 table ID.
An RC lock conflict can advance the snapshot and require a fresh plan.
Metadata cache entries belong to one transaction snapshot. The executor
evicts them on retry, before validating the locked layout and on return.
ADD and DROP compare the planned sequence of child IDs before writing.
TRUNCATE resolves all names under the lock and records the replacement IDs.
DROP checks the deleted ID count before updating the parent count or
dropping physical children. A missing mapping, wrong count or invalid
ordinal fails the statement. Catalog writes and child DDL share the
caller's transaction.

A combined table or index handle belongs to the immutable layout used to
open it. After a snapshot change or eviction, the next lookup reopens the
handle and rebuilds its child list and pruning predicates. Active readers
retain their original layout. Statement rollback discards stale delegates.
CREATE publishes the layout to its own transaction after installing all
children. Subsequent opens and handle resets use the same combined reader
for new and committed parents and their logical indexes. COMMENT and RENAME
reuse the existing parent ID. During ADD INDEX the new hidden table opens
directly until the parent and every child have published the index.

Physical CREATE replays the parent index order and moves each definition
with its backing table. Older children can have a different order. Reads
and writes match the logical index name and backing-table role, then check
the key definition and physical owner. A missing or ambiguous mapping for
a committed index fails the operation. This prevents new misrouting. An
index that already contains incorrect keys needs rebuilding from base rows.

A single-column Unicode UNIQUE can store raw VARCHAR or VARBINARY weights.
The recorded key encoding and the hidden key column travel together on
partition replay. The column collation alone cannot distinguish a legacy raw
key from a weighted key. During ALTER COPY the new parent chooses its encoding
from the target column declaration. A surviving legacy Unicode key is identified
by its backing table and source column, even after an index rename. The index
order alone conveys no encoding decision. A collation change requires
rebuilding the key and checking for duplicates before publishing the parent.
Each physical child then uses the completed parent's encoding.

## Reading a subset

A scan carries names through plan copying and serialization. The engine
resolves names against its transaction's metadata and intersects the result
with predicate pruning before opening children. An unknown name yields
MySQL error 1735. Repeating a name reads that partition once. A second alias
of the same table has an independent selection. Binding keeps the logical keys for
collation and ONLY_FULL_GROUP_BY checks. Before optimization, the planner
disables index substitution on these scans because a combined index spans
every partition.
Ordinary scans retain their index choices.

Binding checks named partitions in the scan's tenant and snapshot even for
`LIMIT 0`, false filters and discarded projections. Authorization metadata
retains names for folded scalar projections and unused windows. Named
scans survive LEFT JOIN elimination, and `approx_count(*)` reads the chosen
partitions. EXECUTE rebinds these queries and prepared partition ALTERs
because another session can change child IDs without changing the parent
schema version.

INSERT, REPLACE, UPDATE, DELETE and MERGE reject explicit partition selection
on write targets before DML lowering. This restriction also covers read-only
aliases in the direct UPDATE or DELETE join tree. A SELECT source or a
subquery can still read a named subset. A quoted partition
named `` `all` `` is distinct from the ALL operation.

The changes introduce no new keywords or stored expression IDs. They do
not extend the set of partition key types or implement subpartitioning,
REORGANIZE, EXCHANGE, LIST DEFAULT, SHOW PARTITIONS or EXPLAIN PARTITIONS.
