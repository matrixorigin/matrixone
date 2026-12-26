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
The count must remain between 1 and 8192.

RANGE and LIST changes retain the logical table and unaffected physical
children. The ordered partition catalog is authoritative after the first
in-place change. The planner binds the proposed layout using the current
column definitions. It validates the complete name set and bounds before
issuing writes. ADD stores the new predicates only. DROP discards rows
in the named children. The next surviving range takes over the gap for
future inserts. For example, after the DROP above, 11 belongs to p2.

The executor uses the same database, catalog and source locking order as
partition replacement. The plan records the ordered child IDs used at bind
time. A different layout requires replanning. TRUNCATE validates all targets
first and records the replacement IDs. A failed lookup aborts the operation.
Physical and catalog changes share the caller's transaction. No existing
partition table, index or catalog row needs migration.

## Reading a subset

A scan carries names through plan copying and serialization. The engine
resolves names against its transaction's metadata and intersects the result
with predicate pruning before opening children. An unknown name yields
MySQL error 1735. Repeating a name reads that partition once. A second alias
of the same table has an independent selection. Covering index replacement
is disabled on these scans because a combined index spans every partition.
Ordinary scans retain their index choices.

The changes introduce no new keywords or stored expression IDs. They do
not extend the set of partition key types or implement subpartitioning,
REORGANIZE, EXCHANGE, LIST DEFAULT, SHOW PARTITIONS or EXPLAIN PARTITIONS.
