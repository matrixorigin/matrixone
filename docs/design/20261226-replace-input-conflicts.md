# Ordered REPLACE across multiple unique keys

[Main issue #36279](https://github.com/matrixorigin/matrixone/issues/36279)
concerns a successful statement that leaves the wrong rows in the table.

```sql
CREATE TABLE r(i INT PRIMARY KEY, k INT UNIQUE);
REPLACE INTO r VALUES (1,10),(2,10),(2,20);
SELECT * FROM r ORDER BY i;
INSERT INTO r VALUES (3,10);
```

The second input displaces the first through k. The third displaces the
second through i. Only (2,20) survives, so the insert must be able to reuse
10. Running independent keep-last passes over a shrinking input loses this
property. A pass on i discards the second row before the k pass can see
its effect. A lookup that associates each input with every stored match can
also delete the same physical row more than once.

## Decide the two sets independently

Number the fully evaluated input rows once, before foreign key checks that
can reorder them. VALUES follows source order. An ordered SELECT uses its
delivered order after LIMIT and OFFSET. Unordered input and tied sort keys
acquire no additional ordering guarantee. Validate all inputs, including
ones that will be displaced. In particular a losing row must not escape
NOT NULL, CHECK or child foreign key validation.

An assigned DATE, DATETIME or TIMESTAMP can come directly from a stored
column without a cast. If a conflict can displace an input, run PRE_INSERT
even when no key needs to be generated. It applies the writer's temporal
checks to every assigned row using the SQL mode at execution time. A single
VALUES row or an input without conflict keys always reaches the writer.

PRE_INSERT checks constraints and builds keys by target column position.
The optimizer must retain the projection that puts the input in target order,
even when an input assertion sits between the projection and PRE_INSERT.
Rebinding the assertion alone would leave PRE_INSERT reading source order.
After CHECK, publish the entire assigned row and its ordinal under a fresh
binding tag. The shared input sink must retain columns that the constraint
itself never reads.

A displaced input can delete a stored row even if no partition would accept
the input. For a keyed LIST or RANGE batch, PRE_INSERT checks the assigned
images on the transaction coordinator before arbitration. It loads the
partition predicates at execution, so a prepared statement sees ADD and
DROP PARTITION. The check uses the writer's physical row selection,
including its treatment of NULL. It keeps one bit per input row in the
current batch and releases each predicate executor before the next one.
HASH and KEY cover their full domains and need no partition check.

* A new row survives if it is the last input on every key in which it
  participates. The first later equal key either removes it or finds that
  it is already gone. A removed row can never come back. A row with no
  participating keys survives.
* A stored row is deleted if any input matches any of its keys. Its first
  such match deletes it even if that input later loses. Each stored row
  contributes one physical deletion.

| Stored | Ordered input | Surviving input | Stored deletions |
| --- | --- | --- | --- |
| Empty | (1,10), (2,10), (2,20) | (2,20) | None |
| (9,10) | (1,10), (1,20) | (1,20) | (9,10) |
| (9,10) | (9,11), (1,10) | Both | (9,10) once |
| (9,10), (8,11) | (9,11) | (9,11) | Both |
| Empty | (1,NULL), (2,NULL) | Both | None |

This rule describes target uniqueness. The existing FK and cascade planners
remain responsible for referential actions. It does not simulate arbitrary
side effects after each intermediate input.

## Plan and resource ownership

[The planner](../../pkg/sql/plan/bind_replace_conflict.go) counts a user PK
and each active UNIQUE index once. A generated heap PK and ordinary indexes
contribute no claims. With no active key all inputs are inserts. Maintain
ordinary indexes without looking up old entries or issuing deletes. With
one active key, inputs that conflict with each other can only match the
same stored row. The last input carries that row through validation. This
also applies when static NULLs exclude every other UNIQUE key. A proven
singleton VALUES needs only stored lookups. Estimates never justify this
shortcut.

Use the actual assigned PK and index slots, including prefix expressions,
compound encoding, decimal conversions and collation weights. Ignore NULL keys
and values that do not compare equal to themselves under the key comparator.
Compute MAX(position) grouped by each participating key separately. UNION ALL
of those positions retains one credit per constraint. Group by position and
compare its credit count, defaulting to zero, with the number of participating
keys on the input. This handles a heap row with all UNIQUE keys NULL.

The key readers share a query-owned [materialized source](../../pkg/sql/internal/materialized/source.go).
It holds at most 64 MiB or 4,096 in-memory batches before spilling additional
batches under the query budget. When the input already contains just the
keys in order and the position, all readers can use it directly. Otherwise
a streaming DML sink supplies two eager consumers.

1. One projects the key slots and position into the replayable source.
2. The other builds the preserved side of a RIGHT join on position. Its
   probe reads the counts. Building on the counts instead could strand the
   producer on a full queue while that build waited for its own input.

The retained key projection scales with all inputs, including duplicates.
A large projection can exhaust a restrictive spill quota even when the
previous plan fit in memory. This fails the statement before publication.
The caller can retry with sufficient temporary storage. Streaming every
reader directly would force a preserved hash build on all input ordinals
even for compact input. Repeated narrow keys can then exhaust memory
where replay and a small count table fit.

This keeps the full payload out of the replay format. A single legal input
row, for example five 15 MiB LONGTEXT fields, can exceed the 64 MiB replay
record limit. The existing hash build owns that image and charges it to
the execution budget. This budget can exceed the source retention limit.
There is no extra global state, per-row Go map, or unaccounted fallback.

For stored deletions read the complete key source, including losing inputs.
The real PK contributes candidates directly. A SEMI join of each UNIQUE
index with its input keys contributes stored PKs. UNION ALL the candidates
and use one SEMI join on the main table. Each physical target appears once.
Use the statement snapshot and retain the real old RowID, PK, index keys
and parent columns required by FK actions.

A SEMI join on the complete hidden composite PK can match at most one
stored row per candidate. The [row estimator](../../pkg/sql/plan/stats.go)
recognizes direct equality on that opaque column as it already does for
separate comparisons of all components. The inverse bound applies to
ANTI joins. Comparing only a prefix gives no such bound. Without it a
small batch can be estimated at half the table and trigger object writes
for every affected partition and index. The estimate only informs costing.
It never limits the rows read, checked or written.

## Writing and failure handling

A batch can pack a writer and a victim with the same real PK into one
execution row. Each side has at most one such row. A FULL OUTER join
preserves both unmatched sides. This avoids doubling the work of
validation, index lookups and locks when replacing rows in place.

For a partitioned target, packing requires a proof that PK equality
determines every routing column. Use the existing
[PK equality checks](../../pkg/sql/plan/primary_key_semantics.go) to
exclude lossy comparisons and incomplete metadata. Each routing column
then belongs to the non-null PK and a pair has identical routes. Use the
new value if present and the stored value for a delete-only action.

With multiple active keys, use UNION ALL to concatenate deletes and
inserts when a PK may move between partitions. Route each by its own
image. Heaps and single inputs also use separate actions. Missing images have typed NULLs, including
serialized index slots. Compute old index expressions before adding those
NULLs. Bind routing slots explicitly in the main update context, including
the layout used by colocated indexes.

With one active key, keep the direct lookup. If a matched row can move,
pass the stored and final routing columns to the existing two-phase
partition writer. Both phases route the entire batch. For an unmatched
insert, the delete phase uses the new route and the NULL RowID suppresses
the delete. Test the RowID for this choice because a stored routing column
may be NULL.

Prune once using the insert columns when equality on the sole active PK
or UNIQUE key fixes every routing input. A nullable UNIQUE key is safe
here because a NULL key cannot select a stored row. A prefix match or a
lossy comparison cannot prove that the routing values are identical.
Keep both phases in those cases.

Within this two-phase path, identical routing vectors at execution can
share the same partition batches across the two phases. Compare every
routing column. Different vectors need identical fixed-width types, flat
encoding, no NULLs and byte-for-byte equality. If that proof fails,
partition each image separately. In either case finish all deletes before
starting inserts and keep distinct writer state for the two phases.

The PK validation scan can capture raw stored columns directly. Prefixes,
collation weights and serialized keys have their own projection slots.
Use the stored-row lookup to compute those keys even when incoming NULLs
exclude the corresponding UNIQUE constraint from conflict detection.

Each partition reader can probe the same exact IN list. For validation
scans on multi-key REPLACE batches divide the existing key limit by the
partition count, keeping at least one point lookup when enabled. This
bounds repeated probes. When the distinct key count exceeds the limit,
the filter lets the scan through and DEDUP still checks the rows. This
can trade extra scan work for fewer lookups on sparse, large targets.

Each final DEDUP check uses only its own old key to recognize releases.
The writer receives old rows through the normal action columns. A remaining
conflict fails the statement. Keep the existing lock targets on new and
released keys. Identify inserts by the new physical PK and deletions by
the old RowID. Synchronous index maintenance and parent actions read the
locked images, filtered by those identities. A retry rebuilds both sets
from the refreshed snapshot. Errors and cancellation propagate through
the existing query and transaction cleanup paths.

Affected rows count physical main-table writes plus distinct stored
deletes. The third example reports three, even though two inputs matched
the same old row. Intermediate input displacements do not count.
For example, two inputs replacing the same stored PK contribute one delete
and one insert. If the displaced input also matches a different stored row
through a UNIQUE key, that row contributes a second delete.

For N inputs and K active keys the owner branches emit at most K × N
positions. Hash state depends on distinct key bytes, the input width and
the stored matches. The validation joins still need global release
visibility. Their state cannot be arbitrarily partitioned or spilled.
High-cardinality full conflicts can cost more than the previous plan.
Duplicate-heavy and wide inputs avoid sorting and deduplicating wide pairs.

## Deployment

The design for independent key decisions and the revision for streaming
wide payloads were approved before implementation. The change uses existing
plan nodes and requires no catalog, storage or RPC migration. Upgrade all
planning CNs and reprepare cached statements before relying on the fix.
Rollback restores the old behavior. Rebuilding indexes cannot identify
incorrect historical rows. Reconcile those against the ordered source or
an authoritative snapshot.

The [SQL regression](../../test/distributed/cases/dml/replace/replace_conflict_lookup.sql)
covers key reuse, rollback, duplicate victims, a losing invalid row,
reversed key declarations, nullable composite keys and partition routing.
