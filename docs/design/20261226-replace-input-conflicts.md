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
A HASH expression can fail before it produces a value, for example
HASH(10 DIV g) with g = 0. Evaluate one writer predicate over the input.
Every destination evaluates the same expression. Direct column HASH and
KEY need no extra check.

A self-referencing foreign key breaks the assumption that stored keys
stay fixed until a direct conflict. For example, consider a table with
primary key i and a UNIQUE child column p referencing i ON DELETE SET NULL.
With (1,NULL) and (2,1) stored, replacing (1,NULL) releases the key p=1
on row 2. A subsequent (3,1) must leave row 2 alone. Tracking only when
each parent disappears cannot capture the change to the child's keys.

The same ordering matters within a single input. Replacing (1,1) first
deletes 1 by primary key. SET NULL releases the other row's claim on p=1
before the UNIQUE lookup. RESTRICT would stop the statement at the first
delete, and CASCADE would remove 2 without counting a direct deletion.

The order of parent deletes also matters across tables. A child can
reference parent 1 with CASCADE and parent 2 with RESTRICT. Replacing
1 first deletes that child and permits replacing 2. Replacing 2 first
must fail while the child still exists.

Bind foreign keys once against the target table. With checks enabled,
materialize assigned rows for a referenced parent when several rows or
keys could cause deletes. Self references also need assigned child
validation on singletons. Pruning an always-NULL UNIQUE key can reduce
the number of probes without changing any FK obligation. Evaluation
of SELECT, defaults and generated values happens once, even for a self
scan. The [writer](../../pkg/sql/compile/replace_fk.go) applies the
FK and DML plans to the current transaction workspace. Only the outer
statement can retry or roll back.

Parent actions consume only locked rows with a stored RowID. The incoming
primary key may also be the lookup key for an old index entry, but it
does not establish that a parent was deleted. Inserting a missing parent
must leave existing children alone. Replacing it again must apply the
configured delete action.

For dependent inputs the planner gives each conflict lookup preceding the
last key an independent scan of the assigned image. Feed just that scan
to perform its delete and finish its referential actions. Check the
primary key first, then active UNIQUE keys in index order. The last
lookup can run together with insertion. A nested workspace reader must
skip pending deletions even when part of an earlier INSERT batch survives.
The [reader](../../pkg/vm/engine/disttae/local_disttae_datasource.go) filters
both indexed probes and scans without changing the rollback image.

Before advancing, verify the references just offered. Another input could
otherwise hide a missing parent by supplying it later or removing the
child. An unrelated old orphan may itself be repaired in this statement.
Run the standard whole-table check once at the end. MATCH SIMPLE exempts
a composite reference with any NULL part.

### Resolving dependencies in a materialized batch

Requiring increasing keys makes equivalent inputs perform radically different
work. For example, one parent followed by independent children has exactly the
same effect in either order of the children. Resolve lifetimes using positions
in the assigned input. Keep the storage writer, locks, constraint handling and
outer statement as the owners of all effects. The analysis is local to one
reader batch and a retry starts it from scratch.

For direct scalar integer keys with matching FK types, make two passes.

1. Scan backwards. For each participating key, remember the nearest later
   claimant. A row's first direct deletion is the earliest such claim, ordered
   by input position and then by the writer's conflict key order. A key never
   returns to an earlier owner, even if its next claimant is also deleted.
   NULL UNIQUE values make no claim.
2. Scan forwards. Publish each row's keys before checking its references.
   The current owner can be the row itself. An earlier owner must still be
   alive after all deletes of this input. A later owner or an already deleted
   owner needs the workspace writer in order. A value never offered in this
   batch needs a distinct workspace lookup, even if that child later loses.
   When every outgoing FK is a self CASCADE, propagate earlier parent
   deletions to their children. The referenced parent precedes the child,
   so a single forward pass also handles descendants. A live RESTRICT or
   SET NULL interaction goes to the ordered writer.

Before publishing any decision, probe the current workspace. Use inclusive
key ranges only as conservative storage filters. A possible stored victim
with a stored child or an incoming reference requires a separate proof.
When an input can be displaced, guard stored children against offered parent
keys as well. An orphan left by a session with checks disabled cannot join
to a stored parent. A replacement can first supply that parent and then
delete it in the same batch.

An external upstream FK checks every offered image before winner selection.
This check can run in a batch when downstream actions only read rows.
The writer must still reject a missing upstream key on a displaced input.
A self reference observes the target's own writes. A mutating downstream
action may also change an upstream witness. In either case the distinct-key
proof alone cannot authorize the batch.

Separate leaf tables with one FK each cannot change one another's rows. On a given leaf, RESTRICT and NO ACTION checks only
observe rows. A single CASCADE or SET NULL removes the reference on its
first hit. A child with several edges including a mutation needs more
care. A cascade through one edge can remove the only witness that would
block a later delete through another edge. SET DEFAULT can reparent a
child and also needs the conservative path.

For independent actions, only a pre-existing orphan can acquire a parent
and lose it again in one batch. Direct integer keys use the lifetime
analysis to restrict orphan probes to possible displacements. For other
directly comparable keys, hash the assigned PK and each UNIQUE column
separately. Compare each distinct count with its non-NULL input count.
A duplicate on any key invalidates the distinctness proof. A hidden
composite PK can use its assigned serialization for this step. Prefix
and unsupported encoded indexes stay with the ordinary writer.

For interacting actions, distinct inputs can still delete stored
parents. If no mutating edge reaches a stored victim, no action can
remove a RESTRICT witness. The writer still checks read-only edges on
all actual victims. Use EXISTS once per mutating edge to select the
referenced parents, even if many children reference the same parent.
Check every projected conflict key against its input hash table. Integer range probes likewise check
actual keys before treating an apparent match in a gap as a conflict.
Each probe returns at most one more candidate than the input size.
Overflow, a hit or unsupported equality requires a stronger workspace
check or ordered replay.

A direct FK replay scan can supply the assigned columns and ordinal to
each reader without another materialization. Keep the intermediate step
when the input has a child assertion. With a distinctness proof, project
the assigned columns directly in place of the owner-count join if all
outputs map to the FK reader. The writer still checks stored matches and
performs the normal locking and referential actions.

For interacting external actions on a regular parent, finish the writer's
conflict lookup before starting the lock step. The evaluated sink retains
the complete action stream. If every old RowID is NULL, distinct inputs
can only insert. Run the lock and main write steps without child actions.
When a victim exists or the result spilled, run the dependency probes.
An independent write consumes the same evaluated stream. A blocked
write discards that stream before replaying the original inputs in order.
The lookup owns the stream until the nested writer returns. Plans with
additional index-maintenance steps keep their complete execution graph.

Input proofs expire at the batch boundary. An empty workspace check
can be reused while parent writes cannot introduce an orphan or add a
child. Self-referencing inputs invalidate this cache.

A RESTRICT or NO ACTION victim may be its own child. A concurrent scan
of transaction-local rows can miss it once the writer deletes it. Check
the locked old image against all parts of each such self reference as
well as scanning for other children.

With no input cascade, send the entire batch through the ordinary writer.
It retains all probes for stored victims. To fold input cascades, send just
the surviving assigned images to the same writer. This is safe if no stored
row can match any input key and no stored child can reference a displaced
parent. Count the omitted inserts and direct deletes once, excluding
indirect deletes.

A repeated import can hit an entire stored tree. For self CASCADE alone,
when all input references resolve inside the batch, read the keys and FK
columns of possible stored victims and children in the same snapshot.
Bound the result by the input size. Require every stored reference in
this set to point within it and every row to have a direct match among
the rows sent to the writer. This rules out orphans, unseen ancestors and
lost probes. The writer sees the same stored victims and still handles
all physical deletes, locks and index maintenance. To count them, visit
the original input keys in order and mark each stored victim and its
descendants once. Subtract those reached by a cascade before their own
direct match. If any condition fails, use ordered execution.

An unresolved reference is checked
against the workspace even when its row is omitted. The final table check
runs once. A singleton compares the typed assigned child using SQL equality,
including cases where a set comparison would accept NaN.

The time for the two input passes is proportional to the number of supplied
keys and references. Temporary key tables and deletion positions are bounded
by the current batch. A compacted survivor batch lives through its writer
and is released on success or error. An ambiguous workspace, a changing
child key or an unproven key comparison retains ordered execution. A prefix with
no references can still run together when the workspace has no children.
The materialized source retains its existing spill and record size limits.
Ordinary tables and sessions with FK checks disabled skip this boundary.

Use the same primary-key identity as INSERT throughout arbitration, stored
lookup, pairing and DEDUP. For a FLOAT or DOUBLE primary key, serial(k)
distinguishes signed zeros and NaN payloads. The old key used to release
a DEDUP entry must have the same encoding as the new hash key. Preserve
the original typed value for writes and index maintenance.

A scalar floating-point UNIQUE key uses SQL equality for conflicts. NaN
therefore makes no claim. When a different key deletes the owner of such
an entry, look up that index row by the owner's primary key and give the
writer its actual index key and RowID.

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

These two sets describe uniqueness within one write. The existing FK
and cascade plans apply to its victims before the next write.

## Plan and resource ownership

[The planner](../../pkg/sql/plan/bind_replace_conflict.go) counts a user PK
and each active UNIQUE index once. A generated heap PK and ordinary indexes
contribute no claims. With no active key all inputs are inserts. Maintain
ordinary indexes without looking up old entries or issuing deletes. With
one active key, inputs that conflict with each other can only match the
same stored row. The last input carries that row through validation. This
also applies when static NULLs exclude every other UNIQUE key. A proven
singleton VALUES needs no arbitration among inputs. Estimates never justify this
shortcut.

Use the actual assigned PK and index slots, including prefix expressions,
compound encoding, decimal conversions and collation weights. Ignore NULL keys
and values that do not compare equal to themselves under the key comparator.

The replay stream contains the key columns in constraint order followed
by the position. Its [reader](../../pkg/sql/colexec/merge/replace.go) can
compute all maxima in one pass. For every key collision mark the smaller
position in a shared bitmap and retain the larger position for that key.
Process every claim even if another key already eliminated the row. This
works in any batch arrival order. Free the per-key hash tables before
replaying the writer and count each marked position once. Stored lookups
still read the unfiltered input. The tables require memory proportional to
the sum of distinct key counts, and the bitmap uses one bit per position.
Charge hash storage, iterator scratch, position vectors and bitmaps to the
statement's DML account. The collection pass releases its maps, scratch and
vectors on every exit. Only the displacement bitmap spans both passes.
Reset or Free releases it before the statement account is detached.

For FK replay, keys requiring NaN handling or an explicit
aggregation spill threshold, use the relational plan. Compute MAX(position)
grouped by each participating key separately. UNION ALL
of those positions retains one credit per constraint. Group by position and
compare its credit count, defaulting to zero, with the number of participating
keys on the input. This handles a heap row with all UNIQUE keys NULL.

The key readers share a query-owned [materialized source](../../pkg/sql/internal/materialized/source.go).
It holds at most 64 MiB or 4,096 in-memory batches before spilling additional
batches under the query budget. When the input already contains just the
keys in order and the position, all readers can use it directly. Otherwise
a streaming DML sink supplies two eager consumers.

1. One projects the key slots and position into the replayable source.
2. The other builds the payload side of a RIGHT SEMI join on position.
   Probe with the winning positions to emit each surviving payload once.
   The relational fallback uses a RIGHT join with the claim counts instead.
   Both plans must drain the payload first. Waiting for the keys could
   strand the producer on a full payload queue.

The retained key projection scales with all inputs, including duplicates.
A large projection can exhaust a restrictive spill quota even when the
previous plan fit in memory. This fails the statement before publication.
The caller can retry with sufficient temporary storage. Streaming every
reader directly would force a preserved hash build on all input ordinals
even for compact input. Repeated narrow keys can then exhaust memory
where replay and a small count table fit.

On the ordinary path this keeps the full payload out of the replay format. A single legal input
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

The caller owns the input batch. Each successful split transfers its
copies to the prune result. Writers borrow them until the last iteration,
including both phases when they share a route. Close the result on every
exit, including early writer failure. For different routes the delete
split is released before allocating the insert split. A failed split frees
both the partial batch and all previously completed partitions.

The PK validation scan can capture raw stored columns directly. Prefixes,
collation weights and serialized keys have their own projection slots.
Use the stored-row lookup to compute those keys even when incoming NULLs
exclude the corresponding UNIQUE constraint from conflict detection.

Each partition reader can probe the same exact IN list. For validation
scans on multi-key REPLACE batches divide the existing key limit by the
partition count, keeping at least one point lookup when enabled. This
bounds repeated probes. For positive scan estimates, including the
planner default, also cap the list at the existing IN selectivity fraction
of that estimate. This avoids sending thousands of point probes to a small
table after conflict lookup has already read it. The estimate never proves
that the target is empty. Use the actual distinct
key count at execution because a FULL OUTER join may overestimate the
number of writers. When the distinct key count exceeds the limit,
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

The result counts every logical insertion and deletion. For N inputs,
S survivors and D distinct stored victims the writer performs S + D
actions. The N − S displaced inputs each account for one insert and one
delete. The result is S + D + 2 × (N − S). The first example reports five,
or six with an initial row (1,99).

Count each displacement once, at the keep-last hash build for a single
key or the survivor filter for several keys. Keep the latter separate
from ordinary predicates. The statement summary merges parallel counts
and publishes only the successful attempt. Neither indexes nor cascades
add to the count.

For N inputs and K active keys the owner branches emit at most K × N
positions. Hash state depends on distinct key bytes, the input width and
the stored matches. The validation joins still need global release
visibility. Their state cannot be arbitrarily partitioned or spilled.
High-cardinality full conflicts can cost more than the previous plan.
Duplicate-heavy and wide inputs avoid sorting and deduplicating wide pairs.

## Deployment

The change uses existing plan nodes and storage formats. The statement
summary carries an optional displacement count. Older CNs do not report
that count. Upgrade the executing CNs together and reprepare cached
statements before relying on the result.
Rollback restores the old behavior. Rebuilding indexes cannot identify
incorrect historical rows. Reconcile those against the ordered source or
an authoritative snapshot.

The [SQL regression](../../test/distributed/cases/dml/replace/replace_conflict_lookup.sql)
covers key reuse, rollback, duplicate victims, invalid displaced inputs,
self references, cross-table actions, reversed keys, nullable composite keys, partition routing,
index cleanup and affected rows.
