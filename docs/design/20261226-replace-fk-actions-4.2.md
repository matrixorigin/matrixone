# One physical write for converging REPLACE and DELETE actions

Revision 13 for 4.2.10, [#36186](https://github.com/matrixorigin/matrixone/pull/36186).
Review the ownership change, replay modes and partition validation together.
[#36164](https://github.com/matrixorigin/matrixone/issues/36164) and
[#36241](https://github.com/matrixorigin/matrixone/issues/36241) cover correctness.
[#36246](https://github.com/matrixorigin/matrixone/issues/36246) tracks cost.

## Contract

Two unique constraints can select the same stored row. Two foreign keys can reach
the same child. Per-key deduplication can discard a claim needed to delete an old
row, and one writer per edge can insert the same child twice or resurrect a victim.
Changing the creation order of sibling tables has even turned a failed statement
into a committed orphan. A committed orphan survives restart.

For one statement, each stored (table, row ID) has at most one final action.
Deletion wins over rewriting. A surviving child receives all compatible assignments
once. Distinct heap rows with equal values retain distinct identities. New rows are
decided in input stream order before snapshot joins can multiply or reorder them.
An unordered SELECT supplies no additional order guarantee. The observable model
is delete on unique conflict followed by insertion, with the existing MatrixOne
constraint checks and affected-row accounting.

## Ownership and lifetime

Every REPLACE input can delete an old row, even if another input later wins.
Run PRE_INSERT on the assigned rows before conflict resolution, including
single-key and single-row statements. It applies the current temporal policy
and checks NOT NULL after assigning auto-increment values. Only the planner
may introduce a NULL insert PK as a delete-only marker after validation.
Checking only the writer would allow a displaced invalid row to delete data.

1. The planner supplies the primary and active unique keys. A singleton or a
   single key needs no new winner replay. Otherwise one coordinator owns the
   stream in delivery order (batch arrival, then row offset). Preserve the
   order supplied by VALUES. Each constraint has its own ledger keyed by the
   writer's typed key after assignment casts, index-part projection and composite
   encoding. Reuse constraintKey's signed-zero normalization only for admission.
   Stored lookups retain their original bytes. No additional collation, truncation
   or prefix rules apply. A NULL component exempts a composite UNIQUE claim.
   Each participating key displaces its previous owner, permanently
   clearing that row's winner bit. For example, (1,a), (1,b), (2,b) leaves
   only (2,b). All three inputs still participate in stored-row discovery.
2. In UpdateUniqueCtx, field 6 (keep_last) requests this ordered replay. Field 7
   (match_start) separately identifies the first old-image slot of an outer
   join. Zero values preserve the existing admission modes. The modes exclude
   each other. For match_start, a single row-ID key in the suffix records each
   non-NULL victim once across batches. A repeated match loses its old-image
   suffix, preserving its input. An unmatched row claims nothing. A planner
   projection chooses which images feed insert, delete and index writers.
3. The compiler merges inputs at one coordinator unless it already has a single
   eligible local stream. State lives in UpdateUnique for this execution only.
   With N inputs and K active keys, winner selection takes expected O(NK) work.
   Decisions use O(N) space and ledgers use O(distinct key bytes + distinct
   claims). Match tracking uses O(distinct victims). These are charged to
   statement memory and cannot spill. Only the replay input can spill through
   the existing materialized source, spill budget and anonymous temporary
   files. Retain at most 64 MiB or 4,096 batches in the source, whichever comes
   first. Append overflow to one anonymous file in arrival order. Reserve memory
   through the CTE budget and disk and file descriptors through the hash-build
   budget. Release reader 0 after collection and replay in order through reader 1.
   The effective cap on ledgers and decisions is the statement allocation
   account. Propagate reservation failures. There is no separate row limit,
   queue, retry or background worker.
4. Winner replay starts only after successful end of input, including a final
   cancellation check. Matching can stream. A child, allocation, replay, lock or
   validation error aborts the statement, including writes already staged by
   other consumers. Release readers, reservations, vectors and ledgers on error
   or teardown before reusing the operator. Closing the source releases the
   anonymous file, descriptor and spill reservations. Reset and Free share
   cleanup. The process context controls child calls, lock waits, append and
   replay. Check cancellation at batch boundaries and every 256 keys when
   grouping. Cancellation is cooperative, with no wall-clock bound on an
   in-flight I/O or allocation. Observed cancellation before completion fails
   the statement. A timeout racing commit requires normal transaction outcome
   resolution. An absent client reply does not prove rollback. A retry
   rebuilds state from its own input and snapshot. Transaction commit is the
   durability boundary. No ledger survives a restart.

### Partition and secondary index writes

Every assigned row must belong to exactly one partition, including a row
displaced before it finds a stored match. For a potentially multi-row REPLACE
on a partitioned table, set `validate_partition` in PreInsertCtx (field 9) and
pipeline.PreInsert (field 15). Resolve the predicates from the execution
transaction in Prepare so a reused plan sees partition changes. Validate before
arbitration using the writer's routing logic. This adds one predicate pass and
batch-sized scratch space without copying rows. A proven singleton cannot lose
its insert to another input, so the writer's check suffices. Ordinary INSERT
does not request the extra pass.

The shared stream can contain either or both of these actions per row.

- A non-NULL stored row ID owns a deletion. Carry its original partition
  columns through the conflict joins and route by those values, even when
  the new row belongs to another partition.
- A non-NULL insert PK owns an insertion. Use the assigned partition columns
  for this action. Apply the same condition before synchronous index expansion
  so a discarded payload cannot create postings or vector entries. Keep the
  old-key readers on the complete stream.

Local and object-storage writers share both projections. Never infer presence
from nullable partition columns. For reads, a singleton LIST domain may bind
as equality. Keep candidate partitions whenever the domain cannot safely be
compared with the scan filter.

Verify invalid and valid displacement in both input orders, cross-partition
moves, key reuse, rollback and prepared execution across partition changes.
Check stored rows and physical index entries. Include a real document with
key zero to distinguish an absent insert from a valid zero-valued key.

## Foreign keys

A single DELETE target materializes the locked victims selected by the statement,
including join multiplicity, ordering and limits. REPLACE contributes its old
images. The planner collects actions by table. Form the deletion sets first,
exclude those physical rows from updates, then propagate changes in dependency
order. Sharing this input avoids independently rerunning selection for each edge.
MULTI_UPDATE owns the root. The planner combines permanent victim streams per
table by physical row identity. Each affected table has one action target for
rewrites. After its dependencies have produced their sources, scan each child
once for the combined assignments and anti-join against the completed victims by
row ID. For each survivor, group assignments by column. Project one value per
column, checking each active proposal against it with NULL-safe equality. Equal
proposals share the slot. Reject conflicts before the write. Publish one update
source step per table and reuse it for dependents. This plan-level ownership
avoids a second execution ledger. Remapping must preserve every sink dependency.

### References from the replacement row

REPLACE locks and checks input references against the initial snapshot. A
cascade can then remove the last parent of a new row. For example, replacing
P(1) deletes C(10) through C.parent, even if the new P(1) references C(10).
Coverage of the old P(1) says nothing about the validity of its replacement.

Recheck only references to a table with a deletion stream or an assignment
to a referenced column. Read the locked input of MULTI_UPDATE. A NULL insert
PK marks a delete-only row. A NULL reference component satisfies MATCH SIMPLE.
For a unique key, only references matching an old key of a deleted or rewritten
row can lose their parent. This needs no additional table scan. For a
non-unique prefix, scan the parent once and exclude the deleted and rewritten
row IDs. Any remaining match suffices. In both cases, also accept a match
against the final key of any rewritten row, using the original slots for
unchanged components. Report 1452 and roll back the statement if no match
remains. Self references keep their existing post-execution check.

Use the existing spillable shared source for the locked input and for an
update stream read as both old and final keys. A slow consumer waiting on
the cascade must not block the producer needed to finish that cascade.

### Deletion sets and survivor updates

The deletion graph starts with admitted rows. Ordinary DELETE admits all
selected rows and checks external RESTRICT references against surviving
children. DELETE IGNORE retains the immediate admission rule from
[#36227](https://github.com/matrixorigin/matrixone/pull/36227). After ORDER BY
and LIMIT, a direct, non-self RESTRICT or NO ACTION reference protects its
parent. Skip that parent with warning 1451 before sharing the input. Do not
refill the limit. A skipped root cannot authorize a cascade. Counting a
tentative cascade during admission could rely on a second root that is
itself skipped. Only admitted roots contribute to the common graph and
its final survivor checks. A filtered input cannot imply full coverage.

Consequently, if the same child both protects a parent and would cascade
from it, ordinary DELETE can remove both together. DELETE IGNORE leaves
both in place when there is no other path. The same-row example and an
unrelated eligible sibling are covered in fk_delete_paths.

With p cascading to both a and b and two reciprocal FKs, a live path
p → b → a used to fail with 20105 or succeed depending on which table
was created first. Sorting tables only swaps the failure to the mirror
case. Deleting through one branch before finding the others can also lose
a descendant. Plan the reachable CASCADE graph first. Group mutually
reachable descendants into strongly connected components. Process them
in dependency order, after all their incoming sources are complete.
Use the same action targets for grouping, checks and rewrites. An acyclic
child retains its normal membership join. Union multiple incoming sources
before locking and writing a table once. No recursive operator, repeated
catalog walk or extra scan is needed on an acyclic path.

Seed one recursive UNION DISTINCT per cyclic component from all completed
external inputs. Inside a component, a pair of local table label and physical
row ID identifies a victim. For a unique parent key, ordinary typed equality
yields direct edges from parents to matching children. Each round follows all
internal edges from the previous frontier. The existing MergeCTE owns the
visited set, cancellation, memory accounting, depth limit, reset and release.
Join the final IDs back to each member. Checks, updates and outgoing actions
share its normal locked row source. An error aborts the whole statement.

For a non-unique referenced prefix, a direct join can materialize P × C
matches for P parents and C children even when no root is deleted. Instead
group the parents by the full referenced tuple once. A representative
physical row ID identifies each group under a label private to that FK.
Both sides read the same grouped result. Following a parent to the key
and then to its children costs P + C edges and an extra recursive level.
A key cannot select its representative parent for deletion. Keep SQL
equality at both joins so NULL never creates an edge.

Only cyclic components build internal edges. Their joins may scan all
member rows even for an empty deletion. The visited set grows with reached
rows and keys. The grouped relation grows with distinct non-unique
prefixes. Check empty inputs and high fan-out separately. Compare acyclic
plans, narrow and wide batches with the previous revision. Check both table
orders, mirror data, multiple entries, a closed data cycle, deep chains,
cancellation, rollback and subsequent reuse.

The explicit target stays under MULTI_UPDATE ownership. An edge back
to that target is a coverage check against the rows already owned by
the root and its self-cascade. Reject additional root rows with 20105.
A legacy DELETE with independent writers still rejects a cyclic cascade
at planning time. Keep the existing single self-cascade on REPLACE,
coverage checks for multiple root self edges and immediate restrictions
for filtered self-DELETE. No changes to the wire or storage format.

Match the complete old key. SET NULL clears the referencing tuple. UPDATE CASCADE
copies changed components. Reject incompatible assignments or lossy conversions.
Recompute generated columns before locking the new key and validating other
parents. For y = x + 1, moving x from 1 to 9 requires (9,10) alone. Check
RESTRICT against surviving child rows. A separate CASCADE may delete some
children of a restricted key while others keep referencing it. Collect checks
alongside SET NULL, then match the old key with a semi join. Only if the child
also has a deletion source, subtract its victims by physical row ID. The order
of sibling discovery cannot decide the result. A direct self-reference retains
the existing immediate check on the old row, including a row referencing
itself. A check alone does not make a DELETE plan uncacheable. Respect
foreign_key_checks on plan reuse.

For each surviving physical child row, match the full old key to all
parent rows where any referenced component changed. This same set must
yield at most one distinct new tuple. Equivalently, every changed column
must have at most one distinct value over that set, counting NULL as one
value. Apply SINGLE DISTINCT per proposed column with the same parent
filter. Filtering independently per column could combine (9,2) and (1,10)
into (9,10). Only after checking agreement apply the changed components.
Conflicts abort with the existing cardinality error. No separate grouping
operator or protocol field is needed. A declared unique reference does
not need the distinct check.

Invalidate cached DELETE plans on a foreign_key_checks change for both legacy
DELETE targets and MULTI_UPDATE deletion targets with referencing children,
including plans originally built with checks disabled.

Use the completed action graph to decide whether a current parent lookup is
valid. The explicit root, a deleted parent, and a change to any referenced
component (including generated ones) can invalidate snapshot membership. Updating
an unrelated parent column cannot. When the graph is unavailable, retain the
conservative ancestor check. For a possibly changing key, accept only an
unchanged reference or a NULL-exempt final row. Check assignments against their
sources while the match columns are live. Defer other references until generated
columns are available. For example, a second parent losing only pid leaves its
(u,v) intact. A final (9,NULL) passes, (9,10) requires that actual pair.

Keep the shared parent lock barrier ahead of validation in pessimistic mode.
A table can carry both a serialized row key and a prefix requiring a table lock.
Apply granularity, exact-row policy and FOR SHARE to the corresponding target
slot in local and remote reconstruction. A table-ID lookup can assign the policy
to the wrong vector and panic ([#36272](https://github.com/matrixorigin/matrixone/issues/36272)).
MatrixOne applies MATCH SIMPLE. Any NULL child component exempts the row.
A parent containing NULL cannot witness a non-NULL reference. This change adds
no MATCH FULL support. A non-unique prefix needs one witness however many rows
match. Keep the existing MARK for this case, for order-sensitive admission and
for comparisons with casts or without exact hash equality.

Only the final, unordered cascade row set can use an outer join against a stable
parent on an entire declared primary or unique key. Require direct typed column
equalities with exact hash semantics. Under the enforced unique constraint each
child matches at most once. A non-NULL parent component proves a match after
outer null extension. Preserve every unmatched child for the row assertion.
For tagged plans the optimizer chooses the build side of a child-preserving LEFT
join. After join ordering, build on the changed rows using a physical RIGHT join
with unmatched-build output enabled. No new join mode or ordinary IN rewrite.

Remove the quadratic comparison in #36186. Omitting the check can commit orphans.
Hash join needs expected O(parents + children) work at fixed key width and space
proportional to its build side, subject to existing join spill limits. Reject
unconditional parent hashing. In trials it slowed a one-row INSERT with 65,536
parents by 5.7x. Keep the ordinary INSERT plan unchanged. Require the 2,048-row
eligible cases to take less than half the prior correct validation time and
one-row and small-batch cascades to avoid a repeatable doubling. Measure residual
cost against the base that skipped validation and keep #36246 open for that gap.

## Boundaries and verification

During planning, reject a DELETE targeting both a parent and a distinct child
or a second legacy delete stream for the same table when either stream is a
rewrite. This is table-level even for disjoint predicates. Reject a back edge to
an in-progress update source. All three return 20105 before DML execution.
For DELETE, a filtered self-cascade uses RESTRICT. Only an unrestricted scan
without row policies or cluster-table filtering can assume it covers descendants.
Existing transaction, tenant, privilege and index ownership apply. There is no new persistent user format.

Use a stopped upgrade. Drain writers and stop all nodes. Back up and check for
duplicate physical rows, orphaned non-NULL references and inconsistent hidden
indexes offline. Reconcile with authoritative data and rebuild affected indexes
before cutover. Verify the backup can be restored. Keep writes stopped through
smoke checks. Restart all nodes on the same build, discard old sessions and
reprepare statements. New plans must not execute on older binaries. If validation
fails, stop and restore the verified backup with its original binaries. After
reopening writes, that restore would discard all later commits. Prefer a forward
fix. Any recovery to the old snapshot requires a separately verified record and
replay of those commits before admitting writes. No live downgrade or automatic
data repair.

Verify displacement chains, duplicate row IDs across batches, cancellation at EOF,
spill and allocation cleanup in operator tests. Use SQL with both sibling orders,
mixed deletes and rewrites, missing final keys, partial NULL parents and duplicate
witnesses. Exercise A→B→A with both closed and incomplete deletion sets,
alternating self edges, a deleted child with conflicting proposals, and
equal, conflicting and NULL composite mappings. Check exact row multiplicity and indexes after success, failure and
restart. Block the intermediate and final keys separately to verify lock scope.
Compare swapped server roles at one and 2,048 rows, check results before rollback,
and inspect the physical join. Test remote execution separately from one-CN runs.
