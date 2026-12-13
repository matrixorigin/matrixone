# Local DEDUP build memory (#30125)

Revision 2 · main 445a7107fa · scope: ordinary INSERT uniqueness checks.

A build can retain many GiB below the shuffle row threshold. Its hash table
answers membership, but the matching operator also needs the input rows for
output. Neither bounding runtime-filter keys nor limiting output batches
bounds those retained rows. The optimizer lacks reliable statistics for a
new target and for computed projections. Switching to RIGHT DEDUP on unknown
statistics would expose a non-spillable target and incoming key set. Forcing
shuffle introduces extra queues and copies even for one consumer.

## Decision

Use the existing hash partition spill and replay protocol when a local
broadcast build has exactly one plain FAIL DEDUP consumer. Compile this
permission from the actual consumer, with no update/delete, old-value capture,
keep-last, action processing or mandatory filter. Carry its join threshold.
Keep shuffle routing, message addressing and reference counts independent of
permission. Direct, shared and remote builds without proof retain their
existing behavior. No wire format or session setting changes.

The same build budget, physical copy projection, threshold checks before
retention, recovery reservation and safe retry rules as shuffle apply.
Spill transfers a single file bundle to the existing DEDUP spill engine.
Publish PASS for an optional runtime filter when no resident map remains.
Replay must load build buckets even on empty target input. Equal keys must
meet in one bucket, including duplicates across batches. No promise of row
order for unordered inserts. Keep ordered conflict resolution outside this
change. Do not bypass checks, split transactions, or commit early.
Producer owns cleanup until publication, then the message or sole consuming
engine does. Preserve cancellation and budget errors before and after transfer.
An oversized individual row, skewed bucket or exhausted disk may still fail
within the existing resource limits.

## Recovery budget

A full-batch reservation for selection and serialization can force a spill
even when all rows and the map fit. With a tight disk cap this can turn a
successful insert into a resource error. Both shuffle and local builds use
the same writer. It hashes a batch, then can bisect an unpublished selection
down to one row. Reserve hash scratch and expression evaluation for the
largest retained batch, but selection and codec capacity for one row. Sum
the largest live external value per column plus descriptors to bound that
row without assuming uniform widths or uniform partitioning. A broadcast
constant contributes once. Partial tails can increase the row count but do
not combine values from different rows.

Larger writes still draw from the normal budget. On pressure, reuse a reduced
chunk size within the bucket and drop retained selection and codec buffers
before the final single-row retry. Never retry a published prefix. Preserve
the existing framing, allocation accounting and terminal minimum-unit error.
Test denial of further capacity after retaining a skewed batch, and compare
resident inserts under simultaneous query and disk caps.

## Acceptance and limits

Compare actual plans against the base with identical input, automatic and
explicit thresholds. Require real spill bytes and rows on wide input, lower
peak retained memory, all values intact and no spill for small inputs.
Measure time and query memory separately from process RSS. Exercise empty
and populated targets, duplicate input and existing keys, rollback, failure
and cancellation. Check filter behavior and rejection of unsupported consumers,
and run existing shuffle, dedup and resource tests under race. Disable the
local admission to revert. No migration is required.

This is one stage. Multi-consumer spill, planner cost changes, unnecessary
FULLTEXT branches and the 300M-row SF1000 workload have separate acceptance
criteria. Do not infer their completion or an RSS bound from this change.
