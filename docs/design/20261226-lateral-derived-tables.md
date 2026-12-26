# LATERAL derived tables on 4.2

Issues #25376 and #23099. Revision 2, 2026-12-26.

The revision addresses the two independent reviews of 1f8f0296d2. The
feature crosses the stored SQL and planner contracts. Keep the existing
execution model and reject inputs whose evaluation cannot be preserved.
No catalog, protocol or persistent identifier changes are needed.

A derived table may read an enclosing query block. The LATERAL modifier also
exposes completed FROM operands to its left. The modifier belongs to the
aliased table expression so that stored view SQL keeps the same scope after
formatting and reparsing. The ordinary table binder still owns alias, column
list, snapshot, CTE and privilege resolution. With a comma before an explicit
join, only the lateral expression can see the earlier comma operands through
this extra scope. Carry dependencies through parentheses and nested joins.
Reject a right operand of RIGHT or FULL JOIN when it reads the left operand
of that edge. An independent right operand is legal.

The lexer recognizes LATERAL before a parenthesized query. A qualified
name after a dot and legacy unqualified identifiers in stored views remain
identifiers. Formatting quotes the identifier when it is named lateral.

## Relational evaluation

The APPLY pipeline constructs a table function from a function scan. A SQL
subquery can contain an entire relation with multiple reductions. Plan it with
the existing relational operators. A correlated filter that can already pass
through a transparent ordinary derived table keeps that rewrite.

Consider this query.

```sql
select p.id, x.v
from parent p
left join lateral (
    select c.v from child c
    where c.k = p.k
    order by c.v desc, c.id
    limit 2 offset 1
) x on x.v > 0;
```

1. Collect captured columns by binding tag and slot. For this example only
   `p.k` is needed. A reference belonging to a more distant query is left
   for that query's own input, even across a subquery inside a derived table.
2. Copy the repeatable left input with fresh binding tags and derive the
   distinct tuples of captured values. Encode each tuple with `serial_full`
   to preserve NULL markers. The original equality in the WHERE clause
   retains SQL three-valued logic.
3. Attach the tuples below the dependent expressions. Carry a private key
   through projections, set arms, DISTINCT, grouping and window partitions.
   For an implicit group, restore missing tuples with each aggregate's
   empty-input value before HAVING. An explicit group has no such row.
4. Use ROW_NUMBER partitioned by the key and the original sort specifications.
   The example accepts row numbers 2 and 3 per key. Widen the upper bound
   before adding an offset, including when the bound is prepared. Preserve
   the compiler's early stop for literal LIMIT 0.
5. Match the result back to the original parent rows on the private key and
   the user's ON predicate. A child value excluded by ON cannot promote a
   lower-ranked row. Distinct parents sharing a key get their own output
   rows. Only user columns are visible to star expansion.

## Evaluation and replay

* Bind the parameter lookup and ordinary ON predicates before flattening
  an INNER JOIN subquery. Any copy that evaluates the subquery must see the
  same pairs. Forward references from transparent inputs to their owner.
* For CASE, IF, COALESCE and IFNULL, apply the branch condition to every
  parameter copy before grouping. Also guard the final match, since two
  rows sharing a parameter can take different branches. A selected scalar
  with two matches still raises 1242. Reject an opaque conditional demand.
* Traverse the pagination bounds, VALUES cells and SINGLE distinct key as
  well as projections, sort keys, predicates and window expressions. Keep
  prepared bounds. Refuse side effects and row-count-sensitive diagnostics
  before copying or rewriting expressions. VALUE_SCAN cannot evaluate a
  correlated cell before its input is attached.
* A copied PARTITION and its WINDOW producers share their new tag and
  retain their original slot numbers. Before copying ROW_NUMBER, refine
  ties on the original producer using the scan primary key or row ID and
  any parameter key. Both reads now choose the same row, including when
  an earlier page has already become a window filter. RANK and DENSE_RANK
  retain peer groups. Reject replays without a proven stable identity.
* Preserve an implicit outer group and any group with consumed aggregate
  columns. Never invent an unsupported aggregate's empty result. A paged
  set arm projects the original visible columns followed by the private
  parameter key. This layout must hold even when only row count is needed.

## Cost and limits

Each domain contains at most as many tuples as its left input. A range
predicate can still require comparing every tuple with every inner row.
A window may buffer all matches in a partition. Existing join, group, window
and sort operators own batches, spill policy, cancellation and cleanup.
There is no per-parent compile, thread, channel or persistent execution state.

Reject unsupported parameter codecs, non-repeatable sources, locking reads
and plans whose estimated expansion exceeds the planner guard. Set arms and
implicit aggregates can each need a fresh domain. Repeating a volatile
expression or an independently paged source could change the values used to
match back. Add a materialized common input before admitting those cases.
For deterministic Top-N selection, include a unique tie-breaker in ORDER BY.

The parser round-trip, planner capture checks and shared-cluster MySQL tests
in `lateral_test.go` and `lateral_replay_test.go` cover separate contracts. The subquery
regression also checks empty and non-empty intermediate query blocks.
