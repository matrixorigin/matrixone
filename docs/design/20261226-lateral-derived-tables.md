# LATERAL derived tables on 4.2

Issues #25376 and #23099. Revision 11, 2026-12-27.
Status: Approved by gemini_brain (Supervisor) on 2026-12-27 for 4.2-dev PR delivery.

The revision addresses the independent reviews of 1f8f0296d2, 437cfdd464,
ca4d1010df, c91d50b79d, 12ee42ae75, 98727e603c, 19881fb9b5, 753d809541,
3f61a4ef34 and 20412213b8. The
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

The lexer recognizes LATERAL in table-factor positions before a parenthesized
SELECT, WITH, VALUES or TABLE query. Nested parentheses alone do not imply
a query. An INSERT target or a call like `SELECT lateral((7))` stays an
identifier when old SQL text is replayed. A qualified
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

## Revision 3 decisions

* Keep independent inputs intact and attach the parameter relation above
  them. A CTE occurrence that acquired a private ordering column no longer
  fits a shared scan of the original width. An independent set arm retains
  its own column tag when the key comes from a different producer.
* Attach below the physical PARTITION of a dependent WINDOW. Match every
  logical partition expression, including the original SQL keys, in order.
* Retain aggregates with subtotal flags, physical keys or filters. Projecting
  raw keys would omit the synthetic NULLs of ROLLUP, so a correlated COUNT
  could miss the group for which it should produce zero.
* Check both operands of the bound quantified comparison and its original
  left expression for observable evaluation counts. Reject unsafe calls,
  including NEXTVAL, before execution. A conditional comparison that can
  raise errors on skipped rows is also rejected. Use the existing residual
  MARK predicate for equality that is not hash-exact. Preserve UNKNOWN.
* Require repeatable visible values across both reads. Floating-point
  aggregation can change with partial merge order. Refuse a replay without
  proof of a single input row per group. Also check representative values
  chosen by grouping, DISTINCT and UNION. A different visible encoding can
  otherwise turn a rounding or collation difference into a missing row.

## Revision 4 decisions

* Track every plan node mutated in place by `stabilizeWindow` (`WINDOW.OrderBy`)
  or `replayKeys` (`pullupThroughProj`) in `QueryBuilder.mutatedPlanNodes`.
  Reject shared CTE reuse in `canReuseCTE` whenever any node in any CTE
  occurrence's subtree was mutated, even if the occurrence root's projection
  width did not change.
* Replace the aggregate blacklist in `repeatableGrouping` with an explicit
  allowlist of proven commutative, associative, representation-canonical
  aggregates: `COUNT`, `STARCOUNT`, non-float `SUM`/`AVG`/`MIN`/`MAX`/`MEDIAN`,
  `BIT_AND`/`BIT_OR`/`BIT_XOR`, `HLL_ADD_AGG`/`HLL_MERGE_AGG`/`APPROX_COUNT`/
  `APPROX_COUNT_DISTINCT`. All other aggregates (including
  `BITMAP_CONSTRUCT_AGG`/`BITMAP_OR_AGG`, `VAR_POP`/`STDDEV_POP`/`VAR_SAMP`/
  `STDDEV_SAMP`, `APPROX_PERCENTILE`, `AVG_TW_CACHE`, and serialized
  map-backed sketches) default to requiring a single-row-per-group proof.
* Track table-reference clause vs expression context across nested parentheses
  in the MySQL lexer (`FROM`, `UPDATE [LOW_PRIORITY|HIGH_PRIORITY|DELAYED]
  [IGNORE]`, `USING`, `JOIN`, `STRAIGHT_JOIN`, `APPLY`, `{ OJ ... }` vs
  expression clauses such as `SELECT`, `WHERE`, `ON`, `GROUP`, `HAVING`,
  `ORDER`, `LIMIT`, `SET`, `VALUES`, `INTO`, `;`). Admit `,` and `(` before
  `LATERAL` only inside table-reference clauses, and restore table-reference
  context when a top-level `,` closes an `ON` expression.

## Revision 5 decisions

* Remove `BITMAP_CONSTRUCT_AGG` and `BITMAP_OR_AGG` from the unconditional
  `repeatableGrouping` allowlist because Roaring container merge order can
  serialize identical sets with different container encodings (run vs bitmap).
  Both now require the existing single-row-per-group proof.
* Resolve declared `utf8mb4_0900_*` column and table-default collations for
  correlated `*plan.Expr_Corr` `LIKE` subjects by walking enclosing scopes and
  `TableBinder` prefixes in `like0900Collation`, preserving explicit `COLLATE`
  precedence and illegal-mix errors.
* Refine lexer clause disambiguation so `FROM` inside `SUBSTRING`/`SUBSTR`/
  `MID`/`TRIM`/`EXTRACT` stays in expression mode, `SELECT STRAIGHT_JOIN` does
  not enter table-reference mode, index hints `FOR ORDER BY`/`FOR GROUP BY`
  preserve `FROM`, and `RETURNING`, `INTO_USER_VARIABLE` and `ON DUPLICATE KEY
  UPDATE` reset back to expression mode.
* Reject `AliasedTableExpr.Lateral` in `publishedViewAdmission.tableAllowed`
  so published-view private draft admission declines `LATERAL` (`ErrNotSupported`
  internally) and falls back to public resolution (`ErrNoSuchTable` if the
  referenced base table is unpublished; direct `ErrNotSupported` propagation
  only when a private dependency was already requested, such as a nested view
  following a private read).

## Revision 6 decisions

* Resolve `utf8mb4_0900_*` `LIKE` subject collations structurally through pure
  column pass-through outputs across `Node_PROJECT` (ordinary derived tables,
  multi-level renamed/reordered projections, CTEs, and decorrelated chained
  `LATERAL` domains), `Node_AGG` (`BindingTags[0]` grouping keys), and active
  outer `BindContext.groupTag` expressions, while recording explicit projection
  `COLLATE` overrides in `QueryBuilder.likeExplicitCollation` (and preserving
  them across `copyCorrelatedSetInput`) and never inheriting declared collations
  onto computed expressions, aggregates, or set operations.
* Keep `lateralClauseFuncFrom` sticky at its parenthesis level in the MySQL
  lexer so tokens inside `SUBSTRING`/`SUBSTR`/`MID`/`TRIM`/`EXTRACT` (including
  `returning` and `VALUES(...)`) cannot leave function-`FROM` mode before `FROM`;
  disambiguate non-reserved `RETURNING` contextually so table names, `AS returning`
  aliases, and `ON` operands preserve table-reference/join context while real DML
  `RETURNING` clauses reset to expression mode; and preserve `lateralClauseJoinOn`
  for `VALUES(col)` expressions.

## Revision 7 decisions

* Track top-level DML `RETURNING` eligibility (`lateralAllowReturning`, reset on
  `;`/EOF/`setScanner`) so standalone `SELECT`, `CREATE [OR REPLACE] VIEW`,
  CTEs, and parenthesized subqueries treat unquoted `returning` unconditionally
  as an identifier without disturbing table-reference or `ON` state.
* In top-level DML `ON` clauses, distinguish a real `RETURNING` clause from an
  operand identifier via the grammar's operand-expecting predecessor set
  (`joinOnExpectsOperand`, including `COLLATE binary` and `::BINARY` typecast
  suffixes vs unary `BINARY`), eliminating lookahead confusion between
  `LEFT(...)`/`RIGHT(...)` calls in `RETURNING` lists and `LEFT`/`RIGHT JOIN`.

## Revision 8 decisions

* Exclude `TYPECAST BINARY` (`::BINARY`) alongside `COLLATE BINARY` in
  `joinOnExpectsOperand` so completed `::BINARY` cast suffixes in DML `ON`
  clauses transition cleanly into `RETURNING`.

## Revision 9 decisions

* Detect `MERGE INTO` on the post-disambiguation `INTO` token (when
  `l.lastToken == MERGE && !l.nextTokenIs(OUTFILE)` at `len(lateralClauseStack) == 0`)
  so `MERGE INTO` inside every compound-statement entry (`SPBEGIN`, `THEN`,
  `ELSE`, `DO`, `LOOP`, `REPEAT`, `WITH (...)`, `;`) enables `lateralAllowReturning`
  even with `WHEN NOT MATCHED THEN INSERT (col) VALUES (...)`, while
  `SELECT (1) merge INTO @v` (already rewritten to `INTO_USER_VARIABLE`) and
  `INTO OUTFILE` never enable DML `RETURNING` mode.

## Revision 10 decisions

* Unify the lexer's LATERAL clause, statement-start, `CASE`-expression depth,
  and DML `RETURNING` eligibility into a single per-parenthesis frame state
  (`lateralFrameState` / `lateralStack`). Statement-start tracking ensures
  `MERGE INTO` only arms `allowReturning` at genuine statement/post-CTE entries
  (never mid-statement in `DATA BRANCH PICK merge INTO` or `LOAD DATA ... merge
  INTO TABLE`); compound branch keywords (`ELSE`/`ELSEIF`/`WHEN`/`END`/`UNTIL`)
  reset the current frame at `caseExprDepth == 0` even without a trailing
  semicolon while preserving `CASE ... END` expressions and `MERGE ... WHEN
  [NOT] MATCHED THEN`; and per-frame isolation lets CTE-nested DML statements
  (`WITH c AS (MERGE/INSERT/REPLACE/DELETE/UPDATE ... RETURNING ...)`) arm
  `RETURNING` cleanly inside their own parenthesis frame without leaking into
  surrounding or nested `SELECT` queries.

## Revision 11 decisions

* Close four frame-boundary invariants in `mysql_lexer.go`:
  1. Require `l.lastToken != WHILE && !l.exprExpectsOperand()` before `DO`
     terminates `lateralStmtWhileCond`, so non-reserved `do` identifiers inside
     `WHILE` conditions (`WHILE do = 1 DO`, `WHILE do DO`, `WHILE 0 = do DO`,
     `WHILE p.do DO`, `WHILE NOT do DO`) never prematurely leave the condition.
  2. Track `MERGE` header/condition vs action phase (`lateralMergePhase`) so
     `returning` identifiers in `MERGE INTO returning USING s AS returning ...`
     and `UPDATE SET returning = 1, returning = 2` never exit `MERGE`, while a
     confirmed `MERGE ... RETURNING` clause clears `mergePhase` so a subsequent
     semicolon-free outer `CASE WHEN` branch resets cleanly (still preserving
     SQL `CASE ... END` expressions inside `RETURNING`).
  3. Push/pop `{ ... }` frames on `lateralStack` with explicit delimiter
     matching (`delim: '('` vs `'{'`) so table snapshot expressions like
     `p {timestamp = 1 + returning}` and ODBC `{ d returning }` stay isolated
     from outer DML `RETURNING` while `{ oj lateral (...) }` preserves
     `TableRef` and restores outer `TableRef`/`allowReturning` on `}`.
  4. Split `';'` from EOF (`0`) so semicolons inside parenthesized compound
     blocks (e.g., `WITH c AS (BEGIN SELECT 1; END)`) reset only the innermost
     frame (preserving `delim`) without clearing enclosing DML frames.

## Revision 12 decisions

* Guard `case SET:` in `advanceLateralContext` with `l.lastToken != TYPECAST`
  so PostgreSQL-style `::SET(...)` casts inside `JOIN ON` expressions (e.g.,
  `NULL::SET('a') IS NULL, {OJ r JOIN s USING(k)}, LATERAL (SELECT 7) x`)
  preserve `lateralClauseJoinOn` instead of resetting to `lateralClauseExpr`
  while assignment `SET` clauses (`UPDATE ... SET`, `INSERT ... SET`,
  `REPLACE ... SET`, `MERGE ... UPDATE SET`) continue to enter expression mode.
* Merge `upstream/4.2-dev` (`ce7464f024`) cleanly with double-`goyacc` parser
  regeneration (`0/0` conflicts, byte-identical SHA-256) preserving `#36329`
  `SHOW` metadata / `user_lock_option` and `#36186` `REPLACE`/FK rules.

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
in `lateral_test.go`, `lateral_replay_test.go`, `lateral_boundary_test.go`,
`lateral_context_test.go` and `lateral_guard_test.go`
cover separate contracts. The subquery
regression also checks empty and non-empty intermediate query blocks.
