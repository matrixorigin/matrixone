- Status: draft
- Start Date: 2026-12-14
- Authors: fengttt
- Implementation PR:
- Issue for this RFC: #34705

# User-defined table functions

# Summary

`CREATE FUNCTION ... RETURNS TABLE` defines a function that is called in a FROM
clause and returns rows. There are two flavors:

```sql
-- 1. SQL: the body is one query, a parameterized view.
CREATE [OR REPLACE] FUNCTION get_active_orders(min_total decimal(12,2))
RETURNS TABLE (order_id int, customer_name varchar(100), total decimal(12,2))
LANGUAGE sql AS
'select id, customer_name, total from orders
  where status = ''active'' and total >= min_total';

select * from get_active_orders(100) o where o.customer_name like 'A%';

-- 2. Callbacks: the engine drives functions the user names, as for
--    CREATE AGGREGATE.
CREATE [OR REPLACE] FUNCTION my_series(lo bigint, hi bigint)
RETURNS TABLE (n bigint) (
    [ STYPE    = state_type | (state_type [, ...]), ]
    [ INITFUNC = initfunc, ]
    NEXTFUNC = nextfunc
);
```

A SQL table function is inlined where it is called, so the optimizer sees through it:
filters push into the body, and the body's tables use their indexes. A callback
table function runs as a table-function operator. It calls NEXTFUNC repeatedly
until NEXTFUNC says the invocation is finished. Each call yields one row and the
next state, and one vectorized call advances every live invocation in a batch.

Flavor 2 needs functions that return several values per call. That is phase 4 of
the aggregate RFC (20261211_aggregate_framework_and_uda.md, section 4, issue
#34440). This RFC uses that plumbing as specified there.

# Motivation

MatrixOne has about forty builtin table functions and no user-defined ones.
`select * from f(1)` reaches `buildTableFunction`, misses its `switch`, and fails
with "table function 'f' not supported". Users who want a reusable,
parameterized row source have three poor options:

- A view, which cannot take parameters.
- A scalar UDF that returns a JSON array, wrapped in `unnest`. The result columns
  are untyped JSON, and the whole array is built in memory per call.
- The WASM `moplugin_table`, which has the same JSON-only output and needs a
  compiled plugin.

# Technical Design

## 1. Declaration

`func_return` gains a table form:

```
func_return:  column_type
           |  TABLE '(' table_return_column [, ...] ')'
table_return_column:  ident column_type
```

- Every output column has a name and a type. Names are unique, compared
  case-insensitively like column names.
- `tree.ReturnType` gains `Columns []*ReturnColumn{Name, Type}`. A non-empty list
  means RETURNS TABLE. It formats back as written.
- `RETURNS TABLE` with `LANGUAGE sql` is flavor 1. `RETURNS TABLE` followed by a
  parenthesized option list and no LANGUAGE is flavor 2. RETURNS TABLE with
  Python, Starlark or jq is refused for now (section 6).

**Catalog.** A table function is a row in `mo_user_defined_function`, like any
function:

- `retType` holds the marker `TABLE(K)`. `retType` is varchar(20) and cannot hold
  the columns. The marker follows the aggregate RFC's `TUPLE(N)` convention for
  multi-value returns.
- `return_descriptor` holds the declared argument types and the ordered columns
  as JSON: `{"args":["DECIMAL(12,2)"],"columns":[{"name":"order_id","type":"INT"}, ...]}`.
  A type is stored as the SQL text it was declared with (`DECIMAL(12,2)`,
  `VARCHAR(100)`), and is parsed again when the function is bound. That keeps
  width, scale, charset and ENUM values exactly as declared. The argument types
  are needed because the `args` column keeps only type names (`decimal`), and a
  table function casts its arguments to the declared types.
- `return_descriptor` exists only in tenants with the function revision catalog.
  CREATE of a table function is refused before that upgrade; readers select the
  column only for a row whose `retType` is `TABLE(K)`.
- Revision rows (`mo_function_revisions.rettype`) carry the same marker. The
  columns are read from the main row, which `CREATE OR REPLACE` updates in the
  same transaction as the new revision.
- No schema change is needed, only a new value convention. Snapshot restore
  copies the rows wholesale. Clone re-creates each function and carries the
  descriptor across.

**Names.** Within a database a name is either a scalar function or a table
function, regardless of arguments. `CREATE FUNCTION` refuses to add an overload of
the other kind. A table function cannot take a builtin table function's name.

**Resolution.** `ResolveUdf` returns table functions as well. The kind is
checked at the call site:

- In FROM, `buildTableFunction` asks the catalog after the builtin and plugin
  lookups fail. A scalar function there is an error: "f is not a table function".
- In an expression, a table function is an error: "f is a table function; call
  it in a FROM clause".

Overloads (same name, different argument types) are resolved by
the existing cast-cost rules. A prepared-statement parameter has no type when
the statement is planned; it matches any argument type and is cast to it.

**Calls.** `f(...)` or `db.f(...)` in FROM. A database-qualified call never
reaches a builtin. Inside a view or another table function, an unqualified name
resolves in that object's database. A call without an alias is named after the
function (`select f.c from f(1)`), as in PostgreSQL; builtin table functions keep
their current rule, which needs an alias to reach their columns.

## 2. Flavor 1: SQL table functions

```sql
CREATE FUNCTION f(a1 t1, ..., aM tM) RETURNS TABLE (c1 u1, ..., cK uK)
LANGUAGE sql AS '<query>';
```

**Body.** It must be exactly one query: SELECT, WITH, TABLE, VALUES or a set
operation, optionally parenthesized. It may refer to an argument by name
(`min_total`) or by position (`$1`), as scalar SQL UDFs do.

- An argument name takes precedence over a column of the same name, which is
  MySQL's rule for routine variables. Qualify the column (`o.total`) to reach it.
  `bindSQLUdfArgument` resolves a single-part name from `sqlUdfArgs` before it
  looks for columns, and `qualifyColumnNames` leaves an argument name
  unqualified so that it reaches that lookup. Scalar SQL UDFs bind only `$n`
  markers, which never collide with a column, so this changes nothing for them.
- CREATE checks that the body parses as one query. It does not bind it, the same as
  scalar SQL UDFs and the same as PostgreSQL with `check_function_bodies = off`.
  The tables a body reads may not exist yet. Errors in the body surface when it
  is first called, and they name the function.

**Binding a call.** `f(e1, ..., eM)` in FROM is replaced by a derived table, as a
view is:

```sql
(select cast(b.`1` as u1) as c1, ..., cast(b.`K` as uK) as cK
   from (<query>) as b(`1`, ..., `K`)) as <alias>
```

The planner builds this directly: it binds the body, then adds one PROJECT node
that casts and renames. A column that already has its declared type is not cast,
so a predicate pushed into the body still matches indexes and block filters.

- The arguments are bound in the caller's scope, then cast to the declared types
  `t1..tM`. Scalar SQL UDFs do not cast; a table function does, because its
  declared types are its interface.
- The body is bound in its own scope (`NewBindContext(builder, nil)`), so it cannot
  see the caller's tables. Unqualified tables resolve in the function's
  database, as in a view body and as in MySQL stored routines. The body uses the
  function's persisted `sql_mode` and POW and radix policies, as scalar SQL
  UDFs do.
- The body must produce exactly K columns. Each is cast to its declared type and
  renamed to its declared name. A wrong count is an error that names the
  function and both counts.
- The call records a plan dependency (`recordRoutinePlanDependency`), so
  `CREATE OR REPLACE` and `DROP` invalidate cached plans that inlined the body.
- A function that reaches itself, directly or through other table functions or
  views, is refused, as a recursive view is.

Because the result is an ordinary derived table, everything downstream is
unchanged: predicate pushdown, index use, join reordering, parallel scans,
remote execution and EXPLAIN. Prepared-statement parameters work as arguments.

**Arguments that read other FROM items.** `from t, f(t.x)` would need the body
to be bound as a LATERAL derived table, and MatrixOne has no LATERAL support. The
first version refuses this case: "arguments of SQL table function f cannot refer
to columns of other tables in the FROM clause". Constants, parameters,
variables and expressions over them work. Section 6 lists two ways to lift the
restriction.

**Privileges.** The body is inlined, so the caller needs SELECT on the tables it
reads. That is exactly how scalar SQL UDFs behave today. A DEFINER mode, where
the function grants its own access, would need the view privilege machinery. It
is left for later.

## 3. The table-function framework, as it is

Flavor 2 has to fit the operator that runs every builtin table function
(`pkg/sql/colexec/table_function`). These properties shape the callback design:

- **One state per operator instance, driven row by row.** `tvfState` is
  `start(nthRow)`, `call()`, `end()`, `reset`, `free`. Arguments are evaluated
  once per input batch (`argVecs`), but generation is per input row: `start(i)`,
  then `call()` until a done batch, then the next row. Under APPLY,
  `Apply.Call` drives the same per-row loop through
  `ApplyArgsEval`/`ApplyStart`/`ApplyCall` and replicates the left row for each
  output batch.
- **`end()` cannot emit rows.** It runs once at end of input, only for side
  effects (the index builders write their results there with internal SQL).
- **Output columns are pruned by name.** `Attrs` lists the columns the query
  reads. A state must fill those, in that order, and not the declared list.
- **Everything a remote CN needs travels in the plan.** `pipeline.TableFunction`
  ships `Args`, `Rets`, `Attrs`, `Params` (bytes) and `IsSingle`. Nothing else
  reaches a remote CN, so a definition must be self-contained in `Params`.
- **Parallelism comes from the input.** Under APPLY there is one operator per
  pipeline of the left input. Standalone (constant arguments) is one pipeline.
- **Lifetime.** Reset and Free run on success, error and cancel. `free` gets
  `pipelineFailed` and the error. Cancellation is noticed only between `Call`s.

## 4. Flavor 2: callback table functions

### 4.1 Signatures

With arguments `a1..aM`, state `s1..sN` and output columns `c1..cK`:

| Callback | Called as | Must return | Required |
|---|---|---|---|
| INITFUNC | `initfunc(a1..aM)` | exactly `(s1..sN)` | no; without it the state is the arguments, so STYPE must equal the argument types or be omitted |
| NEXTFUNC | `nextfunc(s1..sN)` | exactly `(more bool, c1..cK, s1..sN)` | yes |

- **STYPE** defaults to the argument types. Its syntax is the aggregate's:
  `STYPE = bigint` or `STYPE = (bigint, varchar(100))`.
- **One invocation per input row.** INITFUNC builds the invocation's state.
  Then NEXTFUNC is called with the state. When `more` is true, `c1..cK` is one
  output row and `s1..sN` is the state for the next call. When `more` is false
  (or NULL) the invocation ends; that call's other values are ignored. So an
  invocation that yields R rows makes R + 1 NEXTFUNC calls.
- **Why one NEXTFUNC, not separate DONE, EMIT and ADVANCE functions.** The
  separate form would let a builtin fill one of the roles. It would also triple
  the calls per row, and a Python call is a round trip to the worker. With a
  state of two or more columns NEXTFUNC is a multi-value function anyway, so
  builtins could not fill the role.
- **Why the state is threaded through the calls.** A callback is an ordinary
  function, with no memory between calls. The engine owns the state, as it owns
  an aggregate's state, and keeps it in vectors. That is what lets one call
  advance many invocations at once (4.3), lets the definition run on any CN with
  no catalog access, and lets SQL, Starlark, jq and Python callbacks all work.
- **Function references** follow the aggregate RFC (section 5.1) exactly:
  - a name, bare or quoted, resolved like the SQL call `name(args)` with the
    callback's argument types;
  - builtins first, then UDFs in the function's database, with the same casts;
  - return types must equal the declared ones exactly.

  INITFUNC may be a builtin when N == 1. NEXTFUNC returns at least two values,
  so it is always a UDF declared `RETURNS (bool, ...)`, in any language.
- **NULL handling**, PostgreSQL's strict rules per function:
  - a strict INITFUNC with any NULL argument yields no rows for that
    invocation (as a strict PostgreSQL set-returning function);
  - a strict NEXTFUNC with any NULL state column ends the invocation;
  - without INITFUNC no strictness applies: NEXTFUNC sees the arguments as they
    are.

Example. `series_next` is one SQL expression list, so it runs at builtin speed:

```sql
CREATE FUNCTION series_next(cur bigint, hi bigint)
RETURNS (more bool, n bigint, cur bigint, hi bigint)
LANGUAGE sql AS 'select $1 <= $2, $1, $1 + 1, $2';

CREATE FUNCTION my_series(lo bigint, hi bigint)
RETURNS TABLE (n bigint) (NEXTFUNC = series_next);

select * from my_series(1, 3) s;                 -- 1, 2, 3
select t.id, s.n from t, my_series(1, t.k) s;    -- lateral: runs under APPLY
```

A tokenizer in Starlark keeps the unread text in its state:

```sql
CREATE FUNCTION tok_next(rest varchar) RETURNS (bool, varchar, varchar)
LANGUAGE starlark AS
'def f(rest):\n  rest = (rest or "").lstrip()\n  if rest == "": return (False, None, None)\n  i = rest.find(" ")\n  if i < 0: return (True, rest, "")\n  return (True, rest[:i], rest[i:])'
HANDLER 'f';

CREATE FUNCTION words(s varchar) RETURNS TABLE (word varchar) (NEXTFUNC = tok_next);
```

### 4.2 Catalog and plan

- **Catalog row:** `language = 'callback'`, `retType = TABLE(K)`, columns in
  `return_descriptor`. The body is versioned JSON, in the aggregate's format:

  ```json
  {"definition_schema_version": 1,
   "stype": ["BIGINT", "BIGINT"],
   "nextfunc": {"db": "d", "name": "series_next", "arg_types": ["BIGINT", "BIGINT"]}}
  ```

- **References are by (db, name, exact signature).** `DROP FUNCTION` of a
  referenced callback is refused and names the table function. `CREATE OR
  REPLACE FUNCTION` that changes a referenced callback's return types is
  refused. These rules and their code are shared with CREATE AGGREGATE.
- **Plan.** A call binds to a FUNCTION_SCAN with `TblFunc.Name = "__mo_udtf"`.
  Its arguments are the call's arguments, cast to the declared types.
  `TblFunc.Param` holds a marshaled descriptor:

  ```proto
  message UdtfDefinition {
    FunctionRef function = 1;          // id + revision, for diagnostics
    repeated Type state_types = 2;
    Expr initfunc = 3;                 // optional: N values over $0..$M-1
    Expr nextfunc = 4;                 // 1+K+N values over $0..$N-1
    bool initfunc_strict = 5;
    bool nextfunc_strict = 6;
  }
  ```

  The callbacks are bound as ordinary calls over synthetic column references,
  as the aggregate RFC binds SFUNC. A SQL body is expanded, Python becomes a
  `RoutineCall`, and Starlark and jq become the hidden script builtins. Each
  revision is recorded as a plan dependency. `Params` already travels to remote
  CNs, so remoterun needs nothing new.

### 4.3 Execution

A new state, `udtfState`, compiles the two expressions once, at Prepare. INITFUNC
uses expression executors, and NEXTFUNC uses the aggregate RFC's
multi-expression executor (`newMultiOp`). The state runs invocations in lockstep:

1. For an input batch of n rows, one INITFUNC call turns the n argument rows into
   n states. With no INITFUNC, the argument vectors are the states. Rows with
   a strict NULL argument are dropped here.
2. A round makes one NEXTFUNC call over all live states. Rows whose `more` is true
   emit `(source row, c1..cK)`, and their new states stay live. The other rows
   are finished.
3. Rounds repeat until no state is live. A round emits at most n ≤ 8192 rows,
   so each round fills at most one output batch.

The number of rounds is the largest row count of any invocation in the batch,
not the total row count. The output keeps each invocation's rows in order, but
interleaves invocations; SQL gives no order across them anyway.

This needs one framework change: a batch-level contract for APPLY. Today
APPLY calls `start(i)` per left row. A source can now implement an optional
interface instead:

```go
type BatchAppliedSource interface {
    AppliedSource
    // ApplyBatch says whether the prepared source supports the batch calls;
    // every TableFunction has the methods, only some states implement them.
    ApplyBatch() bool
    // ApplyBatchStart starts an invocation for every row of inbat.
    ApplyBatchStart(inbat *batch.Batch, proc *process.Process) error
    // ApplyBatchCall returns the next output batch, with the left row that
    // produced each output row (a selection list for Union). A nil batch
    // means every invocation ended.
    ApplyBatchCall(proc *process.Process) (out *batch.Batch, srcRows []int64, err error)
}
```

For such a source, APPLY gathers the left columns by `srcRows` (one `Union`
with a selection list per output batch). It does not replicate one left row at
a time. OUTER APPLY counts rows per left row and emits the NULL-extended rows
for the zero-count rows when the batch ends. ON conditions are evaluated per
output batch, as now. Standalone use (constant arguments, no APPLY) runs the
same rounds over a single invocation.

Builtins can adopt the batch contract later. `unnest` would gain the most,
because it replicates the left row once per input row today.

**Memory** follows the operator rule: per query, the state vectors (n ≤ 8192 rows
× N columns), one NEXTFUNC result set, and the output batch. All are allocated
once, reused across batches, and freed in Reset and Free, including on cancel.
The state holds no growing buffers.

**LIMIT.** A standalone call with a pushed-down LIMIT stops starting rounds once
the limit is reached.

**Cost.** Each round is one vectorized call: a few expression evaluations for
a SQL callback, one Starlark or jq loop, or one Python RPC. An invocation
that yields R rows costs R + 1 rounds. That is fine when the input has many rows
(the rounds are shared) or when the callback is SQL or Starlark. One standalone
invocation of a Python callback that yields a million rows makes a million
RPCs. Section 6 says what reduces that cost.

## 5. Shared work with the aggregate RFC

| Piece | Aggregate RFC | Here |
|---|---|---|
| `RETURNS (t1, ..., tN)`, `newMultiOp` | phase 4 | NEXTFUNC (required) |
| Function references, strict rules, dependency checks, body JSON | phase 5 | INITFUNC, NEXTFUNC |
| `RETURNS TABLE`, catalog marker, resolution by kind | — | phases A and B |
| Batch APPLY contract | — | phase C |

## 6. Future work

None of this is part of this RFC; each item needs its own design.

- **Lateral SQL table functions.** Two ways would let the arguments of a SQL
  table function read other FROM items (section 2):
  1. Bind the body as a LATERAL derived table, once MatrixOne binds LATERAL. The
     body stays visible to the optimizer, as it is today.
  2. Run the body once per call with internal SQL. That works today, but it
     hides the body from the optimizer and needs a transaction and snapshot
     hand-off per row (see Rationale / Alternatives).
- **Cheaper Python callbacks.** A Python NEXTFUNC returns 1 + K + N values, and
  each value is a separate worker call today, because the values of one
  multi-value Python call are not yet evaluated together. Grouping them makes a
  round one RPC. Under APPLY a round is shared by every invocation of a left
  batch, so the cost per row falls with the batch size. A single standalone
  invocation still costs one RPC per row; a SQL, Starlark or jq callback is the
  fast path for long series.
- **Table functions written in Python, Starlark or jq**, where the handler
  yields the rows itself (`RETURNS TABLE ... LANGUAGE python`). Not planned; see
  Decisions. The handler's state would live inside one runtime, so it could
  not run on a remote CN or vectorize across invocations (see Rationale /
  Alternatives). Until then, RETURNS TABLE with these languages is refused
  (section 1).
- **DEFINER security.** The body runs with the caller's privileges (section 2).
  A DEFINER mode needs the view privilege machinery.

# Implementation plan

- **Phase A: SQL table functions (flavor 1).**
  - Grammar and AST for `RETURNS TABLE`.
  - The catalog marker and descriptor.
  - The name-kind rule.
  - Resolution in FROM.
  - Binding as a derived table, with named and positional arguments.
  - Plan dependencies and the recursion guard.
  - Tests: parser round trip; plan tests (pushdown into the body, argument casts,
    the column-count error, the lateral refusal, recursion); BVT for CREATE,
    REPLACE, DROP, call, prepared statements, views and clone.
  - Database restore (snapshot and PITR) did not restore a database's
    functions and procedures at all, so a view calling one could not be
    re-created. It now copies the database's routine rows (heads, revisions,
    procedures) from the restore point after the tables and before the views,
    validates them as an account restore does, and binds the views in the same
    transaction.
- **Phase B (needs aggregate phase 4): callback table functions (flavor 2).**
  - The grammar option list.
  - Callback resolution, using the function-reference code shared with CREATE
    AGGREGATE (whichever lands first writes it).
  - `UdtfDefinition`, `udtfState` in standalone mode, and APPLY in the
    existing per-row mode.
- **Phase C: batch APPLY.**
  - `BatchAppliedSource` in APPLY.
  - `udtfState` running invocations in lockstep.
  - Benchmark against the per-row mode, with many-row and one-row inputs.
- **Later (section 6).**
  - Lateral SQL table functions.
  - RETURNS TABLE for Python, Starlark and jq handlers.
  - DEFINER security.

# Drawbacks

- A SQL table function's arguments cannot read other FROM items until MatrixOne
  binds LATERAL derived tables.
- A callback table function's cost is a function of its longest invocation. The
  callback interface is general but not the fastest path for a generator that
  emits many rows from one call.

# Rationale / Alternatives

- **Run a SQL body per call with internal SQL.** That handles lateral
  arguments today, but it hides the body from the optimizer, so there is no
  pushdown and no index use. It also needs a transaction and snapshot hand-off
  per row. Inlining is the parameterized-view semantics the issue asks for.
- **Callbacks that keep state inside the language runtime** (a Python generator
  object or an opaque handle). That would not run on a remote CN, could not
  vectorize across invocations, and needs the opaque-handle work. The opaque
  handles of the aggregate RFC can still be used *as* a state column once they
  exist: INITFUNC opens one, and NEXTFUNC reads from it.
- **A callback that returns a whole set (a JSON array of rows) per call.** That
  is `unnest(f(x))`, which works today. It gives no typed columns and no
  streaming.
- **DONE, EMIT and ADVANCE as separate functions.** Rejected in 4.1: three
  calls per row, and builtins still could not fill the roles.

# Decisions

- A named argument hides a column of the same name, as MySQL routine variables
  do. Qualify the column to reach it.
- A false or NULL `more` ends the invocation. There is no "skip this step".
- No generator flavor (`RETURNS TABLE LANGUAGE python|starlark` yielding rows)
  for now. Python, Starlark and jq take part only as callbacks.
- Phase A ships alone. Phase B starts after aggregate phase 4 (#34440), which
  adds the multi-value `RETURNS (t1, ...)` that NEXTFUNC needs.
