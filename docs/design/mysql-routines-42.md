# MySQL compound routines in 4.2

Status: Approved by gemini_brain (Supervisor) on 2026-12-27 for 4.2-dev PR delivery

Send each definition as a single statement. In a client that splits statements at
semicolons, use the client's delimiter command around the definitions.

```sql
CREATE PROCEDURE p_basic(IN p_min INT, OUT p_cnt INT)
BEGIN
  SELECT COUNT(*) INTO p_cnt FROM t_routine WHERE id >= p_min;
  SELECT id, v FROM t_routine WHERE id >= p_min ORDER BY id;
END;

CREATE FUNCTION f_add(x INT, y INT) RETURNS INT DETERMINISTIC NO SQL
BEGIN
  RETURN x + y;
END;

CALL p_basic(2, @cnt);
SELECT @cnt, f_add(2, 3);
```

## DDL and compatibility

The grammar accepts an optional definer, a qualified name, an optional
`IF NOT EXISTS` and characteristics in any order. `OR REPLACE` and
`IF NOT EXISTS` exclude each other. A signature-free `DROP FUNCTION`
requires an unambiguous name, even with `IF EXISTS`. The existing signature
syntax can select one of several overloads. On an upgraded catalog with
several same-name legacy rows, CREATE OR REPLACE and IF NOT EXISTS compare
the declared argument types. A single existing row retains name-based
replacement semantics, including changes to the signature.

Use a schema qualifier to call a stored function whose name matches a
built-in. Ordinary unqualified calls retain built-in precedence. Backticks
also identify stored calls and can delimit names containing punctuation or
spaces. The four routine words `RETURN`, `DETERMINISTIC`, `READS` and
`MODIFIES` remain valid identifiers. The AST stores the definer as separate
account fields and preserves quoted languages and explicit assignment scopes
when a definition is formatted. Only bare builtin calls participate in
special rewrites such as SQL_AUTO_IS_NULL or implicit NAME_CONST headings.
Explicit stored calls retain their identity even if the expanded expression
has the same shape as the builtin. LOAD DATA rejects explicit stored calls
in SET before translating any bare NULLIF assignment to a file token map.

`COMMENT` and `SQL SECURITY` use the existing catalog fields. The authenticated
creator remains the stored owner. A supplied `DEFINER` cannot grant privileges
or switch the execution principal. Data access and determinism clauses are
declarations. They do not change access checks, transaction rules or optimizer
decisions. The original quoted procedure, `AS BEGIN` and `LANGUAGE SQL AS`
function forms remain available.

## CALL

The parser saves the original compound text. CALL reparses it with the stored
SQL mode and uses the existing procedure interpreter. Regenerated SELECTs
and conditions use the same mode, SQL string literals, byte-exact binary
literals and replayable comparison operators such as REGEXP. The local form of
`SELECT ... INTO` runs in the procedure transaction. The output callback
copies one typed row across batches and passes no result set to the client.
The interpreter holds the copy through assignment, then frees it on every
exit. Physical vectors keep binary JSON, fractional temporal precision, UUID,
YEAR and wide decimals intact. ENUM conversion uses the projection's member
list and the declared target domain. SET locals retain the bitmap and
declared domain. Assignments between domains map by member, including the
empty member. When different bitmaps have the same display text, OUT and
INOUT keep the bitmap and domain in the session. SELECT displays the labels
while numeric casts read the original bits. ORDER BY, HAVING, DISTINCT and
GROUP BY operate on the visible projection before INTO consumes the bitmap.
DISTINCT and GROUP BY map equal labels to a canonical bitmap regardless of
input order. Sorting alone retains the source bits. A singleton empty
member uses an explicit binary collation to distinguish its domain from an
unsigned integer.

EXECUTE USING binds each SET marker to its current domain. Text contexts
and Starlark receive labels, numeric contexts receive bitmaps, and SET
targets map members from the source domain. Derived SELECTs for prepared
SET and DO, the population query for CREATE TABLE AS SELECT and compile
retries use the original marker positions and domains. Account statements
consume the labels of string arguments directly. Prepared direct reads of
@s rebind when a SET domain changes or the variable enters or leaves SET.
An explicit @s always reads the session variable, even when a procedure
with a local s reuses a plan bound outside the procedure. A bare local s
still reads the procedure variable.
Binary and exact decimal output parameters retain their
binary flag or decimal precision and scale when passed through session
variables and EXECUTE USING, including for NULL outputs.
Projection width and target types are checked before assigning values. NULL
is a value. An empty result preserves existing values and issues a warning.
More than one row is an error. Ordinary SELECTs retain their result boundaries.

OUT starts as NULL even for an undefined caller variable. INOUT reads the
caller value first. SQL and Starlark CALLs read pending outputs before
session values. This includes mo.getvar and Starlark configuration lookups.
Each successful nested call passes its outputs back to its parent in
declaration order. A failed call discards its own outputs even when the
caller handles the error. The transaction owner publishes the final values
only after a successful commit. A conversion or commit error propagates to
the caller and leaves previously published values intact.
Explicit session writes such as SET @x remain session writes, supersede an
earlier pending output of the same name and survive rollback. SET NAMES
and SET CHARACTER SET are unsupported in procedures.

## Scalar SQL functions

The scalar compiler lowers a direct RETURN or an expression-oriented compound
body into the existing SQL UDF expression format. Parameters use positional
markers. Locals carry their declared casts. IF branches become CASE arms,
with independent continuations for early RETURN. Every reachable path needs
a return value. The binder resolves actual arguments before expansion, so a
column retains its identity in the caller. The same vectorized expression can
run in a projection or predicate. Unqualified table and nested function
references resolve in the defining database. A stored query cannot capture
caller columns or CTEs, including through a GROUP BY or LIMIT context that
has no binder. Prepared statements referencing SQL UDFs rebind on execution
so DROP and replacement take effect across sessions.

The supported statements are DECLARE, SET of local names, IF with optional
ELSEIF and ELSE, single-target SELECT INTO, and RETURN. A SELECT must be a
single projection without a table or an ungrouped aggregate guaranteed to
produce one row. This avoids changing zero-row assignment semantics. Result
sets, loops and writes belong in procedures. Only a bare local or parameter
name can be assigned. SET SESSION, SET LOCAL, @@ and @ targets are rejected.
Omitted CHAR and BINARY widths mean one character or byte for parameters,
locals and returns.

Inlining can duplicate or discard an expression. This implementation accepts
a conservative subset of expressions. The compiler rejects volatile built-ins
in the body. Locals also reject calls to replaceable stored functions and
explicit casts that can emit diagnostics. At bind time, every actual operand
is checked for evaluation-count sensitivity, even for an unused parameter.
For example, `f_add(RAND(), 1)` and `f_add(NEXTVAL('s'), 1)` fail before
execution. Assign a volatile result to a session variable first when the
application needs one evaluation.

The compiler rejects an assignment that could be overwritten or go unread
on a path to RETURN. An unused local could otherwise hide its implicit
conversion error or remove a SELECT dependency from the plan. NULL and
in-range integer initializers are safe to discard. A reference can disappear
in arithmetic folded to NULL, a short-circuited BETWEEN, IN or tuple
comparison, or an argument to a replaceable function. Such references alone
cannot prove a read. If a legacy SQL function expands to an untyped NULL
in an arithmetic operand, binding the enclosing routine rejects the
operation before folding can remove the other operand. These conservative
checks can reject valid routines.

A versioned SQL comment and a generated CAST or CASE identify compiled
routines. Legacy LANGUAGE SQL AS bodies retain their original evaluation
rules when called independently. When a legacy body would match both the
marker and the generated expression shape, the writer adds an inert comment
before the body to distinguish the two forms.

The compiler bounds expansion work and branching depth. The binder tracks
active signatures, bounds copied argument trees and unwinds on errors. This
uses the existing function and procedure catalogs without a migration,
a new execution opcode or a table-returning function format.

The regression suite is named `TestMySQLRoutine`. Wire tests run two
pinned MySQL connections against a shared embedded cluster. The R2 tests
use the prefix `TestMySQLRoutineR2` and include typed output, rollback,
scope isolation, catalog lookup, formatting and prepared execution.
TestMySQLRoutineR3 covers nested Starlark transactions, output metadata,
assignment dependencies, explicit stored calls and binding boundaries.
