# MySQL compound routines in 4.2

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
syntax can select one of several overloads.

`COMMENT` and `SQL SECURITY` use the existing catalog fields. The authenticated
creator remains the stored owner. A supplied `DEFINER` cannot grant privileges
or switch the execution principal. Data access and determinism clauses are
declarations. They do not change access checks, transaction rules or optimizer
decisions. The original quoted procedure, `AS BEGIN` and `LANGUAGE SQL AS`
function forms remain available.

## CALL

The parser saves the original compound text. CALL reparses it with the stored
SQL mode and uses the existing procedure interpreter. The local form of
`SELECT ... INTO` runs in the procedure transaction. The output callback
captures one typed row across batches and passes no result set to the client.
Projection width and target types are checked before assigning values. NULL
is a value. An empty result preserves existing values and issues a warning.
More than one row is an error. Ordinary SELECTs retain their result boundaries.

OUT starts as NULL even for an undefined caller variable. INOUT reads the
caller value first. Successful completion publishes outputs in parameter order
after the procedure's transaction finishes. A failed statement or commit
leaves the caller's variables unchanged.

## Scalar SQL functions

The scalar compiler lowers a direct RETURN or an expression-oriented compound
body into the existing SQL UDF expression format. Parameters use positional
markers. Locals carry their declared casts. IF branches become CASE arms,
with independent continuations for early RETURN. Every reachable path needs
a return value. The binder resolves actual arguments before expansion, so a
column retains its identity in the caller. The same vectorized expression can
run in a projection or predicate.

The supported statements are DECLARE, SET of local names, IF with optional
ELSEIF and ELSE, single-target SELECT INTO, and RETURN. A SELECT must be a
single projection without a table or an ungrouped aggregate guaranteed to
produce one row. This avoids changing zero-row assignment semantics. Result
sets, loops and writes belong in procedures. As with other expression UDFs,
a reference may be evaluated more than once or an unused value eliminated.
Use expressions without side effects or dependencies on evaluation count.

The compiler bounds expansion work and branching depth. The binder tracks
active signatures, bounds copied argument trees and unwinds on errors. This
uses the existing function and procedure catalogs without a migration,
a new execution opcode or a table-returning function format.

The regression suite is named `TestMySQLRoutine`. The wire test runs two
pinned MySQL connections against a shared embedded cluster.
