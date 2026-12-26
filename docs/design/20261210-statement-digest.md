# `STATEMENT_DIGEST_TEXT` and `STATEMENT_DIGEST` Design and Compatibility Contract

## 1. Overview

`STATEMENT_DIGEST_TEXT(statement)` validates a single SQL statement under the current session `sql_mode`, normalizes MatrixOne's own token stream in MySQL digest style, and enforces `max_digest_length` and MySQL-compatible parse-error disclosure (`3676` vs `3677`).

[`STATEMENT_DIGEST(statement)`](https://github.com/matrixorigin/matrixone/issues/31319) returns the SHA-256 of the UTF-8 bytes produced by `STATEMENT_DIGEST_TEXT(statement)`, encoded as 64 lowercase hexadecimal characters (`VARCHAR(64)`). Both functions share input validation, session settings, NULL handling and error disclosure.

Digest validation and `ParseWithSQLMode` use the same parser, SQL mode and parse limits. Only digest validation enables a per-parse map keyed by the source byte offset at the end of each token. The grammar records identifiers and aliases, literal `NULL`, signs on numeric literals, complete literal lists and statement hint positions as it builds the AST. It also tracks typed temporal literals and signed numbers by expression identity during parsing. The grammar already records top-level delimiters, so a block can contain internal semicolons and the input can have one trailing delimiter.

A second scan with comments uses those offsets to recover original spelling and optimizer hints. This keeps `DATE '2022-01-01'` distinct from a quoted alias and lets a column named `offset` coexist with the `OFFSET` clause. Ordinary statements use the same grammar without recording digest roles.

---

## 2. Compatibility Contract (Property-Based)

MatrixOne's grammar and keyword set differ from MySQL's (and MySQL's own digest output varies across versions). Accordingly, `STATEMENT_DIGEST_TEXT` defines its contract by the following properties rather than byte-for-byte equality with any specific MySQL version:

1. **Equivalence**: Statements that differ only in literal values (including unary signs on numeric literals), literal `IN (...)` list lengths or counts of repeated literal `VALUES` rows of the same shape, whitespace, ordinary comments, keyword letter case, trailing single semicolon, or identifier quoting style (e.g., unquoted vs backticked vs `ANSI_QUOTES` double-quoted) produce the **same** digest text.
2. **Structural Distinction**: Before truncation, statements that differ in SQL structure (clauses, tables/columns, operators, expression shapes, or `SELECT` projection arity) produce **different** digest text.
3. **Readable MySQL-Style Normalization**:
   - Literals normalize to `?` (`TRUE` / `FALSE` and syntactic `NULL` such as `IS [NOT] NULL`, `ON DELETE/UPDATE SET NULL`, and DDL `NULL`/`NOT NULL` column attributes remain keywords).
   - Output references retain their numeric position. Both `f(x).1` and `f(x). 1` end in `. 1`. Bare integer positions in query `ORDER BY` and aggregate argument ordering stay visible. `GROUP BY` also recognizes parenthesized and unary-plus positions. Numeric constants in window ordering, DML ordering and arithmetic expressions remain placeholders.
   - Identifiers are backtick-quoted. Keywords are uppercased. User variables normalize to `@?` and system variables normalize scope prefixes (`@@GLOBAL . \`var\``).
   - Quoted names, including roles, collation names, Iceberg references and CCPR subscription task IDs, retain their identifier spelling. Passwords and string option values remain placeholders. Numeric signs in `CREATE SEQUENCE` and `ALTER SEQUENCE` options normalize with their integer operands.
   - An `IN` list of scalar literals collapses to `IN (...)`. An `IN` list of equal-width literal rows keeps one placeholder per column, as in `IN ( ( ? , ? ) , ... )`, regardless of the number of rows.
   - Repeated literal `VALUES` rows of equal width retain one placeholder per column and any `ROW` prefix, as in `ROW ( ? , ? ) , ...`. A single `VALUES` row stays distinct from repeated rows.
   - Parentheses around literals do not affect classification or numeric sign normalization. Lists accept `DATE`, `TIME` and `TIMESTAMP` literals as well as `_binary` strings and hex literals. Calls such as `DATE(expr)` keep their expression structure. Lists with unequal row widths or computed expressions retain their structure. Subqueries keep their projection arity.
   - The digest retains and normalizes a leading optimizer hint (`/*+ ... */`) only after the keyword that opens a `SELECT`, `UPDATE`, `INSERT`, `REPLACE` or `DELETE` statement. A numeric hint argument or assignment value includes its unary sign when replaced by `?`. Binary operators stay visible. The digest drops ordinary comments and hint-shaped comments elsewhere, including after scalar function names.
   - Differences from MySQL's exact text arising from MatrixOne's own keyword table or lexer rules are expected and acceptable.
4. **`max_digest_length` & `sql_mode`**:
   - When `max_digest_length == 0`, `STATEMENT_DIGEST_TEXT` returns `NULL`.
   - When the rendered digest exceeds `max_digest_length`, output is truncated at a token boundary with a trailing `...` indicator.
   - Validation and tokenization honor the active session `sql_mode` (e.g. `ANSI_QUOTES`, `PIPES_AS_CONCAT`, `NO_BACKSLASH_ESCAPES`).
5. **Input Validation & Parse-Error Disclosure (`3676` vs `3677`)**:
   - Empty inputs, multi-statement inputs, syntax errors, and parameter markers (`?`) are rejected.
   - **3676 (`ER_PARSE_ERROR_IN_DIGEST_FN`)**: Disclosed parse error when the AST argument is a plain string/numeric literal (including parenthesized literals).
   - **3677 (`ER_UNDISCLOSED_PARSE_ERROR_IN_DIGEST_FN`)**: Undisclosed parse error when the argument originates from a user variable (`@v`), prepared parameter (`?`), column, or non-literal expression (even if constant-folded or materialized as a const vector at execution time).

### Hash compatibility

For a valid statement `s`, MatrixOne defines `STATEMENT_DIGEST(s) = SHA2(STATEMENT_DIGEST_TEXT(s), 256)` when the result is non-NULL. This includes the trailing `...` when truncation occurs. Statements with the same visible prefix and truncation marker therefore share a hash. A zero length limit still validates the input and returns NULL for valid SQL.

For example, `SELECT 1` and `select 42;` both normalize to `SELECT ?`. The hash follows MatrixOne's normalization rules. As agreed in the [normalization review](https://github.com/matrixorigin/matrixone/pull/35118#pullrequestreview-6417126366), consumers should compare hashes under matching normalization rules and settings. MySQL and other MatrixOne versions may produce different hashes for the same SQL.

---

## 3. Provenance Mechanism for 3676 vs 3677

To prevent constant folding, parameter substitution (`PREPARE`/`EXECUTE`), or synthetic plan rebinding from upgrading a non-literal argument into a disclosed 3676 error:

- `pkg/sql/plan/function/func_digest.go` provides planner-internal `Undisclosed` overloads (`StatementDigestTextUndisclosed` and `StatementDigestUndisclosed`) and a context provenance marker `WithStatementDigestLiteralArg(ctx, isLiteral)` / `IsStatementDigestLiteralArg(ctx)`.
- Only the AST function binding entry (`bindFuncExprImplByAstExprInner` in `pkg/sql/plan/base_binder.go`) sets `WithStatementDigestLiteralArg` based on whether the original AST argument is a plain literal (`*tree.NumVal` / `*tree.StrVal`, unwrapping parentheses).
- In `bindFuncExprImplByPlanExpr` (and `rebindFuncExprImplByPlanExpr` / `BindFuncExprImplByPlanExpr`):
  1. If `originalBoundExpr` already uses an `Undisclosed` overload, it stays `Undisclosed`.
  2. If `originalBoundExpr` uses a public overload, it stays public only if the original function ID matches the target function ID and `args[0].GetLit() != nil`, otherwise it downgrades to `Undisclosed`.
  3. If `originalBoundExpr == nil`, the public overload is selected **only** when `function.IsStatementDigestLiteralArg(ctx)` is `true` and `args[0].GetLit() != nil`; all synthetic or optimizer rebind calls conservatively select `Undisclosed`.
