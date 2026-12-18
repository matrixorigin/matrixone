# `STATEMENT_DIGEST_TEXT` Design and Provenance Contract

## 1. Overview

This document records the design contracts and boundary invariants for **`STATEMENT_DIGEST_TEXT`** normalization, MySQL 8.4 compatibility boundaries, and AST-provenance-based parse-error disclosure (`ER_PARSE_ERROR_IN_DIGEST_FN` 3676 vs `ER_UNDISCLOSED_PARSE_ERROR_IN_DIGEST_FN` 3677).

---

## 2. `STATEMENT_DIGEST_TEXT` Contract

### 2.1 MySQL 8.4 Normalization Rules

Implemented in `pkg/sql/parsers/dialect/mysql/digest.go`:

- Identifiers (including optimizer hint arguments and query-block qualifiers `` `t`@`qb` ``) are backtick-quoted.
- Unary `+` / `-` before numeric, hexadecimal (`0x...`), and bit (`0b...`) literals are reduced to `?` when preceded by a unary-sign prefix token (including `DEFAULT`, operators, `(`, `,`, etc.), while binary subtraction (`a - 0x10`) is preserved.
- System variable prefix `@@` has no trailing space before the quoted variable name (`` @@`max_digest_length` ``); unquoted user variables normalize as `@?`.
- Character-set introducers (e.g. `_utf8mb4 'hi'`) retain the `(_charset) ?` token sequence.

### 2.2 Parse-Error Disclosure Policy (3676 vs 3677)

MySQL 8.4 distinguishes between:
- **3676 (`ER_PARSE_ERROR_IN_DIGEST_FN`)**: disclosed parse error when the argument is a literal string in the SQL statement.
- **3677 (`ER_UNDISCLOSED_PARSE_ERROR_IN_DIGEST_FN`)**: undisclosed parse error when the argument comes from a user variable (`@v`), prepared parameter (`?`), column, or expression (even if constant-folded or materialized as a const vector at execution time).

To prevent constant folding, parameter substitution (`PREPARE`/`EXECUTE`), or synthetic plan rebinding from upgrading a non-literal argument into a disclosed 3676 error:

- `pkg/sql/plan/function/func_digest.go` provides planner-internal `Undisclosed` overloads (`StatementDigestTextUndisclosed`) and a context provenance marker `WithStatementDigestLiteralArg(ctx, isLiteral)` / `IsStatementDigestLiteralArg(ctx)`.
- Only the AST function binding entry (`bindFuncExprImplByAstExprInner` in `pkg/sql/plan/base_binder.go`) sets `WithStatementDigestLiteralArg` based on whether the original AST argument is a plain literal (`*tree.NumVal` / `*tree.StrVal`, unwrapping parentheses).
- In `bindFuncExprImplByPlanExpr` (and `rebindFuncExprImplByPlanExpr` / `BindFuncExprImplByPlanExpr`):
  1. If `originalBoundExpr` already uses an `Undisclosed` overload, it stays `Undisclosed`.
  2. If `originalBoundExpr` uses a public overload, it stays public only if `args[0].GetLit() != nil`, otherwise it downgrades to `Undisclosed`.
  3. If `originalBoundExpr == nil`, the public overload is selected **only** when `function.IsStatementDigestLiteralArg(ctx)` is `true` and `args[0].GetLit() != nil`; all synthetic or optimizer rebind calls conservatively select `Undisclosed`.
