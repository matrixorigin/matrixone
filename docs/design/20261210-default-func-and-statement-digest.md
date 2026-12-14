# `DEFAULT(col)` & `STATEMENT_DIGEST(_TEXT)` Design and Provenance Contract

## 1. Overview

This document records the design contracts and boundary invariants for:

1. **`DEFAULT(col)` resolution** across base tables, generated-column rebinding during `ALTER TABLE` (`COPY` vs `INPLACE`), and derived projections (subqueries, CTEs, and views).
2. **`STATEMENT_DIGEST` / `STATEMENT_DIGEST_TEXT`** normalization, MySQL 8.4 compatibility boundaries, and AST-provenance-based parse-error disclosure (`ER_PARSE_ERROR_IN_DIGEST_FN` 3676 vs `ER_UNDISCLOSED_PARSE_ERROR_IN_DIGEST_FN` 3677).

---

## 2. `DEFAULT(col)` Contract and Column Provenance

### 2.1 Base Tables & Binding-Time Resolution

`baseBinder.BindDefaultFunc` (`pkg/sql/plan/base_binder.go`, delegating to `resolveColumnDefaultFuncExpr`) resolves `DEFAULT(col)` at bind time against catalog column metadata without registering a row-level column reference:

- Hidden columns (e.g. `__mo_rowid`) are rejected with `ER_BAD_FIELD_ERROR`.
- Generated columns (`col.GeneratedCol != nil`) have no default value and are rejected with `ER_NO_DEFAULT_FOR_FIELD` (or `ER_NO_DEFAULT_FOR_VIEW_FIELD` when resolved through a view).
- General expression defaults (`isDefaultFuncExpressionDefault`, e.g. `DEFAULT (expr)` or `DEFAULT (CURRENT_TIMESTAMP)`) are rejected with error `3773` (`ER_DEFAULT_AS_VAL_GENERATED`).
- Bare `CURRENT_TIMESTAMP` defaults (`isTemporalNowDefault` on `DATETIME`/`TIMESTAMP`/`DATE`/`TIME` columns without a parenthesized expression default) resolve to typed `NULL` when nullable (`!col.Typ.NotNullable && col.Default.NullAbility`) or to the implicit temporal zero default (`temporalZeroDefaultExpr`) when `NOT NULL`.
- `AUTO_INCREMENT` columns without an explicit `DEFAULT` (`col.Typ.AutoIncr`) resolve to the implicit typed zero value (`autoIncrImplicitDefaultExpr`) rather than failing with `ER_NO_DEFAULT_FOR_FIELD`.
- Other `NOT NULL` columns without an explicit `DEFAULT` clause are rejected with `ER_NO_DEFAULT_FOR_FIELD` / `ER_NO_DEFAULT_FOR_VIEW_FIELD`.
- Columns with an explicit non-expression `DEFAULT` or nullable columns without an explicit `DEFAULT` resolve to the bound default expression (or typed `NULL`).

### 2.2 Derived Projections (Subqueries, CTEs, and Views)

In `pkg/sql/plan/query_builder.go` and `pkg/sql/plan/output_column_provenance.go`, derived tables, CTEs, and views carry per-column `OutputColumnProvenance`:

1. **Mergeable Derived Projections (`isMergeableDerivedSubquery`)**:
   - A derived projection is eligible to pass column provenance through only when it has no `GROUP BY` / `GROUPING SETS`, aggregates, window functions, `DISTINCT`, `LIMIT`/`OFFSET`, `HAVING`, `RankOption`, set operations (`UNION`/`INTERSECT`/`MINUS`), or `RECURSIVE_SCAN`/`SINK_SCAN`/`VALUE_SCAN`.
   - When non-mergeable (`!mergeableDerived`), every output column marks `BlockDefaultFunc = true`, which propagates across outer projections via `outputColumnProvenanceForExpr` so wrapping a non-mergeable subquery in an outer mergeable subquery or view cannot restore `DEFAULT(col)`.
2. **Single-Source Provenance (`ProvenanceSingleSource`)**:
   - Even when the derived boundary is mergeable or is a view (`isView || resolvedBinding.mergeableDerivedProjection`), `BindDefaultFunc` requires `prov.State == ProvenanceSingleSource && prov.Source != nil && !prov.BlockDefaultFunc`.
   - Computed expressions (e.g. `SELECT a + 1 AS a`, literals `SELECT 1 AS col`, or `SELECT DEFAULT(a) AS a`) do not have `ProvenanceSingleSource` and therefore reject `DEFAULT(col)`.
   - View diagnostics use `ER_NO_DEFAULT_FOR_VIEW_FIELD` (`viewDb`, `viewName`), while non-view derived projections use `ER_NO_DEFAULT_FOR_FIELD`.

### 2.3 Generated Columns & `ALTER TABLE` (`COPY` vs `INPLACE`)

When a generated column references `DEFAULT(col)`:

- **Dependency Tracking (`astFindDefaultFunc`)**: `pkg/sql/plan/build_alter_table.go` walks the parsed generated-column AST (including `BinaryExpr`, `UnaryExpr`, `ComparisonExpr` including `Escape`, `ParenExpr`, `CastExpr`, `BitCastExpr`, `CaseExpr`, `FuncExpr`, etc.) to detect `DEFAULT(targetCol)` references.
- **Rebinding (`rebindGeneratedColumnsWithDefaultFunc`)**: When an `ALTER TABLE` takes `AlterTable_COPY` (e.g. `ALTER COLUMN ... SET/DROP DEFAULT`, or a semantic `MODIFY`/`CHANGE COLUMN`), generated columns containing `DEFAULT(...)` are rebound against the updated `TableDef` so stored generated values are recomputed during the table copy.
- **Metadata-Only `INPLACE` vs `COPY` (`ResolveAlterTableAlgorithm`)**:
  - `MODIFY`/`CHANGE COLUMN` on columns *not* referenced by any generated column's `DEFAULT(...)` remains eligible for `AlterTable_INPLACE` under `isInplaceModifyColumn` / `isInplaceChangeColumn`.
  - When `columnChangeAffectsGeneratedDefaultFunc` is true, `AlterTable_INPLACE` is permitted **only** if `alterColumnPreservesDefaultSemantics` strictly proves all of the following:
    1. The column is not renamed and is not itself a generated column (`oCol.GeneratedCol == nil`).
    2. Exact type equivalence (`Id`, `Width` — no `VARCHAR`/`CHAR` widening, `Scale`, `Enumvalues`, `EnumCollation`, `AutoIncr`, `Charset`, `CollationVersion`, numeric attributes).
    3. Identical `NullAbility` and `OnUpdate` expressions.
    4. Equivalent `DEFAULT` definition: if the original column had an explicit `DEFAULT`, the `ALTER` must explicitly specify an AST-equivalent `DEFAULT` (omitting `DEFAULT` changes the column default and forces `COPY`); if the original column had no explicit `DEFAULT`, the `ALTER` must not add one.
  - Otherwise, `AlterTable_COPY` is enforced.

---

## 3. `STATEMENT_DIGEST` / `STATEMENT_DIGEST_TEXT` Contract

### 3.1 MySQL 8.4 Normalization Rules

Implemented in `pkg/sql/parsers/dialect/mysql/digest.go`:

- Identifiers (including optimizer hint arguments and query-block qualifiers `` `t`@`qb` ``) are backtick-quoted.
- Unary `+` / `-` before numeric, hexadecimal (`0x...`), and bit (`0b...`) literals are reduced to `?` when preceded by a unary-sign prefix token (including `DEFAULT`, operators, `(`, `,`, etc.), while binary subtraction (`a - 0x10`) is preserved.
- System variable prefix `@@` has no trailing space before the quoted variable name (`` @@`max_digest_length` ``); unquoted user variables normalize as `@?`.
- Character-set introducers (e.g. `_utf8mb4 'hi'`) retain the `(_charset) ?` token sequence.

### 3.2 Parse-Error Disclosure Policy (3676 vs 3677)

MySQL 8.4 distinguishes between:
- **3676 (`ER_PARSE_ERROR_IN_DIGEST_FN`)**: disclosed parse error when the argument is a literal string in the SQL statement.
- **3677 (`ER_UNDISCLOSED_PARSE_ERROR_IN_DIGEST_FN`)**: undisclosed parse error when the argument comes from a user variable (`@v`), prepared parameter (`?`), column, or expression (even if constant-folded or materialized as a const vector at execution time).

To prevent constant folding, parameter substitution (`PREPARE`/`EXECUTE`), or synthetic plan rebinding from upgrading a non-literal argument into a disclosed 3676 error:

- `pkg/sql/plan/function/func_digest.go` provides planner-internal `Undisclosed` overloads (`StatementDigestUndisclosed`, `StatementDigestTextUndisclosed`) and a context provenance marker `WithStatementDigestLiteralArg(ctx, isLiteral)` / `IsStatementDigestLiteralArg(ctx)`.
- Only the AST function binding entry (`bindFuncExprImplByAstExprInner` in `pkg/sql/plan/base_binder.go`) sets `WithStatementDigestLiteralArg` based on whether the original AST argument is a plain literal (`*tree.NumVal` / `*tree.StrVal`, unwrapping parentheses).
- In `bindFuncExprImplByPlanExpr` (and `rebindFuncExprImplByPlanExpr` / `BindFuncExprImplByPlanExpr`):
  1. If `originalBoundExpr` already uses an `Undisclosed` overload, it stays `Undisclosed`.
  2. If `originalBoundExpr` uses a public overload, it stays public only if `args[0].GetLit() != nil`, otherwise it downgrades to `Undisclosed`.
  3. If `originalBoundExpr == nil`, the public overload is selected **only** when `function.IsStatementDigestLiteralArg(ctx)` is `true` and `args[0].GetLit() != nil`; all synthetic or optimizer rebind calls conservatively select `Undisclosed`.
