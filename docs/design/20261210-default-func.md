# `DEFAULT(col)` Design and Provenance Contract

## 1. Overview

This document records the design contracts and boundary invariants for **`DEFAULT(col)` resolution** across base tables, generated-column rebinding during `ALTER TABLE` (`COPY` vs `INPLACE`), and derived projections (subqueries, CTEs, and views).

---

## 2. `DEFAULT(col)` Contract and Column Provenance

### 2.1 Base Tables & Binding-Time Resolution

`baseBinder.BindDefaultFunc` (`pkg/sql/plan/base_binder.go`, delegating to `resolveColumnDefaultFuncExpr`) resolves `DEFAULT(col)` at bind time against catalog column metadata without registering a row-level column reference:

- Hidden columns (e.g. `__mo_rowid`) are rejected with `ER_BAD_FIELD_ERROR`.
- Generated columns (`col.GeneratedCol != nil`) have no default value and are rejected with `ER_NO_DEFAULT_FOR_FIELD`.
- General expression defaults (`isDefaultFuncExpressionDefault`, e.g. `DEFAULT (expr)` or `DEFAULT (CURRENT_TIMESTAMP)`) are rejected with error `3773` (`ER_DEFAULT_AS_VAL_GENERATED`).
- Bare `CURRENT_TIMESTAMP` defaults (`isTemporalNowDefault` on `DATETIME`/`TIMESTAMP`/`DATE`/`TIME` columns without a parenthesized expression default) resolve to typed `NULL` when nullable (`!col.Typ.NotNullable && col.Default.NullAbility`) or to the implicit temporal zero default (`temporalZeroDefaultExpr`) when `NOT NULL`.
- `AUTO_INCREMENT` columns without an explicit `DEFAULT` (`col.Typ.AutoIncr`) resolve to the implicit typed zero value (`autoIncrImplicitDefaultExpr`) rather than failing with `ER_NO_DEFAULT_FOR_FIELD`.
- Other `NOT NULL` columns without an explicit `DEFAULT` clause are rejected with `ER_NO_DEFAULT_FOR_FIELD`.
- Columns with an explicit non-expression `DEFAULT` or nullable columns without an explicit `DEFAULT` resolve to the bound default expression (or typed `NULL`).

### 2.2 Derived Projections (Subqueries, CTEs, and Views)

A column reference in `DEFAULT(col)` names a field. Its default is independent of the data in the current row. `OutputColumnProvenance` tracks the original field and the kind of field produced by a materialized query block separately. A transparent outer projection preserves both facts. This policy is independent of CTAS default inheritance.

| Projection | Field used by `DEFAULT` | Example result |
| --- | --- | --- |
| Direct column, including aliases and views | The declared default survives `LIMIT`, `DISTINCT`, grouping by that column and window projections. A non-nullable source without a default keeps that restriction. | For `a INT DEFAULT 41`, projecting `a` with `LIMIT 1` yields default `41` even when the row contains `17`. |
| Computed expression in a mergeable query | There is no field to read. | `SELECT a + 1 AS x FROM t` gives error 1364 for `DEFAULT(x)`. |
| New materialized field | A nullable result has typed `NULL`. A non-nullable result has its type's implicit value. This also applies to materialized generated and expression-default columns. | `SELECT DEFAULT(col) FROM (SELECT 1 AS col) t` returns `0`. Adding `LIMIT 1` to a projection of nullable `a + 1` gives `NULL`. |
| Set operation or recursive CTE | A set operation defines a new field with the common result type. Recursive CTE fields are nullable. | Two non-nullable integers in `UNION ALL` give `0`. A nullable arm gives `NULL`. |
| Aggregate | An empty input can make the aggregate nullable. `MIN` and `MAX` of a direct field retain a missing-default flag. | `COUNT(*)` gives `0`, `SUM` gives `NULL` and `MIN` on a non-nullable column without a default raises 1364. |

Strict SQL mode makes materialized string operations such as `CONCAT`, `LOWER` and explicit character casts nullable even for non-NULL arguments. String literals and conditional expressions keep their inferred nullability.

Missing defaults in SELECT report `ER_NO_DEFAULT_FOR_FIELD` (1364) through views as well. A merged alias refers to the source field, while a materialized alias names the result field.

### 2.3 Generated Columns & `ALTER TABLE` (`COPY` vs `INPLACE`)

When a generated column references `DEFAULT(col)`:

- **Dependency Tracking (`astFindDefaultFunc`)**: `pkg/sql/plan/build_alter_table.go` walks the parsed generated-column AST (including `BinaryExpr`, `UnaryExpr`, `ComparisonExpr` including `Escape`, `ParenExpr`, `CastExpr`, `BitCastExpr`, `CaseExpr`, `FuncExpr`, etc.) to detect `DEFAULT(targetCol)` references.
- **COPY replay** preserves the bound expression and remaps ordinary column positions. Repeating the same generated definition, changing a column comment or changing an unrelated default must preserve the original division scale even if the ALTER session uses another `div_precision_increment`.
- **Default dependencies** are folded into the bound expression. `rebindGeneratedColumnsWithDefaultFunc` checks them against the final schema. A changed default or declaration requires a fresh binding so the copy recomputes stored values and rebuilds affected indexes. Equivalent typed literals keep the previous binding. Table lineage alone does not change the value.
- **Metadata-Only `INPLACE` vs `COPY` (`ResolveAlterTableAlgorithm`)**:
  - `MODIFY`/`CHANGE COLUMN` on columns *not* referenced by any generated column's `DEFAULT(...)` remains eligible for `AlterTable_INPLACE` under `isInplaceModifyColumn` / `isInplaceChangeColumn`.
  - When `columnChangeAffectsGeneratedDefaultFunc` is true, `AlterTable_INPLACE` is permitted **only** if `alterColumnPreservesDefaultSemantics` strictly proves all of the following:
    1. The column is not renamed and is not itself a generated column (`oCol.GeneratedCol == nil`).
    2. Exact type equivalence (`Id`, `Width` — no `VARCHAR`/`CHAR` widening, `Scale`, `Enumvalues`, `EnumCollation`, `AutoIncr`, `Charset`, `CollationVersion`, numeric attributes).
    3. Identical `NullAbility` and `OnUpdate` expressions.
    4. Equivalent `DEFAULT` definition: if the original column had an explicit `DEFAULT`, the `ALTER` must explicitly specify an AST-equivalent `DEFAULT` (omitting `DEFAULT` changes the column default and forces `COPY`); if the original column had no explicit `DEFAULT`, the `ALTER` must not add one.
  - Otherwise, `AlterTable_COPY` is enforced.

### 2.4 SET values in INSERT SELECT

A SET bitmap identifies members only within its own declaration. For each output column of `UNION ALL`, the planner preserves the bitmap when every non-NULL arm shares the destination declaration. A bare NULL is neutral. For mixed inputs, the planner restores SET labels before resolving the common type. This rule also applies to `INSERT IGNORE`, whose conversion policy belongs to the final assignment. Set operations that remove duplicates keep display semantics.
