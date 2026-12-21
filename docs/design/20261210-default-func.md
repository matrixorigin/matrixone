# `DEFAULT(col)` Design and Provenance Contract

## 1. Overview

This document records the design contracts and boundary invariants for **`DEFAULT(col)` resolution** across base tables, generated-column rebinding during `ALTER TABLE` (`COPY` vs `INPLACE`), and derived projections (subqueries, CTEs, and views).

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
