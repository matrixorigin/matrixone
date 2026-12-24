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
- A single sign on a numeric literal is part of the default. For `a INT DEFAULT -1`, `DEFAULT(a)` returns `-1`. Explicit `DEFAULT (-1)` raises 3773. Older writers stored both forms as `(-1)`. On an unaltered table the planner can recover a bare literal from the original CREATE when the column name, sequence number and literal agree. After a rebuild or an in-place schema change that evidence can be stale, so an ambiguous default still raises 3773.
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

### 2.4 ENUM and SET in expressions and assignments

A column reference and its `DEFAULT(col)` carry the same declared type. Only the column reference has row-level lineage. The display wrapper retains the typed operand so a numeric operation can consume the ENUM ordinal or SET bitmap. A direct assignment to a matching declaration also retains the stored value. This matters for a SET whose empty member and empty set both display as `''`.

Numeric hints for parameter inference can cross query blocks. Assignment targets belong to the projection writing the row. In particular, an integer destination cannot force the arms of a UNION or the contents of a scalar subquery to emit integers. The final assignment consumes the result field exposed by that query. `IGNORE` affects the final conversion.

For a source with `e ENUM('a','17') DEFAULT '17'` and a row containing `'17'`, the same examples apply to `s SET('a','17') DEFAULT '17'`.

| Input to an integer column | Stored result | Reason |
| --- | --- | --- |
| `SELECT DEFAULT(e) FROM src` | 2 | Direct numeric assignment |
| `SELECT DEFAULT(e) + 0 FROM src UNION ALL SELECT 1` | 2, 1 | Arithmetic consumes the ordinal before UNION |
| `SELECT DEFAULT(e) FROM src UNION ALL SELECT 1` | 17, 1 | The common result is text |
| `SELECT (SELECT DEFAULT(e) FROM src)` | 17 | The scalar result exposes its label |
| `SELECT e FROM src UNION ALL SELECT NULL` | 2, NULL | The only field keeps its declaration |
| `SELECT DEFAULT(e) FROM src UNION ALL SELECT NULL` | 17, NULL | The expression has no source field for UNION to retain |

For each output position, `UNION ALL` can pass storage into an identical ENUM or SET destination once all value-bearing inputs have proved the same declaration. Bare NULL is neutral. A different declaration, a typed NULL, an ordinary integer or a string requires common-type resolution. Duplicate elimination keeps its display semantics. Result metadata is independent of default inheritance and ordering metadata.
