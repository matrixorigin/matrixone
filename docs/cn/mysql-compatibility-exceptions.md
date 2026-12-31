# MatrixOne MySQL Compatibility Exceptions

This document records cases where MatrixOne behavior differs from MySQL, including cases where MO provides more reasonable behavior than MySQL.

---

## 🕰️ Zero DATE/DATETIME/TIMESTAMP Writes (Issue #29207)

**Category:** MySQL `sql_mode` / temporal assignment

MatrixOne preserves MySQL's mode-dependent handling of zero temporal values.
The default session mode includes both `STRICT_TRANS_TABLES` and `NO_ZERO_DATE`.
Consequently, a direct assignment such as
`'0000-00-00 00:00:00'` to a `DATE`, `DATETIME`, or `TIMESTAMP` column is
rejected with a truncated-value error. A nullable column does not disable this
validation; nullable means that `NULL` is allowed, not that a zero date is
always valid.

Applications that intentionally use legacy zero dates must configure every
connection that loads or writes that data with a permissive session mode before
the statement runs:

```sql
SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION';
```

With strict mode or `NO_ZERO_DATE` absent, MatrixOne preserves the zero
temporal sentinel. `INSERT IGNORE` also preserves direct zero temporal values
when strict `NO_ZERO_DATE` mode would otherwise reject them. The effective
session mode is evaluated for each execution, including reused prepared DML;
changing `sql_mode` after prepare therefore changes the write result.

This is an explicit configuration contract, not transparent compatibility for
applications that omit the session setting. In particular, the original YShop
SQL that relies on `0000-00-00 00:00:00` still does not run unchanged under the
default strict mode unless the connection or deployment supplies the permissive
`sql_mode` above. Replacing the sentinel with `1970-01-01` is not an equivalent
workaround when the zero date has application meaning. A server-level switch to
accept and retain zero dates without connection configuration is not introduced
by this document and requires a separate compatibility design.

For new schemas, use `NULL` for an unknown or unavailable nullable datetime
instead of relying on the legacy zero-date sentinel. The regression matrix for
these rules is maintained in
[`mysql_compat_temporal_zero.test`](../../test/distributed/cases/dtype/mysql_compat_temporal_zero.test).

---

## 🧭 Recursive CTE Behavior Differences

### ID-CTE-001: `cte_max_recursion_depth` excludes empty convergence rounds

**Category:** Recursive CTE / system variable

**MySQL Behavior:** In the official MySQL 8.0.45 image, a limit of `2` rejects the recursive CTE below with error 3636 after three recursive iterations: the third attempt is empty and only detects convergence. A limit of `0` also rejects an anchor-only CTE whose recursive member returns no rows, and rejects a duplicate-only `UNION DISTINCT` round.

**MO Behavior:** The limit counts recursive rounds that add rows to the next frontier after duplicate elimination. The anchor is not counted, and empty or duplicate-only convergence rounds do not consume depth. Thus, depth `2` returns `1, 2, 3` for the query below, and depth `0` permits an anchor followed by an empty or duplicate-only recursive round.

**Incompatibility:** The same configured limit can succeed in MatrixOne and fail in MySQL 8.0.45 when the final recursive attempt produces no new rows.

**Reason:** This is the explicit contract established by [issue #29138](https://github.com/matrixorigin/matrixone/issues/29138): `cte_max_recursion_depth` limits productive recursive result levels, not the empty iteration required to detect convergence. Regression coverage is in `test/distributed/cases/recursive_cte/recursive_cte_depth.sql` and the `MergeCTE` unit tests.

**Example:**
```sql
SET SESSION cte_max_recursion_depth = 2;
WITH RECURSIVE r(n) AS (
  SELECT 1
  UNION ALL
  SELECT n + 1 FROM r WHERE n < 3
)
SELECT n FROM r ORDER BY n;
-- MySQL 8.0.45: ERROR 3636 after 3 iterations
-- MatrixOne: 1, 2, 3
```

**Reference:** [MySQL 8.0 recursive CTE and recursion-limit documentation](https://dev.mysql.com/doc/refman/8.0/en/with.html); behavior verified against MySQL 8.0.45.

---

## ⚙️ Function / Expression Behavior Differences

### ID-F001: `TIMEDIFF()` with mixed TIME and DATETIME types

**Category:** Function

**MySQL Behavior:** `TIMEDIFF(time_expr, datetime_expr)` returns `NULL` when the two arguments have different types (one is TIME, the other is DATETIME). MySQL strictly requires both arguments to be of the same type.

**MO Behavior:** MO implicitly converts the TIME value to DATETIME using the current date, then calculates the difference.

**Example:**
```sql
SELECT TIMEDIFF('15:30:45', '2000-01-01 15:30:45') AS mixed_format;
-- MySQL: NULL
-- MO: 228072:00:00.000000 (assuming current date is 2026-01-27)
```

**Incompatibility:** MO returns a calculated time difference, while MySQL returns NULL.

**Reason:** MO provides more user-friendly behavior by performing implicit type conversion. When a TIME value is compared with a DATETIME value, MO treats the TIME as the current date with that time. This is arguably more intuitive than MySQL's strict NULL return, as users likely expect a meaningful result rather than NULL.

**Reference:** [MySQL 8.0 Date and Time Functions - TIMEDIFF](https://docs.oracle.com/cd/E17952_01/mysql-8.0-en/date-and-time-functions.html)

---

## Administration statements (Issue #30468)

### `FLUSH TABLES`

MatrixOne rejects MySQL's `FLUSH TABLES` syntax, including the table-list and
`WITH READ LOCK` forms. MySQL administration scripts must skip these statements
when targeting MatrixOne. If a maintenance procedure relies on the flush or
the read lock, adapt that procedure before running it on MatrixOne.

### `RESOURCE GROUP`

MatrixOne rejects MySQL's `CREATE RESOURCE GROUP`, `ALTER RESOURCE GROUP`,
`DROP RESOURCE GROUP`, and `SET RESOURCE GROUP` statements. MySQL resource group
definitions, thread assignments, and `VCPU` settings must be omitted from
scripts that target MatrixOne. Review any workload isolation requirements
before migrating those scripts.

---

## 📋 Related Issues

| Issue ID | Description | Status |
|----------|-------------|--------|
| [#29138](https://github.com/matrixorigin/matrixone/issues/29138) | `cte_max_recursion_depth` and empty convergence rounds | MatrixOne intentionally counts only productive recursive levels |
| [#23464](https://github.com/matrixorigin/matrixone/issues/23464) | TIMEDIFF() and SUBTIME() results incompatible with MySQL | TIMEDIFF: MO behavior is more reasonable |
| [#29207](https://github.com/matrixorigin/matrixone/issues/29207) | Zero DATETIME literals and application schema loading | This document defines the session-mode contract; unchanged applications still require a permissive connection/deployment configuration |
| [#36458](https://github.com/matrixorigin/matrixone/issues/36458), [#30779](https://github.com/matrixorigin/matrixone/issues/30779) | `JSON_SCHEMA_VALID` / `JSON_SCHEMA_VALIDATION_REPORT` MySQL 8.0.45 Draft 4 engine | Native Draft 4 engine aligned with MySQL 8.0.45; intentional safety and clean-Draft-4 exceptions recorded below |

---

## 📝 Notes

This document clarifies the following situations:
1. Cases where MO provides more user-friendly behavior than MySQL's strict interpretation
2. Edge cases requiring explicit documentation


## UUID generation and native values (Issues #28380, #28382)

`UUID()` and `UUID_V7()` return native 16-byte UUIDv7 values, rendered as 36
characters by SQL clients. MySQL's `UUID()` returns a version 1 character
string. MatrixOne retains its native type and v7 ordering contract. Use
`UUID_V1()` for version 1, or `CAST(UUID_V1() AS CHAR)` for both version 1 and
character expression semantics.

Plain UUID CTAS results remain UUID columns. Native comparisons validate text
operands as UUIDs; `UUID() IN ('fallback')` therefore errors. Explicitly cast
with `CAST(UUID() AS CHAR)` when arbitrary text comparison is intended.
Mixed UUID/CHAR/VARCHAR/TEXT value expressions select a character result that
can hold the entire UUID. UUID/NULL-only expressions retain the native type.

`UUID_TO_BIN` and `BIN_TO_UUID` treat a NULL swap flag as zero; strings use
MySQL decimal-prefix numeric coercion. The swap permutation applies to every
UUID version. Use matching encode/decode flags and default/zero for v7.
NULL UUID/binary input stays NULL; invalid non-NULL input remains an error.

`UUID_SHORT()` is not implemented. A distributed uniqueness contract requires
an explicit decision about cluster identity, restarts and clones. A local
counter or a truncated UUID would not provide that guarantee.

---

## 🧩 JSON Schema Validation Differences (Issues #36458, #30779)

**Category:** Function / JSON Schema Draft 4 (`JSON_SCHEMA_VALID`, `JSON_SCHEMA_VALIDATION_REPORT`)

MatrixOne uses a native Draft 4 JSON Schema validator aligned with official Linux `x86_64` MySQL 8.0.45 (including exact 64-bit integer vs `DOUBLE` equality, `DOUBLE(-0.0)` distinction, integer token checks, lossy `DOUBLE` `multipleOf` / bounds, report JSON pointers/keywords, and ECMAScript regex support including lookahead and backreferences). The following intentional differences are kept for safety, canonical `bytejson` representation, or clean Draft 4 semantics:

1. **Upfront `bytejson` canonicalization for string JSON inputs**: MatrixOne parses string JSON inputs into canonical `bytejson` before schema compilation and validation (sorted unique keys with last-key-wins, nesting depth <= 100). MySQL's RapidJSON evaluates raw text JSON in source key order and may observe duplicate keys (for example in `maxProperties`).
2. **All-NULL document batch short-circuit for constant schemas**: When the first argument is a constant schema and every document row in the batch is SQL `NULL`, MatrixOne short-circuits and returns `NULL` without compiling the schema, preserving existing MatrixOne behavior.
3. **Unicode code-point regex matching & bounded CN resource limits**: `pattern` and `patternProperties` are translated from the Linux MySQL 8.0.45 `libstdc++` `std::regex(ECMAScript)` grammar and execute on UTF-8 Unicode code points (`rune`) rather than raw UTF-8 bytes (affecting `.` and character ranges on multi-byte characters). Patterns that are genuine syntax errors in MySQL 8.0.45 are silently ignored (an invalid `patternProperties` key never matches); valid patterns that exceed CN compile, memory, per-row evaluation count (64), or timeout budgets fail fast with a scrubbed SQL error rather than silently skipping validation.
4. **Strict local `$ref` safety contract**: MatrixOne rejects external `$ref` values, `#anchor` fragments, and empty string `""` with `ErrNotSupported`, and rejects malformed JSON Pointers, missing local targets, cyclic `$ref` graphs, expansion depth > 100, and reachable expansion work > 65,536 with `ErrInvalidArg`. MySQL 8.0.45 silently treats missing, empty, or cyclic local `$ref` values as permissive.
5. **Four RapidJSON quirks not replicated (clean Draft 4 semantics)**:
   - `required` is not waived when the corresponding property schema defines a non-empty string `default`.
   - A `patternProperties` mismatch is not overridden by an `additionalProperties` subschema OR-fallback.
   - `{"type":"array","items":[],"additionalItems":false}` rejects non-empty arrays such as `[1]`.
   - `swagger: "2.0"` and `openapi: "3.0.0"` keys do not switch validation behavior away from Draft 4.
6. **Upgrade note for persisted expressions**. Views and direct calls use the new validator immediately. Existing `CHECK` constraints use it when a write re-evaluates the constraint.

   **Before upgrading, inspect the schemas** used by `CHECK` constraints, generated columns and views, including schemas read from columns. Look for `pattern` values and `patternProperties` keys containing constructs such as `(?i)`, `\p{L}`, `(?P<n>...)` or `[\w-.]`. The old validator enforced these expressions. The new grammar treats them as syntax errors and silently ignores the affected pattern. An existing `CHECK` can therefore accept writes it used to reject. A post-upgrade scan with `WHERE NOT JSON_SCHEMA_VALID(...)` misses these newly accepted values.

   Rewrite affected patterns before upgrading and test both accepted and rejected inputs on both versions. For example, change `[\w-.]` to `[\w.-]` to match a literal hyphen. For ASCII letters, replace `(?i)^[a-z]+$` with `^[A-Za-z]+$`. The original pattern allows the JSON string `"1"` after upgrade. The replacement still rejects it.

   For stricter checks, a JSON `1.0` accepted as an integer before upgrade can block an update. Audit affected rows on the candidate, for example with `SELECT id FROM t WHERE NOT JSON_SCHEMA_VALID('{"type":"integer"}', doc)`.

   MatrixOne materializes both `STORED` and stable `VIRTUAL` generated columns on write. Their flags, reports and index entries can retain legacy results for `1.0` or rounded large integers. Compare them with fresh calls to both validation functions. Repair constraint violations, then recompute affected rows by assigning the input column (for example `UPDATE t SET doc=doc WHERE id=...`). Verify the new values before rebuilding any affected secondary index. Rebuilding an index alone does not re-evaluate its generated column.
