# Persisted decimal coercions in the v4.2.9 catalog

`legacy_decimal_catalog_bf93e48cd3.json` maps fixture keys to protobuf
`TableDef` bytes (base64 in JSON). The CREATE TABLE planner bound and encoded
them at 4.2-dev base `bf93e48cd372a513476c60eaf9cf8f3f6b897516`.

Released tag `v4.2.9` (`6c05e42f9f660a207077b050b8ec285ccf3f8103`) was built
and run against a fresh data directory. `SELECT git_version()` identified that
commit. Running the fixture DDL on the release created 70 tables. The expression
protobuf bytes extracted from `mo_catalog.mo_columns` (DEFAULT and GENERATED)
and `mo_catalog.mo_tables.extra_info` (CHECK) matched all 75 fixtures byte for
byte (12 DEFAULT, 41 GENERATED, 22 CHECK). The existing TableDef fixtures
therefore retain the expressions read by the upgrade path from the release
catalog.

## Upgrading tables with out-of-range legacy values

Same-type COPY preserves historical coefficients in unmodified columns and can
keep an out-of-range folded default. A subsequent INSERT that applies that
default fails with 20301. For example, replace a stored `10` and `DEFAULT 10`
in a `DECIMAL(1,0)` column with the intended in-range values. COPY also
preserves materialized generated values when their definitions and inputs are
unchanged. For a persisted binding or binary-literal conversion that needs repair,
ordinary COPY checks the strictly assigned value under its source table
locks. An equal value and unchanged inputs allow COPY to preserve the
materialized value and its keys. A changed value requires recomputation
of the affected column and its generated dependents. Invalid historical
coefficients in affected columns still cause ordinary COPY to fail. Converting
a generated column to an ordinary column copies its stored values directly,
including when the former expression would fail on reevaluation.

### Generated values and keys during shutdown upgrade

The `4.0.6` tenant upgrade at offset 9 checks both STORED and VIRTUAL
materializations whose bound coercions or flagged binary-literal conversions
changed. For example, a released `CAST(0x01 AS DECIMAL(4,2))` or
`CAST(0b1 AS DECIMAL(4,2))` materialized `0.01`. The repaired conversion
reads the magnitude as an integer and assigns `1.00`. Explicit casts still
clamp a decodable magnitude to the declared range. More than 32 significant
bytes, a full 32-byte magnitude with the high bit set, and empty `X''` raise
an error, including on explicit CAST.

The scan reads bound column positions in the catalog. It compares NULL-safe
assignment values, including declared scale rounding. During automatic
upgrade, an already equal raw result can also preserve a historical
out-of-domain coefficient such as the one in `t_narrow_sum` or
`t_greatest_declared`. A drifting table requires a second aggregate scan
under the same source lock with strict assignment checks. COPY then validates
the unique keys and publishes the rows, indexes and catalog together. The original table remains intact if the tenant transaction
fails. Equal tables retain their table IDs and use repaired bindings at
resolution. Read-only CCPR replicas are skipped and logged. Reconcile the
publisher independently according to the replication deployment's procedure.
An evaluation error on any historical row stalls the tenant batch of up to
16 accounts until the affected data or definition is fixed. The upgrade logs
identify the affected account and table.

Before production upgrade, stop v4.2.9 and back up the entire data directory
**before the first target start**. Rehearse on a copy of that backup. COPY
changes the table ID, so account for ID-dependent CDC/ISCP tasks, publication
consumers and DATA BRANCH lineage. Keep applications disconnected until
`mo_catalog.mo_version` reports offset 9 in state 2. Equal-version accounts
can otherwise admit connections ahead of the asynchronous tenant pass, and a
write can introduce a conflicting key. An interrupted offset 9 must finish
with an offset-9 binary or be rolled back to the stopped backup. A binary
with a different offset for `4.0.6` exits fatally while 9 is incomplete.

For a reported table, check the assignments and group the proposed values
by affected primary and unique keys to identify collisions, accounting for
nullable unique-key parts. An FK-referenced generated key that would change
is rejected even when the child is empty. This guard also rejects a
referenced key that depends transitively on a generated column selected for
recomputation when the planner cannot prove the key will stay unchanged. Rehearse on the stopped release
backup, drop the dependent FK, correct the source data and child references,
complete the upgrade, and re-add the FK against the repaired keys. A key that
rounds to its existing value can retain its foreign key.

For a BIT(64) branch compared exactly with DECIMAL(65,60), the checked
intermediate is DECIMAL(76,60). Run this check for each affected definition
on the source release, substituting its table and BIT operand:

```sql
SELECT id, CAST(b AS UNSIGNED) AS bit_value
FROM wb
WHERE CAST(b AS UNSIGNED) >= 10000000000000000;
```

A row returned by this query can raise 20301, even when `LEAST(b,d)` used to
return a small `d` and the generated declaration could hold it. Reduce the
BIT input, or change the definition's required comparison scale on the
source backup. Widening only the generated declaration cannot enlarge the
intermediate. An unselected conditional arm retains lazy evaluation.

Snapshot and PITR restore, CREATE TABLE CLONE, CREATE DATABASE CLONE, and
DATA BRANCH CREATE DATABASE check the raw source definition before publishing the cloned data. If its stored generated keys
differ from their repaired assignment values, the destination is rebuilt
inside the clone or restore transaction. A restored parent key that would
change is rejected if it is referenced by an existing child or a child in
the source clone or restore scope, even if that child is empty. A key that rounds to
its already stored value can keep the reference. Cloning a parent into a
standalone table creates no incoming FK reference to the new table and can
repair the key. A range, duplicate-key or foreign-key error rolls back the
whole operation, including tables already restored in the same transaction.
A table-level snapshot or PITR restore also checks outgoing foreign keys
to live non-self parents. A database-level snapshot or PITR restore checks
outgoing foreign keys to live parents in other databases. Table and database
clones use the same scope rules when the user requests a historical source.
Live clones, including autocommit clones with an internal read timestamp,
skip these checks. Historical database clones with internal FK cycles still
check live external parents when the caller has `foreign_key_checks = 1`.
A dropped external parent table also causes such a clone to fail and roll back.
The restore or clone locks each checked parent table in its transaction
before reading parent keys.
A missing parent key fails the operation with 1452 and rolls it back when
foreign key checks are enabled. A NULL in any child component exempts the
tuple under MATCH SIMPLE. As in INSERT, ENUM keys match by stored ordinal
and SET keys match by stored bitmap, even when member lists have a different
order.
Verify new and former key lookups again after restarting the target.

A manual ALTER COPY validates preserved generated DECIMAL values even when
CLONE has normalized the expression metadata. Widening or redefining the
generated column recomputes its values under the new declaration. Plan for
an additional source-table scan under the COPY locks when preserved
generated DECIMAL columns need validation.
If an earlier INPLACE change left a stored generated expression tree that
differs from a fresh bind against current column types, a later COPY retype
of a dependency fails and asks you to redefine the generated column with
`MODIFY COLUMN`.

To roll back, stop every upgraded service, restore the full stopped backup
and start v4.2.9 on the restored directory. This discards all writes made
after the backup.

The integer/TIME fixtures use `create table legacy_cmp(i bigint, tm time(0), ...)`
(`i bigint unsigned` for `unsigned_compare`, `i bit(64)` for `bit_compare`)
followed by:

| Key | Definition |
| --- | --- |
| `signed_compare`, `unsigned_compare`, `bit_compare` | `constraint ck check(i > tm)` |
| `arithmetic` | `constraint ck check(abs(i + tm) > 0)` |
| `ranged_compare` | `constraint ck check(i not between tm and tm)` |
| `explicit_decimal` | `constraint ck check(cast(i as decimal(18,0)) > tm)` |
| `nested_explicit` | `constraint ck check(cast(abs(i + tm) as decimal(18,0)) > 0)` |
| `explicit_equal` | `constraint ck check(cast(i as decimal(18,0)) = i)` |
| `stored_compare`, `virtual_compare` | `g bool generated always as (i > tm) stored` / `virtual` |
| `stored_sum`, `virtual_sum` | `g decimal(38,0) generated always as (i + tm) stored` / `virtual` |
| `stored_mul` | `g decimal(38,0) generated always as (i * tm) stored` |
| `stored_div` | `g bigint generated always as (i div tm) stored` |
| `stored_between` | `g bool generated always as (i between cast('00:00:00' as time(0)) and cast('00:00:01' as time(0))) stored` |
| `stored_in_range` | `g bool generated always as (in_range(i, cast('00:00:00' as time(0)), cast('00:00:01' as time(0)), 0)) stored` |
| `declared_assignment` | `g decimal(18,0) generated always as (i) stored` |
| `narrow_sum` | `g decimal(1,0) generated always as (i + tm) stored` |
| `explicit_generated` | `g bool generated always as (cast(i as decimal(18,0)) > tm) stored` |
| `default_sum` | `d decimal(38,0) default (1000000000000000000 + cast('00:00:01' as time(0)))` |

The BIT/DECIMAL fixtures use `create table <key>(id int primary key, b bit(8), d decimal(4,2), ...)`:

| Key | Definition |
| --- | --- |
| `old_greatest` | `g decimal(22,2) generated always as (greatest(b, d)) stored` |
| `least_virtual` | `g decimal(22,2) generated always as (least(b, d)) virtual` |
| `old_least` | `constraint ck check(least(b, d) > 0)` |
| `greatest_declared` | `g decimal(4,2) generated always as (greatest(b, d)) stored` |
| `explicit_greatest` | `g decimal(22,2) generated always as (greatest(cast(b as decimal(4,2)), d)) stored` |

`explicit_greatest` is `g decimal(22,2) generated always as (greatest(cast(b as decimal(4,2)), d)) stored`.
`greatest_null` and `greatest_cast_null` use `g decimal(38,2)` with
`greatest(b, d, null)` and `greatest(b, d, cast(null as decimal(4,2)))`;
`greatest_null_check` and `greatest_cast_null_check` use the same calls in
`constraint ck check(... is null)`.

The nested fixtures use `create table <key>(id int primary key, b bit(64),
a decimal(16,0), d decimal(18,2), ...)`:

| Key | Definition |
| --- | --- |
| `nested_coalesce` | `g decimal(38,2) generated always as (coalesce(greatest(b, a), d)) stored` |
| `nested_if` | `g decimal(38,2) generated always as (if(b > 0, greatest(b, a), d)) stored` |
| `nested_case` | `g decimal(38,2) generated always as (case when b > 0 then greatest(b, a) else d end) stored` |
| `nested_plus` | `g decimal(38,2) generated always as (greatest(b, a) + d) stored` |
| `nested_explicit_cast` | `g decimal(38,2) generated always as (coalesce(cast(greatest(b, a) as decimal(20,0)), d)) stored` |
| `nested_check` | `constraint ck check(coalesce(greatest(b, a), d) > 0)` |

Further fixtures:

| Key | Definition |
| --- | --- |
| `greatest_sum_wide`, `coalesce_sum_wide` | `legacy_cmp(i bigint, tm time(0), wide decimal(30,2), g decimal(38,2) generated always as (greatest(i + tm, wide)) stored)` / `coalesce(...)` |
| `in_list` | `legacy_cmp(i bigint, tm time(0), constraint ck check((i + tm) in (1, 2, 3)))` |
| `date_add_interval` | `legacy_cmp(i bigint, tm time(0), dt datetime, g datetime generated always as (date_add(dt, interval (i + tm) second)) stored)` |
| `literal_compare`, `literal_fits` | `(id int primary key, d decimal(4,2), constraint ck check(d < 500))` / `check(d > 5)` |
| `wide_bit`, `wide_bit_reversed` | `(id int primary key, b bit(64), d decimal(65,60), g decimal(65,60) generated always as (least(b, d)) stored)` / `least(d, b)` |
| `literal_sum`, `literal_sum_reversed` | `(id int primary key, tm time(0), g decimal(38,2) generated always as (5 + tm) stored)` / `(tm + 5)` |
| `literal_time_compare` | `(id int primary key, tm time(0), g bool generated always as (tm > 5) stored)` |
| `literal_decimal_sum` | `(id int primary key, d decimal(4,2), g decimal(38,2) generated always as (d + 5) stored)` |

The explicit CAST fixtures use `create table <key>(id int primary key, b bit(64),
a decimal(16,0), ...)`:

| Key | Definition |
| --- | --- |
| `explicit_null_int`, `explicit_null_bigint`, `explicit_null_year` | `g decimal(38,2) generated always as (greatest(b, a, cast(null as int))) stored` / `bigint` / `year` |
| `explicit_null_decimal` | `g decimal(38,2) generated always as (greatest(b, a, cast(null as decimal(4,2)))) stored` |
| `explicit_identity_year` | `y year, g decimal(38,2) generated always as (greatest(b, a, cast(y as year))) stored` |
| `explicit_null_time` | `(id int primary key, i bigint, g decimal(38,2) generated always as (i + cast(null as time)) stored)` |

The DEFAULT fixtures use `create table <key>(id int primary key, d ...)`:

| Key | Definition |
| --- | --- |
| `default_narrow` | `d decimal(1,0) default 10` |
| `default_narrow128` | `d decimal(20,2) default 1000000000000000000` |
| `default_narrow256` | `d decimal(65,60) default 100000` |
| `default_frac38` | `p decimal(38,38) default .999…9` (38 nines), `n decimal(38,38) default -.999…9` |
| `default_frac18` | `p decimal(18,18) default .999…9` (18 nines), `n decimal(18,18) default -.999…9` |
| `default_int_max` | `p18`/`n18 decimal(18,0) default ±(10^18-1)`, `p38`/`n38 decimal(38,0) default ±(10^38-1)` |

The IN, BETWEEN and identity CAST fixtures use `create table <key>(id int primary key, ...)`:

| Key | Definition |
| --- | --- |
| `in_literal`, `in_literal_generated` | `d decimal(4,2), constraint ck check(d in (5, 500))` / `g bool generated always as (d in (5, 500)) stored` |
| `not_in_literal`, `not_in_literal_generated` | the same with `d not in (5, 500)` |
| `in_literal_mixed` | `d decimal(4,2), constraint ck check(d in (5, 500, 7))` |
| `in_literal_expr` | `d decimal(4,2), constraint ck check(abs(d) in (5, 500))` |
| `between_scale0`, `between_out_of_range` | `d decimal(4,0), constraint ck check(d between 0 and 5)` / `between 0 and 50000` |
| `between_time` | `tm time(0), constraint ck check(tm between 0 and 5)` |
| `nested_identity_cast` | `tm time(0), g bigint generated always as (cast(cast(5 + tm as bigint) as bigint)) stored` |
| `assign_identity` | `b bit(64), a decimal(16,0), g decimal(20,0) generated always as (greatest(b, a)) stored` |

To regenerate, check out the exact base in a disposable worktree. In a
temporary package-plan test, build each statement with
`runOneStmt(NewMockOptimizer(false), t, sql)`, marshal
`p.GetDdl().GetCreateTable().GetTableDef()` with its protobuf `Marshal`
method, and write the `map[string][]byte` with
`json.MarshalIndent(fixtures, "", "  ")` plus a final newline. Do not
regenerate with a head binder. Regenerating at the base reproduces the earlier
keys byte for byte; the 11 keys added last left the other 59 unchanged.

On the base, with `tm = 00:00:00`, every integer/TIME expression evaluated
`i = 10^18` without an error, and `narrow_sum` returned `10^18` for its
DECIMAL(1,0) column. With the width check and no migration, the stored
operator trees reject `10^18`.

The base bound GREATEST and LEAST of BIT(8) and DECIMAL(4,2) with
`CAST(b AS DECIMAL64(4,2))` for the BIT operand. With `d = 12.34` the base
returned `100.00` and `255.00` for `b = 100` and `255`, and the CHECK held. The
head rejects `b >= 100` on those stored trees. `greatest_declared` has no
assignment cast because GREATEST already returned DECIMAL64(4,2), so the base
wrote `100.00` into the DECIMAL(4,2) column. `explicit_greatest` keeps the
explicit CAST overload, which clamps 100 to `99.99` on both revisions.

The base folded `default_narrow` to the DECIMAL64(1,0) literal `10` and
`default_narrow128` to the DECIMAL128(20,2) literal `1000000000000000000.00`.
Plans do not carry DECIMAL256 literals, so `default_narrow256` kept
`CAST(100000 AS DECIMAL256(65,60))`, which the head cast rejects when it runs.

The base bound `greatest(b, a)` for BIT(64) and DECIMAL(16,0) as
DECIMAL64(16,0) and stored the enclosing COALESCE, IF and CASE conversion
`CAST(... AS DECIMAL128(18,2))`. With `a = 1, d = 12.34` the base returned
`9999999999999999.00` and `10000000000000000.00` for `b = 10^16-1` and
`10^16`. The stored trees reject `10^16` under the head width check.

`greatest(b, d, null)` stored the bare NULL as an implicit (overload 0) CAST
of an untyped NULL literal to DECIMAL64(4,2). The explicit
`cast(null as decimal(4,2))` stored overload 1.

`greatest(i + tm, wide)` and `coalesce(i + tm, wide)` stored
`CAST(i + tm AS DECIMAL128(30,2))` around the DECIMAL64(18,0) sum. The base
returned `1000000000000000001.00` for `i = 10^18, tm = 00:00:01`.

`check(d < 500)` stored `CAST(500 AS DECIMAL64(4,2))`, which the head rejects
for every row.

`5 + tm`, `tm + 5` and `tm > 5` stored `CAST(5 AS DECIMAL64(18,0))` and
`CAST(tm AS DECIMAL64(18,0))`; a head binder sizes the BIGINT literal by its
type and binds DECIMAL128(19,0). `d + 5` stored `CAST(5 AS DECIMAL128(38,0))`.
`check(d > 5)` stored `CAST(5 AS DECIMAL64(4,2))` through the
column-vs-constant comparison rewrite, which the head applies only when the
constant fits the column. With `tm = 00:00:01` the base returned `6.00`, and
`8385964.00` for `838:59:59`.

The parser binds `cast(... as int)`, `bigint`, `year` and `time` to the
implicit overload 0. The base stored `cast(null as int)` and `bigint` below
the GREATEST conversion, e.g. `CAST(CAST(NULL AS INT) AS DECIMAL64(16,0))`,
and `cast(null as time)` below `CAST(... AS DECIMAL64(18,0))`. For a YEAR
operand GREATEST chose overload 3 and kept `CAST(NULL AS YEAR)` and
`CAST(y AS YEAR)` as the operand. `cast(null as decimal(4,2))` stored
overload 1. The NULL fixtures returned NULL on the base for `b = 100` and
`b = 10^16`, and `explicit_null_time` for `i = 1` and `i = 10^18`.

`wide_bit` stored `CAST(b AS DECIMAL256(65,60))`. The base returned the full
60-digit fraction for `b = 100` and for `b = 10^16` (no width check).

The base folded the DECIMAL(38,38), DECIMAL(18,18), DECIMAL(18,0) and
DECIMAL(38,0) boundary defaults into DECIMAL128 literals with the exact
coefficients.

The base admitted every integer literal in the INT32 range to a typed IN or
NOT IN list. `d in (5, 500)`, `d not in (5, 500)`, `d in (5, 500, 7)` and
`abs(d) in (5, 500)` stored every item as `CAST(lit AS DECIMAL64(4,2))`, 500
included. Evaluating that tree before normalization rejects 500 on HEAD. The base returned
`true` for `d in (5, 500)` with `d = 5.00` and `false` for `6.00` and
`99.99`, `false` for `d not in (5, 500)` with `5.00` and `true` with `6.00`,
`true` for `7.00` in the mixed list, and `true` for `abs(d) in (5, 500)` with
`d = -5.00`. A head binder keeps the items that fit in the column type and
compares 500 with `=` or `!=` in DECIMAL128.

`between_scale0` stored both bounds as `CAST(lit AS DECIMAL64(4,0))`, the same
tree a head binder writes. `between_out_of_range` stored `CAST(50000 AS
DECIMAL64(4,0))`, which the head cast rejects; the base returned `true` for
`0` and `9999` and `false` for `-1`. `between_time` stored TIME and both
bounds as DECIMAL64(18,0) through the operator's coercion, and returned `true`
for `00:00:00` and `00:00:05` and `false` for `00:00:06`.

`nested_identity_cast` stored both overload-0 BIGINT CASTs around the
DECIMAL64(18,0) sum and returned `6`, `8385964` and `-8385954` for
`00:00:01`, `838:59:59` and `-838:59:59`. `assign_identity` stored
`CAST(GREATEST(...) AS DECIMAL128(20,0))` around the DECIMAL64(16,0) GREATEST.
With `a = 1` the base returned `b` itself for `b = 100`, `10^16-1` and
`10^16`.

The tests in `catalog_decimal_compat_test.go` and
`catalog_decimal_compat_nested_test.go` execute these bytes before and
after `MigrateLegacyCatalogTableDef`, compare them with fresh head bindings,
and check that declared assignments, explicit CASTs and the catalog TableDef
are unchanged.
