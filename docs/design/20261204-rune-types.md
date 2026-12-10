# RuneX: fixed-width types for short CHAR / VARCHAR columns

## Goal

Add four fixed-width string types, `T_rune1` … `T_rune4`. `RuneX` holds at most
X Unicode code points, stored as `[X]rune` (Go's `rune` is `int32`):

| Type | Bytes | Holds |
|---|---|---|
| `Rune1` | 4 | 0–1 code points |
| `Rune2` | 8 | 0–2 |
| `Rune3` | 12 | 0–3 |
| `Rune4` | 16 | 0–4 |

A slot holds its code point as is (`'a'` is `0x61`, NUL is `0`). `RuneFill`, -1,
which is no code point, fills the slots after the last one: every slot after the
first `RuneFill` is `RuneFill`, and the all-`RuneFill` value (raw bytes `0xFF`) is
the empty string (D2).

When a user declares `CHAR(N)` or `VARCHAR(N)` with 1 ≤ N ≤ 4, the column is stored
as `RuneN`. The user does not see this: `SHOW CREATE TABLE`, `information_schema`,
`DESCRIBE`, the MySQL protocol and every SQL result look exactly as they do for
`CHAR(N)` / `VARCHAR(N)` today.

Comparison, hashing, grouping, joining, sorting, min/max and zonemap pruning work
on `RuneX` values directly. For example:

- In TPC-H, `l_returnflag = 'R'` compares a `Rune1` to a `Rune1`.
- In Q1, `group by l_returnflag, l_linestatus` hashes two `Rune1` keys, 8 bytes
  in total, with the integer hash map.

Every other string function accepts a `RuneX` argument by first promoting it to
`VARCHAR`.

### Why

Today `CHAR(1)` is a varlena: 24-byte slots, the string hash map, and per-row
padding canonicalization (`fillFlatCharStringHashKey`). The 2026-12-03
measurements on TPC-H SF100 Q1 show the cost:

- Hashing the two flag keys into 4 groups took about 21% of Q1's CPU.
- `VARCHAR(1)` flags were 19% slower than `CHAR(1)` (11.62 s vs 9.75 s), because
  only `CHAR` has the flat-key fast path.

`Rune1` is 4 bytes, so the scan carries 6x less data for these columns, and a key
of two flags fits the 8-byte integer map.

### Non-goals

- No migration of existing tables. They keep `T_char` / `T_varchar` until the
  user runs an `ALTER TABLE … MODIFY` that rebuilds the column.
- No `RuneX` for `BINARY(N)`, `VARBINARY(N)`, `TEXT`, or `CAST(x AS CHAR(N))`.
  A cast still produces `T_char` / `T_varchar`; only column DDL is remapped.
- No native `RuneX` versions of string functions beyond comparison and key
  operations. Everything else uses promotion.

## Current behavior this must preserve

Measured on main `104f632b71` (2-CN dev cluster):

| Case | Today |
|---|---|
| `CHAR(3)` column holding `'a  '`, `where c = 'a'` | matches: CHAR comparison ignores trailing spaces |
| same row, `length(c)`, `concat('[',c,']')` | `3`, `[a  ]`: stored and returned with its spaces (MySQL returns `1`, `[a]`) |
| `VARCHAR(3)` `'a '` vs `'a'` | not equal (NO PAD) |
| `'a' = 'a '` (literals) | false |
| `CHAR(2) COLLATE utf8mb4_general_ci`, `'A' = 'a'` | false: comparison is bytewise |
| `'x\0'` into `CHAR(3)` | stored as `7800` |
| `'abcd'` into `CHAR(3)` | error 1406 |

Code-point order equals UTF-8 byte order. Because 0 ends the string, a shorter
string with the same prefix sorts first. So comparing `RuneX` values as integer
tuples gives the same `=` and `<` results as the bytewise comparison used today,
provided the CHAR padding rule is handled (decision D1).

## Decisions

Each decision lists the chosen option first; D1, D2, D3 and D5 record when it
was decided, and D4 and D6 are the recommended options, as implemented.

**D1. CHAR trailing spaces.** *Decided 2026-12-06:* a `CHAR(N)` column backed by
`RuneN` drops trailing spaces when a value is stored. This is an intended SQL
contract change for such columns, to MySQL's: MySQL also returns a `CHAR` value
without its trailing spaces (`PAD_CHAR_TO_FULL_LENGTH` off).
- A raw comparison of the stored values is then exactly the pad-insensitive
  CHAR comparison, with no per-row trimming.
- Visible change, for RuneX `CHAR` columns only: `length(c)`, `hex(c)`,
  `concat(c, …)` and copies of the value (`INSERT … SELECT`, `CAST`) no longer
  carry the padding MO returns today (the table above). `'s '` in `CHAR(4)`
  reads back as `'s'` (`hex` `73`, was `7320`). Comparisons, `=` / `<`, GROUP
  BY, DISTINCT, keys and joins do not change: CHAR comparison already ignored
  trailing spaces. `PAD_CHAR_TO_FULL_LENGTH` pads the value to N, as MySQL
  does.
- Columns a table already has (created before RuneX or with
  `map_short_char_type = OFF`) keep today's behavior (D5).
- *Rejected:* store the spaces and trim at comparison and hash time. That keeps
  today's output but puts a trim back on every compare and hash, which is the
  cost this work removes.

`VARCHAR(N)` keeps its trailing spaces and stays NO PAD, as today.

**D2. NUL (U+0000).** *Decided 2026-12-05:* a slot holds its raw code point,
NUL as `0`, and the slots after the last code point hold `RuneFill` (-1, no
code point; raw bytes `0xFF`). A `RuneX` holds NUL anywhere (alone, leading,
inside, trailing, repeated), exactly as `CHAR` / `VARCHAR` do.
- Order: a slot is a Go `rune` (`int32`). `RuneFill` is -1 and every code point
  (at most `0x10FFFF`) is nonnegative, so the end of a string sorts before every
  code point, NUL included, and plain slot order is the UTF-8 byte order
  (`''` < `'\0'` < `'a'` < `'a\0'` < `'ab'`). Hashing and equality are on the
  raw slots, as before.
- The empty string is all `RuneFill`, not all zero (the all-zero value is X
  NULs). Code that makes a value it did not pack writes `RuneFill`
  (`types.AppendEmptyRune`): the implicit `''` of INSERT / UPDATE IGNORE of
  NULL into a NOT NULL column. NULL rows keep whatever bytes they have.
- A `CHAR` drops trailing spaces, not trailing NULs, as `CHAR` does.
- The statistics key maps `RuneFill` to 0 and a code point c to c + 1 (21
  bits each), which keeps its order.
- *Rejected:* refusing NUL with an error. It was an observable difference from
  `CHAR` / `VARCHAR`, and it broke a `CREATE TABLE … LIKE` of a `RuneX` table
  with the setting off whenever a copied CHECK compared a column holding a NUL.
- *Rejected:* storing each code point plus one with 0 as the filler. It keeps
  unsigned order, but a slot is then not its code point (`'a'` would be
  `0x62`).
- *Rejected:* storing such a value through a side path, which puts a branch in
  every kernel.

**D3. Collations.** *Decided 2026-12-04:* remap columns of the legacy,
`utf8mb4_bin` and `utf8mb4_general_ci` collations, the default
`collation_server`, so default tables such as TPC-H benefit.
- Checked on the server: for all three, `=`, `<`, GROUP BY and DISTINCT on
  CHAR / VARCHAR are bytewise and case-sensitive today; VARCHAR keeps
  trailing spaces and CHAR ignores them. RuneX comparison and hashing are
  bytewise on the slots, so they match.
- MIN / MAX, ORDER BY (sort, top-n, merge) and ORDER BY peers (window
  ranks) follow the column collation today (general_ci folds case and pads,
  utf8mb4_bin pads). A RuneX uses the same comparator as the VARCHAR, on the
  UTF-8 text, for its SQL order (type-ops `sqlCompare`, non-identity); its
  identity order (grouping, hashing, storage sort, runtime-filter encoding)
  stays bytewise.
- Columns with a Unicode collation (`IsUnicodeCollation`) and binary-charset
  columns keep `T_char` / `T_varchar`.

**D4. Remembering CHAR vs VARCHAR.** The OID alone cannot render `char(3)` vs
`varchar(3)` or choose the padding rule.
- *Recommended:* keep the four OIDs and record the declared kind in an existing
  `types.Type` field that strings do not use (`Scale`: 0 = CHAR, 1 = VARCHAR).
  `Width` keeps the declared N. Both survive `plan.Type` and `Type.Marshal`
  (`mo_columns.atttyp`).
- *Alternative:* eight OIDs (char/varchar × 1..4).

**D5. Rollout.** The OIDs are persisted in the catalog, so an older binary cannot
read a table that uses them.
- *Recommended:* remap only when the cluster version is at least the release that
  adds the types, plus a global system variable (default on) that turns the remap
  off.
- The variable is a safety valve for a storage-format change, not a tuning knob.
  It can be removed after one release.
- *Revised 2026-12-05:* upgrades are shutdown-upgrades only, so no older binary
  ever runs next to one that writes the new OIDs. The cluster-version condition
  is dropped. The gate is the system variable **`map_short_char_type`**:
  - bool, session and global scope, default `ON`;
  - read once per DDL statement, from the session running it;
  - it decides only the storage of the columns that statement declares. The
    mapping happens at DDL time and nowhere else.
- **Upgrade contract.** A table created before RuneX, or with
  `map_short_char_type = OFF`, stores `CHAR(N)` / `VARCHAR(N)` as varlena and
  keeps doing so. Every read, write, index, constraint, join (including with
  RuneX columns of other tables) and FK (in either direction) works as before.
  Only a column a later DDL declares anew (ALTER ADD / MODIFY / CHANGE) is
  remapped. Existing RuneX columns stay RuneX when the variable is turned off.
- **LIKE and CLONE.** `CREATE TABLE ... LIKE` declares its columns anew, so it
  follows the variable; the bound expressions it copies from the source
  (DEFAULT, generated, ON UPDATE, CHECK) read a remapped column back as the type
  they were bound with (`adaptReplayedExpr`). `CLONE` (and restore / data-branch
  clones built on it) copies data objects as stored, so every column keeps the
  source's exact type whatever the variable says (`persistedDDLReplay.exactStorage`).
- **Verified (2026-12-05).** Tables written by a binary built before RuneX
  (`90c4e1b2b6`), flushed and unflushed, were opened by the new binary: all old
  columns stay `CHAR` / `VARCHAR`, and reads, DML, PK / unique / secondary /
  composite / fulltext indexes, FK, generated columns, views, ODKU, REPLACE,
  ALTER, TRUNCATE, LIKE and CLONE work. The BVT case covers the same contract
  with the variable (see step 7).

**D6. Comparing CHAR with VARCHAR, or different widths.**
- *Recommended:*
  - Same kind, different X (for example `Rune1` vs `Rune3`): widen the narrower
    side by a cast (its slots, then `RuneFill`), which is lossless, and compare
    natively.
  - CHAR vs VARCHAR: promote both sides to `VARCHAR`, so today's semantics apply
    unchanged.
  - Rune vs a constant string: fold the literal into the column's `RuneX` at bind
    time. If the literal cannot fit (too long after the D1 strip), fold `=` /
    `IN` to false and `<>` to true. Order comparisons fall back
    to promotion.

## Design

### Type core (`pkg/container/types`, `pkg/container/vector`)

- **OIDs.** Pick four free ids outside the full 60–72 string band, for example
  77–80.
- **Traits row** in `traits_table.go`: fixed length 4X, a new `flagRune`, not
  `flagMySQLString`. Adding `flagMySQLString` would send `RuneX` to roughly 328
  `IsMySQLString()` callers that assume varlena storage.
  - Add a `rune` family to `TestTypeSwitchFamilies`. Any switch that names one rune
    type must then name all four, or be tagged.
- **Go types** `Rune1 … Rune4` (`[X]rune`), added to `FixedSizeT`. They are kept
  out of `FixedSizeTExceptStrType` only if a generic kernel needs that; they are
  plain fixed values.
- **One row per general operation** in `types`:
  - `AppendValueText` and `appendSQLLiteral`
  - `textParserOf` (UTF-8 → runes, with the D1 strip and the length error)
  - `DecodeValue` / `EncodeValue`
  - `rawCompare`
  - `FormatSQLColumnType` (renders `char(N)` / `varchar(N)` from D4)
  - `StringConversionKindForType`
  - tuple pack / unpack, for composite and serial keys
  - `membership`, `value_float`
- **Type-ops row** in `vector/type_ops.go`: `comparedOps(RuneAsc, RuneDesc)`, the
  same shape as `T_uuid`. Copy, union, shrink, marshal and spill are already
  generic over fixed size.
- **Remaining explicit switches in `vector`:** `getConstSetFunction`, `String`,
  `GetMinMaxValue`.

### Functions, casts, comparison (`pkg/sql/plan/function`)

- **Casts.** Add `RuneX` ↔ `char`, `varchar`, `text`, `blob`, `binary`,
  `varbinary`, both directions, to `supportedTypeCast`. `RuneX` → other types goes
  through the string path.
- **Promotion.** Add implicit-cast rules `RuneX` → `varchar` (and `char`) in
  `fixedCanImplicitCastRule`, so every string-function overload matches a `RuneX`
  argument by promotion. Results stay `VARCHAR`: `upper(c)` returns `VARCHAR`.
- **Native comparison.**
  - Register `RuneX` in `equalAndNotEqualOperatorSupports` and
    `otherCompareOperatorSupports`.
  - Add a `RuneX` arm to each comparison kernel, one generic instance per X (the
    family is complete, so this is an overload switch). The kernels are `=`, `<>`,
    `<`, `<=`, `>`, `>=`, `<=>`, `IN`, and `BETWEEN`.
  - Apply the D6 rules in `comparisonTypeCastRule` and literal folding.
- **Aggregates.** Native `min`, `max`, `count`, `any_value`, and `count(distinct)`
  (fixed key). Everything else, for example `group_concat`, promotes.
- **One promotion rule at the binder entry (as built, after the switch audit).**
  `function.TakesRuneAs(name)` classifies every function:
  - `RuneNative`: `min`, `max`, `any_value`, `count`, the NULL tests and the
    serial key builders take `RuneX` as it is.
  - `RuneCompared`: the comparisons, `IN`, `BETWEEN` and `in_range` keep
    `RuneX` only when every other operand is `RuneX`, a string or an untyped
    NULL (an `IN` list is judged by its items). Beside a number, a temporal
    value or JSON the `RuneX` operand binds as its string, as a CHAR column does.
  - `RuneAsString`: every other function.
  - `promoteRuneArguments` applies it first thing in
    `bindFuncExprImplByPlanExpr`, and also to integer-argument sources, built-in
    table-function arguments and the unsigned-DECIMAL admission. A `RuneX`
    argument becomes `cast(x AS CHAR(N) / VARCHAR(N))` before any
    function-specific binding runs, so no special case (numeric-prefix casts,
    `+` on text, `INTERVAL`, TIMESTAMP FSP, `BIT_*` conversion, json ordering,
    result-width bounds) has to know `RuneX`. Missing a native function only
    costs speed, never correctness. The overload retry
    (`checkRuneArgumentsAsStrings`) stays as the backstop for function nodes
    the planner builds directly.
- **Guard against the ENUM regression** (2026-12-03 experiment: Q1 +72%, because
  the planner grouped on a cast as well as on the column). The group and
  join keys must stay the bare `RuneX` column, with no cast to `varchar` inserted
  around a key.

### Hashing, grouping, joining, sorting (`pkg/common/hashmap`, `pkg/sql/colexec`)

- **Group.** `RuneX` is fixed length, so `exec2.go` keeps `compactHashKey` and sums
  `TypeLen`. Two non-null `Rune1` keys are 8 bytes, which selects the `H8` integer
  map.
- **Integer map, wider keys.** The integer map's `encodeHashKeys` `default:` sends
  any size other than 1/2/4/8 (12 and 16 for `Rune3` / `Rune4`) to the varlena
  key fillers. Route every fixed size through the fixed-row encoder
  (`encodeFlatFixedKeyRows`) instead. This bug is already latent for UUID.
- **Join build/probe, dedup join, partition, shuffle, sample, merge group, top-n,
  window partitioning.** These use `TypeLen` / `HasVariableLengthKey`, which
  already treat `RuneX` as fixed. Their remaining `case types.T_char` switches are
  found by the `rune` family check; fix each one by routing through the type-ops
  table, not by adding a case.
- **Sort / ORDER BY** uses the type-ops `sort` and `sqlCompare` columns.

### Storage and reading (`pkg/vm/engine`, `pkg/objectio`)

- **Zonemap** (`tae/index/zm.go`): `RuneX` is fixed, at most 16 bytes, so min/max
  fit. Add rune arms to `SubVecIn`, `AnyIn`, `UpdateZM` and `UpdateZMAny` through
  `CompareRaw`.
- **`readutil` PK filters**, tombstone range checks, merge sort, logtail and
  change handles. These are needed when a `RuneX` column is a primary key or part
  of one.
- **As built (step 5).** No storage switch names a RuneX. Where a switch
  had no default for an unnamed fixed type, the default now routes through
  the shared ops: zonemap `AnyIn` uses `vector.AnyInRange`; flush/merge
  (`mergesort`) and the CN sorted-write merge (`mergeutil`) merge raw keys by
  `types.RawComparator`; TN PK dedup probes raw keys (sorted search / equal
  scan); logtail `appendFromEntry` uses `GetAny`/`AppendAny`. A RuneX
  primary key packs as its UTF-8 text, the same key as the CHAR/VARCHAR it
  stands for (byte order = text order). The persisted-block PK point search
  (`readutil` `buildBlockPKSearchFuncs`) stays fail-open for a RuneX key:
  correct, without that pruning; a RuneX PK is rare (CHAR(N<=4) keys).
- **Catalog.** `types.Type` is persisted by value. D4's marker must survive
  `EncodeType` and `Type.Marshal`, including `ValidateCollation`: the charset
  metadata is allowed for `flagRune`.

### Loading and external data (`pkg/sql/colexec/external`)

- **LOAD / CSV.** The generic `default` arm already parses through
  `vector.TextAppender` → `types.ParseFunc`, which is the `RuneX` parser from the
  type core. Apply the strict and truncation checks that `isString` applies today.
- **Parallel LOAD** stages text as `varchar` and casts, so it is covered by the
  casts above.
- **Parquet / Hive / Iceberg:** string source → `RuneX` column through the cast.

### Frontend (`pkg/frontend`) and other outputs

- **Wire format.** Send `RuneX` as `MYSQL_TYPE_STRING` (CHAR) or `VARCHAR`, from
  D4, with the same column length and charset metadata as today.
- **Row writers** (text and binary protocol, prepared statements): encode runes to
  UTF-8 into the row buffer, with no intermediate varlena vector.
- **Other outputs:** export (CSV, JSON, Parquet), CDC sinker, data-branch diff and
  pick, user-variable migration, and the Arrow bridge.
- **As built (step 6).**
  - Column metadata: `setMysqlColumnTypeInfo` describes a `RuneX` as its
    `RuneStringType()`, so the definition packet is byte-for-byte that of the
    `CHAR(N)` / `VARCHAR(N)`. A prepared parameter typed by a bare `RuneX` id is
    a `CHAR`.
  - Rows: `ColumnSlices.GetBytesBased` and both `extractRowFromVector`s write the
    UTF-8 text straight from the code points. Under `safeRefSlice` they reuse
    one scratch buffer. The test oracle is the packets of the equivalent string
    column.
  - Export (CSV, JSONLINE, Parquet, and data-branch output): the worker batch
    copy (`cloneExportWorkerBatch`) turns each `RuneX` column into its text with
    `vector.RuneTextVector`, so the writers see only string types.
  - LOAD: both planners read a `RuneX` column as its `CHAR(N)` / `VARCHAR(N)`
    (`loadTimeInputType`, `loadScanTableDef`), so every scan rule (whitespace,
    strict width, truncation, Parquet / Arrow / JSON mapping) is the string's.
    The assignment projection packs the value (`loadNeedsAssignmentCast`, now
    shared by both planners).
  - CDC writes values through `ExportValue` / `AppendSQLLiteral`, which handle
    `RuneX` already. The target-collation check counts `RuneX` as text.
    Data branch keys pack a `RuneX` as its text, the same key as `VARCHAR`.
  - The Arrow bridge is import-only, and its targets are scan types, so it
    never sees a `RuneX`.
  - **For step 7:** do not remap external tables. Their scans read the table
    definition directly, and they gain nothing from `RuneX`. Do not remap
    system / bootstrap tables either, because internal code reads their
    columns with `GetStringAt`.

### DDL and metadata (`pkg/sql/plan`, `pkg/util/sysview`)

- **Remap in `getColumnTypeFromAst`** (DDL only), after the charset is applied.
  The conditions are: `CHAR(N)` / `VARCHAR(N)` with 1 ≤ N ≤ 4, a non-binary
  charset, a bytewise collation (D3), and the gate (D5).
- **All DDL paths** use that function: CREATE TABLE, ALTER ADD / MODIFY / CHANGE
  COLUMN, ALTER … CHARSET.
- **Rendering.** `SHOW CREATE TABLE`, `DESCRIBE`, `information_schema.columns`
  (`data_type`, `character_maximum_length`, `character_octet_length`,
  `column_type`), `mo_show_visible_bin`, and the `internal_char_*` helpers all
  print the declared `char(N)` / `varchar(N)`.
- **Indexes.** Secondary, unique and composite-PK index tables use `RuneX` key
  columns through tuple packing. Fulltext indexes on a remapped column get a
  `VARCHAR` projection.
- **As built (step 7).**
  - The remap decision is made once per statement: `withRuneRemap` returns a
    context marked for remapping unless the table is external, the database is
    a system database (`mo_*`, `information_schema`, `mysql`, `system`,
    `system_metrics`), or `map_short_char_type` is off in the session. CREATE
    passes it, and ALTER passes `tableRuneRemap(ctx, tableDef)`, to each
    `getColumnTypeFromAst` call; the `CompilerContext` itself is never changed
    (wrappers such as the table-dump context return their own context).
    `columnStorageType` then remaps through `Type.RuneStorageType`, never in
    internal-executor DDL. A rebuild (COPY ALTER, TRUNCATE, LIKE) keeps the
    RuneX type of its planned schema, whoever runs it; CLONE keeps every
    planned type. LIKE copies bound DEFAULT / generated / CHECK expressions
    of the source; `adaptReplayedExpr` reads a remapped column back as the
    type they were bound with and casts their result to the new column type.
  - FK column types match by declared type, so RuneX and CHAR / VARCHAR keys
    reference each other.
  - Metadata decodes `atttyp` through `Type.DeclaredType`, so every rendering
    shows the declared `char(N)` / `varchar(N)`. `isCharacterColumnType` replaces
    the char/varchar/text switches of SHOW CREATE and ALTER … CHARSET.
  - DEFAULT is admitted as for the declared type and then cast to the RuneX
    (`buildRuneDefaultExpr`); a constant default is packed at DDL time, so one
    the column cannot hold fails the DDL. A NULL default stays a NULL literal of the RuneX
    type, as for CHAR, so a scalar COPY ALTER sees the CREATE it replays as
    unchanged. Assignments use `cast_strict` / `cast_assign` like CHAR /
    VARCHAR.
  - Tuples and lock keys pack a RuneX as its UTF-8 text (`Packer.EncodeRawRune`),
    the same key as VARCHAR. `serial` / `serial_extract`, lock-op fetch, the
    index-table builders (`pkg/sql/util`, whose null-compaction switches became
    `Union` over a row selection) and data-branch tuples go through it.
  - `PAD_CHAR_TO_FULL_LENGTH` pads a RuneX CHAR where it becomes text: the
    RuneX → string cast (except comparison operands) and the `output` operator,
    which sends padded text vectors in a view batch; it resolves `sql_mode`
    only on the first batch with a RuneX CHAR column. Set operations over CHAR
    branches keep the CHAR common type, as for `T_char`. A RuneX CHAR operand
    of a comparison promoted to VARCHAR uses the comparison cast (PAD SPACE),
    as a CHAR does, so it still equals a padded `CHAR(N)` (N > 4).
  - Functions whose result type is computed from argument types (control-flow
    width, set operations, the ODKU PK guard) read a RuneX as its declared type.
  - Indexes. A classic FULLTEXT index tokenizes a RuneX column as its text and
    passes a RuneX primary key through as the doc id; `fulltext_match` keeps
    RuneX key parts as bare columns (it is never evaluated) so the index
    planner finds the index. IVF-FLAT INCLUDE accepts a RuneX column by its
    declared type and pushes its filter down. **Gap:** FULLTEXT2 stores
    INCLUDE values and primary keys through its own per-type codec, which has
    no RuneX case; a RuneX INCLUDE column is refused at DDL with a message
    naming the declared type, and a RuneX primary key is refused by the
    existing pk-type check. Supporting it means routing that codec through the
    shared type operations, a follow-up.

## Steps

Each step is one PR and leaves `main` working. Until step 7, no DDL produces a
`RuneX` column, so steps 1–6 cannot change user-visible behavior. They are tested
by unit tests and by an internal test hook that creates `RuneX` columns directly.

1. **Type core.**
   - Work: OIDs, traits row and `rune` family, Go types, every general operation
     in `types`, the type-ops row, the `vector` switches, and the D4 marker
     round-trip through `plan.Type` / `Marshal` / `EncodeType`.
   - Tests: coverage tests (`TestTraitsCoverEveryOid`, `TestTypeOpsCoverEveryOid`,
     `TestRawCompareCoversEveryOid`, `TestValueTextCoversTypeOps`), plus parse /
     format / compare / tuple round-trips:
     - every X
     - empty strings
     - boundary code points (U+007F, U+0080, U+FFFF, U+10000, U+10FFFF)
     - the D1 strip
     - D2: NUL in every position, stored and read back; the length error
   - The typeswitch baseline must only shrink.
2. **Casts and promotion.**
   - Work: `RuneX` ↔ string casts and the implicit `RuneX` → `varchar` rules.
   - Tests: a registry-driven unit test. For every function overload that takes a
     string argument, call it with a `RuneX` argument and with the same value as
     `VARCHAR`, and require identical results. It runs over generated values,
     including empty, NULL, multi-byte, and padded per D1.
3. **Native comparison and aggregates.**
   - Work: comparison kernels and operator registration, D6 widening and literal
     folding, `IN` / `BETWEEN`, `min` / `max` / `count` / `any_value` /
     `count(distinct)`.
   - Tests:
     - kernels vs the promoted-`VARCHAR` oracle on random data;
     - plan tests asserting that `col = 'R'` binds as `RuneX = RuneX` with no cast
       on the column;
     - fold-to-false cases.
4. **Hashing, grouping, joining, sorting.**
   - Work: the integer-map fixed-width fix, the group key codec, join / dedup /
     partition / shuffle / top-n / window, ORDER BY, and spill.
   - Tests:
     - group and join results vs the `VARCHAR` oracle (nullable and non-null;
       1–3 keys; mixed with int keys);
     - spill paths;
     - a white-box check that two non-null `Rune1` keys pick `H8`.
5. **Storage.**
   - Work: zonemap arms, PK / tombstone filters, merge sort, logtail, catalog
     persistence.
   - Tests:
     - zonemap prune tests;
     - a TAE unit test that flushes, merges and reopens a table with a `RuneX` PK;
     - checkpoint replay.
6. **Frontend, load, export.**
   - Work: wire type and metadata, text / binary / prepared row writers, LOAD
     (CSV, parallel, Parquet / Hive), export, CDC, data branch, Arrow.
   - Tests: unit tests per writer, plus `LOAD` → `SELECT` round trips.
7. **Turn on the remap.**
   - Work: `getColumnTypeFromAst` with the D3 and D5 conditions; SHOW CREATE /
     DESCRIBE / information_schema / `mo_show_visible_bin`; ALTER paths; index
     tables.
   - Tests:
     - New BVT cases (`test/distributed/cases/dtype/rune.sql`): DDL rendering;
       every comparison operator; group / join / order; indexes and PKs on rune
       columns; D1 / D2 behavior; ALTER; PAD_CHAR_TO_FULL_LENGTH; and the
       `map_short_char_type` contract: tables created with it `OFF` keep
       `CHAR` / `VARCHAR` and keep working once it is `ON` (DML, indexes, FK both
       ways, joins with RuneX tables, ALTER, TRUNCATE), LIKE remaps, CLONE keeps
       the exact source types.
     - **Acceptance: the full BVT suite passes with the remap on.** Expected-result
       changes are limited to the D1 output difference. Each one is reviewed and
       listed in the PR.
     - A second full BVT run with `set global map_short_char_type = off` shows
       the gate works.
8. **Performance check.**
   - Reload TPC-H SF100 so the flags (`l_returnflag`, `l_linestatus`,
     `o_orderstatus`) and any other `CHAR(N ≤ 4)` columns become rune columns.
   - Confirm in `EXPLAIN` that Q1 groups on `RuneX` keys with `H8`, and that
     Q10, Q21 and others compare `Rune1` to `Rune1`.
   - Benchmark the 22 queries against main (same machine, same session, ABBA),
     and check goldens.
   - **As built (step 8, 2026-12-05).**
     - **Setup:**
       - 2-CN dev cluster on SF100, with the spec DDL (`CHAR(1)` flags).
       - Two images: base `9c445cb365` and this branch.
       - Every pass starts from a fresh cluster and a fresh load, then runs the
         22 queries 3 times.
       - Pass order: base, rune, rune, base, then rune with
         `map_short_char_type = off`. A second gate-off/base pair followed.
     - **Storage:** `l_returnflag`, `l_linestatus` and `o_orderstatus` are
       stored as `Rune1` (oid 0x4D). With the gate off they stay `CHAR`.
     - **Correctness:** all 154 query runs match the goldens.
     - **Overall time:** the sum of per-query bests is 111.9 s with rune storage
       vs 113.7 s on base (−1.6%). With the gate off (the new binary on the old
       storage) it is 116.5 s; the back-to-back gate-off/base pair alone is
       +0.8%.
     - **Q1:** 6.11 s vs 8.53 s (−28%). It groups on the two `Rune1` flags.
     - **Q10:** 5.52 s vs 7.20 s (−23%). It filters on `l_returnflag = 'R'`.
     - **Other queries:** within load-to-load noise. Q17 and Q8 looked 5–8%
       slower across separate loads. On the same loaded data, alternating
       images, both binaries time the same (Q17 4.81 vs 4.82 s, Q8 5.51 vs
       5.52 s median of 6). So the gap was data layout from separate loads, not
       code.
     - **`EXPLAIN`:**
       - Q1 groups directly on `l_returnflag, l_linestatus`, with no cast.
         Two `Rune1` keys take the compact group lookup.
       - Q10 and Q21 compare the column to `cast('R' AS RUNE1)` and
         `cast('F' AS RUNE1)`: one constant, packed once.
     - **Load time:** unchanged (332–372 s).

## Risks

- **Reach.** There are about 250 `case types.T_char` lines in about 105 files
  outside `types` / `vector` (sql 181, frontend 22, vm 10). Any operator that
  receives a `RuneX` vector and switches on string ids is a potential miss.
  - Mitigation: the `rune` typeswitch family flags partial switches at build time,
    and the full BVT run with the remap on is the end-to-end net.
  - **Audit (2026-12-05).** Every `case … T_char` (293 sites), every
    `case … T_varchar` without `T_char` (35) and every `== T_char/T_varchar`
    test (220) was classified as unreachable, handled, a clear error, or a risk.
    Each risk was reproduced on a server and fixed at its root:
    - binder sites that looked at the raw type (wrong PAD SPACE domain folding,
      numeric-prefix and FSP rules, `BIT_*`, `INTERVAL`, `+` on text, unnest /
      json_table / unsigned DECIMAL rejections, json aggregates): the promotion
      rule above;
    - `in_range` panicked on a unique `RuneX` key: overload arms;
    - INSERT / UPDATE IGNORE of NULL into a NOT NULL `RuneX` column: the
      empty value '', all `RuneFill` (runtime and plan mirror);
    - user variables stored a `RuneX` type: normalized to `DeclaredType()`;
    - CTAS copied `RuneX` regardless of the variable: CTAS columns are stored as
      declared columns are;
    - table-dump restore: the schema fingerprint now records which columns
      are stored as `RuneX` (unchanged for tables without any), and LOAD TABLE
      recreates exactly that storage by trying `RuneX` and declared storage
      against it (`WithShortCharStorage`), whatever `map_short_char_type` says;
    - lost pruning: `RuneX` constants fold to their raw bytes for zonemaps and
      PK filters; serial size bounds use `DeclaredType()`;
    - FILL(PREV), the LOAD duplicate check, ALTER MODIFY to JSON, set-operation
      and VALUES CHAR domains, checkpointtool quoting.
    - Kept as fail-closed (correct, slower): Sirius GPU offload, shuffle and
      scan-cutoff decline `RuneX` keys.
- **Persisted format.** New OIDs in the catalog are irreversible for the tables
  that use them. Upgrades are shutdown-only (D5), so no older binary reads
  them; `map_short_char_type = OFF` stops new RuneX columns.
- **The D1 visible change** must be called out in release notes.
- **Planner casts around keys** would silently lose the benefit, as happened with
  ENUM. Step 3's plan tests and step 8's `EXPLAIN` check guard this.
