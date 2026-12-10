# latin1 and ascii column charsets

## Goal

Add two MySQL character sets for column data, `latin1` and `ascii`, with four
collations:

| Collation | Charset | MySQL protocol id | Default for charset | Comparison |
|---|---|---|---|---|
| `latin1_bin` | latin1 | 47 | **yes** | byte order, PAD SPACE |
| `latin1_swedish_ci` | latin1 | 8 | no | MySQL `latin1_swedish_ci` weights, PAD SPACE |
| `ascii_bin` | ascii | 65 | **yes** | byte order, PAD SPACE |
| `ascii_general_ci` | ascii | 11 | no | ASCII case fold, PAD SPACE |

Data in these columns is stored **natively**: one byte per character, the same
bytes MySQL stores. A `CHAR(10) CHARACTER SET latin1` value `'café'` is stored as
`63 61 66 E9`, not as the UTF-8 `63 61 66 C3 A9`.

Users can name the charsets and collations everywhere a column's charset or
collation is declared:

```sql
CREATE DATABASE d CHARACTER SET latin1;                    -- default latin1_bin
CREATE TABLE t (a VARCHAR(20)) CHARSET=latin1;             -- a is latin1_bin
CREATE TABLE t (a CHAR(8) CHARACTER SET ascii,             -- ascii_bin
                b TEXT COLLATE latin1_swedish_ci);
ALTER TABLE t MODIFY a VARCHAR(20) CHARACTER SET latin1;   -- transcoding copy
ALTER TABLE t CONVERT TO CHARACTER SET latin1;
SELECT CONVERT(a USING latin1), CAST(a AS CHAR(4) CHARACTER SET ascii) ...;
```

`SHOW CHARACTER SET`, `SHOW COLLATION`, `information_schema.CHARACTER_SETS /
COLLATIONS / COLUMNS`, `SHOW CREATE TABLE` and result-set metadata report them.

Issue: #33916. Related: #31271 (`DEFAULT CHARSET=latin1` is rejected), #29479 (charset epic,
which excluded latin1). This design supersedes the "latin1 is always rejected" and
"ascii stays disabled" rules of `CLAUDE_issue-29480-collation-metadata.md` for
**column data only**.

## Non-goals

- **Client connections.** `SET NAMES latin1 | ascii`, `character_set_client /
  connection / results = latin1 | ascii`, handshake collations 8 / 47 / 11 / 65
  and change-user stay rejected. Every connection is utf8mb4: queries arrive as
  UTF-8 and results leave as UTF-8. The wire contract stays with the C02
  connection-encoding plan (`CLAUDE_issue-29481-connection-encodings.md`).
- **Charset introducers** (`_latin1'...'`, `_ascii'...'`). They are about how a
  literal's bytes are read from the connection, so they follow connections.
- Other single-byte charsets (latin2, cp1251, …), GBK, strict utf8mb3.
- RuneX storage for latin1 / ascii `CHAR(N ≤ 4)` (separate branch). A latin1
  `CHAR(N)` is never a RuneX column; a fixed-width byte type is a possible later
  optimization.

## Decisions

### L1. Native single-byte storage (user decision)

A latin1 value is a byte string over the MySQL latin1 table. MySQL's latin1 is
Windows cp1252 with the five bytes cp1252 leaves undefined (`0x81 0x8D 0x8F 0x90
0x9D`) mapped to the C1 controls `U+0081 …`, so **every byte value is a valid
latin1 character** and latin1 → Unicode is total. Unicode → latin1 is partial: a
code point outside those 256 characters is unrepresentable.

An ascii value holds bytes `0x00–0x7F` only. Those bytes are also valid UTF-8 with
the same meaning, so ascii needs no transcoding, only repertoire checks.

The table and the weight tables below are generated from a real MySQL 8.4 server
(`mysql:8.4`), checked in as test data with the probe script, never typed from
memory.

### L2. Representation: same type ids, encoding from the collation identity

latin1 / ascii columns keep `T_char`, `T_varchar` and `T_text`. The collation
identity in `Type.Charset` (a persisted `uint8`, `pkg/common/collation`) names the
encoding, as it already names the collation for `utf8mb4_unicode_ci`.

New identities are appended (values are persisted; existing values never move):

| Identity | Value | Name |
|---|---|---|
| `ASCIIBinIdentity` | 6 (exists, not admitted today) | `ascii_bin` |
| `Latin1BinIdentity` | 13 | `latin1_bin` |
| `Latin1SwedishCIIdentity` | 14 | `latin1_swedish_ci` |
| `ASCIIGeneralCIIdentity` | 15 | `ascii_general_ci` |

`collation.Charset` gains `CharsetLatin1` (max 1 byte per character). The four
definitions are admitted for DDL (`ResolveDDLCharset`, `ResolveDDLCollation`,
`ResolveCharset` for CONVERT / CAST) but **not** for sessions
(`ResolveSession`, `IsProtocolAdmitted` stay false), which is how "columns only"
is enforced. `CollationVersion` is V1 for all four (real semantics, not the
legacy-revision aliases).

A single predicate in `types` answers "is this text stored as UTF-8?":
`Type.TextEncoding()` (UTF-8, latin1, ascii, binary). Code outside `types` /
`vector` asks it; it never switches on identities.

*Alternative rejected:* new type ids per charset (`T_latin1_char`, …). It would
make every miss a compile/typeswitch error, but multiplies char/varchar/text by
charsets, duplicates every string kernel registration, and still needs the same
transcoding edges. The decode-at-the-edge rule (L3) plus the encoding predicate
gives the same safety at the few places where bytes enter or leave execution.

### L3. Execution: native where bytes suffice, UTF-8 everywhere else

About 200 sites in string functions, regexp, JSON, fulltext and export decode
text as UTF-8 and only distinguish "text" from "binary"
(`types.StaticStringDomain`). Making each one latin1-aware is out of the
question. Instead, as for RuneX, the planner decides once per expression:

- **Native operations** take latin1 / ascii bytes directly:
  - comparisons `= <> < <= > >= <=> IN BETWEEN`, `LEAST / GREATEST`,
    `ISNULL / COALESCE / IF / CASE` pass-through, `MIN / MAX`, `COUNT(DISTINCT)`;
  - hashing, GROUP BY, DISTINCT, joins, ORDER BY, window partitions, shuffle;
  - `LENGTH`, `CHAR_LENGTH` (equal for single-byte), `HEX`, `CONCAT` and
    `SUBSTRING / LEFT / RIGHT` of same-charset arguments (byte = character);
  - index keys, primary keys, unique checks, zonemaps (L5).
- **Everything else** gets its latin1 argument wrapped, at bind time, in
  `CONVERT(arg USING utf8mb4)`. It is a total, cheap byte-table expansion. The
  function then runs its existing UTF-8 kernel and returns utf8mb4 text. ascii
  arguments are relabelled as utf8mb4 with no data change.

Function registration marks the native set (one flag per overload family). An
unmarked function never sees latin1 bytes. Execution-time code that reads
vectors without a bound expression (output, export, CDC, data branch, dump,
fulltext, index builders) goes through one helper,
`vector.TextUTF8View(vec)`, like `vector.RuneTextVector`.

### L4. Collation semantics

- `latin1_bin`, `ascii_bin`: compare bytes after removing trailing spaces (PAD
  SPACE); key = trimmed bytes. Byte order is the MySQL order.
- `ascii_general_ci`: fold `a–z` to `A–Z`, PAD SPACE.
- `latin1_swedish_ci`: MySQL's `sort_order_latin1` weight table (256 entries,
  from the oracle), PAD SPACE; key = weights of the trimmed bytes.

These are true case-insensitive semantics, like `utf8mb4_unicode_ci`. They are
not the legacy MO behaviour of `utf8mb4_general_ci`, which compares bytes for
`=` and `GROUP BY`. New domains `Latin1Bin`, `Latin1SwedishCI`, `ASCIIBin` and
`ASCIIGeneralCI` are added to `collation.Domain`. `Domain.Key` takes bytes in the
column's encoding (today it rejects non-UTF-8).

### L5. Pruning and indexes

- `_bin` collations: byte order is the collation order (after PAD SPACE trim,
  which the existing CHAR handling already covers). So zonemaps, bloom filters,
  runtime filters, prefix LIKE and byte-range statistics stay enabled.
- `_ci` collations: disabled exactly where `utf8mb4_unicode_ci` disables them.
  The ~95 `IsUnicodeCollation` call sites are first routed through one predicate,
  `types.CollationIsBytewise(charset)`, so the new collations do not add a second
  list.
- Secondary-index and PK keys use the collation key (`KeyFormatV1`) for `_ci`,
  and raw bytes for `_bin`.

### L6. Writing: UTF-8 in, latin1 stored

Values arrive as utf8mb4: literals, parameters, other columns, LOAD files (whose
charset is utf8mb4 unless `LOAD ... CHARACTER SET latin1 | ascii` says
otherwise). An assignment to a latin1 / ascii column converts:

- representable characters are mapped;
- unrepresentable ones are an error under strict `sql_mode`
  (`ER_TRUNCATED_WRONG_VALUE_FOR_FIELD` 1366, "Incorrect string value"). Without
  strict mode they become `'?'` with a warning, as MySQL does.

Width limits are in characters, so `VARCHAR(N)` latin1 holds N bytes.
`LOAD ... CHARACTER SET latin1` reads the file bytes as latin1 and stores them
unchanged. Defaults, generated columns and `CHECK` follow the same assignment.

### L7. Mixing charsets

MySQL coercibility applies: a column (implicit) beats a literal (coercible).

- **latin1 column vs utf8mb4 literal / parameter:** if the constant is
  representable, it is folded to a latin1 constant and the comparison is native,
  keeping index and zonemap use. If not, `=` is false and `<>` is true; ordering
  comparisons convert the column to utf8mb4.
- **latin1 column vs utf8mb4 column:** the latin1 side is converted to utf8mb4
  (the superset) and the utf8mb4 collation applies.
- **latin1 vs ascii column:** ascii is a subset, so the comparison runs in latin1.

Each rule is checked against the MySQL oracle before it is implemented;
differences are listed in the PR.

### L8. Output and export

Connections are utf8mb4, so a latin1 result column is converted to UTF-8 when the
row is written to the wire. Its metadata reports the utf8mb4 collation, as MySQL
does with `character_set_results = utf8mb4`, and `length` = declared characters ×
4. `SELECT ... INTO OUTFILE` and `mo-dump` write UTF-8 data. `SHOW CREATE TABLE` /
`mo-dump` DDL keep `CHARACTER SET latin1 COLLATE ...`, so a dump restores
byte-identical data.

### L9. Defaults (user decision)

`CHARACTER SET latin1` without `COLLATE` gives `latin1_bin`, and `ascii` gives
`ascii_bin`, at column, table and database level. **This differs from MySQL**,
whose defaults are `latin1_swedish_ci` and `ascii_general_ci`. A MySQL dump that
says only `DEFAULT CHARSET=latin1` loads with case-sensitive comparison. Dumps
that name `COLLATE latin1_swedish_ci` keep their behaviour. The release note says
so.

### L10. Upgrade

New identity values in the catalog cannot be read by older binaries. As for any
new persisted type metadata, upgrade is shutdown-only, with no downgrade once a
latin1 / ascii column exists. Tables created before this change are untouched.

## Plan

Each step is one PR with unit tests. BVT cases land with the step that makes
them pass.

1. **Oracle and codec.**
   - Probe script plus checked-in MySQL 8.4 data:
     - latin1 ↔ Unicode table;
     - `latin1_swedish_ci` and `ascii_general_ci` weights;
     - conversion results for unrepresentable characters (strict and
       non-strict);
     - L7 mixing results.
   - `encoding`: latin1 ↔ utf8mb4 conversion and latin1 / ascii validation.
2. **Catalog.**
   - Identities, charset, definitions, protocol ids.
   - Admission for DDL, CONVERT and CAST; sessions stay closed.
   - `SHOW` and `information_schema`.
   - `Type.TextEncoding()` and the `CollationIsBytewise` refactor.
   - DDL is still rejected until step 4.
3. **Collation domains.** Keys, comparators, `StringOrderCompare`, hashing,
   MIN/MAX and LIKE fold for the four collations, plus unit tests against the
   oracle.
4. **Write path and DDL.**
   - Assignment conversion (INSERT, UPDATE, REPLACE, LOAD, defaults, ALTER
     copy).
   - Admit column, table and database DDL.
   - `CONVERT TO CHARACTER SET` and `MODIFY`.
5. **Read path.**
   - Native function flags, the bind-time `CONVERT ... USING utf8mb4` edge and
     L7 folding.
   - Wire output, export and dump.
   - `TextUTF8View` consumers.
6. **Indexes and pruning.** PK, unique and secondary keys, fulltext (reads
   through UTF-8), zonemap and runtime filter enablement by L5.
7. **BVT and compatibility.**
   - `charset_collation/latin1_ascii.sql` covers DDL, DML, every comparison
     class, GROUP BY / ORDER BY / DISTINCT / joins under each collation, string
     functions, indexes, and `LOAD ... CHARACTER SET`.
   - `SHOW CREATE` and dump round-trip, plus strict and non-strict conversion
     errors.
   - Results are checked against MySQL where comparable.
   - The full BVT must pass unchanged.

## Risks

- **A UTF-8 consumer that receives latin1 bytes.** Because type ids are shared,
  a miss produces wrong text, not a type error. Mitigations:
  - the native-set flag defaults to "convert";
  - execution-time readers are found by grepping `StaticStringDomain` /
    `GetStringAt` uses on column vectors;
  - a debug-build assertion in `FunctionResult.validateText` rejects non-UTF-8
    output from a function not marked native;
  - the BVT runs every string function on latin1 columns holding bytes
    `0x80–0xFF`.
- **Comparison semantics vs MySQL** for mixed charsets (L7). Mitigation:
  oracle-driven tests, and differences documented.
- **Plan casts around keys** would lose index use, as happened with ENUM. EXPLAIN
  checks in step 6 confirm that `latin1_col = 'x'` stays a native comparison.
- **Default-collation difference (L9)** surprises users migrating from MySQL.
  Mitigation: documented, and `SHOW CREATE TABLE` always prints the collation
  explicitly.
