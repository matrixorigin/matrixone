# Native MySQL 8.0.45 Draft 4 JSON Schema Validator

- **Status**: Approved (rev 3) by maintainer `@XuPeng-SH` on PR #37081 ([review 6571052137](https://github.com/matrixorigin/matrixone/pull/37081#pullrequestreview-6571052137) at commit `f9366f0150`).
- **Owning Issues**: [#36458](https://github.com/matrixorigin/matrixone/issues/36458) (`severity/s0`), [#30779](https://github.com/matrixorigin/matrixone/issues/30779) (consolidated: `#30779`, `#30780`, `#30787`, `#30789`)
- **Target Branch**: `main` (base verified at `ea328e756f`; no `4.2-dev` backport in this series)
- **Behavioral Oracle**: Official Linux `x86_64` `MySQL 8.0.45` (`MySQL Community Server - GPL`, default strict `sql_mode`, `libstdc++` `std::regex`, RapidJSON Draft 4 validator)
- **Delivery Plan**: Single PR on `main` structured into 3 logical commits (Design + Phase 0 golden → Pure-Go `internal/jsonschema` engine + tests → MatrixOne adapter wiring + drop `xeipuuv/*` + UT/BVT/docs)

---

## 1. Classification & `G-FEATURE-DESIGN` Trigger

This work is a **major refactor and compatibility-contract replacement**, not an ordinary bug fix:
- **Size trigger**: > 500 non-generated production lines (replaces `github.com/xeipuuv/gojsonschema` and deletes `func_json_schema_ref.go` + adapter hacks in `func_builtin_json.go`).
- **Complexity triggers**:
  1. Replaces the JSON Schema validation engine across SQL execution and expression evaluation boundaries;
  2. Changes publicly visible SQL compatibility contracts (`JSON_SCHEMA_VALID`, `JSON_SCHEMA_VALIDATION_REPORT`) including behavior observed by persisted `CHECK` constraints and generated columns;
  3. Introduces a bounded stateful operator (`opBuiltInJsonSchema`) via `overload.newOp` (`scalarOp{Eval, Reset, Free, Retained}`).

---

## 2. Problem, Evidence & Violated Invariants

Today, `JSON_SCHEMA_VALID` (`function_id.go:647`, ID `460`) and `JSON_SCHEMA_VALIDATION_REPORT` (`function_id.go:648`, ID `461`) in `pkg/sql/plan/function/func_builtin_json.go:2312-2790` plus the 771-line `pkg/sql/plan/function/func_json_schema_ref.go` bridge MatrixOne's binary `bytejson.ByteJson` into unmaintained `github.com/xeipuuv/gojsonschema v1.2.0` (last commit Oct 2020) across three lossy translation layers (`ByteJson → MarshalJSON → encoding/json → normalize hacks → gojsonschema`, per-row `ByteJson → MarshalJSON → gojsonschema re-parse`, and `bestEffort*` error string scraping).

Five distinct open compatibility defects share this architectural root cause:

1. **`#36458` (`s0`)**: `gojsonschema`'s `utils.go:84` (`marshalWithoutNumber`) re-unmarshals numbers into `float64` for `enum` and `uniqueItems`, collapsing adjacent integers above `2^53` (`9007199254740992` vs `9007199254740993`), rejecting valid `{"enum":[9007199254740992,9007199254740993]}` compilation, and displaying rounded values in reports.
2. **`#30779` (numeric type & `multipleOf`)**: `gojsonschema` classifies `1.0` and `1e20` as `"integer"` via `big.Rat.IsInt()`, whereas MySQL 8.0.45 classifies only `Int64`/`Uint64` JSON tokens as `"integer"` (rejecting `DOUBLE` tokens). For `multipleOf`, live MySQL 8.0.45 uses exact integer modulo for integer pairs and RapidJSON's rounded-quotient epsilon tolerance for doubles (accepting `0.2, 0.3, 0.4, 1.1` for `multipleOf: 0.1`, unlike deprecated MySQL 8.3.0).
3. **`#30780` (malformed keyword values)**: `gojsonschema` aborts SQL queries with `ErrInvalidArg` on `{"type":"bogus"}`, `{"minimum":"x"}`, `{"required":"a"}`, `{"properties":[]}`, `{"maxLength":"x"}`, whereas MySQL 8.0.45 evaluates them without aborting (`type` becomes bitmask `0` returning `0`; other malformed keywords are ignored).
4. **`#30787` (lookahead regex)**: `gojsonschema` uses Go RE2 and aborts on valid `pattern`/`patternProperties` lookaheads (`(?=a)a`, `(?!a)z`).
5. **`#30789` (structured validation report)**: `bestEffort*` emits internal names (`array_min_items`, `unique`), SQL-style `$`/`$.a` document paths, and synthetic `#/type` schema paths instead of MySQL 8.0.45's RFC 6901 URI-fragment pointers (`#`, `#/a`, `#/properties/a`), canonical Draft 4 keywords, and MySQL `reason` template.

### 2.1 Alternatives Considered & Rejected

| Option | Verdict | Concrete Reason |
|---|---|---|
| External public fork `matrixorigin/gojsonschema` + `go.mod replace` | **Rejected** | Creates permanent public repo & cross-repo maintenance burden; Go `replace` does not propagate to downstream/sub-modules (`pkg/iceberg/adapter/iceberggo`); still cannot cleanly solve `#30779`/`#30780`/`#30787`/`#30789` or eliminate per-row `MarshalJSON → Unmarshal` overhead. |
| In-repo `./third_party/gojsonschema` + local `replace` | **Rejected** | Breaks `optools/images/Dockerfile:37-45` & `Dockerfile.ci:38-43` (which copy only `go.mod`/`go.sum` before `go mod download`) and breaks external module ZIP builds. |
| Internalize `gojsonschema v1.2.0` (`internal/gojsonschema`) | **Rejected as final state** | Would only fix `#36458` while leaving ~5,000 lines of dead code + 771 lines of `$ref` glue + all 4 `#30779` bugs unresolved. Since `#36458` is `main`-only (verified no `4.2-dev` backport required), going straight to the native engine avoids importing and deleting 5K lines of throwaway code. |
| Switch to `github.com/santhosh-tekuri/jsonschema/v6` | **Rejected** | Strictly enforces IETF specs (`1.0` = `integer`, compiles against Draft 4 meta-schema rejecting `#30780`, `-0.0 == 0`), forces `ByteJson → text → any` conversion, and its `Regexp.MatchString(string) bool` interface cannot propagate CN budget/timeout errors cleanly. |
| **Native MySQL 8.0.45 Draft 4 engine (`internal/jsonschema`)** | **Chosen** | Draft 4 is a small, frozen ~23-keyword spec. Directly traverses `ByteJson`, drops `xeipuuv/*` direct/indirect dependencies, solves `#36458` + `#30779`–`#30789` cleanly, and enforces first-class CN memory/CPU/cancellation budgets. |

### 2.2 Explicit Non-Goals

1. No `4.2-dev` backport (`main` only; `4.2-dev` does not even contain PR `#28085` or PR `#28161`).
2. No wiring of MySQL error `3934` (`ER_JSON_SCHEMA_VALIDATION_ERROR_WITH_DETAILED_REPORT`) into `CHECK` constraint execution (`pkg/common/moerr/mysql_error_define.go:1597` remains unwired; standard `CHECK` boolean evaluation and its upgrade compatibility are covered in Section 7).
3. No external `$ref` loading (HTTP, `file://`, relative paths, anchors `#foo`, or external `id`/`$id` bases with string `$ref` remain `ErrNotSupported`).
4. No Draft 6/7/2019-09/2020-12 validation keywords (`const`, `if`/`then`/`else`, numeric `exclusiveMinimum`, `format` assertions, boolean root schemas) and no OpenAPI/Swagger dialect switching.
5. No change to `ByteJson`'s on-disk/in-memory lexicographical object-key layout.

---

## 3. Phase 0 Empirical Baseline (Linux `x86_64` `MySQL 8.0.45`)

Before finalizing any semantic rule, **247 SQL probes** (236 scalar/text cases + 10 `JSON` table column rows + 1 dynamic-schema `NULL` row) were executed against an isolated official `public.ecr.aws/docker/library/mysql:8.0.45` container (`Linux`, `x86_64`, `MySQL Community Server - GPL`, `sql_mode = ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION`), committed verbatim at `pkg/sql/plan/function/internal/jsonschema/testdata/mysql8045_phase0_golden.json`. Key measured ground truths:

1. **Numeric equality & `-0.0`**:
   - `9007199254740992 != 9007199254740993`, `MinInt64 != MinInt64+1`, `MaxUint64 != MaxUint64-1`; integers `> MaxUint64` overflow into `float64` (`[18446744073709551616, 18446744073709551617]` returns `0`, while `[18446744073709551615, 18446744073709551616]` returns `1`).
   - Exact-integer `DOUBLE` values equal their exact 64-bit integer counterparts in both text and `JSON` columns (`36028797018963968` == `36028797018963968.0`, even when serialized as `3.602879701896397e16`; `1152921504606846976` == `1152921504606846976.0` != `1152921504606847000`).
   - Integer `-0` parses as `INTEGER(0)` and equals `0` (`enum:[0]` vs `-0` → `1`; `uniqueItems` `[0,-0]` → `0`).
   - **`DOUBLE(-0.0)` and `-0e0` do NOT equal `0` or `0.0`** in both text and `JSON` columns (`enum:[0]` vs `-0.0` → `0`; `enum:[-0.0]` vs `0.0` → `0`; `uniqueItems` `[0,-0.0]` → `1`; `uniqueItems` `[0.0,-0.0]` → `1`).
2. **Type, bounds, `multipleOf` & `DECIMAL`**:
   - `{"type":"integer"}` rejects `1.0`, `0.0`, `-0.0`, `1e20`, `1e0`, `18446744073709551616` (`0`), accepts `MaxUint64` and `MinInt64` (`1`).
   - Direct SQL `DECIMAL` arguments fail at bind time with `ERROR 3146`; `CAST(CAST(1.0 AS DECIMAL(5,1)) AS JSON)` fails `integer` (`0`) and passes `number` (`1`); `CAST(CAST(1 AS DECIMAL(5,0)) AS JSON)` passes `integer` (`1`).
   - Bounds: integer-vs-integer is exact (`{"maximum":9007199254740992}` rejects `9007199254740993`), while any `DOUBLE` participant uses lossy `double` comparison (`{"maximum":9007199254740992.0}` accepts `9007199254740993`, and `{"minimum":9007199254740993}` accepts `9007199254740992.0`).
   - `multipleOf`: `0.1` accepts `0.2, 0.3, 0.4, 1.1, -0.3` and rejects `0.15`; `2` rejects `9007199254740993` while `2.0` accepts `9007199254740993`; `1e-308` on `1e308` rejects (`0`), `1e308` on `1e-308` accepts (`1`); `<= 0` or non-numeric is ignored.
3. **Counts, keywords & `$ref`**:
   - `minLength`/`minItems`/`minProperties` enforce 64-bit `uint64` (`size_t`) limits (`4294967296`, `2^63`, `MaxUint64` all reject short inputs); negatives/floats/strings are ignored.
   - `{"required":["a"],"additionalProperties":false}` accepts `{"a":1}`; property-array `dependencies` keys also exempt `additionalProperties:false`, whereas schema-dependency inner `properties` do not.
   - `{"type":"bogus"}`, `[]`, `123`, `null`, `[123]`, `"INTEGER"` reject all (`type`); `{"type":["integer","bogus"]}` accepts `1` and rejects `"x"`. `{"enum":[]}`, `{"allOf":[]}`, `{"properties":{"x":1}}` return `1`; `{"not":123}` returns `0` (`not`).
   - `$ref` shared DAG (`a`/`b` → `#/definitions/id`) and chained `$ref` (`a → b`) report the final target definition pointer (`#/definitions/id`, `#/definitions/b`).
4. **Report pointers & evaluation order**:
   - `uniqueItems` reports the duplicate element's document pointer (`#/tags/2`, `#/2`) and the array's schema pointer (`#/properties/tags`, `#`).
   - `allOf`, `anyOf`, `oneOf`, `not`, `dependencies` (both property and schema forms) report the parent schema & document pointers (`#`, `#`).
   - URI-fragment encoding escapes `~`→`~0`, `/`→`~1`, `%`→`%25`, space→`%20`, UTF-8 bytes (`中文`→`%E4%B8%AD%E6%96%87`), empty key `""`→`#/`.
   - Exact evaluation order (all verified against Phase 0 probes, including `order_items_vs_unique_interleaved`):
     - **Scalars**: `type` → `minimum`/`maximum` (or `minLength`/`maxLength`) → `multipleOf`/`pattern` → `enum` → combinators (`allOf`/`anyOf`/`oneOf`/`not`).
     - **Arrays**: `type` (before entering container) → **per-element interleaved** (for each element `i`: validate `items`/`additionalItems`, then immediately check `uniqueItems` for element `i` before moving to `i+1`; e.g., `{"items":{"type":"integer"},"uniqueItems":true}` on `[1,1,"x"]` reports `uniqueItems` at `#/1`) → `minItems` → `maxItems` → `enum` → combinators.
     - **Objects**: `type` (before entering container) → per-property (`properties`/`patternProperties`/`additionalProperties`) → `required` → `minProperties` → `maxProperties` → `dependencies` → `enum` → combinators.
   - `patternProperties` report location: under Q-Boundary (standard Draft 4 without RapidJSON's OR-fallback), a failing `patternProperties` subschema still reports `schema-location: "#"`, `document-location: "#/<key>"`, `schema-failed-keyword: "patternProperties"` (matching Phase 0 `patprop_overlap_prop_fail` and `patprop_two_patterns_fail_2nd`).
5. **Linux `libstdc++` `std::regex(ECMAScript)` measured table**:
   - Supported & matching: lookaheads `(?=a)a`, `(?!z)z`, `^(?!a)z$`, backreferences `(a)\1`, large quantifiers `a{1001}`, POSIX `[[:alpha:]]`, `\u0041`, `[\b]`, `[^]` (matches `\n`), `[]` (matches nothing).
   - `\s` matches `\v` (`\u000b`) and rejects NBSP (`\u00a0`); `.` rejects `\r`, `\n`, `\u2028`.
   - Identity escapes in `libstdc++`: `\a`→`'a'`, `\e`→`'e'`, `\A`→`'A'`, `\Z`→`'Z'`, `\cA`→`A` (the unanchored Phase 0 probe matches the final `A` of `cA`, confirmed with anchored Linux `std::regex` probes); `[a-z-[aeiou]]` parses as class `[a-z-[aeiou]` + literal `]` (NOT `.NET` subtraction).
   - Syntax errors (silently ignored → `1`; in `patternProperties`, key never matches): `(?<=a)b`, `(?<!a)b`, `(?<n>a)`, `(?i)a`, `(?>a)`, `(?P<n>a)`, `{foo}`, `a{,2}`, `\p{L}`, `[`.
6. **Additional intentional deviation recorded**: When a constant schema is syntactically invalid JSON or non-object and every document row is `NULL`, MySQL 8.0.45 errors during `fix_fields` (`ERROR 3141`/`3853`), whereas MatrixOne preserves its existing `hasEvaluableJsonSchemaDoc` NULL short-circuit contract (returning `NULL`).

---

## 4. Design Decisions (D1–D8 & Quirk Boundary)

| ID | Decision | Contract |
|---|---|---|
| **D1** | Non-object subschemas | Match MySQL 8.0.45: non-object subschemas compile as `typeless` (matches all; `{"not":123}` rejects all with `not`). Root schema must still be a JSON object. Update `TestJsonSchemaScalarPropertyValuesReturnSchemaError`. |
| **D2** | Empty / non-array combinators | Match MySQL 8.0.45: silently ignored (`allOf`/`anyOf`/`oneOf` with non-array or empty array). Full-tree scan still rejects external `$ref` inside them. Update the 4 old subtests in `func_json_valid_test.go`. |
| **D3** | Regex errors vs resource errors | Silently ignore ONLY patterns that are genuine syntax errors in Linux MySQL 8.0.45 `std::regex` (`patternProperties` invalid key = never matches). Patterns valid in Linux `std::regex` that MO cannot support, or any CN memory/CPU/timeout/cancellation error, MUST fail fast with a scrubbed SQL error (never silently pass). Update NULL-doc short-circuit UTs to use truly invalid schema (`{` / `true` / external `$ref`). |
| **D4** | Report UT & BVT refresh (`#30789`) | Refresh all 4 report UTs in `func_json_valid_test.go` and all 10 report goldens in `func_json_schema.result` directly from Phase 0 MySQL 8.0.45 goldens. Valid reports remain `{"valid": true}`. |
| **D5** | Bounded 1-entry operator cache | Register both functions via `overload.newOp` (`scalarOp{Eval, Reset, Free, Retained}`) in `list_builtIn.go:1307-1334`. Enable **constant-schema-only** 1-entry caching initially (`schemaIsConst && len(raw) <= 1 MiB && len(raw)+compiled.EstimatedBytes() <= 4 MiB`); if exceeded, fall back cleanly to per-batch compile without caching. Defer dynamic-column caching until benchmarked. Always verify `(cachedIsStr == schemaIsStr && bytes.Equal(cachedRaw, schemaBytes))` across batches; never cache compile errors. |
| **D6** | Regex dialect | Align with measured **Linux `x86_64` MySQL 8.0.45 (`libstdc++` `std::regex(ECMAScript)`)** via a dedicated parser + AST translator (Section 5.5). Reject `.NET` extensions, lookbehind, and named groups as syntax errors (ignored per D3). Document Unicode code-point matching vs `std::basic_regex<char>` UTF-8 byte matching as an intentional deviation. |
| **D7** | Non-string & broken `$ref` | **Preserve MatrixOne's existing safety contract & BVT** (`func_json_schema_ref.go:375-380`, `func_json_valid_test.go:1407`, `func_json_schema.result:267-269`): external `$ref` AND empty string `""` → **`ErrNotSupported`**; invalid pointer syntax, missing local target, cycle, depth > 100, expansion work > 65,536 → `ErrInvalidArg`; non-string `$ref` ignored while keeping sibling keywords active. Document these differences from RapidJSON's silent `typeless` fallback as intentional security/safety deviations. |
| **D8** | Persisted expressions (`CHECK` / generated columns) | Document upgrade impact and verification/rebuild steps for `v4.2.9` persisted `CHECK` constraints, `STORED`/`VIRTUAL` generated columns, and indexes on generated columns (Section 7). Add `v4.2.9`-style persisted fixture tests and `CHECK`/generated-column BVT. No mixed-version CN RPC gates (per `upgrade-compatibility.md`). |
| **Q-Boundary** | RapidJSON historical quirks | **Replicate**: `DOUBLE(-0.0) != 0`/`0.0`, `integer` token check, lossy `DOUBLE` bounds & `multipleOf` epsilon, 64-bit `uint64` counts, `required`/property-`dependencies` exemption from `additionalProperties:false`, exact report pointers & evaluation order. **Do NOT replicate** (implement clean Draft 4 & document in `docs/cn/mysql-compatibility-exceptions.md`): ① `required` waived by non-empty string `default`; ② `patternProperties` + schema `additionalProperties` OR-fallback; ③ `items:[]` + `additionalItems:false` allowing `[1]`; ④ `swagger:"2.0"`/`openapi:"3.0.0"` dialect switching. |

---

## 5. System Architecture, Ownership & Detailed Contracts

### 5.1 Package & Layer Boundaries

```text
Layer 1: SQL Registry (pkg/sql/plan/function/list_builtIn.go:1307-1334)
  - JSON_SCHEMA_VALID (460), JSON_SCHEMA_VALID_REPORT (461), 4 overloads each
  - Switch scalarOverload -> overload{newOp: newOpBuiltInJsonSchemaValid / Report}
  - Function IDs, overload ordinals, types, pureValueFoldableFunctions, MORPCVersion129 unchanged
        │ (each expression executor owns an exclusive opBuiltInJsonSchema instance)
        ▼
Layer 2: Execution & Resource Adapter (pkg/sql/plan/function/)
  - func_builtin_json.go (thinned): stateless wrappers JsonSchemaValid / JsonSchemaValidationReport
  - func_json_schema_adapter.go (NEW):
      1. Binary entry guard: len(raw)>0 -> DecodeJson -> ValidateStoredJSONDocument(bj)
      2. byteJsonValue: transient read-only Value view over ByteJson
      3. jsonSchemaRegexFactory: std::regex AST translator + Tier-1 stdlib regexp
         + Tier-2 per-batch ephemeral internal/regexp2 with isolated CN/batch budgets
      4. opBuiltInJsonSchema: bounded 1-entry const-schema cache + Reset/Free/RetainedBytes
        │ (zero CGo imports across this boundary)
        ▼
Layer 3: Pure-Go Draft 4 Engine (pkg/sql/plan/function/internal/jsonschema/)
  - Verified zero direct/transitive CGo deps (imports only stdlib + pkg/common/moerr)
  - value.go, pointer.go, ref.go, schema.go, validate.go, report.go, regex_ecma.go
```

### 5.2 Input Validation & Memory Ownership Invariants

1. **Binary `T_json` guard (closes B1)**:
   - `T_json` schemas and documents MUST pass:
     ```go
     if len(raw) == 0 { return invalidError }
     bj := types.DecodeJson(raw)
     if err := bytejson.ValidateStoredJSONDocument(bj); err != nil {
         return jsonSchemaParseError(ctx, fnName, err, invalidReason)
     }
     ```
   - `ValidateStoredJSONDocument` (`pkg/container/bytejson/stored_validation.go:31`) enforces structural bounds, depth `<= 100`, finite floats, canonical non-overlapping ranges, strictly ascending unique object keys, and valid UTF-8 in **one bounded traversal** — making `ObjectLookup` binary search and O(K) sorted-key equality sound without a second depth walk.
   - `VARCHAR` inputs use `types.ParseSliceToByteJsonWithDepthLimit(raw, bytejson.JSONDocumentMaxNestingDepth)`.
2. **Zero dangling references into batch vectors**:
   - `types.DecodeJson` aliases `ivecs[0]`/`ivecs[1]` memory (`bj.Data = buf[1:]`). Therefore `byteJsonValue` is strictly transient during `Compile()` and single-row `Validate()`.
   - `Compile()` deep-copies all retained data: `enum` entries materialize into self-owned `ownedValue` trees; all retained strings (keys, pointers, `required`, `dependencies`, regex source strings cloned via `strings.Clone` before `regexp.Compile`) are independently owned.
   - `ValidationError` never holds slices of input documents or reusable `docPath` stacks. Matchers and closures never capture `ctx` or `proc`.
3. **Special scalar mapping**:
   - `TpCodeDate`/`Time`/`Datetime`: `string(bj.GetString())` (direct unquoted visible text).
   - `TpCodeOpaque`/`Bit`/`Blob`: explicit conversion matching `MarshalJSON` visible text (preserving 76-col `\n`-wrapped MySQL opaque text length in `func_json_string_consumers.sql:88`, legacy blob/bit base64); returns error on malformed encoding and charges conversion allocation against validation budget.
   - `TpCodeDecimal`: dedicated helper implementing the exact classification rule of `bytejson.parseNumberWithContext` (`ContainsAny("Ee.")` → `ParseFloat`; else `ParseInt` → `ParseUint` → `ParseFloat`; non-finite overflow → invalid document/schema error).
4. **`Value` interface contract**:
   - `ObjectLookup(key []byte) (Value, bool)` distinguishes missing key (`false`) from JSON `null` (`KindNull, true`).
   - All `Value` implementations guarantee lexicographically sorted unique object keys.

### 5.3 Four-Path Numeric Contract (closes B2)

1. **`matchesSchemaType(v, typeMask)`**: `KindInt64`/`KindUint64` match `integer|number`; `KindFloat64` matches `number` only. If `"type"` is present, start mask at `0` and OR valid string tokens (`"null"`, `"boolean"`, `"object"`, `"array"`, `"number"`, `"string"`, `"integer"`).
2. **`canonicalNumberKey(v)` & `valuesEqual(a, b)` (`#36458`)**:
   - `KindInt64`: negative → `(tagNegInt, uint64(i))`; non-negative → `(tagPosInt, uint64(i))`.
   - `KindUint64`: `(tagPosInt, u)`.
   - `KindFloat64`:
     - If `f == 0 && math.Signbit(f)` (`-0.0`) → `(tagNegZero, 0)` (distinct from `0` and `0.0`, matching Phase 0 MySQL 8.0.45!).
     - Else if `f == 0` → `(tagPosInt, 0)`.
     - Else if `f < 0 && f >= -9223372036854775808.0 && math.Trunc(f) == f` → `(tagNegInt, uint64(int64(f)))`.
     - Else if `f > 0 && f < 18446744073709551616.0 && math.Trunc(f) == f` → `(tagPosInt, uint64(f))`.
     - Else → `(tagFloat, math.Float64bits(f))`.
   - Bucket lookups (`map[uint64][]int`) ALWAYS verify matches with recursive `valuesEqual(a, b)`. Object hashes use asymmetric additive combination `sum += mix64(hashStr(k) ^ rotl(hashVal(v), 17))`.
3. **`compareBound(doc, bound)`**:
   - Both integer (`Int64`/`Uint64`): exact signed/unsigned comparison.
   - Either side `KindFloat64`: compare `doc.AsFloat64()` vs `bound.AsFloat64()` (matching Phase 0 MySQL 8.0.45).
4. **`isMultipleOf(doc, divisor)`**:
   - Divisor `<= 0` or non-numeric ignored at compile time.
   - Both integer: unsigned magnitude modulo (`mag := uint64(i); if i < 0 { mag = ^mag + 1 }; mag % div == 0`, safe for `math.MinInt64`).
   - Either side `KindFloat64`: exact MySQL 8.0.45 (`schema.h:1642-1655`) `CheckDoubleMultipleOf` quotient-error check:
     ```go
     q := math.Abs(docFloat) / math.Abs(divFloat)
     if math.IsInf(q, 0) || math.IsNaN(q) {
         return false
     }
     rounded := math.Floor(q + 0.5)
     diff := math.Abs(rounded - q)
     // 0x1p-52 = DBL_EPSILON; 0x1p-1022 = DBL_MIN (smallest normal positive float64, NOT math.SmallestNonzeroFloat64)
     return diff <= (q+rounded)*0x1p-52 || diff < 0x1p-1022
     ```
     (Verified against all Phase 0 `multipleOf` cases: `0.2, 0.3, 0.4, 1.1, -0.3, 0.15, 2.0` on `2^53+1`, `1e308/1e-308`, `1e-308/1e308`.)

### 5.4 Four Independent Resource Budgets (closes B4, Opus R3, Astra R2)

Because `colexec` currently ignores `RetainedBytes()` (`evalExpression.go:3936`, `evalExpressionReset.go:102`, `function.go:1034`), every resource bound is self-enforced prior to allocation:

| Budget | Limit | Enforcement & Over-limit Behavior |
|---|---|---|
| **1. Compile Budget** | Raw schema ≤ `16 MiB`; nesting depth ≤ `100`; compiled nodes ≤ `65,536`; `$ref` expansion depth ≤ `100` & reachable expansion edges ≤ `65,536`; total `EstimatedBytes()` (nodes + strings + `ownedValue` `enum` + regex tables) ≤ `16 MiB`; max compiled regexes per schema ≤ `1,024` | Checked incrementally before allocating. Exceeding returns `moerr.NewInvalidArg` (never silent valid/invalid). |
| **2. Cache Admission Budget** | 1-entry **constant schema** cache: `len(raw) <= 1 MiB` AND `len(raw) + compiled.EstimatedBytes() <= 4 MiB` (total cache residency ≤ `4 MiB`) | Exceeding admission skips cache storage and falls back to per-batch compile. `Reset()`/`Free()` idempotently clear cache. |
| **3. Validation Work & Memory Budget** | **Node visits per doc**: `max(1<<20, 16 * docBytes)` (scales linearly with document size so legitimate >1M-element arrays succeed while combinatorial explosion is bounded); **per-doc aux memory** (`uniqueItems` hash table + special-scalar visible-text scratch): ≤ `16 MiB`; **per-doc equality/collision comparisons**: ≤ `max(1<<20, 16 * docBytes)`; **per-row Tier-2 regex work** (row-scoped, independent of batch chunking!): max `64` Tier-2 evaluations per document row, max `1s` per match, max `2s` cumulative Tier-2 time per row | Exceeding returns explicit `moerr.NewInvalidArg` / `moerr.NewInternalError` (never silent pass/fail). |
| **4. Cancellation (`ctx.Err()`)** | Checked before & after `ParseSliceToByteJsonWithDepthLimit` (enforcing `16 MiB` raw input cap prior to parse), on every compile pass, every array/object/combinator loop step (stride 64), `uniqueItems`/equality loops, and before every regex match | Immediately returns `ctx.Err()`. |

### 5.5 Two-Tier Translated Regex Architecture (closes B3 & D3/D6)

No raw pattern string is ever passed directly to Go RE2 or `internal/regexp2`. Tier 1 checks cancellation before and after a Go regexp match. A single match can run past the query deadline. The Tier 2 time limits do not apply to Tier 1.

1. **Frontend parser & AST translator (`internal/jsonschema/regex_ecma.go`)**:
   - Enforces `len(pat) <= 1 MiB` and source-level quantifier repetition cap (`{m,n}` bounded without expanding; does NOT call ICU's `validateRegexp2SourceRepeatBounds`).
   - Parses the measured Linux `libstdc++` `std::regex(ECMAScript)` grammar into an AST:
     - **Syntax errors** (`(?<=`, `(?<!`, `(?<n>`, `(?i)`, `(?>`, `(?P<n>`, `{foo}`, `a{,2}`, `\p{`, unclosed `[`/`(`, dangling `*`/`+`/`?`, etc.) → classified as `SyntaxInvalid` → ignored per D3 (`patternProperties` key = never matches).
     - **Valid linear subset** (no lookaheads `(?=)`/`(?!)`, no backreferences `\1`–`\9`, nested repeat product within RE2 limit `<= 1000` on each path) → **Tier 1**: translated to semantically equivalent Go RE2 source:
       - `.` → `[^\r\n\x{2028}\x{2029}]`
       - `\s` → `[\t\n\v\f\r ]` (matches `\v`, excludes NBSP, matching Phase 0!)
       - `\S` → `[^\t\n\v\f\r ]`
       - `\uXXXX` → `\x{XXXX}`, `[\b]` → `[\x08]`, `[^]` → `(?s:.)`, `[]` → `[^\s\S]`
       - Identity escapes (`\a`, `\e`, `\A`, `\Z`, `\cA` → literal `a`, `e`, `A`, `Z`, `A`) emitted as escaped/literal characters
       - Resolve POSIX classes in the parser using the Linux `libstdc++` ASCII class names and case folding, including `d`, `w` and `s`. Emit the same ranges for both tiers. Unknown names such as `word` and `ascii` are syntax errors under D3.
       - `[a-z-[aeiou]]` emitted with escaped `-` / `]` preserving `libstdc++` semantics (never `.NET` subtraction!)
       - Pattern string cloned (`strings.Clone`) before `regexp.Compile`; immutable `*regexp.Regexp` cached in `*CompiledSchema`.
     - **Valid backtracking subset** (lookaheads `(?=)`/`(?!)`, backreferences `\1`–`\9`, or repeat products `> 1000` within budget) → **Tier 2**: translated to canonical `internal/regexp2` source (eliminating all `.NET`-only escapes, class subtraction, and `\s`/`.`/`\c` differences):
       - Test capture participation inside the translated backreference atom. For example, `^(a)?b\1$` rejects `b`, while `^(a*)b\1$` accepts it because the capture matched an empty string. The condition is generated internally and cannot be supplied as source syntax.
       - **Isolated CN budget counter**. JSON Schema reserves compilation and evaluation memory against `jsonSchemaRegexp2ActiveBytes` (32 MiB CN-wide). ICU keeps its own `acquireRegexp2SubjectBudget(0, compileBudget)` reservation for initial and per-subject compilation. Both paths reserve before calling `parseRegexp2Expression` and release on failure or at the end of their respective lifetimes.
       - Compile time: validates syntax + `validateRegexp2CodeBudget` against `jsonSchemaRegexp2ActiveBytes` (releasing compile budget immediately) and stores ONLY `(translated string, estimatedBytes int)` in `*CompiledSchema` — **NO `*regexp2.Regexp` cached across batches** (eliminating `putRunner` subject retention across batches!).
       - Batch execution (`evalFn` scope): a batch-local `regexBatchCache` (total live residency capped at `8 MiB` across all entries in one `evalFn` call, including dynamic schemas) compiles each needed Tier-2 pattern at most once per `evalFn` call. For each cached entry, `compileBytes + peakRunnerAndSubjectBytes` stays **continuously charged** to `jsonSchemaRegexp2ActiveBytes` and `regexBatchCache.liveBytes` for the **entire lifetime** of the entry (never refunded while the `*regexp2.Regexp` and its `r.runtext`/`runner` remain live in `regexBatchCache`). If adding/growing an entry would exceed `8 MiB`, oldest entries are evicted and their charged bytes immediately refunded first; `defer batchCache.Close()` drops all entries and refunds 100% of charged bytes on `evalFn` exit. Per-match subject size (`<= 1 MiB`), per-match eval budget (`<= 8 MiB`), per-match timeout (`1s`), and **per-row** Tier-2 limits (`<= 64` evals, `<= 2s` cumulative time) are enforced; BOTH compile-time (`parser.go:64-66`) and runtime (`runner.go:1572`) errors are scrubbed so user patterns/subjects never leak.
       - Any `goleak` test calls `regexp2.StopTimeoutClock()` (`fastclock.go:68-73`).
     - **Valid in Linux `std::regex` but unsupported by MO** → returns explicit `ErrNotSupported` (never silently ignored).

---

## 6. File Change Map & Test Migration

| File | Action | Details |
|---|---|---|
| `docs/design/20261230-mysql-draft4-json-schema-validator.md` | **Create** | This design document. |
| `docs/cn/mysql-compatibility-exceptions.md` | **Modify** | Document intentional deviations (string key-order/dup-keys, upfront JSON parse, Unicode code-point regex, `$ref` safety errors D7, 4 un-replicated RapidJSON quirks). |
| `pkg/sql/plan/function/internal/jsonschema/{value,pointer,ref,schema,validate,report,regex_ecma}.go` | **Create** | Pure-Go Draft 4 engine + `std::regex` AST translator. Zero `errors.New`/`fmt.Errorf`. |
| `pkg/sql/plan/function/internal/jsonschema/{jsonschema,ref,regex_ecma,mysql8045_golden}_test.go` + `testdata/` | **Create** | Pure-Go UTs, fixed-commit `json-schema-org/JSON-Schema-Test-Suite` Draft 4 tests (with explicit deviation table & license attribution), Phase 0 MySQL 8.0.45 golden test suite, fuzzers (`FuzzValidate`, `FuzzRegexTranslate`), benchmarks. |
| `pkg/sql/plan/function/func_json_schema_adapter.go` | **Create** | `ValidateStoredJSONDocument` guard, `byteJsonValue`, `jsonSchemaRegexFactory` + batch-local Tier-2 cache, bounded `opBuiltInJsonSchema`. |
| `pkg/sql/plan/function/func_json_schema_ref.go` | **Delete** | Replaced by `internal/jsonschema/{ref,pointer}.go`. |
| `pkg/sql/plan/function/func_builtin_json.go` | **Modify** | Remove `gojsonschema` import, `compileMySQLDraft4Schema`, `normalizeMySQLDraft4Schema*`, `doJsonSchemaValidateCached`, `bestEffort*`; keep thin wrappers delegating to `opBuiltInJsonSchema`. |
| `pkg/sql/plan/function/regexp_icu.go` | **Modify** | Share option-aware parsing, program checks and compilation. Keep ICU admission and release in `regexp2PrepareExpression`. |
| `pkg/sql/plan/function/list_builtIn.go` (`:1307-1334`) | **Modify** | Switch the 4 overloads × 2 functions from `scalarOverload` to `overload{newOp: newOpBuiltInJsonSchemaValid / Report}`. |
| `pkg/sql/plan/function/func_json_valid_test.go` | **Modify** | Remove `gojsonschema` import; migrate ALL `gojsonschema`-dependent tests preserving every distinct assertion; update D1–D4 expectations; add source-byte mutation (anti-UAF), artificial hash collision, budget exhaustion, `ValidateStoredJSONDocument` malformed-binary, executor `Reset`/`Free`/prepared re-exec, and `goleak` tests. |
| `test/distributed/cases/function/func_json_schema.{test,result}` | **Modify** | Refresh 10 report goldens + add `#36458`, `#30779`, `#30780`, `#30787`, `#30789`, CTAS, `CHECK`, and generated column regressions. |
| `go.mod`, `go.sum` | **Modify** | `go mod tidy` removes `xeipuuv/gojsonschema`, `xeipuuv/gojsonreference`, `xeipuuv/gojsonpointer` from build graph; verify `go mod why -m` + root and `pkg/iceberg/adapter/iceberggo` `go mod tidy -diff` (note: `getsentry/sentry-go` may keep `/go.mod` metadata hash in `go.sum`, so acceptance uses `go mod why -m` + `go mod tidy -diff`). |

---

## 7. Upgrade & Persisted-Expression Compatibility (closes B5 / D8)

Released MatrixOne `v4.2.9` already ships `JSON_SCHEMA_VALID` and `JSON_SCHEMA_VALIDATION_REPORT` (`functionId` 460/461, overload ordinals 0–3), which can appear in persisted DDL:
- `CHECK (JSON_SCHEMA_VALID(...))` constraints (`build_ddl.go:2124,5398`)
- `STORED` / `VIRTUAL` generated columns and secondary indexes on them (`build_util.go:465,1600,1904`)
- Views (`CREATE VIEW ... AS SELECT JSON_SCHEMA_VALID(...)`)

**Impact of aligning with MySQL 8.0.45**:
1. **Wire/Catalog compatibility**: Function IDs (`460`/`461`), overload IDs (`0..3`), argument/return types, and `MORPCVersion129` opaque-text fences are **100% unchanged**; all persisted plans/catalog definitions remain decodable.
2. **Semantic change on existing data**:
   - A persisted `CHECK` can silently admit previously rejected writes. For example, the new grammar ignores the invalid `pattern` in `{"pattern":"(?i)^[a-z]+$"}`, so the JSON string `"1"` now passes. Other schema keywords still apply.
   - Rows containing `1.0` previously admitted under `CHECK(JSON_SCHEMA_VALID('{"type":"integer"}', col))` will fail future `UPDATE`s that re-evaluate `CHECK`;
   - The DML planner materializes both `STORED` and stable `VIRTUAL` generated columns on write. Old flags, reports and their indexes retain legacy results. Direct calls and views evaluate the new semantics immediately.
3. **Migration & Recovery Contract**:
   - Before upgrading, inspect schemas in constraints, generated columns and views for incompatible `pattern` values and `patternProperties` keys. Rewrite them and test positive and negative examples on both versions. A scan for invalid rows cannot identify a pattern that now accepts every string. See the [upgrade examples](../cn/mysql-compatibility-exceptions.md).
   - For newly rejected values, audit existing rows on the candidate with `SELECT pk FROM t WHERE NOT JSON_SCHEMA_VALID(...)`. Repair constraint violations and reassign source columns to recompute generated values before rebuilding any affected indexes.
   - Pre-upgrade stopped backup remains the rollback path if legacy `gojsonschema` semantics are required (restoring it discards post-upgrade writes).
   - No per-feature `MORPCVersion` gate is added (per `upgrade-compatibility.md`: CN/TN/LogService upgrade together after shutdown).
4. **Stopped upgrade verification**. Run `python3 test/manual/issue36458/json_schema_upgrade.py seed --port PORT` on an isolated service built from the published predecessor tag. Stop the service cleanly, start the candidate on the same storage and run the script with `verify`. Record both binary revisions. Seeding on pre-change `main` only tests development snapshots.

   The fixture passed from `v4.2.9` (`6c05e42f9f660a207077b050b8ec285ccf3f8103`, catalog `4.0.6` offset 5) to `c571e4b069a60626592443ab510aff14de00d85a` (catalog `4.0.10` offset 3). Both catalogs reached ready state.

   - For rows 1–3, the stored and virtual flags stayed `(1, 1, 1)` while direct calls and the view returned `(0, 0, 1)`. The saved and freshly evaluated reports matched their respective flags.
   - The same `INSERT` of the JSON string `"1"` failed with a `letters_guard` violation on `v4.2.9` and succeeded after upgrade. The original `(?i)^[a-z]+$` then accepted both `"Abc"` and `"1"`. The ASCII rewrite `^[A-Za-z]+$` accepted only `"Abc"`.
   - The existing integer `CHECK` rejected both an insert and an update with `1.0`. A valid guard allowed row 4, whose enum comparison produced 0.
   - Forced index scans matched the saved flags before and after recomputation and after rebuilding the index. A second candidate start on the same storage confirmed `(0, 0, 1, 0)` for all four rows, including the view and index lookups.

---

## 8. Measurable Verification & Acceptance Gates

1. **Pure-Go engine tests (no CGo)**:
   - `GOWORK=off go test -v -count=1 ./pkg/sql/plan/function/internal/jsonschema/...`
   - Must pass: all 247 committed Phase 0 MySQL 8.0.45 golden probes (`testdata/mysql8045_phase0_golden.json`, minus documented intentional deviations), fixed-commit `json-schema-org/JSON-Schema-Test-Suite` Draft 4 (minus explicit MySQL deviation list), and separate fuzz targets (`go test -fuzz=^FuzzValidate$ -fuzztime=30s` and `go test -fuzz=^FuzzRegexTranslate$ -fuzztime=30s`).
2. **CGo + Race tests** (Go Race Detector requires CGo):
   - `.agents/skills/mo-dev/scripts/mo-cgo-test -race -count=1 -timeout=180s ./pkg/sql/plan/function ./pkg/sql/compile ./pkg/container/bytejson`
   - Must pass: all migrated & new JSON Schema UTs, `pkg/sql/compile` `TestJsonStringConsumers...` protocol tests, `pkg/container/bytejson` `TestValidateStoredJSONDocument...` tests + `JSON_SET`/`JSON_MERGE_*` output checks through `ValidateStoredJSONDocument`, anti-UAF buffer-mutation tests, artificial hash-collision tests, Tier-2 budget/eviction/timeout/error-scrubbing tests, executor `Reset`/`Free`/prepared-stmt tests, and `goleak` (with `regexp2.StopTimeoutClock()`).
3. **Quantifiable Benchmarks** (before vs after comparison recorded in PR):
   - Workloads: constant schema × 10K-row batch (JSON col & VARCHAR col), large `enum` (1,000 items), large `uniqueItems` (1,000 items), Tier-1 `patternProperties` (100 keys), Tier-2 lookahead `patternProperties` (two 50-key documents with one lookahead per key to stay below 64 evaluations per row).
   - Metrics: `ns/op`, `B/op`, `allocs/op`, schema compiles on cache hit (`0` after warm-up batch), total retained cache bytes (`<= 4 MiB`).
4. **Dependency, BVT & Static Gates**:
   - `go mod why -m github.com/xeipuuv/gojsonschema` (and `gojsonreference`, `gojsonpointer`) reports not needed; root and `pkg/iceberg/adapter/iceberggo` `go mod tidy -diff` are clean.
   - `func_json_schema.test` BVT green (including CTAS, `CHECK`, generated columns, multi-CN where applicable).
   - Incremental SCA (`gofmt`, `go vet`, `golangci-lint`, `err-check` zero `errors.New`/`fmt.Errorf`, License Eye) + `mo-self-review` blocker-free.

---

## 9. `G-FEATURE-DESIGN` Review Record

```text
Change scope: Replace github.com/xeipuuv/gojsonschema with native MySQL 8.0.45 Draft 4 validator (#36458 + #30779) on main
Trigger: Size (>500 non-generated production lines) + Complexity (SQL & persisted-expression compatibility contract, engine replacement, stateful operator cache)
Design: docs/design/20261230-mysql-draft4-json-schema-validator.md (rev 3, backed by committed 247-probe Linux x86_64 MySQL 8.0.45 golden in pkg/sql/plan/function/internal/jsonschema/testdata/mysql8045_phase0_golden.json)
Blocking findings: All round-1 (B1-B7) and round-2 (multipleOf 0x1p-1022 formula, interleaved array uniqueItems order & patternProperties location, per-row Tier-2 limits & continuous batch-cache residency charging, document-scaled node-visit budget & aux-memory cap, D7 empty-$ref ErrNotSupported) blockers closed.
Implementation choices recorded during internal review (D1–D8 and Q-Boundary): pure-Go internal/jsonschema + ValidateStoredJSONDocument + 4-path numeric contract + 4 independent resource budgets + std::regex AST translator with continuously-charged 8 MiB batch-local Tier-2 cache + preserve MO $ref safety contract (D7) + release-notes/fixture upgrade story (D8) + single PR / 3-commit delivery.
Internal review result: PASS.
Maintainer design approval: Approved by @XuPeng-SH (MEMBER) on rev 3 at commit f9366f015032f9f831f58de34c563df0f70c6c64 (2026-12-31T06:23:53Z): https://github.com/matrixorigin/matrixone/pull/37081#pullrequestreview-6571052137
```
