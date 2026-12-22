# Sparse vectors

## Status

| Part | State |
|---|---|
| Sparse text input for the existing vector types (`'{0:1.5,2:3.5}/5'` into `vecf32(5)`) | implemented |
| Sparse vector column types (`sparsevecf32(N)` ...) | deferred: designed below, to be built only if real use cases show it pays off |

## Decision: text input now, sparse types later

Decided with the issue owner on 2026-12-15, after the type design below was
written.

The first step is only a text syntax: wherever a vector is read from text
(`CAST`, `::`, `INSERT` literals, `LOAD`, external tables), the sparse form
`{i:v,...}/N` is accepted and produces the ordinary dense value. Nothing about
the stored value, the types or the functions changes.

Two other options were weighed and not taken now:

- **A sparse storage format for the dense types**, chosen when a value is
  sparse. Kept inside storage, it is invisible to execution, but it saves
  little: every column block is already LZ4-compressed, and LZ4 nearly erases
  the zero runs. Measured on random float32 rows stored densely:

  | Dimension, non-zeros | Dense | Dense + LZ4 | Sparse layout | LZ4 / sparse |
  |---|---|---|---|---|
  | 30522, 100 | 119 KiB | 1.4 KiB | 0.8 KiB | 1.7x |
  | 30522, 300 | 119 KiB | 3.0 KiB | 2.3 KiB | 1.3x |
  | 65535, 100 | 255 KiB | 1.9 KiB | 0.8 KiB | 2.4x |
  | 1000, 50 | 3.9 KiB | 0.4 KiB | 0.4 KiB | 0.95x |

  Made visible to execution instead (a value of `vecf32(N)` in either
  encoding), every one of the sites in the appendix that reads vector bytes
  would have to handle both, and any it missed would misread a sparse value
  silently. A dense value has no header, and a sparse one can have the same
  length, so telling them apart would also change the stored format.
- **The sparse types designed below.** They pay off where dense storage costs
  the most: the memory and data movement of a dense value once read (119 KiB a
  row at dimension 30522), distance functions that touch N elements instead of
  the non-zeros, and dimensions above `MaxArrayDimension` (65535). Whether
  that is needed depends on real workloads, so they wait for one.

### The text form

```
{i:v,i:v,...}/N
```

- `i` is a 0-based index, `0 <= i < N`, written in decimal digits; `N` is the
  dimension, `1 <= N <= MaxArrayDimension`. The value is the dense vector of
  dimension N with `v` at each `i` and 0 elsewhere.
- Pairs may come in any order. An index may appear only once. `{}/N` is the
  zero vector. Spaces are allowed, as in the `[...]` form.
- Each `v` is parsed as an element of the `[...]` form of the target type, with
  the same checks (NaN and infinity rejected, `vecint8`/`vecuint8` elements
  integral and in range, `vecf16`/`vecbf16` range).
- N is checked against the declared dimension exactly as the element count of
  the `[...]` form is.
- `vecf8`/`vecf4` accept it too and quantize the result, as they do the
  `[...]` form. Their exact form is a JSON object, which ends with `}` where
  the sparse form ends with `/N`, so the two never collide.
- Output is unchanged: vectors are always printed in the `[...]` form.

Implemented in `pkg/container/types/array_sparse_text.go`, called from the one
text-to-vector parser (`stringToArrayWithContext`), which every path above
reaches.

# Deferred design: sparse vector types

The rest of this document is the design of the sparse column types, kept for
when they are needed.

## Scope and trigger

Issue [#20566](https://github.com/matrixorigin/matrixone/issues/20566)
("[Feature Request]: sparse vector").

MatrixOne stores vectors densely: `vecf32(N)` keeps all N elements. Many
vectors used in retrieval (BM25/SPLADE term weights, bag-of-words, one-hot
features) have a dimension in the tens of thousands to millions and only a few
dozen non-zero elements. Storing them densely wastes space, and computing a
distance over them wastes time on zeros.

This document defines sparse vector column types, their text format, casts,
functions and how they pass through storage and execution. It lays out the
implementation steps. It changes no code.

Not in scope: vector indexes over sparse columns (IVF-flat, HNSW, CAGRA, or a
sparse-specific index). Creating one on a sparse column is rejected with a
clear error until a later design adds it.

## Decisions

These were decided with the issue owner on 2026-12-15.

| # | Decision |
|---|----------|
| D1 | One sparse type per dense element type except the block-scaled ones: `sparsevecf32`, `sparsevecf64`, `sparsevecbf16`, `sparsevecf16`, `sparsevecint8`, `sparsevecuint8`. There is no sparse `vecf8`/`vecf4`: their scale is shared by a block of consecutive elements, which a sparse layout does not have. |
| D2 | Indices are **0-based**, as written in the issue. This differs from pgvector, whose `sparsevec` text is 1-based: `'{1:1.5}/5'` in pgvector is `'{0:1.5}/5'` here. |
| D3 | The dimension is **required**: `sparsevecf32(N)`, like `vecf32(N)`. A value whose dimension differs from N is rejected. This applies to column definitions and to `CAST`/`::`. |
| D4 | First PR: the types, text input and output, casts, the distance and norm functions, storage, LOAD, dump and the wire protocol. Indexing comes later. |
| D5 | A conversion that turns a non-zero element into zero (for example `sparsevecf32` to `sparsevecint8`) drops it, keeping the canonical form. |
| D6 | A distance or similarity function called with one sparse and one dense argument casts the sparse argument to the dense argument's type and uses the dense kernel. |

## SQL surface

### Types

```sql
create table docs (id int primary key, terms sparsevecf32(30000));
```

| SQL name | Type id | Element | Display name |
|---|---|---|---|
| `sparsevecf32(N)` | `T_sparse_float32` = 232 | float32 | `SPARSEVECF32` |
| `sparsevecf64(N)` | `T_sparse_float64` = 233 | float64 | `SPARSEVECF64` |
| `sparsevecbf16(N)` | `T_sparse_bf16` = 234 | bfloat16 | `SPARSEVECBF16` |
| `sparsevecf16(N)` | `T_sparse_float16` = 235 | IEEE fp16 | `SPARSEVECF16` |
| `sparsevecint8(N)` | `T_sparse_int8` = 236 | int8 | `SPARSEVECINT8` |
| `sparsevecuint8(N)` | `T_sparse_uint8` = 237 | uint8 | `SPARSEVECUINT8` |

`N` is stored in `Type.Width`, as for the dense types. Unlike them, there is
no unsized form: dense code reads `Width == MaxArrayDimension` as "any
dimension", and sparse code has no such sentinel. `sparsevecf32` without `(N)`
is a syntax error, and the traits rows have no default type, so `TryToType`
reports false.
`1 <= N <= MaxSparseDimension`, where `MaxSparseDimension` = 1,000,000,000
(pgvector's limit; it fits `Width`'s int32). The number of non-zero elements is
capped at `MaxArrayDimension` (65535), the same as the dense element cap, so a
sparse value is never larger than the largest dense one plus its indices.

### Text format

```
{i:v,i:v,...}/N
```

- `i` is a 0-based index, `0 <= i < N`; `v` is an element in the element
  type's text syntax (the same parser the dense type uses for one element).
- Spaces are allowed anywhere, as for dense vectors.
- On input the pairs may come in any order. A repeated index is an error.
  Elements equal to zero (including `-0`) are dropped. `{}/N` is the zero
  vector.
- NaN and infinity are rejected, as the dense parser rejects them. With no NaN
  and no `-0` stored, byte equality is value equality.
- On output the pairs are in increasing index order, each element formatted as
  the dense type formats it: `{0:1.5,2:3.5}/5`.

The issue's examples, written for D2 and D3:

```sql
select '{0:1.5,2:3.5}/5'::sparsevecf32(5);                 -- {0:1.5,2:3.5}/5
select '{0:1.5,2:3.5}/5'::sparsevecf32(5)::vecf32(5);      -- [1.5,0,3.5,0,0]
select '{0:1.5,2:3.5}/5'::sparsevecf32(5)::vecf32(4);      -- error: dimension 5 does not match 4
select '[0,1.5,0,3.5,0]'::vecf32(5)::sparsevecf32(5);      -- {1:1.5,3:3.5}/5
select '{0:1.5,2:3.5}/5'::sparsevecf32(4);                 -- error: dimension 5 does not match 4
```

### Casts

| From | To | Rule |
|---|---|---|
| `char`/`varchar`/`text` | any sparse | parse the text format; `/N` must equal the target's N |
| any sparse | `char`/`varchar`/`text` | format as above |
| dense `vecX(N)` | sparse `sparsevecY(N)` | keep the non-zero elements; dimensions must match; element conversion as for `vecX` to `vecY` |
| sparse `sparsevecX(N)` | dense `vecY(N)` | expand with zeros; dimensions must match; element conversion as for `vecX` to `vecY` |
| sparse `sparsevecX(N)` | sparse `sparsevecY(N)` | convert each element as the dense cast does; elements that become zero are dropped |

The element conversions, including which are implicit and which need an
explicit cast, are those of the dense matrix: a sparse cast is allowed exactly
when the corresponding dense cast is. `vecf8`/`vecf4` to and from sparse go
through a dense type that has a sparse counterpart.

### Functions

Each takes two sparse values of the same type and dimension (or one, for the
unary ones). A different element type or dimension is an error at bind time,
as for dense vectors. Results have the same types as the dense functions.

| Function | Sparse computation |
|---|---|
| `l2_distance`, `l2_distance_sq` | merge both index lists; sum of squared differences |
| `inner_product` | merge; sum of products over the common indices |
| `cosine_distance`, `cosine_similarity` | inner product and both norms in one merge |
| `l1_distance` | merge; sum of absolute differences |
| `l2_norm`, `l1_norm` | over the stored elements |
| `normalize_l2` | divide the stored elements; result is the same sparse type |
| `vector_dims` | N |

A binary function called with one sparse and one dense argument (D6) binds by
casting the sparse argument to the dense argument's type: `l2_distance(s, d)`
with `s sparsevecf32(N)` and `d vecf64(N)` runs as
`l2_distance(cast(s as vecf64(N)), d)`. The dense value already costs O(N) to
read, so expanding the sparse one adds no asymptotic cost, and the dense
kernels are reused. The dimensions must still match. The kernels accumulate in the same
precision as the dense kernels for the same element type, so a sparse result
equals the dense result for the same vectors.

The element type is resolved once per function call (a generic kernel per
element type, chosen when the function is bound), never per row.

### Comparison, grouping and keys

- `=`, `<>`, `GROUP BY`, `DISTINCT`, hash join and `UNION` work on sparse
  values. The stored form is canonical (D-layout below), so two values are
  equal exactly when their bytes are equal, and the existing variable-length
  byte hash and equality apply unchanged.
- `ORDER BY` and `<`/`>` order sparse values as their dense expansions are
  ordered, so the order matches the dense type's. The comparator merges the two
  index lists and needs no expansion.
- Where the binder finds a common type for sparse and dense arguments
  (comparison, `IN`, `CASE`, `COALESCE`, `IF`, the distance functions), the
  result is the dense type and the sparse side is cast to it, as D6 does for
  the distance functions. Two different sparse types have no common type
  without an explicit cast, the same rule as two different dense types.
- Zonemaps keep byte min/max for sparse columns (flush needs a min/max for
  every column), but never use them to prune: byte order is not the
  `ORDER BY` order.
- A sparse column cannot be a primary key, unique key, secondary index key,
  partition key or cluster-by key, the same as a dense vector column.

## Storage layout

A sparse value is a varlena (variable-length) value, like a dense vector:

```
offset 0              4                    4 + 4*nnz
       +--------------+--------------------+-------------------------+
       | nnz (uint32) | indices (uint32 *  | values (element *       |
       |              |   nnz, ascending)  |   nnz)                  |
       +--------------+--------------------+-------------------------+
```

All integers are little-endian, like the dense element encoding.

- The dimension is not stored in the value; it is the type's `Width`. A value
  is only ever read with its type, and D3 guarantees every value of a column
  has the column's dimension.
- The form is canonical: indices strictly increasing, all `< N`, no stored
  zero element. Every constructor (parse, cast, function) produces this form,
  and a decoder that finds anything else reports a corrupt value instead of
  computing with it.
- Elements follow their indices without padding. Values of 8-byte element type
  may therefore be unaligned. That is the same as for dense values today,
  because a varlena area makes no alignment promise. The decoder reads elements
  in place where the platform allows unaligned loads (amd64, arm64), as the
  dense `BytesToArray` does.

The empty vector is 4 bytes (`nnz` = 0), not NULL.

## Where the types plug in

Type facts go through the traits table (`pkg/container/types/traits_table.go`,
see [type dispatch tables](20261126-type-vft.md)), not through new `case`
lines added to every switch. The six rows get a new flag, `flagSparseArray`,
and a predicate `T.IsSparseArray()`.

The sparse types do **not** get `flagArrayRelate`. Code behind
`IsArrayRelate()` assumes a value's element count equals its dimension (it
slices, indexes and quantizes positionally). Sparse types reaching that code
would compute wrong results instead of failing.

Each site that handles dense vectors falls into one of three groups:

1. **Generic varlena handling**: copy, spill, hash, byte equality, persistence,
   logtail, CDC. These need nothing.
2. **Needs a sparse case**: parser keywords and grammar, type conversion
   between the parser, plan and container type, casts, functions, text output,
   the wire type, LOAD field parsing, dump and `SHOW CREATE TABLE`, ordering.
3. **Must reject sparse**: vector index DDL, key and partition checks, vector
   quantizers, zonemap min/max for ordering pruning, Python UDF arguments
   (until a representation is defined), external formats with no sparse
   representation.

The site-by-site inventory is in the appendix.

## Implementation steps

One PR, built in the steps below. Each step leaves the tree building and its
tests passing.

1. **Type core.**
   - Type ids, traits rows, `IsSparseArray`, SQL names.
   - `pkg/container/types/sparse.go`: parse, format, encode, decode,
     canonical-form check, dense expansion and compression, merge comparator.
   - Unit tests, plus a local fuzz test of the parse/format round trip (not
     run in CI).
2. **Parser and DDL.**
   - Keywords and grammar for `sparsevecX(N)` with N required.
   - Conversion between `tree.T`, `plan.Type` and `types.Type`.
   - Column definition, `SHOW CREATE TABLE`, dump, and `information_schema`
     type names.
3. **Casts.** String to and from sparse, dense to and from sparse, and sparse
   to sparse, with the dimension check. The `::` syntax already exists.
4. **Functions.** The distance and norm functions and `vector_dims`, as
   generic kernels resolved per element type at bind time. The binder casts
   the sparse argument of a mixed sparse/dense call to the dense type (D6).
5. **Execution.**
   - Insert and update dimension check.
   - Ordering comparator.
   - Confirm hash, group, distinct and join take the generic varlena path.
6. **Storage and I/O.**
   - TAE persistence and logtail; zonemap excluded from ordering pruning.
   - LOAD and CSV field parsing; `SELECT ... INTO OUTFILE`.
   - MySQL text and binary protocol output.
7. **Rejections.** Vector index DDL, key/partition/cluster-by columns, Python
   UDF arguments, other formats without a representation. Each gets a clear
   error and a test.
8. **BVT and audit.**
   - `test/distributed/cases/array/sparse_vector.sql` covers DDL, every cast
     direction, each function against the dense result, ordering, grouping,
     joins, LOAD, dump and the rejections.
   - Re-check every type switch the inventory lists, so none falls through to
     a `default:` that silently mishandles a sparse type.

## Appendix: site inventory

From a scan of non-test code at `439197c068`. Group 1 = nothing needed,
2 = needs a sparse case, 3 = must exclude or reject sparse. Almost every site
is an explicit `switch`/`case` or an `IsArray()`/`IsArrayRelate()` guard.
Sparse is in neither predicate, so a group-3 site guarded by `IsArray()`
silently stops rejecting sparse unless it also tests `IsSparseArray()`, and
an explicit switch falls to its `default`, which in several places panics.

### Tests that fail on a new type id

| Test | What it needs |
|---|---|
| `types/traits_test.go` `TestTraitsCoverEveryOid`, `TestTraitsFlagFamilies`, `TestTraitsMatchLegacy` | a traits row per id; a new "sparse" family keyed by the `T_sparse_` prefix |
| `types/typeswitch_test.go` `TestTypeSwitchFamilies` + `testdata/typeswitch_baseline.txt` | a switch naming some sparse ids names all six, or is tagged `typeswitch:partial`; the baseline may not grow |
| `types/compare_raw_test.go` | a `rawCompareRows` row or an entry in `rawCompareUnsupported` |
| `vector/type_ops_test.go` (incl. `TestConstSetCoversTypeOps`) | a `typeOpsRows` row and a `getConstSetFunction` case |
| `common/xcall/types_header_test.go` | regenerate `cgo/xcall/xcall_include/xcall_types.h` with `-update` |
| `parsers/dialect/mysql/keyword_policy_test.go` | the six keywords listed as non-reserved |

### Group 2: needs a sparse case

| Area | Sites |
|---|---|
| Parser | `dialect/mysql/keywords.go:771-822`; `mysql_sql.y:596` (tokens), `:17471-17575` (`char_type` alternatives, N required), `:18217` (non-reserved); `tree/types.go:227` (format) |
| Type conversion | `plan/build_util.go:380-426` (SQL name to type, width bounds); `types/types.go:144,168` (SQL name lookups), `:693` (name map), `:858` (`DescString`); `plan/build_show_util.go:1566` (`SHOW CREATE TABLE`) |
| Value codec | new `types/sparse.go`; `types/value_parse.go:282` (`textParserOf`: the one parse path for LOAD, `ParseValue`, external tables, sirius); `value_text.go:121` (`AppendValueText`); `encoding.go:415,620`; `string_semantics.go:127`; `compare_raw.go:99` |
| Vector package | `type_ops.go:400` (row with the merge comparator); `vector.go:1910` (`validateVectorBinary`), `:3222` (`getConstSetFunction`), `:3865` (`String`), `:5849` (`GetMinMaxValue`: the `default` panics on every flush, so this is required) |
| DDL/DML binding | `build_ddl.go:4096`, `build_alter_add_column.go:253` (width bound); `build_constraint_util.go:1384,2440` and `make.go:1013` (assignment cast, always for sparse); `build_util.go:3110` (generated columns); `build_alter_modify_column.go:219` (dimension change); `build_alter_table.go:2229` (NOT NULL backfill must use `{}/N`, not `[0,...]`); `base_binder.go:7513` (BETWEEN), `:15583` (literal bind type) |
| Optimizer sizes and lists | `query_builder.go:1041`, `stats.go:1372`, `rollup_cost.go:830`, `opt_misc.go:2046,2172`, `rule/partition_topn.go:112`; `grouping_set_input.go:1056` (row size: `Width*(4+elem)+4`); `rule/constant_fold.go:890,1031`; `explain/explain_expr.go:401` |
| Casts | `function/func_cast.go:511` (`supportedTypeCast`), `:1173` (`newCast`), `:1641` (NULL), `:3073` (string source; BLOB source rejected), new `strToSparse`, `sparseToSparse`, dense-sparse pairs; `type_check.go:99,2016,2156,2751,2827,3336-3500` (coercion tables) |
| Common type | `function/vector_type.go:25` (`commonVectorType`, used by comparison, `CASE`, `COALESCE`, `IF`): mixed sparse/dense resolves to dense |
| Functions | `list_builtIn.go` entries for `L2_DISTANCE`, `L2_DISTANCE_SQ`, `INNER_PRODUCT`, `COSINE_DISTANCE`, `COSINE_SIMILARITY`, `L1_DISTANCE`, `L1_NORM`, `L2_NORM`, `NORMALIZE_L2`, `VECTOR_DIMS` (must return Width, not nnz); new merge kernels beside `func_binary.go:10849-10904,15464` and `func_unary.go:237-400` |
| Comparison | `func_compare.go:260,307` (supported lists), `:808-1945` (executors: `bytes.Equal` for `=`, merge comparator for order); `list_operator.go:1271,2806`, `operatorSet.go:1112,1295,1634`, `func_builtin_leastgreatest.go` (IN, COALESCE, CASE, IF, LEAST/GREATEST) |
| Serial and JSON | `func_builtin.go:3871,4388,4530`; `serial_contract.go:110,182` (size bound); `list_builtIn.go:87`, `func_builtin_jq.go:676`, `func_builtin_json_member_of.go:39`; `list_agg.go:969,1013`; `sql/jsonvalue/value.go:250` |
| Operators | `colexec/evalExpression.go:1283,2437`; `hashbuild/expression_recovery.go:312` and `group/exec2.go:398` (width estimates); `aggexec/agg_payload.go:113-264`, `group_concat.go:736`, `approx_count2.go:553`, `aggState.go:2660`, `capacity_preflight.go:660`, `jsonagg2.go`; `sample/poolData.go:198`; `fill/fill.go:1416`; `dedupjoin/join.go:1511` |
| User variables | `sql/util/eval_expr_util.go:140,245,315,477,880`; `frontend/util.go:596`, `user_var_migration.go` |
| Storage | `sort/sort.go:100,455` (byte order); `partition/partition.go:379`; `tae/tables/functions.go:69,109` |
| LOAD and write | `external/column_loader.go:226` (via `textParserOf`); `external/reader_csv.go:605,674` (JSONLINE); `externalwrite/encode.go:254,423` (`INTO OUTFILE`) |
| Hashing | `hashmap/keycodec/keycodec.go:293-815`: the `default` hashes raw bytes, which is correct for the canonical form; it must not reach `AppendCanonicalVec*`, which would read index bytes as floats |
| Frontend output | `mysql_cmd_executor.go:8227` (column type: VARCHAR, as dense), `:1021,1113`; `output.go:122,305,674,944` (row value and text); `export.go:1003,1529,2246` (the row's Go value for sparse is its formatted string); data-branch helpers (`data_branch_*.go`, `databranchutils/branch_hashmap.go:2525`); `table_dump.go:2678,2824`; `tools/checkpointtool/table_dump.go:3137`; `util/export/etl/tae.go:416,449` |

### Group 3: must exclude or reject sparse

| Area | Sites |
|---|---|
| Keys and partitions | `build_ddl.go:4143`, `build_alter_add_column.go:282` (primary key); `build_ddl.go:10097` (partition column); `build_index_util.go:363` (index key); `colexec/postdml/postdml.go:100` |
| Zonemap pruning | `tae/index/zm.go:161` (`ZM.IsArray`, used at :281, :323, :1801), `:1090,1369`; `colexec/evalExpression.go:2840,2883` |
| Dense-only helpers | `types.GetArrayElementSize` (panics), `ArrayCellBytes`, `OrderedArrayCompare`, `blobToArray`, `arrayToArray`, `arrayParser`, `VectorDimsArray`, every `BytesToArray` kernel, `keycodec` `AppendCanonicalVec*`/`canonicalVecEqual` |
| Operators | `colexec/top/top.go:505`; `aggexec/percentile.go:87`; `aggexec/minmax2.go:109` (MIN/MAX on sparse rejected) |
| External formats | `external/parquet.go` (list mapping), `external/hive_partition_fill.go:228`, `frontend/export_parquet.go:350` |
| Vector indexes | already excluded by each plugin's `SupportedVectorTypes()` (`indexplugin/catalog/hooks.go:59`); `vectorindex/quantizer/quantizer.go` must never receive sparse; `apply_indices_vector.go:1569` (cast stripping uses `IsArray`) to be re-checked |
| Python UDF | already rejected by the whitelist in `xcall/remote/arrow.go` |
