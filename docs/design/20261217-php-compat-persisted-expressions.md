# Prepared JSON input and persisted temporal expressions in 4.2

Review status `PENDING_REVIEW` · PR #34802

## JSON_DEPTH prepared inputs

The MySQL frontend owns the source type of each binary prepared parameter. It
uses the current COM_STMT_EXECUTE type vector, including the cached vector when
the packet reuses parameter types. Binary DATE, TIME, DATETIME and TIMESTAMP
values carry the `PrepareParamTemporal` source kind through parameter vectors
and expression execution. JSON_DEPTH accepts typed JSON and nonbinary JSON
text, parses the text, and returns the JSON input error for malformed JSON.
SQL NULL produces SQL NULL. Other non-NULL source kinds produce the
invalid-argument error. Fresh and reused binary DATE type vectors must
preserve the error number and SQLSTATE. A later text execution of the same
prepared statement uses the new type metadata.

## STR_TO_DATE catalog contract

SQL supplies two arguments. The persisted binding carries a third argument
whose type and scale select the result. The v4.2.9 binder stored a typed NULL
and the release evaluator used its type to dispatch. The current evaluator
treats that NULL as legacy calendar behavior. Fresh bindings use a typed zero
in the same overload and select ordinal and week parsing. A runtime format
column or parameter yields DATETIME(6). Mixed temporal comparisons preserve the
fraction in slot 2 and leave released slot 0 executable. The supported rollout
is a shutdown upgrade. An older binary can decode the third STR_TO_DATE
argument and applies its released calendar rules. Slot-2 temporal comparisons
require the current binary and have a separate overload identity.

LIKE, COPY, TRUNCATE and partition rebuilds inherit compatible bound trees,
including the marker and remapped column references. Repartition validates
the source declaration and streams the materialized generated values. For
example, a released row generated from `2024-02-20 060` with `%Y-%m-%d %j`
retains February 20. Explicit user redefinition binds under the current rules
and the example yields February 29. A restart reads the catalog binding from
storage. If a reconstruction cannot prove a generated declaration or identify
the columns it references, it fails before publishing a replacement.

## Archives and acceptance

The v1 dump manifest can carry an optional `expression_semantics` fingerprint
over the bound generated columns and CHECKs. LOAD validates it before installing
objects. A profile-free release archive requires compatible legacy bindings
and an unambiguous schema fingerprint. A proved quoted generated declaration
may match the old unquoted hash. A generated declaration can require the bound
profile to distinguish a numeric column name such as `` `1` `` from a literal.
Incompatible bindings, including fresh STR_TO_DATE and slot-2 temporal
comparisons, change the schema hash in both the manifest and main relation
so a v4.2.9 reader that skips the added manifest field rejects the archive.

Acceptance covers DATE type reuse and subsequent text execution, HASH and KEY
replacement with stored data, nonempty same-mode and cross-mode archives,
ambiguous legacy declarations, and a stopped release upgrade followed by a
restart. The design decision and exact-HEAD upgrade evidence are pending.
