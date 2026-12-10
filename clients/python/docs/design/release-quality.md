# Python SDK server compatibility contract

## Supported baseline

The SDK targets every officially released MatrixOne version starting with 4.2.9.
The 4.2.9 feature and behavior contract is the common implementation baseline.
Later releases must be qualified with real server tests; version numbers alone do
not prove feature support. The SDK reports the actual connected server version
for diagnostics. Only APIs with a demonstrated version-dependent server contract
may branch on it, at their existing execution owner.

The official 4.2.9 server rejects `VECF4` and `VECF8` SQL columns. The SDK's
ability to encode these cells does not establish end-to-end support; that gap is
tracked in [#33838](https://github.com/matrixorigin/matrixone/issues/33838).

Connections to older, custom, and development servers remain allowed. Execute the
same baseline behavior and preserve native errors when their server cannot perform
an operation; do not add legacy version profiles, silent substitutions, duplicate
execution paths, or retries of writes to make an unsupported server appear supported.
A source build is a development signal, not proof of a published release.

## SQL construction

Administrative SQL distinguishes identifiers, grammar STRING tokens and SQL
expressions. One identifier decoder accepts complete legacy quoted components,
rejects trailing SQL and re-emits valid identifiers. One grammar token renderer
doubles apostrophes and rejects NUL/backslash where SQL mode would change their
meaning. Expression values retain the existing expression-literal renderer.
Managers and statement builders share these authorities. Unsupported server
catalog serialization remains an error; the SDK never changes SQL mode or
silently removes user input.

## Typed queries and engine ownership

Snapshot Selects are immutable annotations participating in SQLAlchemy structural
cache keys. The MatrixOne compiler handles the root query and all qualified JOIN
sources. Nested snapshot SELECTs and CTEs reject explicitly instead of returning
live rows. Compilation for export uses the same compiler. Bind and result
processors, including exact Decimal values, remain owned by the driver dialect.

Engine adoption preserves the original dialect object, driver, pool and hooks.
A before_execute listener stamps typed statements with a compiler-contract
namespace so a caller cache warmed before adoption cannot reuse MySQL SQL without
snapshot hints. Caller cache entries remain intact. Engine-created and adopted
sync/async engines share the listener; raw driver SQL is unaffected.
Legacy SQLAlchemy 1.4 string execution passes through the listener unchanged.
Snapshot tokens inserted during typed compilation follow the active compiler's
percent-escaping policy; raw/export SQL retains the original snapshot name.
Compiler-local snapshot bindings avoid caller and expanded parameter names, and
execution parameters cannot replace the immutable snapshot annotation.

Each live immutable statement retains at most one prepared annotation memo,
guarded by exact original identity and compiler-contract version. Generative
copies cannot reuse their parent's prepared SQL. The prepared copy drops any
inherited memo. Reused statements perform constant-time preparation and retain
their generated cache key; no global statement registry or per-execution growth
is introduced. Concurrent initial preparation can duplicate equivalent work but
never publishes partially constructed state.

Buffered results use the driver's returns_rows flag, with an ORM row-result
fallback where that flag is absent. Both clients and Session owners preserve
rows, empty SELECTs and DML affected counts. QueryError retains the original
exception and native errno; existing QueryError instances are not rewrapped.
Cancellation remains cancellation rather than a query failure.

Typed `filter(a, b)` and `where(a, b)` conjoin predicates. A raw SQL fragment
continues to own its positional values (`filter('id = ?', 1)`). Combine raw
fragments with typed predicates through separate chained calls or explicit
SQLAlchemy text expressions; a bound value cannot become SQL by accident.
Single wildcard projections use server column names, including CTE results,
and retain mapped result processors instead of exposing a field named `*`.

## Autocommit and pool ownership

SDK-created autocommit engines suspend the physical driver's autocommit for
ordinary SQLAlchemy transactions. An explicit SQLAlchemy `AUTOCOMMIT` execution
option retains its semantics. Before a raw checkout returns to the pool,
abandoned work is rolled back before autocommit is enabled; cleanup failures
invalidate the connection. Checkout restores the requested baseline after
SQLAlchemy's isolation finalizers, before another borrower receives the lease.
Explicit commits remain committed, while rollback and abandonment remain
uncommitted. No write is retried during cleanup.

Driver-parameter migration warnings describe the list form of executemany
without rendering any bound values, including collection-valued parameters.
Session error reporting also preserves the database exception when either
query or error logging itself fails. Cancellation remains outside that
secondary `Exception` guard.

## Portable pagination

OFFSET without a user LIMIT uses MySQL's unlimited unsigned row count,
`LIMIT 18446744073709551615 OFFSET n`. This preserves the requested slice on
released grammar which rejects standalone OFFSET. Explicit LIMIT 0 remains
empty; omitting both arguments adds neither clause. ORM/index SQL and both
direct fulltext renderers share the same constant-time compiler helper.

## Export quote boundaries

OUTFILE follows trailing comments on a new line. Terminator normalization shares
the native dollar-tag, identifier and numeric token rules with parameter
rendering. Raw backslash-bearing SQL also depends on the executing connection's
`NO_BACKSLASH_ESCAPES` and `ANSI_QUOTES` settings.

Exports render structured queries once, preserving callable bind identity. For
backslash-bearing rendered SQL, the existing deferred literal executor reads
the actual selected checkout's SQL mode before normalizing the query. The same
checkout executes OUTFILE, including when a Session routing hook wraps the
statement. This introduces one read-only mode query, no additional pool lease,
no SQL mode mutation and no write retry. Existing Client buffering, Session
ownership, async timeout and cancellation cleanup remain authoritative.

## CLONE completion and no-op semantics

Ordinary clone managers execute plain CLONE followed by SHOW CREATE on the same
executor. A missing target after acknowledgement is an explicit CloneError with
its original source. The SDK does not claim row identity from this existence
check, issue compensating DROP, or take transaction ownership from Session.
Live database clones first verify their source with SHOW CREATE on the same
executor: some releases otherwise acknowledge a missing source by creating an
empty target. Snapshot clones do not require that source to remain live.

Native CLONE IF NOT EXISTS can append data to an existing target in supported
releases. Safe manager if_not_exists therefore observes the target using bounded,
read-only information_schema queries on the same executor. Existing targets
return immediately. Missing targets use plain CLONE and verification. Names
are decoded and compared as binary catalog values, preserving exact spelling
when `lower_case_table_names=0` and using server LOWER for the other modes.
The operation introduces one query for an existing target. A missing target
uses three queries for table/snapshot clones, or four for live database clones.
Ordinary clones use two queries, or three for live databases.

In tested 4.1 and 4.2 releases, the server's internal CLONE executor can still
lowercase a new target in mode 0. A conflicting lowercase sibling can therefore
cause a native error; the SDK propagates the error instead of reporting a no-op
for an absent exact target. In mode 2, native CLONE can create a lowercase name
while SHOW CREATE uses the requested spelling, causing verification to fail even
after creation. The SDK reports that failure rather than claiming success.

This observation is not a race-free creation lock. A concurrent creator can win;
any native failure propagates, while an acknowledgement still requires target
existence verification. No duplicate-error recovery or automatic retry occurs.
Raw table/database builders cannot implement this multi-statement contract and
reject their if_not_exists flag at compilation, directing callers to managers.

Snapshot convenience APIs delegate directly to the same execution owner; no
client-level existence lookup acquires another connection from a Session pool.
Async CLONE wraps preflight, execution and verification in
one query_timeout budget. Caller cancellation propagates and cancellation cleanup
finishes under the existing execution owner. An elapsed timeout does not prove
rollback or absence of durable effects. Sync driver timeouts remain per query.
Native clone source visibility is release-dependent; integration tests compare
with an equivalent independent native transaction before asserting rollback.

## Local admission and buffered consumption

Explicit configuration key presence takes precedence before environment lookup
or conversion, including zero, False, empty strings and None. Unoverridden
numeric environment settings still convert or fail visibly. All configuration
outputs share this owner and preserve their existing kwargs/tuple translations.

Both buffered result wrappers validate integer-index batch sizes before moving
their cursor. Negative sizes raise ValueError and preserve remaining rows.
Noninteger sizes retain TypeError, while bool and NumPy integer inputs retain
Python's integer-index semantics. No network or server cursor is involved.

## Qualification

Run the public behavior and unhappy-path contracts against official 4.2.9 and
later releases under qualification, and separately against current-source builds.
Keep exact server identity and test results with each run. Cover query results,
transactions, errors, connection reuse, execution parameters, file access, metadata,
and async ownership. Test other dependencies such as SQLAlchemy independently.
Offline tests and skipped online tests do not establish server compatibility.
Do not count an actionable limitation as successful support for a required feature.
