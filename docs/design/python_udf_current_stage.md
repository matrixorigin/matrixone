# Python UDF current-stage design contract

| Field | Value |
| --- | --- |
| Design revision | `python-udf-current-stage-r46-2026-11-27` |
| Applies to | MatrixOne PR #29152, test/development-stage Python UDF |
| Upstream repair baseline | `9bf005bfcd06ef722351bccd9c9a59833ce2b5bd` (official cache-locality RPC at method 47, request field 49 and response field 50) |
| Approval | Feature owner approved the r1 test/development scope in [PR comment](https://github.com/matrixorigin/matrixone/pull/29152#issuecomment-5809313638). The r46 proposal preserves r45 behavior and moves the unpublished Python status envelope to method 48, request field 50 and response field 51. The pending catalog remains 4.0.7/53 (36 tenant, 17 cluster entries). MORPC 134 and the external Arrow/Flight ABI are unchanged. Independent Architecture and SQL/Planner approval remains pending. Historical facts remain in the [approval record](python_udf_current_stage_approval.md). |
| Not covered | Production tenant isolation, sandbox, Operator rollout, or cross-version rollback/restore |

This is the versioned governing proposal for the current PR stage. The owner
approved the historical r1 scope; that approval is not independent technical
approval of this revised contract. It consolidates
the shared Catalog, SQL/planner, Python ABI, Flight, and resource-lifecycle
decisions needed to review this implementation. It does not approve future
sandbox or production deployment. The test/development scope is explicit:
Python is opt-in and unisolated; old demo definitions are rejected and must be
recreated through the current DDL. There is no legacy Python adapter or
fallback execution path.

## Identity, Catalog, and publication

Python functions use the shared `mo_user_defined_function` identity namespace.
The complete JSON routine body must fit the catalog TEXT capacity (65,535
encoded UTF-8 bytes) before source artifact publication or catalog mutation.
This includes source escaping and all typed metadata; raw artifact size alone
is insufficient. Rejected CREATE/REPLACE does not publish a new catalog revision.
Definition validation also checks definition-owned Open content against the
external control budget; the complete invocation-dependent envelope remains
checked at execution. TEXT/BLOB descriptor widths retain SQL byte limits
(including TINYTEXT/TINYBLOB); CHAR/VARCHAR widths count Unicode characters.
Existing width-zero descriptors keep unspecified-width semantics. DECIMAL
UNSIGNED/ZEROFILL declarations are rejected before narrowing plan metadata: the
current external descriptor has no numeric-attribute channel. Plain DECIMAL
and existing SQL UDF type-name semantics remain unchanged. String-domain
inference consumes frozen RoutineCall return types rather than the legacy
Python synthetic-argument checker. These corrections add no persisted format
version, in-cluster gate or transparent retry.
The current catalog upgrade adds `active_revision`, `namespace_version`, the
canonical input/return descriptors, and signature schema/fingerprint columns.
`mo_function_revisions` stores the immutable typed revision keyed by
`(function_id, revision)`, including language, full argument and return
descriptors, ABI/adapter/SDK/schema contracts, artifact and environment digests,
NULL policy, volatility, security mode, and definition fingerprint. Revision
publication and head activation occur in the caller's catalog transaction.
Python executes as `INVOKER`, is `VOLATILE`, may error, and is not leakproof.

The artifact is an immutable, account-scoped FileService object addressed by
digest; each artifact is at most 1 MiB. CN resolves the exact account/digest
before Open, and the worker receives verified source bytes without object-store
credentials or query-time dependency installation. CREATE/REPLACE validates the
current contract before committing a catalog definition. Artifact publication
follows worker definition validation and precedes catalog commit. A failed
validation writes no object. A later failed transaction may retain an
unreferenced object, charged to a finite shared FileService admission budget.
The r37 repair admits at most 1,024 new account/digest identities across the
whole backing store, each with at most 1 MiB of source and an immutable identity
of at most 85 bytes. The budget is global, not reset by a CN restart, account,
database, transaction, DROP, or REPLACE. Exhaustion rejects new object
publication before writing source; resolving or republishing existing objects
continues. This is a conservative development-stage capacity limit, not a
production quota/GC service or a throughput claim.

Admission uses the existing FileService exclusive-create primitive with no
check-then-write fallback. Each fixed slot holds one account/digest identity;
publishers probe a bounded set from a deterministic starting slot. The same
identity reuses its slot after an interrupted write; concurrent different
identities cannot own the same slot. Source publication is also exclusive and
an existing object must pass its exact handler/content digest check. Unsupported
backends fail closed before either reservation or source write. Slots are never
reclaimed automatically, including after failed catalog commit: a failed
publisher cannot delete a digest another revision or snapshot may use.
Replacement, DROP and historical snapshots retain their existing catalog/MVCC
ownership and immutable objects. No reference scan, background worker or
delete operation is added. Pre-r37 objects remain readable and unchanged; the
new budget bounds additional retained growth, not that finite pre-existing
baseline. Backups must preserve the admission namespace alongside artifacts;
an absent namespace in an older backup starts the bounded additional budget.

With local shared storage, Python publication syncs the resolved storage root
and its ancestors before reserving a slot or accepting existing source. If a
directory cannot be opened for sync, publication returns an error until a retry
can sync it. Ordinary shared-storage startup and existing artifact reads do not
require opening the root's ancestors for sync.

The type descriptor is canonical over SQL type ID and applicable width, scale,
charset, offset-width, JSON, and temporal encodings. The trusted adapter builds
Arrow field/schema metadata from that descriptor; it validates both physical
Arrow type and the SQL value domain. Handler-provided metadata cannot redefine
the function type. CREATE/REPLACE compiles the submitted module and checks the
declared synchronous module-level handler; it does not execute top-level user
code or install packages. The environment digest includes the current runtime
environment, including tzdata. An environment mismatch fails closed; definitions
must be explicitly recreated for a changed contract.

MEDIUMINT, signed or unsigned, is unsupported by the current Python ABI. Its
24-bit SQL value domain must not be normalized into an ordinary 32-bit integer
descriptor. Python argument and return declarations reject it before artifact,
worker, or catalog publication; physical input validation also rejects it.
Ordinary INT and INT UNSIGNED retain their existing 32-bit contract.

The current mappings encode JSON as `canonical_text` and DATE/DATETIME/TIMESTAMP
with `sql_zero_struct`; SQL zero temporal values remain explicit values and are
never rewritten as NULL. SCALAR handlers receive `(ctx, scalar...)`; VECTOR
handlers receive `(ctx, arrays...)`. The default NULL policy calls the handler
without filtering NULL rows; `RETURNS NULL ON NULL INPUT` removes those rows
before the call and scatters NULLs into their result positions.

`REPLACE` preserves language and the exact Python argument/return descriptors;
changing language or signature requires DROP/CREATE. DROP/CREATE receives a new
identity. Old Python demo rows without a current revision head, unsupported
definition/SDK/plan contracts, and corrupt revision heads fail closed before
user code runs. They are not auto-migrated. No query resolves a mutable `latest`
revision or takes source from an executable plan.

## SQL compatibility, plans, and migration

The shared revision catalog is additive to the existing SQL UDF contract.
Shutdown upgrade replaces every binary before services resume. When historical
catalogs or snapshots lack `mo_function_revisions`, SQL UDFs retain the legacy
`mo_user_defined_function` row path. When the revision catalog exists, writers
publish the compatibility row, immutable revision and active head in the same
caller-owned transaction, and readers use the selected revision. No runtime
protocol floor selects between these paths; only persisted schema availability
and validated catalog contents do.
A non-zero head with a missing or malformed revision is a catalog error; it is
never silently repaired or synthesized. The SQL UDF language, body, security,
and evaluation semantics remain owned by the existing SQL path. The Python
demo's old execution behavior is not a compatibility promise.

Catalog compatibility follows the official [release-boundary contract](20261028-catalog-upgrade-407.md), revised by [main consolidation](https://github.com/matrixorigin/matrixone/commit/3f484ec428b2fdaeda333c82b8d562fdb5dbe71a).
The current `4.0.7` is the pending target for released 4.1/4.2 deployments,
not a released immutable migration. Its existing 27 tenant and 17 cluster
entries retain their owners and ordering. The nine idempotent shared-routine
entries append to that tenant list after the existing SQL UDF argument-type
repair, yielding 36 tenant entries and offset 53. The three official SQL task
cluster additions retain their ownership, defaults and ordering alongside the
routine tenant entries. The predecessor signature-index check recognizes a
validated descriptor index as its completed successor, so restart does not recreate/drop the retired index.
Both checks use the existing definition and physical-index validator. Each entry
uses the bounded tenant walker and caller-owned transaction rules. No 4.0.18/19/20
successor is registered and no migration from an unreleased main layout is
promised. Released 4.0.6 effects remain unchanged; the target becomes immutable
when released.

Pinned v4.1.0 (`c58a0e62c382b3fefe8eb9ddbd2ad8d18d100b7d`, catalog 4.0.1)
and v4.2.6 (`71498157cc21f833b8e717f45d50d1f926be3134`, catalog 4.0.6)
UDF table definitions exercise the real login upgrade and replay while preserving
legacy SQL results. These are catalog-shape controls, not a claim to have run
those historical server binaries. The original task owner still controls CDC
admission, paged progress, rollback, retry, restart and completion caching.
A failed entry cannot stamp account completion or cache success. Existing main
protocol admission remains unchanged; there is no new routine feature gate.

Missing, partial and complete routine schemas converge through the existing
idempotent checks. Repair metadata does not require a feature protocol version.
`Prepare` only selects `mo_catalog` and performs no DDL. Python DDL probes the
required tenant schema and refuses execution until it is present. Cached/prepared
plans still validate exact catalog identity and namespace; physical evaluators
still validate account, descriptors and the external worker contract.

The shared `Query` protobuf preserves official `correlation = 19`,
`integer_precision = 20`, `select_lock_references = 21`, and
`execution_dependent_access = 22`, `local_runtime_filter_domains = 23`, and `enum_set_result_types = 24`;
this PR uses the next free field, `routine_dependencies = 25`. All seven survive
serialization and generated descriptor lookup; deep-copy preserves independent
local-domain targets, lock and routine identities without aliasing, and retains
the official execution-dependent access flag.
Official main `12679d7993eca1fb5355711eeb60e30ee522592f` owns field 24 for
output-aligned declared ENUM/SET domains, so the unmerged routine envelope moves
to 25. Both metadata contracts survive serialization and independent deep-copy.
Earlier candidate routine tags 20/21/22/23/24 are replaced, never
interpreted as aliases of official fields with different semantics.
Cached-plan admission retains the official cancellation check after metadata
validation and preserves the existing parsed-statement and transaction owners.
Routine dependencies belong to executable plans and in-memory cache/prepared
validation. Catalog revisions persist typed definitions and fingerprints,
not this Query envelope. Rebuild plans and sessions on the supported full-cluster
shutdown upgrade; old unmerged PR plan/cache blobs are not a persistence or
mixed-binary compatibility contract. Routine metadata introduces
no placement, destination capability probe, stream floor or receiver version
gate. Unrelated existing gates, including dependent programs, remain unchanged.
The read-only `GetPythonUdfStatus` uses query method 48, request field 50 and
response field 51 without a feature-version check. Upstream
`CountCachedObjectFiles` uses method 47, request field 49 and response field 50.
Session KILL/disconnect methods 45/46 retain their existing capability 120.
External worker capability negotiation remains a separate exact-contract check.

The migration has no down handler. Do not manually remove the revision table,
columns, or index, and do not claim that restoring an old binary restores Python
execution. Binary rollback after applying this catalog migration is not a
supported recovery path in this contract. In-cluster mixed binaries and binary
downgrade are unsupported; no per-feature admission state is maintained for them. Python definitions must remain intact and
require a current-contract binary to execute. The current evidence does not
include a tested downgrade after Python definitions have been written.
Historical skipped upgrade lanes are not claimed as passing evidence; persisted
legacy catalog and same-contract restore behavior retain their explicit tests.

Historical routine restore first inspects `sql_mode` in the source account at
the selected snapshot, before dropping or replacing target rows. Only a proved
missing column uses the released `PIPES_AS_CONCAT` default; metadata errors fail
before mutation. Stored procedures retain the official current-schema path.
For UDFs, complete descriptor/heads are preserved when present, revision-only
snapshots retain their heads, and older snapshots get explicit zero/empty
identity fields. Immutable revision rows retain the existing language-specific
validation. This projection does not claim arbitrary historical SQL parser
semantics are preserved across released versions.

Current-contract snapshot restore preserves the selected revision and
republishes its artifact into the destination account's namespace. The SQL
control function and source-account isolation are covered in
[`snapshot_restore.sql`](../../test/distributed/cases/udf_python/snapshot_restore.sql).
Cross-version restore and downgrade are outside the evidence and remain
unsupported until tested. Restore must not synthesize a revision from a legacy
Python row.

The plan contains a typed `RoutineCall`, an exact `FunctionRef` (account,
database, identity, revision, namespace), a typed implementation oneof, and a
dependency envelope. Python source is not embedded in the executable plan.
Plan reuse validates both the exact selected revision and a fingerprint of the
complete same-name overload namespace across SQL and Python. The dependency
closure is capped at 1,024 routines and 1 MiB. This invalidates prepared/cache
plans when a newly added overload changes binding, even if the previously
selected identity still exists. Plans without the namespace fingerprint rebind;
an overflowed namespace read makes the plan non-reusable rather than accepting a
truncated fingerprint. Execution uses the bound exact reference and never
resolves by name. Namespace validation reads at most 65,536 candidates (one
extra detects overflow) and 64 MiB of decoded metadata; on overflow it forces
rebind without rejecting otherwise valid SQL.

## SQL evaluation and result semantics

`ExternalRoutineEval` is a physical expression evaluator in the existing MO
expression framework. The parent supplies the batch and CASE/selection mask;
the evaluator runs each bound argument expression, including planned casts,
once under that mask, applies
`RETURNS NULL ON NULL INPUT`, compacts selected rows, validates the returned
Arrow schema and SQL value domain, then scatters results to original row
positions. Unselected CASE branches are not invoked. Python's default
volatility prevents planning-time constant folding. Empty input, a batch with
no rows selected, and a batch whose rows are all removed by strict NULL
filtering return locally without acquiring Gateway K, a worker group, or a
ledger entry. Zero-argument VECTOR calls receive `ctx.num_rows` for output
shape.

The ordinary Python BVT includes SELECT, WHERE, JOIN ON/outer-join predicates,
aggregate arguments, window ordering, nested calls, INSERT/UPDATE/DELETE, and
failure atomicity. It also covers scalar/vector modes, NULL policies, create,
replace, exact-overload invalidation, drop/recreate, Arrow compute, and
current-contract account restore. These are current tested placements; this
contract does not claim every possible SQL syntactic position without a case.

## Flight protocol and terminal ownership

Gateway is a CN library; the worker is the Flight server. There is no separately
deployed Gateway daemon. The current capability vector must match exactly
(wire protocol 1, ABI/adapter/SDK/definition/plan/type contracts, tzdata,
modes, NULL policies, frame/handler limits, and worker lease epoch). The worker
advertises `window_batches=1` and `cumulative_ack=false`. A mismatch fails
before handler execution; there is no old-worker fallback. Control envelopes
are limited to 1 MiB, JSON nesting to 64, and each fencing ID component to
256 bytes.

After admission reserves the group/member, K, and ledger, the Gateway opens the
exchange. With W=1, each non-final batch follows
`InputBatch(i) → InputConsumed(i) → ResultBatch(i) → AcknowledgeResults(i)`
before the Gateway sends batch `i+1`. After sending the final
`InputBatch(last_seq)`, the Gateway sends `EndInput(last_seq)` and half-closes
its send direction; it then receives the final `InputConsumed`, result, and ACK,
followed by `Finish → AcknowledgeFinish(finish_id) → terminal success`.

`EndInput` closes only the input direction; Flight send-half-close is normal
and the result direction remains readable. `InputConsumed` returns ownership of
the corresponding input backing. The result slot remains charged until it has
been validated and materialized in MO. W=1 permits one batch of progress at a
time. Finish is valid only after EndInput and acknowledgement of all result
sequences. The worker freezes success only after accepting the idempotent
Finish acknowledgement. If the ACK was accepted but its response was lost, the
Gateway retries only that same idempotent ACK; if confirmation remains unknown,
it reports `FINISH_UNCONFIRMED`. It never retries Open or replays work that may
have reached STARTED.

The CN Gateway owns K, group/member admission, and its terminal ledger. A
member releases only its own resources; the group owner releases the group and
reservation. The current integration uses one invocation member per group.
Empty and all-NULL work is completed locally by the evaluator, without a remote
group. For admitted work, partial Open, cancellation, and close have one owner
and a terminal outcome. The worker owns H, child process/session cleanup, and
its own ledger. Generation/lease fences reject stale callbacks and messages. A
terminal TTL alone never grants a new execution epoch.

The external capability contract requires `group_identity_contract=expiring-v1`.
A transport group is `py1/<not-after-unix-ms>/<canonical UUID>`, issued for ten
minutes and renewed by the evaluator with five minutes remaining. Statement,
account and invocation identities remain separate. The deadline is inseparable
from the group ID: changing it creates a new identity. Every new Open rejects
legacy, malformed or expired group identities before resource admission. A
higher epoch or different invocation ID cannot reopen an expired group.
Gateway and worker collect only inactive closed fences after this deadline;
active invocations and pending cleanup retain ownership even past expiry.
Terminal records additionally retain their existing TTL before collection.
Each owner advances its prior logical admission time by nonnegative monotonic
elapsed time, then takes the maximum of that result and current wall time.
This keeps retirement progressing even after a forward clock jump and rollback;
rollback cannot resurrect a retired identity. Admission rejects deadlines more
than fifteen minutes ahead (ten-minute lease plus five-minute skew allowance),
so even producer clock errors cannot pin accepted fences indefinitely.
Clock skew may reject a group early; it never authorizes replay after
local retirement. Worker restarts retain the existing instance-lease fence.
Finite retention windows may still cause temporary resource exhaustion under
load; completion no longer consumes permanent lifetime group capacity. This
contract does not add authentication, a new scheduler, MORPC gates or retries.

On cancel, timeout, or transport failure, Gateway cancels/closes the exchange before returning its
local K or ledger ownership; the worker retains H and cleanup ownership until
the child is terminated and reaped. STARTED work is not transparently replayed.

An unexpected managed worker exit leaves the CN and ordinary SQL running.
Python calls report a runtime or transport failure while the worker endpoint
is unavailable. The launcher does not automatically restart the worker.

Worker handler children are process-group scoped and must be terminated and
reaped by the worker's cleanup owner before H is returned. A failed or partial
cleanup retains bounded cleanup ownership instead of releasing H early. Linux
process-tree failure tests provide implementation evidence; this process model
does not confine a handler's access to the host or its Python heap.

## Resource budgets and trust boundary

Zero in an enabled CN client config means the runtime default, not unlimited.
The current defaults are:

| Resource | Owner and default | Contract |
| --- | --- | --- |
| K, active invocations | CN Gateway: the worker's advertised H; 8 until the CN has the worker's capabilities, and after a worker restart until it has them again | `max-active-invocations` overrides it. Non-blocking admission for nonempty calls before artifact reads. The slot is held through preparation and any exchange. |
| In-flight result bytes | CN Gateway: 2 GiB per CN (`max-inflight-result-bytes`) | A call reserves its largest possible result (the per-invocation limit when a result has variable width) before it takes a K slot, and waits within its deadline when the budget is full. |
| W, stream window | Gateway/worker: 1 batch | No multiple in-flight batches or cumulative ACK. |
| H, running calls | Worker: one per CPU the worker may run on, at least 8; H per account, H/2 per owner (`handler-slots`) | Advertised in version 2 capabilities (version 1 still reports 8/8/4); admission is all-or-nothing. |
| P, live handler children | Worker: 2H, half of them per account (`pool-children`) | At P, the least recently used idle child is killed first; when every child is active the call fails as when H is full. |
| Child retirement | Worker: 60 s idle, 10 min age, 65,536 batches or 64 GiB of work (`pool-idle-time`, `pool-max-age`, `pool-work-batches`) | Checked when a call ends and by the pool's maintenance thread. |
| Child memory | Worker: 2 GiB per child (`child-memory`); a quarter of the worker's memory limit for the pool (`pool-memory`) | Resident memory is sampled when a reusable child returns to the pool. A child over its limit retires. Over the pool limit, idle children retire in least recently used order. |
| Execution groups | Worker: lease of at least the request timeout and the idle time; H/2 pinned groups per account (`pool-pinned-per-account`) | Reset, Free and cancel send `CloseGroup` asynchronously; it never delays a statement, and the lease ends a group whose close is lost. |
| Batch | CN/worker: 16 MiB and 65,536 rows | Each Arrow batch is bounded before transfer. |
| Invocation | CN/worker: 1,048,576 rows; CN result: 256 MiB | Result bound is per invocation; the in-flight budget bounds their sum. |
| Request | CN: 30 s default; worker ACK: 60 s | Configured handler timeout and protocol ACK timeout have distinct owners. |
| CN terminal state | 8,192 entries, 8 MiB, 10 min | Active entries plus tombstones and separately reserved closed-group fences are bounded. |
| Worker terminal state | 10,000 entries, 16 MiB, 5 min | Independent bound; worker values intentionally differ from CN values. |
| Worker pending cleanup | 10,000 invocations | Derived from worker ledger capacity; cleanup failure retains ownership rather than releasing H. |

The worker reads child RSS in bytes from `/proc/<pid>/statm` on Linux and
from the system process API in macOS development and test environments. RSS
sampling on other platforms is best effort. An unavailable sample counts as
zero, which can underestimate the pool's resident memory.

The in-flight result budget bounds the result vectors of running calls, whatever
K is; it is not a process-wide RSS limit. Arrow/IPC, pickle/pipe,
temporary snapshots, materialization, Python heap, queues, file descriptors,
and child processes have different owners; wire-byte limits do not cap arbitrary
Python heap growth. New artifact publication is capped at 1,024 immutable
backing-store-wide account/digest reservations (at most 1 GiB of new source
plus bounded markers). Existing pre-admission objects remain readable. Slots
are never recycled by rollback, replace/drop, or restore: shared revisions and
snapshots may still reference them. Cross-account restore consumes new identities;
reusing an existing identity consumes no additional slot. This lifetime budget
is not a total FileService quota or retrospective garbage collection.
The CN's completion retention is longer than the worker's (10 versus 5 minutes);
the limits are compatible, not equal. The CN retains its own terminal/group
fences and never transparently resends STARTED work after a worker tombstone
expires.
The adapter is unisolated, Flight has no TLS/authentication in this stage, and
the fencing tuple is not an authentication token. These limits support
test/development correctness and backpressure, not hostile-code containment.

## Evidence and remaining limits

| Contract | Evidence on the reviewed branch/head | Status |
| --- | --- | --- |
| Shared revision schema and shutdown-upgrade behavior | `pkg/bootstrap/versions/v4_0_7/routine_upgrade_test.go`; `pkg/frontend/python_udf_catalog_test.go`; prepared, evaluator and remote payload regression tests | Schema-based historical SQL compatibility, malformed-head rejection, normal revision publication, evaluator execution without protocol state, and no routine-only destination probes. Real first-login repair uses pinned released 4.1/4.2 UDF catalog shapes, preserves legacy SQL results, and verifies idempotent replay. External ABI/Flight negotiation remains independently tested; old per-feature rollback assertions are superseded. |
| Exact FunctionRef and overload invalidation | `pkg/frontend/routine_plan_validation_test.go`; `pkg/frontend/routine_namespace_test.go`; `test/distributed/cases/udf_python/overload_namespace.sql` | Unit and SQL prepared-plan cases present. |
| SQL expression placement and result semantics | `pkg/sql/colexec/external_routine_eval.go`; `test/distributed/cases/udf_python/relational_positions.sql`, `dml_positions.sql`, `vector_mode.sql` | Physical evaluator and ordinary BVT cases present. |
| Current-contract restore | `pkg/frontend/clone_database_source.go`; `pkg/frontend/snapshot_catalog_restore.go`; `snapshot_restore.sql` | Same-contract account restore case present; cross-version restore not verified. |
| Flight state, ACK, cancellation, resource limits | `pkg/xcall/remote/client_test.go`, `client_admission_test.go`, `capability_lifecycle_test.go`, `pkg/xcall/remote/remotetest` (conformance), `pkg/udf/python/runtime_integration_test.go`, `pkg/udf/python/worker/test_worker.py`, `test_watchdog.py` | Unit, process, and real Flight cases present; this design does not substitute for implementation/lifecycle review. |
| Historical CI at the reviewed implementation baseline | PR #29152 baseline `9847da80d6c7096cb0460e46a5cf710e9714af3a`; [MatrixOne ALL CI run 35953275189](https://github.com/matrixorigin/matrixone/actions/runs/35953275189) passed | Exact-head run 35988821412 is tracked separately; its UT coverage producer failed, so it is not passing coverage evidence. Upgrade-compatibility checks skipped; no downgrade evidence. |

The reviewed change is not declared production-ready. Artifact GC/total-storage
quota, cross-version migration rollback/restore, authenticated transport, and
sandboxing remain explicit limits. The owner-approved acceptance is limited to
the test/development stage. It closes the feature-owner scope record for that
limited stage; it does not close the independent Architecture or SQL/Planner
approval gate, which remains pending in the approval record. Implementation and
lifecycle review, as well as any broader enablement, remain separate decisions.
