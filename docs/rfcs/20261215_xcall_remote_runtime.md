- Status: draft
- Start Date: 2026-12-15
- Authors: fengttt
- Implementation PR:
- Issue for this RFC: #34808

# XCall runtimes: one calling interface for every UDF; Python over Arrow Flight with a warm handler pool

# Summary

XCall (#34224) is MatrixOne's one calling interface for functions that are
not written in Go: `Call(in, out []Vector)` over one batch. Today it has native
runtimes only (C, CUDA). This RFC adds a **remote** runtime: the call is sent
to a server over Arrow Flight (gRPC + Arrow). The runtime knows nothing about
the language of the server. The Python UDF worker becomes one server
implementation, and a server written in Java (or anything else) works if it
speaks the same contract.

In the same change, the Python worker stops starting a new Python process for
every call: it keeps a **warm pool** of handler processes and reuses them
across calls and statements of the same function, account and principal.

Starlark and jq, the UDF languages that run inside the CN, move onto the same
interface as a third kind of runtime, **in-process**. Every UDF that executes
as a function then runs through one evaluator, and a new UDF execution
environment is one more runtime registered by language. SQL UDFs are inlined
by the planner and stay so.

C UDFs (#34644) are the native runtime's UDF languages: `LANGUAGE LIB` calls a
function in a shared library loaded with purego, and `LANGUAGE C` compiles C
source in the CN with libtcc (a JIT). Both are called batch by batch through the
XCall interface, which gains a per-instance context; for a function written
per row, a tcc-generated wrapper runs the loop.

Every UDF language gets the two modes Python has today, chosen with the
existing `MODE` clause: `SCALAR` (the handler is called once per row, the
default) and `VECTOR` (the handler is called once per batch with whole
columns). Starlark, jq and C gain `VECTOR`; C gains `SCALAR` through a
generated loop.

Existing UDF definitions, SQL and configuration keep working.

# Motivation

**Process per call.** `ExternalRoutineEval` makes one `Gateway.Execute`, one
Flight `DoExchange`, per batch (about 8192 rows). For each exchange the worker
starts `python worker.py --execute-handler` plus a `watchdog.py` process. The
child imports pyarrow, compiles the UDF source, serves the call and is killed.
Reuse exists only inside one call's "burst" (64 batches, 64 MiB or 30 s), but
the Gateway splits a call into Arrow batches only above 65,536 rows or 16 MiB,
so a normal call is one batch and gets its own child. A 1M-row scan starts
about 122 handler children and 122 watchdogs.

**Four call paths.** The `_xc` builtins (`newXCallOp`,
`pkg/sql/plan/function/cxcall.go`), Python UDFs (`ExternalRoutineEval`),
Starlark UDFs (the hidden builtin `__mo_starlark_udf`) and jq UDFs
(`__mo_jq_udf`) each implement NULL handling, result ownership, reset and free,
and the last three each have their own code for several return values. The C
UDFs that XCall was designed for, and the UDAs of #34391, would add more. One
evaluator over one interface serves all of them.

**Python in the protocol.** The Flight protocol between the CN and the worker
is not Python-specific in substance (Arrow batches, sequencing, fencing,
limits), but its open payload carries Python fields (`handler`, `source`,
`sdk_version`, `environment_digest`) and its actions are named
`GetPythonCapabilities` and `ValidatePythonDefinition`. Separating the generic
contract from the language's definition lets other servers implement it.

# Goals

1. One function-call interface for every UDF runtime and the native kernels:
   native (C, CUDA), remote and in-process,
   `Call(ctx, in, out []xcall.Vector)`.
2. A remote runtime that is Arrow Flight with a language-neutral protocol. The
   CN has no Python-specific code on the call path; Python is configuration
   (which endpoint serves `LANGUAGE PYTHON`) and a definition schema.
3. No copy that the current Python path does not already do, and fewer where
   the layouts allow it (section 4).
4. A warm handler pool in the Python worker.
5. Existing configuration keeps working unchanged.
6. A new UDF execution environment is one runtime registered by language. The
   catalog, the binder, privileges, several return values and, later, UDAs do
   not change.
7. Every UDF language offers a per-row (`SCALAR`) and a per-batch (`VECTOR`)
   mode, chosen by the same clause.
8. No performance regression for any existing function: Python, Starlark, jq
   and the `_xc` kernels are as fast or faster, in time and memory, in every
   phase (Testing, "Regression gates").

# Non-goals

- Sandboxing. The worker remains process hygiene, not a security boundary.
- A Java (or other) server. The protocol and its conformance tests make one
  possible; none is written here.
- SQL UDFs and SQL table functions. The planner inlines them; there is no call
  to make.
- UDA state handles. This RFC defines the hook (a child pinned to an execution
  group, section 5.4); #34391 uses it.

# Design

## 1. The interface

```go
// pkg/common/xcall: backend-neutral. No grpc or arrow imports here.
type Callable interface {
    // Call evaluates one batch. Every input and output has the same row
    // count. in and out are values (XCVector mirrors), not pointers.
    Call(ctx context.Context, in, out []Vector) error
    // Reset is called at statement end: drop per-statement bindings,
    // keep reusable buffers.
    Reset()
    // Free releases outputs and anything the runtime holds for this
    // function instance. Idempotent.
    Free()
    // RetainedBytes is memory the callable holds outside the operator's
    // mpool accounting.
    RetainedBytes() uint64
}
```

- **Native backend**: today's `Func` (a symbol resolved with purego). It
  ignores `ctx`: a running C kernel cannot be interrupted, though it may poll
  its XCall context's cancel flag (9.1). Errors are the SDK codes with the
  message from that context.
- **Remote backend**: bound from the function's catalog definition plus the
  statement context, not looked up by symbol. Errors pass through unchanged
  (`RESOURCE_EXHAUSTED`, a user exception's message, deadline), not mapped to
  int32 codes.
- **In-process backend**: a Go interpreter in the CN (Starlark, jq; section
  8), bound from the catalog definition like the remote backend.
- **Runtime registry**: a runtime is chosen per function, by its language.
  `C`/`CUDA` resolve symbols as today. Any language configured with a remote
  endpoint (section 6) resolves to the remote runtime. Starlark and jq resolve
  to their in-process runtimes. The registry and the `Runtime` interface below
  land in phase 4 with their first users: until then the only native callers
  are the `_xc` kernels, which pick C or CUDA by the `cl_runtime` session
  variable, not by a function's language.

A UDF runtime registers one implementation of:

```go
type Runtime interface {
    Language() string
    // Validate checks a definition at CREATE FUNCTION: syntax, and the
    // argument and return types the language supports.
    Validate(ctx context.Context, def Definition) error
    // Fingerprint is the integrity key of a catalog revision.
    Fingerprint(def Definition) (string, error)
    // Bind makes the callable for one function instance in one statement.
    // want lists the outputs the call site uses (f(x).k uses one); a
    // runtime need not produce the others.
    Bind(ctx context.Context, def Definition, stmt StatementContext, want []int) (Callable, error)
}
```

Runtimes whose outputs are Go vectors (remote, in-process) also implement:

```go
// GoOutputs gives the evaluator the vectors behind out, so it can return
// them without a copy (section 4).
type GoOutputs interface {
    Output(i int) *vector.Vector // valid until the next call
    Detach(i int) *vector.Vector // transfer mode: the caller owns it; a new one is made next call
}
```

In-process runtimes also implement:

```go
// VectorCallable receives the evaluator's argument vectors unchanged: no
// xcall.Vector is built and no view is made (section 8).
type VectorCallable interface {
    CallVectors(ctx context.Context, in []*vector.Vector, out []Vector) error
}
```

The evaluator checks for these interfaces once, when it binds the function,
not per batch.

| Kind | Languages | Found by | Outputs owned as |
|---|---|---|---|
| native | the `_xc` kernels; `LANGUAGE LIB` and `LANGUAGE C` (section 9) | symbol, purego; JIT by libtcc | SDK `malloc` buffers |
| remote | Python (and others served over Flight) | language → endpoint | runtime's mpool vector |
| in-process | Starlark, jq | language → Go implementation | runtime's mpool vector |

**Output ownership** changes from "the SDK owns outputs" to "the runtime that
filled an output owns it". The native runtime owns `malloc` buffers, freed by
`XCall_FreeVec`, as today. The remote and in-process runtimes own mpool
vectors (section 4). `Free` goes to the owning runtime.

**As built (phase 4).** The registry is `pkg/xcall/registry`; Starlark and jq
are its first runtimes. They need neither the statement context nor `want`
when they bind, and the evaluator already reuses its result vector across
batches and scatters a partial selection back, so the interface that landed is
narrower than the one above: `Fingerprint(body, argTypes, returnType)`,
`Bind(ctx, def)`, and a `Callable` whose `Call` takes the evaluator's argument
vectors and result wrappers directly (the `VectorCallable` form; a nil output
is a value the call site does not use). An in-process runtime's outputs are
therefore the evaluator's own vectors, and `GoOutputs` is not needed. The
remote and native runtimes keep the interfaces of phases 1 to 3.

## 2. One evaluator

The builtin function executor (`FunctionExpressionExecutor`) is the one
evaluator. A call backed by a `Callable` runs in it like any builtin: its
evaluation function calls the `Callable`. A separate evaluator type would drop
out of the places in `pkg/sql/colexec` that recognise the builtin executor:
parent constant folding (`tryFoldParameter`), the constant and decimal-chain
optimizations, and the row-alignment checks of partial selection. The
evaluator owns, once: argument evaluation and casts, row selection, STRICT
NULL handling, the execution group, result ownership under the
`ExpressionExecutor` contract (section 4), `ResetForNextQuery`, `Free` and
retained bytes.

- Phase 1 puts the `_xc` kernels on a `Callable` (they were builtins and stay
  so). Phase 2 binds a Python routine call to a builtin executor over the
  remote runtime's `Callable` and deletes `ExternalRoutineEval`; phase 4 does
  the same for Starlark and jq.
- A `Callable` may return its own output vector: the executor returns it
  instead of its result wrapper's, so a runtime's output is the result with no
  copy (section 4).
- Remote, Starlark and jq calls are volatile, as today, so they are never
  folded.

Today the builtin executor (Starlark, jq, `_xc`) and `ExternalRoutineEval`
(Python) handle these differently, and the builtin executor is the faster one.
Every runtime gets the builtin executor's machinery, so none pays more than
today:

- **Partial selection** (a call under `CASE`, for example) uses the builtin
  executor's `evalSelectedRows`: per-instance buffers reused across batches,
  `UnionByMask` for fixed-width arguments, `AreaBorrowingGather` for varlena
  arguments (long values are borrowed, not copied), and
  `ScatterByMaskTakingArea` for the result. Today `ExternalRoutineEval`
  allocates new vectors every batch (`NewVec` + `Union`), copies varlena
  payloads, and scatters with `UnionOne` per row; that path is deleted.
- **Constant work per batch when no row is removed.** The evaluator checks the
  selection and the arguments' NULL bitmaps a word at a time, and allocates
  nothing per batch. Today `ExternalRoutineEval` walks every row to build
  `selectedRows`, and per batch rebuilds the statement context from a map,
  re-attaches the execution group, and allocates the call tuple, the
  `Invocation` and the `SecurityFrame`. For Python that is noise next to a
  round trip; for a C function at about 1 ns per row it would double the cost.
  Per-statement state is built once, by the runtime's `Bind`; per-call
  identity (the group epoch) is a counter.
- **Constant folding.** The builtin executor folds a deterministic call
  whose arguments are all constant, once per statement, and lets its parent
  fold too; an `_xc` kernel keeps both.
- **STRICT NULL handling depends on the runtime**, declared at `Bind`:
  - native: NULL rows are not removed. The function handles them in its own
    loop (`MODE VECTOR`), or the generated wrapper skips rows with a NULL
    argument and marks the result NULL (`MODE SCALAR`, 9.3). No copy.
  - remote: NULL rows are removed before the call, so they do not cross the
    wire, with the same gather and scatter as partial selection.
  - in-process: Starlark and jq are called on NULL input; a STRICT function
    in a future in-process language would be handled as for remote.

**Modes.** `MODE SCALAR | VECTOR`, which today only `LANGUAGE PYTHON` accepts,
is accepted by every UDF language, with `SCALAR` the default as for Python:

| Language | `SCALAR`: the handler is called per row | `VECTOR`: the handler is called per batch |
|---|---|---|
| Python | `handler(ctx, a, b)`, Python values | `handler(ctx, a, b)`, pyarrow arrays; `ctx.num_rows` |
| Starlark | `main(a, b)`, Starlark values | `main(n, a, b)`, frozen lists of `n` values (8) |
| jq | `.` is `[a, b]`; `$a`, `$b` are values | `.` is the array of `n` rows `[a, b]`; `$a`, `$b` are columns (8) |
| C, LIB | a C function of fixed-width values, looped by a generated wrapper (9.1) | an XCall function over `XCVector` columns (9.1) |

Either way the evaluator calls the runtime once per batch; the mode decides
how the runtime calls the user's code. A `VECTOR` handler returns one value
per input row, in order, and each output row must depend only on its own
input row: how rows are split into batches, and which rows a batch holds
after selection, is not part of the contract and changes from run to run.
The mode is part of the definition, so the fingerprint covers it. Stored
`SCALAR` definitions do not record it, so their fingerprints do not change.

## 3. The remote runtime and its protocol

### 3.1 Code layout

```
pkg/common/xcall              Callable, Vector, runtime registry, native backend
pkg/xcall/remote (new)        the Flight client: today's Gateway without the
                              Python fields, the MO <-> Arrow conversion
                              (pkg/udf/python/arrow.go), the call protocol
                              (pkg/udf/protocol), admission, deadlines,
                              fencing, group lifecycle
pkg/udf/python                the Python definition schema (building and
                              validating the definition object) and the worker
pkg/udf/starlark, pkg/udf/jq  the in-process runtimes (section 8), moved out
                              of pkg/sql/plan/function
```

### 3.2 Open payload

Today's `OpenInvocation` payload is split into the fields the runtime
understands and one object only the server reads:

| Generic: the remote runtime builds and checks these | Server-specific: `definition` |
|---|---|
| `function_ref`, `language`, `definition_fingerprint` | Python: `handler`, `mode` (SCALAR/VECTOR), `artifact_digest`, `sdk_version`, `adapter_version`, `abi_contract`, `environment_digest`, `definition_schema_version` |
| argument and return types: Arrow schema with `mo.udf.type` metadata | |
| `null_policy`, `may_error`, `security_mode`, `leakproof`, `callsite_id` | |
| statement context, security frame, fencing tuple, sequences | |
| batch and call limits, handler timeout | |

The definition fingerprint keeps covering both columns, so a changed
definition is a new function to the server.

**Several return values.** Since #34714 a routine may return several values
(`RETURNS (t1, ..., tN)`), and a call selects one with `value_index`, so
`f(x).1` and `f(x).2` are two calls. Today the worker computes every value and
ships only the selected one. In version 2 the open payload lists the outputs
the call site wants (`want`, from `Bind`); the server ships exactly those, one
Arrow column each, and the CN decodes only those. `f(x).k` therefore ships
one column, as today. Sharing one call between `f(x).1` and `f(x).2` over the
same rows would want both; that is a planner change outside this RFC.

Code artifacts stay content-addressed blobs that the CN resolves and ships;
what a blob means is the server's business.

### 3.3 Actions and handshake

| Today | Generic |
|---|---|
| `GetPythonCapabilities` | `GetCapabilities`: protocol versions, and for each language served, its definition-schema versions and limits |
| `ValidatePythonDefinition` | `ValidateDefinition(language, definition)` |
| (none) | `CloseGroup(group_id, last_epoch)`: section 5.4 |

`AcknowledgeResults`, `AcknowledgeFinish` and the exchange messages
(`OpenInvocation`, `InputBatch`, `EndInput`, `InputConsumed`, `ResultBatch`,
`Finish`, ...) are already language-neutral and stay.

### 3.4 Versions

The split payload and the new actions are protocol version 2. The CN uses
version 2 when the server advertises it. The Python worker of this release
serves both 1 and 2, so the worker can be upgraded before the CNs. The CN of
this release speaks 2 only; it refuses a worker that does not advertise 2,
with a message that names the worker version needed and says to upgrade
workers first. The embedded worker role (`[python-udf-worker]` in
mo-service) upgrades with its binary; an external worker (the Docker image)
must be upgraded before the CNs.

### 3.5 Language neutrality, tested

- An in-process Go Flight server implementing a trivial test language (echo,
  add one, fail, sleep) backs the remote runtime's unit tests, so they do not
  need Python.
- A protocol conformance suite (open, batches, flow control, cancellation,
  deadline, fencing, group close, error shapes) runs against any server: the
  Go test server and the Python worker now, a Java server later.

## 4. Data path and copies

Today, when no row is removed by selection or STRICT, the Python path decodes
the Arrow result directly into the evaluator's result vector. The refactor
must not add a copy from a runtime's output to that vector.

**Outputs, remote.** The remote runtime allocates its output vectors from the
statement mpool and decodes each Arrow result straight into them; `out[i]`
describes that vector. The evaluator returns it:

- `Eval`: the vector itself. The `ExpressionExecutor` contract is "read-only,
  valid until the next `Eval`", which holds.
- `EvalWithoutResultReusing` (ownership goes to the caller): the runtime
  detaches the vector and allocates a new one on the next call. No copy.

The decode is the one copy: from the gRPC message buffer into MO's layout. The
received buffers are not aliased into MO vectors: that memory is outside mpool
accounting and its lifetime is tied to the gRPC message.

**Outputs, native.** `Eval` returns a read-only view (nil mpool) over the SDK's
output buffers. `vector.NewVecWithData` builds a read-only vector over outside
data and area but has no null bitmap, so phase 1 adds a constructor for a
read-only vector whose null bitmap is outside memory too (no new `Vector`
field). `EvalWithoutResultReusing` copies into an mpool vector, because
`malloc` memory cannot become an mpool vector. Its callers are spill,
`mergeorder` and `mergetop`, so the copy is rare; it is accepted.

**Inputs, remote.** Every argument arrives as an `xcall.Vector`, with its class
(FLAT, CONST or DICT) intact:

| Input | Sent as |
|---|---|
| int, uint, float, decimal128 | the MO data buffer wrapped as an Arrow buffer, no copy; only the validity bitmap is built (MO sets a bit per NULL, Arrow per valid row) |
| DICT | an Arrow dictionary array: the code buffer wrapped, the dictionary converted once. The server decodes it before user code sees it (pyarrow `dictionary_decode`), so handlers see plain arrays as today. |
| CONST | expanded to the batch length |
| strings, bool, date, datetime, timestamp, decimal64, the rest | converted as today (`arrow.go`): the layouts differ |

The remaining copy is the Flight serialization itself.

The views and Arrow buffers the remote runtime builds from its inputs are
per-instance and reused across batches; `NativeView`'s clean copy of a
shifted read-only NULL bitmap goes into a reused per-instance buffer. Nothing
is allocated per batch on this path that today's path does not allocate.

**Selection.** Compaction and scatter run only when rows are removed. Then
they are needed: the server must not see unselected rows.

## 5. Warm pool in the Python worker

### 5.1 Key

`(account_id, principal, definition_fingerprint)`. The principal is today's
`user:<id>/role:<id>` from the security frame, the same key the per-owner
quota uses. A child is never shared across accounts, principals or
definitions. `CREATE OR REPLACE FUNCTION` or a new environment gives a new
fingerprint; the old children age out.

### 5.2 Two budgets

- **Active slots**: H per worker. Each active slot is one CPU-bound Python
  process, so H follows the CPUs the worker may run on: H = max(8, CPUs),
  where CPUs is `len(os.sched_getaffinity(0))`, else `os.cpu_count()`. Today
  H is a constant 8, so a small host keeps today's value and a large one gets
  a slot per CPU. Per account H, per principal max(1, H / 2), the same ratios
  as today. A slot is held only while a call runs on a child, and released when
  the exchange ends. Acquisition stays non-blocking.
- **Live children**: P per worker (default 2 × H), and a per-account cap so
  one tenant's idle children cannot fill the pool.
- **Worker memory**: an idle Python child with pyarrow imported is about
  38 MB resident, and its watchdog about 8 MB (measured with pyarrow 24.0.0;
  shared library pages are counted in each). At P = 2 × H that is about 1.8 GB
  on a 20-CPU host and 5.9 GB at 64 CPUs before any user state, where today at
  most 8 children exist, briefly. So the pool has a memory budget,
  `pool-memory` (default 25% of the worker's memory limit: its cgroup limit,
  else the host's memory): the worker reads each child's resident size from
  `/proc/<pid>/statm` after each call, and while the total is over the
  budget it retires idle children, least recently used first. A child whose
  resident size exceeds `child-memory` (default 2 GiB) after a call is retired
  instead of returned to the pool.
- **The CN side**: each CN bounds its active calls (K, today a constant 8).
  The worker advertises H in `GetCapabilities`, and K defaults to H. Until the
  CN has the worker's capabilities, and after the worker restarts until it
  has them again, K is 8. When several CNs share one worker, their K values
  must be set so that they add up to at most H; otherwise the extra calls
  fail with `RESOURCE_EXHAUSTED`, as they do today.
- **CN memory**: a call in flight may hold a result of up to 256 MiB, so a
  larger K raises the CN's worst case (2 GiB at K = 8; 16 GiB at K = 64). A
  CN-wide budget on result bytes held by remote calls,
  `max-inflight-result-bytes` (default 2 GiB, today's worst case), bounds it
  whatever K is: a call that would exceed it waits for budget before it
  starts, within its deadline, instead of failing. The per-call limit is
  capped at the budget, so one call never holds more than all calls may,
  and a call's result is sized only once it is admitted.

To run a call, the worker takes a slot, then a child: the group's own child if
it is idle (5.4), else the most recently used idle child with the same key,
else a new one. When P is reached, it kills the least recently used idle child
first; if every live child is active, the call fails as it does today when
slots run out.

Idle children hold no slot, so a statement cannot block on its own siblings.

### 5.3 Child lifecycle

A child returns to the pool only when its pipe is clean, nothing left unread,
and the call ended in one of two ways:

- a clean finish: `Finish` acknowledged;
- a user error: an exception raised by the user's handler, or by the check of
  what it returned (wrong type, wrong length), other than `MemoryError`. Today
  the child writes the error frame and exits; now it writes the frame with a
  "user error" status and waits for the next request. The protocol framing is
  intact at that point, and the module's state is no more suspect than after
  a successful call, whose globals are kept too.

Any other ending kills the child and reaps its process group, as today: a
deadline, a cancel, a protocol or validation error raised by the worker's own
code, a `MemoryError`, or a `BaseException` (`SystemExit`,
`KeyboardInterrupt`), which already ends the child.

A pooled child is retired after:

- an idle time (default 60 s);
- a maximum age (default 10 min);
- a work budget: calls or bytes processed (today's burst limits, raised to
  leak-guard values);
- optionally, a resident-memory cap read from `/proc/<pid>/statm` after a call.

The watchdog stays one per child, so its startup is paid once per child too.
Worker shutdown kills every pooled child and its watchdog.

The child protocol changes in one place. Today the first FULL request freezes
the contract and a second one is rejected ("handler burst contract changed").
Now a FULL request starts a new call on the same child: the child checks that
its definition fingerprint is unchanged (else it is a protocol error and the
child is killed), reads the new call's statement context, identity, limits and
schemas, keeps the loaded module, and resets its per-call counters. The
source is sent only in the request that loads the module; a FULL request to
a warm child carries the fingerprint and the per-call fields. Compact BATCH
requests stay as they are.

### 5.4 Execution groups

An execution group is one evaluator in one statement; the CN already sends its
`group_id` and a per-call `group_epoch`. The worker today only fences epochs;
it never learns that a group has ended.

- **Affinity**: while a group is open, its calls prefer the child that served
  its previous call. The child goes back to the shared idle pool when the
  group closes or after the idle time.
- **`CloseGroup`**: the CN sends it from `Reset`, `Free` and cancellation. It
  is asynchronous and best-effort: it never delays or fails the end of a
  statement, and a failure is only logged. The group lease below is the
  backstop.
- **Group lease**: every call on a group renews its lease. The lease lasts at
  least the request timeout, not the pool's idle time, so a pipeline that
  waits on a slow upstream operator keeps its group. When a lease expires
  (a lost `CloseGroup`, a CN that died), the server ends the group's ties to
  its child. A group that pinned state is closed: a later call on it fails
  with a fencing error, and the server never recreates its state silently. A
  group without pinned state has nothing to lose, so its next call runs on any
  child of its key; failing it would fail a query whose client reads slowly.
- **Pinning (for #34391)**: a group that holds runtime state (a UDA handle)
  pins its child: the child does not return to the shared pool, or retire,
  until the group closes. The slot is still released between calls. Pinned
  children cannot be evicted, so they are bounded per account (default H / 2);
  a group that would exceed the bound fails with `RESOURCE_EXHAUSTED` before
  it pins, instead of filling the pool for everyone.

### 5.5 What users see

Module-level state in a Python UDF (globals, a cache, a model loaded at import)
may now persist across calls and statements of the same function, account and
principal. A child can be retired at any time, so code must rely neither on
that state persisting nor on it being fresh. `docs/design/python_udf.md` says
the worker "does not pool user heaps across invocations"; that changes.

## 6. Configuration

Existing keys keep working with today's meaning:

```toml
[cn.python-udf-client]           # CN: enabled, allow-unisolated, server-address, limits
[python-udf-worker]              # worker role: uuid, address, path, python
```

`[cn.python-udf-client]` is read as "the remote endpoint for `LANGUAGE
PYTHON`" with its limits. A new generic section maps any language to an
endpoint:

```toml
[cn.xcall-remote]
[[cn.xcall-remote.endpoints]]
language = "python"
address  = "127.0.0.1:50051"
```

Setting both for one language is a startup error unless they agree. The
worker's slot and pool settings (H, P, idle time, maximum age, work budget,
`pool-memory`, `child-memory`, the pinned bound) go in `[python-udf-worker]`,
with the defaults above. The CN's existing `max-active-invocations` keeps
working; left unset, it follows the worker's advertised H. The CN's
`max-inflight-result-bytes` goes in `[cn.python-udf-client]` and applies to
every remote language.

## 7. Observability

The runtime status snapshot gains, per worker: children spawned, calls served
by a reused child, idle, active and pinned children, the pool's resident
memory, and retirements by reason (idle, age, budget, memory, error,
eviction); per CN: calls waiting for the result-byte budget.

## 8. In-process runtimes: Starlark and jq

**Today.** A Starlark or jq call binds to a hidden builtin,
`__mo_starlark_udf(body, NULL::ret, args...)` or `__mo_jq_udf(...)`, with the
catalog body as a constant argument. Each has its own operator
(`opStarlarkUdf`, `opJqUdf`): it compiles the body on the first batch, runs a
loop per row with per-type argument readers and result writers, and has its
own `evalMulti` for several return values. Both builtins are registered
`volatile`, so no call is constant-folded, and both are called on NULL input:
a NULL argument reaches the handler as `None` (Starlark) or `null` (jq).

**After.** `pkg/udf/starlark` and `pkg/udf/jq` each implement `Runtime`:

- `Validate`: the existing syntax and signature checks (`StarlarkTypeSupported`,
  `JqTypeSupported`, handler and argument-name rules).
- `Fingerprint`: the existing `StarlarkRoutineFingerprint` and
  `JqRoutineFingerprint`, unchanged, so catalog revisions stay valid.
- `Bind`: compiles the body once per function instance and returns a
  `Callable`. `ctx` reaches the interpreter, as `runStarlark` uses it today.

Inputs are the evaluator's own argument vectors, passed unchanged through
`VectorCallable` (section 1), exactly as the builtin passes them today. No
`xcall.Vector` is built and no view is made, so there is no per-batch
allocation, no bitmap copy, and a DICT argument is read through its
dictionary (or flattened in place on the source vector, shared with its other
readers) as today. Outputs are the runtime's mpool vectors, reused across
batches and returned through `GoOutputs`. A function with several return
values fills N outputs, as `valueOfMultiOp` does today; the separate
`evalMulti` paths go.

**Unchanged behaviour.** Both languages stay volatile and called on NULL input;
the evaluator takes both from the runtime instead of from a builtin's
registration. Starlark module globals stay frozen after the body runs. Error
messages stay as they are.

**Plan shape.** Calls bind as routine calls, as Python's do, and the two hidden
builtins, their function ids (`STARLARK_UDF`, `JQ_UDF`) and their operators are
deleted. Plans are same-binary; views and routine bodies are stored as SQL
text and bound again; cached prepared plans are rebuilt. Before deleting the
ids, phase 4 must check every place a bound expression is persisted (column
defaults, `ON UPDATE`, generated columns, functional indexes and any other
stored plan expression). If any can hold one of the two ids, the id stays
resolvable as an alias that binds to the new runtime.

**As built (phase 4).** Calls bind as routine calls: the arguments are the
call's own, and the `RoutineCall` carries the catalog body
(`SqlRoutineImplementation.body`), which the evaluator binds to the language's
registered runtime once per function instance. The persisted-expression check
found one place that stores a bound expression and accepted a user-defined
function: a partition expression (`PARTITION BY HASH | RANGE | LIST` of an
expression). Column defaults, `ON UPDATE`, generated columns and functional
indexes bind without a query builder, which already refuses user-defined
functions. So `STARLARK_UDF` and `JQ_UDF` stay: a stored
`__mo_starlark_udf(body, NULL, args)` runs the body on the new runtime, and a
new call carries the id as well, so the planner sees the same internal,
volatile call as before. New partition expressions refuse user-defined
functions, as MySQL does ("This partition function is not allowed"). A script
call has no call site id: its runtime keeps no per-site state, and two calls
of one function on the same arguments remain the same expression.

**Cost.** One interface call per batch, against an interpreter call per row;
the per-batch work of the evaluator is constant (section 2).

### `VECTOR` mode

Both languages accept `MODE VECTOR`; the catalog body records `"mode":
"VECTOR"`, a field omitted for `SCALAR`, so existing bodies and their
fingerprints are unchanged. The language is still called on NULL input.

**Starlark.** The handler takes the row count and one list per argument:

```sql
CREATE FUNCTION sl_add(a int, b int) RETURNS int LANGUAGE starlark AS
'def main(n, a, b):
    return [None if a[i] == None or b[i] == None else a[i] + b[i]
            for i in range(n)]' MODE vector;
```

- Each argument is a list of `n` values, `None` for NULL. A CONST argument is
  converted once and the list repeats that value; a DICT argument converts
  each dictionary entry once and the list repeats those values, so a
  low-cardinality column costs one conversion per distinct value.
- The lists are frozen. The runtime reuses their backing arrays across
  batches, after it has read the result.
- The handler returns a list or tuple of `n` values, converted as `SCALAR`
  results are. A function with several return values returns a tuple of N
  such sequences, one per value. A sequence of the wrong length is an error
  that names the function.

**jq.** The program runs once per batch:

```sql
CREATE FUNCTION jq_add(a int, b int) RETURNS int LANGUAGE jq AS
'map(.[0] + .[1])' MODE vector;
```

- `.` is the array of `n` rows, each the array of arguments that `.` is in
  `SCALAR` mode; `$ARGS` is the same array. `$name` is the column of that
  argument, an array of `n` values. CONST and DICT arguments are converted
  once per value, as for Starlark, and the row arrays are reused across
  batches.
- The program must emit exactly one output, an array of `n` values; for
  several return values, an array of `n` arrays of N values, each what the
  `SCALAR` program would emit for its row.

**What it buys.** Measured with the Go interpreters MO uses (go.starlark.net,
gojq 0.12.16) on one core, 8192-row batches, nanoseconds per row:

| Function | `SCALAR` | `VECTOR` |
|---|---|---|
| Starlark, returns its first argument | 121 | 16 |
| Starlark, `a + b` | 172 | 176 (`range` loop), 299 (`zip`) |
| jq, `$a + $b` / `map(.[0] + .[1])` | 1098 | 599 |

A call costs gojq more than a step of `map`, so jq programs gain about
1.8x. A Starlark call costs about 105 ns, but a step of a Starlark loop costs
about as much, so a handler that loops over every row in Starlark gains
nothing; `zip` is slower still, because it allocates a tuple per row.
Starlark's `VECTOR` mode pays off when the handler does work once per batch
that `SCALAR` would do per row: parsing a CONST argument (a pattern, a
format), computing a result per distinct value of a low-cardinality column
and indexing it per row, or returning a column it can build without a
Starlark loop. The documentation says so. `SCALAR` stays the default for
both languages.

**As measured (phase 4).** Through the whole evaluator (the phase-4 PR's
benchmark, kept out of the tree: 1M rows from SQL in 8192-row batches, one
slow core of the build host, median of 3), nanoseconds per row:

| Function | `SCALAR` | `VECTOR` | Gain |
|---|---:|---:|---:|
| Starlark, returns its first argument | 96 | 19 | 5.1x |
| Starlark, `a + b` | 284 | 320 (`range` loop), 407 (`zip`) | none |
| Starlark, a 32-entry table built from a CONST argument, indexed per row | 3871 | 149 | 26x |
| Starlark, a 32-step loop per value of a 16-value DICT column | 3585 | 245 | 15x |
| jq, `$a + $b` / `map(.[0] + .[1])` | 2029 | 797 | 2.5x |
| jq, a table built from a CONST argument, indexed per row | 20000 | 1080 | 19x |
| jq, a 32-step reduction per value of a 16-value DICT column | 19651 | 1229 | 16x |

The shape of the prototype's table holds: jq gains on every program, and
Starlark gains only where the handler does per-batch or per-distinct-value
work that `SCALAR` repeats per row.

## 9. Native UDFs: `LANGUAGE LIB` and `LANGUAGE C` (#34644)

```sql
-- LIB, SCALAR: a per-row function in a shared library.
CREATE FUNCTION add_two_ints(a bigint, b bigint) RETURNS bigint
LANGUAGE LIB AS 'udf/add_nums.so' HANDLER 'add_two_ints'
RETURNS NULL ON NULL INPUT;

-- LIB, VECTOR: an XCall function in a shared library.
CREATE FUNCTION label(a bigint) RETURNS varchar(16)
LANGUAGE LIB AS 'udf/labels.so' HANDLER 'label' MODE VECTOR;

-- C, SCALAR: source compiled in the CN by libtcc.
CREATE FUNCTION add_two_ints(a bigint, b bigint) RETURNS bigint
LANGUAGE C AS 'int64_t add_two_ints(int64_t a, int64_t b) { return a + b; }'
HANDLER 'add_two_ints' RETURNS NULL ON NULL INPUT;
```

The syntax is MO's own form of `CREATE FUNCTION`, as for Python, Starlark and
jq: `LANGUAGE`, `AS` (the source, or the library path), `HANDLER`, then the
optional `MODE SCALAR | VECTOR` and `CALLED ON NULL INPUT | RETURNS NULL ON
NULL INPUT`.

Both are languages of the native runtime kind. MO always calls them batch by
batch, through the XCall ABI; the mode says whether the user's function is
that XCall function (`VECTOR`) or a per-row function that a generated XCall
wrapper loops over (`SCALAR`, the default).

### 9.1 The two modes

**`VECTOR`.** The handler is an XCall function. XCall is already called once
per batch; version 2 of its ABI adds a context, for the SDK's kernels and UDFs
alike:

```c
#define XC_ABI_VERSION 2

typedef struct XCContext {             /* allocated by the SDK, one per function instance */
    uint64_t struct_size;
    uint32_t abi_version;
    uint32_t reserved0;
    void    *user;                     /* opaque: the function's own state, set by its init */
    const volatile int32_t *cancelled; /* non-zero once the statement is cancelled */
    char    *err;                      /* message for a failed call */
    uint64_t err_cap;
    uint64_t reserved[4];
} XCContext;

/* required: called once per batch */
int32_t <handler>(XCContext *ctx, XCVector *in, int32_t nin,
                  XCVector *out, int32_t nout);
/* optional: before the first call of a function instance */
int32_t <handler>_init(XCContext *ctx);
/* optional: when the instance ends: statement end, reset, error or cancel */
void    <handler>_free(XCContext *ctx);
```

- The function sees every vector class, handles NULLs itself (so it may be
  non-STRICT), takes and returns any type (varlena outputs through
  `xc_out_set_bytes`), may return several values (N outputs) and may fail with
  a code and a message written to `ctx->err` (`xc_ctx_error`).
- The message lives in the context. Today `XCall_ErrDetail()` returns it from
  a `_Thread_local` buffer in a second call. `Func.Call` pins its goroutine to
  the OS thread around both calls so that it reads the right message, so every
  failed call costs a second C call and every call a thread pin. Version 2
  drops `XCall_ErrDetail` and `xc_set_err_detail`; the SDK's kernels write to
  their context instead, and a call needs no thread pin.
- The SDK allocates and frees the context:

  ```c
  XCContext *XCall_CtxNew(uint64_t err_cap);  /* NULL when out of memory */
  void       XCall_CtxFree(XCContext *ctx);
  ```

  The cancel flag lives in the allocation, so `cancelled` stays valid for as
  long as C may keep the context.
- `ctx->user` is the function's opaque state: an init allocates it, a free
  releases it. MO never reads it. This is the opaque runtime-owned handle of
  #34391: it lives for the function instance in one statement, stays on one
  node and is released when the statement finishes, resets or is cancelled.
  A C UDA keeps its state there or in an output that is also an input.
- A context belongs to one function instance, and an instance to one
  pipeline, so a function never sees one context from two threads at once;
  its state needs no lock (globals still do).
- A long call may poll `*ctx->cancelled` and return `XC_ERR_CANCELLED`.
- The context is SDK memory (`malloc`), so C may keep pointers into it between
  calls.
- Lifecycle, on every path:
  - `<handler>_init` runs once, before the first call. If it fails, its
    message is the error, and `<handler>_free` is not called.
  - After a successful init, `<handler>_free` runs exactly once: at statement
    end, `Reset`, an error, a cancel, or a Go panic unwinding the operator.
  - `<handler>_free` never overlaps a call on the same context. A cancel only
    sets the flag; the free runs on the pipeline's goroutine after the call
    returns.
  - The Go hook that sets the cancel flag (`context.AfterFunc`) is registered
    once per bound instance, on the statement's context, not per call, so a
    call allocates nothing; it is stopped before the context is freed.
  - A message longer than `err_cap` is truncated; `xc_ctx_error` never writes
    past it.
- The SDK's kernels (`l2distance` and the test kernels) take the new parameter
  and ignore everything but `err`. `XCall_AbiInfo` reports version 2, and Go
  refuses an SDK of version 1, as it refuses any mismatched SDK today. The SDK
  ships with mo-service, so there is no other caller.

**`SCALAR`.** The handler is a per-row C function on fixed-width types, and
MO generates an XCall wrapper for it with libtcc (9.3). Like every UDF, it
sees NULLs unless it is declared `RETURNS NULL ON NULL INPUT`; the NULLs reach
it as flags, the way Python's per-row handler gets `None` and its `VECTOR`
handler a validity bitmap:

```c
/* CALLED ON NULL INPUT (the default): each argument is followed by its NULL
 * flag, a NULL argument's value is 0, and setting *r_null returns NULL */
int64_t add_two_ints(int64_t a, bool a_null, int64_t b, bool b_null, bool *r_null);

/* RETURNS NULL ON NULL INPUT: values only; a row with a NULL argument is NULL
 * and never reaches the handler */
int64_t add_two_ints(int64_t a, int64_t b);
```

`SCALAR` functions take and return `bool`, `int8`-`int64`, `uint8`-`uint64`,
`float32` and `float64`, as `bool`, `int8_t`-`int64_t`, `uint8_t`-`uint64_t`,
`float` and `double`, at most 32 arguments; they return one value and cannot
report errors. Anything else (strings, several return values, errors, state
across calls) is written as a `VECTOR` function, which reads the NULLs of its
inputs with `xc_is_null` and sets the result's with `xc_out_set_null`. A
`VECTOR` function declared `RETURNS NULL ON NULL INPUT` is given only the rows
without a NULL argument, as a `VECTOR` Python function is.

`CREATE FUNCTION` checks the mode against the handler: for `LIB`, that the
symbol and, for `VECTOR`, its optional hooks resolve; for `C`, that the
source compiles with the handler at the signature the mode needs (9.3).

**Cost.** A `VECTOR` function is the one call per batch. A `SCALAR` function
adds a direct call per row from the wrapper's loop, a few nanoseconds; that
is the price of writing the function per row, and the gate compares it with
the `_xc` kernel of the same work (Testing).

### 9.2 Loading a library (`LIB`)

- The path is relative to `[xcall] c-lib-dir`. MO resolves it, symlinks
  included, and refuses a path outside that directory.
- The library is opened with `purego.Dlopen` (`RTLD_NOW | RTLD_LOCAL`) and the
  handler found with `purego.Dlsym`. No cgo.
- A library stays loaded for the life of the process: `dlclose` is unsafe for
  libraries with static constructors or thread-local storage (libtorch,
  or-tools), and a library is small next to what it loads.
- MO does not check the file's contents: installing the right library on
  every CN is the administrator's job. The path is node-local; a CN that lacks
  the library fails the call with a clear error. Because a loaded library is
  never unloaded, a CN picks up a replaced file only after it restarts.
- A `VECTOR` handler and its hooks are called directly through `xcall`'s
  C-call path. A `SCALAR` handler is called by a generated wrapper (9.3),
  which receives the handler's address from `Dlsym`.

### 9.3 The JIT (`C`, and `SCALAR` `LIB`)

libtcc is the compiler. It is LGPL, so it is not linked into MO: it is built
from a pinned TinyCC commit in `thirdparties` (`tinycc-6b8bc7fc.tar.gz`,
checked by SHA-256), installed as `thirdparties/install/lib/libtcc.so`
(`libtcc.dylib` on macOS), staged beside `xcall_sdk.so`, and opened at first
use by the SDK through its run path. Nothing else of TinyCC ships.

The SDK gets a small JIT shim (`cgo/xcall/xcall_jit.c`), so Go reaches libtcc
through the same C-call path as every other XCall function:

```c
typedef struct XCJitArgs {
    uint64_t src_len, err_cap;
    int32_t  nsyms, reserved0;
    void    *unit;                  /* out */
} XCJitArgs;
int32_t XCJit_Available(char *err, uint64_t err_cap);
int32_t XCJit_Compile(const char *src, const char *names /* NUL-separated */,
                      const uint64_t *addrs, char *err, XCJitArgs *args);
void   *XCJit_Symbol(void *unit, const char *name);
void    XCJit_Free(void *unit);
```

`XCJit_Compile` creates a TCC state, compiles the source in memory with
`-nostdlib -nostdinc` after an implicit `#include <xcall_c.h>`, adds the
whitelisted functions and `nsyms` more by address (`tcc_add_symbol`), and relocates it; compile errors are
collected by a C error callback in the shim and returned as text, so Go needs
no callback. libtcc's global state is serialised by a lock in the shim. Go
passes names and addresses, never Go pointers inside C memory.

- **Headers**: shipped as files beside the SDK, `xcall_include/`
  (`cgo/xcall/xcall_include/` in the source tree, `lib/xcall_include/` after
  `make build`, `/usr/local/lib/xcall_include/` in the images), found by the
  shim from its own path (`dladdr`). It holds `xcall_sdk.h` and
  `xcall_types.h`, and in `jit/` the standard headers of a C function:
  `<stdint.h>`, `<stdbool.h>`, `<stddef.h>`, `<limits.h>`, and `<string.h>`,
  `<stdlib.h>` and `<math.h>` declaring exactly the libc and libm functions
  JIT code may call (`memcpy`, `memset`, `strlen`, `malloc`/`free`, the math
  functions); `xcall_c.h` includes them all and is included implicitly, so a
  source needs no `#include` and may still write one. Without the directory
  the JIT reports itself unavailable. libtcc is built with a small patch
  (`thirdparties/tinycc-xcall.patch`) so that a source cannot widen this:
  an `#include` by absolute path, through `..` or relative to the source is
  not found, and `#pragma comment` (which would load a library or set a
  compiler option) is refused. Every name of the generated wrapper starts
  with the reserved `xc__`, so no handler name or macro of the source
  changes it. JIT code sees no file of the host:
  every function it calls is
  added by address, including the four unsigned 64-bit conversion helpers
  tcc's x86_64 code generator calls, which the shim defines, so no
  `libtcc1.a` is needed. The output and error helpers (`xc_out_begin`,
  `xc_out_set_null`, `xc_out_set_bytes`, `xc_ctx_error`, `xc_check_input`) are
  exported from the SDK and added by address, so JIT code allocates outputs
  exactly as `XCall_FreeVec` expects. The same header is what a `LIB` author
  compiles against; a `VECTOR` library that uses the helpers links
  `xcall_sdk.so`, which the process has already loaded.
- **C source**: the user's source and, for a `SCALAR` handler, the generated
  wrapper are compiled as one unit. A `VECTOR` handler and its hooks are
  looked up in the compiled unit by name.
- **`SCALAR` LIB**: only the wrapper is compiled; the handler is added as a
  symbol at its `Dlsym` address. A `VECTOR` LIB function needs no compile.
- **The wrapper** checks each input (`xc_check_input`), reads each argument,
  calls the handler per row and writes the result. It is specialised by the
  classes of its inputs and the NULL policy: a CONST argument is read once,
  outside the loop; a DICT argument is read through its codes. One variant is
  compiled per class pattern seen, on demand, so the loop has no class branch
  per row. Rows run 64 at a time: the NULL rows of a block are gathered into
  one word per argument (its bitmap word; a DICT's NULL codes), so a
  `RETURNS NULL ON NULL INPUT` block without NULLs runs a loop with no NULL
  test, and one with NULLs marks those rows NULL without calling the handler.
  For `CALLED ON NULL INPUT` the words give the flags. The wrapper polls the
  cancel flag every 4096 rows. Since the wrapper answers the NULL rows
  itself, the evaluator neither compacts the batch nor copies the result: a
  fixed-width result is read in place.

```c
/* generated: add_two_ints(FLAT bigint, CONST bigint) -> bigint */
int32_t XCall_jit_entry(XCContext *ctx, XCVector *in, int32_t nin,
                        XCVector *out, int32_t nout) {
    int32_t rc = xc_out_begin(&out[0]);
    if (rc) return rc;
    int64_t n = out[0].length, b = *(const int64_t *)in[1].data;
    const int64_t *a = (const int64_t *)in[0].data;
    int64_t *r = (int64_t *)out[0].data;
    for (int64_t i = 0; i < n; i++) r[i] = add_two_ints(a[i], b);
    return 0;
}
```

tcc does not optimise much. A heavy function belongs in a library built with
an optimising compiler (`LIB`); the wrapper's loop costs a direct call per row.

**Compiling.** `Validate` compiles the function at `CREATE FUNCTION`, so a
syntax error, or a handler whose C signature does not match the declared
arguments and mode, is reported there; a compile at call time can then fail only
for environmental reasons. Compiles are single-flight per cache key: pipelines
binding the same function at once wait for one compile instead of compiling it
in turn under libtcc's lock. A failed compile is not cached.

**libtcc missing.** If `libtcc.so` cannot be opened, mo-service still starts.
`LANGUAGE C` and `SCALAR` `LIB` functions report that the C compiler is
unavailable, at `CREATE FUNCTION` and at call time; `VECTOR` `LIB` functions,
which need no compiler, keep working.

### 9.4 Code cache

Compiled units are cached per process.

- **Key**: a SHA-256 of the function's language, catalog body and declared
  types (what its catalog fingerprint covers, computed at bind, where the
  fingerprint is not at hand) and the input-class pattern. The headers and
  libtcc are those of the running process, so they need no place in a
  per-process key. #34644 suggested BLAKE3; SHA-256 is already used for
  fingerprints.
- **Entry**: the TCC state, the entry point, a reference count and the last
  use time. `Bind` takes a reference; `Free` drops it.
- **Release**: a unit with no reference that is idle longer than
  `[xcall] jit-cache-idle` (default 10 min) is freed with `XCJit_Free`. A
  bound (`[xcall] jit-cache-max-units`, default 1024) evicts the least
  recently used unreferenced unit first. A unit in use is never freed.

### 9.5 Who may use it

Native code runs in the CN's address space: it can read any tenant's data and
a crash takes the CN down, as for the `_xc` kernels. So C and LIB are
untrusted languages, as in PostgreSQL:

- `CREATE FUNCTION ... LANGUAGE C | LIB` is allowed only in the sys account,
  by `root` or a user holding the sys account's `moadmin` role; any other
  user or account gets a permission error;
- `[xcall] c-udf` (default `true`) can turn both languages off;
- calling follows the ordinary routine privileges.

Handlers must be reentrant: several pipelines call one function at once, each
with its own context.
Isolation, when needed, is the remote runtime: C or C++ code served behind an
Arrow Flight server runs out of process.

### 9.6 Platforms

Linux on amd64 and arm64 is the target, and macOS builds too: TinyCC's mob
branch maps run-time code writable, then executable (`CONFIG_RUNMEM_RO`), as
Apple silicon's W^X requires, and `thirdparties` builds `libtcc.dylib` with an
`@rpath` install name. Where libtcc cannot be opened, `LANGUAGE C` and
`SCALAR` `LIB` report the compiler unavailable and `VECTOR` `LIB` keeps
working.

**As built (phase 5).** `pkg/udf/native` registers the runtimes of `c` and
`lib`; a call binds as a routine call carrying the hidden built-in
`__mo_native_udf`, which SQL text cannot call, and runs like a Starlark or jq
call. Each language has its definition schema (1) and fingerprint domain. The
body stores the handler, the source or library path, and `mode` and
`null_policy` only when they are `VECTOR` and `RETURNS_NULL_ON_NULL_INPUT`.
A `VECTOR` function takes and returns the `SCALAR` types, character and byte
strings, and `vecf32`/`vecf64`.
`[xcall]` gains `c-udf` (default `true`), `c-lib-dir` (default empty: no
library can be loaded), `jit-cache-idle` and `jit-cache-max-units`. They
are read from a CN's configuration: in a launch configuration, whose
services share one process, the CN's `[xcall]` applies, not the log or TN
service's. The CNs of one process share these settings and the unit cache,
so a launch whose CNs set them differently is refused before any service
starts.

**`RETURNS NULL ON NULL INPUT` for every in-process language.** Starlark and
jq accept it too: their body stores it only when given, so earlier bodies and
fingerprints do not change, and the revision's `null_policy` column follows
the body. The evaluator answers a constant NULL argument without a call, and
gives a STRICT call only its rows without a NULL argument, unless the runtime
answers them itself (a `SCALAR` C or LIB wrapper). The values of a STRICT
multi-value function are not shared between `f(x).a` and `f(x).b`: each is
its own call, as a Python function's values are, since a shared call would
give the other values compacted rows.

**Measured (phase 5).** One CN on 10 cores (aarch64), 1M rows, the median of
9 runs, `sum()` over the call:

| Query | ms |
|---|---|
| scan only | 16 |
| built-in `a + b` | 17 |
| `SCALAR` `LIB` `a + b`, STRICT / NULL flags | 24 / 24 |
| `SCALAR` C `a + b`, STRICT | 24 |
| `VECTOR` C `a + b` | 27 |
| `SCALAR` `LIB` STRICT, 10% NULL / one CONST argument | 24 / 23 |
| `l2_distance_xc` (`vecf32(8)`) | 19 |
| `VECTOR` `LIB` of the same kernel, `XCall_l2distance_f32` | 25 |
| Go `l2_distance` | 22 |

About 6 ms of each UDF row is fixed per call site and per statement: a
one-row `select f(1)` costs the same 6 ms more than a built-in for C,
Starlark and SQL functions alike (resolving the function in the catalog), so
the `VECTOR` `LIB` kernel runs at the `_xc` kernel's speed. Per row, without
the SQL around it (`BenchmarkScalar`, 8192-row batches): `LIB` STRICT
3.6 ns, with 10% NULL 4.6 ns, with NULL flags 7.5 ns; C (tcc) STRICT 5.1 ns,
flags 9.1 ns; the same loop in Go 0.36 ns.

# Testing

**Regression gates.** Every phase PR shows, against its base, equal or better
time and CN peak memory for each existing function kind it touches, on 1M
rows:

| Kind | Cases |
|---|---|
| `_xc` kernels (phase 1) | all rows selected; partial selection under `CASE`; NULL arguments; DICT and CONST arguments; transfer mode (`ORDER BY` on the result) |
| Python (phases 2 and 3) | SCALAR and VECTOR no-op; partial selection; STRICT with NULLs; DICT and CONST arguments; `f(x).k` on a 3-value function; 8 concurrent statements. Phase 2 has no pool yet and must still not regress. |
| Starlark and jq (phase 4) | `SCALAR`: all rows selected; partial selection; NULL arguments; DICT and CONST arguments; `f(x).k` |
| Starlark and jq `VECTOR` (phase 4, no baseline) | the table of section 8 reproduced in the benchmark: a no-op, `a + b`, a CONST-pattern argument and a DICT argument, each against `SCALAR` |
| C (phase 5, no baseline) | a `SCALAR` `LIB` function and a `VECTOR` one against the `_xc` kernel of the same work; STRICT with and without NULLs |

- **Unit, Go**: the evaluator over a fake `Callable` (selection, STRICT,
  transfer mode, reset, free); the remote runtime against the Go test server;
  the conformance suite; the config mapping, including both sections set.
- **Unit, Python worker**: reuse on the same key; no reuse across account,
  principal or fingerprint; reuse after a user exception; discard after a
  `MemoryError`, a worker-side error, cancel and deadline; H = max(8, CPUs)
  from the CPU affinity mask, and K following the advertised H; LRU
  eviction; each retirement limit; group affinity and `CloseGroup`; a new
  statement context reaching a reused child; shutdown reaping every child; a
  version 1 CN against the new worker; the group lease (renewed per call, a
  call on an expired group failing, never recreating state); a lost
  `CloseGroup` not delaying the statement; the pinned-child bound; retirement
  under `pool-memory` and `child-memory`; the source sent only on module load.
- **Unit, CN**: K = 8 before the handshake and after a worker restart; a call
  waiting for `max-inflight-result-bytes` and failing at its deadline; `want`
  shipping only the wanted outputs of a several-value function.
- **Copy budget**: a test that runs a fixed-width UDF and asserts the result
  vector is the runtime's output vector (no copy), for `Eval` and transfer
  mode.
- **Benchmark**: no-op SCALAR and VECTOR UDFs over 1M rows, before and after:
  time, processes spawned; and 8 concurrent statements to exercise slot
  release.
- **BVT**: the existing Python UDF cases unchanged.
- **In-process runtimes**: the existing Starlark and jq unit tests and BVT
  cases unchanged (NULL handling, several return values, errors); a test that
  an existing catalog revision keeps its fingerprint; the persisted-expression
  check of section 8. `VECTOR` mode: the handler's arguments (lists, `None`
  for NULL, CONST and DICT arguments converted once per value, frozen lists;
  jq's `.`, `$ARGS` and `$name`); results of the wrong length, of the wrong
  type, and for several return values; a handler that tries to modify its
  input; partial selection and NULL arguments; `MODE` with a language that
  does not take it. (Phase 5 lets both take `RETURNS NULL ON NULL INPUT`;
  see 9.6.)
- **Native UDFs**: `SCALAR` and `VECTOR` handlers, in `LIB` and `C`; every
  `SCALAR` type; CONST and DICT inputs (one wrapper variant per class pattern);
  NULL handling of a `VECTOR` handler; its error code and message in its
  context; `<handler>_init`/`<handler>_free` called once per instance, including
  after an error and a cancel, `<handler>_free` not called after a failed init
  and never during a call; the cancel flag; one context per pipeline; several
  return values; `CREATE FUNCTION` refusing a mode that does not match the
  handler (a `SCALAR` signature the wrapper cannot call, a missing symbol); a
  path outside `c-lib-dir`, a missing library or symbol; a compile error's text;
  cache reuse, idle release and LRU eviction, never freeing a unit in use;
  single-flight compile; a compile error at `CREATE FUNCTION`; a failed compile
  not cached; the STRICT wrapper with and without NULL arguments; mo-service
  starting without `libtcc.so`, with `VECTOR` `LIB` working; the sys-account and
  `c-udf` gates.

# Phases

Each phase is one PR referencing #34808.

1. `Callable` and its path through the builtin executor; the native runtime
   and the `_xc` builtins on it; XCall ABI version 2 (the context, 9.1), which drops the
   thread-local error message. No other behaviour change.
2. The remote runtime: the client moved out of `pkg/udf/python`, protocol
   version 2 with the generic payload and actions, the Go test server and the
   conformance suite; Python UDFs on it, called through the builtin executor,
   and `ExternalRoutineEval` deleted; the configuration mapping.
3. The warm pool in the Python worker, `CloseGroup`, affinity, the status
   counters.
4. The `Runtime` interface and the runtime registry; Starlark and jq on it,
   their hidden builtins and operators deleted; `MODE VECTOR` for both.
   Depends on phase 1 only.
5. Native UDFs, `LANGUAGE LIB` and `LANGUAGE C` (#34644), in `SCALAR` and
   `VECTOR` modes: TinyCC in
   `thirdparties`, the SDK's JIT shim, the exported helpers, the wrapper
   generator, the code cache, the sys-account gate. Depends on phases 1 and 4
   (the `Runtime` interface).

# Decisions

- The interface currency is `[]xcall.Vector` by value.
- The wire format to remote servers stays Arrow.
- The remote runtime is Arrow Flight and knows no language; Python is one
  server.
- The warm pool is part of this change.
- No extra copy: the remote runtime's output vector is the evaluator's result.
- Existing configuration keeps working.
- Native transfer mode keeps its one copy (section 4).
- Handler slots follow the worker's CPUs; the CN's active-call bound follows
  the worker's advertised slots (section 5.2).
- A child is kept after a user exception when its pipe is clean (section 5.3).
- The pool has no off switch.
- Pool defaults: P = 2 × H live children, idle time 60 s, maximum age
  10 min.
- Starlark and jq move onto the same interface as in-process runtimes
  (phase 4); adding a UDF execution environment means registering a runtime.
- C UDFs are the native runtime's languages (phase 5): libraries are opened
  with purego, C source is compiled with libtcc, and every call is a batch
  call.
- There is one batch interface, XCall. Its ABI version 2 adds a per-instance
  context holding an opaque state pointer, a cancel flag and the error
  message, and optional `<handler>_init`/`<handler>_free` hooks (9.1).
- Every UDF language has a per-row and a per-batch mode, chosen with the
  existing `MODE SCALAR | VECTOR` clause, `SCALAR` by default (section 2).
  For C and LIB the clause replaces the earlier rule that a handler named
  `XCall_*` is a batch function: a `VECTOR` handler is an XCall function, a
  `SCALAR` handler is a per-row function wrapped by a tcc-generated loop.
- Starlark and jq gain `MODE VECTOR` (section 8). The measured gain is
  reported in the documentation as it is: jq about 1.8x; Starlark only for
  handlers that do per-batch work, since its loops cost as much as its
  calls.
- Only `root` or a holder of the sys account's `moadmin` role may create C and
  LIB functions; `[xcall] c-udf` defaults to `true` (9.5).
- libtcc ships as a separate shared library opened at run time (9.3).
- The code cache is keyed by the SHA-256 definition fingerprint (9.4).
- MO does not check a library's contents; installing correct libraries is the
  administrator's job (9.2).
- No performance regression for Python, Starlark, jq or the `_xc` kernels, in
  any phase; every phase PR passes the regression gates (Testing).
- The builtin function executor is the one evaluator: a `Callable`-backed call
  runs in it, keeping constant folding, partial selection and the parent
  optimizations that recognise it. Phase 1 puts the `_xc` kernels on a
  `Callable`; Python moves in phase 2 (and `ExternalRoutineEval` is deleted),
  Starlark and jq in phase 4. The runtime registry and the `Runtime` interface
  land in phase 4 with their first users.
- The evaluator does constant work per batch when no row is removed
  (section 2).
- In-process runtimes receive the evaluator's original argument vectors
  (`VectorCallable`); native and remote runtimes receive `[]xcall.Vector`
  (sections 1 and 8).
- A call site's wanted outputs are passed at `Bind`; a remote call ships only
  those (3.2).

# Alternatives considered

- **A stream per evaluator, holding a child for the whole statement.** It
  holds a handler slot while the pipeline is idle, so one query with more
  parallelism than slots blocks on itself. The pool releases the slot between
  calls and keeps the child, which gives the same reuse without that hazard.
- **One stream for all calls of a CN.** gRPC already multiplexes streams on one
  HTTP/2 connection; a single stream would need its own multiplexing, flow
  control and cancellation, and adds head-of-line blocking.
- **MO's vector layout on the wire** (as for Sirius). It moves the type
  conversions (zero dates, decimals, JSON) into every server language and
  changes what handlers receive. Sirius reads MO's layout because it is our
  own C++ on the GPU; a UDF server consumes Arrow.
- **Vector operations as Starlark builtins** (a module of whole-column
  arithmetic, string and lookup functions implemented in Go). It would make
  Starlark's `VECTOR` mode fast for row-wise work, but it is a library to
  design and maintain, and a handler written against it is no longer plain
  Starlark. Not in this RFC; the measurements of section 8 are the baseline
  if it is proposed.
- **Running user code in the worker process.** No way to stop runaway code
  without killing the worker, and one crash takes every call down.
