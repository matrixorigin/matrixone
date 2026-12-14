# Embedded Sirius execution

Design version: 3. E implements the owner-approved
[clean cutover design](sirius-embedded-cutover.md), which supersedes the
coexistence and recovery-migration plans in earlier revisions.

Enabled Sirius executes inside MO through the pinned C ABI and normal MO
readers. It is disabled by default and selected by the existing statement hint.
The numeric work in #28968 is complete; #28966 remains open through E acceptance,
merge and verified release availability. The abandoned sidecar repository is
outside this delivery.

Execution supports native Linux amd64 or arm64.

## Data and service flow

CN validates configuration, opens the native engine, and publishes it only
after initialization succeeds. The compiler validates the hinted SELECT,
exports query-local named-table bindings, and gives each binding an MO reader
producer. Scan filtering, projection and fetch remain with MO. Above-scan
operators use the exact native semantic profile advertised by the pinned SDK.
The native query streams bounded results back through the existing MO result
callback. Explicit errors never replay SQL through another engine.

Only `enabled`, `native-config-path`, `gpu-streams`, `max-waiting-queries`,
`request-timeout` and `cleanup-timeout` are supported. Both TOML loaders reject
unknown keys in `[cn.sirius]`, including in disabled configurations. There are
no backend selectors, transport aliases, migration-only APIs or lease journals.

## Native ABI and ownership

The native header is `src/include/sirius_c.h` in Sirius; the Go adapter belongs
under `pkg/sql/compile/siriusbridge`. Use opaque engine/query/batch handles and
fixed-width descriptors with explicit lengths, never C++ classes or Go slices.

| Group | Required operations |
| --- | --- |
| Runtime | ABI/capabilities, create, health, stop admission, destroy after queries close |
| Query | Prepare once, start once, schema, incremental result retrieval |
| Input | Acquire capacity, fill native buffers, publish, finish, producer failure |
| Control | Cancel independently of data locks, join, release query resources |
| Batch | Release unpublished input or returned result lease |

Every C entry point catches exceptions and returns bounded, owned error
information. Distinguish unsupported plans, invalid arguments/bindings,
resource exhaustion, cancellation, execution failure and GPU unavailable.
EOF and input-not-needed are explicit states, not empty batches.

A successful input publication transfers ownership. Rejection leaves the
lease with the caller. Returned result buffers remain valid until explicit
release. Native code owns asynchronous buffers: ordinary Go memory must not be
retained by C++/CUDA after the synchronous call. Go fills leased C-owned staging
with bulk copies, without Flight frames or `Batch.MarshalBinary` on this path.
Go copies/consumes each returned native batch through the normal output path
and returns its credit only after consumption.

Go wrappers serialize incompatible operations, close once, stop and join their
cancellation callbacks, and never destroy a handle still used by a CGo call.
Cancellation must run concurrently with a blocked native input/result call.
No native callback may touch released Go state.

The embedding ABI is version 1. Do not bump it without a wire-contract change.
Keep existing standalone C++/DuckDB interfaces working; only the new embedded
path replaces materialized collection.


### Dictionary-coded input

Owning issue: #34541; MatrixOne PR #34548, Sirius PR matrixorigin/sirius#39.

**Problem.** Low-cardinality columns are dictionary-coded (DICT) in the block
cache and on disk: TPC-H `l_shipmode`, `l_quantity` (DECIMAL64, every lineitem
block), `o_orderpriority`, `p_type`. The Sirius reader expanded every such
column row by row in the block loader before publication, so MO copied, and
the PCIe link carried, the expanded rows.

**Invariant.** The rows Sirius decodes from a coded column are the rows MO
would have published flat, in order, with the same NULLs. Nothing else
downstream of input decoding changes.

**Negotiation.** Sirius advertises `SIRIUS_CAP_MO_DICT` (64). MO publishes DICT
only when the engine advertises it together with `SIRIUS_CAP_STRING_OFFSETS`;
otherwise every column is published flat, as before. The class is additive and
capability-gated, so the embedding ABI version stays 1: an older MO never sends
it, and an older Sirius never receives it.

**Wire format.** Vector class `SIRIUS_VECTOR_DICT` (4):

- `data` holds one `uint8` code per row. The NULL bitmap is the same as for the
  other classes, and a NULL row's code is ignored.
- `area` is the dictionary, at most 256 entries. A fixed-width column stores
  the entries' values. A string column stores n+1 `uint32` offsets relative to
  the area (the first is 4(n+1)), then the entries' bytes. A RuneX column's
  entries are its text.

Every publication carries its own dictionary; there is no dictionary state
across leases.

**Validation (Sirius).** Before accepting a publication, Sirius checks:

- the dictionary's size, and that string offsets are monotonic and inside the
  area;
- that every non-NULL code is below the entry count.

The input summary counts only the bytes of entries that rows reference. An
entry longer than the input window is `RESOURCE_EXHAUSTED`. A rejected
publication leaves the lease with MO, as for every class. Decoding uses each
slice's own dictionary to produce flat cuDF columns, so operators downstream
are unchanged.

**Which reads keep DICT (MO).** Only unfiltered whole-block reads of the Sirius
reader keep DICT (`ioutil.WithDictOutput`). A scan with filters reads flat:
MO's filter would read the dictionary row by row, and its selection flattens
the vector anyway. The block copy (`vector.CopyDict`) is an owned copy of the
codes and the dictionary. It is exactly sized: capacity left by an earlier,
larger block or dictionary is freed, not kept.

**Coalescer state and accounting.** Each shard column keeps one merged
dictionary of at most 256 entries:

- Codes, entry values, string offsets and the published string dictionary all
  live in buffers from the producer's mpool, reserved before any row changes,
  like the other staging buffers.
- Lookup by value goes through a fixed 512-slot index of codes (1 KiB per
  column) whose keys are the entries already in those buffers, so no value is
  copied to the Go heap.
- The other Go-heap state per column is bounded by the 256-entry limit: a
  256-byte remap, the batch's entry slices, and at most 254 RuneX entries'
  text.

A shard publishes early when a coded column meets a flat batch, or when merging
would exceed 256 entries. A coded batch that joins a flat column is expanded.
Leases are sized by the bytes their columns expand to, so a coded lease holds
the rows a flat one would, and Sirius plans it the same way.

**Alternatives.**

- Expanding on the CPU is the status quo.
- One dictionary per query would need a shared dictionary identity across
  blocks, which the cache does not have: each block has its own.
- Keeping DICT through filtered scans needs the filter to keep codes. It is
  deferred until it is measured.

**Evidence.** On TPC-H SF100 warm, on the same data and build base with only
this change, the total went from 48.7 s to 47.0 s: Q9 −21%, Q5 −19%, Q17
−13%, and every other query within about ±5%. All results matched.

**Status.** Proposed. Approval of this revision is recorded in PR #34548.

### utf8mb4_general_ci ordering and LIKE

Owning issue: #34593; Sirius PR matrixorigin/sirius#40.

**Problem.** MO orders `utf8mb4_general_ci` text by collation weights
(`collation.CompareGeneralCI`: case-folded, accents of Latin letters folded,
PAD SPACE) and matches it with LIKE on folded weights. Sirius compares bytes.
Since #34539 MO therefore keeps such a sort key or LIKE subject on the CPU, and
TPC-H text columns carry this collation: 10 queries have a text ORDER BY key
and Q14 a LIKE on `p_type`, so half of TPC-H could not run on Sirius.

**Invariant.** A sort over a general_ci key orders rows exactly as MO's sort
would (ties may come in any order, as on the CPU), and LIKE over a general_ci
subject returns exactly MO's result, for every byte string, including
malformed UTF-8. Scalar comparisons, grouping and `prefix_eq` keep the byte
domain in MO and stay unchanged.

**Negotiation.** Sirius advertises `SIRIUS_CAP_MO_GENERAL_CI` (128). Without it
MO keeps declining as before. The unicode_ci collations, which weigh some
characters as several elements, stay declined.

**Functions.** Two scalar functions, VARCHAR to VARCHAR, NULL for NULL,
registered by name in the embedded DuckDB catalog and run on the GPU:

- `mo_general_ci_fold(s)`: the UTF-8 encoding of each character's weight, a
  malformed byte weighing as U+10000. This is `collation.AppendGeneralCIFold`.
- `mo_general_ci_sort_key(s)`: bytes whose byte order is `CompareGeneralCI`.
  Trailing spaces are dropped. Each weight above the space weight is its UTF-8
  encoding (bytes 0x21 and up, in weight order); a weight below it (the
  control characters) is 0x01 then the weight; the end is 0x03. Under PAD
  SPACE a space compares with whatever the other value has at that position,
  and the result depends on the first non-space weight after the run, so each
  space is 0x02 when that weight is below the space weight and 0x04 when it is
  above. The order below-space < space-before-lower < end <
  space-before-higher < above-space is exactly how each position compares.

**Weight table.** Sirius's table is generated from MO's and pinned on both
sides by one digest (FNV-1a 64 over the 16-bit weights of U+0000..U+FFFF); a
change to either table fails a test until both are regenerated. Decoding
follows Go's `utf8.DecodeRune`, so malformed input weighs the same on both
sides.

**Export (MO).** A general_ci sort key is sent as
`mo_general_ci_sort_key(key)`. A general_ci LIKE becomes
`LIKE(mo_general_ci_fold(subject), pattern)`, where MO folds the pattern.
Sirius's LIKE has no escape character, so every exported LIKE, folded or not,
needs a literal pattern (or the binder's cast of one): MO rewrites its `\`
escapes there, and declines a pattern whose escaped literal is `%` or `_`. A
pattern known only at run time cannot be rewritten and is declined. Before this
change a plain-text pattern with `\`, literal or not, reached Sirius unchanged
and meant something else there.

**Alternatives.**

- Sorting on the CPU above a GPU subtree needs a plan split the embedded path
  does not have, and leaves LIKE unsolved.
- `upper`/`lower` differ from general_ci for accented letters and multi-character
  case mappings.
- Sorting by the folded text alone is wrong for control characters under PAD
  SPACE.

**Evidence.** On TPC-H SF100 warm, all 22 queries ran on Sirius (88 of 88
executions without fallback) and every result matched. The 11 newly eligible
queries took 21.3 s on the GPU path, against 21.2 s for the same queries before
#34539 declined them (when they ran there with byte semantics). The other
queries are unchanged when run alone (Q13: 1.02 s on both builds); in the
suite, Q13 is 0.9 s slower because Q12 before it now runs on the GPU.

**Status.** Proposed. Approval of this revision is recorded in its PR.

## Capacity and scheduling

| Resource | Initial default or limit |
| --- | --- |
| Active queries | One on the selected GPU |
| Waiting requests | 16; no readers or native input buffers while waiting |
| Reads per query | Existing maximum of 16 |
| Native input per read | 64 MiB including filling, queued and in-flight buffers |
| Source unit descriptors | At most 128 contributing MO batches |
| Coalescing target | 32 MiB, bounded by the 64 MiB hard limit |
| Result window | 64 MiB including results borrowed by Go |
| Host/GPU/spill capacity | Explicit finite configuration, checked by admission |

Account descriptor/bitmap bytes and relevant expansion before allocation.
Constant-encoded or variable-width data cannot bypass the expanded-source
bound. Split oversized batches at row boundaries; reject an individually
unrepresentable row. Account per-read reservations in a process-wide admission
envelope; a query whose minimum progress envelope cannot fit is rejected,
not admitted into a permanent capacity wait. Physical pool allocation and
logical query reservations must not count the same bytes twice.

Input back-pressure:

The compiler-facing input exposes `Acquire(ctx, payloadBytes)` and returns a
lease with `Capacity`, `Publish`, and `Release`. Acquisition must precede any
additional outgoing payload allocation, expansion, coalescing, or copying;
existing MO reader batches remain governed by their bounded pipeline edge.
Register lease cleanup immediately after acquisition. Successful publication
consumes native ownership and retains no Go buffers after the synchronous call;
failed publication leaves cleanup with the producer. A lease publishes at most
once. Release is idempotent, and a surviving handle after native release failure
transfers exactly once to query cleanup. Query cancellation uses an independent
native control path and interrupts blocked acquisition before joining producers.

When the engine advertises string offsets, each scan worker publishes its own
batches, and a coalescer first gathers small reader batches into 4 MiB leases.
Its staging buffers are the one exception to acquiring before copying: holding
a lease per partially filled buffer could exhaust the window with leases that
wait for rows no blocked producer can supply. The buffers are instead
allocated from the producer's mpool, so the statement's memory accounting
admits them before any row is copied, and a failed allocation leaves the
buffered rows intact. There is one buffer per scan worker, each under twice
the target; they keep their capacity between publications and return it on
every exit. Native credit is still acquired before the copy into native
memory. Publishers wait for credit under the producer's pipeline context, which
a failed scan worker cancels, so a sibling blocked in acquisition returns
before the parallel scope joins its workers.
A dictionary-coded column's coalescer state follows the same rule, as
described in Dictionary-coded input.

1. MO acquires native capacity before allocation/copy.
2. Bounded coalescing creates a GPU source unit on downstream demand.
3. Filling, queueing and H2D ownership consume the same credit budget.
4. Credit remains held through asynchronous use and retry ownership.
5. If Sirius stops consuming, acquiring another lease blocks, MO's existing
   bounded output edge fills, and the reader stops after ordinary DOP-bounded
   read-ahead.

No second unaccounted repository or eager source-continuation queue is allowed.
Do not replace back-pressure with spillable-but-unbounded transport state.

Output uses an incremental sink with capacity-aware scheduling. A full result
window parks result-producing work without occupying every task-creator/GPU
worker. Include in-flight publication in capacity; wakeups are durable and
cancellation-aware. Never collect the full result and only then expose a stream.
MO reader prefetch remains bounded by its existing pipeline and the native
input credit window.


## Lifecycle, failure and recovery

The first owner is the Go query execution owner and its native query handle:

```text
prepared -> running -> draining -> closed
   \----------- cancel/error --------^
```

Cancellation, errors, deadlines, partial initialization and shutdown enter
draining from any live state. The first terminal failure wins. Early LIMIT and
pruned inputs retire unneeded producers with a success-valued signal.

Cleanup order:

1. Seal publication and wake input/output/admission waits.
2. Request both MO and native cancellation; stop and join MO producers.
3. Drain native scans, task creation, GPU tasks and asynchronous transfers.
4. Release query-owned repositories and credits.
5. Release MO scan/snapshot resources.
6. Release admission and destroy the query handle.

Waits must have an independently callable cancellation path; a data-path mutex
must not prevent cancellation from delivering the event that wakes that path.
Queued requests allocate no native inputs and can cancel before engine entry.
An error after schema/rows become visible never triggers native-MO replay.
Preparation failures do not start readers; cleanup failures never count as
safe fallback.

Only a cleanly quiesced failure permits runtime reuse. Fatal CUDA failure or
unprovable quiescence seals admission and requires fail-stop/restart of MO.
A timeout does not authorize freeing live buffers, resetting a device in use,
or starting another query on a poisoned runtime. This larger blast radius is
an accepted consequence of embedding and must be visible in readiness/health.


## Packaging, validation and rollout

See the [development guide](../../Sirius.md#configure-and-query) and
[bridge build contract](../../pkg/sql/compile/siriusbridge/README.md) for the
CPU, Sirius and combined cuVS build modes and guarded native provenance.
The native pin remains unchanged by E.

The current campaign accepts only complete current execution profiles and
supports the native MO oracle and embedded MO-reader routes. It runs all 22
canonical queries at SF1/SF10 and streams 1/2/4, with 744 timing/correctness
runs and 264 separate resource runs. Existing correctness, performance and
resource gates remain mandatory. Historical captures are immutable and use
their recorded tool revision for inspection.

The offline upgrade uses the previous release to stop Flight admission, drain
consumers and complete recovery before starting this release. The old owner
retains protection until quiescence. The new binary never interprets old state.
Rollback restores the previous binary with its matching configuration. No new
file-service operations, drain-verification APIs or compatibility bridges are
part of E. F and dependency/Docker/query-optimization work remain excluded.
