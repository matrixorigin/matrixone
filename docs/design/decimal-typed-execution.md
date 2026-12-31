# Decimal execution without unnecessary vectors

Owner: #30860. Approved by the user with “Implement the plan” on 2026-11-04.
Risk: R3, hot arithmetic, expression ownership and allocation. This replaces
SIMD-first implementation planning, retaining historical designs and evidence.

## Contract

Keep DECIMAL(15,2), SQL inference, per-operation precision/scale and aggregate
accumulator types unchanged. Implementation branch: `perf/decimal-typed-execution`. One independent PR covers:
typed +,-,* operand execution and bounded complete aggregate-argument chains.
Do not change general SELECT/filter constructors or add a query-specific path.
The existing expression tree exclusively owns executors, literals and output;
specializations borrow leaves and delegate reset/free once.

Skip only provably lossless implicit casts over supported columns/literals.
Normalize bound literals once. Select typed kernels at preparation, not per row. A single binary root
requires an eliminated physical conversion; native arithmetic retains its
existing kernel. The SF10 disk confirmation exposed a Q6 slowdown when that
route was replaced without removing any widening work.
Add/subtract align scales exactly; multiply uses exact 64x64->128 and
128x64->256 primitives. Retain original result checks. Admit only operations
with proven representability and no rounding/scale reduction. Explicit/fallible
casts, parameters, variables, shared/memo nodes and unsupported types stay generic.
No sampled bounds, batch range scan, production big.Int, SIMD, JIT or new VM.

## Bounded chains and ownership

Admit unshared trees of at most four arithmetic nodes. A single-node chain
requires a proven eliminated physical widening/scale-conversion cast. Process 256 rows per
chunk in original tree order, with at most three 256x32-byte scratch buffers
(24 KiB arithmetic scratch payload per argument), charged through the existing
expression allocation owner. At most four normalized literal coefficients add
32 payload bytes; vector metadata and allocator rounding remain accounted.
The root writes its normal output vector. Only flat non-NULL inputs/non-NULL
literals initially use the chain path. Masks, broadcast columns, NULL/grouping
representations and ownership-transferring Eval use the original tree.
Validate runtime representations before mutation. Allocate scratch only after
admission, release partial allocations on failure, retain no input references
between evaluations. Preserve every intermediate boundary; never reassociate
or rely on final cancellation to suppress an intermediate error.
Keep the existing multiply/subtract specialization until replacement proves
semantic and performance equivalence. No public executor/aggregate API, SQL,
configuration, catalog or wire-format change.

## Evidence and delivery

Extend existing function/evaluator fixtures for exact arithmetic, widths,
scales, signs, carry/borrow, NULL/constants, rejected casts and fallback, chain
shapes/tails/admission bounds, intermediate errors, input immutability and
allocation failure/reuse/reset/free. Reuse minimal existing SQL setup for real
aggregate consumption, prepared reuse and metadata. Native exact values suffice
for narrow tests; existing wide test oracles may be reused. No production big.Int.

Measure complete dispatch/conversion/scratch/fallback work at tiny,256,8192-row
sizes before independent current-main Q1-Q22 acceptance. Record CPU/instructions,
allocations/temp bytes and all wall times with Total. Exclude cold runs; separate
profiles from latency scoring. Require work reduction and no confirmed affected
query/control/Total regression; gain is not mandatory. Independently investigate
slower signals. SF10 local; SF100 on server129 only after user resumes timing,
all CPUs, sufficient configured memory/cache, no swap/spill. Timing scripts only
execute/drain; no data/result verification. Leave draft while acceptance pending.
Use PR template; fresh authoritative-main merge/full prepush/self-review required.
After this scalar change, reprofile before designing SIMD. Division/modulo need
separate rounding/quotient/remainder/zero-divisor design. Preserve other PR plans.

## Checked multiplication in the int64 path

When the [decimal chain](../../pkg/sql/colexec/evalExpressionDecimalChain.go)
can use `int64` coefficients without rescaling, it checks each intermediate
result even if the declared type is wider. Since
[#36265](https://github.com/matrixorigin/matrixone/pull/36265), each
arithmetic helper slices its vector operands to the destination length
so the compiler can prove the indexes are in bounds without inlining.

For two row-aligned operands,
[`DecimalInt64Chunk`](../../pkg/sql/plan/function/decimal_int64_chunk.go)
multiplies four pairs at a time. It writes products in row order so the
destination can reuse an input buffer. It combines the four overflow flags
with bitwise OR and checks each remaining product individually. A single
overflow invalidates the narrow result for the entire chunk.

Since [#36747](https://github.com/matrixorigin/matrixone/pull/36747),
the chain can multiply directly from a dictionary. For example, in
`x * (1 - d)` with a flat `x` and a dictionary-encoded `d`, `evalDictNodes`
computes `1 - d` once per dictionary entry. For each row,
`DecimalInt64MulDictChunk` multiplies `x[i]` by `table[codes[i]]` without
first copying up to 256 coefficients into a temporary buffer.

The executor checks eligibility once per batch. At least one operation
must remain after precomputation, and each remaining operation must
multiply a row-aligned coefficient slice by a dictionary on either side.
The dictionary can hold input values or precomputed results. For these
chains, `evalChunk` selects `narrowProductChunk`. Other chains use
`narrowChunk`, which gathers dictionary values as needed. Both paths
combine overflow flags across operations, so a later multiplication by
zero cannot hide an earlier overflow.

On overflow, `Eval` recomputes the affected chunk and evaluates the rest
of the batch in the declared types. `EvalNarrow` instead releases its
output and reports that the caller must retry. When precomputing a
dictionary result, an overflowing entry may be unused, so the executor
evaluates that operation on the actual rows before deciding to widen.
