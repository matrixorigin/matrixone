# Exact residual filtering before cached-column materialization

Owner: #30850. Implementation: branch `perf/exact-cached-scan-filter`.
This revision implements the coding plan approved in the conversation on 2026-10-29.

## Purpose and scope

Ordinary persisted scans currently materialize owned columns, evaluate predicates
into Boolean vectors, build selections, and repeatedly shrink the batch. Execute
a small exact predicate program inside ObjectIO's existing cache lease instead,
then materialize the surviving physical rows once. Keep cache limits, I/O policy,
SQL plans, storage formats, and output ownership unchanged.

The initial program accepts complete ordered conjunctions of built-in integer,
DATE, and Decimal64 comparisons against resolved literals of the same execution
OID/scale. BETWEEN lowers to two ordered comparisons. Admission never evaluates
another expression, parses a literal again, or changes type coercion. Reject
casts, unresolved parameters/folds, OR, strings/collations, floating point,
volatility, runtime filters, or any unsupported subtree as a whole.
A lone native BETWEEN remains on its existing fused vector evaluator. It has
one value pass already, so replacing it introduces selection/gather work rather
than eliminating repeated predicate passes. BETWEEN inside a larger admitted
conjunction still lowers to its two ordered comparisons.

## Interfaces and execution

An immutable `objectio.ExactScanFilter` owns typed scalar bounds and ordered
predicates. The scan compiles it once per Prepare from the bound expression tree.
A single internal `engine.ReaderFilterRequest` carries that program, the existing
owned-batch evaluator, and a metadata-only observation callback. Update callers
and consumers together; do not create a parallel Reader interface or expose
cache-backed vectors through the callback.

The fast read initially requires fixed-width projected columns and an ordinary
committed, non-appendable block,
no physical-rowid output, no Top-K/ordered limit, and a complete admitted program.
All other blocks and in-memory sources use the existing evaluator. Use current
storage selections or current tombstones to establish visible physical rows
before evaluating residual predicates. Retain block-coordinate ordering.

Use the existing column IOVector read and cache-policy/lease owners. A specialized
`ioutil.LoadColumnsDataByExactFilter` operation shares the existing read helper;
it performs no second fetch or speculative cache lookup. ObjectIO binds source
vectors privately, validates them, evaluates admitted predicates on visible rows,
and copies each output column once through existing Vector admission/metadata
owners. Unsupported source representations fall back to owned materialization
using the same already-pinned entries, before any filtered output is published.
Malformed data remains an error. Constant and NULL values retain SQL WHERE truth:
only TRUE survives. No cached source is normalized or mutated.

The predicate program compacts one block-bounded row selection in place between
predicates. It returns owned output plus scalar counts/duration, never borrowed
vectors or cache memory. Comparison kernels dispatch once per predicate/type;
no per-row expression dispatcher, allocation, or indirect callback is added.
Use the existing numeric comparison semantics, including signed Decimal64.

### Selection words for 32-bit comparisons

[PR #36581](https://github.com/matrixorigin/matrixone/pull/36581) packs comparison
results directly into the scan's selection bitmap. For example, TPC-H Q12
compares ship, commitment and receipt dates. Each comparison can only clear
bits in the current selection, so later predicates cannot restore a deleted
row or one that failed an earlier predicate.

On ARM64 with Go 1.27 or later and `GOEXPERIMENT=simd`, a less-than comparison
between two flat signed 32-bit columns, including DATE, processes 16 rows at
a time. Each true lane contributes a distinct power of two. Summing those
bits produces a 16-bit mask in row order. Up to four masks fill one 64-bit
selection word. The scalar loop handles any remaining rows.

For a 32-bit inclusive range, the scan tests `uint32(x) - lo <= span` with
unsigned arithmetic. Subtraction wraps, so a signed interval crossing zero
still works. For example, subtracting the encoding of −1 maps −1 and 0 to
0 and 1. A signed upper bound can use the same test with the minimum signed
value as its lower bound. The SIMD range loop needs a full word with more
than 16 selected rows. Sparse words visit only set bits and partial words
use scalar code. Builds without these SIMD kernels use scalar comparisons.

`ExactScanState` reuses one word per 64 physical rows. It copies an owned
input selection when enough words are available and reads other selections
through `Bitmap.Word`. A NULL in either column clears that row. The scan
reads NULL words directly only when `DirectWords` supplies enough usable
words, so shifted and short views keep their logical row positions.
`InitReadOnlyWords` exposes the result without a serialized bitmap header
and excludes bits past the block end from the count. The view is valid
until the state is reused or closed.

`TestExactScan32BitPositions` checks each output bit and a range crossing
zero. `TestExactScan32Selection` reuses the state across block sizes with
NULLs, shifted views and short selections. `TestExactScanRangeMatchesRowByRow`
compares the range path with scalar predicates on both sides of the sparse
threshold.

The ARM64 SF100 comparison in #36581 measured Q12 at 346.5 ms before
and 334.5 ms after the change across six paired link layouts. In the same
runs, Q5 after Q4 took 514.9 ms before and 519.4 ms after (+0.87%).
Q5 was slower in 10 of 12 pairs. The 95% interval across layouts was
−3.1 to +12.1 ms. Switching implementations in one binary gave 542.6 ms
and 539.8 ms, respectively. The discrepancy remains unexplained.

### Selection words for small dictionaries

[PR #36908](https://github.com/matrixorigin/matrixone/pull/36908) reduces
the work of testing a constant against a dictionary column. The scan
evaluates the comparisons once per dictionary entry. A byte at each
entry's index records whether that value passed every comparison.

On ARM64 with Go 1.27 or later and `GOEXPERIMENT=simd`, up to 16 answers
fit in a single lookup table. For a complete 64-row word with more than
16 rows selected, `andExactDict16` looks up four groups of 16 row codes.
Each answer is zero or one. Shifting each answer into its own bit
position before summing produces a mask in row order without carries.
Unused entries are zero. Codes outside the table, including the NULL
code `0xff`, also return zero. Intersecting the mask with the incoming
selection keeps previously rejected rows out of the result.

Sparse words visit only the set bits. The scalar loop handles a partial
final word, dictionaries with more than 16 entries and builds without
the ARM64 kernel. `TestExactScanDictionaryPrefix` checks where the scalar
loop resumes. `TestExactScanDictionaryMask` checks the row positions.

In the single-CN ARM64 SF100 comparison, Q6 used the lookup for the
11 discount values. The 50 quantity values stayed on the scalar path.
Across four paired starts, mean Q6 time fell from 164.09 to 145.01 ms.
Q21 rose from 406.42 to 411.68 ms with identical plans and zero calls
to the dictionary loop. The comparison in #36908 lists all seven queries.

## Ownership, bounds, and observability

IOVector scope owns every cache lease. ObjectIO's bound vector views terminate
before that scope releases. Selection scratch has one effective cleanup owner
on success, empty output, error, cancellation, and reset; do not retain input
references in the prepared program. Per-reader mutable execution scratch reuses
its vector headers and selection; Reset/Free close it, and every call clears all
borrowed views before returning. The program is bounded by its admitted
expression count; row scratch is bounded by the existing object-block row domain.
There is no new cache, worker, queue, wait, or persistent state.

Output vectors retain their destination types, allocation account, metadata and
capacity reuse. Existing cleanup owns partial owned output on failure. The
metadata observer counts visible pre-filter rows and represented input bytes,
records predicate CPU separately from filesystem wait, and prevents the generic
filter from running a second time. Generic execution retains its existing input
accounting. Reset and Free release the request/program with the scan generation.
Reader summaries retain their existing eager path.

## Alternatives and validation

Retaining the current evaluator avoids integration cost but retains temporary
Boolean vectors and repeated materialization/shrink work. Broad read-only vectors
would require every downstream mutator and lifetime to participate. The scoped
exact operation keeps borrowed bytes with their existing owner and gives generic
operators the same owned output contract.

Extend existing ObjectIO, block-read and table-scan tests for exact primitive
boundaries, NULL/constant/empty inputs, visible/deleted rows, selection ordering,
source immutability, malformed storage, allocation failure and reuse. Compare
with the existing generic evaluator using independently expected rows. Keep
unsupported expressions and filtered-row errors on their current path. Add a
small SQL BVT for eligible DATE/Decimal64 predicates and unsupported fallback.

Validate each candidate alone against current main containing #31767, using local
warm SF10, the same effective 16 GiB cache and 32 GiB application budget, cold
calls excluded, and separate latency/profile runs. Benchmark scripts execute and
drain without data/result verification. Report actual materialization work,
allocations, peak memory and Q1-Q22 effects. Confirm slower controls independently;
a confirmed regression blocks delivery. Structural counters and exploratory
profiles under a busy host are exposure evidence, not timing acceptance.
