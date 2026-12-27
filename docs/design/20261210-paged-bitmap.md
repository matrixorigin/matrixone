# Paged bitmap: the exact integer key set of a membership

Owner issue: #34106. Builds on `20261012-filtered-vector-search.md` (the PRE plan shape and
its membership join).

Status: implemented in #34195 with the pbitmap library, github.com/cpegeric/pbitmap, release
`v1.0.3`, built from `thirdparties/pbitmap-1.0.3.tar.gz` into `libpbitmap.a` and linked
statically by the XCall SDK (including usearch search) and `libmocuvs`.

## Go binding through XCall

The direct cgo binding in `docfilter` violates the native boundary in #34224.
Keep the same pbitmap implementation and serialized bytes. The SDK already
links it for filtered search. Using a second Go implementation would require
maintaining the native reader layout twice. Binding the archive's symbols
directly would rely on incidental exports and exceed XCall's six arguments
for fixed columns.

`XCPBitmap_V1(uint64_t table_size, uint64_t fixed_size)` returns a pointer to
the SDK's immutable table or NULL for a size or status mismatch (OK 0,
budget 5). It follows the C ABI in `pbitmap.h` v1.0.3. In order the slots are
`pbitmap_` create, free, add_fixed_from, next, need, finish, merge_all, finalize,
bytes, count, range, or_words, contains, test_fixed, serialized_size,
serialize_into and load. Only add and test need adapters. Both take the
handle, a descriptor pointer, data and NULL words, then either start and
budget for add, or the result pointer for test. The descriptor is four
consecutive uint64 values in order of data bytes, element bytes, physical
rows and NULL buffer bytes. Constants have at most one physical row.

Use named C initializers, compile-time C offsets and a Go layout test to
pin the order on both sides. Change the symbol version for a change in
order, signature or meaning. The loader rejects incomplete tables before
publishing the binding. Each handle holds its table for the lifetime of
the SDK. Probes borrow buffers only for the synchronous call, with no
per-row allocation, lookup or lock.

`docfilter` retains admission and cancellation checks. A budget stop resumes
from the library's next row with the existing growing reservation. Denied
admission returns an error after settling unused bytes. Merge borrows one
native pointer per source for all attempts and frees sources on every exit.
For sparse sets the collector transfers its handle and reservation to
the finalized filter. The last reader frees both. For a dense copy, an
empty set or a failure, the caller still frees the collector. A dense
result has its own allocation and reservation. Loading a serialized filter
creates a separate native copy. No new worker or retry loop is required.

Deploy and roll back the binary and SDK together on a stopped instance.
A missing or incompatible table must fail `xcall.Ready` before service startup
and return an error on first use in standalone callers. The diagnostic names
`XCPBitmap_V1`. Replacing the SDK and restarting restores the matched pair.
No data migration or change to the SQL kernel ABI is required.

Verify matching and mismatched layouts, a stale SDK, constant and NULL
vectors, budget retry and release, multi-source merge, serialization and
filtered search against synthetic inputs. Run the native boundary check,
the affected packages under the race detector and the full static check.

## Problem

The PRE plan of a filtered vector search builds a membership: the set of primary keys of the
rows that pass the filter. Every index reader tests its candidates against it, and a
key-only SEMI join tests probe keys against it instead of building a hash table. Its keys are
integers, its size is not known before the build, and its distribution can be anything:

- **dense** (every key of a range: an auto-increment key under a filter on most rows);
- **clustered** (runs of keys: recent rows, a key range);
- **uniform at a low rate** (1% of a large table);
- **sparse or random** (hashed or snowflake-style keys, or a very selective filter).

The first version held the keys in pages of 2^16 bits and, once the pages would exceed 8 bytes
per key, turned them into key vectors that were sorted at the end. With several build
pipelines, a collector that turned sparse on its share made the merge convert and copy every
collector's keys, and the final sort ran on one thread: 2.7 s for 88M random keys.

## Scope

- The exact set of an integer key, built by the hash build or by parallel collectors
  (`MembershipCollect`) and merged by the hash build, on one CN.
- Its reads: membership tests from Go and C/C++ consumers (index readers, the cuVS mask,
  the key-only SEMI join), the key count and range, and iteration over its keys.
- Not in scope: non-integer keys (a bloom filter), and sets sent between CNs.

## Decisions

- **Pages of 8192 keys** (2026-12-10). A page has one of three forms:
  - no storage: its keys are **8-byte flat keys**, shared by all such pages;
  - **16-bit offsets** in a segment of one shared buffer, once a hashed count of its keys
    reaches the **entry threshold** (default 16);
  - a **bitmap** of 8192 bits (1 KB), once its keys reach the **sparse ratio** of the page
    (default 1/16, 512 keys, where a bitmap is no larger than the offsets it replaces); a page
    below it is sparse.

  Both are set when the bitmap is created, the sparse ratio as a denominator so that it keeps
  its meaning for another page size (0 takes the default; the entry threshold is 2 to 255 and
  at most the page's keys divided by the sparse ratio).
- **One structure.** A set never changes into another structure while keys are added; its
  memory stays within about 9 bytes per key for any distribution (8-byte flat keys and a
  1-byte counter; offsets 2 bytes; a bitmap at most 2 bytes per key).
- **Unsorted adds, sorted once.** Keys are added in arrival order. A collector readies its set
  at the end of its input (`finish`) without sorting its flat keys. The merge sorts only the
  flat keys left after every page that can take keys has taken them, in buckets on threads.
- **Thresholds count over all collectors.** A page whose keys are spread over collectors, below
  the entry threshold in each, gets its storage in the merge when its total reaches it.
- **One set per build.** A join that builds a membership is never shuffled
  (`20261012-filtered-vector-search.md`).
- **Libc only.** `pbitmap.c` depends on no MO code; MO's own glue (OR into a cbitmap) lives in
  `cbitmap.c`.
- **The merge sorts on its own threads** (2026-12-10): up to 8 threads, from 64K flat keys up,
  started by the C code outside MO's scheduler, for the duration of one merge.
- **Sparse pages are packed at finalize** (2026-12-11): exact segments, or a range bitmap
  over the words holding the page's keys.
- **The bytes are the set** (2026-12-11): a finalized set is serialized as its read
  structures, and a load copies the bytes once and reads them where they lie, with no page
  table, segment or bucket index rebuilt.
- **The shuffle rule covers every membership builder.** It changes plans only where a
  membership spec exists before shuffle planning (the DML pass); vector PRE and fulltext
  joins get their specs after it.

## Design

### Adding keys

A key whose page has storage goes into it. Another key is appended to the flat buffer and its
page's counter is incremented; at the entry threshold the page gets a segment. A segment that
reaches the sparse ratio becomes a bitmap. Keys of one page that arrive together (a run)
are added in one step: a run that brings its page to the sparse ratio goes into a bitmap,
and a shorter one into a segment of the size it needs. A run is collected in a scratch bitmap
first and given to the page only once its distinct keys reach the threshold, so pages
revisited between runs or runs of repeated keys do not make bitmaps of a few keys. Keys of a primary-key scan
arrive in key order, so most keys of a dense or clustered set never pass through the flat
buffer or a segment.

### Finishing and merging

`finish` moves a collector's flat keys whose page got storage later into it. `merge_all`:

1. merges every page of every set (bitmap with bitmap, bitmap with segment, segment with
   segment, a segment reaching the sparse ratio becoming a bitmap);
2. places every flat key whose page now has storage into it;
3. counts the remaining flat keys per page over all sets, and gives each page that reaches a
   threshold its storage, without sorting;
4. sorts the flat keys left: runs already in order and not overlapping are concatenated;
   otherwise the keys are split into buckets by their top bits and the buckets are sorted on
   threads. A bucket index is kept for lookups.

`finalize` is a merge of one set. A single set skips step 3: its counters already gave storage
to every page that reached the entry threshold.

### Packing

After the merge, `finalize` packs the sparse pages: their sorted offsets are copied into a
segment buffer of exactly their size, without size classes or free blocks. A sparse page whose
keys sit in part of the page becomes a range bitmap instead: the words covering its first to
last key, kept when they take at most the sparse ratio's bits per key (16 bits at 1/16, the
rule that makes a whole page a bitmap). Adding to, finishing or merging a packed set first
unpacks it into segments of size classes, within the budget of that call. When the packed form
does not fit the budget of `finalize`, the set stays unpacked and is still readable.

### Reads

A finalized set is immutable; any number of readers may test it at once. A test finds the
key's page: a bitmap or a range bitmap tests a bit, a segment binary-searches its sorted
offsets, and a key of a page without storage is looked up through the bucket index. Iteration
visits the pages in slot order and allocates nothing, so a reader charges no memory for it
(2026-12-12, #34195 review); the key list (`pbitmap_keys`) and serialization are in
ascending key order.

### Serialization

The bytes of a finalized set are its read structures, with every reference an offset into
them: a header of 10 words (magic, page table size, pages, 16-bit offsets, bitmaps, range
words, flat keys, buckets, bucket base and shift), the page table as it is hashed, the sorted
offsets of the segments (padded to 8 bytes), the bitmaps, the range words (per range page its
word count, then its words), the flat keys in ascending order and the buckets' first keys.
`pbitmap_load` copies them into one block and checks them once: every count bounded by the
length, each page found by its own lookup, sorted offsets within the page, bitmaps and range
words not empty at their ends, range pages within their page with their key count, sorted flat
keys in their buckets and on no page with storage. Bytes that fail are rejected. A loaded set
is read-only: `add` and `merge_all` refuse it.

### The membership built from it

At the end of the build the set is a cbitmap when the bitmap over its key range is no larger
than a sorted key array (a dense set), else the paged bitmap itself.

## Invariants

- Every non-NULL key added is in the set exactly once after `finalize`, whatever the order,
  duplicates or thresholds; `count`, `range`, `keys` and `contains` agree.
- No key is both a flat key and in a page with storage after a merge.
- A set never holds more than its byte budget (below), a merge's temporary buffers included.
- A finalized set is read-only.

## Memory admission

Every call that allocates (`add`, `finish`, `merge_all`, `finalize`) takes a byte budget: it
makes room for an operation before changing anything, and when the room would exceed the
budget it stops with `PBITMAP_BUDGET`, the memory it needs, and for `add` the first row not
added. Repeating the call with that budget completes it. A serialized set is reserved before it
is loaded at twice its size (the bytes held by the reader and their copy) plus its header. The
Go owner (`docfilter.PagedBitmap`)
reserves each budget with the CN memory admission before the call and releases what the set
does not hold after it; a refused budget doubles the next step, and a merge reserves its
sources' bytes upfront, so a call repeats a bounded number of times.

## Performance

Measured on 2M keys (C, best of several runs) and on 20M-row tables with IVF-Flat PRE queries
(1 and 2 CNs, against the 2^16-bit pages):

| keys | add | merge, 12 collectors | 20M-row query, p50 |
|---|---|---|---|
| dense (10% and 50% of ids) | 1.9 and 8.2 ms (old: 1.9 and 9.4) | 0.1 to 0.2 ms | within ±2% |
| 1% of ids | about 5 ms (offsets, sorted in place) | — | 9% to 15% faster |
| random 62-bit ids | about 8 ms | bucket sort on threads | 22% to 47% faster |

Lookups: a bitmap about 1.5 ns, a segment about 20 ns, a flat key 25 to 35 ns through the
bucket index (100 ns over one 2M-key sorted array). 88M random keys sort in about 0.4 s on one
thread with the bucket sort, against 2.7 s for one in-place radix sort.

Memory per key of 2M keys added in ascending order (random 62-bit keys in random order),
after `finalize`, against CRoaring roaring64 (live `malloc` bytes, before and after
`run_optimize`), sorted64 and a flat bitmap over the key range (2026-12-10):

| keys | key range | paged bitmap | CRoaring | CRoaring + runs | sorted64 | flat bitmap | paged, serialized | CRoaring, serialized |
|---|---|---|---|---|---|---|---|---|
| dense 100% | 2M | 0.13 | 0.13 | 0.00 | 8 | 0.125 | 0.13 | 0.00 |
| dense 50% | 4M | 0.26 | 0.26 | 0.25 | 8 | 0.25 | 0.25 | 0.25 |
| dense 10% | 20M | 1.32 | 1.26 | 1.26 | 8 | 1.25 | 1.27 | 1.25 |
| uniform 1% | 200M | 4.72 | 2.44 | 2.43 | 8 | 12.5 | 2.23 | 2.01 |
| uniform 0.1% | 2B | 8.02 | 3.34 | 3.26 | 8 | 125 | 8.00 | 2.12 |
| runs of 1000 | 100M | 1.20 | 2.57 | 0.05 | 8 | 6.4 | 1.07 | 0.01 |
| runs of 100 | 100M | 4.48 | 2.56 | 0.09 | 8 | 6.4 | 2.10 | 0.05 |
| runs of 10 | 100M | 4.46 | 2.48 | 0.49 | 8 | 6.4 | 2.11 | 0.41 |
| 2 keys per page | 8.2B | 8.02 | 5.20 | 5.13 | 8 | 512 | 8.00 | 2.50 |
| random 62-bit | 4.6e18 | 8.02 | 93 | 81 | 8 | — | 8.00 | 22 |

The paged bitmap is never above 8 bytes per key. Between the entry threshold and the sparse ratio it
holds about twice its serialized size: segments are rounded up to their size class and the
shared segment buffer to a power of two.

Speed of the same key sets (best of 3, one thread): build is the adds in batches of 8192
rows and `finalize` (CRoaring: `add_many` and `run_optimize`; sorted64: adds and its
sort; bitmap: setting bits over the key range); lookup is per key over 1M keys, half
present and half uniform over the key range, tested in batches of 8192 (CRoaring: one
`contains` per key):

| keys | build ms: paged bitmap | CRoaring | sorted64 | flat bitmap | lookup ns: paged bitmap | CRoaring | sorted64 | flat bitmap |
|---|---|---|---|---|---|---|---|---|
| dense 100% | 1.35 | 7.74 | 4.05 | 3.99 | 2.2 | 7.4 | 64.2 | 0.7 |
| dense 50% | 1.61 | 8.01 | 4.05 | 3.85 | 2.3 | 5.8 | 62.6 | 0.7 |
| dense 10% | 1.86 | 10.08 | 3.97 | 3.19 | 2.9 | 10.4 | 63.9 | 1.0 |
| uniform 1% | 4.03 | 10.04 | 4.08 | 1.42 | 22.9 | 45.1 | 65.7 | 3.2 |
| uniform 0.1% | 24.73 | 15.98 | 4.03 | 6.53 | 31.8 | 30.6 | 65.6 | 4.6 |
| runs of 1000 | 1.67 | 9.59 | 3.91 | 3.90 | 7.2 | 29.7 | 60.1 | 2.3 |
| runs of 100 | 3.34 | 9.97 | 3.96 | 3.85 | 26.4 | 47.1 | 61.1 | 2.4 |
| runs of 10 | 3.33 | 9.69 | 3.92 | 3.80 | 22.5 | 72.3 | 62.2 | 2.1 |
| 2 keys per page | 16.91 | 24.13 | 3.91 | 16.53 | 30.2 | 27.4 | 63.5 | 4.7 |
| random 62-bit | 15.62 | 481.63 | 47.73 | — | 31.0 | 116.5 | 63.8 | — |

sorted64 sorts keys that arrive in order cheaply; with random keys it takes 47.7 ms. The
paged bitmap's slowest builds are pages of a few keys each (uniform 0.1%, 2 keys per page):
short runs of a page below the entry threshold are added key by key with a page lookup and a
counter each, and `finalize` copies the 2M flat keys although they arrive in order (about
6 to 10 ms).

## Alternatives rejected

| Alternative | Why not |
|---|---|
| 2^16-bit pages that turn into key vectors past 8 bytes per key | A sparse share in one collector converted every collector's set in the merge; the final sort ran on one thread. |
| A per-page array for every page (CRoaring-like) | One allocation and table entry per lone key: about 88 B per key. |
| A shared buffer compacted (sorted, dense pages extracted) whenever it fills | Repeated sorts of sparse keys; slower than sorting once. |
| An 8 KB segment preallocated per page | Same memory as a bitmap per page; no saving for sparse keys. |
| Each collector sorts its flat keys, the merge interleaves them | Interleaving runs through a heap is serial; slower than splitting into buckets and sorting them on threads, and wasted when a page later gets storage. |
| 2^16-key pages with a 1/16 sparse ratio | Clustered keys (runs of a few thousand) stay offsets; 8192-key pages turn them into bitmaps at the same memory. |
| Copy the set into CRoaring or sorted64 at the end | The paged bitmap is no larger and is faster to test. |

## Validation

- `tests/test_pbitmap.c` (pbitmap repository): thresholds and their validation, dense, sparse, mixed, duplicated
  and clustered keys, NULL rows and narrow types, budget stops and resumes (dense and mixed),
  merges, serialization and its validation; each case checks count, range, keys, lookups and
  a serialization round trip.
- `tests/test_pbitmap_comb.c` (pbitmap repository): the design, checked against a sorted reference on eight key
  shapes with one and eight collectors, and timed against a sorted64 build.
- `pkg/common/docfilter/cbitmap_test.go` (`TestPagedBitmap*`, including the reservation bound of
  a merge), `pkg/sql/colexec/membershipcollect/collect_test.go`,
  `pkg/sql/colexec/hashbuild/key_batches_test.go`, `pkg/vectorindex/usearchex/search_test.go`.
