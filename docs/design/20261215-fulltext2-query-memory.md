# FULLTEXT2 query and load memory

- Status: Review required
- Tracking issue: [#34822](https://github.com/matrixorigin/matrixone/issues/34822)
- Builds on: [#34711](https://github.com/matrixorigin/matrixone/pull/34711)
- Design revision: 1
- Last updated: 2026-12-16

## Design-gate classification

A major refactor of the FULLTEXT2 query and load paths: about 1,200 non-generated
production lines in `pkg/fulltext2`, on every ranked, streamed and filtered query
path and on index load, and a change to how the index cache charges a loaded
index. No catalog, storage, wire or configuration format changes.

## Problem and evidence

A FULLTEXT2 query searches every live segment of an index (a base plus CDC-tail
segments) and merges their top-k. Query memory grew with the data rather than
with the query:

| Per query, 128 segments × 2,000 docs, k=10 | Before |
|---|---|
| OR of two terms | 781 KB, 6,075 allocations |
| Same, k=1000 | 9.1 MB, 30,497 allocations |
| `+a ~b` (adjust) | 3.1 MB, 4,912 allocations |
| `+a p*` (prefix of 100 terms) | 30.6 MB, 139,073 allocations, 23 ms |
| Phrase stream | 343 KB, 1,314 allocations |

The causes were per-segment work that repeated across segments:
- each segment kept its own top-k heap and decoded the primary key and INCLUDE
  values of each of its winners;
- every term lookup allocated in the term dictionary;
- every term in every segment allocated its block metadata;
- dense boolean shapes materialized whole posting lists and kept a per-clause map.

Loading an index built two maps over every document with a boxed key each (about
290 B per document), and the cache charged a flat 256 B per loaded document
whatever the index held.

## Goal

Make the memory a query uses depend on the query, `k` and the worker count, not on
posting length, documents per segment or segment count. Two measures, kept apart:

- **Scratch:** what a query allocates and does not return. Bounded by the input,
  the leaves (terms, phrase slots, prefix sub-terms), `k` per worker, and one
  posting block and one position list per leaf.
- **Output:** the primary keys, INCLUDE values and scores handed to the caller,
  which grow with returned rows.

Recorded exceptions to the scratch bound:
- **Wide phrase-prefix slots** (more than 1,024 terms) keep their segment-sized
  presence bitset.
- **Prefix statistics** hold one document frequency per expanded term per query.
- **Unlimited non-streaming search** holds all matches by contract.
- **Dense boolean shapes** (`~`, groups, prefix clauses, mixed exact/prefix
  phrases) hold per-document arrays of the segment being scanned. These arrays are
  reused across segments.
- **Scheduling** keeps a visit order and a score ceiling per segment, a few words
  per segment, as before.

Load and resident memory follow the same rule: no boxed key per document, and a
loaded index is charged for what it actually holds.

## Contracts

1. **Results.** For every entry path, the returned rows and float32 score bits are
   identical to before. Each path keeps its own score rounding and summation order.
   Ranked WAND sums in cursor order, and the stream and dense paths in clause order.
   Different paths are not required to agree with each other.
2. **Ties.** Rows scoring above the k-th score are identical to before. Which rows
   tied at the k-th score are returned, and the order of equal scores in the output,
   stay unspecified, as before.
3. **Semantics** of every query form are unchanged: `~`, groups, prefixes, phrases,
   position-free indexes, JSON value queries, the high-df cutoff, and score ranges.
4. **Liveness and document frequency** are unchanged:
   - the copy with the highest recency is live;
   - at equal recency, the first segment in index order wins;
   - a delete hides a copy only when its recency is strictly greater;
   - each kind of term and phrase keeps its existing DF rule, including how an
     entry that fails validation is counted.
5. **Pruning** only skips a document whose score bound, under that path's rounding,
   is below the floor.
6. **Shared floor.** A worker publishes its k-th score only from a full heap. Using
   another worker's floor never removes a row the final merge would keep.
7. **Streams** keep one consumer that emits, per-worker batches, and stop and error
   propagation as #34711 defines them.
8. **WHERE prefilters** return the same membership whether they test stored bytes or
   decoded values: every operator, integer width, CHAR trimming and NULL.
9. **Cache charge.**
   - Before load, an index is charged with the measured load peak per document
     plus its files.
   - After load, it is charged with its resident per-document tables, the in-memory
     archive of each tail segment, its liveness bitsets and its mapped files.
   - The base load budget uses the same load peak.

## Decisions

- **Shared cursor and collector, specialized evaluators.** The posting cursor,
  term lookup and top-k collection are shared by all paths. The evaluators (WAND,
  conjunctive, DAAT, single phrase, dense) are not merged into one. This follows
  Lucene, which shares postings and collectors across several specialized scorers
  and gives no score equality across them.
- **One top-k heap per worker**, merged at the end, with primary keys and INCLUDE
  values decoded only for the final k. This follows Lucene's per-slice collectors and
  Elasticsearch's query-then-fetch.
- **Ties stay unspecified.** A deterministic choice at the cutoff would force WAND to
  treat an equal score as competitive, which costs pruning on data with many equal
  scores.
- **Dense shapes stay dense** with reused arrays. A dedicated prefix iterator would
  have to reproduce the dense path's MAX-then-weight bits, and the arrays already
  remove the cost.
- **Load estimate 128 B per document** (measured peak about 100 B) for admission;
  the measured resident tables for the loaded charge.
- **Unchanged:** document-frequency rules for damaged entries, and the summation
  order of each path. Changing either would change scores and is a separate decision.

## Alternatives considered

- **One evaluator for every boolean shape.** Removes the dense path, but needs new
  bound rules for negative weights, mixed phrase slots and prefix MAX, and risks
  changing score bits. Its benefit, as measured, is small next to the shared
  collector's.
- **A single global heap shared by all workers.** Fewer entries, but contention on
  every admitted row. Per-worker heaps with a shared floor avoid that.
- **Deferring prefix shapes.** Measured as the most expensive query form, so done here.

## Resource bounds and lifecycle

- **Pooled buffers.** Cursor buffers, block tables, phrase-walk cursors, dense
  arrays and term readers are pooled. A pooled object keeps no reference into
  segment bytes after release. Per-document arrays above about one million
  documents are not returned to the pool.
- **Per-worker state** lives for one query.
- **Memory per query.** Heaps hold workers × k entries and grow only as candidates
  are admitted, so a large LIMIT costs memory only for admitted rows.
- **Load.** One map over the primary keys and the delete set live only for the
  load. Liveness takes one bit per document.

## Compatibility and rollout

- **No format change.** No persisted format, plan or SQL behavior changes, and no
  migration.
- **Cache accounting.** The cache governor now sees a loaded index's true resident
  size. That size is smaller than the old flat charge, so the cache keeps more
  entries.
- **Admission.** The base load budget admits indexes up to about twice as many
  documents as before.
- **Rollback** is a source revert.

## Validation

- **Reference results.** The rows and score bits of every public query path are
  recorded from the code before this change and checked against the new code.
  - **Coverage:** ranked and streamed; BM25 and TF-IDF; limits 1, 7, 25 and
    unlimited; 1 and 4 threads.
  - **Layouts:**
    - one segment;
    - several segments with superseded keys, equal-recency duplicates and deletes;
    - varchar keys;
    - position-free;
    - JSON;
    - large segments whose terms span many blocks.
  - **Directory-cursor run:** the reference runs a second time with every term read
    through the directory cursor.
- **Mutation checks.** The reference fails on each of the following:
  - a one-ULP score change;
  - a different summation order;
  - a wrong top-k row;
  - an underestimated block bound;
  - a dropped prefix weight.
- **Prefilters.** A differential test checks that stored-byte prefilters match the
  decoded ones and allocate nothing per row.
- **Benchmarks.** Per-query benchmarks vary documents per segment, segment count, `k`
  and workers. Measured before and after, with interleaved runs:

| Per query, 128 segments × 2,000 docs, k=10 | Before | After |
|---|---|---|
| OR | 579 µs, 781 KB, 6,075 allocations | 400 µs, 8.3 KB, 56 allocations |
| AND | 362 µs, 655 KB, 4,151 allocations | 224 µs, 7.9 KB, 58 allocations |
| Phrase | 389 µs, 156 KB, 681 allocations | 375 µs, 4.0 KB, 23 allocations |
| `+a ~b` | 784 µs, 3.07 MB, 4,912 allocations | 484 µs, 301 KB, 554 allocations |
| `+a p*` | 23.3 ms, 30.6 MB, 139,073 allocations | 6.8 ms, 541 KB, 4,129 allocations |
| Load, 256k docs | 47 ms, 74 MB | 16 ms, 25 MB |

Across all benchmark shapes: time −34.6%, bytes −88.8%, allocations −83.4%.

On a single 200k-document segment, latency stays within about 2% of before: AND
+2.1%, streamed OR −3.9%, and OR, phrase and streamed phrase within noise (±3%).
Bytes per ranked query fall 54–65%. Accepted on 2026-12-16: a single large segment
has no per-segment work to remove, so a change within 2% there is expected.

- **Acceptance (pmc25, 143,550 documents).** Rankings, match sets, stream counts and
  score sums are identical to before on every query kind. Ranked queries
  (`IN BOOLEAN MODE` and `IN BM25 MODE`) gain about 17% QPS, and the other kinds
  stay within noise.
