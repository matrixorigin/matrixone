# Vector and fulltext index acceptance benchmarks

A vector or fulltext index change is accepted only when its search quality
holds at the speed it reports. A faster search that returns the wrong rows is
a regression. This guide states the minimum benchmark evidence for such a
change. It adds to the [validation evidence](validation-evidence.md) rules; it
does not replace unit tests or BVT.

## 1. When it applies

**G-INDEXBENCH.** Apply it when a change can alter the results, ranking or cost
of building or searching an index:

- vector indexes: `ivfflat`, `ivfpq`, `cagra`, `hnsw`;
- fulltext indexes: `fulltext`, `fulltext2`, `bm25`.

This covers their plugins, build and search runtimes, the planner rewrites
and pushdowns that choose or feed them (filters, membership, modes, `LIMIT`,
row fetch), their caches, and the read paths they depend on.

A change exempt from this guide is R0 (see
[risk levels](validation-evidence.md#2-assign-risk-per-closure-not-per-pr)),
or touches only tests, or cannot reach any index build or search path. Record
the reason in the delivery record. When in doubt, the guide applies.

## 2. Minimum evidence

Run every affected algorithm and search mode on the dataset of its family.

| Family | Dataset | Measure |
|---|---|---|
| Vector | `wiki_all` (768-D) | QPS and recall@k against the dataset's ground truth. When filtering or modes change, also measure each affected mode (`pre`, `post`, `iterative`, `iterative_filter`, `auto`) with its recall against the exact filtered ground truth. |
| Fulltext | Rally `pmc` | QPS and latency p50/p90 for each query kind the change reaches (term, phrase, boolean, natural language, BM25 ranking). Report result agreement: top-k overlap with the base build, and hit counts equal to an exact check (for example, a phrase count equal to a `LIKE` scan). |

Also report index build time and index size when the build path changes.

### Choose the scale that reproduces the issue

Use the smallest scale that shows the behavior the change is about.

| Scale | Size | Use when |
|---|---|---|
| `wiki_all` 1M | about 3 GB of float32 vectors | The default for local runs. |
| `wiki_all` 10M | about 30 GB of vectors, plus the index | Required when the issue shows only at scale: memory or cache pressure, spill, many objects, over-fetch, or a report made at 10M. |
| `pmc` 25% | 143,550 docs; about 2.3 GB table plus 3 GB index | The default for local runs. |
| `pmc` 100% | 574,199 docs; about 13 GB index | Required when the issue shows only at scale, or was reported on the full set. |

When the issue shows only at the larger scale, that scale is required. For
example, HNSW over-fetch is slow at `wiki_all` 10M but not at 1M (#34581), so
its fix needs 10M numbers. The larger scales may not fit a local machine: run
them on a host where they fit. A smaller set doesn't stand in for them, and
the change isn't accepted until they're reported.

### Size the machine and caches to the case

Before loading, check free memory and disk against the dataset, its index and
the caches. A run that swaps or fills the disk measures the machine, not the
change.

Set the CN's `[fileservice.cache]` for the claim under test:

- `memory-capacity`: the memory cache for table blocks and IVF entries;
- `disk-capacity`: the disk cache;
- `index-file-disk-capacity`: the index-file cache for HNSW, CAGRA, IVF-PQ
  and fulltext index files.

For a warm-search claim, the caches must hold the hot data and the index files.
For a cold or eviction claim, size them below the index on purpose. Use the
same settings for base and head, and record them with the results. The
mo_vector_benchmark README lists these keys and their defaults.

When the change reaches a GPU path (`cagra`, `ivfpq`, or any cuVS build or
search), GPU numbers from a supported GPU host are required. CPU numbers don't
stand in for them, and the change isn't accepted until they're reported.

Use [mo_vector_benchmark](https://github.com/cpegeric/mo_vector_benchmark) to
load, index and measure:

- `run_wiki.py` with the `cfg/*.json` configs, for `wiki_all` QPS, recall and
  the filter modes;
- the `fulltext/` suite, for fulltext QPS and result checks.

Its README documents the dataset downloads, `LOAD DATA` loading and the cache
settings. The `pmc` documents come from the Rally `pmc` track
(`https://rally-tracks.elastic.co/pmc/documents.json.bz2`); 25% is its first
143,550 documents.

## 3. Comparison rules

- Measure base and head on the same machine and configuration: the same
  `.toml` cache sizes, data, index parameters, `k`, client concurrency and
  query set.
- Run a checkpoint and a warm-up pass before timing. Don't time right after a
  load or an index build.
- Record the base and head commits, machine, configuration, index parameters,
  concurrency and `k` beside the numbers.

## 4. Acceptance

- **Quality holds.** Recall (vector) and result agreement (fulltext) do not
  drop below the base beyond run-to-run noise. Zero or near-zero recall, or
  empty or wrong results, fail the change at any QPS.
- **A trade-off is a decision, not a side effect.** If the change lowers
  quality on purpose, record it with numbers as a decision in the issue and
  the PR, and compare QPS at matched recall (for example, by varying
  `ef_search` or `nprobe`).
- **Speed holds.** A QPS or latency regression beyond noise needs a cause and
  a recorded decision.

## 5. Reporting

Put a compact base-versus-head table per dataset in the PR body:
algorithm, mode, QPS, recall or agreement, and p50/p90. Link raw logs instead
of committing them; see the delivery rules in
[mo-self-review](../../mo-self-review/SKILL.md#design-quality-and-delivery-scope).
