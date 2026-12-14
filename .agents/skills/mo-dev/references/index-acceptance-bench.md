# Vector and fulltext index acceptance benchmarks

A vector or fulltext index change is accepted only when its search quality
holds at the speed it reports. The benchmark makes sure speed and quality don't
move in opposite directions: a faster search with worse recall, or one that
returns wrong rows, is a regression. This guide states the minimum benchmark
evidence for such a change. It adds to the [validation evidence](validation-evidence.md) rules; it
does not replace unit tests or BVT.

## 1. When it applies

**G-INDEXBENCH.** Apply it when a change can alter the results, ranking or cost
of building or searching an index:

- vector indexes: `ivfflat`, `ivfpq`, `cagra`, `hnsw`;
- fulltext indexes: `fulltext2`. Classic `fulltext` is legacy and outside this
  guide.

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
| Vector | `wiki_all` (768-D) | QPS and recall@k against the dataset's ground truth. When filtering or modes change, also measure each affected mode (`pre`, `post`, `iterative`, `iterative_filter`, `auto`) with its recall against the exact filtered ground truth, and check that every returned row passes the filter. |
| Fulltext | Rally `pmc` (English) and Chinese Wikipedia (`gojieba`) on `fulltext2`, plus Chinese RAG chunks as a hybrid search (`fulltext2` with `ivfflat` or `hnsw`; with `ivfpq` or `cagra` on a GPU host) | The fixed acceptance suite: QPS and latency p50/p90 for each query kind (boolean, `IN BM25 MODE`, natural language, phrase), with top-k agreement and the score at every rank against the base build, phrase matches that contain the sentence's source document, and phrase match sets equal to an exact scan without the index. The hybrid cases report vector recall against an exact top-k, alone and filtered by `MATCH` in each mode, count returned rows outside the `MATCH` set, and check BM25-plus-vector fusion (reciprocal rank) against the exact fused top-k. |

Also report index build time and index size when the build path changes.

### Choose the scale that reproduces the issue

Use the smallest scale that shows the behavior the change is about.

| Scale | Size | Use when |
|---|---|---|
| `wiki_all` 1M | about 3 GB of float32 vectors | The default for local runs. |
| `wiki_all` 10M | stored as `vecbf16`: about 15 GB of vectors, plus the index | Required when the issue shows only at scale: memory or cache pressure, spill, many objects, over-fetch, or a report made at 10M. |
| `pmc` 25% | 143,550 docs; about 2.3 GB table plus 3 GB index | The default for local runs. |
| `pmc` 100% | 574,199 docs; about 13 GB index | Required when the issue shows only at scale, or was reported on the full set. |
| Chinese Wikipedia | 200,000 docs; about 0.5 GB of text | Always part of the fulltext suite. |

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
  the filter modes. Its summary counts the returned rows that fail the filter
  and exits non-zero when there are any;
- `fulltext/acceptance.py`, the fulltext acceptance suite: the same cases,
  settings and query sets on every run (`ftcfg/acceptance.json`; `--large`
  adds `pmc` 100%, `--gpu` the `ivfpq` and `cagra` hybrid cases). Run it on the
  base and the head build, then `compare`, which prints each case's numbers
  with a quality and speed verdict and exits non-zero when quality fails.
  `fulltext/pmc_corpus.py`, `fulltext/wiki_corpus.py` and
  `fulltext/rag_corpus.py` build its corpora.

The READMEs document the dataset downloads, `LOAD DATA` loading and the cache
settings.

## 3. Comparison rules

- Measure base and head on the same machine and configuration: the same
  `.toml` cache sizes, data, index parameters, `k`, client concurrency and
  query set.
- Run a checkpoint and a warm-up pass before timing. Don't time right after a
  load or an index build.
- Record the base and head commits, machine, configuration, index parameters,
  concurrency and `k` beside the numbers.

## 4. Acceptance

- **Quality holds.** Zero or near-zero recall, or empty or wrong results, fail
  the change at any QPS.
  - Vector: recall against the ground truth does not drop below the base beyond
    run-to-run noise. Vector search is approximate, so the returned ids can
    differ between runs and builds; compare each build's recall, not its ids.
    In a filtered search, a returned row that fails the filter is a wrong
    result even when recall holds; there must be none.
  - Fulltext: scoring is deterministic. Top-k agreement with the base must
    hold, and the ranking must match: at every rank the same score, and within
    each group of equal scores the same documents. Equal-score ties may
    reorder; a tie at the k-th result may be filled by any document with that
    score, since documents tied beyond the cutoff are equally valid. Phrase
    matches must still contain the sentence's source document, and phrase match
    sets must still equal the exact scan. All of this holds unless the change
    alters scoring on purpose.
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
