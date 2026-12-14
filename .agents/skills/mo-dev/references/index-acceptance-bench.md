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

Run every affected algorithm and search mode on both datasets of its family.

| Family | Datasets | Measure |
|---|---|---|
| Vector | `wiki_all` 1M and 10M (768-D) | QPS and recall@k against the dataset's ground truth. When filtering or modes change, also measure each affected mode (`pre`, `post`, `iterative`, `iterative_filter`, `auto`) with its recall against the exact filtered ground truth. |
| Fulltext | Rally `pmc` 25% (143,550 docs) and 100% (574,199 docs) | QPS and latency p50/p90 for each query kind the change reaches (term, phrase, boolean, natural language, BM25 ranking). Report result agreement: top-k overlap with the base build, and hit counts equal to an exact check (for example, a phrase count equal to a `LIKE` scan). |

Also report index build time and index size when the build path changes.

GPU algorithms (`cagra`, `ivfpq`) run on a supported GPU host. When none is
available, say so as a material limit; don't substitute CPU numbers.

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
