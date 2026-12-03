# Covered scalar equality in IVF PRE L2 searches

[Issue #33643](https://github.com/matrixorigin/matrixone/issues/33643) · [PR #33664](https://github.com/matrixorigin/matrixone/pull/33664)

## Planner decision

The Wiki query asks for the nearest ten rows satisfying both a file ID equality
and an L2 radius. On the 32K fixture, qualifying the keys through a secondary
index join used to fetch 6,553 wide base vectors before ranking. The planner
starts with the access it would choose for the complete predicate. It can
replace a costly vector backfill with a scalar-only index scan when that index
can reproduce the exact equality. An encoded prefix alone is insufficient.

The optimization requires explicit PRE, an integer primary key, synchronous
CPU VECF32 entries, and a finite upper bound on the same L2 expression and
fixed probe used for ascending rank. The planner must also be able to bind the
scalar equality again against the same source table. A historical scan, an
explicit quantization setting with a distance range, or an additional predicate
keeps its existing execution path. The outer fetch retains the source filters.

## Qualification and ranking

* **Native candidates.** The IVF search obtains a score-ordered page from the
  entries reader. Before accepting a row, it verifies exact PK membership,
  index version, list membership for a restricted search, and the source
  float32 L2 comparison. It rounds the square root of the squared score to
  float32 for that comparison and preserves the existing index score for
  ranking and output. Monotonicity permits stopping at the first out-of-bound
  score. NULL or invalid scores and an unverified qualifying prefix require
  exact SQL evaluation. If the CN denies memory for constructing or checking
  the optional native hint, the same read proceeds through strict SQL.
  If a native entries reader cannot reserve memory to install the hint, it
  can return an unfiltered candidate page for the same certificate check.
  This admission fallback requires the updated reader on the executing CN.
  Cancellation and other input or execution errors propagate to the caller.
* **Strict SQL.** The calling statement owns the source identity, equality and
  bound. The entries query reselects eligible source PKs with a semijoin in the
  same transaction, including its own writes. It binds one scalar (up to 65,535
  bytes for a string), applies the original L2 operator and bound before LIMIT,
  and preserves the index ordering for a ranked page. The semijoin can reread
  the scalar index.
* **Scalar key limit.** The outer producer emits at most 2,097,151 eligible
  primary keys. Parallel index scans can read beyond that limit. Up to 2,097,150 keys can form a complete native hint within
  one 16 MiB frame. The extra key signals that strict SQL must qualify the
  full scalar relation. The left join preserves all ranked rows, including
  a qualifying key outside the collected prefix. Each source primary key
  occurs at most once in the covered equality index.
* **The 100-row crossover.** PRE searches all lists for at most 100 qualifying
  keys. When a partial-list probe finds at most 100, a global query looks for a
  101st. If it finds one, PRE keeps the probed-list result. Otherwise it ranks
  all global matches. Proving there are fewer than 101 can scan all visible
  entries.
* **Distributed execution.** The outer table function consumes the runtime key set
  on its CN. The scheduler chooses the CNs for the inner entries SQL.
  Candidate reader Top-K gets a serialized `IndexReaderParam.SkipNaN` flag so
  NaN cannot displace finite matches within a remote block. An ordinary reader
  keeps its original NaN behavior. The strict semijoin uses the same scheduling
  rules as other internal SQL.

## Cost and release decision

The PR author chose to retain the covered path for wide, nonunique lookups.
The same low cardinality estimate can describe both a sparse lookup and a hot
Wiki file ID. A full 8,192-row block of 768-dimensional float32 vectors holds
24 MiB of vector data. Avoiding concurrent backfills takes priority here. On
the warmed 512-key empty lookup that decision cost about 2.5 ms. On the 32K
Wiki fixture the 100-client runs returned all 800 expected pages with lower
peak process RSS. Production-scale acceptance in #33643 depends on peak CN
memory, completed queries and disconnects for two 10,000-query rounds at
100 clients and 55 GiB per AP CN.
