# Covered scalar equality in IVF PRE L2 searches

[Issue #33643](https://github.com/matrixorigin/matrixone/issues/33643) · [PR #33664](https://github.com/matrixorigin/matrixone/pull/33664) · [PR #33839](https://github.com/matrixorigin/matrixone/pull/33839)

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
scalar equality again against the same source table. The default and explicit
float32 encodings both preserve the original VECF32 entries. Historical
scans, lossy encodings, and additional predicates use their existing paths.
Explicit PRE can also use this plan when the IVF index stores INCLUDE
columns. The scalar index still supplies membership, and the source fetch
supplies projected payloads. The INCLUDE mode keeps its own plan.
After the covered search, a row fetch can use the scalar equality without
reading the vector again to evaluate the L2 bound.

## Qualification and ranking

* **Native candidates.** The IVF search obtains a score-ordered page from the
  entries reader. Within a physical block spanning multiple lists, the reader
  applies the encoded index-version and list prefix before selecting Top-K.
  Before accepting a row, the caller verifies exact PK membership,
  index version, list membership for a restricted search, and the source
  float32 L2 comparison. It rounds the square root of the squared score to
  float32 for that comparison and for a projected SQL L2 distance. The
  index score is monotone in the SQL distance, so the first out-of-bound
  score ends the qualifying prefix. NULL or invalid scores and an unverified qualifying prefix require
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
* **Probe budget.** PRE counts the distinct keys that satisfy the scalar
  equality before applying the distance bound. Up to 100 keys use the
  small-set exact search across all lists. For larger sets, both the native
  reader and strict SQL search only the requested lists. A selective bound
  or an empty list can therefore produce a short or empty page. FORCE ranks
  all qualifying source rows.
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
24 MiB of vector data. Avoiding concurrent backfills takes priority here. The
original covered-path measurements in #33664 showed about 2.5 ms of extra
latency on the warmed 512-key empty lookup. On its 32K Wiki fixture, the
100-client runs returned all 800 expected pages with lower peak process RSS.
For the probe-limited plan, acceptance in #33643 requires the indexed plan on
Wiki 10M and two 10,000-query rounds at 100 clients and 55 GiB per AP CN.
Record peak CN memory, restarts, completed queries, disconnects, QPS and P99.
