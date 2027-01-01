# Probing a semi or anti join on two BIGINT keys

Consider a left anti join that returns pairs missing from a second table.

```sql
SELECT p.src, p.dst
FROM proposed AS p
WHERE NOT EXISTS (
    SELECT 1 FROM known AS k
    WHERE k.src = p.src AND k.dst = p.dst
);
```

If `known` contains two copies of `(1, 2)`, a probe of `(1, 2)` finds a
match and a probe of `(2, 1)` misses. Duplicates on the build side do
not change either decision. Replacing `NOT EXISTS` with `EXISTS` reverses
which rows survive. The executor can use the same membership lookup for
both joins.

## When the iterator changes

[HashJoin](../../pkg/sql/colexec/hashjoin/join.go) selects the encoder
when it creates a probe iterator. This requires a left SEMI or ANTI join
with exactly two equality keys, no residual predicate and only probe-side
output. NULL-aware predicates and spilled buckets keep the ordinary path.

The first probe batch must exceed `hashmap.UnitLimit` (256 rows). The
first lookup needs to allocate scratch anyway. A larger batch can reuse
that storage immediately, even if only one row remains. A short first
batch keeps the ordinary iterator for its lifetime.

[WithInt64PairLookup](../../pkg/common/hashmap/iterator.go) accepts a
string-map iterator whose key format omits NULL markers. Each input must
be a flat signed or unsigned BIGINT vector with no nulls. The iterator
checks both vectors on every lookup. A constant, a dictionary, a null or
a type other than BIGINT sends that lookup through ordinary `Find`.
Later chunks can still use pair encoding.

## Why the same table works

The [build encoder](../../pkg/common/hashmap/strhashmap.go) concatenates
the native bytes of the two words in column order. Together they fill
the 16-byte minimum key length exactly. The probe writes both words at
once and points each key at its own 16 bytes. It preserves the high bit
of each word. It needs neither a sizing pass nor a separate table.

Cold lookups and growth use the original allocation checks. The iterator
retains the same scratch, owner and [miss filter](../../pkg/container/hashtable/miss_filter.go)
state. Both lookup paths overwrite every result slot, including misses.
For example, if row 1 hits and row 257 misses, the one-row tail must
overwrite the hit in slot zero. The join decides which rows to emit using
the existing match and validity arrays.

## Checks

- [TestHashJoinPairMembership](../../pkg/sql/colexec/hashjoin/membership_projection_test.go)
  checks both join types across two full chunks and a one-row tail.
- [TestFindInt64Pair and TestInt64PairGrowthFailure](../../pkg/common/hashmap/strhashmap_raw_batch_test.go)
  cover high bits, vector changes, iterator reuse and a short lookup
  after a denied allocation.
- [PR #36804](https://github.com/matrixorigin/matrixone/pull/36804) records
  the short-batch controls and the LSQB comparisons for
  [issue #36802](https://github.com/matrixorigin/matrixone/issues/36802).
