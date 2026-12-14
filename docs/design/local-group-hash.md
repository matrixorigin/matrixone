# Reusing complete string hashes in local aggregation

The existing portable ownership hash is 64 bits. The general string table
uses three words from a different hash of framed keys. Padding the portable
hash to three words would silently merge collisions. Keep the generic table
and its transactional preview/commit, but check candidate hits against the
actual group keys before publication. Use the existing output batches as
the dictionary of committed keys and input row indices for pending keys.
A disputed candidate gets a different discriminator and is previewed again.
The discriminator never participates in ownership or spill partitioning.
Mix the portable hash for probing because a partition already fixes some
low bits. NULL has its own identity, distinct from empty bytes.

## Alternatives and decision

* Recompute on receipt for remote exchange, legacy routing, subset keys,
  expressions, composite or inactive keys, collations requiring normalization,
  DISTINCT aggregates and operators that filter or reorder rows in between.
  No new wire field, protocol dependency, or persisted hash.
* A batch sidecar would require general mutation, clone and serialization
  rules. A dictionary cache would require stable dictionary identity across
  owners and does not help mostly unique flat inputs.
* Use an ordinary trailing uint64 vector only on a direct local Shuffle →
  Group edge with a single binary-comparison VARCHAR column. Locality and
  ordinary vector transport are complementary. Existing selection, pool
  capacity, copying, backpressure and release rules apply. No metadata is
  attached to the child's input. Producer scratch lives through pending
  writes and is released at reset/free. The receiver borrows only for the
  current call. Remote reconstruction defaults to ordinary recomputation.

Only consider multi-worker, high estimated group/input ratios. Check actual
variable payload before paying 8 bytes per row. Short, constant or unsuitable
batches omit the vector. The first producer to commit a decision before
routing data chooses one domain for the whole local exchange. Producers
racing on that first decision honor the winner. An ordinary decision skips
all later hash-vector work, even for wide batches. This can miss savings
when a narrow batch arrives first. A portable decision lets every receiver
consume wide batches, even when its own first input was narrow. Recompute
the same portable hash for uncarried rows and reloads in that case. Spill already
reads the resident first hash word and persists only keys and aggregates.
No spill format change.

## Admission and lifetime

Only enable the direct local edge when estimated groups are at least half
of input rows. A poor estimate can miss an opportunity. It cannot change
the grouping identity. The runtime requires complete string routing and
flat, unselected VARCHAR input in the ordinary raw-byte grouping domain.
First check the backing area, then count live bytes while hashing so that
a window retaining a large area cannot pass on backing size alone. Require
at least 80 bytes per row on average to limit the added payload to 10%.
This is a conservative traffic budget, not a measured crossover point.
The original key stays available for comparisons. Distinguish NULL from
empty bytes even though both route to owner zero. In the collision path,
discriminators advance only on a mismatching key. Each preceding occupied
discriminator belongs to a different key, so replay terminates even when
every hash is identical. A pathological collision chain costs extra probes.

The temporary vector belongs to the producer's memory pool. The borrowed
batch view is not an owner. Direct delivery uses the existing acknowledgement
before scratch reuse. Otherwise the queue copies all columns with the same
selection and accounts their capacities. BatchSet closes an incompatible
tail before appending a batch of another width. Cancellation joins the
producer before releasing scratch. The optimization never crosses an
intervening projection, clone of the data stream, or serialized edge.
Operator duplication preserves the local decision. An older peer has no
new field to interpret. Reload always derives fresh hashes from the keys.
GroupReusedHashRows counts rows admitted using the carried vector.

## Measurements

Apple M4, local DOP 10, high-NDV VARCHAR with ANALYZE, GROUP BY key,
COUNT(*) ORDER BY count DESC LIMIT 10. A test-only build overlay alternated
the original and forced paths in one process. Medians exclude a warmup.
CPU is process CPU in seconds, including background work. Memory is the
Group analyzer estimate, not process RSS. No spill on these shuffle plans.

| bytes | rows | rounds | wall s original / carry | CPU s original / carry | extra input | Group memory GiB original / carry |
|---:|---:|---:|---:|---:|---:|---:|
| 32 | 10M | 5 | .386 / .373 | 2.44 / 2.44 | 76.3 MiB | 1.28 / 1.28 |
| 94 | 10M | 5 | .884 / .788 | 4.15 / 4.08 | 76.3 MiB | 1.96 / 1.97 |
| 256 | 3M | 7 | .480 / .445 | 2.47 / 2.39 | 22.9 MiB | 1.33 / 1.34 |
| 512 | 3M | 7 | .726 / .718 | 4.09 / 3.80 | 22.9 MiB | 2.04 / 2.03 |

The prototype's automatic path also carried 32-byte keys (.393 s,
2.43 CPU s). That control showed no consistent gain and paid 25% extra
payload, so the final gate skips it. Automatic wall/CPU medians for
94, 256 and 512 bytes were .792/3.95, .491/2.36 and .736/3.93 seconds.
The wall-time spread does not establish a general latency improvement.
The final build confirmed unchanged 32-byte input size (534.06 MiB),
and 94-byte owner counts remained 997857–1000813 across ten owners.
The low-NDV control (100 groups in 1M rows) kept MergeGroup.

BenchmarkStringGroupAdmission isolates 256 unique rows without transport
or publication. Original vs reused ns per unit were 4198/2363, 4493/2450,
6218/2434 and 9135/2410 at these widths, with zero steady-state allocations
per operation. This does not measure the cost of duplicate comparisons.
Remote exchange, persisted hashes and changes to NDV estimation remain
outside this local optimization. Hardware cache counters and live
mixed-version deployment measurements were not available.

## Mixed-width regression

The same 133 rows in two batch orders exercise direct handoff and forced
spill/reload. For narrow first, the previous implementation sent 16,424 bytes
and reused zero hashes. The shared decision sends 15,384 bytes with zero
hashes. Wide first sends 16,424 bytes and reuses 130 hashes. The 1,040-byte
difference equals the two 65-row hash vectors. Both orders produce the same
65 groups. The test checks operator output bytes, not process memory.
