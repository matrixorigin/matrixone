# TableScan read diagnostics for #32985

Revision 1, 4.2-dev. The local scope covers 14 physical operator diagnostics.
The incident had single-lane reads with tens of seconds billed to filesystem
wait. A CN-wide mutex profile cannot assign those seconds to one statement.

## Accounting boundary

A TableScan reader call owns a fresh, fixed-size recorder. Propagate it only
through the reader context. Record elapsed time at the operation that does the
work. The scan goroutine alone exports nonzero values to OpStats.ExtraStats,
including on failure. Concurrent producers use atomics and never retain the
operator or its map. An old context cannot change a later call. Do not extend
the billing array, add wait time, change cache policy or emit per-read logs.
Version skew or a zero value can both produce an absent key.

| Key | Measured operation |
| --- | --- |
| MemoryCacheReadNS | One interval per IOVector lookup pass from the first eligible key through the end of the loop, including hit callbacks |
| DiskCacheReadNS | Reading the requested local extent with ReadFull, excluding decode |
| S3ReadNS | Opening an object reader and reading its body, including retries inside those calls. Stop attributing async whole-object fills at handoff |
| DownloadRegistryWaitNS | Taking the download registry mutex for a read lookup, including a shared decode recheck |
| EvictionLockWaitNS | Elapsed time acquiring the eviction mutex for decode reservations |
| EvictionLockWaitMaxNS | Largest individual acquisition interval, merged by maximum |
| EvictionLockCount | Acquisitions including uncontended and no-op passes |
| EvictionRetryCount | Extra calls to reachable eviction for the same allocation |
| EvictionWorkNS | Holding the mutex through the reachability check and victim selection |
| EvictionReleaseNS | Finishing a nonempty batch outside the mutex |
| DecompressNS | ObjectIO LZ4 decompression after buffer allocation |
| DecompressedBytes | Bytes produced by successful decompressions |
| MaterializeNS | Copying decoded block columns into output vectors, including ranked TopN keys |
| SlowLogNS | Formatting and emitting a slow read event after its threshold is met |

Totals use addition unless marked maximum. No nested whole-read timers. On a
serial path the residual includes allocation, seeks, file open, cache updates,
and uninstrumented reader work. The clock includes descheduling. Do not sum
maxima, counts or bytes with time, or equate overlapping workers with wall time.
The boundary excludes background prefetch and tails consumed after the reader
returns. S3 names the object storage interface even for local test backends.

## Design review and validation

Local design decision for revision 1: use the existing sparse ExtraStats export
and dedicated call ownership. Reusing a resettable global counter or storing a
mutable map in a shared context risks contamination from late asynchronous work.
No per-key labels or new locks. Use a local benchmark for recorder cost and
real cache paths. Check hit, miss, shared download lookup, slow log, eviction,
retry, maximum, LZ4, materialization, EOF, error and asynchronous isolation.
Verify physical-plan JSON and unchanged billing counters. No schema migration
or dependency on a coordinated deployment is needed.
