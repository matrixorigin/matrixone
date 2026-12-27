# File-service cache ownership, eviction and object downloads

Version: v4, 2026-12-26. Scope: [PR #32275](https://github.com/matrixorigin/matrixone/pull/32275) and its follow-ups, issue [#32274](https://github.com/matrixorigin/matrixone/issues/32274). Builds on [thrash-aware whole-object prefetch](20261102-thrash-aware-prefetch.md) (#32033, #32034, #32040).

## Review status

The implementation already existed when this design was written. The PR's earlier
reviews found no runtime defect but stopped at the missing versioned design for a
change of cache ownership, concurrency and capacity bounds. The original PR required
independent review of the design-only commit before implementation review could
resume. Material deviations from this document require a new version and review.

v2 merged with #32275. v3 recorded the fixes from review of the merged code.
A download keeps its reader's deadline and ends when the disk
cache closes; the cost estimates use only downloads from object storage and range reads
read to the end; reads of a downloading object count toward its read share; an item
larger than the disk cache's capacity is evicted first; and an item is neither evicted
nor counted toward eviction before its insert notification returns.

v4 is pending review. It describes the switch from S3-FIFO to W-TinyLFU in
[#34090](https://github.com/matrixorigin/matrixone/pull/34090) and the index and
frequency sketch changes in [#36325](https://github.com/matrixorigin/matrixone/pull/36325).

## Problem

The file service caches object data in three places on a CN: a memory cache of
decoded data, a meta cache of object metadata, and a disk cache of object files and
ranges; the index-file cache keeps whole index files on disk. Before this change the
memory, meta and disk caches shared one generic FIFO cache, and the index-file cache
used an LRU.

- **Ownership.** Callers managed the reference counts of cached values through insert
  and evict callbacks. A missed or doubled callback leaks a value or frees one still in
  use; memory-cache values are manually allocated, so the latter corrupts memory.
- **Visibility.** A key could be found before its value was fully inserted, so every
  caller had to handle half-inserted entries.
- **Capacity.** Under parallel inserts the memory cache stopped evicting and stayed at
  about twice its capacity.
- **Disk admission.** In the original comparison, S3-FIFO evicted files before
  TPC-H read them again one full round later. With TPC-H and vector search
  alternating on a 4 GB disk cache, about twice as many objects were read from
  object storage as with LRU, and TPC-H rounds were about 27% slower.
- **Concurrent readers of a downloading object.** A read that misses the disk cache
  for a whole object downloads it. Other reads of the same object waited up to 200 ms
  for the whole object, then read their ranges from object storage anyway, because a
  large object rarely finishes in 200 ms. The reader that started the download waited
  for all of it.
- **Thrash signal.** A table whose whole-object files were evicted unread switched its
  narrow reads to ranges, and switched back after a quiet period with no such eviction.
  While switched it fills no whole object, so none can be evicted, and the quiet period
  always ran out: after a pause or a phase of other work the table downloaded whole
  objects again only to have them evicted unread.

## Goals and non-goals

Goals: the cache, not its callers, owns value references; a key is never visible
half-inserted; memory use has a stated bound under any concurrency; the disk caches
evict least recently used files; an object being downloaded is fetched from object
storage once, and its readers wait only for their own bytes; a table switches its
narrow reads back to whole objects only with evidence that they fit.

Non-goals: changing what is cached or the on-disk cache format; changing query
results; a general-purpose cache library; tuning the policy per workload at runtime.

## Contracts

### Memory and meta caches: W-TinyLFU with cache-owned references (decision)

The `pkg/fileservice/s3fifo` package kept its name when both caches switched to
W-TinyLFU. Frequency-based admission lets a scan larger than the cache reuse
entries on the next pass.

- **Admission.** New values enter a FIFO window with a target of 1% of capacity in
  bytes. The rest belongs to the main cache. When the window overflows, its oldest
  value moves to probation in main if it fits. Otherwise it competes with main's
  eviction candidate. The higher estimated frequency wins. Ties favor the resident
  with one exception. If both estimates saturate at 15, the newcomer wins once
  CLOCK has found the resident unread 128 times at the same queue position.
- **Eviction order.** Main has two FIFO queues, probation and protected. CLOCK
  looks for the oldest unread value on probation, or in protected if probation is
  empty. A hit records a read without moving the value. When CLOCK finds a read
  on probation, it promotes the value to protected and clears the read count.
  In protected, it gives the value another turn for each recorded read. When
  protected exceeds its target of 80% of main, its oldest unread values go back
  to probation. Each queue has one order across 16 policy shards.
- **Before decoding.** For a cacheable miss of known size, the memory cache calls
  `Admits`. If `Used` plus the backing size exceeds main's share, the key faces the
  same frequency comparison when main has a candidate. The memory cache decodes
  a losing value into a transient buffer. `Admits` does not count the lookup again.
- **Frequency.** `Get` and `TryGet` count hits and misses. The sketch computes all
  four counter positions from the mixed key hash before the first update. Each
  4-bit counter lies in a different word of the same 64-byte block. The sketch
  visits all four in order, even if one has saturated. Their minimum estimates
  the key's frequency. Periodic sweeps halve the counters one block at a time.
- **Lookup.** The low eight bits of the key hash select one of 256 index shards.
  Higher bits of the same hash select a four-slot bucket. Each slot holds a hash
  and an entry pointer. A matching hash on an occupied slot requires a full key
  comparison. If no slot matches, lookup checks the shard's overflow map by key,
  even when a deletion has left a slot empty.
- **Growth.** All shards of a new cache share one read-only empty bucket. The first
  insert into a shard gives it two private buckets. If the target bucket is full
  and at least half the shard's slots are occupied, the shard doubles its bucket
  array once per insert, up to 4,096 buckets. Entries that still do not fit go into
  the overflow map. Splits leave existing overflow entries there.
- **Ownership.** The cache retains its own reference on insertion and releases it
  after removal. A successful `Get` or `TryGet` retains a separate reference for
  the caller to release. For metadata byte slices, `Retain` and `Release` are
  no-ops. The `s3fifo` callbacks `OnInsert` and `OnRemove` transfer no reference.
  They and the cache's value releases run outside the `s3fifo` locks and may call
  back into the cache. `MemCache` separately serializes its `PostSet` and
  `PostEvict` callbacks for the same key.
- **Publication.** `Set` saves the cache's sequence number before looking up the
  key. Under the index shard lock, it repeats the lookup only if the sequence
  number changed. It checks the read version, charges the bytes, then indexes the
  value. The value becomes evictable after the insert notification returns.
  Deletion or eviction can remove it before `Set` returns. A failed insert publishes
  nothing. Replacing a value with one larger than capacity deletes the key.
- **Accounting.** `Used` counts the backing capacity of cached data or the length
  of cached metadata. It also counts outstanding reservations for memory cache
  buffers. Insertion claims a reservation atomically and charges only the difference.
  `Unreserve` returns unclaimed bytes. Eviction subtracts the value's bytes even
  if a reader still holds it. The counter excludes index and policy metadata.
- **Eviction and bound.** One goroutine evicts at a time. If the evictor is busy,
  insertions can defer eviction until `Used` exceeds capacity by more than a
  sixteenth. Above that threshold they wait to evict. Usage can also exceed capacity
  after a capacity reduction. `EvictTo` works toward its own target and can stop
  early on cancellation or when no evictable values remain.
- **Lock order.** Evictor, then policy shard, then index shard. A `Get` takes only
  its index shard lock. The frequency sketch uses atomic updates.

### Disk caches: sharded LRU (decision)

- The data disk cache evicts least recently used files, as the index-file cache already
  did; both use the same sharded LRU.
- **Order.** Keys are spread over shards, each ordered by a global stamp of last use.
  Eviction removes the evictable item with the oldest stamp across all shards when it
  removes it; an item that becomes evictable, or is inserted as oldest, while an
  eviction scans may be passed over by that scan. Files found on disk at startup are
  inserted as oldest, and so is an item larger than the capacity, which eviction then
  removes before any other; a use of it does not make it newer.
- **Held entries.** Index-file entries that are held are never evicted.
- **Eviction and bound.** Inserts leave eviction to an evictor already running, which
  checks again when it stops, so a burst cannot lose a wakeup. Eviction removes
  bounded batches and runs every removal callback outside all locks, so a callback may
  use the cache; if a callback panics, the remaining removals still complete. An item
  is neither evicted nor counted toward eviction before its insert notification
  returns, so the notifications of one inserted item arrive in order and an item
  larger than the capacity evicts no other while it waits. The
  index of a file and its bytes on disk stay in step through the existing disk-cache
  update protocol.

### Narrow reads switch back only when whole objects fit (decision)

This amends the turning-off rule of the
[thrash-aware prefetch design](20261102-thrash-aware-prefetch.md): a table's signal turns
off after its quiet period only while another whole object fits in the disk cache
beside the cached files and the whole-object downloads in progress. The per-table
choice of which table switches is unchanged. Bytes read from an object while it
downloads count as read from its cached file.

### An object being downloaded is fetched once (decision)

- While the disk cache downloads a whole object, it records how many bytes it has
  written. Every read of the object, including the read that started the download,
  takes the bytes already written instead of fetching them from object storage, and
  returns as soon as its own bytes are written. The rest of the object downloads in
  the background.
- A read whose bytes are not yet written waits if the download will write them no
  more than `disk-download-max-extra-wait` (default 200 ms) later than a range read
  could fetch them. The time to the bytes comes from the download's own rate, or that of
  earlier downloads from object storage; the time of a range read from the latency and
  bandwidth of the range reads the file service read to the end itself.
- A read beyond that margin reads its range at once only when its bytes are at most an
  eighth of what the download still writes before them; a read larger than that would
  fetch again most of what the download is about to write, so it waits instead.
- A wait is bounded by the predicted time plus the margin, after which the read falls
  back to a range read.
- A download that fails after a read got its bytes does not fail that read, and caches
  nothing. A read that waits for its download still fails when its own context ends. Until the read that started a download returns, cancelling it cancels the
  download; afterwards the download no longer depends on it. The download keeps that
  read's deadline and ends when the disk cache closes.
- Ranges read while their object is downloading are not cached separately.
- The cache's synchronous update mode, used only by tests, keeps the old behavior for
  the read that starts a download: it returns once the object is cached.

## Bounds and ownership of resources

| Resource | Owner | Bound |
| --- | --- | --- |
| Cached values and outstanding reservations | each cache tracks its own `Used` | at fixed capacity during inserts, capacity plus a sixteenth plus values being inserted |
| Index buckets and overflow maps | each memory or meta cache | eviction leaves the bucket arrays allocated, up to 64 MiB per cache on 64-bit systems (256 × 4,096 × 64 bytes). Overflow maps can retain additional space. Both are outside `Used` |
| Frequency sketch | each memory or meta cache | fixed at creation from the initial capacity, outside `Used` |
| Disk-cache files | disk cache index | capacity, evicted in bounded batches; files being written are counted against room for whole objects |
| Download records | the disk cache, one per object being downloaded | removed when the download is published or fails; at most one per object |
| Downloads continuing after their reader returned | background goroutines | 8 at a time; past that the reader waits for its download |
| Cost estimates | process-wide moving averages | constant size |

## Alternatives

- **Patch the FIFO cache in place.** Caller-managed references and half-inserted keys
  are part of its contract, so patching does not remove the defect class.
- **S3-FIFO on disk as well.** Measured: about twice the object-storage reads and TPC-H
  27% slower with TPC-H and vector search alternating (1 GB memory, 4 GB disk).
- **One lock for the disk LRU.** Simpler, but parallel Get-or-Set took 343 ns at 4
  threads and 706 ns at 12 against 106–115 ns and 143 ns sharded; end-to-end results
  are the same.
- **Decide whole-object prefetch by room alone.** Best after other work evicted the
  tables, but every narrow table reads ranges once the cache is full: warm filtered
  vector queries 2.5–3.5 times slower on caches smaller than the index (details in the
  prefetch design).
- **Readers of a downloading object always wait for it.** Fewest object-storage
  requests (3,373 against 5,365 in one mixed run) but the slowest first filtered round
  (p95 1,146 ms against 854 ms).
- **Readers never wait.** Fastest filtered rounds but about twice the requests (11,193),
  because on local object storage a range read costs about 1 ms.
- **A 50 ms margin.** On TPC-H SF10, two cold rounds at 1 GB memory and 4 GB disk: 53.4 s
  and 4,428 requests against 47.6 s and 2,552 at 200 ms on local object storage, and
  67.7 s and 3,199 against 49.3 s and 2,193 behind an emulated remote store (25 ms per
  request, 100 MB/s per stream). Small reads that share one download wait for it faster
  than each fetches its own range.
- **The duplication bound alone, with no margin.** 58.3 s and 5,926 requests on the same
  TPC-H runs: the reads behind a download are mostly small, about 38 KB, so the bound
  lets them fetch their ranges. It guards wide reads, and the margin decides the rest.
- **Configure the network speed instead of measuring it.** Object-storage latency
  varies with load from tens to hundreds of milliseconds; a fixed value is wrong in
  both directions. The margin expresses a preference, latency against requests, so it
  is configured; the speeds are measured.

## Compatibility, rollout and operations

- No persisted format changes. The disk cache keeps its file layout; existing files are
  indexed as least recently used on startup.
- New configuration: `disk-download-max-extra-wait` in `[fileservice.cache]`, default
  200 ms, the budget the previous fixed wait for a downloading object used. Larger
  values make fewer object-storage requests and slower reads; 0 the fastest reads.
- New metrics: `mo_fs_disk_cache_download_read_total{type}` counts reads of
  downloading objects served from written bytes, after waiting, or by range reads after
  a timed-out or declined wait; `mo_fs_disk_cache_download_declined_bytes_total` counts
  the bytes those range reads fetch again.
- Upgrade is by full shutdown; no mixed-version behavior is involved.
- Fallback: setting the margin to a large value restores waiting for downloads; the
  disk caches' policy and the memory cache's ownership model have no runtime switch.

## Validation and acceptance

- **Model tests.** For each of four capacities, a sequential W-TinyLFU model checks
  total bytes, window, probation and protected bytes, and the selected key's
  membership after each of 20,000 random operations. It checks all resident keys
  after mutations. The LRU test checks the full order and used bytes against a
  single-list model after each of 10,000 operations.
- **Lookup and frequency tests.** Tests cover shared empty buckets, overflow across
  splits, distinct keys with identical hashes, a second insert between lookup and
  publication, and updates when only one of the four counters can still increase.
- **Concurrency.** Used-byte accounting and exactly-once callbacks under concurrent
  operations; eviction order under a concurrent Get; all under the race detector.
- **Downloads.** Reads return their bytes once written, without waiting for the rest;
  fall back when the download fails, is cancelled, or ends short; read the published
  file after publication; decline a download far behind; and the configured margin
  reaches the disk cache.
- **Mutation checks.** Each regression test fails without its fix, including eviction
  from the wrong shard, an evictor that ignores the bound on background downloads, and
  uncounted downloads in the room check.
- **Performance acceptance.** On TPC-H SF10 and wiki_all 1M alternating at 1 GB
  memory and 4 GB disk: object-storage reads and TPC-H time no worse than main, warm
  vector search no worse than #32040 at 0.5/1.5, 1/4 and 1/8 GB, and filtered vector
  search after a TPC-H round faster. Fully cached (14 GB memory, 20 GB disk): no
  regression on TPC-H, vector search or TPC-C.

## Open questions

- The margin is measured on local object storage and behind an emulated remote store,
  not on a real remote deployment. Owner: the PR author, using the new metrics on a
  remote deployment, before changing the default.
- A whole-object download does not reuse ranges of the same object already cached,
  which can store those bytes twice until the ranges are evicted. Non-blocking.
