# File-service cache v2: range fills and the object storage server

Version: v2, 2026-11-27 (v1, 2026-11-26). Replaces the design of PR #32812 (closed). Builds on
[index-file I/O](20261024-index-file-io.md),
[thrash-aware prefetch](20261102-thrash-aware-prefetch.md) and
[file-service cache ownership](20261106-fileservice-cache-ownership.md).

## Review status

Approved by the developer and implemented on branch `disk_cache_range_fill`. The decisions
made during the implementation are under "Decisions and known limits".

## Problem

1. **Scans download whole objects for a few columns.** A scan that reads some columns of
   an object makes the disk cache download the whole object. On wide tables most of those
   bytes are never read, and a cache smaller than the data thrashes.
2. **IVF-Flat entries objects are not kept.** A search reads the same entries objects
   again and again; they compete with table data in the disk cache and are evicted.
3. **Object-storage connections have no owner.** Every file service of a process shares one
   HTTP pool; a semaphore is held across response bodies, writes and lists; direct reads,
   background prefetches and writes take connections in no order, so background work can
   starve a query.
4. **Memory has no single bound.** Download buffers, stream buffers and write parts are
   bounded apart, or not at all.
5. **One mechanism is written several times.** Whole-object downloads and range reads,
   synchronous and asynchronous publication, and path owners each have their own
   registration, join, failure and delete paths, which must be kept in step.

## Goals and non-goals

Goals (requirements):
- **Column-range read and prefetch.** A scan prefetches, and a read fetches, only the byte
  ranges of the columns it reads; local and remote scans alike.
- **Memory prefetch objects.** A prefetched range up to a memory limit is held in memory
  while it downloads, so reads of it do not wait for a file.
- **The index-file cache stays a separate cache,** with its own capacity, directory,
  eviction and idle TTL. IVF-Flat entries objects are cached in it.
- One kind of fill, one registry, one join rule, one publisher, one object storage server.
- The same bytes and the same errors for every read as on main.
- No deadlock, by construction; no work dropped to escape a stall; no read failed by a
  file-service timeout.

Non-goals:
- Merging the index-file cache into the disk cache.
- Changing the memory cache, the remote cache or any persisted data format.

## Architecture

Four owners, each with one job:

| Owner | Job |
|---|---|
| **Fills** | Download a range of an object into one cache. One registry of every fill. |
| **Object storage server** | Make every object-storage request of its file service; own its connections and memory. |
| **Publisher** | Make each finished file durable, rename it in, index it, evict for room, and remove files in order with the publications of the same path. |
| **Caches** | The disk cache (table data) and the index-file cache (index objects), each a set of immutable range files. |

Callers ask the fills for bytes: a scan prefetches the column ranges of the objects ahead;
a read looks in the memory cache, then the cache's range index, then joins or makes fills.

## Contracts

### Range fills (decision)

- A fill downloads the bytes `[start, end)` of one object into one cache and is identified
  by the object, the cache and the range. A whole object is the range `[0, size)`.
- A range fill's backing is a memory buffer when the range is at most
  `disk-prefetch-memory-max` and its memory fits now (see Memory), else a temporary file in
  its cache. A whole-object fill is file-backed.
- Only a whole-object fill splits into parts read at once; a range fill is one part.
- The size of a whole object is known before its fill registers, from the request, the
  cache, or the response to the first part the fill reads; the fill makes no request of
  its own for it, except when a cached range starts at the object's start and nothing told
  the size.
- A whole-object fill is planned as a read is: the bytes its cache holds are copied from
  it, the bytes a running fill of its cache holds are taken from that fill, and only the
  others are read from object storage. It waits on no other fill to end; a fill it takes
  bytes from is promoted with it. The first part of a whole object of unknown size may
  read bytes another fill holds; the rest starts once that part's response tells the size,
  while its bytes still arrive. When the response tells no size, the rest is read to the
  object's end after the first part, and an object that ends where the first part ends
  gives the rest no bytes. A first part answered as of an object with no bytes reads
  none, so a whole read of an empty object fails as on the disk backend.
- A fill is waiting, running or ended. All fills, in every state, are in one registry. There
  is no separate prefetch queue, live queue or worker pool; a waiting fill holds no
  goroutine and no resource.

### Prefetch

- A scan's prefetch makes waiting background fills for the column ranges it will read, with
  its due time and share. A request for bytes a waiting fill of the same cache holds merges
  into it; bytes a running fill holds need nothing; other bytes get fills at once.
- Waiting background fills are bounded by bytes. A waiting fill whose scans all ended and
  that no read joined is dropped, never started.
- A started fill first checks its cache, and ends without downloading when its bytes are
  cached.
- The cache's index is the authority on what is cached: a prefetch checks no cached file
  on disk. A cached file removed behind the cache is found by the read that opens it,
  which reads object storage, drops the file from the index and caches its bytes again;
  later prefetches download the file again. Main has the same rule.

### Reads join fills (decision)

- A read takes each byte it needs from the first of these that holds it: the memory
  cache, a range published in its own cache, a fill of its own cache, object storage.
- What a read reads from object storage, it groups by policy only: one range around its
  entries, each entry by itself (exact reads, sparse entries), or a whole object. The
  sources and their order do not depend on the grouping.
- A read that misses the cache joins every fill of its own cache that holds bytes it needs,
  waiting or running, each for the bytes it holds, and makes foreground fills only for the
  gaps. A fill that ended holds only the bytes it wrote.
- Joining a waiting fill makes it foreground and puts it before every background fill.
- A read waits until its own context ends or the fill stops. For bytes a stopped fill did not
  write, it makes its own fill; a fill that failed with a storage error fails its readers.
  There is no estimate of arrival time and no choice of the fastest fill.
- The two caches never join or cover each other.
- At most one fill of the same bytes into the same cache runs at a time when one covers the
  other; partly overlapping fills may each download their overlap, except a whole-object
  fill, which takes the bytes of the running fills it overlaps from them.

### The object storage server (decision)

- **One per file service.** It owns that file service's HTTP connection pool and memory
  budget. Nothing is shared with another file service or CN, also in one process. A server
  never calls another server.
- **Every request goes through it.** `Do(ctx, request)`: the request is data — read a range
  into a buffer or a fill's file, write bytes or a part, multipart create/complete/abort,
  list a page, stat, delete, copy — never a function. No other code reaches object storage,
  except the bucket validation at construction.
- **Nothing else runs while a request holds room.** No caller code, file, registry, path,
  eviction or publisher work runs inside `Do`; only bytes move and a fill's progress is
  noted.
- **Room.** At most min(`max-conns-per-host`, `concurrency`) requests run at once; they
  default to 128 and 1024, so the room is 128 when neither is set. The server itself has
  no floor: its room is at least 1, half of it, rounded down, for background requests;
  with a room of 1 there is no background share, and a background request runs as a
  foreground one.
  The configured settings have a floor of 64: a setting below 64 is rejected, and when
  one process runs several services (a launch with CN, TN and log services), the room is
  divided among them, never below 64; no upper bound. The pool holds as many connections
  per host as the room.
- **One order for room.** Foreground before background, then larger share, sooner due
  time, arrival. Background holds at most half the room. A running request is never
  stopped.
- **Retries.** The file service retries; the SDK makes one attempt where the file service
  retries. A retry waits for room again, holding only its own buffer.
- **Close** closes the server and the pool's idle connections at once. A closed server
  still makes the abort of a multipart upload, without room.

### Memory (decision)

- One budget per server: `object-storage-memory`; by default 5% of available memory,
  re-measured about every second, or 256 MiB when it cannot be measured.
- **Nobody waits for memory.** Every take is "fits now, otherwise a file": foreground up
  to the whole budget, background up to half.
- Memory stays charged to the class it was taken in until it is freed. Promotion changes
  the order of requests, not the charge of memory already taken.

| Memory | When it does not fit now |
|---|---|
| A fill's buffer | the fill is file-backed |
| A write part read from the caller's reader | the part is read into a temporary file |
| A write of bytes in memory (`IOEntry.Data`) | takes no memory: sent without a copy |

### Caller code never runs inside a request

| Caller code | How it runs |
|---|---|
| reads a stream | parts of at most 4 MiB, each one request into a buffer of the stream that ends before the caller reads it |
| receives bytes (`WriterForRead`, `ToCacheData`) | runs after its request ends |
| supplies a write (`ReaderForWrite`) | each part is read from the caller first, then one request writes it |
| handles listed entries (`List`) | one request per page; entries go to the caller between pages |

- A stream holds its own backing until it closes: its part buffers, a copy of bytes its
  read held in memory, or a section of a cache or fill file it holds open. A stream of a
  cache hit reads the cache file; an open stream keeps its bytes after the file is
  evicted or deleted.
- **A stream of object storage reads in parts** (decision, 2026-12-01). A stream that
  reads object storage, not a cache hit or a joined fill, reads its range as parts of at
  most 4 MiB, each one ranged request admitted on its own. A stream owns two part
  buffers, outside the server's memory budget, for as long as it is open, and never
  charges the budget. A part's buffer is no larger than the bytes of the range from the
  part's start, as the first response tells the object's size for a range of unknown
  length; a range of one part has one buffer. The read that opens a stream requests only
  its first part; the caller's second read, or a writer the stream is written to, requests
  the next part into the other buffer, so a caller that reads a prefix and closes makes
  one request. A buffer is free once the caller's read copies the last byte of its part, and the next
  part is requested into it then, so up to two parts are in flight while the caller
  parses. While the object's size is unknown (no size in the first response), the second
  part is requested only once a part ended with a full part's bytes, so an object shorter
  than a part is one request; from then on the stream reads ahead as with a known size,
  and its last part may be one request past the object's end. A part the caller waits for, and the first part, are
  foreground requests; a part requested before the caller needs it is a background
  request, promoted to foreground when the caller reaches it while it still waits for
  room. On a server with no background share (a room of 1) a stream owns one buffer and
  has one request at a time. The read that opens a stream requests its first part and
  returns once that request is open, with its error when it ended before. Closing a
  stream stops its parts in flight and frees its buffers. A range of unknown length ends
  with a part shorter than asked, at the object size the first response tells, or with a
  part answered as past the object's end. Every part after the first reads the version of
  the object the first response named; a part that finds another version fails the
  stream as changed (`ErrObjectChanged`), so a stream never returns bytes of two
  versions.
- A stream of bytes its read already holds in memory owns a copy of them: outside the
  budget when they are at most the part buffers a stream of the server owns (one part
  with a room of 1), charged to the budget when that fits then; otherwise it reads its
  range again as a stream of object storage.
- A read owns the stream slots of its entries. It empties them when it starts; a stream a
  slot held before is neither closed nor kept. A read that fails closes the streams it
  opened and leaves their slots empty. Each read is a new request with its own entries.

### Publication and files (decision)

- A cache file is written once under a temporary name and published by renaming it into
  place; it is never changed in place, only unlinked. A read that opened a file reads that
  file's bytes.
- Every finished fill and cached entry is published by the one publisher of its cache.
  Its queue is bounded; a full queue makes submitters wait, ended by their own context
  (the entry is then not cached). A waiting submitter holds nothing the publisher needs.
- Removals of cached files are queued apart, in order with the publications of their
  object. A delete waits for room while that queue holds as many removals as the
  publication queue holds publications; once its context ends, it queues its removals
  regardless. Evictions, repairs, reindexes and unloads never wait for room: they come
  from the publisher, fills and reads, at most one per cache file and reason.
- Only the publisher writes, renames or removes a published path. There are no path owners.
- A whole object is cached as the range `[0, size)`; there is no separate whole-file name.
  An object counts as cached whole (`IsWholeObjectCached`) when its cached ranges, one or
  several, cover `[0, size)` for the size the disk cache knows; with no known size, it
  does not (decision A, 2026-11-30).
- A read's wait time (`ReadWaitTracker`) counts what the read itself blocks on: its own
  requests, waits for a fill's bytes, its stream's waits for bytes and cache file opens and
  reads. A fill or a stream's request runs apart from the read and records nothing.

### Deletes, eviction and close (decision)

- **A cached object is immutable.** A path is written once, and written again only after
  it is deleted with nothing reading it in between; the caches keep no version of an
  object, and a read that overlaps a write or delete of its own path has no defined result,
  as on main (see "Paths written again").
- A delete stops every fill a prefetch made of the object before its object-storage
  request, so it never waits for room held by fills it stops. Before it returns, it stops
  the fills reads made and makes the object's cached bytes unreadable (memory cache,
  disk-cache ranges, index-file entry). It has each publisher remove the files without
  waiting for the removals; it may wait for room to queue them, until its context ends.
  A delete whose context ends still has them removed.
- Removing the files is cleanup: the bytes are unreadable before it runs. A publication of
  a deleted object that lands after the delete holds bytes no read asks for, and evicts
  like any file.
- Eviction removes ranges. A range whose file cannot be removed is never read again and
  still counts against the capacity; eviction skips it. A later delete of the object, or a
  publication over its path, removes it. An index-file entry whose file cannot be removed
  is never read again either.
- Close stops fills in every state before any of them frees its room, and wakes their
  readers.

## Deadlock freedom

- A request holding room waits only for object storage (bytes, an error, its context, or
  the idle timeout).
- A request waiting for room holds nothing but, on a retry, its own buffer.
- A read waits only for a fill or the server; neither waits for a read or caller code.
- A submitter waiting for the publisher holds nothing the publisher needs. A delete
  waiting for room to queue removals holds nothing either; the publisher never waits for
  that room.
- Nothing waits for memory. No server calls another.

So nothing waits in a cycle, whatever callers do.

## Alternatives

- **Incremental on the existing mechanisms (PR #32812).** It grew the file service by over
  6,000 non-test lines while keeping the old paths; rejected for this design built from main.
- **Make every fill file-backed.** Rejected: memory prefetch objects are required.
- **A shared server or pool per process.** Rejected: one file service's work must not
  starve another's.

## Compatibility and operations

- No persisted data format changes. A range file is named
  `r<offset>-<size>_<object path>.mofscache`, offset and size in lowercase hexadecimal
  without leading zeros, so that one name cannot belong to two objects and one range has
  one name. A cache file not named as a range file
  (one cached by main, or any other) is removed at startup,
  so the table-data cache starts cold after an upgrade and refills on use. With
  fix-missing on, main's whole-object files are kept until the restore has written their
  objects (or found them present), then removed; a delete of the object removes them.
- Fix-missing (`fix-missing`, `-fs-fix-missing`, `MO_FS_FIX_MISSING`) works as on main:
  at startup, in the background after the cache loads, the file service writes the
  objects missing from object storage of which the disk cache holds the whole, through
  its object storage server: from main's whole-object files, and from cached ranges that
  cover `[0, size)` for the size the disk cache knows. Close stops the restore and waits for it
  to end. A delete of an object the restore is writing waits for that write, then
  deletes, so the delete wins.
- New setting: `object-storage-memory`. Settings made pointless (e.g. the extra-wait
  setting) are accepted and ignored, with a log.
- Metrics: the server's room and memory by class; the publisher's queue depth and waits;
  fill and join counts.
- Upgrade is by full shutdown.

## Validation and acceptance

- Each contract above has a probe on a public entry point (`S3FS.Read`, `PrefetchObject`,
  `Delete`, `Close`) with gated storage, a control, and red/green evidence.
- `-race` with `-cpu 1,2,8`; dependent packages (objectio, disttae, readutil); the static check.
- TPC-H SF100 on two CNs, cold and warm Q1–Q22, at least as fast as the 2026-11-25
  baseline (cold 357 s, warm 220 s), with object-storage requests and bytes per CN.
- Net non-test growth of `pkg/fileservice` well below PR #32812's.

## Decisions and known limits

- **Room is not a multiple of the CPU count.** The requests in flight needed are about
  bandwidth × latency ÷ request size, which does not depend on the CPU count. The
  defaults stay as on main; the room is measured on TPC-H SF100 cold at 64, 128 and 256.
- **The configured room has a floor of 64 (decision, 2026-12-01).** A
  `max-conns-per-host` or `concurrency` in the configuration set below 64 is a
  misconfiguration: the file service fails to start with an invalid-input error naming
  the setting, rather than running with more or fewer connections than configured. 0
  means the default; 64 or more is a ceiling, as on main. The object storage server has
  no floor of its own.
- **A SQL file path's request cap is per file service (decision, 2026-12-01).** A
  `max-conns-per-host` or `concurrency` given in a SQL file path's options (`s3-opts`)
  caps the requests of each file service made for that path, as on main, not of the
  whole query; any value from 1 up to the configured `max-conns-per-host` is the room of
  that file service's server, and a larger one is rejected.
- **Removals of one path are queued once.** A removal of a path already queued for the
  same reason (evict, reindex, repair, unload, delete) is not queued again; the newest
  request's work runs.
- **A delete whose context ends queues past the bound.** Its removals are still queued,
  so the queue may exceed its bound by the objects of such deletes.
- **A file that cannot be removed is indexed again after a restart.** Which files could not
  be removed is held only in memory, so a restart reads such a file again as cached. Main
  has the same limit.
- **Ignored settings** (`disk-download-max-extra-wait`,
  `disk-prefetch-object-split-downloads`) are logged once per file service.
- **A read racing a delete** may return "not found" or the deleted bytes, as on main.
- **Paths written again** (audited on main, 2026-11-30; UDF rechecked after #29152).
  Table data, tombstones and metadata are written under new names and deleted by GC.
  objectio `Sync` deletes and writes again an object a rolled-back flush left behind,
  which no read has seen. Python UDF artifacts and their admission slots are named by
  their content and written once, never replaced; the older UDF import, which deleted and
  wrote its file again, has no caller. The snapshot-upgrade decision file is replaced while readers are
  stopped. The SQL diff output and `LocalFS` `Replace`/`Mutator` change files that are not
  cached data. External files (stage, external tables, Iceberg) are assumed immutable.
- **Deletes by another process are not seen.** An object deleted by another CN or
  process, or while this one was down, stays readable from this file service's caches
  until they evict it; the remote cache's deletes do nothing. Main has the same limit.
- **A whole-object fill is file-backed.** Memory buffers are for range fills; a whole
  object splits into parts read at once into one file.
- **The bucket validation runs before the server exists.** It is the one request made at
  construction, on the file service's own pool, and the only one outside the server.
- **A large streamed entry reads its own range.** An entry read through `WriterForRead` or
  `ReadCloserForRead` that is larger than `disk-prefetch-memory-max` does not join a
  covering file-backed fill, so its caller gets its parts as they are read.
- **`ColumnPrefetch` implies `SkipFullFilePreloads`.** A read that prefetches only its
  columns never preloads the whole object.
- **`IndexFileObject` never comes with `SkipAllCache` (decision, 2026-12-01).** The two
  conflict: one reads an object through the index-file cache, the other reads no cache.
  No caller combines them: `IndexFileObject` is set only by IVF-Flat entries reads, on top
  of a planner policy (`ColumnPrefetch`, `SkipFullFilePreloads`, `NarrowRead`) and a query
  context that never skips every cache; `SkipAllCache` is set only by reads of the
  storage engine (merge, loaders) and ETL paths, which never mark index objects. A read
  with both bits is outside the contract.
- **A closed server still aborts multipart uploads.** A write whose part fails after
  close aborts its upload, so no upload is left open at the provider.
- **A storage error of a joined fill fails the reads that joined it.** A read that joined
  a fill that failed with an error from object storage returns that error; a read makes
  its own fill only for bytes a fill stopped without an error did not write.
- **The index-file cache does not depend on the disk cache.** Index files put and held
  through the index-file cache (HNSW, IVF-PQ, CAGRA, fulltext2) are cached whether the
  disk cache is enabled or disabled. IVF-Flat entries objects are cached in it only while
  the disk cache is enabled; with it disabled they are read from the file service.
- **A read that skips disk-cache writes and does not fit in memory makes no fill.** It
  reads object storage itself; overlapping reads of that kind do not share a download.
- **A stream gets its bytes a part at a time.** Its caller reads no byte of a part
  before the part's request ends; a writer of `WriterForRead` gets the parts before a
  later part fails, as on main.
- **A stream on a backend without object versions reads later parts unconditionally.**
  Disk object storage and HDFS name no version, so a stream's parts there read whatever
  the object holds when each is read; their objects are written once (see "Paths
  written again"). Without a size in the first response (MinIO), a stream of unknown
  length owns full 4 MiB part buffers, requests one part until a part comes back full, and
  may make one request past the object's end.
- **A read to the end of an object reads its own range.** An entry of size -1 does not
  join a fill of part of its bytes, and a storage error of such a fill does not fail it.
- **A partly cached range is read whole.** A read or prefetch of a range the cache holds
  only part of fetches the whole range, as on main.
- **Caller code does not close its file service.** A callback of an operation (an index
  file's `Open`, a decoder) that closes the file service waits for that operation.
- **A merge follower waits for its leader's caller code.** A read that joined a merged
  read before its leader started a decoder waits for that decoder, up to the merge wait,
  as on main.
- **Fix-missing does not use range files after a restart.** A range `[0, n)` file does not
  tell whether `n` is the object's size, and sizes are not persisted. The restore runs at
  startup, when no size is known yet, so in practice it restores from main's whole-object
  files only; ranges count only for sizes learned in the running process.
- **An object name that does not fit in a range file's name is not cached.** The range
  file name adds `r<offset>-<size>_` (at least 5 bytes, at most 35) to the first
  component of the object's path and `.mofscache` (10 bytes) to the last, so a component the
  additions push past the file system's 255-byte limit leaves those reads and
  prefetches uncached; the read itself works, from object storage. A single-component
  name of up to 255 - 10 - len(`r<offset>-<size>_`) bytes is cached: always up to 210 bytes
  (the largest tag, `r7fffffffffffffff-7fffffffffffffff_`, is 35 bytes), and up to 226 bytes
  for objects under 4 GiB (`rffffffff-ffffffff_`, 19 bytes). A data object is named
  `<segment UUID>_<5 digits>` (42 bytes): a column at offset 128,000 of 16 KiB is
  `r1f400-4000_0193c3c6-6b1e-7a2f-9c4d-1a2b3c4d5e6f_00000.mofscache` (64 bytes), and with the
  largest tag the name is 87 bytes. MatrixOne names its
  objects far below this.
- **Kept files of main are not charged to the disk cache.** A file of main whose object
  the restore could not write stays on disk, outside the capacity, until a delete of its
  object or a later startup: with fix-missing the restore retries it, without it the file
  is removed.

## Open questions

- The order of commits for review.
