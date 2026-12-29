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
  eviction and idle TTL. IVF-Flat entries objects normally use it.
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

- A fill downloads the bytes `[start, end)` of one object into one cache, or only into
  memory for a read that skips cache writes, and is identified by the object, the cache
  and the range. A whole object is the range `[0, size)`.
- A range fill's backing is a memory buffer when the range is at most
  `disk-prefetch-memory-max` and its memory fits now (see Memory), else a temporary file in
  its cache. A whole-object fill is file-backed.
- Only a whole-object fill splits into parts read at once; a range fill is one part.
- A whole-object fill takes the object's size from the request or the cache when they
  tell it, otherwise from the response to the first part it reads; it makes no request of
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
- A fill is waiting, running or ended. Waiting and running fills are in one registry. There
  is no separate prefetch queue, live queue or worker pool; a waiting fill holds no
  goroutine and no resource.

### Prefetch

- A scan's prefetch makes waiting background fills for the column ranges it will read, with
  its due time and share. A request for bytes a waiting fill of the same cache holds merges
  into it; bytes a running fill holds need nothing; other bytes get fills at once.
- An unordered scan reads the metadata of the objects ahead of it, for their column ranges, on one
  goroutine of its own that runs while such reads wait, so it never waits for the
  metadata of an object it has not entered; it prefetches the columns of the object it
  enters, due now, before it reads them. At most a window of objects wait for that
  goroutine; one more is not prefetched ahead. The scan's end stops the goroutine and
  waits for it.
- Waiting background fills are bounded by bytes. A waiting fill whose scans all ended and
  that no read joined is dropped, never started.
- A started fill first checks its cache, and ends without downloading when its bytes are
  cached.
- The cache's index is the authority on which ranges are cached: a range prefetch checks
  no cached file on disk. A cached file removed behind the cache is found by the read that
  opens it, which reads object storage and drops the file from the index. Main has the
  same rule.

### Reads join fills (decision)

- A read takes each byte it needs from the first of these that holds it: its caller's
  caches, the memory cache, a range published in its own cache, the remote cache, a fill of
  its own cache, object storage.
- What a read reads from object storage, it groups as one range around its entries, each
  entry by itself (exact reads, sparse entries), or a whole object, by its policy and
  caches. The sources and their order do not depend on the grouping.
- A read that misses the cache joins every fill of its own cache that holds bytes it needs
  and caches as the read does, waiting or running, each for the bytes it holds, and makes
  foreground fills only for the gaps. A fill that ended holds only the bytes it wrote.
- Joining a waiting fill makes it foreground and puts it before every background fill.
- A read waits for the bytes it needs, until its own context ends or the fill ends. For
  bytes an ended fill did not write, it makes its own fill; a fill that failed with a
  storage error fails the readers still waiting for its bytes.
  There is no estimate of arrival time and no choice of the fastest fill.
- The two caches never join or cover each other.
- At most one fill of the same bytes into the same cache runs at a time when one covers the
  other; partly overlapping fills may each download their overlap, except a whole-object
  fill, which takes the bytes of the running fills it overlaps from them.

### The object storage server (decision)

- **One per file service.** It owns that file service's HTTP connection pool and memory
  budget. Nothing is shared with another file service or CN, also in one process. A server
  never calls another server.
- **Every request of the cache path goes through it.** `Do(ctx, request)`: the request is
  data — read a range into a buffer or a fill's file, write bytes or a part, multipart
  create/complete/abort, list a page, stat, delete, copy — never a function. No other code
  reaches object storage, except the bucket validation at construction, the disk
  backend's staging of a write in its own directory before the request that publishes it,
  and streams (see
  "Streams"), which include the writes of a caller's reader to object storage without
  multipart upload.
- **Nothing else runs while a request holds room.** No caller code, file, registry, path,
  eviction or publisher work runs inside `Do`; only bytes move and a fill's progress is
  noted.
- **Room.** At most min(`max-conns-per-host`, `concurrency`) requests run at once; they
  default to 128 and 1024, so the room is 128 when neither is set. The server itself has
  no floor: its room is at least 1, half of it, rounded down, for background requests;
  with a room of 1 there is no background share, and a background request runs as a
  foreground one.
  The configured settings have a floor of 8: a setting below 8 is rejected, and when
  one process runs several services (a launch with CN, TN and log services), the room is
  divided among them, never below 8; no upper bound. The pool holds as many connections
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
- **The budget is at least 128 MiB (decision, 2026-12-01).** A configured
  `object-storage-memory` above 0 and below 128 MiB is a misconfiguration: the file
  service fails to start with an invalid-input error. A measured budget below 128 MiB is
  raised to 128 MiB.
- **Nobody waits for the server's memory.** Every take is "fits now, otherwise a file": foreground up
  to the whole budget, background up to half.
- Memory stays charged to the class it was taken in until it is freed. Promotion changes
  the order of requests, not the charge of memory already taken.

| Memory | When it does not fit now |
|---|---|
| A fill's buffer | the fill is file-backed |
| A write part read from the caller's reader | the part is read into a temporary file |
| A write of bytes in memory (`IOEntry.Data`) | takes no memory: sent without a copy |

- **Write parts are also bounded per process (decision, 2026-12-02).** The part buffers
  of the writes of every file service of the process take at most `NumCPU` × 64 MiB, as
  on main, beside the memory of their own server; a part that does not fit both now is
  read into a temporary file. File services made per path (ETL, SQL file paths) so never
  hold more part buffers together than main allowed.
- **A write's copy for the disk cache fits the cache (decision, 2026-12-02).** A write
  whose bytes come from the caller's reader copies them into a temporary file of the disk
  cache while the copies of all writes of that cache fit its capacity. A copy that would
  pass it is emptied and dropped: the write uploads without filling the cache, and does
  not fail. Main kept this copy in memory, without a bound. The cache file a write stages
  from its bytes, in memory or in that copy, counts as one of these copies from its first
  byte until its publication is released, so a write from the caller's reader holds two
  while it stages; a staged file that would pass the capacity is dropped the same way.

### Caller code never runs inside a request

| Caller code | How it runs |
|---|---|
| reads a stream | reads the body of the stream's own request, outside the server (see "Streams") |
| receives bytes as a stream (`WriterForRead`) | runs on the stream's own request, outside the server, holding its stream slot (see "Streams") |
| converts bytes (`ToCacheData`) | runs after its request ends |
| supplies a write (`ReaderForWrite`) | each part is read from the caller first, then one request writes it; to object storage without multipart upload (HDFS), it is written as a stream, outside the server |
| handles listed entries (`List`) | one request per page; entries go to the caller between pages |

- **A write to object storage without multipart upload is a stream (decision,
  2026-12-03).** HDFS writes no parts, so a write whose bytes come from the caller's
  reader is written through the stream storage, outside the server, under a slot of the
  open stream limit, and staged in an HDFS temporary file, as on main. It holds no room:
  its caller may read the same file service to supply the bytes. Staging them on the
  local disk first would need room on the node for the whole write.

### Streams (decision, 2026-12-02)

A stream is an entry read through `ReadCloserForRead` or `WriterForRead`: LOAD and external
tables, parquet and arrow, Iceberg, backup, table dump, log archive, export, upgrade
snapshots, `load_file` and datalinks, legacy column replay.

- **Two governors.** The object storage server governs every request of its file service
  but streams: scans, index reads, prefetches and fills, writes, deletes, listings and
  stats, with its room, order, memory budget and floor. Streams, which include the writes
  of a caller's reader to object storage without multipart upload, are governed by the
  stream governor. Neither takes room or memory from the other. Ordinary HDFS reads
  share the server's read client. HDFS writes share a separate client so shutdown
  can interrupt reads while writes finish. See [SQL file access](sql-file-access.md)
  for the lifetime of cancelable Datalink streams.
- **Streams have connections of their own (decision, 2026-12-02; reaffirmed
  2026-12-03 and 2026-12-04).** A file service on HTTP object storage reads its streams through a connection pool of its own,
  sized to the open stream limit. Only the pool is apart:
  the credentials and the rest of the client are the server's, set up once per file
  service. A stream never goes through the server, never waits for its room, and its
  connections do not count toward `max-conns-per-host` or `concurrency`. Under every
  policy, a stream entry joins no merged read and no fill, and waits for no request of the
  server; the other entries of its read may.
- **A stream is one request, as on main.** A stream that reads object storage is one
  request of its range whose body the caller reads: no parts, no read-ahead and no memory
  budget; a `WriterForRead` is given the body through one pooled 32 KiB buffer. Its retries, and the object version a retry reads, are
  those of the object storage, as on main. A response body closed before its end is read
  for at most 64 KiB more, within 100 ms; a body that has not ended by then has its request
  canceled and its connection dropped; main read the rest. A body that stops giving bytes holds neither its close nor
  its slot past that time.
- **Open streams are limited per process.** At most max(256, `GOMAXPROCS` × 16) streams
  of every file service of the process are open at once; the limit is not a setting. A
  LOAD opens about `GOMAXPROCS` streams on a CN, so about 16 LOADs run on a CN with all
  their streams open; a stream holds a connection. A
  stream takes its slot before its request opens and holds it until its body ends, fails
  or closes, whichever comes first; a stream that fails to open frees it, and a stream its
  caller drops unclosed frees it once it is collected. An open waits for a slot in
  arrival order; the wait holds nothing and ends only with a slot or with the caller's
  context, never with a file-service timeout.
- **Streams look up the disk cache and never fill a cache.** A stream entry is looked up
  in the disk cache; the memory and remote caches do not serve it, and its `Data` is not
  cached. A hit is read from the cache with no slot and no
  connection, and holds its own backing until it closes: a section of the cache file it
  holds open, or the entry's bytes, which a release of the read's vector leaves to it; an open stream keeps its bytes after the file is
  evicted or deleted. A stream never joins a fill and caches nothing.
- **A read takes the slots of its streams at once (decision, 2026-12-03).** A read first
  reads from object storage its entries that do not stream, so caller code they run may open streams of its
  own; then it takes a slot for each stream entry the caches did not serve in one grant,
  in arrival order, so it never holds some while waiting for others, and reads them each
  by itself. A read with more stream entries than the limit fails with invalid input
  before it reads anything. An entry with both a `WriterForRead` and a
  `ReadCloserForRead` holds one slot: the stream for its writer ends before the stream
  for its `ReadCloserForRead` opens and takes that slot. A slot no stream took is freed
  when the read returns. When several entries it reads from object storage fail, the
  read returns the error of the first it reads; it reads nothing more after that error.
- **A write that is a stream takes its slot first.** A write of the caller's reader to
  object storage without multipart upload takes its slot before it creates anything, such
  as its copy for the disk cache; while it waits, it holds nothing.
- A read owns the stream slots of its entries. It empties them when it starts, before it
  can fail; a stream a slot held before is neither closed nor kept. A read that fails closes the stream it opened
  and leaves its slot empty. Each read is a new request with its own entries.
- **Later, not now.** A stream may use the disk cache by a lookup and a tee above the
  stream governor, opt-in per caller. No caller does.

### Publication and files (decision)

- A cache file is written once under a temporary name and published by renaming it into
  place; it is never changed in place, only unlinked. A read that opened a file reads that
  file's bytes.
- Every finished fill and cached entry is published by the one publisher of its cache.
  Its queue of jobs is bounded; a full queue makes submitters wait, ended by their own
  context, which leaves the entry uncached unless the publisher took it first. A waiting
  submitter holds nothing the publisher needs. Files staged by reads and waiting to be
  submitted are outside the cache's capacity.
- Removals of cached files are queued apart, in order with the publications of their
  object. A delete waits for room while that queue holds as many removals as the
  publication queue holds publications; once its context ends, a removal that finds no
  room is still queued while a publication of its object is being published, and
  otherwise the sweep is queued in its place (decision, 2026-12-03). The
  sweep is queued at most once at a time; when the publisher takes it, it removes the
  stale files of every object that has stale files then, after the publications of those
  objects taken before it, and the publications of them taken after it wait for it. A
  delete makes its object's files stale before it queues, so the sweep needs nothing of
  the delete. Past its bound, the queue holds for deletes at most one removal per object
  with a publication taken by a worker, at most one per worker, and the sweep, however
  many deletes end their context. Evictions, repairs, reindexes and
  unloads never wait for room: they come from the publisher, fills and reads, at most
  one per cache file and reason.
- Only the publisher writes, renames or removes a published path. There are no path owners.
- A whole object is cached as the range `[0, size)`; there is no separate whole-file name.
  An object counts as cached whole (`IsWholeObjectCached`) when its cached ranges, one or
  several, cover `[0, size)` for the size the disk cache knows; with no known size, it
  does not (decision A, 2026-11-30).
- A read's wait time (`ReadWaitTracker`) counts what the read itself blocks on, such as
  its own requests and waits for a fill's bytes. A fill runs apart from the read and
  records nothing.

### Deletes, eviction and close (decision)

- **A delete makes the caches miss the object until it completes (decision, 2026-12-05).**
  A delete marks its objects in this process before its object-storage request, returns
  after making their cached bytes unreadable, and completes after its counted reads have
  returned; with none in progress, it completes before it returns. While an object is
  marked:
  - a `Read` whose first check sees the mark obtains its bytes from object storage alone,
    without reading or filling a cache (caller, memory, disk, index-file or remote) and
    without joining or starting a fill; one whose later check, once counted, sees it reads
    the entries it still needs the same way, keeping those it took from the memory cache
    before the mark. Such reads honor `ExactRead` and `ColumnPrefetch`, and allocate their
    buffers outside the memory cache, evicting nothing;
  - `ReadCache`, the direct memory lookup and `IsWholeObjectCached` report a miss;
  - `DecodeFromBytes` that sees it reads no cache and decodes the caller's bytes into
    buffers outside the memory cache, without caching them or sharing its result with
    other decodes;
  - a prefetch does nothing; a prefetch fences its object before it checks the mark, so
    one that passed the check before a delete adds no fill once the delete trips it;
  - every publication begun meanwhile (a fill, a prefetch, a write's cache file, an
    index-file `Put` of the object's entry, whether or not the range disk cache is
    configured) starts with its fence tripped, so it is not published.

  A read that may cache what it reads, in memory or on disk, counts itself in under its
  object and checks the mark again, and counts out when it returns, after every step it
  defers: a `Read` before it reads caller-supplied caches when it has any, otherwise once
  the memory cache, when there is one, has not served it whole, and a `DecodeFromBytes`
  from its start. A `Read` the memory cache serves whole, and `ReadCache`, cache nothing in the
  caches of this file service, and are not counted. A read's own disk-cache publication of
  bytes it read before the delete therefore begins while the object is marked, and starts
  tripped. A
  stream a read returns is not counted afterwards; the cache files its reads publish are
  publications, covered above. At
  completion the delete clears the memory cache of the object again and unmarks it; the
  memory, disk and index-file caches of this process then hold no entry of the object's
  earlier bytes that they can serve, though physical removal of its files may finish later,
  and a later response of another process's remote cache may bring the earlier bytes back
  (see "Deletes by another process are not seen"). The caches
  keep no version of an object; a path written again with different bytes is read with
  them once its delete completes (see "Paths written again"). The stated limits for a read
  that checked before the mark, other processes, a restart, caller-supplied caches and
  caches above the file service still apply (see "Decisions and known limits").
- A delete stops every fill a prefetch made of the object before its object-storage
  request; a stopped fill frees its room when its request returns. Before it returns, it stops
  the fills reads made and makes the object's cached bytes unreadable (memory cache,
  disk-cache ranges, index-file entry). It has each publisher remove the files without
  waiting for the removals; it may wait for room to queue them, until its context ends.
  A delete whose context ends still has them removed, by the sweep when the queue is
  full.
- Removing the files is cleanup: the bytes are unreadable before it runs, so a delete's
  completion does not wait for it.
- **One object path.** The objects being deleted, the memory and remote cache keys and the
  memory cache's deletes use the cleaned path at the service, as object storage and the
  disk cache do, so every spelling of a path within the service (`a/./b`, `a//b`, `/a/b`)
  names one object. A path whose `..` leaves the service's key prefix may reach in object
  storage an object another spelling also reaches, under another cache key: with key
  prefix `base`, `dir/object` and `../base/dir/object` name one object in object storage
  and two in the caches. MatrixOne builds no such path.
- **A range file is read only while the cache indexes it.** A range file the cache does
  not index is read, and indexed, only while the cache loads its files at startup; after
  that, such a file was evicted or deleted, and its read is a miss. The objects deleted
  while the cache loads are kept until the load ends, and a delete waits for the indexing
  of a file of its object under way, so the load indexes no file of one, nor
  any index-file entry directory of one; they are forgotten when it ends. An index-file
  entry directory the cache does not index is opened, and indexed, at any time; an entry
  being deleted is stale until it is removed, and is not opened.
- **A delete drops the publications begun before it (decision, 2026-12-04).** A write
  fences its object from before its upload until it returns, and every publication fences
  its object from its begin until it is released: fills, prefetches (from before their
  check of the mark), writes and index-file `Put`. A delete trips the fences of its object before it stops its fills,
  forgets its size and makes its cached bytes unreadable. A publication whose fence is
  tripped registers no fill for reads to join, records no object size, and is not
  published. A fill registered before the delete is stopped by it before it returns: from
  then on it is not joined, does not count as caching the object, and records no size. So a fill the delete does not stop
  is one registered after it, and a fill a read makes, which has no fence of its own, is
  registered while the read is counted. A range file is stale from before its rename until its publication indexes
  it, which it does only while its fence is not tripped; an index-file entry is made
  readable only while its fence is not tripped. One published while the delete runs
  removes its file. So no cache file of a write, fill or prefetch begun before a delete is read after
  the delete returns, at any stage of its staging, submission or publication.
- Eviction removes ranges. A range whose file cannot be removed is never read again and
  still counts against the capacity; eviction skips it. A later delete of the object, or a
  publication over its path, removes it. An index-file entry whose file cannot be removed
  is never read again either.
- Close closes the server's admission, then stops fills in every state, so room a stopped
  fill frees admits no new request. A reader of a stopped fill waits until the fill's
  request returns or the reader's context ends.

## Deadlock freedom

- A request holding room waits only for object storage (bytes, an error, its context, or
  the idle timeout) and, for a file-backed fill, its writes to the fill's file.
- A request waiting for room holds nothing but, on a retry, its own buffer.
- A read waits only for a fill, the server, or, as a merge follower, its leader's caller
  code (see "A merge follower waits for its leader's caller code"); a fill and the server
  wait for no read and no caller code.
- A submitter waiting for the publisher holds nothing the publisher needs. A delete
  waiting for room to queue removals holds nothing either; the publisher never waits for
  that room. The sweep waits for the publications of its objects taken before it, and
  those taken after it wait for it: every wait follows the order of taking.
- Nothing waits for a server's memory. No server calls another.
- The only wait of a stream is at its open, for a slot, before it holds anything; an open
  stream waits for nothing of the server. Slots are freed by the callers of streams, as
  they read them to the end or close them, and by a stream write when it ends.

So nothing waits in a cycle, unless a caller holds as many unread streams as the limit
while it opens another, as caller code of a read that holds the slots of its stream
entries may: that open waits until other callers end or close theirs, or its context
ends, as a per-file-service stream semaphore on main does. A merge follower that waits for
its leader's caller code ends with its own context.

## Alternatives

- **Incremental on the existing mechanisms (PR #32812).** It grew the file service by over
  6,000 non-test lines while keeping the old paths; rejected for this design built from main.
- **Make every fill file-backed.** Rejected: memory prefetch objects are required.
- **A shared server or pool per process.** Rejected: one file service's work must not
  starve another's.
- **Deletes ordered against every read and publication (reviewed 2026-12-04).** Deletion
  generations snapshotted by every read and checked at each publication, with a
  conditional insert in s3fifo; or a registry entry and lock per read. Rejected for their
  cost on every read and insert, the s3fifo change, and a lock held across cache
  callbacks.
- **A ghost list bounded by time and size, with a persistent delete journal (reviewed
  2026-12-05).** Rejected: a mark bounded by time or size alone could expire before a
  delete returned; a journal consulted as the fallback would keep the protection, but adds
  work to reads and needs ordered persistence, recovery and compaction.
- **Checks in every cache tier.** Rejected: the service's entries (`Read`, `ReadCache`,
  `DecodeFromBytes`, the prefetches, and the direct memory lookup `TryReadMemoryCache`)
  check whether the object is marked; the counted reads and the completion's clear cover
  what reads add to the memory cache, and the publication fences, with reads counted
  until their own publications begin, cover disk and index-file publications. These are the file service's entries for
  reading and prefetching object data. The index-file cache also has direct APIs
  (`GetIndexFileCache`) that vector indexes use for their own entries; a `Put` of an
  object's entry is fenced as above, and their `Open` and `HoldCached` miss the entry of an
  object being deleted.
- **A caller-set flag for whether a read may join others.** Rejected: whether a read may
  join depends on the file service's deletes, which callers do not see.

## Compatibility and operations

- No persisted data format changes. A range file is named
  `r<offset>-<size>_<object path>.mofscache`, offset and size in lowercase hexadecimal
  without leading zeros, so that one name cannot belong to two objects and one range has
  one name on a filesystem whose names are case-sensitive; on a case-insensitive one (the
  macOS default), object paths that differ only in case would share a file, and MatrixOne
  names its objects in lowercase. A finished cache file not named as a range file
  (one cached by main, or any other) is removed at startup,
  so the table-data cache starts cold after an upgrade and refills on use.
- Fix-missing is removed (see "Fix-missing removed"): a `fix-missing` key in a
  configuration file is ignored, and `-fs-fix-missing` and `MO_FS_FIX_MISSING` no longer
  exist.
- The stopped upgrade from 4.2 (`docs/guides/upgrade-4.2-to-main.md`, "File-service
  configuration") lists these as steps: change a `concurrency` or `max-conns-per-host`
  set from 1 to 7 to 0 or to 8 or more, drop `fix-missing`, copy the disk cache
  directory first if its old files are needed, and make room on each CN for the
  index-file cache (by default 8 GiB in `<disk-path>-index-file`, apart from
  `disk-capacity`), which 4.2 does not have.
- New setting: `object-storage-memory` (0 or at least 128 MiB). Settings made pointless (e.g. the extra-wait
  setting) are accepted and ignored, with a log.
- Metrics: each server's room and memory, and its running and waiting requests by class;
  the publisher's queue depth and waits;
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

- **A small late extent of a TP locking read reads only its range on a miss (from main,
  #33615).** A read the caller marks with `WithSmallExtentReads` (TP locking SELECTs), of
  one non-stream entry with `ToCacheData`, of 1 byte to 256 KiB at offset 8 MiB or later,
  with the default policy and both caches configured, on object storage other than HDFS,
  starts no whole-object fill and joins no merged read: it joins a fill that already holds
  its bytes, or reads its own range, and a 416 for that range is a short object. It
  caches no disk range while its range fits the server's memory.
- **Room is not a multiple of the CPU count.** The requests in flight needed are about
  bandwidth × latency ÷ request size, which does not depend on the CPU count. The
  default room is 128 (main's default was 100 connections per host); the room is measured
  on TPC-H SF100 cold at 64, 128 and 256.
- **The configured room has a floor of 8 (decision, 2026-12-02, reaffirmed 2026-12-03;
  replaces the floor of 64 of 2026-12-01).** A `max-conns-per-host` or `concurrency` in the configuration set from
  1 to 7 is a misconfiguration: the scans, index reads, prefetches, fills and writes of a
  database share the room of its file service, and fewer than 8 requests in flight do
  not serve them. The file service fails to start with an invalid-input error naming the
  setting. It never runs with more requests or connections than configured: a value is
  not raised to the floor. 0 means the default; 8 or more is a ceiling, honored exactly,
  as on main. A configuration main accepted with a value from 1 to 7 must be changed
  before the upgrade, a step of the stopped upgrade from 4.2
  (`docs/guides/upgrade-4.2-to-main.md`, "File-service configuration"); a negative value
  is rejected too, and 0 and 8 or more start as before. The object storage server has
  no floor of its own.
- **A SQL file path's request cap is per file service (decision, 2026-12-01).** A
  `max-conns-per-host` or `concurrency` given in a SQL file path's options (`s3-opts`)
  caps the requests of each file service made for that path, as on main, not of the
  whole query; any value from 1 up to the configured `max-conns-per-host` is the room of
  that file service's server, and a larger one is rejected.
- **`max-conns-per-host` and `concurrency` do not cap stream connections (decision,
  2026-12-02; reaffirmed 2026-12-03 and 2026-12-04).** They cap the room of a file
  service's server, from the configuration or from a SQL file path's options, as above.
  Streams read through a connection pool of their own, so the requests and streams of a
  process in flight to an endpoint at once are at most the rooms of its file services
  plus the open stream limit, max(256, `GOMAXPROCS` × 16), which every file service of the
  process shares; each file service's stream pool may also keep idle connections. Main capped both with one setting. The step of the stopped upgrade
  from 4.2 (`docs/guides/upgrade-4.2-to-main.md`, "File-service configuration") states
  the bound for deployments whose endpoint limits connections.
- **Removals of one path are queued once.** A removal of a path already queued for the
  same reason (evict, reindex, repair, unload, delete) is not queued again; the newest
  request's work runs.
- **A delete whose context ends past the bound queues the sweep (decision, 2026-12-03;
  replaces queuing its removals past the bound).** The sweep removes the files the delete
  made stale; an object with a publication taken by a worker has its own removal queued,
  which removes that publication once it is published. A publication of the object not yet
  taken was dropped by the delete (see "A delete drops the publications begun before
  it"). The sweep also removes the
  other stale files of the cache, which no read opens either. A removal of an idle or
  unlisted index-file entry whose context ends with the queue full is not queued, unless
  a publication of the entry is being published; the entry stays on disk, and a later
  collection or load removes it.
- **A file that cannot be removed is indexed again after a restart.** Which files could not
  be removed is held only in memory, so a restart reads such a file again as cached. Main
  has the same limit.
- **Ignored settings** (`disk-download-max-extra-wait`,
  `disk-prefetch-object-split-downloads`) are logged once per file service.
- **A read that checks its object before it is marked** follows the work it performs, as
  on main: it may return the earlier bytes, from a cache or object storage, later bytes,
  "not found" or another error. At completion, this service has cleared the earlier bytes
  that such a read added to the caches it owns; caller-supplied caches and results already
  returned are not cleared, and a later remote-cache response can bring the earlier bytes
  back.
- **A delete completes after the reads in progress (decision, 2026-12-05).** A read that
  may cache what it reads (a `Read` the memory cache did not serve whole, a
  `DecodeFromBytes`) counts itself in under its object before it checks the mark again,
  and out when it returns. When `Delete` has cleared the caches it starts a wait on each
  of its objects by switching the object's epoch, and completes once the reads of the
  object counted before that switch have returned, including one counted after the mark
  and before the switch; a read counted after the switch checks while the object is still
  marked, sees the mark, and does not extend the wait. Reads of other objects never hold
  the completion. An object runs one wait at a time, so a delete may also wait for reads
  of its object counted before the switch of the wait after an earlier delete's, which
  ends when those reads return. Deletes of one path waiting for the same switch are kept
  as one completion with a count, so the completions waiting behind a read in progress
  number at most the spellings of the object's path deleted, twice. The per-object state
  is kept only while the object has a read counted or a completion waiting; a completion
  runs after it is taken from that state. Without this, a read that checks before a delete begins could cache the
  earlier bytes after the delete's clear, and a later read of a path written again would
  get them. Cost, with no delete in progress: every `Read` cleans its path (a scan that
  allocates only for a path not clean) and loads the number of marks in force (one per
  delete of an object, overlapping deletes of one object counted separately); a counted
  read also hashes the path, and in and out takes its shard's lock and looks the object up;
  the first read in of an object with no state adds it to the shard's map from a pool,
  and the last out removes it (about 35 ns more in all than lock-free shard counters,
  against a read that then goes to the disk cache or object storage, measured 2026-12-05
  with a parallel benchmark of counting in and out over 1,024 objects on an Apple M2 Max,
  1 and 8 CPUs); while deletes
  are in progress, each check is also a lookup in one shard. Measured 2026-12-05 against
  bf8b28a928, a `Read` served whole by the memory cache (4 KiB entries, 256 objects or one,
  1 to 12 CPUs, 6 runs each, Apple M2 Max) took about 1% longer. A slow read delays only
  the completion of deletes of its own object. Memory-cache callbacks (`PostSet`,
  `PostEvict`) are serialized per exact key only while that key is active. With no
  `PostSet`, insertion returns immediately and never waits for an eviction callback.
  With both callbacks, waiting for an earlier notification during insertion
  would let a nested read wait on the very I/O merge whose leader is publishing
  the value. This also affects followers that joined before the cache update.
  Instead, 256 shards track active keys. The owner runs callbacks outside the
  shard lock. A concurrent insertion records only its sequence and returns,
  leaving the leader free to complete the merge. At handoff the owner retains
  the replacement under the cache index lock only if that sequence is current.
  It releases that reference after notification. This lookup does not affect
  admission or eviction priority. Superseded values cannot build up a backlog.
  Removing the generation being announced marks it for eviction after the
  last set callback, unless the key has since been replaced. The initial
  notification borrows the caller's reference. Eviction-only removals retain
  synchronous backpressure. The last owner clears the state and wakes any
  waiters, including during panic or `Goexit`.
  Callbacks must be short and must not call back into the file service or
  its caches. The self-delete and nested-read tests defend against specific
  cycles, not arbitrary reentrancy (for example, recursively removing the
  same key from an eviction-only callback can still wait on itself).
  `CacheConfig.SetRemoteCacheCallback` does nothing unless `RemoteCacheEnabled` is true
  and `KeyRouterFactory` is non-nil. When enabled, it initializes the key router once and
  appends two routing callbacks: `PostSet` queues `gossip.Operation_Set`, and `PostEvict`
  queues `gossip.Operation_Delete`; neither callback reads the file service. `KeyRouter`
  appends these notices to a local queue and the gossip worker forwards them later, so the
  route is an asynchronous hint rather than an ordering or durability guarantee. A full
  queue can drop a notice; a stale route, miss, error, or timeout only loses the remote-cache
  shortcut and the reader falls back to storage. A nil router returned by the factory queues
  nothing. `createFileServiceWithCreator` in `cmd/mo-service/config.go` and
  `createFileService` in `pkg/embed/config.go` invoke this setup for every configured file
  service before constructing it. These built-in callbacks do not recursively mutate the
  local cache.
  Not taken: `Delete` waiting for the reads (a cache
  callback that deletes the same object would wait for the read that runs it; reviewed
  2026-12-04), and a generation check under the memory cache's own lock (a change to
  s3fifo's insert path; reviewed 2026-12-04).
- **A `Read` of an object being deleted uses object storage.** A `Read` that checks an
  object while it is marked obtains the bytes it needs from object storage, by the read's
  storage groups and streams, without using or filling caches, and returns its context's
  error once that ends, as other reads do; `ReadCache`, the direct
  memory lookup, `DecodeFromBytes` and the prefetches follow their own rules above.
  MatrixOne reads deleted objects only by mistake.
  A full removal queue does not delay the completion: removal is cleanup.
- **Deletes are not tracked across a restart.** Which objects are being deleted is held
  only in memory. If the process stops before a delete's removals finish, a remaining
  cache file that the startup load indexes (a range file named as one, or an entry
  directory) can supply the earlier bytes, as for "A file that cannot be removed". A persistent delete journal was reviewed and not taken
  (2026-12-05): its ordering, recovery and compaction cost more than the case it covers.
  Main has the same limit.
- **Caller-supplied caches** are not read for an object being deleted, but the file
  service cannot clear them, including entries caller code added during the delete: after
  the delete completes they may return the earlier bytes. The caller owns them, as it owns results it holds. Main has the same limit.
- **Caches above the file service** (the objectio metadata cache, caller-held results) are
  keyed by name: a file-service delete does not clear them or change results callers
  hold, and either can go on supplying the earlier bytes. Main has the same limit.
- **Paths written again** (audited on main, 2026-11-30; rechecked 2026-12-05; the
  inventory checked then, not future callers). Table data,
  tombstones and object metadata are written under new names and deleted by GC. objectio
  `Sync` deletes and writes again an object a rolled-back flush left behind, which no read
  has seen. A retried saved query result writes its blocks under new names (decision,
  2026-12-05), and its metadata lists only its own blocks; the metadata file is named by
  the statement and written once, when the result is published. Checkpoint metadata is
  named by its time range, and a retried checkpoint of the same range writes it again with
  different bytes: reads in this process are covered by the delete rules above once the
  delete completes, reads in other processes are not (see the next entry). `DecodeSharing`
  and `DecodeFromBytes` require write-once paths: a shared decode result held across a
  delete and rewrite of its path is outside the delete rules. A new name per version is a change to the
  TAE file format, outside this design. GC window, snapshot and account metadata can be
  written again for the same time range; their recovery reads skip all caches. Python UDF
  artifacts are named by their content, and they and their admission slots are written
  once, never replaced; the older UDF import, which deleted and wrote its file again, has no caller.
  The snapshot-upgrade decision file is replaced while readers are stopped, and read and
  written with `SkipAllCache`. The SQL diff output and `LocalFS` `Replace`/`Mutator` change
  files that are not cached data. External files (stage, external tables, Iceberg) are
  assumed immutable.
- **Deletes by another process are not seen.** Deletes made elsewhere, by another CN or
  process or while this one was stopped, do not clear this process's caches, which serve
  the earlier bytes until they evict them; the remote cache's deletes do nothing. After a
  delete here completes, another process's remote cache may still return the earlier
  bytes, which this process may cache again. Main has the same limit.
- **No cache directory is shared (decision, 2026-12-07).** Testing and production are kept
  the same: in production each service runs in its own container or pod with its own cache
  directories, and the launch configurations under `etc/` give each service its own
  `disk-path`. A configuration where services share a disk-cache or index-file directory is
  not supported, and a finding that needs one is out of scope.
- **An object entry of the index-file cache is a whole immutable object (decision,
  2026-12-06).** Index objects are table objects, written once under a new name and only
  deleted; a finding that needs one written again under its name is out of scope.
- **A cache closed with a canceled context leaves its directory work running** after
  `Close` returns. An index-file cache the process opens again on the directory meanwhile
  may lose entries that work removes; this counts as a restart, and "Deletes are not
  tracked across a restart" applies.
- **A whole-object fill is file-backed.** Memory buffers are for range fills.
- **The bucket validation runs before the server exists.** When enabled, it is the one
  validation made at construction, on the file service's own pool; it and streams are the only requests
  outside the server.
- **A streamed entry reads its own range.** A stream that misses the caches does not join
  a fill that covers it, so it may read bytes a fill is reading.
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
  close makes the abort of its upload and returns the abort's error with its own.
- **A storage error of a joined fill fails the reads that joined it.** A read that joined
  a fill that failed with an error from object storage returns that error; a read makes
  its own fill only for bytes a fill stopped without an error did not write.
- **The index-file cache does not depend on the disk cache.** Index files put and held
  through the index-file cache (HNSW, IVF-PQ, CAGRA, fulltext2) are cached whether the
  disk cache is enabled or disabled. IVF-Flat entries objects are cached in it only while
  the disk cache is enabled; with it disabled they are read from the file service.
  For IVF-Flat index searches the planner estimates the uncompressed vector payload
  (published source row count times vector width, for matching entry types). A synthetic
  scan estimate or a missing, ineligible or mismatched cached observation gives no hint.
  Cached plans recheck this hint against the source statistics even when an
  index-only search has removed the table scan. A different hint requires a new
  plan generation: even a change smaller than twofold can cross a cache boundary.
  If the estimated share per partition exceeds the index-file capacity but fits the
  regular disk cache, the reader uses the regular cache and its existing narrow/range
  read policies instead.
  This is a placement hint, not a reservation. Missing estimates, lossy entries, and
  working sets too large for both tiers keep the existing routing. No cache is resized.
- **A read that skips disk-cache writes and does not fit in memory makes no fill.** It
  takes bytes a fill or cache already holds and reads the rest from object storage
  itself.
- **A read to the end of an object reads its own range.** An entry of size -1 takes no
  bytes from a fill of part of the object, though it may wait for a queued one it
  promotes, and a storage error of such a fill does not fail it.
- **A partly cached range is prefetched whole.** A prefetch of a range the cache holds
  only part of, and no fill holds, fetches the whole range, as on main.
- **Caller code does not close its file service.** A callback of an operation (an index
  file's `Open`) that closes the file service waits for that operation.
- **A merge follower waits for its leader's caller code.** A read that joined a merged
  read before its leader started a decoder waits for that decoder, up to the merge wait,
  as on main.
- **Fix-missing removed (decision, 2026-12-02).** Fix-missing was a buggy feature and is
  removed. It wrote disk-cache files to object storage as objects without a catalog check
  or a checksum, so it could bring back objects GC deleted (deletes by other processes are
  invisible to it) and upload corrupt cache bytes as objects; and the cache rarely holds
  whole objects, so it restored almost nothing. The `fix-missing` setting, the
  `-fs-fix-missing` flag and `MO_FS_FIX_MISSING` are gone; lost objects are recovered from
  backup.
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

## Open questions

- The order of commits for review.
