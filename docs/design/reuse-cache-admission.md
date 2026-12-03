# Non-evicting allocation for late scan reads

Owner: #30849; implementation PR #32093.

The 4.2-dev backport applies this policy to the branch's existing local, S3,
disk and remote decode paths with the release allocator's size classes.

## Contract and implementation

The scan reader uses ordinary S3-FIFO admission before its existing block threshold. Each persisted block has a write-once object name that the transaction snapshot keeps live. Beyond the threshold, it uses `MemoryCacheNoEvict | PinnedObjectLifetime` so a first touch can occupy spare backing capacity. A full cache serves the read through transient storage. Explicit `SkipMemoryCacheWrites` also selects transient allocation.

S3FS and LocalFS can both serve storage shared by multiple instances. A late read of an unpinned name goes directly to storage, including after an ordinary read warmed the cache. This covers the simple reader over caller-supplied names. Widely separated S3 extents use the existing per-range fallback to avoid reading the gap. Ordinary cached reads and scans of pinned immutable objects retain their admission behavior. An unnamed decoder uses transient memory.

A resident converted value can satisfy a value-only read. A caller supplying a raw byte slice, writer, or reader also receives the requested file bytes. A writer error ends the read even when a cache supplied those bytes. For a streaming reader with a converter, consuming the requested extent and closing the reader makes the converted value available.

Use the actual allocator backing size, not CachedDataSize estimates. Pending reservations and all live backing allocations, including evicted buffers held by readers, remain charged until native deallocation. A reservation moves pending ownership to FIFO membership on publication without releasing its live backing charge. Idle pending allocations stay charged and can be reused without a new reservation. Allocation failure and final release discharge ownership exactly once. Backing bytes exclude native arena fragmentation and process RSS; existing pressure reclamation remains authoritative.

Non-evicting publication rechecks capacity, close and pressure under the existing accounting guard and rejects rather than evicting. Successful publication uses ordinary S3-FIFO queue placement, ghosts, callbacks and ownership handoff. Admission state is destination-scoped. Only matching cache-owned, reservation-backed results qualify; foreign/transient results must not be rehomed through ordinary allocation. Apply the same mode to LocalFS, S3FS, disk conversion and DecodeFromBytes. Shared-decode keys keep policy separation and conversion uses the selected allocator; sharing/fill coordination cannot upgrade bypassed data. Cancel, decode failure, duplicate insertion, flush and close preserve one release owner. With current main's reference-owning S3-FIFO, conditional publication takes index shard -> accounting guard, then uses ordinary insertion notifications and small/main/ghost queue placement outside those locks. Final backing release is atomic and cannot reacquire cache locks. Validated remote hits select the same entry-scoped allocator before copying RPC-owned bytes, so allocation cannot bypass the policy.

The file format defines the canonical decoded value for an extent. A reader requesting another representation identifies its codec, parameters and expected output size. Local and peer memory lookups use that identity. Peers that cannot confirm it fall back to storage. Scoped reads of the canonical value reuse the ordinary resident entry.

Disk range files are grouped by object so deletion also covers completed ranges after restart. A cacheable miss holds a generation for its object until its publication or borrowed decode ends. Deleting that object detaches its generation. Unrelated reads continue filling their caches. Local vector and streaming writers create a hard link from the completed staging file on the same filesystem. When creates overlap, one succeeds and the others report that the file exists. An explicit replacement publishes by rename. Both operations sync the destination directory and release its descriptor.

Alternatives: unrestricted allocation repeats the reverted 1T exposure; rejecting only at Update is too late because allocation can evict. Free-capacity-only allocation does not replace stale residents on behalf of late scans; normal readers retain existing S3-FIFO replacement. Decoded residency can still compete with query and OS file-cache memory, so a performance claim requires measurement.

Known capacity refusal uses a conservative negative hint before allocator-size/pressure locks and before advertising memory publication to I/O/fill coordination. Otherwise a full-cache read could serialize followers that must read again because nothing was cached. Pending fills can still accept joins, disk publication remains independent, and transient conversion sharing remains available. This hint never grants capacity; the locked reservation is authoritative.
