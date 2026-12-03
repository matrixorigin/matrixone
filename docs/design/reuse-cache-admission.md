# Non-evicting allocation for late scan reads

Owner: #30849; implementation PR #32093.

The 4.2-dev backport applies this policy to the branch's existing local, S3,
disk and remote decode paths with the release allocator's size classes.

## Contract and implementation

Retain normal allocation and S3-FIFO behavior before the existing reader threshold. Beyond it use MemoryCacheNoEvict: cache lookups remain normal, but conversion may reserve only unused cache backing capacity. A first touch can be cached immediately when space is available. Refusal uses transient decode storage, never forced eviction or a wait for pinned buffers. Explicit SkipMemoryCacheWrites overrides this mode.

Use the actual allocator backing size, not CachedDataSize estimates. Pending reservations and all live backing allocations, including evicted buffers held by readers, remain charged until native deallocation. A reservation moves pending ownership to FIFO membership on publication without releasing its live backing charge. Idle pending allocations stay charged and can be reused without a new reservation. Allocation failure and final release discharge ownership exactly once. Backing bytes exclude native arena fragmentation and process RSS; existing pressure reclamation remains authoritative.

Non-evicting publication rechecks capacity, close and pressure under the existing accounting guard and rejects rather than evicting. Successful publication uses ordinary S3-FIFO queue placement, ghosts, callbacks and ownership handoff. Admission state is destination-scoped. Only matching cache-owned, reservation-backed results qualify; foreign/transient results must not be rehomed through ordinary allocation. Apply the same mode to LocalFS, S3FS, disk conversion and DecodeFromBytes. Shared-decode keys keep policy separation and conversion uses the selected allocator; sharing/fill coordination cannot upgrade bypassed data. Cancel, decode failure, duplicate insertion, flush and close preserve one release owner. With current main's reference-owning S3-FIFO, conditional publication takes index shard -> accounting guard, then uses ordinary insertion notifications and small/main/ghost queue placement outside those locks. Final backing release is atomic and cannot reacquire cache locks. Validated remote hits select the same entry-scoped allocator before copying RPC-owned bytes, so allocation cannot bypass the policy.

The file format defines the canonical decoded value for an extent. A reader requesting another representation identifies its codec, parameters and expected output size. Local and peer memory lookups use that identity. Peers that cannot confirm it fall back to storage. Scoped reads of the canonical value reuse the ordinary resident entry.

Disk range files are grouped by object so deletion also covers completed ranges after restart. A cacheable miss holds a generation for its object until its publication or borrowed decode ends. Deleting that object detaches its generation. Unrelated reads continue filling their caches.

Alternatives: unrestricted allocation repeats the reverted 1T exposure; rejecting only at Update is too late because allocation can evict. Free-capacity-only allocation does not replace stale residents on behalf of late scans; normal readers retain existing S3-FIFO replacement. Decoded residency can still compete with query and OS file-cache memory, so a performance claim requires measurement.

Known capacity refusal uses a conservative negative hint before allocator-size/pressure locks and before advertising memory publication to I/O/fill coordination. Otherwise a full-cache read could serialize followers that must read again because nothing was cached. Pending fills can still accept joins, disk publication remains independent, and transient conversion sharing remains available. This hint never grants capacity; the locked reservation is authoritative.
