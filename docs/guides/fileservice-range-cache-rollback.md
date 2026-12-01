# FileService disk cache on binary rollback

The local FileService disk cache is disposable. A binary that uses legacy
range filenames cannot interpret invalidations recorded by a newer binary
using generation-qualified filenames. The legacy files can still be present
even when the newer binary correctly reports a miss or reads replacement data.
This is a cache-format constraint, not a guarantee that the underlying database
or catalog supports a downgrade.

**Before starting an older binary**, stop the service being replaced and
configure a fresh, empty local `disk-path` for each affected FileService disk
cache. Verify the mount and resolved directory on every instance being rolled
back, including when reattaching a persistent volume. Do not point the old
binary back at its pre-upgrade cache or wait for eviction. Do not clear shared
object storage, a TN data directory, checkpoints or WAL. Keep authoritative
storage and backups intact.

## Rollout check

Use an isolated bucket and disposable cache directories, not customer objects:

1. With the old binary, warm a disk range for three keys and verify cache hits.
2. Stop it. With the new binary on the same cache volume, delete one key,
   delete and recreate another with different bytes, and leave the third alone.
   Verify the authoritative results independently, bypassing caches.
3. Stop the new binary. Start the old binary with a **fresh** disk cache and
   read all three keys normally. Require not-found, the new bytes, and the
   original bytes, respectively. Compare the entire requested ranges.
4. In the test environment only, compare with reuse of the old cache directory.
   A successful read of a removed key or of old bytes is the reason that
   directory is not a valid rollback target.

Independently cached processes do not share a disk-cache invalidation fence.
An ordinary cached read is not an authoritative existence check for a raw
object path deleted by another process.
