# Slow S3 reads and LZ4 decoding

Revision 1 for #32985 on 4.2-dev. The scope is local read latency under
concurrent scans. The existing 256 path shards, admission, memory ownership,
query plan, persisted bytes and compression writer stay unchanged.

## Decisions

S3FS formats every event in a slow read and synchronously writes the trace.
At saturation many such reads finish together. Sample ordinary successful
reads from 500 ms up to 5 s once per 100 ms per process before formatting.
One monotonic deadline is shared across S3FS instances. A losing CAS drops
the trace without waiting or retrying. Count each suppression in
`mo_fs_slow_read_logs_suppressed_total`. Slow errors, cancellations and reads
taking at least 5 s bypass the sampler. Preserve the original threshold,
event buffer cleanup and per-read metrics. Shorter slow traces may be lost
for individual tenants. Sustained severe failures can still generate many
logs.

The ObjectIO constructor can also spend substantial CPU decompressing
large columns. Call the pinned LZ4 1.10.0 block decoder synchronously for
compressed blocks with output of at least 64 KiB and compression ratio
above one. This avoids CGO overhead on small or literal-heavy inputs.
Use the caller's existing non-overlapping output buffer, retain no pointers
and accept native success only for an exact output length. During the build,
verify the archive digest and add the Go decoder's checks for zero offsets
and invalid final tokens. Fail the build if the patch sites change.
An invalid or short native result goes through the Go decoder, preserving
acceptance of historical short final literals and the original release
path. This can decode rejected input twice.

## Validation and rollback

Check single-winner sampling, the interval boundary, exceptional slow reads
and pooled argument cleanup. Compare native output with the source bytes,
test invalid blocks, and exercise ObjectIO in both decoder modes. Measure
target scans and the full mixed batch separately. A faster target does not
guarantee higher aggregate throughput.

Revert the S3FS sampling change to restore detailed logging. The
`mo_purego_lz4` build tag routes ObjectIO back to Go while keeping native
build dependencies. Neither rollback requires rewriting stored data.
