# Released 4.2 DEFLATE encoder

The 4.2 SQL `COMPRESS()` format is a little-endian uint32 input length
followed by a raw DEFLATE stream. Generated columns and indexes can depend
on the exact private encoder output, including across Go toolchain upgrades.

The writer files are from the official Go 1.26.4 `src/compress/flate`.
The source headers record their upstream files. This package keeps
the default level 6 algorithm and the write, close and reset operations
used by SQL. The writer emits non-final data blocks and finishes with
the upstream empty stored block. `limits.go` carries two declarations
from `inflate.go`. The Go license and patent grant are in the parent
directory. SQL decoding uses the standard library reader.

The opt-in `COMPRESS_V2()` uses level 6 of klauspost/compress v1.18.7 and
the same frame. A dependency update must verify its exact output against
the released V2 bytes. Both decoders read the complete raw stream with
a decoded size limit of 64 MiB and return NULL for malformed frames.
`UNCOMPRESS()` returns VARCHAR and `UNCOMPRESS_V2()` returns BLOB.
Previously, a partial read could make valid multi-block inputs return NULL.
Before resuming traffic, follow the [4.2 shutdown upgrade procedure](../../../../docs/cn/uncompress_upgrade_42.md)
to recompute affected stored values, rebuild indexes and verify recovery.
The SQL registry holds the published IDs and overload assignments.
