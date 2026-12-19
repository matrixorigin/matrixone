# Released 4.2 DEFLATE encoder

The released 4.2 encoder wrote a little-endian uint32 input length
followed by a raw DEFLATE stream. Tests use this package to reproduce
those bytes independently of the current SQL writer.

`COMPRESS()` now writes MySQL zlib frames. `UNCOMPRESS()` reads zlib first
and falls back to the released raw format. Both functions return BLOB
and preserve empty input. Existing expressions and new SQL use the same
overload IDs and behavior.

The writer files are from the official Go 1.26.4 `src/compress/flate`.
The source headers record their upstream files. This package keeps
the default level 6 algorithm and the write, close and reset operations
used by the released SQL writer. It emits non-final data blocks and
finishes with the upstream empty stored block. `limits.go` carries two declarations
from `inflate.go`. The Go license and patent grant are in the parent
directory. SQL decoding uses the standard library reader.

The opt-in `COMPRESS_V2()` uses level 6 of klauspost/compress v1.18.7 and
the raw frame format. A dependency update must verify its exact output against
the released V2 bytes. `UNCOMPRESS_V2()` continues to accept only complete
raw frames and returns BLOB. Both readers limit decoded output to 64 MiB.
Previously, a partial read could make valid multi-block inputs return NULL.
Before resuming traffic, follow the [4.2 shutdown upgrade procedure](../../../../docs/cn/uncompress_upgrade_42.md)
to recompute affected stored values, rebuild indexes and verify recovery.
The SQL registry holds the published IDs and overload assignments.
