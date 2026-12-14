# Released 4.2 DEFLATE encoder

SQL `COMPRESS()` (function ID 387, overloads 0–3) emits MySQL framing for
nonempty input. It writes a little-endian uint32 input length, a zlib stream,
and a trailing dot when the stream ends in a space. Empty input returns an
empty result. `UNCOMPRESS()` also reads legacy 4.2 frames, which stored
the same length prefix followed by raw DEFLATE.
`pkg/sql/plan/function/func_compress_test.go` uses this vendored encoder
solely to generate fixtures for that legacy read fallback.

Recomputing an existing generated column or rebuilding an index that
depends on `COMPRESS()` can produce different bytes from the stored 4.2
value or index key. Existing compressed values remain readable.

The writer files are from the official Go 1.26.4 `src/compress/flate`.
The source headers record their upstream files. This package keeps
the default level 6 algorithm and the write, close and reset operations
used by the tests. The writer emits non-final data blocks and finishes with
the upstream empty stored block. `limits.go` carries two declarations
from `inflate.go`. The Go license and patent grant are in the parent
directory. SQL decoding uses the standard library reader.

The opt-in `COMPRESS_V2()` uses level 6 of klauspost/compress v1.18.7 and
the legacy length prefix and raw DEFLATE framing. A dependency update
must verify its exact output against the released V2 bytes.
`UNCOMPRESS_V2()` reads a complete raw stream with a decoded size limit
of 64 MiB. It returns a BLOB, or NULL for invalid input. The SQL registry
holds the published IDs and overload assignments.
