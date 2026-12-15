# Released 4.2 DEFLATE encoder

Persisted COMPRESS expressions with function ID 387 and overloads 0–3
(varchar, char, text, blob) use this released raw DEFLATE encoder. Preserve
their exact length-prefixed bytes for CHECK predicates and generated keys.
Fresh SQL binds the same input types to 387/4–7 and writes MySQL zlib frames
with a little-endian length prefix and a trailing dot if the stream ends in
a space. Empty input produces an empty result for these new overloads.
UNCOMPRESS (388/0–3) reads both formats. Before supporting an upgrade from
this release to main, reserve 387/4–7 on main with the same semantics.

The writer files are from the official Go 1.26.4 `src/compress/flate`.
The source headers record their upstream files. This package keeps
the default level 6 algorithm and the write, close and reset operations
used by persisted expressions. The writer emits non-final data blocks and finishes with
the upstream empty stored block. `limits.go` carries two declarations
from `inflate.go`. The Go license and patent grant are in the parent
directory. SQL decoding uses the standard library reader.

The opt-in `COMPRESS_V2()` uses level 6 of klauspost/compress v1.18.7 and
the legacy length prefix and raw DEFLATE framing. A dependency update
must verify its exact output against the released V2 bytes.
`UNCOMPRESS_V2()` reads a complete raw stream with a decoded size limit
of 64 MiB. It returns a BLOB, or NULL for invalid input. The SQL registry
holds the published IDs and overload assignments.
