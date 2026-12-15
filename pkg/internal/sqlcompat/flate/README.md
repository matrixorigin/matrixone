# Released 4.2 DEFLATE encoder

The 4.2 catalog stores a function ID and an overload ordinal for each
bound expression. Each range below lists the ordinals in argument type order.

| Function | Argument order | Released overloads | Fresh SQL overloads |
| --- | --- | --- | --- |
| COMPRESS | varchar, char, text, blob | 387/0–3, length-prefixed raw DEFLATE | 387/4–7, MySQL zlib |
| UNCOMPRESS | blob, varchar, char, text | 388/0–3, one raw DEFLATE read | 388/4–7, MySQL zlib with a complete raw DEFLATE fallback |
| UNCOMPRESSED_LENGTH | blob, varchar, char, text | 389/0–3, NULL below four bytes and an unmasked length otherwise | 389/4–7, zero through four bytes and a 30-bit length otherwise |
| COMPRESS_V2 | varchar, char, text, blob | — | 639/0–3 |
| UNCOMPRESS_V2 | varchar, char, text, blob | — | 640/0–3 |

The released UNCOMPRESS returns NULL on empty input. The fresh writer and
reader both return an empty value for empty input. Fresh COMPRESS writes a
little-endian length prefix and appends a dot if the stream ends in a space.
It accepts up to 64 MiB of input and produces at most 64 MiB of output.
Fresh UNCOMPRESS caps decoded output at 64 MiB.

Reserve 387/4–7, 388/4–7 and 389/4–7 on main with the same semantics before
supporting an upgrade from this branch. Keep the released ordinals executable
when reading persisted CHECK, DEFAULT and generated expressions.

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
