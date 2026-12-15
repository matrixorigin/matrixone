# Released 4.2 DEFLATE encoder

The 4.2 catalog stores a function ID and an overload ordinal for each
bound expression. Each range below lists the ordinals in argument type order.

| Function | Argument order | Released overloads | Fresh SQL overloads |
| --- | --- | --- | --- |
| COMPRESS | varchar, char, text, blob | 387/0–3, length-prefixed raw DEFLATE | 387/4–7, MySQL zlib |
| UNCOMPRESS | blob, varchar, char, text | 388/0–3, MySQL zlib or raw DEFLATE, NULL on empty input | 388/4–7, MySQL zlib or raw DEFLATE, empty result on empty input |
| UNCOMPRESSED_LENGTH | blob, varchar, char, text | 389/0–3, NULL below four bytes and an unmasked length otherwise | 389/4–7, zero through four bytes and a 30-bit length otherwise |
| COMPRESS_V2 | varchar, char, text, blob | — | 639/0–3 |
| UNCOMPRESS_V2 | varchar, char, text, blob | — | 640/0–3, raw DEFLATE |

Persisted UNCOMPRESS accepts fresh COMPRESS output in upgraded generated
columns and indexes while retaining the released NULL result on empty input.
The fresh writer and reader both return an empty value for empty input.
Fresh COMPRESS writes a little-endian length prefix and appends a dot if
the stream ends in a space.
It accepts up to 64 MiB of input and produces at most 64 MiB of output.
All UNCOMPRESS overloads cap decoded output at 64 MiB and require the
advertised length and stream EOF. They reject trailing data, including any
bytes after raw DEFLATE EOF. The MySQL zlib reader verifies the Adler-32
checksum. The single MySQL dot marker after a zlib stream ending in a space
is part of its framing.
Released UNCOMPRESS returns VARCHAR. Fresh UNCOMPRESS and UNCOMPRESS_V2
return BLOB.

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
The raw decoder returns NULL for malformed frames. Previously, a partial
read could make valid multi-block inputs return NULL.
Before resuming traffic, follow the [4.2 shutdown upgrade procedure](../../../../docs/cn/uncompress_upgrade_42.md)
to recompute affected stored values, rebuild indexes and verify recovery.
The SQL registry holds the published IDs and overload assignments.
