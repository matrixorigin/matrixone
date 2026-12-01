# SQL text semantics in 4.2

The compiler version can change independently of the representation that
MatrixOne writes for SQL values and identifiers. 4.2.9 used Unicode 15.0 and the
Go 1.26.4 raw DEFLATE encoder. Existing names, ENUM and SET domains, generated
columns, and their indexes can depend on those rules.

The SQL case, pattern, and compression owners use the source selected here.
Name lookup uses the same case mapping at the parser, catalog, binder, and
storage reader boundaries. These layers must agree on names stored by 4.2.
Full-text tokenizers and queries share the released Unicode data so existing
postings remain searchable.
The regexp runner and parser share the same Unicode tables. The encoder retains
the original raw DEFLATE byte stream so generated keys based on COMPRESS keep
their values. The SQL decoder uses the Go standard library's DEFLATE reader.

Generated source comes from the official Go 1.26.4 toolchain under its BSD
license. To reproduce it, run `python3 pkg/internal/sqlcompat/generate.py` from
the checkout. Stock Go 1.27.1 builds consume the checked-in sources directly.
The corresponding upstream conformance tests exercise the pinned code under
the new compiler, including decoding released DEFLATE output with its reader.
An intentional semantic change must verify the effect on released values,
identifiers, and dependent indexes before changing the pinned source.

## Explicit compression versions

`COMPRESS` retains its 4.2 function ID and bytes. `COMPRESS_V2` has a separate
function ID. A stored expression keeps the ID selected at bind time, including
when a CN reopens the catalog. Explicit function names survive a logical dump.
Both encoders write a four-byte little-endian input length and one raw DEFLATE
stream. V2 uses level 6 of the already pinned klauspost/compress v1.18.7
encoder. This fixes its output independently of the compiler release. A change
to that dependency must preserve the V2 encoder for released expressions.

`UNCOMPRESS_V2` reads either stream to completion and returns the original
bytes as a BLOB. It accepts up to 64 MiB of decoded data (the SQL BLOB limit).
It returns NULL for a bad stream, a mismatched length, or trailing bytes. The separate
reader preserves the meaning of existing 4.2 expressions using `UNCOMPRESS`,
which can return NULL for valid multi-block streams. Both V2 functions propagate
SQL NULL. The writer is selected once by the SQL function registry. Each vector
reuses its own writer and scratch buffer.
