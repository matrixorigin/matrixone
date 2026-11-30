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
