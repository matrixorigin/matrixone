# Released SQL text rules in 4.2

MatrixOne 4.2.9 used the Unicode 15.0.0 tables from Go 1.26.4. SQL case
conversion, name lookup, ENUM and SET resolution, regular expressions and
full-text tokenization can affect persisted values, definitions or postings.
The SQL owners use the release tables so existing data and subsequent writes
have the same meaning after a shutdown upgrade.

Use the operation each caller already requires. Lowercase keys and Unicode
simple-fold equality have different equivalence classes. Keep the original
spelling where it carries meaning, such as external field paths. The private
regexp compiler and matcher use the same Unicode tables for classes and folds.
Full-text indexing and querying share the tables for token boundaries and case
conversion. SQL JSON_QUOTE also uses the release printability rules when
quoting string literals.

`generate.py` lists the upstream Go 1.26.4 sources and fixtures copied from the
official toolchain. Run `python3 pkg/internal/sqlcompat/generate.py` to reproduce
them. The copy preserves the Go Authors' BSD license and PATENTS notice and
rewrites internal imports to use the pinned data. Both toolchains compile the
checked-in files. The upstream regexp and Unicode suites plus the SQL
regressions exercise the pinned behavior. Review upstream regexp fixes and
table changes independently of compiler upgrades.
