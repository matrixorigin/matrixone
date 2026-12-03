# Released RANDOM_BYTES table dump

The official Linux arm64 binary for [MatrixOne v4.2.9](https://github.com/matrixorigin/matrixone/releases/tag/v4.2.9) at `6c05e42f9f660a207077b050b8ec285ccf3f8103` wrote this complete v1 archive. The fixture retains the manifest, READY marker, and flushed main object byte for byte.

The two rows have lengths 4 and 5. Their stored generated values are `5F0CBB2D` and `935F50E184`. The schema also uses RANDOM_BYTES in a CHECK constraint. The table dump BVT restores the archive to a missing table and verifies the stored bytes and subsequent writes.

The `indexed/` archive comes from the same release. The producer added
`ix_legacy_n` on `n` after table creation and flushed both relations. The
recovered `create_sql` adds that index declaration. The archived schema
fingerprints and both objects retain their original content. The BVT
queries row 1 through the restored index and checks its stored bytes.

The `anonymous/` archive is from the official Linux amd64 v4.2.9 binary
at the same commit. It saves an unnamed CHECK with a backslash and an
apostrophe in the table comment under `NO_BACKSLASH_ESCAPES`. Its CREATE
also carries a quoted CONNECTION option. The BVT restores the archive
under the default parser mode, checks the stored values, and verifies
that the renamed CHECK still enforces new writes.

The `bound_anonymous/` archive was produced by a current server from a
separate table physically upgraded from the same amd64 release. It retains
the original unnamed CHECK's bound expression and released generated name
in a v3 manifest. The BVT verifies that it can be loaded under another table
name and that the live CHECK continues to reject invalid writes.
