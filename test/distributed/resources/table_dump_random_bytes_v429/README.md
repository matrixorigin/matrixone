# Released RANDOM_BYTES table dump

The official Linux arm64 binary for [MatrixOne v4.2.9](https://github.com/matrixorigin/matrixone/releases/tag/v4.2.9) at `6c05e42f9f660a207077b050b8ec285ccf3f8103` wrote this complete v1 archive. The fixture retains the manifest, READY marker, and flushed main object byte for byte.

The two rows have lengths 4 and 5. Their stored generated values are `5F0CBB2D` and `935F50E184`. The schema also uses RANDOM_BYTES in a CHECK constraint. The table dump BVT restores the archive to a missing table and verifies the stored bytes and subsequent writes.

The `indexed/` archive comes from the same release. The producer added
`ix_legacy_n` on `n` after table creation and flushed both relations. The
recovered `create_sql` adds that index declaration. The archived schema
fingerprints and both objects retain their original content. The BVT
queries row 1 through the restored index and checks its stored bytes.
