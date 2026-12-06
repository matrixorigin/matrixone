# Legacy HAKeeper pending commands for #33008

These three binary fixtures were generated with the unmodified MatrixOne
`v4.2.9` tag, resolved commit `6c05e42f9f660a207077b050b8ec285ccf3f8103`.
`generator_test.go` is the exact test source used in that checkout; it is kept
here for reproduction and is not compiled by the current package test.

To regenerate, copy `generator_test.go` into `pkg/hakeeper/` of the v4.2.9
checkout, set `QA33008_FIXTURE_DIR` to an empty directory, and run:

```text
go test -run '^TestQA33008ExportLegacyPending$' -count=1 ./pkg/hakeeper
```

- `before.snapshot`: old HAKeeper state immediately before the batch.
- `committed-tail.bin`: old encoded batch with ShutdownStore then StartReplica.
- `pending.snapshot`: old HAKeeper state after that batch was committed.

The current-version test covers both old snapshot and old snapshot plus a
committed tail. It asserts that both command identities and their order survive
recovery and heartbeat delivery. It does not replace the real LogService/TN
process upgrade and SQL recovery test required to close #33008.
