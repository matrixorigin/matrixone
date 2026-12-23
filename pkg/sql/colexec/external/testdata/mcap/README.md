# MCAP interoperability recordings

The four binary recordings were generated with the Foxglove Go MCAP writer,
`github.com/foxglove/mcap/go/mcap` v1.9.0 (MIT), using a separate Go module.
MatrixOne's runtime dependencies are unchanged. Regenerate them from this
checkout with:

```sh
fixture_path="$PWD/pkg/sql/colexec/external/testdata/mcap"
fixture_module=$(mktemp -d "$TMPDIR/mcap-fixtures.XXXXXX")
cp "$fixture_path/generate.go.txt" "$fixture_module/main.go"
(cd "$fixture_module" && GOWORK=off go mod init example.com/mcap-fixture && \
 GOWORK=off go get github.com/foxglove/mcap/go/mcap@v1.9.0 && \
 GOWORK=off go run . "$fixture_path")
```

| File | Framing |
| --- | --- |
| direct.mcap | Direct data records, summary and offsets |
| none.mcap | Uncompressed chunks, no summary or indexes |
| zstd.mcap | Zstandard chunks, summary and indexes |
| lz4.mcap | LZ4 chunks, summary and indexes |

All four include the data and summary CRCs where emitted by the writer.
Their channel IDs vary, including ID zero. Each has two `/speed` messages
on distinct channels, two `/camera` messages with bytes `00ff30` and empty,
one malformed JSON message on `/unselected`, and a declared empty `/empty`.
For file ordinal `i` (zero-based in the table), `t=9007199254740993+i`.
The `/speed` rows have the following independent expected values.

| speed | Sequence | Log time | Publish time | s | pose | j | b |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 17 | 4294967295 | t | t+100 | literal `\N` | `{"x":[1,true]}` | JSON string `"null"` | true |
| 18 | 0 | t+1 | t+200 | empty string | SQL NULL | `[1,2]` | false |

`nullable` is explicitly JSON null in the first message and absent in the
second. `missing` is absent in both. Both columns must be SQL NULL for both
rows. The reference values are asserted in `reader_mcap_test.go` through
External and an instrumented FileService.
