// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package iscp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/datalink/docx"
	"github.com/matrixorigin/matrixone/pkg/datalink/pdf"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func newFT2Writer(parser string) *Fulltext2SqlWriter {
	return &Fulltext2SqlWriter{
		cfg:       fulltext2.TableConfig{DbName: "db", IndexTable: "__store", MetadataTable: "__meta", Parser: parser},
		pkType:    int32(types.T_int64),
		pkPos:     0,
		textPos:   []int32{1},
		textTypes: []int32{int32(types.T_varchar)},
		cdc:       fulltext2.NewCdc(int32(types.T_int64)),
	}
}

func TestFtRowTextAndCopyPk(t *testing.T) {
	require.Equal(t, "hello", ftRowText([]byte("hello")))
	require.Equal(t, "world", ftRowText("world"))
	require.Equal(t, "", ftRowText(int64(5))) // non-text → empty

	// ftCopyPk clones a []byte pk (so the CDC blob never aliases the source row buffer).
	src := []byte("pk")
	cp := ftCopyPk(src).([]byte)
	require.Equal(t, src, cp)
	src[0] = 'X'
	require.Equal(t, "pk", string(cp)) // clone unaffected by the mutation
	// a value pk passes through unchanged.
	require.Equal(t, int64(7), ftCopyPk(int64(7)))
}

func TestFulltext2WriterRowText(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserNgram)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}

	// two text columns joined with '\n'.
	txt, err := w.rowText(context.Background(), []any{int64(1), []byte("hello"), "world"})
	require.NoError(t, err)
	require.Equal(t, "hello\nworld", txt)

	// A SQL NULL indexed column contributes no text; the other column remains.
	txt, err = w.rowText(context.Background(), []any{int64(1), nil, "world"})
	require.NoError(t, err)
	require.Equal(t, "world", txt)

	// NULL columns do not create separators. Use a three-column writer for this
	// matrix so textPos/textTypes remain aligned with the row shape.
	w3 := newFT2Writer(fulltext2.ParserNgram)
	w3.textPos = []int32{1, 2, 3}
	w3.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar), int32(types.T_varchar)}
	txt, err = w3.rowText(context.Background(), []any{int64(1), "alpha", nil, "beta"})
	require.NoError(t, err)
	require.Equal(t, "alpha\nbeta", txt)
	txt, err = w3.rowText(context.Background(), []any{int64(1), "alpha", "", "beta"})
	require.NoError(t, err)
	require.Equal(t, "alpha\n\nbeta", txt)
	tok, err := fulltext2.CdcTokenizer(fulltext2.ParserNgram)
	require.NoError(t, err)
	gotWords, err := tok(txt)
	require.NoError(t, err)
	require.Equal(t, []fulltext2.WordPos{{Word: "alpha", Pos: 0}, {Word: "beta", Pos: 7}}, gotWords)
	txt, err = w.rowText(context.Background(), []any{int64(1), nil, "alpha"})
	require.NoError(t, err)
	require.Equal(t, "alpha", txt)

	// json parser flattens each column's values.
	wj := newFT2Writer(fulltext2.ParserJSON)
	txt, err = wj.rowText(context.Background(), []any{int64(1), []byte(`{"a":"matrix"}`)})
	require.NoError(t, err)
	require.Contains(t, txt, "matrix")

	// json_value parser flattens to whole atomic values.
	wjv := newFT2Writer(fulltext2.ParserJSONValue)
	txt, err = wjv.rowText(context.Background(), []any{int64(1), []byte(`{"a":"origin"}`)})
	require.NoError(t, err)
	require.Contains(t, txt, "origin")
}

// writerTailSegments materializes the exact writer output through the production
// CDC codec and TailBuilder. This keeps the integration assertion independent
// from hand-built Cdc events used by the lower-level LWW tests.
func writerTailSegments(t *testing.T, parser string, cdcs ...*fulltext2.Cdc) []*fulltext2.Segment {
	return writerTailSegmentsWithJSONOptions(t, parser, fulltext2.JSONTermOptions{}, cdcs...)
}

func writerTailSegmentsWithJSONOptions(t *testing.T, parser string, opt fulltext2.JSONTermOptions, cdcs ...*fulltext2.Cdc) []*fulltext2.Segment {
	t.Helper()
	tokenize, err := fulltext2.CdcTokenizerWithJSONOptions(parser, opt)
	require.NoError(t, err)
	tb, err := fulltext2.NewTailBuilder(int32(types.T_int64), 1, 0, "", tokenize)
	require.NoError(t, err)
	defer tb.Cleanup()
	for _, cdc := range cdcs {
		require.NoError(t, tb.AddBatch(cdc))
	}
	frames, err := tb.Finish()
	require.NoError(t, err)
	segments := make([]*fulltext2.Segment, 0, len(frames))
	for i, frame := range frames {
		data, err := os.ReadFile(frame.Path)
		require.NoError(t, err)
		start := frame.Offset
		end := start + int64(frame.FrameLen)
		require.GreaterOrEqual(t, start, int64(0))
		require.LessOrEqual(t, end, int64(len(data)))
		seg, deletes, err := fulltext2.UnframeTail("writer-tail", data[start:end])
		require.NoError(t, err)
		require.Empty(t, deletes)
		if seg != nil {
			seg.Recency = int64(i + 1)
			segments = append(segments, seg)
		}
	}
	return segments
}

func writerCdc(t *testing.T, w *Fulltext2SqlWriter) *fulltext2.Cdc {
	t.Helper()
	blob, err := w.ToSql()
	require.NoError(t, err)
	cdc, err := fulltext2.DecodeCdc(blob)
	require.NoError(t, err)
	return cdc
}

func TestFulltext2WriterOutputReachesTailBuilder(t *testing.T) {
	ctx := context.Background()
	w := newFT2Writer(fulltext2.ParserNgram)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}

	// Build a base version, then drive each replacement from the real writer.
	baseBuilder := fulltext2.NewBuilder("writer-base", int32(types.T_int64))
	require.NoError(t, baseBuilder.Add("right", 0, int64(1)))
	base, err := baseBuilder.Finish()
	require.NoError(t, err)
	base.Recency = 0

	require.NoError(t, w.Upsert(ctx, []any{int64(1), nil, "right"}))
	partial := writerCdc(t, w)
	require.Len(t, partial.Events, 1)
	require.Equal(t, "right", partial.Events[0].Text)

	w.Reset()
	require.NoError(t, w.Upsert(ctx, []any{int64(1), nil, nil}))
	empty := writerCdc(t, w)
	require.Len(t, empty.Events, 1)
	require.Empty(t, empty.Events[0].Text)
	// Stop before recovery so the zero-word writer event is the newest copy and
	// must shadow the base term on its own.
	tails := writerTailSegments(t, fulltext2.ParserNgram, partial, empty)
	idx := fulltext2.NewIndex(append([]*fulltext2.Segment{base}, tails...), nil)
	got, err := idx.SearchQuery([]byte("right"), false, fulltext2.ParserNgram, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Empty(t, got)

	w.Reset()
	require.NoError(t, w.Upsert(ctx, []any{int64(1), nil, "revived"}))
	revived := writerCdc(t, w)
	tails = writerTailSegments(t, fulltext2.ParserNgram, partial, empty, revived)
	// Include the base copy so the zero-word writer event must actually shadow it.
	idx = fulltext2.NewIndex(append([]*fulltext2.Segment{base}, tails...), nil)
	got, err = idx.SearchQuery([]byte("revived"), false, fulltext2.ParserNgram, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(1), got[0].Pk)
}

func TestFulltext2WriterOutputCarriesIncludeThroughTail(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserNgram)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}
	w.includePos = []int32{3}
	w.includeTypes = []int32{int32(types.T_varchar)}
	w.cdc.IncludeTypes = w.includeTypes

	require.NoError(t, w.Upsert(context.Background(), []any{int64(1), nil, "right", "active"}))
	partial := writerCdc(t, w)
	require.Equal(t, []int32{int32(types.T_varchar)}, partial.IncludeTypes)
	// Varlena INCLUDE values decode through the shared pk codec as []byte.
	require.Equal(t, []any{[]byte("active")}, partial.Events[0].Include)
	partialTail := writerTailSegments(t, fulltext2.ParserNgram, partial)
	idx := fulltext2.NewIndex(partialTail, nil)
	got, err := idx.SearchQuery([]byte("right"), false, fulltext2.ParserNgram, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, []any{[]byte("active")}, got[0].Include)

	// A later all-NULL content upsert still carries its NULL INCLUDE value and
	// shadows the prior searchable version.
	w.Reset()
	require.NoError(t, w.Upsert(context.Background(), []any{int64(1), nil, nil, nil}))
	empty := writerCdc(t, w)
	require.Equal(t, []any{nil}, empty.Events[0].Include)
	tails := writerTailSegments(t, fulltext2.ParserNgram, partial, empty)
	idx = fulltext2.NewIndex(tails, nil)
	got, err = idx.SearchQuery([]byte("right"), false, fulltext2.ParserNgram, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestFulltext2WriterJSONValueSkipsNullColumn(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserJSONValue)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}

	txt, err := w.rowText(context.Background(), []any{int64(1), nil, []byte(`{"k":"right"}`)})
	require.NoError(t, err)
	require.Equal(t, "right", txt)

	txt, err = w.rowText(context.Background(), []any{int64(1), []byte(`{"k":"left"}`), nil})
	require.NoError(t, err)
	require.Equal(t, "left", txt)

	txt, err = w.rowText(context.Background(), []any{int64(1), []byte(`{"k":"left"}`), []byte(`{"k":"right"}`)})
	require.NoError(t, err)
	require.Equal(t, "left\nright", txt)
	tok, err := fulltext2.CdcTokenizer(fulltext2.ParserJSONValue)
	require.NoError(t, err)
	gotWords, err := tok(txt)
	require.NoError(t, err)
	require.Equal(t, []fulltext2.WordPos{{Word: "left", Pos: 0}, {Word: "right", Pos: 5}}, gotWords)

	// JSON literal null has no value term, while the JSON string "null" is a
	// searchable whole value. A SQL NULL sibling must not change either result.
	txt, err = w.rowText(context.Background(), []any{int64(1), nil, []byte("null")})
	require.NoError(t, err)
	require.Empty(t, txt)
	txt, err = w.rowText(context.Background(), []any{int64(1), []byte(`"null"`), nil})
	require.NoError(t, err)
	require.Equal(t, "null", txt)
}

func TestFulltext2WriterJSONTupleSkipsNullColumn(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserJSON)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}

	txt, err := w.rowText(context.Background(), []any{int64(1), nil, []byte(`{"b":"right"}`)})
	require.NoError(t, err)
	got := fulltext2.DecodeJSONTermCarrier(txt)
	require.Len(t, got, 1)
	require.Equal(t, fulltext2.JSONStringTerm("b", "right"), got[0].Word)
	require.Equal(t, int32(0), got[0].Pos)

	// A native T_json value arrives at the writer as ByteJson. Keep the sibling
	// SQL NULL in the same row to exercise the representation boundary directly.
	bj, err := bytejson.ParseFromString(`{"b":"binary"}`)
	require.NoError(t, err)
	txt, err = w.rowText(context.Background(), []any{int64(1), nil, bj})
	require.NoError(t, err)
	got = fulltext2.DecodeJSONTermCarrier(txt)
	require.Equal(t, []fulltext2.WordPos{{Word: fulltext2.JSONStringTerm("b", "binary"), Pos: 0}}, got)
}

func TestFulltext2WriterJSONFlatSkipsNullColumn(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserJSON)
	w.cfg.JSONNoKeys = true
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}
	txt, err := w.rowText(context.Background(), []any{int64(1), nil, []byte(`{"k":"right"}`)})
	require.NoError(t, err)
	require.Equal(t, "right", txt)
}

func TestFulltext2WriterJSONFlatNullColumnMatrix(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserJSON)
	w.cfg.JSONNoKeys = true
	w.textPos = []int32{1, 2, 3}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar), int32(types.T_varchar)}

	for _, tc := range []struct {
		name string
		row  []any
		want string
	}{
		{name: "left null", row: []any{int64(1), nil, []byte(`{"k":"right"}`), nil}, want: "right"},
		{name: "right null", row: []any{int64(1), []byte(`{"k":"left"}`), nil, nil}, want: "left"},
		{name: "middle null", row: []any{int64(1), []byte(`{"k":"left"}`), nil, []byte(`{"k":"right"}`)}, want: "left\nright"},
		{name: "all null", row: []any{int64(1), nil, nil, nil}, want: ""},
		{name: "literal null", row: []any{int64(1), []byte("null"), nil, nil}, want: ""},
		{name: "string null", row: []any{int64(1), []byte(`"null"`), nil, nil}, want: "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := w.rowText(context.Background(), tc.row)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	bj, err := bytejson.ParseFromString(`{"k":"binary"}`)
	require.NoError(t, err)
	binaryText, err := w.rowText(context.Background(), []any{int64(1), nil, bj, nil})
	require.NoError(t, err)
	require.Equal(t, "binary", binaryText, "T_json ByteJson follows the same NULL sibling rule")
	txt, err := w.rowText(context.Background(), []any{int64(1), []byte(`{"k":"left"}`), nil, []byte(`{"k":"right"}`)})
	require.NoError(t, err)
	tok, err := fulltext2.CdcTokenizerWithJSONOptions(fulltext2.ParserJSON, fulltext2.JSONTermOptions{})
	require.NoError(t, err)
	gotWords, err := tok(txt)
	require.NoError(t, err)
	require.Equal(t, []fulltext2.WordPos{{Word: "left", Pos: 0}, {Word: "right", Pos: 5}}, gotWords)

	// The same value-mode rows must survive the writer codec and TailBuilder.
	w.Reset()
	require.NoError(t, w.Upsert(context.Background(), []any{int64(1), nil, []byte(`{"k":"right"}`), nil}))
	right := writerCdc(t, w)
	w.Reset()
	require.NoError(t, w.Upsert(context.Background(), []any{int64(2), []byte(`{"k":"control"}`), nil, nil}))
	control := writerCdc(t, w)
	prefix := writerTailSegmentsWithJSONOptions(t, fulltext2.ParserJSON, fulltext2.JSONTermOptions{}, right, control)
	prefixIdx := fulltext2.NewIndex(prefix, nil)
	got, err := prefixIdx.SearchQuery([]byte("right"), false, fulltext2.ParserJSON, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(1), got[0].Pk)

	w.Reset()
	require.NoError(t, w.Upsert(context.Background(), []any{int64(1), nil, nil, nil}))
	empty := writerCdc(t, w)
	tails := writerTailSegmentsWithJSONOptions(t, fulltext2.ParserJSON, fulltext2.JSONTermOptions{}, right, control, empty)
	idx := fulltext2.NewIndex(tails, nil)
	got, err = idx.SearchQuery([]byte("right"), false, fulltext2.ParserJSON, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Empty(t, got, "all-NULL value-mode upsert shadows the earlier sibling value")
	got, err = idx.SearchQuery([]byte("control"), false, fulltext2.ParserJSON, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(2), got[0].Pk)
}

func TestFulltext2WriterJSONTupleReachesProbe(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserJSON)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}

	require.NoError(t, w.Upsert(context.Background(), []any{int64(1), nil, []byte(`{"b":"right"}`)}))
	partial := writerCdc(t, w)
	w.Reset()
	require.NoError(t, w.Upsert(context.Background(), []any{int64(2), []byte(`{"b":"control"}`), nil}))
	control := writerCdc(t, w)
	prefix := writerTailSegmentsWithJSONOptions(t, fulltext2.ParserJSON, fulltext2.DefaultJSONTermOptions(), partial, control)
	prefixIdx := fulltext2.NewIndex(prefix, nil)
	payload := []byte(fulltext2.EncodeJSONProbePayload([]string{fulltext2.JSONStringTerm("b", "right")}, nil))
	got, err := prefixIdx.SearchJSONProbe(payload, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(1), got[0].Pk)

	w.Reset()
	require.NoError(t, w.Upsert(context.Background(), []any{int64(1), nil, nil}))
	empty := writerCdc(t, w)

	tails := writerTailSegmentsWithJSONOptions(t, fulltext2.ParserJSON, fulltext2.DefaultJSONTermOptions(), partial, control, empty)
	idx := fulltext2.NewIndex(tails, nil)
	got, err = idx.SearchJSONProbe(payload, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Empty(t, got, "the zero-word tuple upsert shadows the earlier carrier terms")

	payload = []byte(fulltext2.EncodeJSONProbePayload([]string{fulltext2.JSONStringTerm("b", "control")}, nil))
	got, err = idx.SearchJSONProbe(payload, fulltext2.BM25, 100, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, int64(2), got[0].Pk)
}

func TestFulltext2WriterPartialNullRoundTrip(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserNgram)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}

	require.NoError(t, w.Insert(context.Background(), []any{int64(1), nil, "right"}))
	blob, err := w.ToSql()
	require.NoError(t, err)
	cdc, err := fulltext2.DecodeCdc(blob)
	require.NoError(t, err)
	require.Len(t, cdc.Events, 1)
	require.Equal(t, "right", cdc.Events[0].Text)
	words, err := fulltext2.CdcTokenizer(fulltext2.ParserNgram)
	require.NoError(t, err)
	gotWords, err := words(cdc.Events[0].Text)
	require.NoError(t, err)
	require.Equal(t, []fulltext2.WordPos{{Word: "right", Pos: 0}}, gotWords)

	w.Reset()
	require.NoError(t, w.Upsert(context.Background(), []any{int64(1), nil, nil}))
	blob, err = w.ToSql()
	require.NoError(t, err)
	cdc, err = fulltext2.DecodeCdc(blob)
	require.NoError(t, err)
	require.Len(t, cdc.Events, 1)
	require.Empty(t, cdc.Events[0].Text)
}

func TestFulltext2WriterMalformedJSONWithNullSibling(t *testing.T) {
	for _, row := range [][]any{
		{int64(1), nil, []byte("{bad")},
		{int64(1), []byte("{bad"), nil},
	} {
		w := newFT2Writer(fulltext2.ParserJSONValue)
		w.textPos = []int32{1, 2}
		w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}
		_, err := w.rowText(context.Background(), row)
		require.Error(t, err)
	}
	for _, row := range [][]any{
		{int64(1), nil, []byte("{bad")},
		{int64(1), []byte("{bad"), nil},
	} {
		w := newFT2Writer(fulltext2.ParserJSON)
		w.cfg.JSONNoKeys = true
		w.textPos = []int32{1, 2}
		w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}
		_, err := w.rowText(context.Background(), row)
		require.Error(t, err)
	}
	for _, row := range [][]any{
		{int64(1), nil, []byte("{bad")},
		{int64(1), []byte("{bad"), nil},
	} {
		w := newFT2Writer(fulltext2.ParserJSON)
		w.textPos = []int32{1, 2}
		w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}
		_, err := w.rowText(context.Background(), row)
		require.Error(t, err)
	}
}

func TestFulltext2WriterNullDatalinkSiblingIsSkipped(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserNgram)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_datalink), int32(types.T_varchar)}
	txt, err := w.rowText(context.Background(), []any{int64(1), nil, "right"})
	require.NoError(t, err)
	require.Equal(t, "right", txt)
}

func TestFulltext2WriterDatalinkJSON(t *testing.T) {
	const url = "stage://docs/page.json"
	const file = `{"stage":["azure coast","silverleaf"]}`
	const varchar = `{"text":"textleaf"}`
	const native = `{"native":"binaryleaf"}`
	binary, err := bytejson.ParseFromString(native)
	require.NoError(t, err)
	for _, tc := range []struct {
		name, parser string
		noKeys       bool
		wantText     string
		queries      []string
	}{
		{name: "tuple", parser: fulltext2.ParserJSON},
		{name: "flattened", parser: fulltext2.ParserJSON, noKeys: true,
			wantText: "textleaf\nazure coast silverleaf\nbinaryleaf", queries: []string{"textleaf", "azure", "coast", "silverleaf", "binaryleaf"}},
		{name: "value", parser: fulltext2.ParserJSONValue,
			wantText: "textleaf\nazure coast\nsilverleaf\nbinaryleaf", queries: []string{"textleaf", "azure coast", "silverleaf", "binaryleaf"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFT2Writer(tc.parser)
			w.cfg.JSONNoKeys = tc.noKeys
			w.textPos = []int32{3, 2, 1, 4, 5}
			w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar), int32(types.T_datalink), int32(types.T_json), int32(types.T_datalink)}
			calls := 0
			w.datalinkResolver = func(_ context.Context, got string) ([]byte, error) {
				calls++
				require.Equal(t, url, got)
				return []byte(file), nil
			}
			for _, link := range []any{url, []byte(url)} {
				w.Reset()
				require.NoError(t, w.Insert(t.Context(), []any{int64(1), link, nil, varchar, binary, nil}))
			}
			require.Equal(t, 2, calls, "only the non-NULL DATALINK column is resolved for each row")

			cdc := writerCdc(t, w)
			require.Len(t, cdc.Events, 1)
			opt := w.cfg.JSONTermOptions()
			segments := writerTailSegmentsWithJSONOptions(t, tc.parser, opt, cdc)
			idx := fulltext2.NewIndex(segments, nil)
			defer idx.Free()
			if w.cfg.UsesJSONTupleTerms() {
				var want []fulltext2.WordPos
				for _, raw := range []string{varchar, file, native} {
					terms, err := fulltext2.JSONTupleColumnTerms([]byte(raw), false, opt)
					require.NoError(t, err)
					for _, term := range terms {
						want = append(want, fulltext2.WordPos{Word: term, Pos: int32(len(want))})
					}
				}
				require.Equal(t, want, fulltext2.DecodeJSONTermCarrier(cdc.Events[0].Text))
				for _, term := range want {
					payload := []byte(fulltext2.EncodeJSONProbePayload([]string{term.Word}, nil))
					got, err := idx.SearchJSONProbe(payload, fulltext2.BM25, 10, nil)
					require.NoError(t, err)
					require.Len(t, got, 1, "term %q", term.Word)
					require.Equal(t, int64(1), got[0].Pk)
				}
			} else {
				require.Equal(t, tc.wantText, cdc.Events[0].Text)
				for _, query := range tc.queries {
					got, err := idx.SearchQuery([]byte(query), false, tc.parser, fulltext2.BM25, 10, nil)
					require.NoError(t, err)
					require.Len(t, got, 1, query)
					require.Equal(t, int64(1), got[0].Pk)
				}
				if tc.parser == fulltext2.ParserJSONValue {
					got, err := idx.SearchQuery([]byte("azure"), false, tc.parser, fulltext2.BM25, 10, nil)
					require.NoError(t, err)
					require.Empty(t, got, "a substring of an atomic value is not a term")
				}
			}

			// CREATE parses empty resolved bytes as JSON. load_text represents an
			// empty file as SQL NULL, even though the indexed DATALINK is non-NULL.
			for _, content := range [][]byte{nil, {}} {
				w.datalinkResolver = func(context.Context, string) ([]byte, error) { return content, nil }
				_, err := w.rowText(t.Context(), []any{int64(1), url, nil, varchar, binary, nil})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexInvalidJSON), "%v", err)
				require.ErrorContains(t, err, "json text is empty")
			}
		})
	}
}

func TestFulltext2WriterNullSiblingAcrossTextParsers(t *testing.T) {
	for _, parser := range []string{fulltext2.ParserDefault, fulltext2.ParserNgram, fulltext2.ParserGojieba} {
		t.Run(parser, func(t *testing.T) {
			w := newFT2Writer(parser)
			w.textPos = []int32{1, 2}
			w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}
			got, err := w.rowText(context.Background(), []any{int64(1), nil, "sibling"})
			require.NoError(t, err)
			require.Equal(t, "sibling", got)
		})
	}
}

// TestFulltext2WriterDatalinkFallback: with no resolver context (cnEngine==nil, e.g. unit tests) a datalink column falls back to indexing the URL
// string rather than panicking or erroring.
func TestFulltext2WriterDatalinkFallback(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserNgram)
	w.textTypes = []int32{int32(types.T_datalink)} // the single indexed column is a datalink

	txt, err := w.rowText(context.Background(), []any{int64(1), "file:///docs/a.txt"})
	require.NoError(t, err)
	require.Equal(t, "file:///docs/a.txt", txt) // URL fallback, no resolution
}

// TestNewFulltext2SqlWriterDatalinkDetected: a datalink indexed column is flagged
// (datalinkPos) and its type recorded, so rowText knows to resolve it to file content.
func TestNewFulltext2SqlWriterDatalinkDetected(t *testing.T) {
	tabledef := &plan.TableDef{
		Name2ColIndex: map[string]int32{"id": 0, "doc": 1},
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "doc", Typ: plan.Type{Id: int32(types.T_datalink)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
	indexdef := []*plan.IndexDef{
		{IndexName: "ft2", IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "__store", Parts: []string{"doc"}, IndexAlgoParams: `{"parser":"ngram"}`},
		{IndexName: "ft2", IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: "__meta", Parts: []string{"doc"}},
	}
	wr, err := NewFulltext2SqlWriter("fulltext2", JobID{}, &ConsumerInfo{DBName: "db"}, tabledef, indexdef)
	require.NoError(t, err)
	w := wr.(*Fulltext2SqlWriter)
	require.True(t, w.datalinkPos)
	require.Equal(t, []int32{int32(types.T_datalink)}, w.textTypes)
}

func TestFulltext2WriterOps(t *testing.T) {
	ctx := context.Background()
	w := newFT2Writer(fulltext2.ParserNgram)

	require.True(t, w.Empty())
	require.True(t, w.CheckLastOp(vectorindex.CDC_INSERT)) // empty last matches anything
	require.False(t, w.Full())

	require.NoError(t, w.Insert(ctx, []any{int64(1), []byte("hello world")}))
	require.False(t, w.Empty())
	require.Equal(t, 1, w.cdc.Len())
	require.True(t, w.CheckLastOp(vectorindex.CDC_INSERT))
	require.False(t, w.CheckLastOp(vectorindex.CDC_DELETE))

	require.NoError(t, w.Upsert(ctx, []any{int64(2), []byte("brown fox")}))
	require.Equal(t, 2, w.cdc.Len())

	// a delete row carries only the pk in position 0.
	require.NoError(t, w.Delete(ctx, []any{int64(1)}))
	require.Equal(t, 3, w.cdc.Len())

	// ToSql encodes the accumulated blob.
	blob, err := w.ToSql()
	require.NoError(t, err)
	require.NotEmpty(t, blob)

	// Full trips once ndata crosses the flush threshold.
	w.ndata = MAX_CDC_DATA_SIZE
	require.True(t, w.Full())

	// Reset clears everything.
	w.Reset()
	require.True(t, w.Empty())
	require.Equal(t, 0, w.ndata)
	require.True(t, w.CheckLastOp(vectorindex.CDC_DELETE))
}

func TestNewFulltext2SqlWriter(t *testing.T) {
	tabledef := &plan.TableDef{
		Name2ColIndex: map[string]int32{"id": 0, "body": 1},
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "body", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
	indexdef := []*plan.IndexDef{
		{IndexName: "ft2", IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "__store", Parts: []string{"body"}, IndexAlgoParams: `{"parser":"ngram"}`},
		{IndexName: "ft2", IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: "__meta", Parts: []string{"body"}},
	}
	info := &ConsumerInfo{DBName: "db"}

	wr, err := NewFulltext2SqlWriter("fulltext2", JobID{}, info, tabledef, indexdef)
	require.NoError(t, err)
	w := wr.(*Fulltext2SqlWriter)
	require.Equal(t, "__store", w.cfg.IndexTable)
	require.Equal(t, "__meta", w.cfg.MetadataTable)
	require.Equal(t, "ngram", w.cfg.Parser)
	require.Equal(t, int32(0), w.pkPos)
	require.Equal(t, []int32{1}, w.textPos)
	require.Equal(t, defaultFulltext2Capacity, w.capacity)

	// missing metadata sibling → error.
	_, err = NewFulltext2SqlWriter("fulltext2", JobID{}, info, tabledef, indexdef[:1])
	require.ErrorContains(t, err, "not found")

	// no source column (empty Parts) → error.
	bad := []*plan.IndexDef{
		{IndexName: "ft2", IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "__store"},
		{IndexName: "ft2", IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: "__meta"},
	}
	_, err = NewFulltext2SqlWriter("fulltext2", JobID{}, info, tabledef, bad)
	require.ErrorContains(t, err, "no source column")
}

func malformedPdfWithBadTjOperator() []byte {
	stream := "BT (a) (b) Tj ET\n"
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, 5)
	writeObj := func(id int, body string) {
		offsets[id] = b.Len()
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", id, body)
	}
	writeObj(1, "<< /Type /Catalog /Pages 2 0 R >>")
	writeObj(2, "<< /Type /Pages /Kids [3 0 R] /Count 1 >>")
	writeObj(3, "<< /Type /Page /Parent 2 0 R /Contents 4 0 R >>")
	writeObj(4, fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", len(stream), stream))
	xrefPos := b.Len()
	b.WriteString("xref\n0 5\n0000000000 65535 f \n")
	for i := 1; i <= 4; i++ {
		fmt.Fprintf(&b, "%010d 00000 n \n", offsets[i])
	}
	fmt.Fprintf(&b, "trailer\n<< /Size 5 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", xrefPos)
	return b.Bytes()
}

func TestFulltext2SqlWriterUpsertDatalinkClassification(t *testing.T) {
	pkTyp := types.T_int64.ToType()
	newWriter := func(resolver func(context.Context, string) ([]byte, error)) (*Fulltext2SqlWriter, *ignoredRows) {
		ig := &ignoredRows{
			pkType:  &pkTyp,
			limit:   10,
			changes: make(map[any]ignoredChange),
			ctx:     context.Background(),
		}
		w := newFT2Writer(fulltext2.ParserNgram)
		w.textTypes = []int32{int32(types.T_datalink)}
		w.datalinkPos = true
		w.datalinkResolver = resolver
		w.setIgnored(ig)
		return w, ig
	}

	// Transient ErrInternal / policy / resolve-panic / joined rollback errors must NOT
	// be treated as permanent bad rows and must NOT emit a cdcDelete removing old entries.
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"transient backend ErrInternal", moerr.NewInternalErrorNoCtx("transient backend timeout")},
		{"pdftotext SIGKILL ErrInternal", moerr.NewInternalErrorNoCtx("error executing pdftotext binary: signal: killed")},
		{"sql file access policy denial", moerr.NewInternalErrorNoCtx("only the sys account moadmin role can access SQL file paths")},
		{"resolve panic ErrInternal", moerr.NewInternalErrorNoCtx("fulltext2 datalink resolve panic for \"stage://s/a.pdf\": boom")},
		{"joined permanent + transient rollback", errors.Join(moerr.NewInvalidInputNoCtx("bad doc"), moerr.NewTxnClosedNoCtx(nil))},
	} {
		t.Run("transient/"+tc.name, func(t *testing.T) {
			w, ig := newWriter(func(context.Context, string) ([]byte, error) {
				return nil, tc.err
			})
			err := w.Upsert(context.Background(), []any{int64(7), "stage://s/a.pdf"})
			require.Error(t, err)
			require.False(t, moerr.IsMoErrCode(err, moerr.ErrIndexDatalink))
			require.Empty(t, ig.changes, "transient error must not record row in ignored table")
			require.Zero(t, w.cdc.Len(), "transient error on upsert must not delete existing indexed row")
		})
	}

	// Deterministic per-row failures (including malformed PDF triggering dslipak/pdf panic,
	// oversize blob, malformed docx XML, and legacy negative range) MUST record the row in
	// ignored and emit a delete on upsert so CDC advances past the bad row.
	origPDFToText := pdf.PDFTOTEXT_EXISTS
	pdf.PDFTOTEXT_EXISTS = false
	t.Cleanup(func() { pdf.PDFTOTEXT_EXISTS = origPDFToText })

	for _, tc := range []struct {
		name     string
		resolver func(context.Context, string) ([]byte, error)
	}{
		{
			name: "malformed PDF panic recovered as permanent",
			resolver: func(ctx context.Context, _ string) ([]byte, error) {
				// Mirrors Compile.Run converting a dslipak/pdf panic during SELECT load_text(...)
				// via moerr.ConvertPanicError with the live github.com/dslipak/pdf stack frame.
				var out []byte
				err := fulltext2.RunRecovered(ctx, "load-text-pdf", func() error {
					var perr error
					out, perr = pdf.GetPlainTextLimited(ctx, malformedPdfWithBadTjOperator(), 64<<20)
					return perr
				})
				return out, err
			},
		},
		{
			name: "oversize blob DataTruncated",
			resolver: func(context.Context, string) ([]byte, error) {
				return nil, moerr.NewDataTruncatedNoCtx("blob", "Data too long for blob")
			},
		},
		{
			name: "pdftotext crash signal ErrInvalidInput",
			resolver: func(context.Context, string) ([]byte, error) {
				return nil, moerr.NewInvalidInputNoCtx("error executing pdftotext binary: signal: segmentation fault")
			},
		},
		{
			name: "malformed docx archive",
			resolver: func(context.Context, string) ([]byte, error) {
				return docx.GetPlainTextLimited([]byte("not-a-zip"), 64<<20)
			},
		},
		{
			name: "truncated docx XML unexpected EOF",
			resolver: func(context.Context, string) ([]byte, error) {
				return nil, moerr.NewInvalidInputNoCtx("unexpected EOF in XML attribute")
			},
		},
		{
			name: "legacy negative range ErrInternal",
			resolver: func(context.Context, string) ([]byte, error) {
				return nil, moerr.NewInternalErrorNoCtx("offset cannot be negative")
			},
		},
	} {
		t.Run("permanent/"+tc.name, func(t *testing.T) {
			w, ig := newWriter(tc.resolver)
			err := w.Upsert(context.Background(), []any{int64(9), "stage://s/bad.pdf"})
			require.NoError(t, err, "permanent row error within max_bad_records must advance CDC")
			require.Len(t, ig.changes, 1)
			require.Equal(t, 1, w.cdc.Len(), "permanent row error on upsert must delete stale indexed entry")
		})
	}
}
