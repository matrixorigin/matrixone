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
	"os"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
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
	require.Equal(t, []fulltext2.WordPos{{Word: "alpha", Pos: 0}, {Word: "beta", Pos: 7}}, tok(txt))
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

// A legacy segment holds plain terms, including split or truncated keys. New
// tail rows must shadow those postings by PK while untouched rows stay readable.
func TestFulltext2WriterJSONValueLegacyBase(t *testing.T) {
	prefix := strings.Repeat("a", 127)
	base, err := fulltext2.BuildSegmentFromTokenized("old", int32(types.T_int64), []fulltext2.TokenizedDoc{
		{Pk: int64(1), Terms: []string{"x", "y", prefix}},
		{Pk: int64(2), Terms: []string{"x", prefix}},
		{Pk: int64(3), Terms: []string{prefix}},
	})
	require.NoError(t, err)
	data, err := base.Serialize()
	require.NoError(t, err)
	old, err := fulltext2.Deserialize("old", bytes.NewReader(data))
	require.NoError(t, err)
	t.Cleanup(old.Free)

	w := newFT2Writer(fulltext2.ParserJSONValue)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_json), int32(types.T_text)}
	bj, err := bytejson.ParseFromString(`{"a":"x\ny"}`)
	require.NoError(t, err)
	require.NoError(t, w.Upsert(t.Context(), []any{int64(1), bj, `"` + prefix + `b"`}))
	tails := writerTailSegments(t, fulltext2.ParserJSONValue, writerCdc(t, w))
	idx := fulltext2.NewIndex(append([]*fulltext2.Segment{old}, tails...), map[any]int64{int64(3): 2})
	for q, want := range map[string][]int64{
		"x": {2}, "y": nil, "x\ny": {1}, prefix: {2}, prefix + "b": {1},
	} {
		got, err := idx.SearchQuery([]byte(q), false, fulltext2.ParserJSONValue, fulltext2.BM25, 100, nil)
		require.NoError(t, err)
		require.Len(t, got, len(want), q)
		for i, id := range want {
			require.Equal(t, id, got[i].Pk, q)
		}
	}
}

func TestFulltext2WriterJSONValueSkipsNullColumn(t *testing.T) {
	w := newFT2Writer(fulltext2.ParserJSONValue)
	w.textPos = []int32{1, 2}
	w.textTypes = []int32{int32(types.T_varchar), int32(types.T_varchar)}

	txt, err := w.rowText(context.Background(), []any{int64(1), nil, []byte(`{"k":"right"}`)})
	require.NoError(t, err)
	require.Equal(t, "\x05\x00\x00\x00right", txt)

	txt, err = w.rowText(context.Background(), []any{int64(1), []byte(`{"k":"left"}`), nil})
	require.NoError(t, err)
	require.Equal(t, "\x04\x00\x00\x00left", txt)

	txt, err = w.rowText(context.Background(), []any{int64(1), []byte(`{"k":"left"}`), []byte(`{"k":"right"}`)})
	require.NoError(t, err)
	require.Equal(t, "\x04\x00\x00\x00left\x05\x00\x00\x00right", txt)
	tok, err := fulltext2.CdcTokenizer(fulltext2.ParserJSONValue)
	require.NoError(t, err)
	require.Equal(t, []fulltext2.WordPos{{Word: "left", Pos: 0}, {Word: "right", Pos: 5}}, tok(txt))

	// JSON literal null has no value term, while the JSON string "null" is a
	// searchable whole value. A SQL NULL sibling must not change either result.
	txt, err = w.rowText(context.Background(), []any{int64(1), nil, []byte("null")})
	require.NoError(t, err)
	require.Empty(t, txt)
	txt, err = w.rowText(context.Background(), []any{int64(1), []byte(`"null"`), nil})
	require.NoError(t, err)
	require.Equal(t, "\x04\x00\x00\x00null", txt)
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
	require.Equal(t, []fulltext2.WordPos{{Word: "left", Pos: 0}, {Word: "right", Pos: 5}}, tok(txt))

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
	require.Equal(t, []fulltext2.WordPos{{Word: "right", Pos: 0}}, words(cdc.Events[0].Text))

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
			wantText: "\x08\x00\x00\x00textleaf\x0b\x00\x00\x00azure coast\x0a\x00\x00\x00silverleaf\x0a\x00\x00\x00binaryleaf", queries: []string{"textleaf", "azure coast", "silverleaf", "binaryleaf"}},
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

	// The storage definition is authoritative even when metadata comes
	// first. An unmarked json index may hold either encoding.
	reversed := []*plan.IndexDef{indexdef[1], indexdef[0]}
	indexdef[1].IndexAlgoParams = `{"parser":"json","include_keys":"true"}`
	for _, params := range []string{`{"parser":"json","session_vars":{"cfg":{}}}`, `{"parser":"json","include_keys":"?"}`} {
		indexdef[0].IndexAlgoParams = params
		for _, defs := range [][]*plan.IndexDef{indexdef, reversed} {
			_, err = NewFulltext2SqlWriter("fulltext2", JobID{}, info, tabledef, defs)
			require.ErrorContains(t, err, "REBUILD")
		}
	}
	for _, shape := range []string{"true", "false"} {
		indexdef[0].IndexAlgoParams = `{"parser":"json","include_keys":"` + shape + `"}`
		wr, err = NewFulltext2SqlWriter("fulltext2", JobID{}, info, tabledef, reversed)
		require.NoError(t, err)
		require.Equal(t, shape == "true", wr.(*Fulltext2SqlWriter).cfg.UsesJSONTupleTerms())
	}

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

func TestFulltext2WriterOversizedJSONValuePermanentError(t *testing.T) {
	ctx := context.Background()
	exact := `{"a":"` + strings.Repeat("a", fulltext2.MaxTermDictKeyBytes) + `"}`
	oversized := `{"a":"` + strings.Repeat("z", fulltext2.MaxTermDictKeyBytes+1) + `"}`
	exactBJ, err := bytejson.ParseFromString(exact)
	require.NoError(t, err)
	oversizedBJ, err := bytejson.ParseFromString(oversized)
	require.NoError(t, err)

	for _, withIgnored := range []bool{false, true} {
		name := "without_ignored"
		if withIgnored {
			name = "with_ignored"
		}
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				kind   string
				colTyp types.T
				okVal  any
				bigVal any
				setup  func(*Fulltext2SqlWriter)
			}{
				{"varchar", types.T_varchar, []byte(exact), []byte(oversized), nil},
				{"json", types.T_json, exactBJ, oversizedBJ, nil},
				{"datalink", types.T_datalink, "stage://docs/ok.json", "stage://docs/big.json", func(w *Fulltext2SqlWriter) {
					w.datalinkResolver = func(_ context.Context, url string) ([]byte, error) {
						if strings.HasSuffix(url, "ok.json") {
							return []byte(exact), nil
						}
						return []byte(oversized), nil
					}
				}},
			} {
				t.Run(tc.kind, func(t *testing.T) {
					w := newFT2Writer(fulltext2.ParserJSONValue)
					w.textTypes = []int32{int32(tc.colTyp)}
					var g *ignoredRows
					if withIgnored {
						g = &ignoredRows{limit: 5, changes: make(map[any]ignoredChange)}
						w.setIgnored(g)
					}
					if tc.setup != nil {
						tc.setup(w)
					}

					require.NoError(t, w.Insert(ctx, []any{int64(1), tc.okVal}))
					require.Equal(t, 1, w.cdc.Len())
					w.Reset()

					for _, op := range []struct {
						name string
						fn   func(context.Context, []any) error
					}{
						{"insert", w.Insert},
						{"upsert", w.Upsert},
					} {
						err := op.fn(ctx, []any{int64(2), tc.bigVal})
						require.ErrorContains(t, err, "dictionary key is 131073 bytes, maximum is 131072 bytes", op.name)
						require.True(t, isPermanentError(err), "%s: %v", op.name, err)
						require.True(t, fulltext2.IsTermDictKeyTooLarge(err), "%s: %v", op.name, err)
						require.False(t, moerr.IsMoErrCode(err, moerr.ErrIndexInvalidJSON), "%s: %v", op.name, err)
						require.True(t, w.Empty(), op.name)
						var status JobStatus
						status.SetError(err)
						require.True(t, status.PermanentlyFailed(), op.name)
						require.Equal(t, err.Error(), status.ErrorMsg, op.name)
						if g != nil {
							require.Zero(t, g.count, op.name)
						}
					}
				})
			}

			// Invalid JSON syntax on json_value still routes through ErrIndexInvalidJSON / ignored.
			w := newFT2Writer(fulltext2.ParserJSONValue)
			if withIgnored {
				g := &ignoredRows{limit: 5, changes: make(map[any]ignoredChange)}
				w.setIgnored(g)
				require.NoError(t, w.Insert(ctx, []any{int64(3), []byte("{bad")}))
				require.Equal(t, int64(1), g.count)
			} else {
				err := w.Insert(ctx, []any{int64(3), []byte("{bad")})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexInvalidJSON), "%v", err)
			}
		})
	}
}
