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

package fulltext2

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// TestJSONValueExactMatch pins the json_value parser's contract to classic fulltext:
// each json leaf value is ONE whole atomic token (no ngram, punctuation/CJK kept), and
// a query operand matches a WHOLE value exactly — never a substring/bag. This is the
// divergence fixed in parity with classic (tokenize.go stores the whole value; sql.go
// queries `word = value`).
func TestJSONValueExactMatch(t *testing.T) {
	docs := []Doc{
		{int64(1), []byte(`{"a":"redbluebrownyelloworange","b":"winter"}`)},
		{int64(2), []byte(`{"a":"red","b":"winter"}`)},
		{int64(3), []byte(`{"a":"中文學習教材"}`)},
		{int64(4), []byte(`{"a":"happybirthday.happy-birthday_happybirthday"}`)},
	}

	run := func(t *testing.T, idx *Index) {
		bl := func(q string) []any {
			rs, err := idx.SearchQuery([]byte(q), true, ParserJSONValue, BM25, 100, nil)
			require.NoError(t, err)
			return resultIDs(rs)
		}
		nl := func(q string) []any {
			rs, err := idx.SearchQuery([]byte(q), false, ParserJSONValue, BM25, 100, nil)
			require.NoError(t, err)
			return resultIDs(rs)
		}

		// Whole-value exact match — including punctuation and CJK values as ONE token.
		require.ElementsMatch(t, []any{int64(1)}, bl("redbluebrownyelloworange"))
		require.ElementsMatch(t, []any{int64(3)}, bl("中文學習教材"))
		require.ElementsMatch(t, []any{int64(4)}, bl("happybirthday.happy-birthday_happybirthday"))

		// "red" is a WHOLE value only in doc 2 — NOT a substring hit on doc 1.
		require.ElementsMatch(t, []any{int64(2)}, bl("red"))
		require.ElementsMatch(t, []any{int64(2)}, nl("red"))

		// Distinct-value OR / multi-operand MUST.
		require.ElementsMatch(t, []any{int64(1), int64(2)}, bl("winter")) // both docs carry value "winter"
		require.ElementsMatch(t, []any{int64(2)}, bl("+red +winter"))     // exact red AND exact winter

		// No bag-of-words / no ngram: a substring of a value never matches.
		require.Empty(t, bl("bluebrown"), "substring of doc1's value is not a whole value")
		require.Empty(t, bl("中文學習"), "substring of doc3's value is not a whole value")
		require.Empty(t, bl("happybirthday"), "substring of doc4's value is not a whole value")
	}

	seg, err := BuildSegmentFromDocsParser("jv", int32(types.T_int64), docs, ParserJSONValue)
	require.NoError(t, err)
	t.Run("build-side", func(t *testing.T) { run(t, NewIndex([]*Segment{seg}, nil)) })

	blob, err := seg.Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize("jv", bytes.NewReader(blob))
	require.NoError(t, err)
	t.Cleanup(func() { _ = loaded.dict.Close() })
	t.Run("loaded-side", func(t *testing.T) { run(t, NewIndex([]*Segment{loaded}, nil)) })
}

func TestJSONValueLeafBoundaries(t *testing.T) {
	a := strings.Repeat("a", 127)
	long := a + strings.Repeat("c", 73)
	wide := a[:126] + "中"
	docs := []Doc{
		{int64(1), []byte(`{"a":"x\ny"}`)},
		{int64(2), []byte(`{"a":"x","b":"y"}`)},
		{int64(3), []byte(`{"a":"` + a + `"}`)},
		{int64(4), []byte(`{"a":"` + a + `b"}`)},
		{int64(5), []byte(`{"a":"` + long + `"}`)},
		{int64(6), []byte(`{"a":"` + wide + `"}`)},
	}
	seg, err := BuildSegmentFromDocsParser("base", int32(types.T_int64), docs, ParserJSONValue)
	require.NoError(t, err)
	blob, err := seg.Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize("base", bytes.NewReader(blob))
	require.NoError(t, err)
	t.Cleanup(func() { _ = loaded.dict.Close() })
	for name, s := range map[string]*Segment{"build": seg, "loaded": loaded} {
		t.Run(name, func(t *testing.T) {
			idx := NewIndex([]*Segment{s}, nil)
			for _, tc := range []struct {
				query string
				want  []any
			}{
				{"x", []any{int64(2)}}, {"y", []any{int64(2)}},
				{"x\ny", []any{int64(1)}},
				{a[:126], nil}, {a, []any{int64(3)}}, {a + "b", []any{int64(4)}},
				{long[:199], nil}, {long, []any{int64(5)}}, {wide, []any{int64(6)}},
			} {
				for _, boolean := range []bool{false, true} {
					q := tc.query
					if boolean && strings.Contains(q, "\n") {
						q = `"` + q + `"`
					}
					rs, err := idx.SearchQuery([]byte(q), boolean, ParserJSONValue, BM25, 100, nil)
					require.NoError(t, err)
					require.ElementsMatchf(t, tc.want, resultIDs(rs), "exact %q boolean=%t", q, boolean)
				}
			}
			for q, want := range map[string][]any{
				"x*":             {int64(1), int64(2)},
				"y*":             {int64(2)},
				a[:126] + "*":    {int64(3), int64(4), int64(5), int64(6)},
				a + "*":          {int64(3), int64(4), int64(5)},
				a + "b*":         {int64(4)},
				long[:199] + "*": {int64(5)},
			} {
				rs, err := idx.SearchQuery([]byte(q), true, ParserJSONValue, BM25, 100, nil)
				require.NoError(t, err)
				require.ElementsMatchf(t, want, resultIDs(rs), "prefix %q", q)
			}
		})
	}
}

func TestJSONValuePrefixDFRetention(t *testing.T) {
	var segments []*Segment
	for i := 0; i < 4; i++ {
		b := NewBuilder(strconv.Itoa(i), int32(types.T_int64))
		for j := 0; j < 4; j++ {
			pk := int64(4*i + j + 1)
			require.NoError(t, b.Add(strings.Repeat("x", 4096)+strconv.Itoa(int(pk)), 0, pk))
		}
		segments = append(segments, loadedSeg(t, b))
	}
	idx := NewIndex(segments, nil)
	defer idx.Free()
	query, err := buildBooleanQuery("x*", ParserJSONValue)
	require.NoError(t, err)
	gs := idx.newGlobalStats()
	var all []Result
	for _, s := range segments {
		hits, err := s.SearchBoolean(query, BM25, 16, nil, gs)
		require.NoError(t, err)
		require.Len(t, hits, 4)
		all = append(all, hits...)
	}
	require.Len(t, all, 16)
	// With identical document lengths and one unique term each, every hit
	// must have the same score under both single-segment and merged traversal.
	serial, err := idx.SearchBoolean(query, BM25, 16, nil)
	require.NoError(t, err)
	require.Len(t, serial, 16)
	for _, hit := range all {
		require.Equal(t, serial[0].Score, hit.Score)
	}
	for _, k := range []int{1, 7, 16} {
		idx.threadsSearch = 1
		single, err := idx.SearchBoolean(query, BM25, k, nil)
		require.NoError(t, err)
		idx.threadsSearch = 4
		parallel, err := idx.SearchBoolean(query, BM25, k, nil)
		require.NoError(t, err)
		require.Equal(t, single, parallel)
	}
	total := 0
	for term := range gs.dfCache {
		total += len(term)
	}
	require.Zero(t, total, "prefix expansion must not retain unbounded keys")
}

func TestJSONValueNestedLeaves(t *testing.T) {
	long := strings.Repeat("a", 127) + strings.Repeat("c", 72)
	raw := `{"k":[null,true,false,"",{"a":"\nX\n\u0000","b":"` + long + `"},-2,3.5,18446744073709551615]}`
	data, err := FlattenJSONValueColumn(raw)
	require.NoError(t, err)
	tok, err := CdcTokenizer(ParserJSONValue)
	require.NoError(t, err)
	require.Equal(t, []WordPos{{"\nX\n\x00", 0}, {long, 5}, {"-2", 205}, {"3.5", 208}, {"18446744073709551615", 212}}, tok(string(data)))
}

func TestJSONValueSegmentBudget(t *testing.T) {
	leaf := strings.Repeat("a", 64<<10)
	frame, err := FlattenJSONValueColumn(`{"v":"` + leaf + `"}`)
	require.NoError(t, err)
	words := JSONValueTokenize(string(frame))
	require.Equal(t, []WordPos{{Word: leaf}}, words)
	for _, path := range []string{"Add", "SetDoc"} {
		t.Run(path, func(t *testing.T) {
			b := NewBuilder("budget", int32(types.T_int64))
			// Reuse the input to exercise a full segment without allocating 512 MiB.
			const rowBytes = 8 + (64 << 10)
			for pk := int64(0); pk < (DefaultDataBytesCapacity+rowBytes-1)/rowBytes; pk++ {
				require.False(t, ReachedSegmentCap(b, 0, 0))
				if path == "Add" {
					require.NoError(t, b.Add(words[0].Word, 0, pk))
				} else {
					b.SetDoc(pk, words, nil)
				}
			}
			require.True(t, ReachedSegmentCap(b, 0, 0))
			require.Equal(t, int64(b.NumDocs())*rowBytes, b.NumDataBytes())
			// 8192 retained BIGINT keys exactly offset one removed 64 KiB leaf.
			b.SetDoc(int64(0), nil, nil)
			require.Equal(t, DefaultDataBytesCapacity, b.NumDataBytes())
			require.True(t, ReachedSegmentCap(b, 0, 0))
			b.SetDoc(int64(1), nil, nil)
			require.Equal(t, DefaultDataBytesCapacity-int64(len(leaf)), b.NumDataBytes())
			require.False(t, ReachedSegmentCap(b, 0, 0))
		})
	}
}

func TestJSONValueReplaceReleasesTerms(t *testing.T) {
	b := NewBuilder("replace", int32(types.T_int64))
	pk := int64(1)
	word := strings.Repeat("a", 64<<10)
	b.SetDoc(pk, []WordPos{{Word: word}, {Word: word, Pos: 65537}}, []any{"old"})
	b.SetDoc(pk, []WordPos{{Word: "x"}, {}}, []any{"new"})
	d := &b.docs[0]
	require.Equal(t, []string{"x"}, d.Terms)
	require.Empty(t, d.Terms[:cap(d.Terms)][1])
	require.EqualValues(t, 8+1+3, b.NumDataBytes())
	b.SetDoc(pk, nil, nil)
	require.Zero(t, b.NumPostings())
	require.EqualValues(t, 8, b.NumDataBytes())
	for _, term := range d.Terms[:cap(d.Terms)] {
		require.Empty(t, term)
	}
}

// Exercise both row admission (FrameJSONValues / FlattenJSONValueColumn) and
// the direct segment -> buildTermDictFST boundary (compaction / other writers).
func TestJSONValueDictionaryKeyLimit(t *testing.T) {
	for _, n := range []int{128 << 10, 128<<10 + 1, 4 << 20} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			value := strings.Repeat("x", n)
			raw := []byte(`{"a":"short","b":"` + value + `"}`)
			bj, err := bytejson.ParseFromString(string(raw))
			require.NoError(t, err)
			wantMsg := "dictionary key is " + strconv.Itoa(n) + " bytes, maximum is 131072 bytes"

			// Row admission checks text and binary JSON before buffering in Builder/CDC.
			_, frameErr := FrameJSONValues(raw, false)
			_, colErr := FlattenJSONValueColumn(bj)
			seg, buildErr := BuildSegmentFromDocsParser("key", int32(types.T_int64),
				[]Doc{{int64(1), raw}}, ParserJSONValue)
			if n > 128<<10 {
				for _, got := range []error{frameErr, colErr, buildErr} {
					require.ErrorContains(t, got, wantMsg)
					require.True(t, IsTermDictKeyTooLarge(got), "%v", got)
				}
				require.Nil(t, seg)
			} else {
				require.NoError(t, frameErr)
				require.NoError(t, colErr)
				require.NoError(t, buildErr)
				defer seg.Free()
				require.Contains(t, seg.sortedTerms, value)
				data, err := seg.Serialize()
				require.NoError(t, err)
				require.NotEmpty(t, data)
			}

			// Direct segment -> buildTermDictFST guard protects compaction and other writers.
			b := NewBuilder("direct", int32(types.T_int64))
			require.NoError(t, b.Add("short", 0, int64(1)))
			require.NoError(t, b.Add(value, 6, int64(1)))
			directSeg, err := b.Finish()
			require.NoError(t, err)
			defer directSeg.Free()
			data, err := directSeg.Serialize()
			if n > 128<<10 {
				require.ErrorContains(t, err, wantMsg)
				require.True(t, IsTermDictKeyTooLarge(err), "%v", err)
				require.Nil(t, data)
				return
			}
			require.NoError(t, err)
			require.NotEmpty(t, data)
		})
	}
}

func TestJSONValueOversizedTail(t *testing.T) {
	const pkType = int32(types.T_int64)
	oversized := strings.Repeat("x", 131073)

	// Row admission rejects oversized leaves before they enter a CDC batch.
	_, err := FlattenJSONValueColumn(`{"v":"` + oversized + `"}`)
	require.ErrorContains(t, err, "dictionary key is 131073 bytes")
	require.True(t, IsTermDictKeyTooLarge(err), "%v", err)

	// TailBuilder still enforces the FST limit on both Finish() and mid-stream AddBatch() seals.
	tokenize, err := CdcTokenizer(ParserJSONValue)
	require.NoError(t, err)
	carrier := EncodeJSONTermCarrier([]string{oversized})

	t.Run("finish_seal", func(t *testing.T) {
		tail, err := NewTailBuilder(pkType, 0, 0, t.TempDir(), tokenize)
		require.NoError(t, err)
		defer tail.Cleanup()
		cdc := NewCdc(pkType)
		cdc.Insert(int64(1), carrier, nil)
		require.NoError(t, tail.AddBatch(cdc))
		frames, err := tail.Finish()
		require.ErrorContains(t, err, "dictionary key is 131073 bytes")
		require.True(t, IsTermDictKeyTooLarge(err), "%v", err)
		require.Empty(t, frames)
	})

	t.Run("addbatch_seal", func(t *testing.T) {
		tail, err := NewTailBuilder(pkType, 1, 0, t.TempDir(), tokenize)
		require.NoError(t, err)
		defer tail.Cleanup()
		cdc := NewCdc(pkType)
		cdc.Insert(int64(1), carrier, nil)
		err = tail.AddBatch(cdc)
		require.ErrorContains(t, err, "dictionary key is 131073 bytes")
		require.True(t, IsTermDictKeyTooLarge(err), "%v", err)
	})
}

func TestJSONValueLargeLeafRoundTrip(t *testing.T) {
	const pkType = int32(types.T_int64)
	common := strings.Repeat("z", 64<<10)
	frame := func(suffix string) string {
		raw, err := FrameJSONValues([]byte(`{"v":"`+common+suffix+`"}`), false)
		require.NoError(t, err)
		return string(raw)
	}
	base := NewBuilder("base", pkType)
	for _, w := range JSONValueTokenize(frame("a")) {
		require.NoError(t, base.Add(w.Word, w.Pos, int64(1)))
	}
	require.EqualValues(t, 8+len(common)+1, base.NumDataBytes())

	tokenize, err := CdcTokenizer(ParserJSONValue)
	require.NoError(t, err)
	tail, err := NewTailBuilder(pkType, 0, 0, t.TempDir(), tokenize)
	require.NoError(t, err)
	defer tail.Cleanup()
	cdc := NewCdc(pkType)
	cdc.Insert(int64(2), frame("b"), nil)
	require.NoError(t, tail.AddBatch(cdc))
	frames, err := tail.Finish()
	require.NoError(t, err)
	require.Len(t, frames, 1)
	idx := framesToIndex(t, loadedSeg(t, base), frames)
	defer idx.Free()
	check := func(index *Index) {
		t.Helper()
		for _, tc := range []struct {
			query string
			want  []any
		}{
			{common, nil},
			{common + "a", []any{int64(1)}},
			{common + "b", []any{int64(2)}},
			{"zz*", []any{int64(1), int64(2)}},
		} {
			hits, err := index.SearchQuery([]byte(tc.query), strings.HasSuffix(tc.query, "*"), ParserJSONValue, BM25, 10, nil)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, resultIDs(hits))
		}
	}
	check(idx)

	merged := NewBuilder("merged", pkType)
	for doc, err := range idx.ReconstructLiveDocs(false) {
		require.NoError(t, err)
		for i, term := range doc.Terms {
			require.NoError(t, merged.Add(term, doc.Positions[i], doc.Pk))
		}
	}
	require.EqualValues(t, 2*(8+len(common)+1), merged.NumDataBytes())
	reloaded := NewIndex([]*Segment{loadedSeg(t, merged)}, nil)
	defer reloaded.Free()
	check(reloaded)
}
