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
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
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
	require.Empty(t, gs.dfCache, "prefix expansion must not populate exact-term dfCache")
	require.Len(t, gs.prefixDFs, 1)
	entry := gs.prefixDFs["x"]
	require.NotNil(t, entry)
	require.True(t, entry.done)
	require.Len(t, entry.dfs, 4)
	for i := range entry.dfs {
		segDFs := &entry.dfs[i]
		require.Equal(t, 4, segDFs.len())
		for j := 0; j < segDFs.len(); j++ {
			require.Equal(t, uint32(1), segDFs.at(j))
		}
	}

	t.Run("long_leaves_beyond_raw_1mib_stay_memoized", func(t *testing.T) {
		var segs []*Segment
		const (
			numSegs    = 4
			docsPerSeg = 8
			leafLen    = 64 << 10 // 32 unique leaves = 2 MiB raw keys > 1 MiB
		)
		for i := 0; i < numSegs; i++ {
			b := NewBuilder("cap-"+strconv.Itoa(i), int32(types.T_int64))
			for j := 0; j < docsPerSeg; j++ {
				pk := int64(docsPerSeg*i + j + 1)
				require.NoError(t, b.Add(strings.Repeat("p", leafLen)+strconv.Itoa(int(pk)), 0, pk))
			}
			segs = append(segs, loadedSeg(t, b))
		}
		capIdx := NewIndex(segs, nil)
		defer capIdx.Free()
		q, err := buildBooleanQuery("p*", ParserJSONValue)
		require.NoError(t, err)

		capGS := capIdx.newGlobalStats()
		var got []Result
		for _, s := range segs {
			hits, err := s.SearchBoolean(q, BM25, numSegs*docsPerSeg, nil, capGS)
			require.NoError(t, err)
			require.Len(t, hits, docsPerSeg)
			got = append(got, hits...)
		}
		require.Len(t, got, numSegs*docsPerSeg)
		require.Empty(t, capGS.dfCache, "long prefix expansion must stay separated from exact-term dfCache")
		// S-way merge stores only uint32 counts per segment (32 * 4B = 128B, zero raw leaf bytes retained).
		capEntry := capGS.prefixDFs["p"]
		require.NotNil(t, capEntry)
		require.True(t, capEntry.done)
		require.Len(t, capEntry.dfs, numSegs)
		for i := range capEntry.dfs {
			require.Equal(t, docsPerSeg, capEntry.dfs[i].len())
		}

		capIdx.threadsSearch = 1
		single, err := capIdx.SearchBoolean(q, BM25, numSegs*docsPerSeg, nil)
		require.NoError(t, err)
		capIdx.threadsSearch = 4
		parallel, err := capIdx.SearchBoolean(q, BM25, numSegs*docsPerSeg, nil)
		require.NoError(t, err)
		require.Equal(t, single, parallel)
		require.Len(t, single, numSegs*docsPerSeg)
		for _, hit := range got {
			require.Equal(t, single[0].Score, hit.Score)
		}
	})

	t.Run("long_prefix_beyond_16384_zero_rescan", func(t *testing.T) {
		const (
			numSegs   = 8
			termCount = 20_000 // > former 16,384 entry cap
		)
		prefix := strings.Repeat("q", maxTermBytes-5)
		terms := make([]string, termCount)
		for i := range terms {
			terms[i] = fmt.Sprintf("%s%06d", prefix, i) // 128 bytes > maxTermBytes
		}
		segs := make([]*Segment, 0, numSegs)
		for si := 0; si < numSegs; si++ {
			b := NewBuilder("long20k-"+strconv.Itoa(si), int32(types.T_int64))
			for i, term := range terms {
				pk := int64(si*1024 + (i % 1024) + 1)
				require.NoError(t, b.Add(term, int32(i/1024), pk))
			}
			segs = append(segs, loadedSeg(t, b))
		}
		capIdx := NewIndex(segs, nil)
		defer capIdx.Free()
		q, err := buildBooleanQuery("qq*", ParserJSONValue)
		require.NoError(t, err)

		capGS := capIdx.newGlobalStats()
		hits0, err := segs[0].SearchBoolean(q, BM25, 10, nil, capGS)
		require.NoError(t, err)
		require.Len(t, hits0, 10)
		require.Empty(t, capGS.dfCache)
		longEntry := capGS.prefixDFs["qq"]
		require.NotNil(t, longEntry)
		require.True(t, longEntry.done)
		require.Len(t, longEntry.dfs, numSegs)
		for i := range longEntry.dfs {
			segDFs := &longEntry.dfs[i]
			require.Equal(t, termCount, segDFs.len())
			require.Equal(t, uint32(numSegs), segDFs.at(0))
			require.Equal(t, uint32(numSegs), segDFs.at(prefixDFChunkSize-1))
			require.Equal(t, uint32(numSegs), segDFs.at(prefixDFChunkSize))
			require.Equal(t, uint32(numSegs), segDFs.at(termCount-1))
		}

		// Detaching capGS.idx proves segments 1..7 reuse precomputed prefixDFs with zero cross-segment rescans.
		savedIdx := capGS.idx
		capGS.idx = nil
		defer func() { capGS.idx = savedIdx }()
		for _, s := range segs[1:] {
			hits, err := s.SearchBoolean(q, BM25, 10, nil, capGS)
			require.NoError(t, err)
			require.Len(t, hits, 10)
		}

		capGS.idx = savedIdx
		capIdx.threadsSearch = 1
		single, err := capIdx.SearchBoolean(q, BM25, 10, nil)
		require.NoError(t, err)
		capIdx.threadsSearch = 4
		parallel, err := capIdx.SearchBoolean(q, BM25, 10, nil)
		require.NoError(t, err)
		require.Equal(t, single, parallel)
	})

	t.Run("short_broad_prefix_unbounded_zero_rescan", func(t *testing.T) {
		const (
			numSegs   = 8
			termCount = 20_000
		)
		terms := make([]string, termCount)
		for i := range terms {
			terms[i] = fmt.Sprintf("a%05d", i)
		}
		segs := make([]*Segment, 0, numSegs)
		for si := 0; si < numSegs; si++ {
			b := NewBuilder("short-"+strconv.Itoa(si), int32(types.T_int64))
			for i, term := range terms {
				pk := int64(si*1000 + (i % 1000) + 1)
				require.NoError(t, b.Add(term, int32(i/1000), pk))
			}
			segs = append(segs, loadedSeg(t, b))
		}
		shortIdx := NewIndex(segs, nil)
		defer shortIdx.Free()
		q, err := buildBooleanQuery("a*", ParserDefault)
		require.NoError(t, err)

		shortGS := shortIdx.newGlobalStats()
		hits0, err := segs[0].SearchBoolean(q, BM25, 10, nil, shortGS)
		require.NoError(t, err)
		require.Len(t, hits0, 10)
		require.Empty(t, shortGS.dfCache)
		shortEntry := shortGS.prefixDFs["a"]
		require.NotNil(t, shortEntry)
		require.True(t, shortEntry.done)
		require.Len(t, shortEntry.dfs, numSegs)
		for i := range shortEntry.dfs {
			segDFs := &shortEntry.dfs[i]
			require.Equal(t, termCount, segDFs.len())
			require.Equal(t, uint32(numSegs), segDFs.at(0))
			require.Equal(t, uint32(numSegs), segDFs.at(termCount-1))
		}

		// Detaching shortGS.idx proves segments 1..7 reuse precomputed prefixDFs with zero cross-segment rescans.
		savedIdx := shortGS.idx
		shortGS.idx = nil
		defer func() { shortGS.idx = savedIdx }()
		for _, s := range segs[1:] {
			hits, err := s.SearchBoolean(q, BM25, 10, nil, shortGS)
			require.NoError(t, err)
			require.Len(t, hits, 10)
		}

		shortGS.idx = savedIdx
		shortIdx.threadsSearch = 1
		single, err := shortIdx.SearchBoolean(q, BM25, 10, nil)
		require.NoError(t, err)
		shortIdx.threadsSearch = 4
		parallel, err := shortIdx.SearchBoolean(q, BM25, 10, nil)
		require.NoError(t, err)
		require.Equal(t, single, parallel)
		require.Len(t, single, 10)
	})

	t.Run("repeated_long_prefix_term_memoized_and_shared_with_dfUntil", func(t *testing.T) {
		const numSegs = 8
		long128 := strings.Repeat("r", maxTermBytes+1)
		long4k := strings.Repeat("r", 4096) + "tail"
		segs := make([]*Segment, 0, numSegs)
		for i := 0; i < numSegs; i++ {
			b := NewBuilder("rep-"+strconv.Itoa(i), int32(types.T_int64))
			pk := int64(i + 1)
			require.NoError(t, b.Add(long128, 0, pk))
			require.NoError(t, b.Add(long4k, 1, pk))
			segs = append(segs, loadedSeg(t, b))
		}
		repIdx := NewIndex(segs, nil)
		defer repIdx.Free()
		q, err := buildBooleanQuery("r*", ParserJSONValue)
		require.NoError(t, err)

		repGS := repIdx.newGlobalStats()
		hits0, err := segs[0].SearchBoolean(q, BM25, numSegs, nil, repGS)
		require.NoError(t, err)
		require.Len(t, hits0, 1)
		require.Empty(t, repGS.dfCache)
		repEntry := repGS.prefixDFs["r"]
		require.NotNil(t, repEntry)
		require.True(t, repEntry.done)
		for i := range repEntry.dfs {
			segDFs := &repEntry.dfs[i]
			require.Equal(t, 2, segDFs.len())
			require.Equal(t, uint32(numSegs), segDFs.at(0))
			require.Equal(t, uint32(numSegs), segDFs.at(1))
		}

		// Detaching repGS.idx proves segments 1..7 hit prefixDFs with zero cross-segment scans.
		savedIdx := repGS.idx
		repGS.idx = nil
		defer func() { repGS.idx = savedIdx }()
		for _, s := range segs[1:] {
			hits, err := s.SearchBoolean(q, BM25, numSegs, nil, repGS)
			require.NoError(t, err)
			require.Len(t, hits, 1)
			require.Equal(t, hits0[0].Score, hits[0].Score)
		}
		repGS.idx = savedIdx
		df, ok := repGS.dfUntil(long4k, nil)
		require.True(t, ok)
		require.Equal(t, numSegs, df)
		require.Equal(t, map[string]int{long4k: numSegs}, repGS.dfCache)
	})

	t.Run("mixed_loaded_inmem_dirty_corrupt_stream_and_concurrent_oracle", func(t *testing.T) {
		sharedShort := "m_shared"
		sharedLong := strings.Repeat("m", 160) + "_shared"
		onlySeg0 := strings.Repeat("m", 180) + "_seg0"
		onlySeg2 := strings.Repeat("m", 200) + "_seg2"
		supersededOnly := strings.Repeat("m", 150) + "_dead"

		// seg0 (loaded, will become dirty via pk=1 update in seg2 and pk=2 delete)
		b0 := NewBuilder("mix-0", int32(types.T_int64))
		require.NoError(t, b0.Add(sharedShort, 0, int64(1)))
		require.NoError(t, b0.Add(supersededOnly, 1, int64(1)))
		require.NoError(t, b0.Add(sharedLong, 0, int64(2)))
		require.NoError(t, b0.Add(onlySeg0, 0, int64(3)))
		require.NoError(t, b0.Add(sharedLong, 1, int64(3)))
		seg0 := loadedSeg(t, b0)

		// seg1 (loaded, clean, shares some terms + distinct lengths)
		b1 := NewBuilder("mix-1", int32(types.T_int64))
		require.NoError(t, b1.Add(sharedShort, 0, int64(4)))
		require.NoError(t, b1.Add(sharedLong, 1, int64(4)))
		require.NoError(t, b1.Add("pad1", 2, int64(4)))
		require.NoError(t, b1.Add(sharedLong, 0, int64(5)))
		seg1 := loadedSeg(t, b1)

		// seg2 (in-memory, updates pk=1 and adds pk=6)
		b2 := NewBuilder("mix-2", int32(types.T_int64))
		require.NoError(t, b2.Add(sharedShort, 0, int64(1)))
		require.NoError(t, b2.Add(onlySeg2, 1, int64(1)))
		require.NoError(t, b2.Add(sharedLong, 0, int64(6)))
		require.NoError(t, b2.Add("pad2", 1, int64(6)))
		require.NoError(t, b2.Add("pad3", 2, int64(6)))
		seg2, err := b2.Finish()
		require.NoError(t, err)
		defer seg2.Free()

		// seg3 (loaded, clean, no matching "m*" terms at all)
		b3 := NewBuilder("mix-3", int32(types.T_int64))
		require.NoError(t, b3.Add("zzz_other", 0, int64(7)))
		seg3 := loadedSeg(t, b3)

		// Delete pk=2 (recency 5 > seg0.Recency=1); seg2 (recency 3) supersedes pk=1 in seg0 ->
		// seg0 is dirty loaded, seg1/seg3 clean loaded, seg2 clean in-mem.
		seg0.Recency, seg1.Recency, seg2.Recency, seg3.Recency = 1, 2, 3, 4
		mixIdx := NewIndex([]*Segment{seg0, seg1, seg2, seg3}, map[any]int64{int64(2): 5})
		defer mixIdx.Free()
		require.NotNil(t, mixIdx.liveOrd[0], "seg0 must be dirty (pk=1 superseded, pk=2 deleted)")
		require.Nil(t, mixIdx.liveOrd[1])
		require.Nil(t, mixIdx.liveOrd[2])
		require.Nil(t, mixIdx.liveOrd[3])
		q, err := buildBooleanQuery("m*", ParserJSONValue)
		require.NoError(t, err)

		// Reference oracle: compute exact scores per segment via sumLiveDF directly (no prefixDFs).
		refGS := mixIdx.newGlobalStats()
		wantByPk := make(map[int64]float32)
		for si, seg := range mixIdx.segments {
			best := make(map[int64]float32)
			var docs [BlockSize]int64
			var tfs [BlockSize]uint8
			err := seg.forEachPrefixSourceUntil("m", nil, func(term []byte, src termSource) {
				df, ok := refGS.sumLiveDF(string(term), nil)
				require.True(t, ok)
				idf2 := idfSquared(refGS.n, df)
				src.eachBlock(docs[:], tfs[:], func(d []int64, f []uint8) bool {
					for i, ord := range d {
						sc := seg.scoreTerm(BM25, float64(f[i]), idf2, ord, refGS.avgdl(seg))
						if cur, seen := best[ord]; !seen || sc > cur {
							best[ord] = sc
						}
					}
					return true
				})
			})
			require.NoError(t, err)
			for ord, sc := range best {
				if mixIdx.isLive(si, ord) {
					wantByPk[seg.pk(ord).(int64)] = sc
				}
			}
		}

		// SearchBoolean (serial & parallel) must match oracle scores bit-for-bit.
		for _, threads := range []int{1, 4} {
			mixIdx.threadsSearch = threads
			got, err := mixIdx.SearchBoolean(q, BM25, 20, nil)
			require.NoError(t, err)
			require.Len(t, got, len(wantByPk))
			for _, hit := range got {
				pk := hit.Pk.(int64)
				want, ok := wantByPk[pk]
				require.True(t, ok, "unexpected pk %d", pk)
				require.Equal(t, math.Float32bits(want), math.Float32bits(hit.Score),
					"threads=%d pk=%d score mismatch", threads, pk)
			}
		}

		// StreamQuery (no-LIMIT streaming path) must match oracle scores bit-for-bit.
		streamed := make(map[int64]float32)
		err = mixIdx.StreamQuery([]byte("m*"), true, ParserJSONValue, BM25, nil, false, func(out *vectorindex.SearchOutput) error {
			for i := 0; i < out.Keys.N; i++ {
				pk := int64(binary.LittleEndian.Uint64(out.Keys.Data[i*8:]))
				streamed[pk] = out.Dists[i]
			}
			PutColumnBuffer(out.Keys)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, streamed, len(wantByPk))
		for pk, want := range wantByPk {
			require.Equal(t, math.Float32bits(want), math.Float32bits(streamed[pk]),
				"stream pk=%d score mismatch", pk)
		}

		// Concurrent callers sharing one globalStats must be race-free and bit-identical.
		sharedGS := mixIdx.newGlobalStats()
		var wg sync.WaitGroup
		for _, seg := range mixIdx.segments {
			seg := seg
			wg.Add(1)
			go func() {
				defer wg.Done()
				hits, err := seg.SearchBoolean(q, BM25, 20, nil, sharedGS)
				require.NoError(t, err)
				for _, hit := range hits {
					pk := hit.Pk.(int64)
					if want, live := wantByPk[pk]; live {
						require.Equal(t, math.Float32bits(want), math.Float32bits(hit.Score))
					}
				}
			}()
		}
		wg.Wait()

		// Out-of-index segment falls back cleanly without pinning >maxTermBytes keys in dfCache.
		extB := NewBuilder("ext", int32(types.T_int64))
		require.NoError(t, extB.Add(sharedLong, 0, int64(99)))
		extSeg := loadedSeg(t, extB)
		defer extSeg.Free()
		extGS := mixIdx.newGlobalStats()
		extHits, err := extSeg.SearchBoolean(q, BM25, 10, nil, extGS)
		require.NoError(t, err)
		require.Len(t, extHits, 1)
		require.Empty(t, extGS.dfCache)
		require.Empty(t, extGS.prefixDFs)

		// Corrupt FST directory entry in one loaded segment must not shift prefixDFs alignment
		// for subsequent valid terms in that segment.
		cb0 := NewBuilder("corrupt-0", int32(types.T_int64))
		require.NoError(t, cb0.Add("ka_valid", 0, int64(1)))
		require.NoError(t, cb0.Add("kb_corrupt", 0, int64(2)))
		require.NoError(t, cb0.Add("kc_valid", 0, int64(3)))
		cseg0 := loadedSeg(t, cb0)
		cb1 := NewBuilder("corrupt-1", int32(types.T_int64))
		require.NoError(t, cb1.Add("ka_valid", 0, int64(4)))
		require.NoError(t, cb1.Add("kc_valid", 0, int64(5)))
		cseg1 := loadedSeg(t, cb1)
		// Corrupt kb_corrupt's directory block metadata while leaving its header DF readable.
		off, ok, err := cseg0.dict.get("kb_corrupt")
		require.NoError(t, err)
		require.True(t, ok)
		rankingCopy := append([]byte(nil), cseg0.ranking...)
		// Corrupt only kb_corrupt's nblk byte (off+1) so readTermDirectory rejects it
		// while leaving its header DF (off+0) and adjacent kc_valid intact.
		rankingCopy[int(off)+1] = 0
		cseg0.ranking = rankingCopy
		_, stillValid := cseg0.validatedPhraseDirectoryAt(off)
		require.False(t, stillValid, "kb_corrupt must fail directory validation")

		cIdx := NewIndex([]*Segment{cseg0, cseg1}, nil)
		defer cIdx.Free()
		cq, err := buildBooleanQuery("k*", ParserDefault)
		require.NoError(t, err)
		cHits, err := cIdx.SearchBoolean(cq, BM25, 10, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []any{int64(1), int64(3), int64(4), int64(5)}, resultIDs(cHits))
		// kc_valid occurs in both segments (global DF=2), same as ka_valid -> scores must be equal.
		scoreByPk := make(map[int64]float32, len(cHits))
		for _, h := range cHits {
			scoreByPk[h.Pk.(int64)] = h.Score
		}
		require.Equal(t, math.Float32bits(scoreByPk[1]), math.Float32bits(scoreByPk[3]),
			"kc_valid after skipped corrupt entry must receive aligned global DF=2")
		require.Equal(t, math.Float32bits(scoreByPk[1]), math.Float32bits(scoreByPk[5]))
	})

	t.Run("single_segment_live_skips_prefix_cache", func(t *testing.T) {
		b := NewBuilder("one", int32(types.T_int64))
		require.NoError(t, b.Add("rshort", 0, int64(1)))
		require.NoError(t, b.Add(strings.Repeat("r", 4096), 1, int64(1)))
		require.NoError(t, b.Add("other", 0, int64(2)))
		seg := loadedSeg(t, b)
		oneIdx := NewIndex([]*Segment{seg}, nil)
		defer oneIdx.Free()
		q, err := buildBooleanQuery("r*", ParserJSONValue)
		require.NoError(t, err)

		localHits, err := seg.SearchBoolean(q, BM25, 10, nil, nil)
		require.NoError(t, err)
		gs := oneIdx.newGlobalStats()
		globalHits, err := seg.SearchBoolean(q, BM25, 10, nil, gs)
		require.NoError(t, err)
		require.Equal(t, localHits, globalHits)
		require.Empty(t, gs.dfCache)
		require.Nil(t, gs.prefixDFs)
	})

	t.Run("canceled_prefix_does_not_pollute_cache", func(t *testing.T) {
		cancelGS := idx.newGlobalStats()
		cancelGS.stop = func() bool { return true }
		require.Zero(t, cancelGS.dfBytes([]byte("short")))
		require.Zero(t, cancelGS.dfBytes([]byte(strings.Repeat("x", 4096)+"1")))
		_, err := segments[0].SearchBoolean(query, BM25, 16, nil, cancelGS)
		require.ErrorIs(t, err, errStreamStopped)
		require.Empty(t, cancelGS.dfCache)
		require.Empty(t, cancelGS.prefixDFs)

		// Mid-merge cancellation must abort cleanly and remove the unfinished entry.
		midGS := idx.newGlobalStats()
		var checks atomic.Int32
		midGS.stop = func() bool { return checks.Add(1) >= 8 }
		_, err = segments[0].SearchBoolean(query, BM25, 16, nil, midGS)
		require.ErrorIs(t, err, errStreamStopped)
		require.Empty(t, midGS.prefixDFs)
	})
}

func TestGlobalStatsMemoizesLongExplicitTerms(t *testing.T) {
	const numSegs = 8
	long128 := strings.Repeat("a", maxTermBytes+1)
	long4k := strings.Repeat("b", 4096)

	segs := make([]*Segment, 0, numSegs)
	for i := 0; i < numSegs; i++ {
		b := NewBuilder("s-"+strconv.Itoa(i), int32(types.T_int64))
		pk := int64(i + 1)
		require.NoError(t, b.Add(long128, 0, pk))
		require.NoError(t, b.Add(long4k, 1, pk))
		// Distinct doc lengths give unique positive BM25 scores (df=8 < N=16),
		// making top-k ordering deterministic across serial and parallel workers.
		for p := 0; p < i; p++ {
			require.NoError(t, b.Add("pad", int32(p+2), pk))
		}
		require.NoError(t, b.Add("filler", 0, pk+1000))
		segs = append(segs, loadedSeg(t, b))
	}
	idx := NewIndex(segs, nil)
	defer idx.Free()

	t.Run("dfUntil_scans_segments_once", func(t *testing.T) {
		for _, term := range []string{long128, long4k} {
			gs := idx.newGlobalStats()
			var stopChecks int
			stop := func() bool {
				stopChecks++
				return false
			}
			df, ok := gs.dfUntil(term, stop)
			require.True(t, ok)
			require.Equal(t, numSegs, df)
			// Cache miss: 1 entry check + numSegs loop checks + 1 post-loop check.
			require.Equal(t, numSegs+2, stopChecks)
			require.Equal(t, map[string]int{term: numSegs}, gs.dfCache)
			require.Nil(t, gs.prefixDFs)

			// Subsequent lookups across the remaining segments must hit dfCache with 0 segment visits.
			for i := 1; i < numSegs; i++ {
				before := stopChecks
				df, ok = gs.dfUntil(term, stop)
				require.True(t, ok)
				require.Equal(t, numSegs, df)
				require.Equal(t, 1, stopChecks-before, "cached lookup must not scan segments again")
			}
		}
	})

	t.Run("wand_stream_conjunctive_boolean_daat_zero_rescan", func(t *testing.T) {
		disjClauses := []clause{{kind: clauseTerm, terms: []string{long128}, weight: 1}}
		conjClauses := []clause{
			{kind: clauseTerm, terms: []string{long128}, weight: 1},
			{kind: clauseTerm, terms: []string{long4k}, weight: 1},
		}
		boolQ := BoolQuery{must: conjClauses}

		// 1. WAND (queryCeilingWAND + buildWandIters + searchWANDInto)
		gs := idx.newGlobalStats()
		h := newTopKHeap(numSegs, numSegs)
		require.Greater(t, segs[0].queryCeilingWAND(disjClauses, BM25, gs, gs.avgdl(segs[0])), float32(0))
		segs[0].searchWANDInto(disjClauses, BM25, numSegs, nil, gs, h, 0, nil)
		require.Equal(t, map[string]int{long128: numSegs}, gs.dfCache)
		saved := gs.idx
		gs.idx = nil
		for si := 1; si < numSegs; si++ {
			require.Greater(t, segs[si].queryCeilingWAND(disjClauses, BM25, gs, gs.avgdl(segs[si])), float32(0))
			segs[si].searchWANDInto(disjClauses, BM25, numSegs, nil, gs, h, si, nil)
		}
		gs.idx = saved
		require.Equal(t, numSegs, h.Len())

		// 2. streamWAND (no-LIMIT BM25 / disjunctive boolean)
		gs = idx.newGlobalStats()
		var streamed int
		sink := newStreamSink(idx, false, nil, func(out *vectorindex.SearchOutput) error {
			streamed += out.Keys.N
			return nil
		})
		segs[0].streamWAND(disjClauses, BM25, gs, nil, sink)
		require.Equal(t, map[string]int{long128: numSegs}, gs.dfCache)
		gs.idx = nil
		for si := 1; si < numSegs; si++ {
			segs[si].streamWAND(disjClauses, BM25, gs, nil, sink)
		}
		gs.idx = saved
		sink.flush()
		require.NoError(t, sink.err)
		require.Equal(t, numSegs, streamed)

		// 3. searchConjunctiveTermsInto
		gs = idx.newGlobalStats()
		h = newTopKHeap(numSegs, numSegs)
		segs[0].searchConjunctiveTermsInto(conjClauses, BM25, numSegs, nil, gs, h, 0, nil)
		require.Equal(t, map[string]int{long128: numSegs, long4k: numSegs}, gs.dfCache)
		gs.idx = nil
		for si := 1; si < numSegs; si++ {
			segs[si].searchConjunctiveTermsInto(conjClauses, BM25, numSegs, nil, gs, h, si, nil)
		}
		gs.idx = saved
		require.Equal(t, numSegs, h.Len())

		// 4. evalBoolean
		gs = idx.newGlobalStats()
		var evalHits int
		require.NoError(t, segs[0].evalBoolean(boolQ, BM25, nil, gs, func(int, float32) { evalHits++ }))
		require.Equal(t, map[string]int{long128: numSegs, long4k: numSegs}, gs.dfCache)
		gs.idx = nil
		for si := 1; si < numSegs; si++ {
			require.NoError(t, segs[si].evalBoolean(boolQ, BM25, nil, gs, func(int, float32) { evalHits++ }))
		}
		gs.idx = saved
		require.Equal(t, numSegs, evalHits)

		// 5. scanBooleanDAATUntil
		gs = idx.newGlobalStats()
		var daatHits int
		segs[0].scanBooleanDAATUntil(boolQ, BM25, nil, gs, nil, func(int64, float32) { daatHits++ })
		require.Equal(t, map[string]int{long128: numSegs, long4k: numSegs}, gs.dfCache)
		gs.idx = nil
		for si := 1; si < numSegs; si++ {
			segs[si].scanBooleanDAATUntil(boolQ, BM25, nil, gs, nil, func(int64, float32) { daatHits++ })
		}
		gs.idx = saved
		require.Equal(t, numSegs, daatHits)
	})

	t.Run("end_to_end_serial_parallel_parity", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			pattern string
			boolean bool
		}{
			{"bool_128", long128, true},
			{"nl_128", long128, false},
			{"bool_4k", long4k, true},
			{"conj_both", "+" + long128 + " +" + long4k, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				idx.threadsSearch = 1
				s1, err := idx.SearchQuery([]byte(tc.pattern), tc.boolean, ParserJSONValue, BM25, numSegs, nil)
				require.NoError(t, err)
				idx.threadsSearch = 4
				s4, err := idx.SearchQuery([]byte(tc.pattern), tc.boolean, ParserJSONValue, BM25, numSegs, nil)
				require.NoError(t, err)
				require.Equal(t, s1, s4)
				require.Len(t, s1, numSegs)

				var st1, st4 int
				idx.threadsSearch = 1
				require.NoError(t, idx.StreamQuery([]byte(tc.pattern), tc.boolean, ParserJSONValue, BM25, nil, false, func(out *vectorindex.SearchOutput) error {
					st1 += out.Keys.N
					return nil
				}))
				idx.threadsSearch = 4
				require.NoError(t, idx.StreamQuery([]byte(tc.pattern), tc.boolean, ParserJSONValue, BM25, nil, false, func(out *vectorindex.SearchOutput) error {
					st4 += out.Keys.N
					return nil
				}))
				require.Equal(t, numSegs, st1)
				require.Equal(t, numSegs, st4)
			})
		}
	})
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

func BenchmarkBroadPrefixMultiSegment(b *testing.B) {
	buildLoaded := func(b *testing.B, numSegs, docsPerSeg int, terms []string) *Index {
		b.Helper()
		segs := make([]*Segment, 0, numSegs)
		for si := 0; si < numSegs; si++ {
			builder := NewBuilder("bench-"+strconv.Itoa(si), int32(types.T_int64))
			for i, term := range terms {
				pk := int64(si*docsPerSeg + (i % docsPerSeg) + 1)
				if err := builder.Add(term, int32(i/docsPerSeg), pk); err != nil {
					b.Fatal(err)
				}
			}
			seg, err := builder.Finish()
			if err != nil {
				b.Fatal(err)
			}
			blob, err := seg.Serialize()
			seg.Free()
			if err != nil {
				b.Fatal(err)
			}
			loaded, err := Deserialize("bench-"+strconv.Itoa(si), bytes.NewReader(blob))
			if err != nil {
				b.Fatal(err)
			}
			segs = append(segs, loaded)
		}
		return NewIndex(segs, nil)
	}

	shortTerms := make([]string, 40_000)
	for i := range shortTerms {
		shortTerms[i] = fmt.Sprintf("a%05d", i)
	}
	shortQuery, err := buildBooleanQuery("a*", ParserDefault)
	if err != nil {
		b.Fatal(err)
	}
	for _, numSegs := range []int{8, 16} {
		b.Run(fmt.Sprintf("short_%dseg_40k", numSegs), func(b *testing.B) {
			idx := buildLoaded(b, numSegs, 1000, shortTerms)
			defer idx.Free()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hits, err := idx.SearchBoolean(shortQuery, BM25, 10, nil)
				if err != nil || len(hits) != 10 {
					b.Fatalf("unexpected result: len=%d err=%v", len(hits), err)
				}
			}
			b.StopTimer()
		})
	}

	longPrefix := strings.Repeat("p", 4090)
	longTerms := make([]string, 512)
	for i := range longTerms {
		longTerms[i] = fmt.Sprintf("%s%06d", longPrefix, i) // 4096 bytes each; 512 = 2 MiB raw
	}
	longQuery, err := buildBooleanQuery("p*", ParserJSONValue)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("long_json_value_8seg_512x4k", func(b *testing.B) {
		idx := buildLoaded(b, 8, 64, longTerms)
		defer idx.Free()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			hits, err := idx.SearchBoolean(longQuery, BM25, 10, nil)
			if err != nil || len(hits) != 10 {
				b.Fatalf("unexpected result: len=%d err=%v", len(hits), err)
			}
		}
		b.StopTimer()
	})

	long128Prefix := strings.Repeat("p", maxTermBytes-5)
	long128Terms := make([]string, 40_000)
	for i := range long128Terms {
		long128Terms[i] = fmt.Sprintf("%s%06d", long128Prefix, i) // 128 bytes > maxTermBytes
	}
	for _, numSegs := range []int{8, 16} {
		b.Run(fmt.Sprintf("long_json_value_%dseg_40k_128b", numSegs), func(b *testing.B) {
			idx := buildLoaded(b, numSegs, 1000, long128Terms)
			defer idx.Free()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hits, err := idx.SearchBoolean(longQuery, BM25, 10, nil)
				if err != nil || len(hits) != 10 {
					b.Fatalf("unexpected result: len=%d err=%v", len(hits), err)
				}
			}
			b.StopTimer()
		})
	}
}
