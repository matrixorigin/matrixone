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
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	require.Empty(t, gs.prefixDFs, "narrow long prefix stays on bounded digest cache without redundant FSTIterator merge")
	require.Len(t, gs.longDFCache, 16)
	require.EqualValues(t, 16, gs.longDFEntries.Load())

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
		// Narrow 32-leaf scan stores only 32 SHA-256 digests (~1 KiB, zero raw leaf bytes retained).
		require.Len(t, capGS.longDFCache, numSegs*docsPerSeg)
		require.EqualValues(t, numSegs*docsPerSeg, capGS.longDFEntries.Load())
		require.Empty(t, capGS.prefixDFs)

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
		require.True(t, longEntry.ready.Load())
		require.Len(t, longEntry.dfs, numSegs)
		for i := range longEntry.dfs {
			segDFs := &longEntry.dfs[i]
			require.Equal(t, termCount, segDFs.len())
			require.Equal(t, uint32(numSegs), segDFs.at(0))
			require.Equal(t, uint32(numSegs), segDFs.at(prefixDFInlineCap-1))
			require.Equal(t, uint32(numSegs), segDFs.at(prefixDFInlineCap))
			require.Equal(t, uint32(numSegs), segDFs.at(prefixDFInlineCap+prefixDFChunkSize-1))
			require.Equal(t, uint32(numSegs), segDFs.at(prefixDFInlineCap+prefixDFChunkSize))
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
		// Only the bounded pre-threshold probe terms (<= prefixDFMergeThreshold, all <= maxTermBytes) enter dfCache.
		require.LessOrEqual(t, len(shortGS.dfCache), prefixDFMergeThreshold)
		for k := range shortGS.dfCache {
			require.LessOrEqual(t, len(k), maxTermBytes)
		}
		shortEntry := shortGS.prefixDFs["a"]
		require.NotNil(t, shortEntry)
		require.True(t, shortEntry.ready.Load())
		require.Equal(t, fmt.Sprintf("a%05d", prefixDFMergeThreshold), shortEntry.startKey)
		require.Len(t, shortEntry.dfs, numSegs)
		wantMerged := termCount - prefixDFMergeThreshold
		for i := range shortEntry.dfs {
			segDFs := &shortEntry.dfs[i]
			require.Equal(t, wantMerged, segDFs.len())
			require.Equal(t, uint32(numSegs), segDFs.at(0))
			require.Equal(t, uint32(numSegs), segDFs.at(wantMerged-1))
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
		require.Empty(t, repGS.prefixDFs)
		require.Len(t, repGS.longDFCache, 2)

		// Detaching repGS.idx proves segments 1..7 hit longDFCache with zero cross-segment scans.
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
		// for subsequent valid terms in that segment — test both narrow (dfBytes) and broad (S-way merge).
		for _, broad := range []bool{false, true} {
			cb0 := NewBuilder("corrupt-0", int32(types.T_int64))
			cb1 := NewBuilder("corrupt-1", int32(types.T_int64))
			if broad {
				for i := 0; i < prefixDFMergeThreshold+4; i++ {
					term := fmt.Sprintf("k0_%02d", i)
					require.NoError(t, cb0.Add(term, 0, int64(100+i)))
					require.NoError(t, cb1.Add(term, 0, int64(200+i)))
				}
			}
			require.NoError(t, cb0.Add("ka_valid", 0, int64(1)))
			require.NoError(t, cb0.Add("kb_corrupt", 0, int64(2)))
			require.NoError(t, cb0.Add("kc_valid", 0, int64(3)))
			cseg0 := loadedSeg(t, cb0)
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
			cq, err := buildBooleanQuery("k*", ParserDefault)
			require.NoError(t, err)
			cGS := cIdx.newGlobalStats()
			var cHits []Result
			for _, s := range cIdx.segments {
				sh, err := s.SearchBoolean(cq, BM25, 100, nil, cGS)
				require.NoError(t, err)
				cHits = append(cHits, sh...)
			}
			if broad {
				require.Contains(t, cGS.prefixDFs, "k")
			} else {
				require.Empty(t, cGS.prefixDFs)
			}
			scoreByPk := make(map[int64]float32, len(cHits))
			for _, h := range cHits {
				scoreByPk[h.Pk.(int64)] = h.Score
			}
			require.NotContains(t, scoreByPk, int64(2))
			require.Contains(t, scoreByPk, int64(1))
			require.Contains(t, scoreByPk, int64(3))
			require.Contains(t, scoreByPk, int64(4))
			require.Contains(t, scoreByPk, int64(5))
			require.Equal(t, math.Float32bits(scoreByPk[1]), math.Float32bits(scoreByPk[3]),
				"broad=%v kc_valid after skipped corrupt entry must receive aligned global DF=2", broad)
			require.Equal(t, math.Float32bits(scoreByPk[1]), math.Float32bits(scoreByPk[5]))
			cIdx.Free()
		}
	})

	t.Run("narrow_short_prefix_skips_merge_and_matches_oracle", func(t *testing.T) {
		for _, mode := range []string{"clean_loaded", "dirty_loaded", "clean_inmem", "dirty_inmem"} {
			t.Run(mode, func(t *testing.T) {
				isLoaded := strings.HasSuffix(mode, "_loaded")
				isDirty := strings.HasPrefix(mode, "dirty_")
				const numSegs = 6
				segs := make([]*Segment, 0, numSegs)
				for si := 0; si < numSegs; si++ {
					b := NewBuilder("nar-"+strconv.Itoa(si), int32(types.T_int64))
					for ti := 0; ti < 3; ti++ {
						term := fmt.Sprintf("zeta%d", ti)
						pk := int64(si*10 + ti + 1)
						require.NoError(t, b.Add(term, 0, pk))
						if ti == 0 {
							// Shared PK superseded in later segment when dirty.
							require.NoError(t, b.Add(term, 1, int64(9000+ti)))
						}
					}
					require.NoError(t, b.Add("other", 0, int64(si*10+9)))
					var seg *Segment
					if isLoaded {
						seg = loadedSeg(t, b)
					} else {
						var err error
						seg, err = b.Finish()
						require.NoError(t, err)
					}
					seg.Recency = int64(si + 1)
					segs = append(segs, seg)
				}
				var tombstones map[any]int64
				if isDirty {
					tombstones = map[any]int64{int64(1): 100, int64(12): 100}
				}
				nIdx := NewIndex(segs, tombstones)
				defer nIdx.Free()
				nq, err := buildBooleanQuery("zeta*", ParserDefault)
				require.NoError(t, err)

				// Narrow short prefix must stay on dfBytes and never trigger S-way merge.
				nGS := nIdx.newGlobalStats()
				for _, s := range nIdx.segments {
					_, err := s.SearchBoolean(nq, BM25, 50, nil, nGS)
					require.NoError(t, err)
				}
				require.Empty(t, nGS.prefixDFs, "narrow short prefix must not allocate prefixDFs")
				require.Len(t, nGS.dfCache, 3)

				// Reference oracle via direct sumLiveDF.
				refGS := nIdx.newGlobalStats()
				wantByPk := make(map[int64]float32)
				for si, seg := range nIdx.segments {
					best := make(map[int64]float32)
					var docs [BlockSize]int64
					var tfs [BlockSize]uint8
					require.NoError(t, seg.forEachPrefixSourceUntil("zeta", nil, func(term []byte, src termSource) {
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
					}))
					for ord, sc := range best {
						if nIdx.isLive(si, ord) {
							wantByPk[seg.pk(ord).(int64)] = sc
						}
					}
				}

				for _, threads := range []int{1, 4} {
					nIdx.threadsSearch = threads
					got, err := nIdx.SearchBoolean(nq, BM25, 50, nil)
					require.NoError(t, err)
					require.Len(t, got, len(wantByPk))
					for _, h := range got {
						require.Equal(t, math.Float32bits(wantByPk[h.Pk.(int64)]), math.Float32bits(h.Score))
					}
				}
			})
		}
	})

	t.Run("threshold_boundary_asymmetric_and_short_then_long_parity", func(t *testing.T) {
		// seg0 has 3 short terms (< threshold), seg1 has threshold+5 short terms (triggers merge),
		// seg2 has 2 short terms + 1 long term (> maxTermBytes), seg3 is in-memory dirty.
		b0 := NewBuilder("asym-0", int32(types.T_int64))
		for i := 0; i < 3; i++ {
			require.NoError(t, b0.Add(fmt.Sprintf("th_%02d", i), 0, int64(i+1)))
		}
		b1 := NewBuilder("asym-1", int32(types.T_int64))
		for i := 0; i < prefixDFMergeThreshold+5; i++ {
			require.NoError(t, b1.Add(fmt.Sprintf("th_%02d", i), 0, int64(100+i)))
		}
		longTerm := "th_" + strings.Repeat("z", maxTermBytes+10)
		b2 := NewBuilder("asym-2", int32(types.T_int64))
		require.NoError(t, b2.Add("th_00", 0, int64(200)))
		require.NoError(t, b2.Add("th_01", 0, int64(201)))
		require.NoError(t, b2.Add(longTerm, 0, int64(202)))
		b3 := NewBuilder("asym-3", int32(types.T_int64))
		require.NoError(t, b3.Add("th_00", 0, int64(300)))
		require.NoError(t, b3.Add(longTerm, 0, int64(301)))

		s0 := loadedSeg(t, b0)
		s1 := loadedSeg(t, b1)
		s2 := loadedSeg(t, b2)
		s3, err := b3.Finish()
		require.NoError(t, err)
		s0.Recency, s1.Recency, s2.Recency, s3.Recency = 1, 2, 3, 4
		aIdx := NewIndex([]*Segment{s0, s1, s2, s3}, map[any]int64{int64(100): 10, int64(300): 10})
		defer aIdx.Free()
		aq, err := buildBooleanQuery("th_*", ParserJSONValue)
		require.NoError(t, err)

		refGS := aIdx.newGlobalStats()
		wantByPk := make(map[int64]float32)
		for si, seg := range aIdx.segments {
			best := make(map[int64]float32)
			var docs [BlockSize]int64
			var tfs [BlockSize]uint8
			require.NoError(t, seg.forEachPrefixSourceUntil("th_", nil, func(term []byte, src termSource) {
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
			}))
			for ord, sc := range best {
				if aIdx.isLive(si, ord) {
					wantByPk[seg.pk(ord).(int64)] = sc
				}
			}
		}

		for _, threads := range []int{1, 4} {
			aIdx.threadsSearch = threads
			got, err := aIdx.SearchBoolean(aq, BM25, 100, nil)
			require.NoError(t, err)
			require.Len(t, got, len(wantByPk))
			for _, h := range got {
				require.Equal(t, math.Float32bits(wantByPk[h.Pk.(int64)]), math.Float32bits(h.Score))
			}
		}

		// Also verify skewed segments upgrade a partial startKey merge to full-prefix merge:
		// seg0 triggers partial merge at a late startKey ("sk_82"); seg1/seg2 have long and
		// >threshold short terms strictly before "sk_82".
		skLong := "sk_05_" + strings.Repeat("w", maxTermBytes+20)
		skb0 := NewBuilder("sk-0", int32(types.T_int64))
		for i := 50; i < 50+prefixDFMergeThreshold+3; i++ {
			require.NoError(t, skb0.Add(fmt.Sprintf("sk_%02d", i), 0, int64(1000+i)))
		}
		skb1 := NewBuilder("sk-1", int32(types.T_int64))
		for i := 0; i < prefixDFMergeThreshold+4; i++ {
			require.NoError(t, skb1.Add(fmt.Sprintf("sk_%02d", i), 0, int64(2000+i)))
		}
		require.NoError(t, skb1.Add(skLong, 0, int64(2500)))
		require.NoError(t, skb1.Add(fmt.Sprintf("sk_%02d", 50+prefixDFMergeThreshold), 0, int64(2501)))
		skb2 := NewBuilder("sk-2", int32(types.T_int64))
		require.NoError(t, skb2.Add(skLong, 0, int64(3500)))
		require.NoError(t, skb2.Add("sk_00", 0, int64(3501)))
		sks0 := loadedSeg(t, skb0)
		sks1 := loadedSeg(t, skb1)
		sks2, err := skb2.Finish()
		require.NoError(t, err)
		skIdx := NewIndex([]*Segment{sks0, sks1, sks2}, nil)
		defer skIdx.Free()
		skQ, err := buildBooleanQuery("sk_*", ParserJSONValue)
		require.NoError(t, err)

		// Serial scan starting at seg0 first creates partial merge at startKey="sk_82",
		// then seg1 upgrades it to full-prefix startKey="sk_" without caching skLong in dfCache.
		skGS := skIdx.newGlobalStats()
		_, err = sks0.SearchBoolean(skQ, BM25, 100, nil, skGS)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("sk_%02d", 50+prefixDFMergeThreshold), skGS.prefixDFs["sk_"].startKey)
		_, err = sks1.SearchBoolean(skQ, BM25, 100, nil, skGS)
		require.NoError(t, err)
		require.Equal(t, "sk_", skGS.prefixDFs["sk_"].startKey)
		_, err = sks2.SearchBoolean(skQ, BM25, 100, nil, skGS)
		require.NoError(t, err)
		for k := range skGS.dfCache {
			require.LessOrEqual(t, len(k), maxTermBytes)
		}

		// Verify countPrefixEntriesBefore directly on loaded (with corrupt entry) and in-memory segments.
		nLoaded, err := sks1.countPrefixEntriesBefore("sk_", "sk_05", []byte("sk_10"))
		require.NoError(t, err)
		require.Equal(t, 6, nLoaded) // sk_05, sk_05_www..., sk_06, sk_07, sk_08, sk_09
		nInMem, err := sks2.countPrefixEntriesBefore("sk_", "sk_00", []byte("sk_10"))
		require.NoError(t, err)
		require.Equal(t, 2, nInMem) // sk_00, sk_05_www...

		// Bit-identical serial & parallel parity vs sumLiveDF oracle.
		skRefGS := skIdx.newGlobalStats()
		skWant := make(map[int64]float32)
		for _, seg := range skIdx.segments {
			best := make(map[int64]float32)
			var docs [BlockSize]int64
			var tfs [BlockSize]uint8
			require.NoError(t, seg.forEachPrefixSourceUntil("sk_", nil, func(term []byte, src termSource) {
				df, ok := skRefGS.sumLiveDF(string(term), nil)
				require.True(t, ok)
				idf2 := idfSquared(skRefGS.n, df)
				src.eachBlock(docs[:], tfs[:], func(d []int64, f []uint8) bool {
					for i, ord := range d {
						sc := seg.scoreTerm(BM25, float64(f[i]), idf2, ord, skRefGS.avgdl(seg))
						if cur, seen := best[ord]; !seen || sc > cur {
							best[ord] = sc
						}
					}
					return true
				})
			}))
			for ord, sc := range best {
				skWant[seg.pk(ord).(int64)] = sc
			}
		}
		for _, threads := range []int{1, 4} {
			skIdx.threadsSearch = threads
			got, err := skIdx.SearchBoolean(skQ, BM25, 200, nil)
			require.NoError(t, err)
			require.Len(t, got, len(skWant))
			for _, h := range got {
				require.Equal(t, math.Float32bits(skWant[h.Pk.(int64)]), math.Float32bits(h.Score))
			}
		}

		// Pure in-memory index keeps short terms on O(1) dfCache and narrow long terms
		// on zero-copy longInMemDFCache, switching to S-way merge when the bounded cap fills.
		imLong := "im_" + strings.Repeat("v", maxTermBytes+8)
		var imSegs []*Segment
		for si := 0; si < 4; si++ {
			b := NewBuilder("im-"+strconv.Itoa(si), int32(types.T_int64))
			for i := 0; i < prefixDFMergeThreshold+4; i++ {
				require.NoError(t, b.Add(fmt.Sprintf("ims_%02d", i), 0, int64(si*100+i+1)))
			}
			require.NoError(t, b.Add(imLong, 0, int64(si*100+99)))
			seg, err := b.Finish()
			require.NoError(t, err)
			imSegs = append(imSegs, seg)
		}
		imIdx := NewIndex(imSegs, nil)
		defer imIdx.Free()
		imShortQ, err := buildBooleanQuery("ims_*", ParserDefault)
		require.NoError(t, err)
		imShortGS := imIdx.newGlobalStats()
		for _, seg := range imIdx.segments {
			_, err := seg.SearchBoolean(imShortQ, BM25, 20, nil, imShortGS)
			require.NoError(t, err)
		}
		require.Empty(t, imShortGS.prefixDFs, "pure in-memory short prefix must stay on O(1) map lookups")
		imLongQ, err := buildBooleanQuery("im_*", ParserJSONValue)
		require.NoError(t, err)
		imLongGS := imIdx.newGlobalStats()
		_, err = imIdx.segments[0].SearchBoolean(imLongQ, BM25, 20, nil, imLongGS)
		require.NoError(t, err)
		require.Empty(t, imLongGS.dfCache)
		require.Len(t, imLongGS.longInMemDFCache, 1)
		savedImIdx := imLongGS.idx
		imLongGS.idx = nil
		for _, seg := range imIdx.segments[1:] {
			_, err := seg.SearchBoolean(imLongQ, BM25, 20, nil, imLongGS)
			require.NoError(t, err)
		}
		imLongGS.idx = savedImIdx

		// When the bounded long-term cache cap is reached, pure in-memory scans switch
		// to full-prefix S-way merge and evict covered in-memory headers.
		imFullGS := imIdx.newGlobalStats()
		imFullGS.longDFEntries.Store(maxLongPrefixDFCacheEntries)
		imFullGS.longInMemDFCache = map[string]int{imLong: 4}
		for _, seg := range imIdx.segments {
			_, err := seg.SearchBoolean(imLongQ, BM25, 20, nil, imFullGS)
			require.NoError(t, err)
		}
		require.Contains(t, imFullGS.prefixDFs, "im_")
		require.Equal(t, "im_", imFullGS.prefixDFs["im_"].startKey)
		require.Empty(t, imFullGS.longInMemDFCache)

		// Also verify short-then-long prefix keeps the long term out of dfCache and
		// memoizes it via bounded longDFCache with zero cross-segment rescans.
		slIdx := NewIndex([]*Segment{loadedSeg(t, func() *Builder {
			b := NewBuilder("sl-0", int32(types.T_int64))
			require.NoError(t, b.Add("sl_a", 0, int64(1)))
			require.NoError(t, b.Add("sl_b", 0, int64(2)))
			require.NoError(t, b.Add("sl_"+strings.Repeat("L", maxTermBytes+5), 0, int64(3)))
			return b
		}()), loadedSeg(t, func() *Builder {
			b := NewBuilder("sl-1", int32(types.T_int64))
			require.NoError(t, b.Add("sl_a", 0, int64(4)))
			require.NoError(t, b.Add("sl_"+strings.Repeat("L", maxTermBytes+5), 0, int64(5)))
			return b
		}())}, nil)
		defer slIdx.Free()
		slQ, err := buildBooleanQuery("sl_*", ParserJSONValue)
		require.NoError(t, err)
		slGS := slIdx.newGlobalStats()
		_, err = slIdx.segments[0].SearchBoolean(slQ, BM25, 10, nil, slGS)
		require.NoError(t, err)
		require.Len(t, slGS.longDFCache, 1)
		savedSLIdx := slGS.idx
		slGS.idx = nil
		_, err = slIdx.segments[1].SearchBoolean(slQ, BM25, 10, nil, slGS)
		require.NoError(t, err)
		slGS.idx = savedSLIdx
		for k := range slGS.dfCache {
			require.LessOrEqual(t, len(k), maxTermBytes)
		}
	})

	t.Run("skewed_partial_merge_singleton_long_and_cap_upgrade", func(t *testing.T) {
		// Regression test for R4 F1: seg0 creates a partial merge at "pz32"; seg1..7 hold
		// a lone shared long term strictly before "pz32" (both all-loaded and 1-loaded+7-in-mem).
		// Narrow singleton long terms must stay memoized (zero S-1 rescans, zero redundant
		// FSTIterator); once longDFEntries reaches cap or a segment hits longPrefixDFMergeThreshold,
		// the current term on the ready-partial branch must upgrade immediately to startKey="p".
		long4k := "pa" + strings.Repeat("x", 4094)
		for _, inMemOthers := range []bool{false, true} {
			mode := "all_loaded"
			if inMemOthers {
				mode = "mixed_loaded_inmem"
			}
			t.Run(mode, func(t *testing.T) {
				b0 := NewBuilder("skew-0", int32(types.T_int64))
				for i := 0; i < prefixDFMergeThreshold+3; i++ {
					require.NoError(t, b0.Add(fmt.Sprintf("pz%02d", i), 0, int64(100+i)))
				}
				segs := []*Segment{loadedSeg(t, b0)}
				for si := 1; si < 8; si++ {
					bi := NewBuilder("skew-"+strconv.Itoa(si), int32(types.T_int64))
					require.NoError(t, bi.Add(long4k, 0, int64(si*1000+1)))
					if inMemOthers {
						seg, err := bi.Finish()
						require.NoError(t, err)
						segs = append(segs, seg)
					} else {
						segs = append(segs, loadedSeg(t, bi))
					}
				}
				sIdx := NewIndex(segs, nil)
				defer sIdx.Free()
				sq, err := buildBooleanQuery("p*", ParserJSONValue)
				require.NoError(t, err)

				// 1. Narrow singleton path: seg0 builds partial "pz32", seg1 computes DF once,
				// and detaching gs.idx proves seg2..7 do ZERO cross-segment scans.
				sGS := sIdx.newGlobalStats()
				_, err = segs[0].SearchBoolean(sq, BM25, 20, nil, sGS)
				require.NoError(t, err)
				require.Equal(t, fmt.Sprintf("pz%02d", prefixDFMergeThreshold), sGS.prefixDFs["p"].startKey)
				hits1, err := segs[1].SearchBoolean(sq, BM25, 20, nil, sGS)
				require.NoError(t, err)
				require.Len(t, hits1, 1)
				if inMemOthers {
					require.Len(t, sGS.longInMemDFCache, 1)
					require.Empty(t, sGS.longDFCache)
				} else {
					require.Len(t, sGS.longDFCache, 1)
					require.Empty(t, sGS.longInMemDFCache)
				}
				for k := range sGS.dfCache {
					require.LessOrEqual(t, len(k), maxTermBytes)
				}
				savedIdx := sGS.idx
				sGS.idx = nil
				for _, seg := range segs[2:] {
					h, err := seg.SearchBoolean(sq, BM25, 20, nil, sGS)
					require.NoError(t, err)
					require.Len(t, h, 1)
					require.Equal(t, math.Float32bits(hits1[0].Score), math.Float32bits(h[0].Score))
				}
				sGS.idx = savedIdx

				// 2. Cap-full path on ready-partial branch: when longDFEntries is already at cap,
				// seg1's singleton long term at entryIdx=0 MUST immediately upgrade startKey to "p".
				upGS := sIdx.newGlobalStats()
				_, err = segs[0].SearchBoolean(sq, BM25, 20, nil, upGS)
				require.NoError(t, err)
				require.Equal(t, fmt.Sprintf("pz%02d", prefixDFMergeThreshold), upGS.prefixDFs["p"].startKey)
				upGS.longDFEntries.Store(maxLongPrefixDFCacheEntries)
				upHits1, err := segs[1].SearchBoolean(sq, BM25, 20, nil, upGS)
				require.NoError(t, err)
				require.Equal(t, "p", upGS.prefixDFs["p"].startKey, "singleton long term on full cache must upgrade immediately")
				require.Equal(t, math.Float32bits(hits1[0].Score), math.Float32bits(upHits1[0].Score))
				savedUp := upGS.idx
				upGS.idx = nil
				for _, seg := range segs[2:] {
					h, err := seg.SearchBoolean(sq, BM25, 20, nil, upGS)
					require.NoError(t, err)
					require.Equal(t, math.Float32bits(hits1[0].Score), math.Float32bits(h[0].Score))
				}
				upGS.idx = savedUp

				// 3. Serial and parallel bit-identical parity against sumLiveDF oracle.
				refGS := sIdx.newGlobalStats()
				wantByPk := make(map[int64]float32)
				for _, seg := range sIdx.segments {
					best := make(map[int64]float32)
					var docs [BlockSize]int64
					var tfs [BlockSize]uint8
					require.NoError(t, seg.forEachPrefixSourceUntil("p", nil, func(term []byte, src termSource) {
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
					}))
					for ord, sc := range best {
						wantByPk[seg.pk(ord).(int64)] = sc
					}
				}
				for _, threads := range []int{1, 4} {
					sIdx.threadsSearch = threads
					got, err := sIdx.SearchBoolean(sq, BM25, 100, nil)
					require.NoError(t, err)
					require.Len(t, got, len(wantByPk))
					for _, h := range got {
						require.Equal(t, math.Float32bits(wantByPk[h.Pk.(int64)]), math.Float32bits(h.Score))
					}
				}
			})
		}

		// 4. Cross-boundary sharing between loaded (longDFCache digest) and in-memory (longInMemDFCache)
		// in both visit orders: zero duplicate cross-segment walks.
		cb0 := NewBuilder("cb-loaded", int32(types.T_int64))
		require.NoError(t, cb0.Add(long4k, 0, int64(1)))
		cb1 := NewBuilder("cb-inmem", int32(types.T_int64))
		require.NoError(t, cb1.Add(long4k, 0, int64(2)))
		cLoaded := loadedSeg(t, cb0)
		cInMem, err := cb1.Finish()
		require.NoError(t, err)
		cbIdx := NewIndex([]*Segment{cLoaded, cInMem}, nil)
		defer cbIdx.Free()
		cbQ, err := buildBooleanQuery("p*", ParserJSONValue)
		require.NoError(t, err)

		for _, loadedFirst := range []bool{true, false} {
			cbGS := cbIdx.newGlobalStats()
			first, second := cLoaded, cInMem
			if !loadedFirst {
				first, second = cInMem, cLoaded
			}
			h1, err := first.SearchBoolean(cbQ, BM25, 10, nil, cbGS)
			require.NoError(t, err)
			require.Len(t, h1, 1)
			saved := cbGS.idx
			cbGS.idx = nil
			h2, err := second.SearchBoolean(cbQ, BM25, 10, nil, cbGS)
			cbGS.idx = saved
			require.NoError(t, err)
			require.Len(t, h2, 1)
			require.Equal(t, math.Float32bits(h1[0].Score), math.Float32bits(h2[0].Score))
		}

		// 5. Skewed long-term threshold upgrade: seg0 builds partial "pz32", seg1 has
		// longPrefixDFMergeThreshold+4 long terms strictly before "pz32" -> upgrades to "p".
		tb0 := NewBuilder("lth-0", int32(types.T_int64))
		for i := 0; i < prefixDFMergeThreshold+3; i++ {
			require.NoError(t, tb0.Add(fmt.Sprintf("pz%02d", i), 0, int64(100+i)))
		}
		tb1 := NewBuilder("lth-1", int32(types.T_int64))
		lp := "pa" + strings.Repeat("m", maxTermBytes)
		for i := 0; i < longPrefixDFMergeThreshold+4; i++ {
			require.NoError(t, tb1.Add(fmt.Sprintf("%s%04d", lp, i), 0, int64(1000+i)))
		}
		tb2 := NewBuilder("lth-2", int32(types.T_int64))
		require.NoError(t, tb2.Add(fmt.Sprintf("%s%04d", lp, 0), 0, int64(2000)))
		ltIdx := NewIndex([]*Segment{loadedSeg(t, tb0), loadedSeg(t, tb1), loadedSeg(t, tb2)}, nil)
		defer ltIdx.Free()
		ltQ, err := buildBooleanQuery("p*", ParserJSONValue)
		require.NoError(t, err)
		ltGS := ltIdx.newGlobalStats()
		_, err = ltIdx.segments[0].SearchBoolean(ltQ, BM25, 20, nil, ltGS)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("pz%02d", prefixDFMergeThreshold), ltGS.prefixDFs["p"].startKey)
		_, err = ltIdx.segments[1].SearchBoolean(ltQ, BM25, 20, nil, ltGS)
		require.NoError(t, err)
		require.Equal(t, "p", ltGS.prefixDFs["p"].startKey)
		savedLT := ltGS.idx
		ltGS.idx = nil
		_, err = ltIdx.segments[2].SearchBoolean(ltQ, BM25, 20, nil, ltGS)
		ltGS.idx = savedLT
		require.NoError(t, err)
	})

	t.Run("single_segment_dirty_skips_prefix_cache_and_tracks_trace", func(t *testing.T) {
		for _, loaded := range []bool{true, false} {
			b := NewBuilder("one-dirty", int32(types.T_int64))
			require.NoError(t, b.Add("dshort1", 0, int64(1)))
			require.NoError(t, b.Add("dshort1", 0, int64(2)))
			require.NoError(t, b.Add(strings.Repeat("d", 4096), 1, int64(2)))
			require.NoError(t, b.Add("other", 0, int64(3)))
			var seg *Segment
			if loaded {
				seg = loadedSeg(t, b)
			} else {
				var err error
				seg, err = b.Finish()
				require.NoError(t, err)
			}
			seg.Recency = 1
			oneIdx := NewIndex([]*Segment{seg}, map[any]int64{int64(1): 5})
			defer oneIdx.Free()
			require.NotNil(t, oneIdx.liveOrd[0])
			q, err := buildBooleanQuery("d*", ParserJSONValue)
			require.NoError(t, err)

			// Oracle score for pk=2 under live globalN=2, live df(dshort1)=1, live df(d...)=1.
			gs := oneIdx.newGlobalStats()
			hits, err := seg.SearchBoolean(q, BM25, 10, nil, gs)
			require.NoError(t, err)
			require.Empty(t, gs.dfCache)
			require.Nil(t, gs.prefixDFs)
			var gotLive []Result
			for _, h := range hits {
				if h.Pk.(int64) == 2 {
					gotLive = append(gotLive, h)
				}
			}
			require.Len(t, gotLive, 1)
			oneIdx.startTrace(vectorindex.RuntimeConfig{Limit: 10}, 10)
			idxHits, err := oneIdx.SearchBoolean(q, BM25, 10, nil)
			require.NoError(t, err)
			require.Equal(t, gotLive, idxHits)
			if loaded {
				// Live DF pass + scoring pass both decode postings on dirty loaded segment.
				require.GreaterOrEqual(t, oneIdx.trace.docs.Load(), int64(6))
			}

			// Cancellation on single dirty segment must return errStreamStopped.
			cancelGS := oneIdx.newGlobalStats()
			var calls atomic.Int32
			cancelGS.stop = func() bool { return calls.Add(1) >= 2 }
			_, err = seg.SearchBoolean(q, BM25, 10, nil, cancelGS)
			require.ErrorIs(t, err, errStreamStopped)
		}
	})

	t.Run("pooled_prefix_iter_reuses_short_and_drops_oversized", func(t *testing.T) {
		b := NewBuilder("pool-iter", int32(types.T_int64))
		require.NoError(t, b.Add("aa1", 0, int64(1)))
		require.NoError(t, b.Add("aa2", 0, int64(2)))
		require.NoError(t, b.Add("ab1", 0, int64(3)))
		// Lexicographically right after "ab*" sits a huge key (> maxPooledPrefixIterKeyBytes).
		require.NoError(t, b.Add("ac"+strings.Repeat("x", 4096), 0, int64(4)))
		seg := loadedSeg(t, b)
		defer seg.Free()

		// Short scan with short successor ("ab1") pools cleanly and yields exact terms on repeated scans.
		var got []string
		require.NoError(t, seg.forEachPrefixSourceUntil("aa", nil, func(term []byte, _ termSource) {
			got = append(got, string(term))
		}))
		require.Equal(t, []string{"aa1", "aa2"}, got)
		got = got[:0]
		require.NoError(t, seg.forEachPrefixSourceUntil("aa", nil, func(term []byte, _ termSource) {
			got = append(got, string(term))
		}))
		require.Equal(t, []string{"aa1", "aa2"}, got)

		// Scanning "ab" overshoots onto "ac"+4096*'x' on ErrIteratorDone -> must NOT put oversized iter into pool.
		got = got[:0]
		require.NoError(t, seg.forEachPrefixSourceUntil("ab", nil, func(term []byte, _ termSource) {
			got = append(got, string(term))
		}))
		require.Equal(t, []string{"ab1"}, got)
		if v := seg.dict.prefixIters.Get(); v != nil {
			p := v.(*pooledPrefixIter)
			if p.it != nil {
				cur, _ := p.it.Current()
				require.LessOrEqual(t, cap(cur), maxPooledPrefixIterKeyBytes)
			}
		}
	})

	t.Run("prefix_df_vec_inline_and_chunk_boundaries", func(t *testing.T) {
		var v prefixDFVec
		const total = prefixDFInlineCap + prefixDFChunkSize + 5
		for i := 0; i < total; i++ {
			v.append(uint32(i + 1))
		}
		require.Equal(t, total, v.len())
		for _, idx := range []int{
			0,
			prefixDFInlineCap - 1,
			prefixDFInlineCap,
			prefixDFInlineCap + 1,
			prefixDFInlineCap + prefixDFChunkSize - 1,
			prefixDFInlineCap + prefixDFChunkSize,
			total - 1,
		} {
			require.Equal(t, uint32(idx+1), v.at(idx))
		}

		// resolveFrom must resolve partial tails across inline and chunk boundaries
		// without mutating entries before from, and reject uint32 overflows.
		for _, from := range []int{0, 5, prefixDFInlineCap, prefixDFInlineCap + 1, prefixDFInlineCap + prefixDFChunkSize, total} {
			var rv prefixDFVec
			globalDF := make([]int64, total)
			for i := 0; i < total; i++ {
				if i < from {
					rv.append(uint32(900_000 + i))
				} else {
					rv.append(uint32(i))
				}
				globalDF[i] = int64(i*3 + 7)
			}
			require.True(t, rv.resolveFrom(from, globalDF))
			for i := 0; i < total; i++ {
				if i < from {
					require.Equal(t, uint32(900_000+i), rv.at(i))
				} else {
					require.Equal(t, uint32(i*3+7), rv.at(i))
				}
			}
		}
		var ov prefixDFVec
		ov.append(0)
		require.False(t, ov.resolveFrom(0, []int64{math.MaxUint32 + 1}))
		var ovChunk prefixDFVec
		for i := 0; i <= prefixDFInlineCap; i++ {
			ovChunk.append(0)
		}
		require.False(t, ovChunk.resolveFrom(prefixDFInlineCap, []int64{math.MaxUint32 + 1}))
	})

	t.Run("sequential_large_key_peak_memory_and_parity", func(t *testing.T) {
		// Regression test for R5 F1: >=16 loaded segments with >=64 KiB keys and
		// >128 expanded terms must precompute global DFs using at most ONE reused
		// FSTIterator at a time instead of holding S simultaneous iterators.
		const (
			numLoadedSegs = 16
			numTerms      = 132 // > 128 expanded terms
			keyLen        = 64 << 10
		)
		basePrefix := "p" + strings.Repeat("k", keyLen-8) // + 7-digit suffix = 65536 bytes
		sharedTerms := make([]string, numTerms)
		for i := range sharedTerms {
			sharedTerms[i] = fmt.Sprintf("%s%07d", basePrefix, i)
		}
		// Build 2 real serialized 64 KiB FST templates (even/odd parity-unique terms +
		// 132 shared terms) and deserialize 16 independent loaded Segments with distinct
		// PKs written into each segment's own docmap buffer, plus 1 in-memory segment
		// and a tombstone on seg 0 so clean (termDFAt), dirty (liveLoadedDFAt), and
		// in-memory paths are all exercised without 16x redundant FST build cost under -race.
		blobs := make([][]byte, 2)
		for ti := range blobs {
			b := NewBuilder("seq-tpl-"+strconv.Itoa(ti), int32(types.T_int64))
			for i, term := range sharedTerms {
				if err := b.Add(term, 0, int64(i+1)); err != nil {
					t.Fatal(err)
				}
			}
			uniq := fmt.Sprintf("%su%06d", basePrefix, ti)
			require.NoError(t, b.Add(uniq, 0, int64(900)))
			rawSeg, err := b.Finish()
			require.NoError(t, err)
			blob, err := rawSeg.Serialize()
			rawSeg.Free()
			require.NoError(t, err)
			blobs[ti] = blob
		}
		rewriteInt64PKs := func(seg *Segment, basePK int64) {
			for ord := int64(0); ord < seg.N; ord++ {
				off := int(seg.pkOffsets[ord])
				l := int(binary.LittleEndian.Uint32(seg.pkRaw[off:]))
				enc, err := encodePk(seg.PkType, basePK+ord+1)
				require.NoError(t, err)
				require.Equal(t, l, len(enc))
				copy(seg.pkRaw[off+4:off+4+l], enc)
			}
		}

		segs := make([]*Segment, 0, numLoadedSegs+1)
		tombstones := make(map[any]int64)
		for si := 0; si < numLoadedSegs; si++ {
			loaded, err := Deserialize("seq-mem-"+strconv.Itoa(si), bytes.NewReader(blobs[si%len(blobs)]))
			require.NoError(t, err)
			rewriteInt64PKs(loaded, int64(si*1000))
			loaded.Recency = int64(si + 1)
			segs = append(segs, loaded)
		}
		// Mark seg 0's first doc dead so seg 0 is dirty while segs 1..15 remain clean.
		tombstones[int64(1)] = int64(numLoadedSegs + 10)
		// Add one in-memory segment sharing the first 5 long terms.
		imB := NewBuilder("seq-inmem", int32(types.T_int64))
		for i := 0; i < 5; i++ {
			require.NoError(t, imB.Add(sharedTerms[i], 0, int64(90000+i)))
		}
		imSeg, err := imB.Finish()
		require.NoError(t, err)
		imSeg.Recency = int64(numLoadedSegs + 1)
		segs = append(segs, imSeg)

		memIdx := NewIndex(segs, tombstones)
		defer memIdx.Free()
		require.NotNil(t, memIdx.liveOrd[0])
		require.Nil(t, memIdx.liveOrd[1])
		q, err := buildBooleanQuery("p*", ParserJSONValue)
		require.NoError(t, err)

		// 1. Deterministic allocation check on computePrefixDFs directly:
		// 16 simultaneous 64 KiB FSTIterators allocate >250 MiB; 1 reused iterator
		// allocates ~16-24 MiB total across all 16 segments.
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		probeGS := memIdx.newGlobalStats()
		gotSegs, gotDFs, ok, err := probeGS.computePrefixDFs("p", "p", keyLen, nil)
		require.NoError(t, err)
		require.True(t, ok)
		require.Len(t, gotSegs, len(segs))
		runtime.ReadMemStats(&after)
		allocDeltaMiB := float64(after.TotalAlloc-before.TotalAlloc) / (1 << 20)
		t.Logf("16x64KiB computePrefixDFs TotalAlloc delta: %.1f MiB", allocDeltaMiB)
		require.Less(t, allocDeltaMiB, 96.0,
			"16x64KiB computePrefixDFs must reuse 1 FSTIterator (~20 MiB), not open 16 simultaneously (>250 MiB); got %.1f MiB",
			allocDeltaMiB)

		// Verify exact DF values for every entry across all 16 loaded + 1 in-mem segments
		// against exact closed-form live counts, plus sumLiveDF spot checks.
		require.Len(t, gotDFs, len(segs))
		for si := 0; si < numLoadedSegs; si++ {
			require.Equal(t, numTerms+1, gotDFs[si].len())
			for pos := 0; pos < numTerms; pos++ {
				want := uint32(numLoadedSegs)
				if pos >= 1 && pos < 5 {
					want = uint32(numLoadedSegs + 1) // 16 loaded + 1 in-mem
				}
				// pos == 0: 15 live loaded (seg 0 pk=1 tombstoned) + 1 in-mem = 16.
				// pos >= 5: 16 live loaded + 0 in-mem = 16.
				require.Equal(t, want, gotDFs[si].at(pos), "seg=%d pos=%d", si, pos)
			}
			// parity-unique term sorts after sharedTerms ('u' > '0'..'9'): df = 8.
			require.Equal(t, uint32(numLoadedSegs/2), gotDFs[si].at(numTerms), "seg=%d uniq", si)
		}
		require.Equal(t, 5, gotDFs[numLoadedSegs].len())
		require.Equal(t, uint32(numLoadedSegs), gotDFs[numLoadedSegs].at(0))
		for pos := 1; pos < 5; pos++ {
			require.Equal(t, uint32(numLoadedSegs+1), gotDFs[numLoadedSegs].at(pos))
		}
		for _, tc := range []struct {
			term string
			want int
		}{
			{sharedTerms[0], numLoadedSegs},
			{sharedTerms[1], numLoadedSegs + 1},
			{sharedTerms[5], numLoadedSegs},
			{fmt.Sprintf("%su%06d", basePrefix, 0), numLoadedSegs / 2},
			{fmt.Sprintf("%su%06d", basePrefix, 1), numLoadedSegs / 2},
		} {
			gotOracle, ok := probeGS.sumLiveDF(tc.term, nil)
			require.True(t, ok)
			require.Equal(t, tc.want, gotOracle)
		}

		// 2. End-to-end SearchBoolean peak HeapAlloc check + serial/parallel bit-identical parity.
		runtime.GC()
		runtime.ReadMemStats(&before)
		var peakHeap atomic.Uint64
		peakHeap.Store(before.HeapAlloc)
		stopSample := make(chan struct{})
		doneSample := make(chan struct{})
		go func() {
			defer close(doneSample)
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			var ms runtime.MemStats
			for {
				select {
				case <-stopSample:
					return
				case <-ticker.C:
					runtime.ReadMemStats(&ms)
					for {
						cur := peakHeap.Load()
						if ms.HeapAlloc <= cur || peakHeap.CompareAndSwap(cur, ms.HeapAlloc) {
							break
						}
					}
				}
			}
		}()
		memIdx.threadsSearch = 1
		serialHits, err := memIdx.SearchBoolean(q, BM25, 50, nil)
		close(stopSample)
		<-doneSample
		require.NoError(t, err)
		require.NotEmpty(t, serialHits)
		peakDeltaMiB := float64(peakHeap.Load()-min(peakHeap.Load(), before.HeapAlloc)) / (1 << 20)
		t.Logf("16x64KiB SearchBoolean peak HeapAlloc delta: %.1f MiB", peakDeltaMiB)
		require.Less(t, peakDeltaMiB, 180.0,
			"16x64KiB SearchBoolean peak HeapAlloc delta must stay bounded (O(1) iterators); got %.1f MiB",
			peakDeltaMiB)

		// Compare serial and parallel SearchBoolean against single-segment sumLiveDF oracle.
		memIdx.threadsSearch = 4
		parallelHits, err := memIdx.SearchBoolean(q, BM25, 50, nil)
		require.NoError(t, err)
		require.Equal(t, serialHits, parallelHits)

		// Detaching gs.idx after seg0 triggers full-prefix sequential merge (via cap)
		// proves segs 1..16 reuse precomputed prefixDFs with zero cross-segment rescans.
		gs := memIdx.newGlobalStats()
		gs.longDFEntries.Store(maxLongPrefixDFCacheEntries)
		_, err = segs[0].SearchBoolean(q, BM25, 50, nil, gs)
		require.NoError(t, err)
		require.Contains(t, gs.prefixDFs, "p")
		require.Equal(t, "p", gs.prefixDFs["p"].startKey)
		savedIdx := gs.idx
		gs.idx = nil
		for _, seg := range segs[1:] {
			_, err := seg.SearchBoolean(q, BM25, 50, nil, gs)
			require.NoError(t, err)
		}
		gs.idx = savedIdx
	})

	t.Run("sequential_dynamic_fallback_open_and_mid_merge_parity", func(t *testing.T) {
		longBody := strings.Repeat("L", 32<<10)
		checkOracle := func(t *testing.T, testIdx *Index, prefix string, q BoolQuery) {
			t.Helper()
			refGS := testIdx.newGlobalStats()
			wantByPk := make(map[int64]float32)
			for si, seg := range testIdx.segments {
				best := make(map[int64]float32)
				var docs [BlockSize]int64
				var tfs [BlockSize]uint8
				require.NoError(t, seg.forEachPrefixSourceUntil(prefix, nil, func(term []byte, src termSource) {
					df, ok := refGS.sumLiveDF(string(term), nil)
					require.True(t, ok)
					idf2 := idfSquared(refGS.n, df)
					src.eachBlock(docs[:], tfs[:], func(d []int64, f []uint8) bool {
						for i, ord := range d {
							if !testIdx.isLive(si, ord) {
								continue
							}
							sc := seg.scoreTerm(BM25, float64(f[i]), idf2, ord, refGS.avgdl(seg))
							if cur, seen := best[ord]; !seen || sc > cur {
								best[ord] = sc
							}
						}
						return true
					})
				}))
				for ord, sc := range best {
					wantByPk[seg.pk(ord).(int64)] = sc
				}
			}
			for _, threads := range []int{1, 4} {
				testIdx.threadsSearch = threads
				got, err := testIdx.SearchBoolean(q, BM25, len(wantByPk)+10, nil)
				require.NoError(t, err)
				require.Len(t, got, len(wantByPk))
				for _, h := range got {
					require.Equal(t, math.Float32bits(wantByPk[h.Pk.(int64)]), math.Float32bits(h.Score),
						"pk=%v threads=%d", h.Pk, threads)
				}
			}
		}

		// Case A: Mid-cursor-open fallback — seg0 triggers partial merge on short "pa32"
		// (hint=4), seg1..3 open directly onto 32 KiB keys >= "pa32", tripping budget during open.
		t.Run("mid_open", func(t *testing.T) {
			b0 := NewBuilder("mo-0", int32(types.T_int64))
			for i := 0; i < prefixDFMergeThreshold+4; i++ {
				require.NoError(t, b0.Add(fmt.Sprintf("pa%02d", i), 0, int64(100+i)))
			}
			segs := []*Segment{loadedSeg(t, b0)}
			for si := 1; si <= 3; si++ {
				bi := NewBuilder("mo-"+strconv.Itoa(si), int32(types.T_int64))
				require.NoError(t, bi.Add("pb"+longBody+"shared", 0, int64(si*1000+1)))
				require.NoError(t, bi.Add("pb"+longBody+strconv.Itoa(si), 0, int64(si*1000+2)))
				segs = append(segs, loadedSeg(t, bi))
			}
			moIdx := NewIndex(segs, nil)
			defer moIdx.Free()
			q, err := buildBooleanQuery("p*", ParserJSONValue)
			require.NoError(t, err)
			checkOracle(t, moIdx, "p", q)
		})

		// Case B: Mid-merge tie-group fallback — all segments share short keys "pa00".."pa36",
		// followed by shared and unique 32 KiB keys "pz...". Partial merge opens all 4 loaded
		// cursors cleanly at "pa32", merges "pa32".."pa35", then trips budget inside "pa36"'s
		// tie group on the first cursor advancing to "pz...", handing ["pa36", "q") to sequential.
		t.Run("mid_merge_tie_group", func(t *testing.T) {
			segs := make([]*Segment, 0, 5)
			for si := 0; si < 4; si++ {
				bi := NewBuilder("mm-"+strconv.Itoa(si), int32(types.T_int64))
				for i := 0; i < prefixDFMergeThreshold+5; i++ {
					require.NoError(t, bi.Add(fmt.Sprintf("pa%02d", i), 0, int64(si*1000+i+1)))
				}
				require.NoError(t, bi.Add("pz"+longBody+"shared", 0, int64(si*1000+500)))
				require.NoError(t, bi.Add("pz"+longBody+strconv.Itoa(si), 0, int64(si*1000+501)))
				s := loadedSeg(t, bi)
				s.Recency = int64(si + 1)
				segs = append(segs, s)
			}
			// Mixed in-memory segment sharing both short and long terms.
			imB := NewBuilder("mm-inmem", int32(types.T_int64))
			require.NoError(t, imB.Add("pa36", 0, int64(9001)))
			require.NoError(t, imB.Add("pz"+longBody+"shared", 0, int64(9002)))
			imSeg, err := imB.Finish()
			require.NoError(t, err)
			imSeg.Recency = 5
			segs = append(segs, imSeg)

			mmIdx := NewIndex(segs, map[any]int64{int64(500): 10, int64(37): 10})
			defer mmIdx.Free()
			q, err := buildBooleanQuery("p*", ParserJSONValue)
			require.NoError(t, err)
			checkOracle(t, mmIdx, "p", q)

			// Direct empty-prefix ("") and 0xFF-prefix checks on sequential path.
			gs := mmIdx.newGlobalStats()
			_, dfsEmpty, ok, err := gs.computePrefixDFs("", "", len(longBody), nil)
			require.NoError(t, err)
			require.True(t, ok)
			for si, seg := range segs {
				pos := 0
				require.NoError(t, seg.forEachPrefixSourceUntil("", nil, func(term []byte, _ termSource) {
					want, liveOK := gs.sumLiveDF(string(term), nil)
					require.True(t, liveOK)
					require.Equal(t, uint32(want), dfsEmpty[si].at(pos))
					pos++
				}))
				require.Equal(t, pos, dfsEmpty[si].len())
			}

			// Cancellation mid-sequential scan must return errStreamStopped and keep prefixDFs clean.
			cancelGS := mmIdx.newGlobalStats()
			var calls atomic.Int32
			cancelGS.stop = func() bool { return calls.Add(1) >= 6 }
			_, _, _, err = cancelGS.prefixDFsForSegment("p", "p", len(longBody), segs[0], cancelGS.stop)
			require.ErrorIs(t, err, errStreamStopped)
			require.Empty(t, cancelGS.prefixDFs)
		})

		// Case C: All-0xFF prefix (prefixSuccessor == nil) on sequential path.
		t.Run("all_0xff_prefix_sequential", func(t *testing.T) {
			ffPrefix := "\xff\xff"
			segs := make([]*Segment, 0, 3)
			for si := 0; si < 3; si++ {
				bi := NewBuilder("ff-"+strconv.Itoa(si), int32(types.T_int64))
				require.NoError(t, bi.Add(ffPrefix+longBody+"a", 0, int64(si*10+1)))
				require.NoError(t, bi.Add(ffPrefix+longBody+strconv.Itoa(si), 0, int64(si*10+2)))
				segs = append(segs, loadedSeg(t, bi))
			}
			ffIdx := NewIndex(segs, nil)
			defer ffIdx.Free()
			gs := ffIdx.newGlobalStats()
			_, dfsFF, ok, err := gs.computePrefixDFs(ffPrefix, ffPrefix, len(longBody), nil)
			require.NoError(t, err)
			require.True(t, ok)
			for si, seg := range segs {
				pos := 0
				require.NoError(t, seg.forEachPrefixSourceUntil(ffPrefix, nil, func(term []byte, _ termSource) {
					want, liveOK := gs.sumLiveDF(string(term), nil)
					require.True(t, liveOK)
					require.Equal(t, uint32(want), dfsFF[si].at(pos))
					pos++
				}))
				require.Equal(t, pos, dfsFF[si].len())
			}
		})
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
		require.Empty(t, cancelGS.longDFCache)
		require.Empty(t, cancelGS.longInMemDFCache)
		require.Empty(t, cancelGS.prefixDFs)

		// Mid-merge cancellation must abort cleanly and remove the unfinished entry.
		midGS := idx.newGlobalStats()
		midGS.longDFEntries.Store(maxLongPrefixDFCacheEntries)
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

	buildNarrow := func(b *testing.B, numSegs, docsPerSeg, matchTerms int, loaded, dirty bool) *Index {
		b.Helper()
		segs := make([]*Segment, 0, numSegs)
		tombstones := make(map[any]int64)
		for si := 0; si < numSegs; si++ {
			builder := NewBuilder("narrow-"+strconv.Itoa(si), int32(types.T_int64))
			for d := 0; d < docsPerSeg; d++ {
				pk := int64(si*docsPerSeg + d + 1)
				if err := builder.Add(fmt.Sprintf("filler%04d", d), 0, pk); err != nil {
					b.Fatal(err)
				}
			}
			for ti := 0; ti < matchTerms; ti++ {
				term := fmt.Sprintf("zeta%03d", ti)
				for r := 0; r < 4; r++ {
					pk := int64(si*docsPerSeg + (ti*4+r)%docsPerSeg + 1)
					if err := builder.Add(term, int32(r+1), pk); err != nil {
						b.Fatal(err)
					}
				}
			}
			var seg *Segment
			var err error
			if loaded {
				rawSeg, err := builder.Finish()
				if err != nil {
					b.Fatal(err)
				}
				blob, err := rawSeg.Serialize()
				rawSeg.Free()
				if err != nil {
					b.Fatal(err)
				}
				seg, err = Deserialize("narrow-"+strconv.Itoa(si), bytes.NewReader(blob))
				if err != nil {
					b.Fatal(err)
				}
			} else {
				seg, err = builder.Finish()
				if err != nil {
					b.Fatal(err)
				}
			}
			seg.Recency = int64(si + 1)
			segs = append(segs, seg)
			if dirty {
				tombstones[int64(si*docsPerSeg+1)] = int64(numSegs + 10)
			}
		}
		if !dirty {
			tombstones = nil
		}
		return NewIndex(segs, tombstones)
	}

	narrowQuery, err := buildBooleanQuery("zeta*", ParserDefault)
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		numSegs    int
		docsPerSeg int
		matchTerms int
		loaded     bool
		dirty      bool
	}{
		{"narrow_clean_4seg_3terms", 4, 2000, 3, true, false},
		{"narrow_clean_16seg_3terms", 16, 2000, 3, true, false},
		{"narrow_dirty_4seg_3terms", 4, 2000, 3, true, true},
		{"narrow_dirty_16seg_3terms", 16, 2000, 3, true, true},
		{"narrow_clean_16seg_32terms", 16, 2000, 32, true, false},
		{"threshold_clean_16seg_33terms", 16, 2000, 33, true, false},
		{"medium_clean_16seg_64terms", 16, 2000, 64, true, false},
		{"narrow_inmem_8seg_3terms", 8, 2000, 3, false, false},
		{"narrow_inmem_dirty_8seg_3terms", 8, 2000, 3, false, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			idx := buildNarrow(b, tc.numSegs, tc.docsPerSeg, tc.matchTerms, tc.loaded, tc.dirty)
			defer idx.Free()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hits, err := idx.SearchBoolean(narrowQuery, BM25, 10, nil)
				if err != nil || len(hits) != 10 {
					b.Fatalf("unexpected result: len=%d err=%v", len(hits), err)
				}
			}
			b.StopTimer()
		})
	}

	makeSkewSeg := func(b *testing.B, name string, terms []string, loaded bool) *Segment {
		b.Helper()
		bld := NewBuilder(name, int32(types.T_int64))
		for i, term := range terms {
			if err := bld.Add(term, 0, int64(i+1)); err != nil {
				b.Fatal(err)
			}
		}
		seg, err := bld.Finish()
		if err != nil {
			b.Fatal(err)
		}
		if !loaded {
			return seg
		}
		blob, err := seg.Serialize()
		seg.Free()
		if err != nil {
			b.Fatal(err)
		}
		loadedSeg, err := Deserialize(name, bytes.NewReader(blob))
		if err != nil {
			b.Fatal(err)
		}
		return loadedSeg
	}

	for _, tc := range []struct {
		name        string
		numSegs     int
		keyBytes    int
		inMemOthers bool
		skewed      bool
		threads     int
	}{
		{"skew_loaded_8seg_4k", 8, 4096, false, true, 1},
		{"skew_loaded_16seg_4k", 16, 4096, false, true, 1},
		{"skew_loaded_16seg_64k_t1", 16, 65536, false, true, 1},
		{"skew_loaded_16seg_64k_t4", 16, 65536, false, true, 4},
		{"skew_mixed_1loaded_15inmem_64k", 16, 65536, true, true, 1},
		{"unskew_loaded_16seg_64k", 16, 65536, false, false, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			segs := make([]*Segment, 0, tc.numSegs)
			longTerm := "pa" + strings.Repeat("x", tc.keyBytes-2)
			if tc.skewed {
				shortTerms := make([]string, prefixDFMergeThreshold+3)
				for i := range shortTerms {
					shortTerms[i] = fmt.Sprintf("pz%02d", i)
				}
				segs = append(segs, makeSkewSeg(b, "sk0", shortTerms, true))
				for si := 1; si < tc.numSegs; si++ {
					segs = append(segs, makeSkewSeg(b, "sk"+strconv.Itoa(si), []string{longTerm}, !tc.inMemOthers))
				}
			} else {
				for si := 0; si < tc.numSegs; si++ {
					segs = append(segs, makeSkewSeg(b, "sk"+strconv.Itoa(si), []string{longTerm}, !tc.inMemOthers))
				}
			}
			idx := NewIndex(segs, nil)
			defer idx.Free()
			idx.threadsSearch = tc.threads
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hits, err := idx.SearchBoolean(longQuery, BM25, 10, nil)
				if err != nil || len(hits) == 0 {
					b.Fatalf("unexpected result: len=%d err=%v", len(hits), err)
				}
			}
			b.StopTimer()
		})
	}

	b.Run("broad_long_16seg_64k_129", func(b *testing.B) {
		const (
			numSegs  = 16
			numTerms = 129
			keyLen   = 64 << 10
		)
		basePrefix := "p" + strings.Repeat("k", keyLen-8)
		terms := make([]string, numTerms)
		for i := range terms {
			terms[i] = fmt.Sprintf("%s%07d", basePrefix, i)
		}
		idx := buildLoaded(b, numSegs, numTerms, terms)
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
