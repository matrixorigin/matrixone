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
	"reflect"
	"runtime"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func legacyPrefixPhraseTopK(idx *Index, slots []phraseSlot, algo ScoreAlgo, k int, filter *prefilter) ([]Result, int) {
	heap := newBoundedTopK(min(k, int(idx.globalN)))
	df := 0
	for si, seg := range idx.segments {
		allow := mkAllow(seg, filter)
		for _, hit := range seg.matchPhraseFallback(slots) {
			if !idx.isLive(si, hit.ord) {
				continue
			}
			df++
			if allowed(allow, hit.ord) {
				partial := seg.scoreTerm(algo, float64(hit.tf), 1, hit.ord, idx.globalAvgDocLen)
				heap.push(seg.pk(hit.ord), partial, seg.decodeInclude(hit.ord))
			}
		}
	}
	return heap.resultsDescScaled(float32(idfSquared(idx.globalN, df))), df
}

type prefixPhraseCase struct {
	name  string
	slots []phraseSlot
	lone  bool
}

func prefixPhraseCases(t testing.TB) []prefixPhraseCase {
	t.Helper()
	defaultCases := [...]prefixPhraseCase{
		{"bar*", []phraseSlot{{term: "bar", star: true}}, true},
		{"foo bar*", []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}}, false},
		{"bar* foo", []phraseSlot{{term: "bar", star: true}, {term: "foo", off: 5}}, false},
		{"foo bar* baz*", []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}, {term: "baz", star: true, off: 9}}, false},
		{"bar* bar*", []phraseSlot{{term: "bar", star: true}, {term: "bar", star: true, off: 5}}, false},
		{"foo bar* bar*", []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}, {term: "bar", star: true, off: 9}}, false},
		{"foo foo", []phraseSlot{{term: "foo"}, {term: "foo", off: 4}}, false},
	}
	ngramQueries := [...]string{"中", "中国", "foo 中 bar"}
	cases := make([]prefixPhraseCase, 0, len(defaultCases)+len(ngramQueries))
	cases = append(cases, defaultCases[:]...)
	for _, query := range ngramQueries {
		slots, err := phraseSlots(query, ParserNgram)
		require.NoError(t, err)
		require.False(t, exactPhraseSlots(slots))
		cases = append(cases, prefixPhraseCase{query, slots, len(slots) == 1})
	}
	return cases
}

func prefixPhraseParityIndex(t *testing.T, loaded bool) (*Index, *prefilter) {
	t.Helper()
	return prefixPhraseParityIndexWithUpdates(t, loaded, true)
}

func prefixPhraseParityIndexWithUpdates(t *testing.T, loaded, dirty bool) (*Index, *prefilter) {
	tokenize, err := CdcTokenizer(ParserDefault)
	require.NoError(t, err)
	mustTok := func(s string) []WordPos {
		wps, terr := tokenize(s)
		require.NoError(t, terr)
		return wps
	}
	// Term order puts bard's later byte position before bark's earlier ones.
	rich := append(mustTok("foo bark barge bark foo foo bard bazooka"),
		WordPos{Word: "foo", Pos: 100}, WordPos{Word: "中国人", Pos: 104}, WordPos{Word: "bar", Pos: 108})
	const segmentCount = 8
	segments := make([]*Segment, 0, segmentCount)
	for si := range segmentCount {
		b := NewBuilder("prefix-parity", int32(types.T_int64), WithIncludeTypes(incTypesTest))
		add := func(pk int64, repeats int, status string) {
			words := make([]WordPos, 0, len(rich)*repeats)
			for i := range repeats {
				for _, w := range rich {
					w.Pos += int32(128 * i)
					words = append(words, w)
				}
			}
			b.SetDoc(pk, words, []any{int64(si + 1), []byte(status)})
		}
		status := "keep"
		if si%2 == 0 {
			status = "skip"
		}
		add(int64(100+10*si), 1+si%3, status)
		b.SetDoc(int64(101+10*si), []WordPos{{Word: "barn"}, {Word: "中国文", Pos: 5}}, []any{nil, []byte("keep")})
		b.SetDoc(int64(102+10*si), mustTok("other unrelated"), []any{nil, nil})
		switch si {
		case 0:
			for pk := int64(1); pk <= 4; pk++ {
				add(pk, 5, "skip")
			}
		case segmentCount - 1:
			if !dirty {
				break
			}
			add(1, 1, "keep") // updated
			add(3, 2, "keep") // deleted and reused
			add(4, 0, "keep") // update shadows an old match
		}
		seg, err := b.Finish()
		require.NoError(t, err)
		if loaded {
			seg = roundtrip(t, seg)
		}
		seg.Recency = int64(si + 1)
		segments = append(segments, seg)
	}
	preds, err := compileIncludePredicates([]byte(`[{"col":1,"op":"=","val":"keep"}]`), incTypesTest, int32(types.T_int64))
	require.NoError(t, err)
	var deletes map[any]int64
	if dirty {
		deletes = map[any]int64{int64(2): 2, int64(3): 8}
	}
	return NewIndex(segments, deletes), &prefilter{include: preds}
}

func TestPrefixPhraseTopKParity(t *testing.T) {
	for _, loaded := range []bool{false, true} {
		t.Run(fmt.Sprintf("loaded=%t", loaded), func(t *testing.T) {
			idx, filter := prefixPhraseParityIndex(t, loaded)
			pk, err := encodePk(int32(types.T_int64), int64(1))
			require.NoError(t, err)
			whereOne := *filter
			whereOne.docFilter = noAllocMembershipFilter{target: pk}
			for _, tc := range prefixPhraseCases(t) {
				t.Run(tc.name, func(t *testing.T) {
					for _, seg := range idx.segments {
						require.Equal(t, seg.matchPhraseFallback(tc.slots), seg.matchPhrase(tc.slots))
					}
					wantPKs := []any{int64(1), int64(3)}
					for si := range idx.segments {
						wantPKs = append(wantPKs, int64(100+10*si))
						if tc.lone {
							wantPKs = append(wantPKs, int64(101+10*si))
						}
					}
					for _, algo := range []ScoreAlgo{BM25, TfIdf} {
						seg := idx.segments[0]
						old := seg.matchPhraseFallback(tc.slots)
						local := make([]Result, len(old))
						for i, hit := range old {
							local[i] = Result{Pk: seg.pk(hit.ord), Include: seg.decodeInclude(hit.ord),
								Score: seg.scoreTerm(algo, float64(hit.tf), idfSquared(seg.N, len(old)), hit.ord, seg.avgDocLenOrMean())}
						}
						for _, k := range []int{0, 1, 3, 32, math.MaxInt32} {
							requireExactPhraseTopK(t, seg.SearchPhrase(tc.slots, algo, k), local, k)
						}
						for _, pf := range []*prefilter{nil, filter, &whereOne} {
							want, df := legacyPrefixPhraseTopK(idx, tc.slots, algo, math.MaxInt32, pf)
							require.Equal(t, len(wantPKs), df)
							switch pf {
							case nil:
								require.ElementsMatch(t, wantPKs, pkslice(want))
							case &whereOne:
								require.Equal(t, []any{int64(1)}, pkslice(want))
								require.Equal(t, []any{int64(8), []byte("keep")}, want[0].Include)
							}
							for _, threads := range []int{1, 2, 4, 8} {
								search := *idx
								search.threadsSearch = threads
								for _, k := range []int{0, 1, 3, 32, math.MaxInt32} {
									top := search.collectPhraseTopK(tc.slots, algo, k, pf)
									require.Equalf(t, df, top.df, "algo=%v threads=%d k=%d", algo, threads, k)
									requireExactPhraseTopK(t, search.SearchPhrase(tc.slots, algo, k, pf), want, k)
								}
							}
						}
					}
				})
			}
		})
	}
}

func TestConcurrentPrefixPhraseTopK(t *testing.T) {
	idx, filter := prefixPhraseParityIndex(t, true)
	cases := prefixPhraseCases(t)
	for _, procs := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("procs=%d", procs), func(t *testing.T) {
			prev := runtime.GOMAXPROCS(procs)
			t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
			for _, threads := range []int{0, 1, 2, 4, 8} {
				search := *idx
				search.threadsSearch = threads
				results := make([][]Result, len(cases))
				start := make(chan struct{})
				var wg sync.WaitGroup
				for i, tc := range cases {
					wg.Go(func() {
						<-start
						results[i] = search.SearchPhrase(tc.slots, ScoreAlgo(i%2), 3, filter)
					})
				}
				close(start)
				wg.Wait()
				for i, tc := range cases {
					want, _ := legacyPrefixPhraseTopK(idx, tc.slots, ScoreAlgo(i%2), math.MaxInt32, filter)
					requireExactPhraseTopK(t, results[i], want, 3)
				}
			}
		})
	}
}

func TestPrefixPhraseDuplicatePositionsKeepLegacyTF(t *testing.T) {
	b := NewBuilder("dup-positions", int32(types.T_int64))
	for i, words := range [][]WordPos{
		{{Word: "foo"}, {Word: "barge", Pos: 4}, {Word: "barn", Pos: 4}},
		{{Word: "barge"}, {Word: "barn", Pos: 5}},
		{{Word: "foo"}},
		{{Word: "foo"}},
	} {
		b.SetDoc(int64(i), words, nil)
	}
	seg, err := b.Finish()
	require.NoError(t, err)
	slots := []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}}
	for _, s := range []*Segment{seg, roundtrip(t, seg)} {
		// Exact doc frequency is 3. Prefix estimate is 4, but its true
		// union frequency is 2. Only the prefix anchor counts both copies.
		c := s.newPrefixSlotCursor("bar")
		require.Equal(t, 4, c.df)
		require.Equal(t, []int32{4, 4}, c.positions())
		want := []docTf{{ord: 0, tf: 2}}
		require.Equal(t, want, s.matchPhraseFallback(slots))
		require.Equal(t, want, s.matchPhrase(slots))
		var scratch daatPositionScratch
		it := s.newDAATPhraseIter(slots, &scratch, nil)
		require.NotNil(t, it)
		it.skipTo(0)
		require.Equal(t, want[0], docTf{ord: it.doc(), tf: it.tf()})
		it.advance()
		require.Equal(t, int64(daatEOF), it.doc())
		it.close()
		scratch.close()
	}
}

func TestPrefixCursorShrinkingUnion(t *testing.T) {
	// Five postings start in a heap. After the first term ends, the
	// minimum moves between postings, with ties and a multi-byte position.
	b := NewBuilder("shrinking-union", int32(types.T_int64))
	for i, words := range [][]WordPos{
		{{Word: "pa"}},
		{{Word: "pb", Pos: 4}, {Word: "pd", Pos: 7}},
		{{Word: "pc", Pos: 9}},
		{{Word: "pe", Pos: 2}, {Word: "pb", Pos: 130}},
		{{Word: "pd", Pos: 5}, {Word: "pe", Pos: 5}},
	} {
		b.SetDoc(int64(i), words, nil)
	}
	seg, err := b.Finish()
	require.NoError(t, err)
	for _, s := range []*Segment{seg, roundtrip(t, seg)} {
		for _, step := range []int{1, 2} {
			c := s.newPrefixSlotCursor("p")
			want := [][]int32{{0}, {4, 7}, {9}, {2, 130}, {5, 5}}
			for i := 0; i < len(want); i += step {
				c.skipTo(int64(i))
				require.Equal(t, int64(i), c.currentDoc())
				require.Equal(t, want[i], c.positions())
				require.Equal(t, want[i], c.positions())
			}
			c.advance()
			require.Equal(t, int64(math.MaxInt64), c.currentDoc())
		}
	}
}

func TestPrefixPhraseWideExpansionParity(t *testing.T) {
	const docs = prefixPositionWindow + 80
	idx := loadedPrefixPhraseCorpus(t, 3, docs, docs)
	prefix := phraseSlot{term: "fan", star: true, off: 4}
	for _, seg := range idx.segments {
		c := seg.newPrefixSlotCursor(prefix.term)
		require.True(t, c.wide)
		require.Empty(t, c.subs)
	}
	// Include one nonmatching document so IDF is nonzero, and filter to a
	// match beyond the first position window without changing corpus DF.
	b := NewBuilder("wide-prefix-miss", int32(types.T_int64), WithIncludeTypes([]int32{int32(types.T_varchar)}))
	b.SetDoc(int64(3*docs), []WordPos{{Word: "other"}}, []any{[]byte("miss")})
	miss, err := b.Finish()
	require.NoError(t, err)
	idx = NewIndex(append(idx.segments, miss), nil)
	pk, err := encodePk(int32(types.T_int64), int64(3*docs-1))
	require.NoError(t, err)
	filter := &prefilter{docFilter: noAllocMembershipFilter{target: pk}}
	for _, slots := range [][]phraseSlot{
		{prefix},
		{{term: "foo"}, prefix},
		{{term: "fo", star: true}, prefix},
	} {
		for _, algo := range []ScoreAlgo{BM25, TfIdf} {
			for _, pf := range []*prefilter{nil, filter} {
				want, df := legacyPrefixPhraseTopK(idx, slots, algo, math.MaxInt32, pf)
				require.Equal(t, 3*docs, df)
				require.NotEmpty(t, want)
				require.Positive(t, want[0].Score)
				if pf != nil {
					require.Equal(t, []any{int64(3*docs - 1)}, pkslice(want))
				}
				for _, threads := range []int{1, 4} {
					idx.threadsSearch = threads
					require.Equal(t, df, idx.collectPhraseTopK(slots, algo, 3, pf).df)
					requireExactPhraseTopK(t, idx.SearchPhrase(slots, algo, 3, pf), want, 3)
				}
			}
		}
	}
}

func TestPrefixPhraseWideExpansionDuplicatePositions(t *testing.T) {
	b := NewBuilder("wide-prefix-dup", int32(types.T_int64))
	extra := make([]WordPos, 0, maxPrefixPostingCursors+1)
	for i := range maxPrefixPostingCursors {
		extra = append(extra, WordPos{Word: fmt.Sprintf("bar%05d", i), Pos: int32(i)})
	}
	extra = append(extra, WordPos{Word: "barn", Pos: 5})
	b.SetDoc(int64(0), []WordPos{{Word: "foo"}, {Word: "barge", Pos: 4}, {Word: "barn", Pos: 4}}, nil)
	b.SetDoc(int64(1), extra, nil)
	b.SetDoc(int64(2), []WordPos{{Word: "foo"}}, nil)
	b.SetDoc(int64(3), []WordPos{{Word: "foo"}}, nil)
	seg, err := b.Finish()
	require.NoError(t, err)
	slots := []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}}
	for _, s := range []*Segment{seg, roundtrip(t, seg)} {
		require.True(t, s.newPrefixSlotCursor("bar").wide)
		want := []docTf{{ord: 0, tf: 2}}
		require.Equal(t, want, s.matchPhraseFallback(slots))
		require.Equal(t, want, s.matchPhrase(slots))
	}
}

func TestPrefixPhraseSkipsCorruptDirectory(t *testing.T) {
	build, err := BuildSegmentFromDocsParser("bad-prefix", int32(types.T_int64), []Doc{
		{int64(1), []byte("foo bark")}, {int64(2), []byte("foo barn")}, {int64(3), []byte("other")},
	}, ParserDefault)
	require.NoError(t, err)
	data, err := build.Serialize()
	require.NoError(t, err)
	bad, err := Deserialize("bad-prefix", bytes.NewReader(corruptSerializedTermDirectory(t, data, "bark")))
	require.NoError(t, err)
	t.Cleanup(bad.Free)
	good, err := BuildSegmentFromDocsParser("good-prefix", int32(types.T_int64), []Doc{
		{int64(4), []byte("foo bark")},
	}, ParserDefault)
	require.NoError(t, err)
	idx := NewIndex([]*Segment{bad, roundtrip(t, good)}, nil)
	idx.threadsSearch = 2
	prefix := phraseSlot{term: "bar", star: true, off: 4}
	for _, slots := range [][]phraseSlot{{prefix}, {{term: "foo"}, prefix}} {
		require.Equal(t, []docTf{{ord: 1, tf: 1}}, bad.matchPhrase(slots))
		require.Equal(t, []docTf{{ord: 1, tf: 1}}, bad.matchPhraseFallback(slots))
		require.Equal(t, 2, idx.collectPhraseTopK(slots, TfIdf, 3, nil).df)
		want, _ := legacyPrefixPhraseTopK(idx, slots, TfIdf, 3, nil)
		requireExactPhraseTopK(t, idx.SearchPhrase(slots, TfIdf, 3, nil), want, 3)
	}
}

func TestPrefixCursorValidatesLaterDirectoryBlocks(t *testing.T) {
	b := NewBuilder("bad-later-block", int32(types.T_int64))
	require.NoError(t, b.Add("barge", 0, int64(0)))
	for i := range BlockSize + 1 {
		require.NoError(t, b.Add("barn", 0, int64(i)))
	}
	built, err := b.Finish()
	require.NoError(t, err)
	loaded := roundtrip(t, built)
	loaded.ranking = bytes.Clone(loaded.ranking)
	// barn is last in the dictionary. Truncate the final block's position
	// length varint while leaving the first block and all postings readable.
	loaded.ranking[len(loaded.ranking)-1] |= 0x80
	slots := []phraseSlot{{term: "bar", star: true}}
	want := []docTf{{ord: 0, tf: 1}}
	require.Equal(t, want, loaded.matchPhraseFallback(slots))
	require.Equal(t, want, loaded.matchPhrase(slots))
}

func TestPrefixCursorPostingRepresentations(t *testing.T) {
	b := NewBuilder("prefix-blocks", int32(types.T_int64))
	for i := range 3 * BlockSize {
		// barge sorts before bark, yet bark has the earlier byte position.
		b.SetDoc(int64(i), []WordPos{{Word: "foo"}, {Word: "bark", Pos: 4}, {Word: "barge", Pos: int32(12 + i)}}, nil)
	}
	built, err := b.Finish()
	require.NoError(t, err)
	loaded := roundtrip(t, built)
	compressed, hybrid := *built, *built
	compressed.terms = make(map[string]*termPostings)
	hybrid.terms = make(map[string]*termPostings)
	for _, term := range built.sortedTerms {
		tp, ok := loaded.LookupLoaded(term)
		require.True(t, ok)
		compressed.terms[term] = tp
		flatDocs := *tp
		flatDocs.docIDs = built.terms[term].docIDs
		hybrid.terms[term] = &flatDocs
	}
	for i, seg := range []*Segment{built, loaded, &compressed, &hybrid} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			single := phraseSlot{term: "bar", star: true}
			c := seg.newPrefixSlotCursor("bar")
			require.Equal(t, 2, len(c.subs))
			require.Equal(t, int(seg.N), c.df, "estimate saturates at N")
			var n int
			seg.visitPhraseCursors([]phraseCursorSlot{{c, single, c.df, 0}}, true, nil, func(ord int64, tf int) {
				require.Equal(t, int64(n), ord, "union emits each doc once")
				require.Equal(t, 1, tf)
				n++
			})
			require.Equal(t, int(seg.N), n)
			require.Equal(t, int64(-1), c.posDoc)
			require.Nil(t, c.posScratch, "presence-only never calls positions")

			c = seg.newPrefixSlotCursor("bar")
			for _, doc := range []int64{0, 20, BlockSize - 1, 2*BlockSize + 3, 3*BlockSize - 1} {
				c.skipTo(doc)
				require.Equal(t, doc, c.currentDoc())
				want := []int32{4, 12 + int32(doc)}
				require.Equal(t, want, c.positions())
				require.Equal(t, want, c.positions(), "repeat read uses cached positions")
			}
			c.advance()
			require.Equal(t, int64(math.MaxInt64), c.currentDoc())
			slots := []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}}
			require.Equal(t, built.matchPhraseFallback(slots), seg.matchPhrase(slots))
		})
	}
}

func TestPrefixCursorMalformedDocGaps(t *testing.T) {
	b := NewBuilder("bad-prefix-gaps", int32(types.T_int64))
	for i := range 2 * BlockSize {
		require.NoError(t, b.Add("bark", 0, int64(i)))
	}
	built, err := b.Finish()
	require.NoError(t, err)
	loaded := roundtrip(t, built)
	offset, ok, err := loaded.dict.get("bark")
	require.NoError(t, err)
	require.True(t, ok)
	dir, ok := loaded.validatedPhraseDirectoryAt(offset)
	require.True(t, ok)
	firstBlock := len(loaded.blocks) - len(dir.blocks)
	loaded.blocks = bytes.Clone(loaded.blocks)
	for _, data := range [][]byte{
		bytes.Repeat([]byte{0x80}, binary.MaxVarintLen64), // malformed/overflowing varint
		binary.AppendUvarint(nil, uint64(loaded.N)),       // out-of-range ordinal
		binary.AppendUvarint(nil, uint64(math.MaxUint64)), // gap overflowing int64
	} {
		copy(loaded.blocks[firstBlock:], data)
		c := loaded.newPrefixSlotCursor("bar")
		for doc := int64(BlockSize); doc < loaded.N; doc++ {
			require.Equal(t, doc, c.currentDoc())
			c.advance()
		}
		require.Equal(t, int64(math.MaxInt64), c.currentDoc())
		require.Nil(t, c.posScratch)
	}
}

func TestPrefixPostingCursorLayout(t *testing.T) {
	typ := reflect.TypeFor[prefixPostingCursor]()
	for i := range typ.NumField() {
		f := typ.Field(i)
		switch f.Type.Kind() {
		case reflect.Int, reflect.Int64, reflect.Uint8:
		default:
			t.Errorf("prefix posting cursor field %q is %v, want a pointer-free integer", f.Name, f.Type)
		}
	}
	size := typ.Size()
	require.LessOrEqual(t, size, uintptr(80))
	t.Logf("prefix posting cursor: %d bytes, scalar-only fields", size)
}

func loadedPrefixPhraseCorpus(t testing.TB, segments, docs, fanout int) *Index {
	t.Helper()
	tokenize, err := CdcTokenizer(ParserDefault)
	require.NoError(t, err)
	mustTok := func(s string) []WordPos {
		wps, terr := tokenize(s)
		require.NoError(t, terr)
		return wps
	}
	texts := [][]WordPos{
		mustTok("foo bark filler barge"),
		mustTok("other"),
		mustTok("foo bard"),
		mustTok("foo bark foo bard foo barge"),
	}
	selective := mustTok("foo bark rare bard")
	fanTerms := make([][]WordPos, fanout)
	for i := range fanTerms {
		fanTerms[i] = mustTok(fmt.Sprintf("foo fan%05d", i))
	}
	all := make([]*Segment, segments)
	for si := range all {
		b := NewBuilder("prefix-bench", int32(types.T_int64), WithIncludeTypes([]int32{int32(types.T_varchar)}))
		for i := range docs {
			words := texts[i%len(texts)]
			switch {
			case fanout > 0:
				words = fanTerms[i%fanout]
			case i%256 == 0:
				words = selective
			}
			b.SetDoc(int64(si*docs+i), words, []any{[]byte("covering payload")})
		}
		seg, err := b.Finish()
		require.NoError(t, err)
		blob, err := seg.Serialize()
		require.NoError(t, err)
		all[si], err = Deserialize(seg.Id, bytes.NewReader(blob))
		require.NoError(t, err)
		t.Cleanup(all[si].Free)
	}
	return NewIndex(all, nil)
}

func BenchmarkPrefixPhraseTopK(b *testing.B) {
	const segments, k = 8, 10
	common := loadedPrefixPhraseCorpus(b, segments, 4096, 0)
	high := loadedPrefixPhraseCorpus(b, segments, 4096, 1024)
	wide := loadedPrefixPhraseCorpus(b, segments, 8192, 8192)
	for _, tc := range []struct {
		name  string
		idx   *Index
		slots []phraseSlot
	}{
		{"lone", common, []phraseSlot{{term: "bar", star: true}}},
		{"selective", common, []phraseSlot{{term: "rare"}, {term: "bar", star: true, off: 5}}},
		{"broad", common, []phraseSlot{{term: "foo"}, {term: "bar", star: true, off: 4}}},
		{"high_fanout", high, []phraseSlot{{term: "foo"}, {term: "fan", star: true, off: 4}}},
		{"wide_lone", wide, []phraseSlot{{term: "fan", star: true}}},
		{"wide_embedded", wide, []phraseSlot{{term: "foo"}, {term: "fan", star: true, off: 4}}},
	} {
		for _, threads := range []int{1, segments} {
			b.Run(fmt.Sprintf("%s/stream/%dT", tc.name, threads), func(b *testing.B) {
				idx := *tc.idx
				idx.threadsSearch = threads
				b.ReportAllocs()
				for b.Loop() {
					if hits := idx.SearchPhrase(tc.slots, BM25, k, nil); len(hits) != k {
						b.Fatalf("got %d hits, want %d", len(hits), k)
					}
				}
			})
		}
		b.Run(tc.name+"/legacy/1T", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if hits, _ := legacyPrefixPhraseTopK(tc.idx, tc.slots, BM25, k, nil); len(hits) != k {
					b.Fatalf("got %d hits, want %d", len(hits), k)
				}
			}
		})
	}
}
