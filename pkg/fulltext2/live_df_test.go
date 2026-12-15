// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fulltext2

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func makeLiveDFPostings(n int, loaded bool) *termPostings {
	docs := make([]int64, n)
	tfs := make([]uint8, n)
	docLen := make([]int32, n)
	for i := range docs {
		docs[i] = int64(i)
		tfs[i] = 1
		docLen[i] = 1
	}
	build := &termPostings{docIDs: docs, tfs: tfs}
	deriveTermStats(build, docLen)
	if !loaded {
		return build
	}

	p := &termPostings{
		ndoc:          n,
		maxTf:         build.maxTf,
		minDocLen:     build.minDocLen,
		blockLastDoc:  append([]int64(nil), build.blockLastDoc...),
		blockMaxTf:    append([]uint8(nil), build.blockMaxTf...),
		blockMinDocLn: append([]int32(nil), build.blockMinDocLn...),
		blockOff:      make([]int64, 0, build.nblk()+1),
	}
	p.blockOff = append(p.blockOff, 0)
	var data []byte
	var prev int64
	for b := 0; b < build.nblk(); b++ {
		lo := b * BlockSize
		hi := lo + build.blockLen(b)
		for _, doc := range docs[lo:hi] {
			data = binary.AppendUvarint(data, uint64(doc-prev))
			prev = doc
		}
		data = append(data, tfs[lo:hi]...)
		p.blockOff = append(p.blockOff, int64(len(data)))
	}
	p.blockData = data
	return p
}

func materializedLiveDF(p *termPostings, live docBitset) int {
	df := 0
	for _, ord := range p.materializeDocIDs() {
		if live.live(ord) {
			df++
		}
	}
	return df
}

// liveBits builds a liveness bitmap; no arguments gives nil (fully live).
func liveBits(live ...bool) docBitset {
	if live == nil {
		return nil
	}
	b := newDocBitset(len(live))
	for i, v := range live {
		if v {
			b.set(i)
		}
	}
	return b
}

func TestLiveTermDFParity(t *testing.T) {
	for _, loaded := range []bool{false, true} {
		name := "build"
		if loaded {
			name = "loaded"
		}
		t.Run(name, func(t *testing.T) {
			p := makeLiveDFPostings(2*BlockSize+17, loaded)
			for _, tc := range []struct {
				name string
				live []bool
			}{
				{name: "clean"},
				{name: "dirty", live: func() []bool {
					live := make([]bool, p.df())
					for i := range live {
						live[i] = i%3 != 0
					}
					return live
				}()},
				{name: "all-dead", live: make([]bool, p.df())},
			} {
				t.Run(tc.name, func(t *testing.T) {
					idx := &Index{liveOrd: []docBitset{liveBits(tc.live...)}}
					require.Equal(t, materializedLiveDF(p, liveBits(tc.live...)), idx.liveTermDF(0, p))
				})
			}
		})
	}
}

// TestLiveTermDFLoadedDirtyAtBlockEdges makes the loaded dirty walk observe
// live ordinals immediately before, at, and after posting-block boundaries.
// The expected count comes from the materialized reference, while the loaded
// posting keeps docIDs compressed.  This case proves boundary correctness;
// TestLiveTermDFLoadedDirtyDoesNotAllocateByDF provides the independent
// allocation/streaming evidence for the O(BlockSize) dirty walk.
func TestLiveTermDFLoadedDirtyAtBlockEdges(t *testing.T) {
	p := makeLiveDFPostings(2*BlockSize+3, true)
	live := make([]bool, p.df())
	for _, ord := range []int{BlockSize - 1, BlockSize, 2 * BlockSize, 2*BlockSize + 2} {
		live[ord] = true
	}
	idx := &Index{liveOrd: []docBitset{liveBits(live...)}}

	require.Nil(t, p.docIDs, "loaded postings must stay compressed during the DF walk")
	require.Equal(t, materializedLiveDF(p, liveBits(live...)), idx.liveTermDF(0, p))
	require.Equal(t, 4, idx.liveTermDF(0, p))
}

func TestLiveTermDFFullyLiveDoesNotDecode(t *testing.T) {
	// No block directory or bytes: the only valid operation is the fully-live raw-df path.
	p := &termPostings{ndoc: 2*BlockSize + 3}
	idx := &Index{liveOrd: []docBitset{nil}}
	require.Equal(t, p.ndoc, idx.liveTermDF(0, p))
}

func TestLiveTermDFTruncatedBlockDoesNotPanic(t *testing.T) {
	p := &termPostings{
		ndoc:         3,
		blockData:    []byte{1}, // one valid doc gap; the remaining two are truncated
		blockOff:     []int64{0, 1},
		blockLastDoc: []int64{3},
	}
	idx := &Index{liveOrd: []docBitset{liveBits(false, true, true)}}
	require.Equal(t, 1, idx.liveTermDF(0, p))

	var docs [BlockSize]int64
	var tfs [BlockSize]uint8
	require.Equal(t, 1, p.fillBlock(0, docs[:], tfs[:]), "partial doc decode must preserve fillBlock's safe fallback")
}

var liveDFSink int

func TestLiveTermDFLoadedDirtyDoesNotAllocateByDF(t *testing.T) {
	p := makeLiveDFPostings(32*BlockSize+1, true)
	live := make([]bool, p.df())
	for i := range live {
		live[i] = i%5 != 0
	}
	idx := &Index{liveOrd: []docBitset{liveBits(live...)}}
	want := materializedLiveDF(p, liveBits(live...))
	require.Equal(t, want, idx.liveTermDF(0, p))

	allocs := testing.AllocsPerRun(100, func() {
		liveDFSink = idx.liveTermDF(0, p)
	})
	require.Zero(t, allocs)
	require.Equal(t, want, liveDFSink)
}

func BenchmarkLiveTermDF(b *testing.B) {
	for _, n := range []int{1_000, 10_000, 50_000, 200_000} {
		for _, loaded := range []bool{false, true} {
			kind := "build"
			if loaded {
				kind = "loaded"
			}
			p := makeLiveDFPostings(n, loaded)
			for _, dirty := range []bool{false, true} {
				state := "clean"
				var live []bool
				if dirty {
					state = "dirty"
					live = make([]bool, n)
					for i := range live {
						live[i] = i%7 != 0
					}
				}
				idx := &Index{liveOrd: []docBitset{liveBits(live...)}}
				for _, terms := range []int{1, 2, 4, 8} {
					prefix := fmt.Sprintf("df=%d/%s/%s/terms=%d", n, kind, state, terms)
					b.Run(prefix+"/stream", func(b *testing.B) {
						b.ReportAllocs()
						for i := 0; i < b.N; i++ {
							for term := 0; term < terms; term++ {
								liveDFSink = idx.liveTermDF(0, p)
							}
						}
					})
					b.Run(prefix+"/materialized-oracle", func(b *testing.B) {
						b.ReportAllocs()
						for i := 0; i < b.N; i++ {
							for term := 0; term < terms; term++ {
								liveDFSink = materializedLiveDF(p, liveBits(live...))
							}
						}
					})
				}
			}
		}
	}
}

// Liveness compares loaded uuid pks by value, as the decoded keys did: copies
// stored as differently cased text are one pk, and a delete hides either form.
func TestResolveUuidPkByValue(t *testing.T) {
	const upper = "6BA7B810-9DAD-11D1-80B4-00C04FD430C8"
	load := func(id, pk string, recency int64) *Segment {
		b := NewBuilder(id, int32(types.T_uuid))
		require.NoError(t, b.Add("x", 0, pk))
		seg, err := b.Finish()
		require.NoError(t, err)
		loaded := loadDAATTestSegment(t, seg)
		loaded.Recency = recency
		return loaded
	}
	old, cur := load("a", upper, 1), load("b", strings.ToLower(upper), 2)
	idx := NewIndex([]*Segment{old, cur}, nil)
	require.EqualValues(t, 1, idx.globalN)
	require.False(t, idx.isLive(0, 0))
	require.True(t, idx.isLive(1, 0))

	u, err := types.ParseUuid(upper)
	require.NoError(t, err)
	idx = NewIndex([]*Segment{load("c", upper, 1)}, map[any]int64{u: 2})
	require.Zero(t, idx.globalN)

	// a build-side copy given as uppercase text is the same pk
	b := NewBuilder("d", int32(types.T_uuid))
	require.NoError(t, b.Add("x", 0, upper))
	built, err := b.Finish()
	require.NoError(t, err)
	idx = NewIndex([]*Segment{built, cur}, nil)
	require.EqualValues(t, 1, idx.globalN)
	require.False(t, idx.isLive(0, 0))
}

// A delete key of another Go type names no pk, and pks whose bytes cannot be read
// are not hidden by any delete.
func TestResolveDeleteKeys(t *testing.T) {
	intSeg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{{1, "x", nil}}))
	require.EqualValues(t, 1, NewIndex([]*Segment{intSeg}, map[any]int64{"1": 2}).globalN)
	require.Zero(t, NewIndex([]*Segment{intSeg}, map[any]int64{int64(1): 2}).globalN)

	b := NewBuilder("v", int32(types.T_varchar))
	require.NoError(t, b.Add("x", 0, ""))
	vSeg := loadedSeg(t, b)
	require.EqualValues(t, 1, NewIndex([]*Segment{vSeg}, map[any]int64{int64(7): 2}).globalN)
	require.Zero(t, NewIndex([]*Segment{vSeg}, map[any]int64{"": 2}).globalN)

	b = NewBuilder("u", int32(types.T_uuid))
	require.NoError(t, b.Add("x", 0, "6ba7b810-9dad-11d1-80b4-00c04fd430c8"))
	require.NoError(t, b.Add("x", 0, "6ba7b811-9dad-11d1-80b4-00c04fd430c8"))
	uSeg := loadedSeg(t, b)
	raw, err := uSeg.pkContent(1)
	require.NoError(t, err)
	raw[0] = 'z' // the second pk no longer parses
	require.Nil(t, uSeg.pk(1))
	for _, key := range []any{"", "z", string(raw)} {
		require.EqualValues(t, 2, NewIndex([]*Segment{uSeg}, map[any]int64{key: 2}).globalN, "%q", key)
	}
}
