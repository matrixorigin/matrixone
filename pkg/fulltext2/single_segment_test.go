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
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func TestCleanSingleSegmentAllocations(t *testing.T) {
	b := NewBuilder("alloc", int32(types.T_varchar))
	for i := range 32768 {
		require.NoError(t, b.Add("alpha", 0, []byte(fmt.Sprint(i))))
	}
	seg := loadedSeg(t, b)
	defer seg.Free()
	allocs := testing.AllocsPerRun(5, func() {
		idx := NewIndex([]*Segment{seg}, nil)
		if idx.globalN != 32768 || idx.globalAvgDocLen != 1 || idx.liveOrd[0] != nil {
			t.Fatal("expected all docs live")
		}
	})
	require.Less(t, allocs, float64(20), "clean load must avoid the full resolution map")
}

func TestRepeatedTokenAllocations(t *testing.T) {
	b := NewBuilder("tokens", int32(types.T_varchar))
	var pk any = []byte("long repeated primary key")
	require.NoError(t, b.Add("alpha", 0, pk))
	allocs := testing.AllocsPerRun(10, func() {
		// Reuse the token slices to isolate ordinal lookup.
		b.docs[0].Terms = b.docs[0].Terms[:0]
		b.docs[0].Positions = b.docs[0].Positions[:0]
		for i := range 128 {
			if err := b.Add("beta", int32(i), pk); err != nil {
				t.Fatal(err)
			}
		}
	})
	require.Less(t, allocs, float64(5), "repeated tokens must not re-box the PK")
}

func TestBuilderReusedKeyLiveness(t *testing.T) {
	b := NewBuilder("reuse", int32(types.T_varchar), WithIncludeTypes([]int32{int32(types.T_int64)}))
	key := []byte("a")
	b.SetDoc(key, []WordPos{{Word: "x"}, {Word: "y", Pos: 2}}, []any{int64(10)})
	key[0] = 'b'
	require.NoError(t, b.Add("z", 0, key))
	require.NoError(t, b.Add("w", 2, key))
	b.SetInclude(key, []any{int64(20)})
	key[0] = 'a'
	b.SetDoc(key, nil, []any{int64(30)})
	key[0] = 'c'
	require.Equal(t, 2, b.NumPostings())
	require.Equal(t, int64(20), b.NumDataBytes()) // 2 pk + 2 terms ("z","w") + 16 include
	require.Equal(t, []int32{0, 2}, b.docs[1].Positions)
	require.Equal(t, []string{"z", "w"}, b.docs[1].Terms)
	require.ErrorContains(t, b.Add("", 3, key), "fulltext2 builder: empty word")
	require.Equal(t, 2, b.NumDocs())
	seg := loadedSeg(t, b)
	defer seg.Free()
	seg.Recency = 7
	require.Equal(t, []any{int64(30)}, seg.decodeInclude(0))
	require.Equal(t, []any{int64(20)}, seg.decodeInclude(1))
	base := NewBuilder("base", int32(types.T_varchar))
	require.NoError(t, base.Add("x", 0, []byte("a")))
	old := loadedSeg(t, base)
	defer old.Free()
	old.Recency = 7
	del := map[any]int64{"b": 7}
	for _, tail := range []bool{false, true} {
		seg.isStoredBase = !tail
		idx := NewIndex([]*Segment{seg}, del)
		require.True(t, idx.isLive(0, 0))
		require.Equal(t, tail, idx.isLive(0, 1))
		if tail {
			require.Equal(t, int64(2), idx.globalN)
			require.Equal(t, 1.0, idx.globalAvgDocLen)
		} else {
			require.Equal(t, int64(1), idx.globalN)
			require.Zero(t, idx.globalAvgDocLen)
		}
		for i, segs := range [][]*Segment{{seg, old}, {old, seg}} {
			idx = NewIndex(segs, del)
			wins := tail && i == 0
			require.Equal(t, wins, idx.isLive(i, 0))
			require.Equal(t, !wins, idx.isLive(1-i, 0))
			require.Equal(t, tail, idx.isLive(i, 1))
			require.Equal(t, !wins, idx.newGlobalStats().df("x") == 1)
		}
	}
	key[0] = 'b'
	require.NoError(t, b.Add("later", 4, key))
	require.Equal(t, []int32{0, 2, 4}, b.docs[1].Positions)
	require.Equal(t, 2, b.NumDocs())
}

func TestSingleSegmentDuplicateKeys(t *testing.T) {
	seg, err := BuildSegmentFromTokenized("dup", int32(types.T_varchar), []TokenizedDoc{
		{Pk: "a", Terms: []string{"alpha"}}, {Pk: []byte("b")}, {Pk: []byte("a"), Terms: []string{"beta", "gamma"}},
	})
	require.NoError(t, err)
	blob, err := seg.Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize("dup", bytes.NewReader(blob))
	require.NoError(t, err)
	defer loaded.Free()
	for _, s := range []*Segment{seg, loaded} {
		idx := NewIndex([]*Segment{s}, nil)
		require.Equal(t, int64(2), idx.globalN)
		require.Equal(t, 0.5, idx.globalAvgDocLen)
		require.True(t, idx.isLive(0, 0))
		require.True(t, idx.isLive(0, 1))
		require.False(t, idx.isLive(0, 2))
		require.Zero(t, idx.newGlobalStats().df("beta"))
	}
}

func TestCleanSingleSegmentParity(t *testing.T) {
	b := NewBuilder("parity", int32(types.T_int64), WithIncludeTypes([]int32{int32(types.T_int64)}))
	for i := range int64(1200) {
		words := []WordPos{{Word: "alpha"}, {Word: "beta", Pos: 6}}
		if i%8 == 0 {
			words = nil
		}
		b.SetDoc(i, words, []any{i + 1})
	}
	seg := loadedSeg(t, b)
	defer seg.Free()
	seg.AvgDocLen = 99
	clean := NewIndex([]*Segment{seg}, nil)
	require.Equal(t, 1.75, seg.AvgDocLen)
	// An absent tombstone forces the general resolver with identical visibility.
	ref := NewIndex([]*Segment{seg}, map[any]int64{int64(-1): 2})
	require.Equal(t, ref.liveOrd, clean.liveOrd)
	require.Equal(t, ref.globalN, clean.globalN)
	require.Equal(t, ref.globalAvgDocLen, clean.globalAvgDocLen)
	require.Equal(t, 1050, clean.newGlobalStats().df("alpha"))
	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		for _, k := range []int{7, 1000} {
			query := func(idx *Index) []Result {
				hits, err := idx.SearchQuery([]byte("alpha beta"), false, ParserDefault, algo, k, nil)
				require.NoError(t, err)
				require.Len(t, hits, k)
				return hits
			}
			a, c := query(ref), query(clean)
			for i := range a {
				require.Equal(t, a[i].Pk, c[i].Pk)
				require.Equal(t, math.Float32bits(a[i].Score), math.Float32bits(c[i].Score))
				require.Equal(t, []any{c[i].Pk.(int64) + 1}, c[i].Include)
			}
		}
		stream := func(idx *Index) []Result {
			var hits []Result
			err := idx.StreamQuery([]byte("alpha beta"), false, ParserDefault, algo, nil, true, func(out *vectorindex.SearchOutput) error {
				defer PutColumnBuffer(out.Keys)
				inc := int64ColumnBuffer(out.Include[0])
				for i, pk := range int64ColumnBuffer(out.Keys) {
					hits = append(hits, Result{Pk: pk, Score: out.Dists[i], Include: []any{inc[i]}})
				}
				return nil
			})
			require.NoError(t, err)
			require.Len(t, hits, 1050)
			return hits
		}
		require.Equal(t, stream(ref), stream(clean))
	}
}

func BenchmarkSingleSegment(b *testing.B) {
	seg, cs := benchWandSegment(b, 32768, 32)
	b.Run("Resolve", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			NewIndex([]*Segment{seg}, nil)
		}
	})
	b.Run("Build", func(b *testing.B) {
		keys := make([]any, 256)
		for i := range keys {
			keys[i] = []byte(fmt.Sprintf("document-%08d", i))
		}
		b.ReportAllocs()
		for b.Loop() {
			builder := NewBuilder("build", int32(types.T_varchar))
			for _, pk := range keys {
				for i := range 128 {
					if err := builder.Add("token", int32(i), pk); err != nil {
						b.Fatal(err)
					}
				}
			}
		}
	})
	idx := NewIndex([]*Segment{seg}, nil)
	b.Run("Top1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits, err := idx.SearchBoolean(BoolQuery{should: cs}, BM25, 1000, nil)
			if err != nil || len(hits) != 1000 {
				b.Fatal(len(hits), err)
			}
		}
	})
}

// The decoder canonicalizes UUID spellings. After the first key, invalid UUID
// text resolves to nil. Raw bytes alone cannot prove uniqueness in either case.
func TestSingleSegmentDecodedUUIDs(t *testing.T) {
	const id = "550e8400-e29b-41d4-a716-446655440000"
	seg, err := BuildSegmentFromTokenized("uuid", int32(types.T_uuid), []TokenizedDoc{
		{Pk: id, Terms: []string{"first"}}, {Pk: "550E8400-E29B-41D4-A716-446655440000"},
		{Pk: "bad", Terms: []string{"second"}}, {Pk: "invalid"},
	})
	require.NoError(t, err)
	raw, err := seg.encodeDocmap()
	require.NoError(t, err)
	loaded := &Segment{}
	require.NoError(t, loaded.decodeDocmap(raw))
	idx := NewIndex([]*Segment{loaded}, nil)
	for ord, want := range []bool{true, false, true, false} {
		require.Equal(t, want, idx.isLive(0, int64(ord)))
	}
	require.Equal(t, int64(2), idx.globalN)
	require.Equal(t, 1.0, idx.globalAvgDocLen)
}
