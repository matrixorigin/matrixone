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

// Builder API parity with bm25.wand.Builder: NewBuilder(id, pkType) / Add(word, pk)
// / Finish / FinishSegments(capacity), so the two engines can share a core later.
// fulltext2's builder additionally records token POSITIONS (Add order within a doc).
package fulltext2

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// feed adds a doc's tokens in order (mirrors the fulltext2_create per-token Add loop).
// These unit tests use the token index as a synthetic byte position — self-consistent
// with phr() below, which builds consecutive-offset phrase slots. (Real byte positions
// are exercised by the text-based / CJK tests via BuildSegmentFromDocsParser + SearchQuery.)
func feed(t *testing.T, b *Builder, pk any, words ...string) {
	pos := int32(0)
	for _, w := range words {
		require.NoError(t, b.Add(w, pos, pk))
		pos += int32(len(w)) + 1 // byte position of single-space-joined words
	}
}

// phr builds phrase slots for a contiguous term list at the byte offsets a
// single-space-joined query text would tokenize to — matching feed's positions and the
// production query path (tokenizing "a b" → a@0, b@len(a)+1).
func phr(terms ...string) []phraseSlot {
	s := make([]phraseSlot, len(terms))
	pos := int32(0)
	for i, t := range terms {
		s[i] = phraseSlot{term: t, off: pos}
		pos += int32(len(t)) + 1
	}
	return s
}

// TestBuilderSingleSegment: Finish() builds one positional segment; phrase and
// term queries resolve against it.
func TestBuilderSingleSegment(t *testing.T) {
	b := NewBuilder("idx", int32(types.T_int64))
	feed(t, b, int64(0), "quick", "brown", "fox")
	feed(t, b, int64(1), "brown", "fox", "jumps")
	feed(t, b, int64(2), "quick", "red", "fox")
	require.Equal(t, 3, b.NumDocs())

	seg, err := b.Finish()
	require.NoError(t, err)
	idx := NewIndex([]*Segment{seg}, nil)

	// exact phrase "brown fox" is contiguous in docs 0 and 1, not 2.
	require.ElementsMatch(t, []any{int64(0), int64(1)}, resultIDs(idx.SearchPhrase(phr("brown", "fox"), BM25, 10, nil)))
	// single term.
	require.ElementsMatch(t, []any{int64(0), int64(2)}, resultIDs(idx.SearchPhrase(phr("quick"), BM25, 10, nil)))
}

// TestBuilderCapacitySplit: FinishSegments(capacity) splits by contiguous doc-ord
// range into ceil(n/capacity) segments; the merged Index still finds every doc.
func TestBuilderCapacitySplit(t *testing.T) {
	b := NewBuilder("idx", int32(types.T_int64))
	for i := 0; i < 10; i++ {
		feed(t, b, int64(i), "common", "brown")
	}
	segs, err := b.FinishSegments(3) // 10 docs / 3 => 4 segments
	require.NoError(t, err)
	require.Len(t, segs, 4)
	require.Equal(t, int64(3), segs[0].N)
	require.Equal(t, int64(1), segs[3].N) // remainder

	idx := NewIndex(segs, nil)
	got := resultIDs(idx.SearchPhrase(phr("brown"), BM25, 100, nil))
	require.Len(t, got, 10) // all docs across the 4 bases
}

// TestBuilderEmpty: no Add → no segments.
func TestBuilderEmpty(t *testing.T) {
	b := NewBuilder("idx", int32(types.T_int64))
	segs, err := b.FinishSegments(0)
	require.NoError(t, err)
	require.Nil(t, segs)
}

// TestBuilderNumPostings: NumPostings counts term occurrences (one per Add), not docs
// — the memory-correlated seal dimension. Three 2-token docs => 6 postings, 3 docs.
func TestBuilderNumPostings(t *testing.T) {
	b := NewBuilder("idx", int32(types.T_int64))
	feed(t, b, int64(0), "a", "b")
	feed(t, b, int64(1), "c", "d")
	feed(t, b, int64(2), "e", "f")
	require.Equal(t, 3, b.NumDocs())
	require.Equal(t, 6, b.NumPostings())
}

// TestReachedSegmentCap: a segment seals on whichever cap (docs OR postings) is hit
// first, and non-positive caps fall back to the package defaults.
func TestReachedSegmentCap(t *testing.T) {
	// Doc cap fires first: 2 single-token docs reach docCap=2 before postingCap=100.
	b := NewBuilder("d", int32(types.T_int64))
	feed(t, b, int64(0), "x")
	require.False(t, ReachedSegmentCap(b, 2, 100)) // 1 doc / 1 posting
	feed(t, b, int64(1), "y")
	require.True(t, ReachedSegmentCap(b, 2, 100)) // 2 docs => doc cap

	// Posting cap fires first: one long doc crosses postingCap=3 while docCap=100 idle.
	// This is the long-document case a doc-only seal would miss.
	b2 := NewBuilder("p", int32(types.T_int64))
	feed(t, b2, int64(0), "a", "b", "c") // 1 doc, 3 postings
	require.True(t, ReachedSegmentCap(b2, 100, 3))
	require.False(t, ReachedSegmentCap(b2, 100, 4)) // 3 postings < 4

	// Non-positive caps fall back to defaults (both large) — a tiny builder never seals.
	require.False(t, ReachedSegmentCap(b2, 0, 0))
	require.Less(t, int64(b2.NumDocs()), DefaultBuildCapacity)
	require.Less(t, int64(b2.NumPostings()), DefaultPostingCapacity)
}

// TestReachedSegmentCapDataBytes: one-token rows with wide varlena pk/INCLUDE reach neither
// the doc nor posting cap, so the payload-bytes cap must bound them. Also checks the byte
// accounting (varlena pk + INCLUDE, NULL = 0, replace-on-upsert delta).
func TestReachedSegmentCapDataBytes(t *testing.T) {
	// varchar pk (10 B) + one INCLUDE value (5 B) on a single-token doc.
	b := NewBuilder("d", int32(types.T_varchar))
	require.NoError(t, b.Add("tok", 0, "PPPPPPPPPP")) // pk = 10 bytes
	b.SetInclude("PPPPPPPPPP", []any{"IIIII"})        // +5 include bytes
	require.EqualValues(t, 15, b.NumDataBytes())

	// upsert replace supersedes the INCLUDE bytes in lock-step (5 -> 2), pk unchanged.
	b.SetDoc("PPPPPPPPPP", []WordPos{{Word: "tok2", Pos: 0}}, []any{"XX"})
	require.EqualValues(t, 12, b.NumDataBytes()) // 10 pk + 2 include

	// 1 doc / 1 posting: doc & posting caps idle, but the byte cap seals when dataBytes hits it.
	require.False(t, ReachedSegmentCap(b, 0, 0))
	b.dataBytes = DefaultDataBytesCapacity
	require.True(t, ReachedSegmentCap(b, 0, 0))

	// fixed pk (8 B est.) + INCLUDE with a NULL (0) and a 2-byte value.
	b2 := NewBuilder("n", int32(types.T_int64))
	require.NoError(t, b2.Add("t", 0, int64(1)))
	b2.SetInclude(int64(1), []any{nil, "ab"})
	require.EqualValues(t, 10, b2.NumDataBytes()) // 8 pk + 0 + 2
}

func TestBuilderLongTermSegmentCap(t *testing.T) {
	// Share the input string to exercise the real byte cap without allocating 512 MiB.
	const size = 64 << 10
	word := strings.Repeat("a", size)
	const rows = DefaultDataBytesCapacity / size
	for _, path := range []string{"Add", "SetDoc"} {
		t.Run(path, func(t *testing.T) {
			b := NewBuilder("long", int32(types.T_int64))
			for pk := int64(1); pk <= rows; pk++ {
				if path == "Add" {
					require.NoError(t, b.Add(word, 0, pk))
				} else {
					b.SetDoc(pk, []WordPos{{Word: word}}, nil)
				}
				require.Equal(t, pk == rows, ReachedSegmentCap(b, 0, 0), "pk=%d", pk)
			}
			require.Equal(t, rows*(size+8), b.NumDataBytes())
			require.EqualValues(t, rows, b.NumPostings())
		})
	}
}

func TestBuilderReplaceLongTerms(t *testing.T) {
	b := NewBuilder("replace", int32(types.T_int64))
	const pk = int64(1)
	long := strings.Repeat("a", 64<<10)
	shorter := strings.Repeat("中", 43)
	feed(t, b, pk, long, long)
	require.EqualValues(t, 8+2*len(long), b.NumDataBytes())

	for range 2 {
		b.SetDoc(pk, []WordPos{{Word: ""}, {Word: shorter, Pos: 7}}, []any{"ab"})
		require.EqualValues(t, 8+len(shorter)+2, b.NumDataBytes())
		require.Equal(t, 1, b.NumPostings())
		require.Equal(t, []string{shorter}, b.docs[0].Terms)
		require.Equal(t, []int32{7}, b.docs[0].Positions)
		terms := b.docs[0].Terms
		for _, old := range terms[len(terms):cap(terms)] {
			require.Empty(t, old)
		}
	}
	b.SetDoc(pk, []WordPos{{Word: "x"}}, nil)
	require.EqualValues(t, 8, b.NumDataBytes()) // short words fit the posting budget
	require.Equal(t, []string{"x"}, b.docs[0].Terms)
	b.SetDoc(pk, []WordPos{{Word: long}}, nil)
	require.EqualValues(t, 8+len(long), b.NumDataBytes())
	b.SetDoc(pk, nil, nil)
	require.Equal(t, 1, b.NumDocs()) // keep the shadow doc
	require.Zero(t, b.NumPostings())
	require.EqualValues(t, 8, b.NumDataBytes())
	terms := b.docs[0].Terms
	for _, old := range terms[:cap(terms)] {
		require.Empty(t, old)
	}
}

// TestBuilderPostingSplitStreaming: the streaming seal pattern the build paths use —
// ReachedSegmentCap on a posting cap seals a long-document corpus into multiple
// segments even though the doc cap is never reached; the merged Index finds every doc.
func TestBuilderPostingSplitStreaming(t *testing.T) {
	const postingCap = int64(4)
	var segs []*Segment
	cur := NewBuilder("s", int32(types.T_int64))
	seal := func() {
		if cur.NumDocs() == 0 {
			return
		}
		seg, err := cur.Finish()
		require.NoError(t, err)
		segs = append(segs, seg)
		cur = NewBuilder("s", int32(types.T_int64))
	}
	// 6 docs × 2 tokens = 12 postings; docCap huge, postingCap=4 => seal every 2 docs.
	for i := 0; i < 6; i++ {
		feed(t, cur, int64(i), "common", "brown")
		if ReachedSegmentCap(cur, 1_000_000, postingCap) {
			seal()
		}
	}
	seal()
	require.Len(t, segs, 3) // 12 postings / 4 => 3 segments
	idx := NewIndex(segs, nil)
	require.Len(t, resultIDs(idx.SearchPhrase(phr("brown"), BM25, 100, nil)), 6)
}
