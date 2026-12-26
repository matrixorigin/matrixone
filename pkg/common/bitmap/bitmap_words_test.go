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

package bitmap

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// A read-only bitmap over outside words reads them in place, counts only
// the rows below its length, and never writes or frees them.
func TestInitReadOnlyWords(t *testing.T) {
	words := []uint64{1<<0 | 1<<63, 1<<1 | 1<<40, ^uint64(0)}
	var n Bitmap
	n.InitReadOnlyWords(words, 130) // rows 128 and 129 of the last word
	require.True(t, n.IsReadOnly())
	require.Equal(t, int64(130), n.Len())
	require.Equal(t, 6, n.Count(), "bits at or beyond the length are not counted")
	for _, row := range []uint64{0, 63, 65, 104, 128, 129} {
		require.True(t, n.Contains(row), "row %d", row)
	}
	require.False(t, n.Contains(1))
	require.False(t, n.Contains(130))
	require.Panics(t, func() { n.Add(2) })

	// Words past the length are not referenced.
	n.InitReadOnlyWords(words, 64)
	require.Equal(t, 2, n.Count())
	require.Len(t, n.data, 1)

	n.InitReadOnlyWords(nil, 0)
	require.Equal(t, int64(0), n.Len())
	require.Zero(t, n.Count())

	require.Panics(t, func() { n.InitReadOnlyWords(words[:1], 65) }, "too few words")
	require.Panics(t, func() { n.InitReadOnlyWords(words, -1) })
	// Reject an undersized slice before replacing the existing bitmap.
	n.InitReadOnlyWords(words, 64)
	require.Panics(t, func() { n.InitReadOnlyWords(words, math.MaxInt64) })
	require.Equal(t, int64(64), n.Len())
	require.True(t, n.Contains(63))

	n.Free()
	require.Equal(t, []uint64{1<<0 | 1<<63, 1<<1 | 1<<40, ^uint64(0)}, words, "Free leaves the words alone")
}

// TestDirectWords: words are handed out only where word i is Word(i) for
// every row, and never past the words the bitmap has.
func TestDirectWords(t *testing.T) {
	words := []uint64{0b1010, 0b11, 1 << 40}
	view := func(start, end int64) *Bitmap {
		var whole, v Bitmap
		whole.InitReadOnlyWords(words, 192)
		v.InitView(&whole, start, end)
		return &v
	}
	require.Equal(t, words[:2], view(0, 128).DirectWords())
	require.Equal(t, words[:2], view(0, 66).DirectWords())
	require.Equal(t, words[1:2], view(64, 128).DirectWords())
	require.Nil(t, view(0, 65).DirectWords(), "row 65 is set and beyond the length")
	require.Nil(t, view(1, 128).DirectWords(), "starts inside a word")

	// Views without words, of any length.
	for _, n := range []int64{0, 1, 64, math.MaxInt64 - 63, math.MaxInt64 - 62, math.MaxInt64} {
		var v Bitmap
		v.InitView(nil, 0, n)
		require.Empty(t, v.DirectWords(), n)
	}
}
