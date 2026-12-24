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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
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

	n.Free()
	require.Equal(t, []uint64{1<<0 | 1<<63, 1<<1 | 1<<40, ^uint64(0)}, words, "Free leaves the words alone")
}

// PlainWords gives out the words only where reading them equals Word.
func TestPlainWords(t *testing.T) {
	mp := mpool.MustNewZero()
	check := func(name string, n *Bitmap, plain bool) {
		words := n.PlainWords()
		require.Equal(t, plain, words != nil, name)
		for i := range words {
			require.Equal(t, n.Word(i), words[i], "%s word %d", name, i)
		}
		if plain {
			require.Len(t, words, n.NumWords(), name)
		}
	}
	var owned Bitmap
	require.NoError(t, owned.InitWithSize(130, mp))
	for _, row := range []uint64{0, 63, 64, 129} {
		owned.Add(row)
	}
	check("owned", &owned, true)

	var n Bitmap
	n.InitReadOnlyWords([]uint64{1, 1 << 63, 0b11}, 130)
	check("read-only, clean", &n, true)
	n.InitReadOnlyWords([]uint64{1, 1 << 63, 0b111}, 130)
	check("read-only, a bit at Len", &n, false)
	n.InitReadOnlyWords([]uint64{1, 1 << 63, ^uint64(0)}, 128)
	check("read-only, whole words", &n, true)
	n.InitView(&owned, 0, 130)
	check("view from row 0", &n, true)
	n.InitView(&owned, 0, 129)
	check("view that ends inside a word with later rows", &n, false)
	n.InitView(&owned, 1, 130)
	check("shifted view", &n, false)
	n.InitView(&owned, 64, 300)
	check("view longer than its words", &n, false)
	n.InitReadOnlyWords(nil, 0)
	check("empty", &n, false)

	owned.Free()
	require.Zero(t, mp.CurrNB())
}
