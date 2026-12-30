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

//go:build arm64 && go1.27 && goexperiment.simd

package bloomfilter

import (
	"bytes"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// The only missing bit is bit 31 of word 0. Key -63 needs it and key 0
// does not. Comparing after narrowing would let both keys through.
func TestBlockedFilterFourKeyMasks(t *testing.T) {
	var blocks [1][8]uint32
	for i := range blocks[0] {
		blocks[0][i] = math.MaxUint32
	}
	blocks[0][0] &^= 1 << 31

	// Exercise all sixteen match patterns in groups of four, followed
	// by a partial group. Check both sides of the dispatch boundary too.
	var keys [64 + 3]int64
	var want [len(keys)]byte
	for i := range keys {
		want[i] = byte((i / 4) >> (i % 4) & 1)
		if want[i] == 0 {
			keys[i] = -63
		}
	}
	for _, n := range []int{blockedFilterMinFourKeys - 1, blockedFilterMinFourKeys, blockedFilterMinFourKeys + 1, 64, 65, 66, 67} {
		out := bytes.Repeat([]byte{0xff}, n+2)
		blockedFilterTestKeys(blocks[:], keys[:n], out[1:n+1])
		require.Equal(t, want[:n], out[1:n+1], "keys=%d", n)
		require.Equal(t, byte(0xff), out[0])
		require.Equal(t, byte(0xff), out[n+1])
	}
}

// TestSelectedInto gathers up to 256 keys per call. Exercise the dispatch
// boundary both in the first chunk and after a full chunk.
func TestBlockedFilterSelectedProbeBoundaries(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	f := newTestBlockedFilter(t, 1024)

	const n = 256 + 41
	var values [2 * n]int64
	var rows, keys [n]int64
	for i := range rows {
		rows[i] = int64(2*i + 1)
		keys[i] = -int64(i + 1)
		values[rows[i]] = keys[i]
		if i%3 != 0 {
			blockedFilterAddScalar(f.blocks, keys[i:i+1], nil)
		}
	}
	isNull := func(row int) bool { return row%11 == 0 }
	v := blockedFilterVector(t, mp, types.T_int64, values[:], isNull)
	var want [n]byte
	blockedFilterTestKeysScalar(f.blocks, keys[:], want[:])
	for i, row := range rows {
		if isNull(int(row)) {
			want[i] = 0
		}
	}

	for _, count := range []int{39, 40, 41, 255, 256, 257, 295, 296, 297} {
		got := bytes.Repeat([]byte{0xff}, count+2)
		require.True(t, f.TestSelectedInto(v, rows[:count], got[1:count+1]))
		require.Equal(t, want[:count], got[1:count+1], "selected=%d", count)
		require.Equal(t, byte(0xff), got[0])
		require.Equal(t, byte(0xff), got[count+1])
	}
}
