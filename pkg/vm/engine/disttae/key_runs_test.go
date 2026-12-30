// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// An object is marked exactly if it is sorted and no other object reaches into
// the inside of its range.
func TestExclusiveKeyRangesAgainstAllPairs(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	marked := 0
	for range 3000 {
		ranges := make([]keyRange, 1+rnd.IntN(8))
		for i := range ranges {
			ranges[i].id[0] = byte(i + 1)
			ranges[i].lo = rnd.Int64N(30)
			ranges[i].hi = ranges[i].lo + rnd.Int64N(6)
			ranges[i].sorted = rnd.IntN(8) != 0
		}
		want := map[types.Objectid]struct{}{}
		for i, r := range ranges {
			ok := r.sorted && r.lo < r.hi
			for j, o := range ranges {
				ok = ok && (i == j || o.hi <= r.lo || o.lo >= r.hi)
			}
			if ok {
				want[r.id] = struct{}{}
			}
		}
		marked += len(want)
		require.Equal(t, want, exclusiveKeyRanges(ranges), "%v", ranges)
	}
	require.Positive(t, marked)
}

func TestLeadingIntegerKeepsOrder(t *testing.T) {
	encode := func(put func(p *types.Packer)) []byte {
		p := types.NewPacker()
		defer p.Close()
		put(p)
		p.EncodeInt32(7)
		return append([]byte(nil), p.Bytes()...)
	}
	last := int64(math.MinInt64)
	for i, v := range []int64{math.MinInt64, -300, -1, 0, 1, 255, 1 << 40, math.MaxInt64} {
		got, ok := leadingInteger(encode(func(p *types.Packer) { p.EncodeInt64(v) }), types.T_int64)
		require.True(t, ok)
		require.True(t, i == 0 || got > last)
		last = got
	}
	last = math.MinInt64
	for i, v := range []uint64{0, 1, 255, 1<<63 - 1, 1 << 63, math.MaxUint64} {
		got, ok := leadingInteger(encode(func(p *types.Packer) { p.EncodeUint64(v) }), types.T_uint64)
		require.True(t, ok)
		require.True(t, i == 0 || got > last)
		last = got
	}
	for _, key := range [][]byte{nil, {}, encode(func(p *types.Packer) { p.EncodeStringType([]byte("a")) })} {
		_, ok := leadingInteger(key, types.T_int64)
		require.False(t, ok)
	}
	_, ok := leadingInteger(encode(func(p *types.Packer) { p.EncodeInt32(1) }), types.T_int64)
	require.False(t, ok)
}

func TestKeyRunsLookIsShort(t *testing.T) {
	for _, c := range []struct {
		scanBlocks, objects int
		want                bool
	}{
		{keyRunMinBlocks - 1, 1, false},
		{keyRunMinBlocks, 1, true},
		{keyRunMinBlocks, keyRunMinBlocks * keyRunObjectsPerBlock, true},
		{keyRunMinBlocks, keyRunMinBlocks*keyRunObjectsPerBlock + 1, false},
		{1 << 30, keyRunMaxObjects, true},
		{1 << 30, keyRunMaxObjects + 1, false},
	} {
		require.Equal(t, c.want, keyRunsWorthLook(c.scanBlocks, c.objects), "%+v", c)
	}
}

func TestKeyRunsProofScope(t *testing.T) {
	ts := timestamp.Timestamp{PhysicalTime: 42}
	proof := &engine.KeyRunProof{TableID: 7, Snapshot: ts, Objects: map[types.Objectid]struct{}{{1}: {}}}
	require.Equal(t, proof.Objects, snapshotKeyRuns(proof, 7, ts, false))
	require.Nil(t, snapshotKeyRuns(proof, 8, ts, false))
	require.Nil(t, snapshotKeyRuns(proof, 7, ts.Next(), false))
	require.Nil(t, snapshotKeyRuns(proof, 7, ts, true))
}
