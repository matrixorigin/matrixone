// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package docfilter

import (
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestBloomKeysReviewConstantCount(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name     string
		constant bool
	}{{"flat_control", false}, {"constant", true}} {
		t.Run(tc.name, func(t *testing.T) {
			var v *vector.Vector
			if tc.constant {
				var err error
				v, err = vector.NewConstBytes(types.T_varchar.ToType(), []byte("same"), 4, mp)
				require.NoError(t, err)
			} else {
				v = buildVarcharVec(t, mp, []string{"same", "same", "same", "same"})
			}
			defer v.Free(mp)
			b := NewBloomKeys(7, 0, nil)
			require.NoError(t, b.Add(v))
			f, count, err := b.Build()
			require.NoError(t, err)
			defer f.Free()
			require.True(t, f.Test([]byte("same")))
			require.EqualValues(t, 4, count)
		})
	}
}

func TestBloomKeysReviewHashAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildVarcharVec(t, mp, []string{"x"})
	defer v.Free(mp)
	for _, tc := range []struct {
		name string
		adds int
	}{{"first_allocation_control", 1}, {"growth", 2000}} {
		t.Run(tc.name, func(t *testing.T) {
			a := &peakMemoryAdmission{}
			b := NewBloomKeys(7, 0, a)
			defer b.Free()
			for i := 0; i < tc.adds; i++ {
				require.NoError(t, b.Add(v))
				if held := int64(cap(b.parts[0]) * 8); a.curr < held {
					t.Fatalf("after %d adds, reserved %d bytes but live hash buffer holds %d bytes", i+1, a.curr, held)
				}
			}
		})
	}
}

func TestBloomKeysReviewFreeReaders(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildVarcharVec(t, mp, []string{"x"})
	defer v.Free(mp)
	for _, tc := range []struct {
		name     string
		parallel bool
	}{{"serial_control", false}, {"parallel", true}} {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < 500; i++ {
				a := &recordingMemoryAdmission{grant: true}
				f, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, 0, a)
				require.NoError(t, err)
				reader := f.Share()
				if tc.parallel {
					start := make(chan struct{})
					var wg sync.WaitGroup
					wg.Add(2)
					go func() { defer wg.Done(); <-start; f.Free() }()
					go func() { defer wg.Done(); <-start; reader.Free() }()
					close(start)
					wg.Wait()
				} else {
					f.Free()
					reader.Free()
				}
				require.Len(t, a.released, 1)
			}
		})
	}
}

func TestBloomKeysReviewNullAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name string
		rows int
	}{{"empty_control", 0}, {"all_null", 100}} {
		t.Run(tc.name, func(t *testing.T) {
			v := vector.NewConstNull(types.T_varchar.ToType(), tc.rows, mp)
			defer v.Free(mp)
			a := &recordingMemoryAdmission{grant: false}
			b := NewBloomKeys(7, 0, a)
			defer b.Free()
			require.NoError(t, b.Add(v))
			f, count, err := b.Build()
			require.NoError(t, err)
			require.Nil(t, f)
			require.Zero(t, count)
		})
	}
}

func TestBloomBuildReleasesAdmissionWhenAllocationPanics(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildVarcharVec(t, mp, []string{"x", "y"})
	defer v.Free(mp)
	visit := func(fn func(*vector.Vector) error) error { return fn(v) }
	builds := []struct {
		name  string
		build func(a MemoryAdmission) (MembershipFilter, error)
	}{
		{"bloom_keys", func(a MemoryAdmission) (MembershipFilter, error) {
			b := NewBloomKeys(7, 0, a)
			if err := b.Add(v); err != nil {
				return nil, err
			}
			f, _, err := b.Build()
			return f, err
		}},
		{"new_bloom", func(a MemoryAdmission) (MembershipFilter, error) { return NewBloom(visit, 2, 0, a) }},
	}
	for _, tc := range builds {
		t.Run(tc.name+"/control", func(t *testing.T) {
			a := &peakMemoryAdmission{}
			f, err := tc.build(a)
			require.NoError(t, err)
			require.True(t, f.Test([]byte("x")))
			require.NotZero(t, a.curr, "the filter holds its reservation")
			f.Free()
			require.Zero(t, a.curr)
		})
		t.Run(tc.name+"/allocation_panics", func(t *testing.T) {
			defer func(p func(uint64, uint32) *bloomfilter.CBloomFilter, s func(uint64, uint32, uint64) *bloomfilter.CBloomFilter) {
				newBloom, newBloomWithSeed = p, s
			}(newBloom, newBloomWithSeed)
			newBloom = func(uint64, uint32) *bloomfilter.CBloomFilter { panic("out of memory") }
			newBloomWithSeed = func(uint64, uint32, uint64) *bloomfilter.CBloomFilter { panic("out of memory") }
			a := &peakMemoryAdmission{}
			require.Panics(t, func() { _, _ = tc.build(a) })
			require.Zero(t, a.curr, "the reservation is returned when the allocation fails")
		})
	}
}

// A bloom filter of a few keys tested against many rows: sized for the probe rows, the
// rows outside the keys expect at most bloomMemberFalsePositives × keys false positives.
func TestBloomKeysSizedForProbeRows(t *testing.T) {
	const members, probeRows = 11, 1_000_000
	mp := mpool.MustNewZero()
	keys := make([]string, members)
	for i := range keys {
		keys[i] = fmt.Sprintf("member-%d", i)
	}
	v := buildVarcharVec(t, mp, keys)
	defer v.Free(mp)
	falsePositives := func(probe uint64) int {
		b := NewBloomKeys(7, probe, nil)
		require.NoError(t, b.Add(v))
		f, count, err := b.Build()
		require.NoError(t, err)
		defer f.Free()
		require.EqualValues(t, members, count)
		for _, k := range keys {
			require.True(t, f.Test([]byte(k)))
		}
		n := 0
		for i := 0; i < probeRows; i++ {
			if f.Test([]byte(fmt.Sprintf("other-%d", i))) {
				n++
			}
		}
		return n
	}
	require.Greater(t, falsePositives(0), 100, "control: probe rows unknown, 0.1% of the rows pass")
	require.Zero(t, falsePositives(probeRows), "sized for the probe rows")
}

func TestBloomShape(t *testing.T) {
	nbits, k, _, ok := bloomShape(750_000, 0)
	require.True(t, ok)
	n2, k2, _, ok := bloomShape(750_000, 750_000)
	require.True(t, ok)
	require.Equal(t, []any{nbits, k}, []any{n2, k2}, "keys as many as the probe rows keep the default rate")
	for _, tc := range []struct{ keys, probeRows uint64 }{
		{11, 1_000_000}, {750_000, 1_000_000}, {100_000, 1_000_000_000}, {1, 1_000_000_000},
	} {
		nbits, k, bytes, ok := bloomShape(tc.keys, tc.probeRows)
		require.True(t, ok)
		require.LessOrEqual(t, k, uint32(bloomMaxHashes))
		p := math.Pow(1-math.Exp(-float64(k)*float64(tc.keys)/float64(nbits)), float64(k))
		require.LessOrEqual(t, p*float64(tc.probeRows), bloomMemberFalsePositives*float64(max(tc.keys, 2))*1.0001,
			"%d keys over %d rows: %d bits, k=%d", tc.keys, tc.probeRows, nbits, k)
		require.Less(t, bytes, int64(64<<20))
	}
}
