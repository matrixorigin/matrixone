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
	"sync"
	"testing"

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
			b := NewBloomKeys(7, nil)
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
			b := NewBloomKeys(7, a)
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
				f, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, a)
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
			b := NewBloomKeys(7, a)
			defer b.Free()
			require.NoError(t, b.Add(v))
			f, count, err := b.Build()
			require.NoError(t, err)
			require.Nil(t, f)
			require.Zero(t, count)
		})
	}
}
