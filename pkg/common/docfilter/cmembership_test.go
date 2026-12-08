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

package docfilter

import (
	"context"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestCMembershipOf(t *testing.T) {
	m, err := CMembershipOf(nil)
	require.NoError(t, err)
	require.Equal(t, CMembership{}, m)

	mp := mpool.MustNewZero()
	keys := buildIntVec(t, mp, types.T_int64.ToType(), []int64{3, 9, 27}, nil)
	defer keys.Free(mp)

	// a C-built membership is accepted
	f, err := NewForC(keys, nil)
	require.NoError(t, err)
	m, err = CMembershipOf(f)
	require.NoError(t, err)
	require.Equal(t, f.(CFilter).CHandle(), m.Handle)
	f.Free()
	// a freed one is invalid: an error, not no membership
	_, err = CMembershipOf(f)
	require.ErrorContains(t, err, "invalid (non-nil) membership filter")

	// a Go-owned sorted64 is not a C membership
	payload, err := BuildSorted64Bytes(keys)
	require.NoError(t, err)
	gf, err := NewSorted64Filter(payload)
	require.NoError(t, err)
	defer gf.Free()
	_, err = CMembershipOf(gf)
	require.ErrorContains(t, err, "is not built in C memory")
}

// NewForC picks cbitmap first, then the smaller estimate of CRoaring and a C sorted64;
// the estimate is reserved before the build and released by the last Free.
func TestNewForCPicksByEstimate(t *testing.T) {
	mp := mpool.MustNewZero()
	keys := func(n int, step int64) ([]int64, func()) {
		values := make([]int64, n)
		for i := range values {
			values[i] = 7 + int64(i)*step
		}
		return values, func() {}
	}
	for _, tc := range []struct {
		name string
		step int64
		kind byte
	}{
		{"dense", 1, TagCbitmap},
		{"one key every 100", 100, TagCRoaring},
		{"one key every 2^32", 1 << 32, TagSorted64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values, _ := keys(10000, tc.step)
			v := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
			defer v.Free(mp)
			admission := &recordingMemoryAdmission{grant: true}
			f, err := NewForC(v, admission)
			require.NoError(t, err)
			cf, ok := f.(CFilter)
			require.True(t, ok)
			require.Equal(t, tc.kind, cf.CKind())
			require.NotNil(t, cf.CHandle())
			require.True(t, f.Exact())
			require.Len(t, admission.acquired, 1)
			require.Positive(t, admission.acquired[0])
			for i, value := range values {
				if i%997 == 0 {
					require.True(t, f.Test(rawInt64(value)), "key %d", value)
					if tc.step > 1 {
						require.False(t, f.Test(rawInt64(value+1)), "key %d", value+1)
					}
				}
			}
			require.False(t, f.Test(rawInt64(values[len(values)-1]+1)))
			require.False(t, f.Test(rawInt64(values[0]-1)))
			m, err := CMembershipOf(f)
			require.NoError(t, err)
			require.Equal(t, tc.kind, m.Kind)

			shared := f.Share()
			f.Free()
			require.Empty(t, admission.released, "a shared filter keeps its reservation")
			shared.Free()
			require.Equal(t, admission.acquired, admission.released)
		})
	}
}

// A denied reservation fails the build; nothing is allocated or kept.
func TestNewForCAdmissionDenied(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 1 << 40, 1 << 50}, nil)
	defer v.Free(mp)
	admission := &recordingMemoryAdmission{grant: false}
	_, err := NewForC(v, admission)
	var denied *MemoryAdmissionError
	require.ErrorAs(t, err, &denied)
	require.Empty(t, admission.released)
}

func rawInt64(v int64) []byte {
	b := make([]byte, 8)
	for i := 0; i < 8; i++ {
		b[i] = byte(uint64(v) >> (8 * i))
	}
	return b
}

// The cuVS mask takes only the three exact C memberships: a C bloom filter is an error.
func TestCExactMembershipOf(t *testing.T) {
	mp := mpool.MustNewZero()
	keys := buildIntVec(t, mp, types.T_int64.ToType(), []int64{3, 9, 1 << 40}, nil)
	defer keys.Free(mp)
	f, err := NewForC(keys, nil)
	require.NoError(t, err)
	defer f.Free()
	m, err := CExactMembershipOf(f)
	require.NoError(t, err)
	require.Equal(t, f.(CFilter).CKind(), m.Kind)

	words := vector.NewVec(types.T_varchar.ToType(), mp)
	defer words.Free(mp)
	require.NoError(t, vector.AppendBytes(words, []byte("k"), false, mp))
	payload, err := Build(words)
	require.NoError(t, err)
	bloom, err := New(payload)
	require.NoError(t, err)
	defer bloom.Free()
	_, err = CMembershipOf(bloom)
	require.NoError(t, err, "usearch accepts a C bloom filter")
	_, err = CExactMembershipOf(bloom)
	require.ErrorContains(t, err, "not a bloom filter")
}

// CExactMembershipKeys reads the distinct non-NULL keys of every C exact kind in
// ascending order; nil, bloom and Go-owned filters are errors.
func TestCExactMembershipKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	orig := CbitmapUseOffset
	defer func() { CbitmapUseOffset = orig }()
	for _, tc := range []struct {
		name   string
		offset bool
		values []int64
		nulls  map[int]bool
		kind   byte
	}{
		{"cbitmap offset", true, []int64{1000, 1063, 1064, 1127, 1003, 1000, 1130}, map[int]bool{6: true}, TagCbitmap},
		{"cbitmap no offset", false, []int64{0, 63, 64, 65, 127, 128, 5}, nil, TagCbitmap},
		{"croaring", true, sparseRange(0, 300000, 100), nil, TagCRoaring},
		{"sorted64", true, []int64{-1, 3, 1 << 40, 3, 2 << 40, -7}, map[int]bool{3: true}, TagSorted64},
		{"empty", true, nil, nil, 0},
		{"all null", true, []int64{1, 2}, map[int]bool{0: true, 1: true}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			CbitmapUseOffset = tc.offset
			v := buildIntVec(t, mp, types.T_int64.ToType(), tc.values, tc.nulls)
			defer v.Free(mp)
			f, err := NewForC(v, nil)
			require.NoError(t, err)
			defer f.Free()
			if tc.kind != 0 {
				require.Equal(t, tc.kind, f.(CFilter).CKind())
			}
			want := []uint64{}
			seen := map[uint64]bool{}
			for i, x := range tc.values {
				if !tc.nulls[i] && !seen[uint64(x)] {
					seen[uint64(x)] = true
					want = append(want, uint64(x))
				}
			}
			slices.Sort(want)
			got, err := CExactMembershipKeys(f)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}

	_, err := CExactMembershipKeys(nil)
	require.ErrorContains(t, err, "no membership")

	words := vector.NewVec(types.T_varchar.ToType(), mp)
	defer words.Free(mp)
	require.NoError(t, vector.AppendBytes(words, []byte("k"), false, mp))
	bloom, err := New(must(Build(words)))
	require.NoError(t, err)
	defer bloom.Free()
	_, err = CExactMembershipKeys(bloom)
	require.ErrorContains(t, err, "not a bloom filter")

	keys := buildIntVec(t, mp, types.T_int64.ToType(), []int64{3, 9}, nil)
	defer keys.Free(mp)
	gf, err := NewSorted64Filter(must(BuildSorted64Bytes(keys)))
	require.NoError(t, err)
	defer gf.Free()
	_, err = CExactMembershipKeys(gf)
	require.ErrorContains(t, err, "is not built in C memory")
}

func sparseRange(from, to, step int64) []int64 {
	var keys []int64
	for k := from; k < to; k += step {
		keys = append(keys, k)
	}
	return keys
}

// NewForCVectors chooses the representation from the distinct count, so repeated keys
// and NULLs across vectors build the same set NewForCKeys builds for the unique keys.
func TestNewForCVectorsMatchesUniqueKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name string
		step int64
		kind byte
	}{
		{"dense", 1, TagCbitmap},
		{"one key every 100", 100, TagCRoaring},
		{"one key every 2^32", 1 << 32, TagSorted64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([]int64, 5000)
			for i := range values {
				values[i] = 7 + int64(i)*tc.step
			}
			first := buildIntVec(t, mp, types.T_int64.ToType(), values[:3000], nil)
			defer first.Free(mp)
			second := buildIntVec(t, mp, types.T_int64.ToType(), append(append([]int64(nil), values[2000:]...), 0), map[int]bool{3000: true})
			defer second.Free(mp)
			admission := &recordingMemoryAdmission{grant: true}
			f, err := NewForCVectors(context.Background(), []*vector.Vector{first, second}, uint64(len(values)), admission)
			require.NoError(t, err)
			require.Equal(t, tc.kind, f.(CFilter).CKind())
			for _, value := range values {
				require.True(t, f.Test(types.EncodeFixed(value)))
			}
			require.False(t, f.Test(types.EncodeFixed(int64(0))), "a NULL is not a key")
			require.False(t, f.Test(types.EncodeFixed(int64(6))))
			require.Len(t, admission.acquired, 1)
			shared := TryShare(f)
			require.NotNil(t, shared)
			f.Free()
			require.Empty(t, admission.released)
			shared.Free()
			require.Equal(t, admission.acquired, admission.released)
			require.Nil(t, TryShare(f))
		})
	}

	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1}, nil)
	defer v.Free(mp)
	_, err := NewForCVectors(context.Background(), []*vector.Vector{v}, 1, &recordingMemoryAdmission{})
	var admissionErr *MemoryAdmissionError
	require.ErrorAs(t, err, &admissionErr)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = NewForCVectors(ctx, []*vector.Vector{v}, 1, nil)
	require.ErrorIs(t, err, context.Canceled)
}

// The tagged bytes of every producer filter reconstruct the same membership.
func TestMarshalProducerFilters(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, step := range []int64{1, 100, 1 << 32} {
		values := make([]int64, 5000)
		for i := range values {
			values[i] = 7 + int64(i)*step
		}
		v := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
		f, err := NewForC(v, nil)
		require.NoError(t, err)
		data, err := MarshalWithMemoryAdmission(f, nil)
		require.NoError(t, err)
		require.Equal(t, f.(CFilter).CKind(), data[0])
		g, err := New(data)
		require.NoError(t, err)
		for _, value := range values {
			require.True(t, g.Test(types.EncodeFixed(value)))
		}
		require.False(t, g.Test(types.EncodeFixed(int64(6))))
		g.Free()

		bloom, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, uint64(len(values)), nil)
		require.NoError(t, err)
		require.False(t, bloom.Exact())
		data, err = MarshalWithMemoryAdmission(bloom, nil)
		require.NoError(t, err)
		require.Equal(t, TagBloom, data[0])
		g, err = New(data)
		require.NoError(t, err)
		require.True(t, g.Test(types.EncodeFixed(values[0])))
		g.Free()
		bloom.Free()
		f.Free()
		v.Free(mp)
	}
	_, err := MarshalWithMemoryAdmission(nil, nil)
	require.Error(t, err)
}
