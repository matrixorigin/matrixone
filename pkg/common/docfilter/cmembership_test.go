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

// BloomKeys parts with one size and seed merge into a filter holding every key; their
// reservations follow the filter, and parts with another seed do not merge.
func TestBloomKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	admission := &recordingMemoryAdmission{grant: true}
	vec := func(keys ...string) *vector.Vector {
		v := vector.NewVec(types.T_varchar.ToType(), mp)
		for _, k := range keys {
			require.NoError(t, vector.AppendBytes(v, []byte(k), false, mp))
		}
		require.NoError(t, vector.AppendBytes(v, nil, true, mp))
		return v
	}
	a, b := NewBloomKeys(7, admission), NewBloomKeys(7, admission)
	va, vb := vec("k1", "k2"), vec("k3")
	defer va.Free(mp)
	defer vb.Free(mp)
	require.NoError(t, a.Add(va))
	require.NoError(t, b.Add(vb))
	require.NoError(t, a.Merge(b))
	require.EqualValues(t, 3, a.Keys(), "NULL rows are not added")
	f, added, err := a.Build()
	require.NoError(t, err)
	require.EqualValues(t, 3, added)
	require.False(t, f.Exact())
	for _, k := range []string{"k1", "k2", "k3"} {
		require.True(t, f.Test([]byte(k)))
	}
	require.False(t, f.Test([]byte("k4")))
	require.Len(t, admission.acquired, 3, "two hash buffers and the filter")
	require.Len(t, admission.released, 2, "Build releases the hash buffers")
	f.Free()
	require.Len(t, admission.released, 3)

	c, d := NewBloomKeys(7, nil), NewBloomKeys(8, nil)
	require.Error(t, c.Merge(d))
	c.Free()

	e := NewBloomKeys(7, nil)
	f, added, err = e.Build()
	require.NoError(t, err)
	require.Nil(t, f)
	require.Zero(t, added)

	refused := NewBloomKeys(7, &recordingMemoryAdmission{grant: false})
	require.Error(t, refused.Add(va))
	refused.Free()
}

// MarshalWithMemoryAdmission reserves exactly the marshaled bytes before allocating them,
// for every producer filter, and returns no bytes when the reservation is refused.
func TestMarshalWithMemoryAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	values := make([]int64, 5000)
	for i := range values {
		values[i] = 7 + int64(i)*(1<<20)
	}
	v := buildIntVec(t, mp, types.T_int64.ToType(), values, nil)
	defer v.Free(mp)
	exact, err := NewForC(v, nil)
	require.NoError(t, err)
	defer exact.Free()
	bloom, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, uint64(len(values)), nil)
	require.NoError(t, err)
	defer bloom.Free()
	pb, err := NewPagedBitmap(nil)
	require.NoError(t, err)
	require.NoError(t, pb.Add(v))
	paged, _, err := pb.Build(context.Background(), nil)
	require.NoError(t, err)
	defer paged.Free()
	require.IsType(t, &CPagedBitmapFilter{}, paged)
	for _, f := range []MembershipFilter{exact, bloom, paged} {
		size, err := MarshaledSize(f)
		require.NoError(t, err)

		refused := &recordingMemoryAdmission{grant: false}
		data, release, err := MarshalWithMemoryAdmission(f, refused)
		require.Error(t, err)
		require.Nil(t, data)
		require.Nil(t, release)
		require.Equal(t, []int64{size}, refused.acquired)

		granted := &recordingMemoryAdmission{grant: true}
		data, release, err = MarshalWithMemoryAdmission(f, granted)
		require.NoError(t, err)
		require.Equal(t, size, int64(len(data)), "%T", f)
		require.Equal(t, []int64{size}, granted.acquired)
		require.Empty(t, granted.released)
		release()
		require.Equal(t, []int64{size}, granted.released)
	}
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
		data, err := Marshal(f)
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
		data, err = Marshal(bloom)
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
	_, err := Marshal(nil)
	require.Error(t, err)
}
