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
	"errors"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

type recordingMemoryAdmission struct {
	mu       sync.Mutex
	grant    bool
	acquired []int64
	released []int64
}

type refreshingMemoryAdmission struct {
	recordingMemoryAdmission
	refreshes int
	order     []string
}

func (a *refreshingMemoryAdmission) ShouldRefreshBeforeRelease() bool {
	return true
}

func (a *refreshingMemoryAdmission) ForceRefresh() {
	a.refreshes++
	a.order = append(a.order, "refresh")
}

func (a *refreshingMemoryAdmission) Release(bytes int64) int64 {
	a.order = append(a.order, "release")
	return a.recordingMemoryAdmission.Release(bytes)
}

func (a *recordingMemoryAdmission) Acquire(bytes int64) (int64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.acquired = append(a.acquired, bytes)
	return 0, a.grant
}

func (a *recordingMemoryAdmission) Release(bytes int64) int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.released = append(a.released, bytes)
	return 0
}

func TestBuildMemoryAdmissionAtAllocationSite(t *testing.T) {
	mp := mpool.MustNewZero()

	for _, tc := range []struct {
		name string
		vec  func() *vector.Vector
		want func(*vector.Vector) int64
	}{
		{
			name: "dense integer",
			vec: func() *vector.Vector {
				return buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 2, 3, 4}, nil)
			},
			want: func(v *vector.Vector) int64 {
				return cbitmapBuildPeakUpperBound(4)
			},
		},
		{
			name: "sparse integer",
			vec: func() *vector.Vector {
				return buildIntVec(t, mp, types.T_int64.ToType(), []int64{0, 1 << 30}, nil)
			},
			want: func(v *vector.Vector) int64 {
				sortedBytes, ok := sorted64BuildPeakUpperBound(v)
				require.True(t, ok)
				return sortedBytes
			},
		},
		{
			name: "varchar bloom",
			vec: func() *vector.Vector {
				return buildVarcharVec(t, mp, []string{"alpha", "beta", "gamma"})
			},
			want: func(v *vector.Vector) int64 {
				bytes, ok := bloomfilter.EstimateCBloomFilterMemoryBytes(
					int64(v.Length()), bloomFpProbability)
				require.True(t, ok)
				return bytes*2 + 1
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := tc.vec()
			defer v.Free(mp)
			admission := &recordingMemoryAdmission{grant: true}
			payload, err := BuildWithMemoryAdmission(v, admission)
			require.NoError(t, err)
			require.NotEmpty(t, payload)
			want := tc.want(v)
			require.Equal(t, []int64{want}, admission.acquired)
			require.Equal(t, []int64{want}, admission.released)
		})
	}
}

func TestBuildMemoryAdmissionDenialFailsClosed(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 2, 3, 4}, nil)
	defer v.Free(mp)
	admission := &recordingMemoryAdmission{grant: false}

	payload, err := BuildWithMemoryAdmission(v, admission)
	require.Nil(t, payload)
	var admissionErr *MemoryAdmissionError
	require.True(t, errors.As(err, &admissionErr))
	require.Positive(t, admissionErr.Requested)
	require.Empty(t, admission.released)
}

func TestBuildRefreshesPersistentPayloadBeforeReleasingAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 2, 3}, nil)
	defer v.Free(mp)
	admission := &refreshingMemoryAdmission{
		recordingMemoryAdmission: recordingMemoryAdmission{grant: true},
	}

	payload, err := BuildWithMemoryAdmission(v, admission)
	require.NoError(t, err)
	require.NotEmpty(t, payload)
	require.Equal(t, 1, admission.refreshes)
	require.Equal(t, []string{"refresh", "release"}, admission.order)
}

func TestNewMemoryLeaseFollowsLastReader(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name string
		vec  func() *vector.Vector
	}{
		{
			name: "cbitmap",
			vec: func() *vector.Vector {
				return buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 2, 3, 4}, nil)
			},
		},
		{
			name: "bloom",
			vec: func() *vector.Vector {
				return buildVarcharVec(t, mp, []string{"alpha", "beta"})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := tc.vec()
			defer v.Free(mp)
			payload, err := Build(v)
			require.NoError(t, err)
			admission := &recordingMemoryAdmission{grant: true}
			f, err := NewWithMemoryAdmission(payload, admission)
			require.NoError(t, err)
			require.Len(t, admission.acquired, 1)

			shared := f.Share()
			f.Free()
			require.Empty(t, admission.released)
			shared.Free()
			require.Equal(t, admission.acquired, admission.released)
		})
	}
}

func TestNewMemoryLeaseRefreshesBeforeLastRelease(t *testing.T) {
	mp := mpool.MustNewZero()

	for _, tc := range []struct {
		name string
		vec  func() *vector.Vector
	}{
		{
			name: "cbitmap",
			vec: func() *vector.Vector {
				return buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 2, 3, 4}, nil)
			},
		},
		{
			name: "sorted64",
			vec: func() *vector.Vector {
				return buildIntVec(t, mp, types.T_int64.ToType(), []int64{0, 1 << 30}, nil)
			},
		},
		{
			name: "bloom",
			vec: func() *vector.Vector {
				return buildVarcharVec(t, mp, []string{"alpha", "beta"})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := tc.vec()
			defer v.Free(mp)
			payload, err := Build(v)
			require.NoError(t, err)

			admission := &refreshingMemoryAdmission{
				recordingMemoryAdmission: recordingMemoryAdmission{grant: true},
			}
			filter, err := NewWithMemoryAdmission(payload, admission)
			require.NoError(t, err)
			shared := filter.Share()

			filter.Free()
			require.Empty(t, admission.order,
				"a shared filter must retain its single consumer lease")
			shared.Free()
			require.Equal(t, []string{"refresh", "release"}, admission.order)
			require.Equal(t, 1, admission.refreshes)
			require.Equal(t, admission.acquired, admission.released)
		})
	}
}

func TestReconstructAllocationCoversWireAndLiveFilter(t *testing.T) {
	const payloadBytes = 128
	payload := make([]byte, payloadBytes)

	for _, tc := range []struct {
		name string
		tag  byte
		want int64
	}{
		{name: "cbitmap", tag: TagCbitmap, want: 2*payloadBytes + 8},
		{name: "sorted64", tag: TagSorted64, want: payloadBytes},
		{name: "bloom", tag: TagBloom, want: 2 * payloadBytes},
		{name: "croaring", tag: TagCRoaring, want: 2*payloadBytes + 64<<10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := reconstructAllocationBytes(tc.tag, payload)
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// The CRoaring load bound counts the containers of the portable payload: every
// serialization CRoaring loads is accepted, and every one it refuses is refused.
func TestCRoaringLoadBytesCountsContainers(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name       string
		values     func() []uint64
		runOpt     bool
		containers uint64
	}{
		{"one key per container", func() []uint64 {
			out := make([]uint64, 3000)
			for i := range out {
				out[i] = uint64(i) << 16
			}
			return out
		}, false, 3000},
		{"one container per bucket", func() []uint64 {
			out := make([]uint64, 300)
			for i := range out {
				out[i] = uint64(i)<<32 | 5
			}
			return out
		}, false, 300},
		{"three containers per bucket with runs", func() []uint64 {
			var out []uint64
			for h := uint64(0); h < 50; h++ {
				for k := uint64(0); k < 3; k++ {
					for v := uint64(0); v < 100; v++ {
						out = append(out, h<<32|k<<16|v)
					}
				}
			}
			return out
		}, true, 150},
		{"runs with offsets", func() []uint64 {
			var out []uint64
			for k := uint64(0); k < 10; k++ {
				for v := uint64(0); v < 1000; v++ {
					out = append(out, k<<16|v)
				}
			}
			return out
		}, true, 10},
		{"bitset containers", func() []uint64 {
			var out []uint64
			for k := uint64(0); k < 3; k++ {
				for v := uint64(0); v < 1<<16; v += 2 {
					out = append(out, 1<<40|k<<16|v)
				}
			}
			return out
		}, true, 3},
		{"mixed", func() []uint64 {
			var out []uint64
			for v := uint64(0); v < 1<<16; v += 3 {
				out = append(out, v)
			}
			for v := uint64(0); v < 5000; v++ {
				out = append(out, 1<<16|v)
			}
			return append(out, 2<<16|7, 9<<32|1)
		}, true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := tc.values()
			v := buildIntVec(t, mp, types.T_uint64.ToType(), values, nil)
			defer v.Free(mp)
			payload, err := buildCRoaringBytes(v, tc.runOpt)
			require.NoError(t, err)
			got, ok := croaringContainerCount(payload)
			require.True(t, ok)
			require.Equal(t, tc.containers, got)
			bytes, ok := reconstructAllocationBytes(TagCRoaring, payload)
			require.True(t, ok)
			require.Equal(t, int64(2*len(payload))+int64(tc.containers)*384+64<<10, bytes)

			for n := 0; n < len(payload); n++ {
				_, walkOK := croaringContainerCount(payload[:n])
				f, loadErr := NewCRoaringFilter(payload[:n])
				if loadErr == nil {
					f.Free()
				}
				require.Equal(t, loadErr == nil, walkOK, "prefix %d", n)
			}
		})
	}

	for _, payload := range [][]byte{
		{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x3a, 0x30, 0, 0},
		{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x3a, 0x30, 0, 0, 1, 0, 1, 0},
		{0, 0, 0, 0, 1, 0, 0, 0},
	} {
		_, ok := croaringContainerCount(payload)
		require.False(t, ok)
		_, ok = reconstructAllocationBytes(TagCRoaring, payload)
		require.False(t, ok)
	}
}

func TestNewSorted64ChargesConsumerForPayloadBytes(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{0, 1 << 30}, nil)
	defer v.Free(mp)
	payload, err := Build(v)
	require.NoError(t, err)
	require.Equal(t, TagSorted64, payload[0])

	admission := &recordingMemoryAdmission{grant: true}
	f, err := NewWithMemoryAdmission(payload, admission)
	require.NoError(t, err)
	require.Len(t, admission.acquired, 1)
	require.Equal(t, int64(len(payload)-1), admission.acquired[0],
		"Sored64 consumer must charge the payload size")
	f.Free()
}

func TestLegacyCRoaringMemoryLeaseFollowsLastReader(t *testing.T) {
	mp := mpool.MustNewZero()
	v := buildIntVec(t, mp, types.T_int64.ToType(), []int64{1, 1 << 30}, nil)
	defer v.Free(mp)
	payload, err := BuildCRoaringBytes(v)
	require.NoError(t, err)
	payload = append([]byte{TagCRoaring}, payload...)
	admission := &recordingMemoryAdmission{grant: true}

	f, err := NewWithMemoryAdmission(payload, admission)
	require.NoError(t, err)
	require.Len(t, admission.acquired, 1)
	shared := f.Share()
	f.Free()
	require.Empty(t, admission.released)
	shared.Free()
	require.Equal(t, admission.acquired, admission.released)
}

func TestNewDecodeFailureReleasesAdmission(t *testing.T) {
	admission := &recordingMemoryAdmission{grant: true}
	f, err := NewWithMemoryAdmission(
		[]byte{TagCbitmap, 1, 2, 3}, admission)
	require.Error(t, err)
	require.Nil(t, f)
	require.Equal(t, admission.acquired, admission.released)
}

func TestBloomMembershipSharesOneReference(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendBytes(v, []byte("a"), false, mp))
	admission := &recordingMemoryAdmission{grant: true}
	owner, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, admission)
	require.NoError(t, err)
	reader := TryShare(owner)
	require.NotNil(t, reader)
	owner.Free()
	again := TryShare(owner)
	require.NotNil(t, again, "a holder's reference keeps every handle valid")
	require.True(t, again.Test([]byte("a")))
	again.Free()
	require.Empty(t, admission.released)
	reader.Free()
	require.Nil(t, TryShare(owner))
	require.Len(t, admission.released, 1)
}

// TryShare of a bloom raced against its last Free either shares a live bloom or returns nil,
// and the admission is released exactly once.
func TestTryShareBloomRacesLastFree(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendBytes(v, []byte("a"), false, mp))
	for i := 0; i < 2000; i++ {
		admission := &recordingMemoryAdmission{grant: true}
		owner, err := NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, 1, admission)
		require.NoError(t, err)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(5)
		go func() {
			defer wg.Done()
			<-start
			owner.Free()
		}()
		for g := 0; g < 4; g++ {
			go func() {
				defer wg.Done()
				<-start
				if share := TryShare(owner); share != nil {
					if !share.Test([]byte("a")) {
						t.Error("a shared bloom lost its key")
					}
					share.Free()
				}
			}()
		}
		close(start)
		wg.Wait()
		admission.mu.Lock()
		released := len(admission.released)
		admission.mu.Unlock()
		require.Equal(t, 1, released, "iteration %d", i)
		require.Nil(t, TryShare(owner))
	}
}
