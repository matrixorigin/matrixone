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

package malloc

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type unsizedAllocator struct{}

func (unsizedAllocator) Allocate(uint64, Hints) ([]byte, Deallocator, error) {
	return nil, nil, nil
}

func TestBackingSizeRejectsAllocatorWithoutCapacityContract(t *testing.T) {
	_, err := BackingSize(unsizedAllocator{}, 1)
	if err == nil {
		t.Fatal("expected allocator without BackingSizer to be rejected")
	}
}

// classStubAllocator rounds requests up to a power of two.
type classStubAllocator struct{}

func (classStubAllocator) Allocate(uint64, Hints) ([]byte, Deallocator, error) {
	return nil, nil, nil
}

func (classStubAllocator) BackingSize(size uint64) (uint64, error) {
	n := uint64(1)
	for n < size {
		n <<= 1
	}
	return n, nil
}

func (classStubAllocator) BackingSizeContract() (BackingSizeContract, error) {
	return BackingSizeContractClass, nil
}

func TestBackingSizePropagatesThroughDecorators(t *testing.T) {
	const request = 3
	const want = 4

	upstream := &classStubAllocator{}
	jemalloc := newJemallocAllocatorForTest(t)
	jemallocBacking, err := jemalloc.BackingSize(request)
	require.NoError(t, err)

	tests := []struct {
		name      string
		allocator Allocator
		want      uint64
		contract  BackingSizeContract
	}{
		{"jemalloc", jemalloc, jemallocBacking, BackingSizeContractClass},
		{"default-decorated-jemalloc", DecorateWithDefaultConfig(jemalloc), jemallocBacking, BackingSizeContractClass},
		{"c", NewCAllocator(), request, BackingSizeContractExact},
		{"metrics", NewMetricsAllocator(upstream, nil, nil, nil, nil, nil), want, BackingSizeContractClass},
		{"random", NewRandomAllocator(upstream, NewCheckedAllocator(upstream), 100), want, BackingSizeContractClass},
		{"checked", NewCheckedAllocator(upstream), want, BackingSizeContractClass},
		{"profile", &ProfileAllocator[*classStubAllocator]{upstream: upstream}, want, BackingSizeContractClass},
		{"in-use-tracking", &InuseTrackingAllocator[*classStubAllocator]{upstream: upstream}, want, BackingSizeContractClass},
		{"leaks-tracking", &LeaksTrackingAllocator[*classStubAllocator]{upstream: upstream}, want, BackingSizeContractClass},
		{"size-bounded", &SizeBoundedAllocator[*classStubAllocator]{upstream: upstream}, want, BackingSizeContractClass},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := BackingSize(test.allocator, request)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
			contract, err := backingSizeContract(test.allocator)
			require.NoError(t, err)
			require.Equal(t, test.contract, contract)
		})
	}
}

func newJemallocAllocatorForTest(t *testing.T) *JemallocAllocator {
	t.Helper()
	allocator, err := NewJemallocAllocator()
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, allocator.Close())
	})
	return allocator
}
