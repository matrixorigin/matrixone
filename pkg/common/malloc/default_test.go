// Copyright 2024 Matrix Origin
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

func TestDefaultAllocator(t *testing.T) {
	testAllocator(t, func() Allocator {
		return newDefault(nil)
	})
}

func BenchmarkDefaultAllocator(b *testing.B) {
	for _, n := range benchNs {
		benchmarkAllocator(b, func() Allocator {
			return newDefault(nil)
		}, n)
	}
}

func FuzzDefaultAllocator(f *testing.F) {
	fuzzAllocator(f, func() Allocator {
		return newDefault(nil)
	})
}

// TestJemallocBackend runs the allocators on the jemalloc backend in a child
// process: the backend is fixed per process at its first native allocation.

// TestNativeBackend exercises the native allocator compiled in; run the
// package with -tags mo_jemalloc to cover jemalloc.
func TestNativeBackend(t *testing.T) {
	require.Contains(t, []string{"libc", "jemalloc"}, NativeBackend)
	testAllocator(t, func() Allocator { return NewCAllocator() })
	sca := NewSimpleCAllocator(nil, nil, nil, nil, nil)
	for _, size := range []uint64{1, 100, testLargeAllocationSize, 4 << 20} {
		b, err := sca.Allocate(size)
		require.NoError(t, err)
		require.Equal(t, make([]byte, size), b)
		b, err = sca.ReallocZero(b[:size/2], size, size*2)
		require.NoError(t, err)
		require.Equal(t, make([]byte, size*2-size/2), b[size/2:])
		sca.Deallocate(b, size*2)
	}
}
