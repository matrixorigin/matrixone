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

//go:build cgo

package malloc

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// testLargeAllocationSize is a size large enough for libc to serve it from its
// own mapping, so the tests cross between its small and large paths.
const testLargeAllocationSize = 128 << 10

func newTestSimpleCAllocator() *SimpleCAllocator {
	return NewSimpleCAllocator(nil, nil, nil, nil, nil)
}

func TestSimpleCAllocatorAllocateAndDeallocate(t *testing.T) {
	for _, size := range []uint64{
		1,
		testLargeAllocationSize - 1,
		testLargeAllocationSize,
		testLargeAllocationSize + 1,
		(2 << 20) - 1,
		2 << 20,
		(2 << 20) + 1,
	} {
		t.Run(testNameForSize(size), func(t *testing.T) {
			allocator := newTestSimpleCAllocator()

			slice, err := allocator.Allocate(size)
			require.NoError(t, err)
			defer func() {
				allocator.Deallocate(slice, size)
				require.Zero(t, allocator.currentInuse.Load())
			}()
			require.Len(t, slice, int(size))
			require.Equal(t, int(size), cap(slice))
			require.Equal(t, make([]byte, size), slice)
			require.Equal(t, int64(size), allocator.currentInuse.Load())

			slice[0] = 1
			slice[len(slice)-1] = 2
		})
	}
}

func TestSimpleCAllocatorZeroSize(t *testing.T) {
	allocator := newTestSimpleCAllocator()

	slice, err := allocator.Malloc(0)
	require.NoError(t, err)
	require.Nil(t, slice)

	slice, err = allocator.Allocate(0)
	require.NoError(t, err)
	require.Nil(t, slice)
	require.Zero(t, allocator.currentInuse.Load())
}

func TestSimpleCAllocatorMallocAndDeallocate(t *testing.T) {
	for _, size := range []uint64{
		testLargeAllocationSize - 1,
		testLargeAllocationSize,
	} {
		t.Run(testNameForSize(size), func(t *testing.T) {
			allocator := newTestSimpleCAllocator()

			slice, err := allocator.Malloc(size)
			require.NoError(t, err)
			require.Len(t, slice, int(size))
			require.Equal(t, int(size), cap(slice))
			require.Equal(t, int64(size), allocator.currentInuse.Load())

			slice[0] = 1
			slice[len(slice)-1] = 2
			allocator.Deallocate(slice, size)
			require.Zero(t, allocator.currentInuse.Load())
		})
	}
}

func TestSimpleCAllocatorReallocZeroTransitions(t *testing.T) {
	testCases := []struct {
		name    string
		oldSize uint64
		newSize uint64
	}{
		{
			name:    "small-to-small",
			oldSize: testLargeAllocationSize / 2,
			newSize: testLargeAllocationSize - 1,
		},
		{
			name:    "small-to-large",
			oldSize: testLargeAllocationSize - 1,
			newSize: testLargeAllocationSize,
		},
		{
			name:    "large-to-large",
			oldSize: testLargeAllocationSize,
			newSize: testLargeAllocationSize * 2,
		},
		{
			name:    "large-to-small",
			oldSize: testLargeAllocationSize,
			newSize: testLargeAllocationSize / 2,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			allocator := newTestSimpleCAllocator()
			old, err := allocator.Allocate(testCase.oldSize)
			require.NoError(t, err)
			for i := range old {
				old[i] = byte(i%251 + 1)
			}

			resized, err := allocator.ReallocZero(
				old,
				testCase.oldSize,
				testCase.newSize,
			)
			require.NoError(t, err)
			require.Len(t, resized, int(testCase.newSize))
			require.Equal(t, int(testCase.newSize), cap(resized))
			require.Equal(t, int64(testCase.newSize), allocator.currentInuse.Load())

			preserved := min(testCase.oldSize, testCase.newSize)
			for i := uint64(0); i < preserved; i++ {
				require.Equal(t, byte(i%251+1), resized[i])
			}
			for i := testCase.oldSize; i < testCase.newSize; i++ {
				require.Zero(t, resized[i])
			}

			allocator.Deallocate(resized, testCase.newSize)
			require.Zero(t, allocator.currentInuse.Load())
		})
	}
}

func TestSimpleCAllocatorReallocZeroReducedCapacityTransitions(t *testing.T) {
	testCases := []struct {
		name          string
		oldSize       uint64
		logicalLength uint64
		newSize       uint64
	}{
		{
			name:          "small-to-large",
			oldSize:       testLargeAllocationSize - 1,
			logicalLength: testLargeAllocationSize / 2,
			newSize:       testLargeAllocationSize,
		},
		{
			name:          "large-to-small",
			oldSize:       testLargeAllocationSize,
			logicalLength: testLargeAllocationSize / 4,
			newSize:       testLargeAllocationSize / 2,
		},
		{
			name:          "large-to-large",
			oldSize:       testLargeAllocationSize * 2,
			logicalLength: testLargeAllocationSize / 2,
			newSize:       testLargeAllocationSize * 3,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			allocator := newTestSimpleCAllocator()
			old, err := allocator.Allocate(testCase.oldSize)
			require.NoError(t, err)
			for i := range old {
				old[i] = 0x7f
			}

			// The three-index slice deliberately removes the allocator capacity
			// from the caller-visible view.
			reducedView := old[:testCase.logicalLength:testCase.logicalLength]
			resized, err := allocator.ReallocZero(
				reducedView,
				testCase.oldSize,
				testCase.newSize,
			)
			require.NoError(t, err)
			require.Equal(t, int64(testCase.newSize), allocator.currentInuse.Load())
			require.Equal(
				t,
				makeRepeatedByteSlice(int(testCase.logicalLength), 0x7f),
				resized[:testCase.logicalLength],
			)
			require.Equal(
				t,
				make([]byte, testCase.newSize-testCase.logicalLength),
				resized[testCase.logicalLength:],
			)

			allocator.Deallocate(resized, testCase.newSize)
			require.Zero(t, allocator.currentInuse.Load())
		})
	}
}

func TestSimpleCAllocatorReallocZeroFromAndToEmpty(t *testing.T) {
	allocator := newTestSimpleCAllocator()

	slice, err := allocator.ReallocZero(nil, 0, testLargeAllocationSize)
	require.NoError(t, err)
	require.Len(t, slice, testLargeAllocationSize)
	require.Equal(t, int64(testLargeAllocationSize), allocator.currentInuse.Load())

	slice, err = allocator.ReallocZero(slice, testLargeAllocationSize, 0)
	require.NoError(t, err)
	require.Nil(t, slice)
	require.Zero(t, allocator.currentInuse.Load())

	slice, err = allocator.ReallocZero(nil, 0, 0)
	require.NoError(t, err)
	require.Nil(t, slice)
	require.Zero(t, allocator.currentInuse.Load())
}

func TestSimpleCAllocatorDeallocateSizeMismatch(t *testing.T) {
	allocator := newTestSimpleCAllocator()

	require.Panics(t, func() {
		allocator.Deallocate(nil, 1)
	})

	slice, err := allocator.Allocate(testLargeAllocationSize)
	require.NoError(t, err)
	require.Panics(t, func() {
		allocator.Deallocate(slice, testLargeAllocationSize-1)
	})
	allocator.Deallocate(slice, testLargeAllocationSize)
}

func TestSimpleCAllocatorConcurrentTransitions(t *testing.T) {
	allocator := newTestSimpleCAllocator()
	const goroutines = 8
	const iterations = 32

	var waitGroup sync.WaitGroup
	errs := make(chan error, goroutines)
	waitGroup.Add(goroutines)
	for goroutine := 0; goroutine < goroutines; goroutine++ {
		go func() {
			defer waitGroup.Done()
			for iteration := 0; iteration < iterations; iteration++ {
				slice, err := allocator.Allocate(testLargeAllocationSize - 1)
				if err != nil {
					errs <- err
					return
				}
				slice[0] = 1

				slice, err = allocator.ReallocZero(
					slice,
					testLargeAllocationSize-1,
					testLargeAllocationSize,
				)
				if err != nil {
					errs <- err
					return
				}
				if slice[0] != 1 {
					errs <- fmt.Errorf("data not preserved: got %d", slice[0])
					return
				}

				allocator.Deallocate(slice, testLargeAllocationSize)
			}
		}()
	}
	waitGroup.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Zero(t, allocator.currentInuse.Load())
}

func testNameForSize(size uint64) string {
	switch size {
	case testLargeAllocationSize - 1:
		return "below-threshold"
	case testLargeAllocationSize:
		return "at-threshold"
	case testLargeAllocationSize + 1:
		return "above-threshold"
	default:
		return "size-" + strconv.FormatUint(size, 10)
	}
}

func makeRepeatedByteSlice(size int, value byte) []byte {
	slice := make([]byte, size)
	for i := range slice {
		slice[i] = value
	}
	return slice
}

func TestSimpleCAllocatorTrimsAfterFreeing(t *testing.T) {
	allocator := newTestSimpleCAllocator()
	var trims atomic.Int32
	allocator.trim = func() { trims.Add(1) }
	waitIdle := func() {
		require.Eventually(t, func() bool {
			return !allocator.updating.Load()
		}, 10*time.Second, 10*time.Millisecond)
	}

	const size = 1 << 20
	slices := make([][]byte, trimFreedBytes/size)
	for i := range slices {
		var err error
		slices[i], err = allocator.Malloc(size)
		require.NoError(t, err)
	}
	waitIdle()

	// Allocating, and freeing less than the threshold, does not trim.
	for _, slice := range slices[1:] {
		allocator.Deallocate(slice, size)
	}
	waitIdle()
	require.Zero(t, trims.Load())

	// The free that reaches the threshold trims once, and starts a new count.
	allocator.Deallocate(slices[0], size)
	require.Eventually(t, func() bool {
		return trims.Load() == 1
	}, 10*time.Second, 10*time.Millisecond)
	waitIdle()
	require.Zero(t, allocator.freedSinceTrim)
	require.Zero(t, allocator.currentInuse.Load())

	nativeTrim()
}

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
