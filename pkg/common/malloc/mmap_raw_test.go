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
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestRawAnonMmapAndMunmapValidation(t *testing.T) {
	_, err := rawAnonMmap(0)
	require.ErrorIs(t, err, unix.EINVAL)

	_, err = rawAnonMmap(-4096)
	require.ErrorIs(t, err, unix.EINVAL)

	require.ErrorIs(t, rawMunmap(nil), unix.EINVAL)
	require.ErrorIs(t, rawMunmap([]byte{}), unix.EINVAL)

	buf, err := rawAnonMmap(8192)
	require.NoError(t, err)
	require.Len(t, buf, 8192)
	require.Equal(t, 8192, cap(buf))
	// Anonymous mappings must start zero-initialized and remain writable.
	require.Zero(t, buf[0])
	require.Zero(t, buf[len(buf)-1])
	buf[0] = 0x5a
	buf[len(buf)-1] = 0xa5
	require.Equal(t, byte(0x5a), buf[0])
	require.Equal(t, byte(0xa5), buf[len(buf)-1])

	// Partial view (len != cap) must be rejected instead of unmapping a subrange.
	require.ErrorIs(t, rawMunmap(buf[:4096]), unix.EINVAL)
	require.NoError(t, rawMunmap(buf))
}

func TestRawMunmapRequiresCompleteLiveMapping(t *testing.T) {
	t.Run("capacity-clipped", func(t *testing.T) {
		page := os.Getpagesize()
		buf, err := rawAnonMmap(page)
		require.NoError(t, err)
		// Matching len and cap alone does not prove this is the full mapping.
		err = rawMunmap(buf[: page-1 : page-1])
		if err != nil {
			require.NoError(t, rawMunmap(buf))
		}
		require.ErrorIs(t, err, unix.EINVAL)
	})
	t.Run("already-unmapped", func(t *testing.T) {
		buf, err := rawAnonMmap(os.Getpagesize())
		require.NoError(t, err)
		require.NoError(t, rawMunmap(buf))
		require.ErrorIs(t, rawMunmap(buf), unix.EINVAL)
	})
}

func TestRawAnonMmapConcurrent(t *testing.T) {
	const workers = 16
	const iters = 64
	const size = 256 << 10

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id byte) {
			defer wg.Done()
			for range iters {
				buf, err := mmapMemory(size)
				require.NoError(t, err)
				buf[0] = id
				buf[size-1] = id ^ 0xff
				require.Equal(t, id, buf[0])
				require.Equal(t, id^0xff, buf[size-1])
				unmapMemory(buf)
			}
		}(byte(w + 1))
	}
	wg.Wait()
}

func BenchmarkRawAnonMmapParallel(b *testing.B) {
	const size = 256 << 10
	for _, backend := range []struct {
		name  string
		mmap  func(int) ([]byte, error)
		unmap func([]byte) error
	}{
		{"malloc", rawAnonMmap, rawMunmap},
		{"unix", func(size int) ([]byte, error) {
			return unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
		}, unix.Munmap},
	} {
		b.Run(backend.name, func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					buf, err := backend.mmap(size)
					if err != nil {
						b.Error(err)
						return
					}
					buf[0] = 1
					if err := backend.unmap(buf); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
