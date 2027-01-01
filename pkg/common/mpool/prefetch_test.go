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

package mpool

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func addrOf(bs []byte, i int) uintptr { return reflect.ValueOf(&bs[i]).Pointer() }

// With checking on, Prefetch accepts any address inside the pool's live
// allocations and mappings, and refuses everything else: the Go heap,
// another pool's memory, a reserved mapping, memory already released, one past
// the end.
func TestPrefetchOwnership(t *testing.T) {
	defer CheckPrefetch(CheckPrefetch(true))
	for _, noLock := range []bool{false, true} {
		var mp, other *MPool
		if noLock {
			mp, other = MustNewNoLock("prefetch"), MustNewNoLock("prefetch-other")
		} else {
			mp, other = MustNew("prefetch"), MustNew("prefetch-other")
		}
		deletePool := cleanupOnce(t, func() { DeleteMPool(mp) })
		deleteOther := cleanupOnce(t, func() { DeleteMPool(other) })
		alloc, err := mp.Alloc(1000, true)
		require.NoError(t, err)
		freeAlloc := cleanupOnce(t, func() { mp.Free(alloc) })
		mapped, err := mp.Mmap(5000)
		require.NoError(t, err)
		unmap := cleanupOnce(t, func() { mp.Munmap(mapped) })
		elsewhere, err := other.Alloc(64, true)
		require.NoError(t, err)
		freeElsewhere := cleanupOnce(t, func() { other.Free(elsewhere) })
		reserved, err := MmapReserved[byte](5000)
		require.NoError(t, err)
		unmapReserved := cleanupOnce(t, func() { MunmapReserved(reserved) })

		mp.Prefetch([]uintptr{addrOf(alloc, 0), addrOf(alloc, 999), addrOf(mapped, 0), addrOf(mapped, 4999)})
		mp.Prefetch(nil)

		heap := make([]byte, 64)
		for name, addr := range map[string]uintptr{
			"go heap":        addrOf(heap, 0),
			"another pool":   addrOf(elsewhere, 0),
			"reserved":       addrOf(reserved, 0),
			"past the alloc": addrOf(alloc, 999) + 1,
		} {
			require.Panics(t, func() { mp.Prefetch([]uintptr{addrOf(alloc, 0), addr}) }, name)
		}
		freed, unmapped := addrOf(alloc, 10), addrOf(mapped, 10)
		freeAlloc()
		unmap()
		require.Panics(t, func() { mp.Prefetch([]uintptr{freed}) })
		require.Panics(t, func() { mp.Prefetch([]uintptr{unmapped}) })

		// Unchecked, Prefetch is only a hint.
		CheckPrefetch(false)
		mp.Prefetch([]uintptr{addrOf(heap, 0)})
		CheckPrefetch(true)

		unmapReserved()
		freeElsewhere()
		deleteOther()
		deletePool()
	}
}
