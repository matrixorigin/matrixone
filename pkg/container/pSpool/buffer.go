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

package pSpool

import (
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type spoolBuffer struct {
	sync.Mutex

	// readyToUse is a stack to record the which memory block is ready to use.
	// the last one should be used first.
	readyToUse []readyToUseItem

	bytesCache []oneBatchMemoryCache
}

type readyToUseItem struct {
	whichCacheToUse   uint32
	whichPointerToUse *batch.Batch
}

func initSpoolBuffer(size uint32) *spoolBuffer {
	b := new(spoolBuffer)
	b.bytesCache = make([]oneBatchMemoryCache, size)
	b.readyToUse = make([]readyToUseItem, size)

	for i := uint32(0); i < size; i++ {
		b.readyToUse[i].whichCacheToUse = i
		b.readyToUse[i].whichPointerToUse = batch.NewOffHeapEmpty()
	}
	return b
}

func (b *spoolBuffer) putCacheID(mp *mpool.MPool, id uint32, bat *batch.Batch) {
	// do batch clean and put its memory into cache[id].
	for i, vec := range bat.Vecs {
		if vec == nil {
			continue
		}

		// 1. const vector size was too small,
		// 2. vector doesn't own its data and area,
		// we don't need to cache it.
		if !vec.IsConst() && !vec.NeedDup() {
			data := vector.DetachVectorData(vec)
			area := vector.DetachVectorArea(vec)
			if data.Capacity() != 0 {
				b.bytesCache[id].buffers = append(
					b.bytesCache[id].buffers,
					data,
				)
			}
			if area.Capacity() != 0 {
				b.bytesCache[id].buffers = append(
					b.bytesCache[id].buffers,
					area,
				)
			}
		}
		// data/area ownership has moved to the cache. Release the remaining
		// Vector-owned state, including allocation-accounted bitmap backing,
		// before dropping the Vector pointer.
		vec.Free(mp)

		bat.ReplaceVector(vec, nil, i)
	}
	bat.Vecs = bat.Vecs[:0]
	bat.Attrs = bat.Attrs[:0]
	bat.SetRowCount(0)
	bat.ExtraBuf = nil
	cache := &b.bytesCache[id]
	if cache.retainedLimit > 0 {
		var retained int64
		for _, bs := range cache.buffers {
			retained += int64(bs.Capacity())
		}
		// Keep smaller reusable blocks. Wide historical allocations cannot make
		// the cache grow with every distinct column's maximum over the import.
		for retained > cache.retainedLimit {
			largest := -1
			for i, bs := range cache.buffers {
				if largest < 0 || bs.Capacity() > cache.buffers[largest].Capacity() {
					largest = i
				}
			}
			if largest < 0 {
				break
			}
			bs := cache.buffers[largest]
			retained -= int64(bs.Capacity())
			bs.Free(mp)
			cache.buffers[largest] = cache.buffers[len(cache.buffers)-1]
			cache.buffers[len(cache.buffers)-1] = vector.DetachedBuffer{}
			cache.buffers = cache.buffers[:len(cache.buffers)-1]
		}
	}

	// put id into free list.
	b.Lock()
	b.readyToUse = b.readyToUse[:len(b.readyToUse)+1]
	b.readyToUse[len(b.readyToUse)-1].whichCacheToUse = id
	b.readyToUse[len(b.readyToUse)-1].whichPointerToUse = bat
	b.Unlock()
}

func (b *spoolBuffer) getCacheID() (uint32, *batch.Batch) {
	b.Lock()
	k := len(b.readyToUse) - 1
	index, bat := b.readyToUse[k].whichCacheToUse, b.readyToUse[k].whichPointerToUse
	b.readyToUse = b.readyToUse[:k]
	b.Unlock()
	return index, bat
}

// reclaimIdle frees only buffers whose batches are not borrowed by a sender
// or receiver. The ready-list lock prevents those slots from being reused.
func (b *spoolBuffer) reclaimIdle(mp *mpool.MPool) {
	b.Lock()
	defer b.Unlock()
	for _, item := range b.readyToUse {
		cache := &b.bytesCache[item.whichCacheToUse]
		for i := range cache.buffers {
			cache.buffers[i].Free(mp)
		}
		cache.buffers = nil
	}
}

func (b *spoolBuffer) clean(mp *mpool.MPool) {
	for i := range b.bytesCache {
		for j := range b.bytesCache[i].buffers {
			b.bytesCache[i].buffers[j].Free(mp)
		}
		b.bytesCache[i].buffers = nil
	}
}
