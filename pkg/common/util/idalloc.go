// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package util

import "sync/atomic"

// IdAllocator allocates increasing ids.
type IdAllocator struct {
	id atomic.Uint64
}

func NewIdAllocator(from uint64) *IdAllocator {
	if from == 0 {
		panic("should not be 0")
	}

	alloc := &IdAllocator{}
	alloc.id.Store(from - 1)
	return alloc
}

func (alloc *IdAllocator) Alloc() uint64 {
	return alloc.id.Add(1)
}

func (alloc *IdAllocator) Get() uint64 {
	return alloc.id.Load()
}

func (alloc *IdAllocator) SetStart(start uint64) {
	alloc.id.Store(start)
}

// AdvanceTo includes a recovered ID without allowing concurrent replay workers
// to lower the allocation watermark. SetStart remains an absolute reset.
func (alloc *IdAllocator) AdvanceTo(id uint64) {
	for current := alloc.id.Load(); current < id; current = alloc.id.Load() {
		if alloc.id.CompareAndSwap(current, id) {
			return
		}
	}
}
