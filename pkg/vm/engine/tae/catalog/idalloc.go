// Copyright 2021 Matrix Origin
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

package catalog

import "sync/atomic"

// firstID is the first database, table and object id that is allocated.
const firstID = 1000

// IDAllocator allocates increasing ids. Each counter holds the last id used.
type IDAllocator struct {
	db  atomic.Uint64
	tbl atomic.Uint64
	obj atomic.Uint64
}

func NewIDAllocator() *IDAllocator {
	alloc := &IDAllocator{}
	alloc.db.Store(firstID - 1)
	alloc.tbl.Store(firstID - 1)
	alloc.obj.Store(firstID - 1)
	return alloc
}

func (alloc *IDAllocator) NextDB() uint64     { return alloc.db.Add(1) }
func (alloc *IDAllocator) NextTable() uint64  { return alloc.tbl.Add(1) }
func (alloc *IDAllocator) NextObject() uint64 { return alloc.obj.Add(1) }

func (alloc *IDAllocator) CurrDB() uint64     { return alloc.db.Load() }
func (alloc *IDAllocator) CurrTable() uint64  { return alloc.tbl.Load() }
func (alloc *IDAllocator) CurrObject() uint64 { return alloc.obj.Load() }

func (alloc *IDAllocator) OnReplayDBID(id uint64)     { advanceTo(&alloc.db, id) }
func (alloc *IDAllocator) OnReplayTableID(id uint64)  { advanceTo(&alloc.tbl, id) }
func (alloc *IDAllocator) OnReplayObjectID(id uint64) { advanceTo(&alloc.obj, id) }

// advanceTo includes a recovered id without allowing concurrent replay workers
// to lower the last id used.
func advanceTo(last *atomic.Uint64, id uint64) {
	for current := last.Load(); current < id; current = last.Load() {
		if last.CompareAndSwap(current, id) {
			return
		}
	}
}
