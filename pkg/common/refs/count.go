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

package refs

import "sync/atomic"

// Count is an atomic reference count. The zero value holds no reference; an
// owner that is created with a reference calls Store(1).
//
// Retain and Release panic when the caller holds no reference. TryRetain and
// TryRelease do nothing then.
type Count struct {
	n atomic.Int32
}

func (c *Count) Load() int32 { return c.n.Load() }

// Store sets the count of an object that is not shared yet.
func (c *Count) Store(n int32) { c.n.Store(n) }

// Add adds n references, also to an object that has none, and returns the count.
func (c *Count) Add(n int32) int32 { return c.n.Add(n) }

// TryRetain adds a reference. It fails when none is left: an object that was
// released is never revived.
func (c *Count) TryRetain() bool {
	for {
		n := c.n.Load()
		if n <= 0 {
			return false
		}
		if c.n.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// Retain adds a reference to an object that still has one.
func (c *Count) Retain() {
	if !c.TryRetain() {
		panic("refs: retain of a released object")
	}
}

// Release drops a reference and reports whether it was the last one.
func (c *Count) Release() (last bool) {
	n := c.n.Add(-1)
	if n < 0 {
		panic("refs: release of a released object")
	}
	return n == 0
}

// TryRelease is Release for an object whose release may be repeated: it
// reports false when no reference is left.
func (c *Count) TryRelease() (last bool) {
	for {
		n := c.n.Load()
		if n <= 0 {
			return false
		}
		if c.n.CompareAndSwap(n, n-1) {
			return n == 1
		}
	}
}

// LockedCount is a reference count that its owner's lock guards, or that only
// one goroutine uses. Read it by comparing it with a number.
type LockedCount int

func (c *LockedCount) Retain() { *c++ }

// Release drops a reference and reports whether it was the last one. It panics
// when there is none.
func (c *LockedCount) Release() (last bool) {
	if *c <= 0 {
		panic("refs: release of a released object")
	}
	*c--
	return *c == 0
}

// TryRelease is Release that reports false when there is no reference.
func (c *LockedCount) TryRelease() (last bool) {
	return *c > 0 && c.Release()
}

// KeyedCount is a LockedCount for each key. A key without a reference is not
// in the map.
type KeyedCount[K comparable] map[K]int

func (m KeyedCount[K]) Retain(key K) { m[key]++ }

// Release drops a reference of key and reports whether none is left, also when
// there was none.
func (m KeyedCount[K]) Release(key K) (none bool) {
	if m[key] > 1 {
		m[key]--
		return false
	}
	delete(m, key)
	return true
}
