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

package native

import (
	"container/list"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/xcall"
)

// The units a process compiled are shared by every instance of a definition
// (each parallel pipeline binds its own), so a definition is compiled once
// per argument pattern. An instance holds its units until it is freed; a
// unit nothing holds is kept for [xcall] jit-cache-idle, at most
// jit-cache-max-units of them, least recently released first out.

// unitKey names a unit: a definition (the digest of its language, body and
// types) and the argument pattern its wrapper reads.
type unitKey struct {
	def string
	p   pattern
}

// unit is a compiled unit and the function it provides.
type unit struct {
	key   unitKey
	ready chan struct{} // closed once built
	err   error
	code  xcall.Unit
	fn    xcall.Func
	refs  int
	// idle is the unit's place in the cache's idle list while refs is 0.
	idle   *list.Element
	idleAt time.Time
}

type unitCache struct {
	mu    sync.Mutex
	units map[unitKey]*unit
	idle  *list.List // of *unit, least recently released first
	timer *time.Timer
	// settings are the cache's bounds, read from xcall.Settings.
	settings func() (time.Duration, int)
}

var units = newUnitCache(func() (time.Duration, int) {
	s := xcall.Settings()
	return s.JitCacheIdle, s.JitCacheMaxUnits
})

func newUnitCache(settings func() (time.Duration, int)) *unitCache {
	return &unitCache{units: make(map[unitKey]*unit), idle: list.New(), settings: settings}
}

// acquire returns the unit of k, built by build when the process has none;
// concurrent acquires of one key build it once. The caller releases it.
func (c *unitCache) acquire(k unitKey, build func() (xcall.Unit, xcall.Func, error)) (*unit, error) {
	c.mu.Lock()
	if u, ok := c.units[k]; ok {
		u.refs++
		if u.idle != nil {
			c.idle.Remove(u.idle)
			u.idle = nil
		}
		c.mu.Unlock()
		<-u.ready
		if u.err != nil {
			return nil, u.err
		}
		return u, nil
	}
	u := &unit{key: k, ready: make(chan struct{}), refs: 1}
	c.units[k] = u
	c.mu.Unlock()

	u.code, u.fn, u.err = build()
	if u.err != nil {
		// a failed build is not kept: the next acquire builds again
		c.mu.Lock()
		delete(c.units, k)
		c.mu.Unlock()
	}
	close(u.ready)
	if u.err != nil {
		return nil, u.err
	}
	return u, nil
}

// release returns a unit acquire gave.
func (c *unitCache) release(u *unit) {
	idleFor, maxUnits := c.settings()
	var evicted []xcall.Unit
	c.mu.Lock()
	u.refs--
	if u.refs == 0 {
		u.idleAt = time.Now()
		u.idle = c.idle.PushBack(u)
		for c.idle.Len() > maxUnits {
			evicted = append(evicted, c.evict(c.idle.Front()))
		}
		if c.timer == nil && c.idle.Len() > 0 {
			c.timer = time.AfterFunc(idleFor, c.sweep)
		}
	}
	c.mu.Unlock()
	for _, code := range evicted {
		code.Free()
	}
}

// evict takes an idle unit out of the cache and returns its code to free.
func (c *unitCache) evict(e *list.Element) xcall.Unit {
	u := c.idle.Remove(e).(*unit)
	u.idle = nil
	delete(c.units, u.key)
	return u.code
}

// sweep frees the units idle for jit-cache-idle, and runs again when the
// next one will be.
func (c *unitCache) sweep() {
	idleFor, _ := c.settings()
	var evicted []xcall.Unit
	c.mu.Lock()
	c.timer = nil
	now := time.Now()
	for e := c.idle.Front(); e != nil; e = c.idle.Front() {
		if since := now.Sub(e.Value.(*unit).idleAt); since < idleFor {
			c.timer = time.AfterFunc(idleFor-since, c.sweep)
			break
		}
		evicted = append(evicted, c.evict(e))
	}
	c.mu.Unlock()
	for _, code := range evicted {
		code.Free()
	}
}

// stats is the units the cache holds and how many of them are idle.
func (c *unitCache) stats() (held, idle int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.units), c.idle.Len()
}
