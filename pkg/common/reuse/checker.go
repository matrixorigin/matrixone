// Copyright 2023 Matrix Origin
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

package reuse

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"unsafe"
)

var (
	idle           = step(0)
	inUseUnchecked = step(1)
	inUseChecked   = step(2)
)

type step int

type checker[T any, P ReusableObject[T]] struct {
	enable  bool
	tracked atomic.Bool
	mu      struct {
		sync.RWMutex
		// we use uintptr as key, to check leak free in gc triggered.
		// We cannot hold the *T in checker.
		m             map[uintptr]step
		createStack   map[uintptr]string
		lastFreeStack map[uintptr]string
	}
}

func newChecker[T any, P ReusableObject[T]](enable bool) *checker[T, P] {
	c := &checker[T, P]{
		enable: enable,
	}
	c.mu.m = make(map[uintptr]step)
	c.mu.createStack = make(map[uintptr]string)
	c.mu.lastFreeStack = make(map[uintptr]string)
	return c
}

// got reports whether this is the first checked checkout of v. A sync.Pool
// entry may have been created before checking was enabled.
func (c *checker[T, P]) got(v P, fresh bool) bool {
	enabled := checkerScopes.Load() > 0
	if !c.enable || (!enabled && !c.tracked.Load()) {
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	k := uintptr(unsafe.Pointer(v))
	s, ok := c.mu.m[k]
	// Track every transition of a registered object, even between scopes.
	if !ok && !enabled {
		return false
	}
	if !c.tracked.Load() {
		c.tracked.Store(true)
	}
	if !fresh && ok && s != idle {
		panic(fmt.Sprintf("double got from pool for type: %T, %+v \n create by: <<<%s>>>\n",
			v, v, c.mu.createStack[k]))
	}
	if enabled {
		c.mu.m[k] = inUseChecked
	} else {
		c.mu.m[k] = inUseUnchecked
	}
	if enableVerbose.Load() {
		c.mu.createStack[k] = string(debug.Stack())
	}
	return !ok
}

func (c *checker[T, P]) free(v P) {
	// A checked checkout can outlive the scope that enabled checking.
	if !c.tracked.Load() {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	k := uintptr(unsafe.Pointer(v))
	s, ok := c.mu.m[k]
	if !ok {
		return
	}

	switch s {
	// the v is marked idle, means already free
	case idle:
		panic(fmt.Sprintf("double free for type: %T, %+v \n create by: <<<%s>>>\n last free by: <<<%s>>> \n",
			v, v, c.mu.createStack[k], c.mu.lastFreeStack[k]))
	}
	c.mu.m[k] = idle
	if enableVerbose.Load() {
		c.mu.lastFreeStack[k] = string(debug.Stack())
	}
}

func (c *checker[T, P]) gc(v P) {
	c.mu.Lock()
	defer c.mu.Unlock()

	k := uintptr(unsafe.Pointer(v))
	s, ok := c.mu.m[k]
	if !ok {
		return
	}

	createStack := c.mu.createStack[k]
	delete(c.mu.m, k)
	delete(c.mu.createStack, k)
	delete(c.mu.lastFreeStack, k)
	if s == inUseChecked && checkerScopes.Load() > 0 {
		panic(fmt.Sprintf("missing free for type: %T, %+v \n create by: <<<%s>>>\n",
			v, v, createStack))
	}
}

func RunReuseTests(fn func()) {
	checkerScopes.Add(1)
	defer checkerScopes.Add(-1)
	fn()
	c := make(chan struct{})
	func() {
		v := &waiterGC{
			data: make([]byte, 1024),
		}
		runtime.SetFinalizer(
			v,
			func(v *waiterGC) {
				close(c)
			})
	}()
	debug.FreeOSMemory()
	<-c
}

type waiterGC struct {
	data []byte
}
