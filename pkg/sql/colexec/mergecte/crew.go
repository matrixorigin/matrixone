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

package mergecte

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// crewSpin is how long a worker of a crew waits for the next task before it
// sleeps. A thread woken from sleep starts tens of microseconds late, about
// as long as a worker's share of a batch takes.
const crewSpin = 100 * time.Microsecond

// crew runs tasks on several goroutines at once, one task after another.
type crew struct {
	workers int
	task    func(w int)
	// gen counts the tasks given, running the workers still on the last one.
	gen     atomic.Uint64
	running atomic.Int32
	stopped atomic.Bool

	mu       sync.Mutex
	cond     sync.Cond
	sleepers int
	exited   sync.WaitGroup
}

// newCrew starts workers-1 goroutines; the caller of run is the first worker.
func newCrew(workers int) *crew {
	c := &crew{workers: workers}
	c.cond.L = &c.mu
	for w := 1; w < workers; w++ {
		c.exited.Add(1)
		go c.work(w)
	}
	return c
}

// run calls task with every worker's number, task(0) on the calling
// goroutine, and returns when all calls have returned. task must not panic.
func (c *crew) run(task func(w int)) {
	c.task = task
	c.running.Store(int32(c.workers - 1))
	c.mu.Lock()
	c.gen.Add(1)
	if c.sleepers > 0 {
		c.cond.Broadcast()
	}
	c.mu.Unlock()
	task(0)
	// The others started at the same time, so the wait is short.
	for i := 1; c.running.Load() > 0; i++ {
		if i%(1<<14) == 0 {
			runtime.Gosched()
		}
	}
}

func (c *crew) work(w int) {
	defer c.exited.Done()
	var seen uint64
	for c.next(&seen) {
		c.task(w)
		c.running.Add(-1)
	}
}

// next waits for a task after the one seen and reports whether there is one,
// or whether the crew stopped.
func (c *crew) next(seen *uint64) bool {
	deadline := time.Now().Add(crewSpin)
	for i := 1; ; i++ {
		if c.stopped.Load() {
			return false
		}
		if gen := c.gen.Load(); gen != *seen {
			*seen = gen
			return true
		}
		if i%256 != 0 {
			continue
		}
		if time.Now().After(deadline) {
			c.mu.Lock()
			for c.gen.Load() == *seen && !c.stopped.Load() {
				c.sleepers++
				c.cond.Wait()
				c.sleepers--
			}
			c.mu.Unlock()
			deadline = time.Now().Add(crewSpin)
			continue
		}
		// Let other goroutines of this processor run now and then.
		if i%(1<<14) == 0 {
			runtime.Gosched()
		}
	}
}

// stop ends the goroutines and waits for them.
func (c *crew) stop() {
	c.mu.Lock()
	c.stopped.Store(true)
	c.cond.Broadcast()
	c.mu.Unlock()
	c.exited.Wait()
}
