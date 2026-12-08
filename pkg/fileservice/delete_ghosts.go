// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fileservice

import (
	"hash/maphash"
	pathpkg "path"
	"slices"
	"sync"
	"sync/atomic"
)

// deleteGhostShards is the number of shards the objects being deleted and the reads in
// progress are kept in, by object.
const deleteGhostShards = 64

// deleteGhosts holds the objects being deleted, by cleanObjectPath, and counts the reads in
// progress by object, so a delete completes after the reads of its object that began
// before it.
type deleteGhosts struct {
	// total is the number of objects being deleted, counted before an object is added and
	// after it is removed.
	total  atomic.Int64
	shards [deleteGhostShards]ghostShard
}

type ghostShard struct {
	mu      sync.RWMutex
	deletes map[string]int

	readsMu sync.Mutex
	// reads holds the objects with reads in progress or delete completions waiting.
	reads map[string]*objectReads
}

// objectReads counts the reads in progress of one object and holds the completions of its
// deletes waiting for them.
type objectReads struct {
	key string
	// epoch selects the counter of reads, reads[epoch&1], a read counts itself in.
	epoch uint64
	reads [2]int
	// waiting are the completions of deletes waiting for the next grace period.
	waiting []completion
	// draining is set while the reads counted in reads[drainParity] are waited for, by
	// the completions in drained.
	draining    bool
	drainParity uint64
	drained     []completion
}

// completion is a completion of n deletes with the same id, each running fn once.
type completion struct {
	id string
	fn func()
	n  int
}

// runCompletions runs each completion of cs n times.
func runCompletions(cs []completion) {
	for _, c := range cs {
		for range c.n {
			c.fn()
		}
	}
}

// readCount is a read counted in by enter.
type readCount struct {
	sh     *ghostShard
	r      *objectReads
	parity uint64
}

// countedRead is a read counted in at most once, by enter, and out by leave.
type countedRead struct {
	c       readCount
	counted bool
}

func (r *countedRead) enter(g *deleteGhosts, key string) {
	if !r.counted {
		r.c, r.counted = g.enter(key), true
	}
}

func (r *countedRead) leave() {
	if r.counted {
		r.c.leave()
	}
}

var objectReadsPool = sync.Pool{New: func() any { return new(objectReads) }}

// cleanObjectPath returns the path at the service file cleaned: every spelling of the path
// of an object names it by one key.
func cleanObjectPath(file string) string {
	if file == "" || isCleanObjectPath(file) {
		return file
	}
	return pathpkg.Clean(file)
}

// isCleanObjectPath reports, without allocating, whether pathpkg.Clean leaves file as it
// is; it may report false for a path that is clean.
func isCleanObjectPath(file string) bool {
	if file[0] == '/' || file[0] == '.' || file[len(file)-1] == '/' {
		return false
	}
	for i := 1; i < len(file)-1; i++ {
		if file[i] == '/' && (file[i+1] == '/' || file[i+1] == '.') {
			return false
		}
	}
	return true
}

func (g *deleteGhosts) shard(key string) *ghostShard {
	return &g.shards[maphash.String(objectPathSeed, key)%deleteGhostShards]
}

// add adds the object of key as being deleted.
func (g *deleteGhosts) add(key string) {
	g.total.Add(1)
	sh := g.shard(key)
	sh.mu.Lock()
	if sh.deletes == nil {
		sh.deletes = make(map[string]int)
	}
	sh.deletes[key]++
	sh.mu.Unlock()
}

// remove removes one add of the object of key.
func (g *deleteGhosts) remove(key string) {
	sh := g.shard(key)
	sh.mu.Lock()
	if n := sh.deletes[key]; n > 1 {
		sh.deletes[key] = n - 1
	} else {
		delete(sh.deletes, key)
	}
	sh.mu.Unlock()
	g.total.Add(-1)
}

// exist reports whether the object of key is being deleted.
func (g *deleteGhosts) exist(key string) bool {
	if g.total.Load() == 0 {
		return false
	}
	sh := g.shard(key)
	sh.mu.RLock()
	_, ok := sh.deletes[key]
	sh.mu.RUnlock()
	return ok
}

// enter counts a read of the object of key in. The read calls leave once it has made its
// last cache update.
func (g *deleteGhosts) enter(key string) readCount {
	sh := g.shard(key)
	sh.readsMu.Lock()
	r := sh.reads[key]
	if r == nil {
		if sh.reads == nil {
			sh.reads = make(map[string]*objectReads)
		}
		r = objectReadsPool.Get().(*objectReads)
		r.key = key
		sh.reads[key] = r
	}
	parity := r.epoch & 1
	r.reads[parity]++
	sh.readsMu.Unlock()
	return readCount{sh: sh, r: r, parity: parity}
}

// leave counts the read out.
func (c readCount) leave() {
	sh, r := c.sh, c.r
	sh.readsMu.Lock()
	r.reads[c.parity]--
	var ready []completion
	if r.reads[c.parity] == 0 && r.draining && r.drainParity == c.parity {
		ready = r.endGraceLocked()
	}
	sh.releaseLocked(r)
	sh.readsMu.Unlock()
	if len(ready) > 0 {
		go runCompletions(ready)
	}
}

// afterReads runs done once every read of the object of key counted in before it has
// left: before it returns when none is in progress, otherwise on a goroutine of its own
// once the last of them leaves. Completions waiting with the same id are kept as one with
// a count; done of each runs as many times as it was added.
func (g *deleteGhosts) afterReads(key, id string, done func()) {
	sh := g.shard(key)
	sh.readsMu.Lock()
	r := sh.reads[key]
	if r == nil {
		sh.readsMu.Unlock()
		done()
		return
	}
	if i := slices.IndexFunc(r.waiting, func(c completion) bool { return c.id == id }); i >= 0 {
		r.waiting[i].n++
	} else {
		r.waiting = append(r.waiting, completion{id: id, fn: done, n: 1})
	}
	ready := r.flipLocked()
	sh.releaseLocked(r)
	sh.readsMu.Unlock()
	runCompletions(ready)
}

// releaseLocked removes r from the shard once it counts no read and holds no completion.
func (sh *ghostShard) releaseLocked(r *objectReads) {
	if r.reads[0] != 0 || r.reads[1] != 0 || r.draining || len(r.waiting) != 0 {
		return
	}
	delete(sh.reads, r.key)
	*r = objectReads{}
	objectReadsPool.Put(r)
}

// flipLocked starts a grace period for the completions waiting, unless one is under way,
// and returns the completions whose grace period ended.
func (r *objectReads) flipLocked() []completion {
	if r.draining || len(r.waiting) == 0 {
		return nil
	}
	parity := r.epoch & 1
	r.epoch++
	r.draining, r.drainParity = true, parity
	r.drained, r.waiting = r.waiting, nil
	if r.reads[parity] != 0 {
		return nil
	}
	return r.endGraceLocked()
}

// endGraceLocked ends the grace period under way and starts the next one.
func (r *objectReads) endGraceLocked() []completion {
	ready := r.drained
	r.drained, r.draining = nil, false
	return append(ready, r.flipLocked()...)
}
