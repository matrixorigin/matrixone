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
	"sync"
	"sync/atomic"
)

// deleteGhostShards is the number of shards the objects being deleted and the reads in
// progress are kept in, by object.
const deleteGhostShards = 64

// deleteGhosts holds the objects being deleted, by cleanObjectPath, and counts the reads in
// progress, so a delete completes after the reads that began before it.
type deleteGhosts struct {
	// total is the number of objects being deleted, counted before an object is added and
	// after it is removed.
	total  atomic.Int64
	shards [deleteGhostShards]ghostShard
}

type ghostShard struct {
	mu      sync.RWMutex
	deletes map[string]int

	// epoch selects the counter of reads, reads[epoch&1], a read counts itself in.
	epoch atomic.Uint64
	reads [2]atomic.Int64

	graceMu sync.Mutex
	// waiting are the completions of deletes waiting for the next grace period.
	waiting []func()
	// draining is set while the reads counted in reads[drainParity] are waited for, by
	// the completions in drained.
	draining    bool
	drainParity uint64
	drained     []func()
}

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

// enter counts a read of the object of key in. The read calls leave with the results
// once it has made its last cache update.
func (g *deleteGhosts) enter(key string) (*ghostShard, uint64) {
	sh := g.shard(key)
	for {
		e := sh.epoch.Load()
		sh.reads[e&1].Add(1)
		if sh.epoch.Load() == e {
			return sh, e & 1
		}
		sh.leave(e & 1)
	}
}

// leave counts a read out.
func (sh *ghostShard) leave(parity uint64) {
	if sh.reads[parity].Add(-1) == 0 {
		sh.drain(parity)
	}
}

// afterReads runs done once every read of the shard of key counted in before it has
// left: before it returns when none is in progress, otherwise on a goroutine of its own
// once the last of them leaves.
func (g *deleteGhosts) afterReads(key string, done func()) {
	sh := g.shard(key)
	sh.graceMu.Lock()
	sh.waiting = append(sh.waiting, done)
	ready := sh.flipLocked()
	sh.graceMu.Unlock()
	for _, fn := range ready {
		fn()
	}
}

// flipLocked starts a grace period for the completions waiting, unless one is under way,
// and returns the completions whose grace period ended.
func (sh *ghostShard) flipLocked() []func() {
	if sh.draining || len(sh.waiting) == 0 {
		return nil
	}
	parity := (sh.epoch.Add(1) - 1) & 1
	sh.draining, sh.drainParity = true, parity
	sh.drained, sh.waiting = sh.waiting, nil
	if sh.reads[parity].Load() != 0 {
		return nil
	}
	return sh.endGraceLocked()
}

// endGraceLocked ends the grace period under way and starts the next one.
func (sh *ghostShard) endGraceLocked() []func() {
	ready := sh.drained
	sh.drained, sh.draining = nil, false
	return append(ready, sh.flipLocked()...)
}

// drain ends the grace period waiting for the reads of parity once none is left.
func (sh *ghostShard) drain(parity uint64) {
	sh.graceMu.Lock()
	var ready []func()
	if sh.draining && sh.drainParity == parity && sh.reads[parity].Load() == 0 {
		ready = sh.endGraceLocked()
	}
	sh.graceMu.Unlock()
	if len(ready) > 0 {
		go func() {
			for _, fn := range ready {
				fn()
			}
		}()
	}
}
