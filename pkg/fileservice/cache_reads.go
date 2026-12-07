// Copyright 2022 Matrix Origin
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

package fileservice

import (
	"hash/maphash"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// Only an outstanding fill or borrowed decode keeps a path registered.
// A deletion detaches that generation before another reader can join it.
type cacheReads [64]cacheReadShard

type cacheReadShard struct {
	sync.Mutex
	paths map[string]*cacheRead
}

type cacheRead struct {
	shard       *cacheReadShard
	path        string
	refs        int
	invalidated atomic.Bool
}

var cacheReadHashSeed = maphash.MakeSeed()

func (r *cacheReads) shard(path string) *cacheReadShard {
	return &r[maphash.String(cacheReadHashSeed, path)%uint64(len(r))]
}

func (r *cacheReads) begin(path string) *cacheRead {
	s := r.shard(path)
	s.Lock()
	defer s.Unlock()
	if old := s.paths[path]; old != nil {
		old.refs++
		return old
	}
	if s.paths == nil {
		s.paths = make(map[string]*cacheRead)
	}
	read := &cacheRead{shard: s, path: path, refs: 1}
	s.paths[path] = read
	return read
}

func (r *cacheReads) invalidate(paths []string) {
	for _, path := range paths {
		s := r.shard(path)
		s.Lock()
		if old := s.paths[path]; old != nil {
			old.invalidated.Store(true)
			delete(s.paths, path)
		}
		s.Unlock()
	}
}

func (r *cacheRead) retain() {
	if r != nil {
		r.shard.Lock()
		r.refs++
		r.shard.Unlock()
	}
}

func (r *cacheRead) release() {
	if r == nil {
		return
	}
	s := r.shard
	s.Lock()
	r.refs--
	if r.refs == 0 && s.paths[r.path] == r {
		delete(s.paths, r.path)
	}
	s.Unlock()
}

func (r *cacheRead) version() fscache.ReadVersion {
	if r == nil {
		return fscache.ReadVersion{}
	}
	return fscache.ReadVersion{Invalidated: &r.invalidated}
}

func beginCacheRead(vector *IOVector, memory *MemCache, disk *DiskCache) *cacheRead {
	var reads *cacheReads
	switch {
	case memory != nil && !vector.Policy.Any(SkipMemoryCacheWrites):
		reads = &memory.reads
	case disk != nil && !vector.Policy.Any(SkipDiskCacheWrites):
		reads = disk.reads
	default:
		return nil
	}
	path, err := ParsePath(vector.FilePath)
	if err != nil {
		return nil // The cache or storage read reports the path error.
	}
	return reads.begin(cleanObjectPath(path.File))
}

func (r *cacheRead) current() bool { return r == nil || !r.invalidated.Load() }

// Begin once after memory misses; publication and decode leases retain the
// same generation until they no longer have a source-dependent effect.
func (i *IOVector) beginSourceRead(memory *MemCache, disk *DiskCache) {
	if i.sourceRead == nil {
		i.sourceRead = beginCacheRead(i, memory, disk)
	}
}
func (i *IOVector) releaseSourceRead() {
	i.sourceRead.release()
	i.sourceRead = nil
}

func firstCacheRead(sources []*cacheRead) *cacheRead {
	if len(sources) > 0 {
		return sources[0]
	}
	return nil
}
