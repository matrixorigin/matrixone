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

package s3fifo

import (
	"context"
	"hash/maphash"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// DataValue is a cached fscache.Data with the logical length it had when it was set.
type DataValue struct {
	Data        fscache.Data
	LogicalSize int64
}

func (v DataValue) Retain()  { v.Data.Retain() }
func (v DataValue) Release() { v.Data.Release() }

// DataOptions configures a DataCache. Only Capacity is required.
type DataOptions struct {
	Capacity  fscache.CapacityFunc
	Admission func(capacity int64) (target int64, ok bool)
	OnInsert  func(key fscache.CacheKey, value DataValue, size int64, seq uint64)
	OnRemove  func(key fscache.CacheKey, value DataValue, size int64, seq uint64, reason Reason)
}

// DataCache is an fscache.DataCache over a Cache. Its size of an entry is the data's backing
// capacity.
type DataCache struct {
	c *Cache[fscache.CacheKey, DataValue]
}

var _ fscache.DataCacheWithPinAdmission = (*DataCache)(nil)

var keySeed = maphash.MakeSeed()

// hashKey mixes the hashes of the key's two strings with its numbers. It is
// what maphash.Comparable gave before, several times cheaper: every lookup
// of a cached column hashes its key here.
func hashKey(key fscache.CacheKey) uint64 {
	h := bits.RotateLeft64(maphash.String(keySeed, key.Path), 23)
	if key.Representation != "" {
		h ^= maphash.String(keySeed, key.Representation)
	}
	h ^= uint64(key.Offset)*0x9E3779B97F4A7C15 + uint64(key.Sz)*0xC2B2AE3D27D4EB4F
	h ^= h >> 32
	return h * 0xD6E8FEB86659FD93
}

// NewDataCache returns a DataCache configured by opts.
func NewDataCache(opts DataOptions) *DataCache {
	o := Options[fscache.CacheKey, DataValue]{
		Capacity:  opts.Capacity,
		Hash:      hashKey,
		Group:     func(key fscache.CacheKey) string { return key.Path },
		Admission: opts.Admission,
		OnInsert:  opts.OnInsert,
		OnRemove:  opts.OnRemove,
	}
	o.Reserved = func(v DataValue) int64 {
		if r, ok := v.Data.(fscache.DataCacheReservation); ok {
			return r.CacheReservationBytes()
		}
		return 0
	}
	o.Claim = func(v DataValue) int64 {
		if r, ok := v.Data.(fscache.DataCacheReservation); ok {
			return r.ClaimCacheReservation()
		}
		return 0
	}
	return &DataCache{c: New(o)}
}

func (d *DataCache) Capacity() int64 { return d.c.Capacity() }

// Admits reports whether a missed value of size bytes for key is worth putting into cache
// memory: see Cache.Admits.
func (d *DataCache) Admits(key fscache.CacheKey, size int64) bool {
	return d.c.Admits(key, size)
}

// Reserve charges n bytes to Used, within limit, for data to be set later: see Cache.Reserve.
func (d *DataCache) Reserve(n, limit int64) bool { return d.c.Reserve(n, limit) }

// Unreserve gives back n reserved bytes that no data claimed.
func (d *DataCache) Unreserve(n int64) { d.c.Unreserve(n) }

func (d *DataCache) Used() int64 { return d.c.Used() }

func (d *DataCache) Available() int64 { return max(d.c.Capacity()-d.c.Used(), 0) }

// RetainIfCurrent borrows a specific insertion for a deferred notification
// without recording a cache hit or changing its eviction priority. The caller
// must release a non-nil result.
func (d *DataCache) RetainIfCurrent(key fscache.CacheKey, seq uint64) fscache.Data {
	hash := d.c.opts.Hash(key)
	ix := d.c.indexOf(hash)
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if e := ix.lookup(hash, key); e != nil && e.seq == seq {
		e.value.Retain()
		return e.value.Data
	}
	return nil
}

// CurrentSeq returns the sequence number of key's cached data.
func (d *DataCache) CurrentSeq(key fscache.CacheKey) (uint64, bool) { return d.c.CurrentSeq(key) }

func (d *DataCache) Get(_ context.Context, key fscache.CacheKey) (fscache.Data, bool) {
	v, _, ok, _ := d.c.Get(key, nil)
	return v.Data, ok
}

// TryGet retains a hit for the caller and treats a busy shard as a miss.
func (d *DataCache) TryGet(key fscache.CacheKey) (fscache.Data, bool) {
	v, _, ok, _ := d.c.TryGet(key, nil)
	return v.Data, ok
}

func (d *DataCache) GetWithPinAdmission(_ context.Context, key fscache.CacheKey, admit fscache.DataCachePinAdmission) (fscache.Data, func(), bool, error) {
	var a func(size int64) (func(), error)
	if admit != nil {
		a = func(size int64) (func(), error) { return admit(size) }
	}
	v, release, ok, err := d.c.Get(key, a)
	return v.Data, release, ok, err
}

// Set caches data, retaining it; the caller keeps its own reference.
func (d *DataCache) Set(_ context.Context, key fscache.CacheKey, data fscache.Data, versions ...fscache.ReadVersion) (bool, error) {
	logicalSize, size := data.Size(), data.Capacity()
	if logicalSize < 0 || size < logicalSize {
		panic("cache data reports an invalid logical size or backing capacity")
	}
	inserted, rejected := d.c.Set(key, DataValue{Data: data, LogicalSize: logicalSize}, size, versions...)
	if rejected {
		return false, fscache.ErrCacheAdmissionRejected
	}
	return inserted, nil
}

func (d *DataCache) DeletePaths(_ context.Context, paths []string) {
	for _, path := range paths {
		d.c.DeleteGroup(path)
	}
}

func (d *DataCache) EnsureNBytes(ctx context.Context, want int) {
	d.c.EvictTo(ctx, d.c.Capacity()-int64(want))
}

func (d *DataCache) Flush(ctx context.Context) { d.c.EvictTo(ctx, 0) }

// Evict evicts to the capacity and, when done is not nil, sends it the capacity.
func (d *DataCache) Evict(ctx context.Context, done chan int64) {
	target := d.c.Capacity()
	d.c.EvictTo(ctx, target)
	if done != nil {
		done <- target
	}
}

func (d *DataCache) EvictToTargetWithWait(ctx context.Context, target int64) int64 {
	return d.c.EvictTo(ctx, min(target, d.c.Capacity()))
}

// EvictAndReserve evicts cached data and charges bytes for a caller's allocation.
func (d *DataCache) EvictAndReserve(ctx context.Context, n int64) bool {
	return d.c.EvictAndReserve(ctx, n)
}

// EvictForPressure admits new batches only while the pressure walk is live.
// It returns the remaining usage and whether any callbacks for removed entries
// completed, so the caller can reclaim the allocator even after cancellation.
func (d *DataCache) EvictForPressure(ctx context.Context, target int64) (used int64, removed bool) {
	return d.c.evictTo(ctx, target, true)
}
