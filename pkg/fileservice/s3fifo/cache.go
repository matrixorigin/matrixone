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

// Package s3fifo is a W-TinyLFU cache that owns the references to the values it holds. The
// package keeps its name from the S3-FIFO cache it replaced: it keeps that cache's FIFO queues
// with lazy promotion, so that a hit takes no queue lock.
//
// The policy is W-TinyLFU (Einziger, Friedman and Manes, "TinyLFU: A Highly Efficient Cache
// Admission Policy", ACM TOS 2017), as Caffeine implements it, with CLOCK in place of LRU. A
// new value enters the window, a FIFO of a hundredth of the capacity; main holds the rest. The
// window's overflow moves to main while main is within its share; once main is full, the
// window's oldest value competes with main's victim, and the one the frequency sketch has seen
// less often leaves. A saturated tie can displace a resident that CLOCK repeatedly finds
// unread. Eviction to make room for a reservation holds the same competition whenever the
// incoming bytes would push the window over its share, displacing its oldest value.
// Main is probation and protected, a FIFO each, protected holding up to
// eight tenths of main: a probation value read since it entered moves to protected, a
// protected value read since it was last passed over goes around once more with one read
// fewer, and protected's overflow goes back to probation. Main's victim is probation's oldest
// value not read since it entered, or protected's when probation is empty.
//
// Frequency-based admission is what keeps a loop of scans larger than the cache from
// flushing it: when values are seen equally often, few newcomers displace residents.
// A cache that only orders by recency, as S3-FIFO and LRU do, misses every read of such a
// loop. Admits applies the same test before a missed value is put into cache memory at all:
// on a full cache, MemCache decodes a value outside the cache if it would lose to main's
// victim. policy_sim_test.go compares the cache, driven as MemCache drives it, with S3-FIFO
// with and without the reader cutoffs it replaced, LRU and Belady's optimum. It exercises
// TPC-H and the workloads behind the cutoffs, and replays recorded MemCache traces.
//
// Keys are found through IndexShards index shards. The queues are split over PolicyShards
// policy shards. Every push into a queue is ordered over all shards, and eviction takes from
// the shard holding the oldest member, so the cache evicts as one queue of each kind. One
// goroutine evicts at a time.
//
// A Set or Replace inserts its value, makes it evictable once its insertion is notified, then
// moves the window's overflow to main and evicts while Used is over the capacity. When another
// goroutine holds the evictor and Used is within the ceiling, a sixteenth over the capacity, it
// returns and leaves this to that goroutine; over the ceiling it waits for the evictor and
// evicts too. A Set or Replace that holds the evictor checks again each time it lets go of it.
// EvictTo evicts only down to its own target and stops when ctx is done, so bytes left to it
// can stay over the capacity until the next Set, Replace or eviction. Used also exceeds the
// capacity while Sets are running, by up to a sixteenth of it plus the values being inserted,
// and after the capacity shrinks.
//
// The cache retains a value when it inserts it and releases it once the value has left the
// cache, outside all of its locks; a Get retains the value for the caller. A Set that returns
// true published its value, findable and counted in Used, and made it evictable; a concurrent
// Delete or eviction may have removed it by then. A Set that returns false cached nothing.
//
// Bytes can be charged to Used before their value exists: Reserve charges them within a limit,
// and Unreserve gives back what is never set. A value set later claims the bytes reserved for it
// through Claim, and Set or Replace charges only the rest, so that a reservation turning into a
// cached value is never counted twice and no lock spans the two.
//
// Locks are taken evictor, then policy shard, then index shard. A Get takes only its index
// shard; it counts the lookup in the sketch without a lock.
package s3fifo

import (
	"context"
	"math"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"golang.org/x/sys/cpu"
)

// Value is a value the cache holds a reference to while it is cached.
type Value interface {
	Retain()
	Release()
}

// Reason tells why a value left the cache.
type Reason uint8

const (
	// Evicted is a value evicted to stay within capacity.
	Evicted Reason = iota
	// Deleted is a value removed by Delete or DeleteGroup.
	Deleted
	// Replaced is a value replaced by Replace; its key stays cached.
	Replaced
)

const (
	// IndexShards is the number of index shards.
	IndexShards = 256
	// PolicyShards is the number of policy shards.
	PolicyShards = 16
	// evictBatch bounds the values an eviction holds before it releases them.
	evictBatch = 64
	maxFreq    = 3
	// windowShare is the capacity over the window's share.
	windowShare = 100
	// admissionFrequency is the least sketch estimate with which a value is admitted past the
	// Admission target: a key looked up at least that often recently.
	admissionFrequency = 2
)

// Options configures a Cache. Only Capacity and Hash are required.
type Options[K comparable, V Value] struct {
	Capacity fscache.CapacityFunc
	// Hash spreads keys over shards and identifies them in the frequency sketch.
	Hash func(K) uint64
	// Group, when set, groups keys so that DeleteGroup removes a group without a scan.
	Group func(K) string
	// Admission, when it applies, is the most bytes the cache may hold after admitting a new
	// value: a value that would exceed it is rejected unless the sketch has seen its key at
	// least admissionFrequency times, in which case older values are evicted to make room.
	Admission func(capacity int64) (target int64, ok bool)
	// Reserved, when set, returns the bytes a value holds reserved in Used through Reserve, and
	// Claim hands them to the value's entry, returning them: once claimed, they leave with the
	// entry. Both must be set together, be bounded and not call into the cache.
	Reserved func(value V) int64
	Claim    func(value V) int64
	// OnInsert and OnRemove are optional notifications. They run after the change, outside
	// the cache's locks, and while the value is still referenced; they may call into the
	// cache. A value becomes evictable once OnInsert returns.
	OnInsert func(key K, value V, size int64, seq uint64)
	OnRemove func(key K, value V, size int64, seq uint64, reason Reason)
}

// cachedVictim holds main's last identified victim once its inspection count saturates.
// It remains valid while mainEpoch has not changed, the entry has not been hit
// since it was chosen, and protected stays within its share.
type cachedVictim[K comparable, V Value] struct {
	e     *entry[K, V]
	hash  uint64
	epoch uint64
}

// Cache is a W-TinyLFU cache. Its methods are safe for concurrent use.
type Cache[K comparable, V Value] struct {
	opts           Options[K, V]
	index          [IndexShards]indexShard[K, V]
	policy         [PolicyShards]policyShard[K, V]
	used           atomic.Int64
	windowBytes    atomic.Int64
	probationBytes atomic.Int64
	protectedBytes atomic.Int64
	// entries counts the values cached, for the sketch's sample size.
	entries atomic.Int64
	sketch  *sketch
	seq     atomic.Uint64
	order   atomic.Uint64
	_       cpu.CacheLinePad
	// cachedVictim and mainEpoch allow Admits to avoid taking evictor on every
	// full-cache miss when main's victim has not changed. Odd mainEpoch values
	// denote an active Admits snapshot or published cachedVictim; even values
	// mean idle/invalidated so main-queue mutations skip atomic RMWs.
	cachedVictim atomic.Pointer[cachedVictim[K, V]]
	_            cpu.CacheLinePad
	mainEpoch    atomic.Uint64
	_            cpu.CacheLinePad
	// evictor is held by the goroutine evicting.
	evictor sync.Mutex
}

type queueID uint8

const (
	inWindow queueID = iota + 1
	inProbation
	inProtected
)

type entry[K comparable, V Value] struct {
	key   K
	hash  uint64
	value V
	size  int64
	seq   uint64
	freq  atomic.Int32
	// queue is the queue holding the entry: 0 while it moves between queues and once it has
	// left the cache; order is its place in that queue over all shards. Guarded by the policy
	// shard lock.
	queue queueID
	// victimChecks counts inspections at this queue position without a CLOCK second chance.
	// Guarded by the policy shard lock.
	victimChecks uint8
	order        uint64
	// removed is set once the entry has left the cache. Guarded by the policy shard lock.
	removed bool
	// prevInGroup and nextInGroup link the entries of a group in its index shard. Guarded by
	// the index shard lock.
	prevInGroup, nextInGroup *entry[K, V]
}

type indexShard[K comparable, V Value] struct {
	mu sync.Mutex
	// The shard hash also selects a bucket. Keep the hashes beside the
	// pointers so a lookup normally needs to read just one entry's key.
	buckets   []indexBucket[K, V]
	inBuckets int
	overflow  map[K]*entry[K, V]
	// groups holds the first entry of each group.
	groups map[string]*entry[K, V]
}

// Four slots fit in 64 bytes on a 64-bit machine.
type indexBucket[K comparable, V Value] [4]struct {
	hash uint64
	e    *entry[K, V]
}

type policyShard[K comparable, V Value] struct {
	mu        sync.Mutex
	window    fifo[K, V]
	probation fifo[K, V]
	protected fifo[K, V]
}

// removal is a value that has left the cache, to be notified and released outside the locks.
type removal[K comparable, V Value] struct {
	key    K
	value  V
	size   int64
	seq    uint64
	reason Reason
}

// New returns a cache configured by opts.
func New[K comparable, V Value](opts Options[K, V]) *Cache[K, V] {
	if opts.Capacity == nil || opts.Hash == nil {
		panic("s3fifo: Capacity and Hash are required")
	}
	c := &Cache[K, V]{opts: opts}
	c.sketch = newSketch(c.capacity())
	// Empty shards share one read-only bucket so lookup needs no empty
	// case. The first insertion gives the shard its own bucket pair.
	empty := make([]indexBucket[K, V], 1)
	for i := range c.index {
		c.index[i].buckets = empty
		if opts.Group != nil {
			c.index[i].groups = make(map[string]*entry[K, V])
		}
	}
	for i := range c.policy {
		c.policy[i].window.init(inWindow, &c.windowBytes, nil)
		c.policy[i].probation.init(inProbation, &c.probationBytes, &c.mainEpoch)
		c.policy[i].protected.init(inProtected, &c.protectedBytes, &c.mainEpoch)
	}
	return c
}

func (c *Cache[K, V]) indexOf(hash uint64) *indexShard[K, V] {
	return &c.index[hash%IndexShards]
}

func (c *Cache[K, V]) policyOf(hash uint64) *policyShard[K, V] {
	return &c.policy[(hash/IndexShards)%PolicyShards]
}

func (c *Cache[K, V]) capacity() int64 {
	return max(c.opts.Capacity(), 0)
}

// Capacity returns the capacity.
func (c *Cache[K, V]) Capacity() int64 {
	return c.opts.Capacity()
}

// Used returns the bytes of the cached values.
func (c *Cache[K, V]) Used() int64 {
	return c.used.Load()
}

// Get returns the value of key retained for the caller, who releases it. admit, when not nil,
// runs before the value is retained, with the value's size; an error from it is a miss for
// which release is not returned. Admission, Retain, and any admission release on failure run
// under the index-shard lock and must not call into the cache.
func (c *Cache[K, V]) Get(key K, admit func(size int64) (release func(), err error)) (value V, release func(), ok bool, err error) {
	return c.get(key, admit, false)
}

// TryGet has Get's value and admission ownership contract, but returns a miss
// if the index shard is locked. Admission and Retain run under that lock and
// must not call into the cache. Hash, admission and value callbacks must also
// be bounded when the caller requires a bounded lookup.
func (c *Cache[K, V]) TryGet(key K, admit func(size int64) (release func(), err error)) (value V, release func(), ok bool, err error) {
	return c.get(key, admit, true)
}

func (c *Cache[K, V]) get(key K, admit func(size int64) (release func(), err error), try bool) (value V, release func(), ok bool, err error) {
	hash := c.opts.Hash(key)
	c.sketch.increment(hash, sketchSampleFactor*c.entries.Load())
	ix := c.indexOf(hash)
	if try {
		if !ix.mu.TryLock() {
			return value, nil, false, nil
		}
	} else {
		ix.mu.Lock()
	}
	defer ix.mu.Unlock()
	e := ix.lookup(hash, key)
	if e == nil {
		return value, nil, false, nil
	}
	if admit != nil {
		if release, err = admit(e.size); err != nil {
			if release != nil {
				release()
			}
			return value, nil, false, err
		}
	}
	retained := false
	defer func() {
		if !retained && release != nil {
			release()
		}
	}()
	e.value.Retain()
	retained = true
	for f := e.freq.Load(); f < maxFreq && !e.freq.CompareAndSwap(f, f+1); f = e.freq.Load() {
	}
	return e.value, release, true, nil
}

// Admits reports whether a value of size bytes for key, which is not cached, is worth putting
// into cache memory: while the cache, whose Used counts the bytes reserved for values about to
// be set, has room for it within main's share, always; once it is full, only if the key wins
// admission against main's victim, the value it would displace. The window's share does
// not count as room: main is kept to its own share, so a full cache can sit up to the window's
// share below its capacity, and a newcomer let into that gap unjudged would take a resident's
// place. A value it does not admit would enter the window and then lose to main's victim, an
// allocation and an eviction for nothing; on a scan larger than the cache, that is nearly every
// read. Ties normally keep the resident, so a loop larger than the cache retains a stable
// fraction of its values. A repeatedly inspected, unread victim yields on a saturated tie.
// Admits counts no lookup in the sketch: Get has.
func (c *Cache[K, V]) Admits(key K, size int64) bool {
	capacity := c.capacity()
	if c.used.Load()+size <= c.mainLimit(capacity) {
		return true
	}
	if cv := c.cachedVictim.Load(); cv != nil &&
		c.mainEpoch.Load() == cv.epoch &&
		cv.e.freq.Load() == 0 &&
		c.protectedBytes.Load() <= c.protectedLimit(capacity) {
		admitted := c.sketch.admits(c.opts.Hash(key), cv.hash, true)
		// A promotion can reset freq after the initial epoch check.
		if c.mainEpoch.Load() == cv.epoch {
			return admitted
		}
	}
	c.evictor.Lock()
	v, found := c.mainVictim(capacity, true)
	// Delete and Replace do not hold evictor, so a concurrent removal of v.e
	// may land between the mainEpoch check and Store, leaving cachedVictim
	// pointing at a removed entry struct until the next slow-path Admits.
	// That is harmless: the bumped mainEpoch keeps the fast path from using
	// it, and removeLocked has already zeroed the entry's value.
	// Until the counter saturates, every inspection must go through examine.
	if found && v.stale && c.mainEpoch.Load() == v.epoch {
		c.cachedVictim.Store(&cachedVictim[K, V]{
			e:     v.e,
			hash:  v.e.hash,
			epoch: v.epoch,
		})
	} else {
		c.cachedVictim.Store(nil)
	}
	c.evictor.Unlock()
	return !found || c.sketch.admits(c.opts.Hash(key), v.e.hash, v.stale)
}

// Contains reports whether key is cached.
func (c *Cache[K, V]) Contains(key K) bool {
	_, ok := c.CurrentSeq(key)
	return ok
}

// CurrentSeq returns the sequence number of key's cached value, assigned when it was set.
func (c *Cache[K, V]) CurrentSeq(key K) (uint64, bool) {
	hash := c.opts.Hash(key)
	ix := c.indexOf(hash)
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if e := ix.lookup(hash, key); e != nil {
		return e.seq, true
	}
	return 0, false
}

// Set caches value under key with size, retaining it; the caller keeps its own reference.
// It returns whether the value was cached, and whether Admission rejected it. A key already
// cached keeps its value.
func (c *Cache[K, V]) Set(key K, value V, size int64, versions ...fscache.ReadVersion) (inserted bool, rejected bool) {
	version := fscache.FirstReadVersion(versions)
	if !version.Current() {
		return false, false
	}
	capacity := c.capacity()
	if size > capacity {
		return false, false
	}
	hash := c.opts.Hash(key)
	ps, ix := c.policyOf(hash), c.indexOf(hash)
	checkedSeq := c.seq.Load()
	if ix.contains(hash, key) {
		return false, false
	}
	limit, hot := int64(math.MaxInt64), false
	if c.opts.Admission != nil {
		if target, ok := c.opts.Admission(capacity); ok {
			limit = target
			// Bytes reserved for value are in Used already.
			if c.used.Load()+max(size-c.reserved(value), 0) > target {
				if size > target || c.sketch.estimate(hash) < admissionFrequency {
					return false, true
				}
				hot = true
			}
		}
	}

	// The cache takes its reference before the value is visible and outside the locks, and
	// gives it back if the value is not cached.
	value.Retain()
	published := false
	defer func() {
		if !published {
			value.Release()
		}
	}()
	e := &entry[K, V]{key: key, hash: hash, value: value, size: size}
	var seq uint64
	var result insertResult
	if hot {
		seq, result = c.evictAndPublish(ix, e, limit, version, checkedSeq)
	} else {
		seq, result = c.publish(ix, e, limit, version, checkedSeq)
	}
	if result != insertOK {
		return false, result == insertRejected
	}
	published = true
	c.queue(ps, e, value, size, seq, inWindow)
	c.maintain()
	return true, false
}

type insertResult uint8

const (
	insertOK insertResult = iota
	insertCached
	insertRejected
)

// evictAndPublish evicts until e fits within limit and publishes it, each batch under one hold
// of the evictor, so that the room a batch makes is e's; the evicted values are released after.
func (c *Cache[K, V]) evictAndPublish(ix *indexShard[K, V], e *entry[K, V], limit int64, version fscache.ReadVersion, checkedSeq uint64) (uint64, insertResult) {
	var buf [evictBatch]removal[K, V]
	for {
		c.evictor.Lock()
		seq, result := c.publish(ix, e, limit, version, checkedSeq)
		removed, done := buf[:0], false
		if result == insertRejected {
			removed, _, done = c.evictBatch(c.capacity(), limit-max(e.size-c.reserved(e.value), 0), removed)
			seq, result = c.publish(ix, e, limit, version, checkedSeq)
		}
		c.evictor.Unlock()
		c.finishAll(removed)
		clear(removed)
		if result != insertRejected || done && len(removed) == 0 {
			return seq, result
		}
	}
}

// publish charges e within limit and indexes it, unless its key is already cached, and returns
// its sequence number. e is not queued yet.
func (c *Cache[K, V]) publish(ix *indexShard[K, V], e *entry[K, V], limit int64, version fscache.ReadVersion, checkedSeq uint64) (uint64, insertResult) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	// Every insertion advances seq under its shard lock. If it has not
	// changed since before Set's first lookup, the key is still absent.
	// Object invalidation is independent and must always be checked.
	if (c.seq.Load() != checkedSeq && ix.lookup(e.hash, e.key) != nil) || !version.Current() {
		return 0, insertCached
	}
	if !c.charge(e.value, e.size, 0, limit) {
		return 0, insertRejected
	}
	e.seq = c.seq.Add(1)
	c.entries.Add(1)
	ix.insert(e)
	ix.addToGroup(c.opts.Group, e)
	return e.seq, insertOK
}

// queue notifies the insertion of e, then makes it evictable at the back of queue q, unless it
// has left the cache or been queued meanwhile.
func (c *Cache[K, V]) queue(ps *policyShard[K, V], e *entry[K, V], value V, size int64, seq uint64, q queueID) {
	defer func() {
		ps.mu.Lock()
		defer ps.mu.Unlock()
		if e.removed || e.queue != 0 {
			return
		}
		ps.queueByID(q).push(e, c.order.Add(1))
	}()
	if c.opts.OnInsert != nil {
		c.opts.OnInsert(e.key, value, size, seq)
	}
}

// charge accounts for value taking size bytes in place of freed bytes: it claims the bytes
// reserved for value and adds the rest to Used. It changes nothing and fails when Used, with
// any increase, would be over limit: a value whose bytes are reserved adds nothing, but is not
// cached by a cache already over its limit either.
func (c *Cache[K, V]) charge(value V, size, freed, limit int64) bool {
	reserved := c.reserved(value)
	need := size - freed - reserved
	for {
		used := c.used.Load()
		if max(need, 0) > limit-used {
			return false
		}
		if c.used.CompareAndSwap(used, used+need) {
			break
		}
	}
	if reserved > 0 {
		claimed := false
		defer func() {
			if !claimed {
				c.used.Add(-need)
			}
		}()
		// A value is set under one key at a time, so its reservation is normally still the
		// one read above; if another Set claimed it first, its bytes are charged here
		// without a limit, never counted twice.
		if got := c.opts.Claim(value); got != reserved {
			c.used.Add(reserved - got)
		}
		claimed = true
	}
	return true
}

func (c *Cache[K, V]) reserved(value V) int64 {
	if c.opts.Reserved == nil {
		return 0
	}
	return c.opts.Reserved(value)
}

// Reserve charges n bytes to Used for a value to be set later, unless that takes Used over
// limit, and reports whether it did. The value claims them when it is set; bytes never claimed
// are given back with Unreserve.
func (c *Cache[K, V]) Reserve(n, limit int64) bool {
	for {
		used := c.used.Load()
		if n > limit-used {
			return false
		}
		if c.used.CompareAndSwap(used, used+n) {
			return true
		}
	}
}

// Unreserve gives back n bytes charged by Reserve that no value claimed.
func (c *Cache[K, V]) Unreserve(n int64) {
	c.used.Add(-n)
}

// Replace replaces the value of key, when it is cached, with value of size, retaining it, and
// reports whether it did; the key keeps its queue and its reads, and is notified as Set's is.
// A value larger than the capacity deletes key instead.
func (c *Cache[K, V]) Replace(key K, value V, size int64) bool {
	if size > c.capacity() {
		c.Delete(key)
		return false
	}
	hash := c.opts.Hash(key)
	ps, ix := c.policyOf(hash), c.indexOf(hash)
	value.Retain()
	published := false
	defer func() {
		if !published {
			value.Release()
		}
	}()
	r, e, seq, q, ok := c.replace(ps, ix, hash, key, value, size)
	if !ok {
		return false
	}
	published = true
	c.finish(r)
	c.queue(ps, e, value, size, seq, q)
	c.maintain()
	return true
}

// replace swaps the value of key's entry and takes it out of its queue until queue puts it
// back. It returns the old value's removal, the entry, its new sequence number, and the queue it
// was in; the window when it was moving between queues.
func (c *Cache[K, V]) replace(ps *policyShard[K, V], ix *indexShard[K, V], hash uint64, key K, value V, size int64) (r removal[K, V], e *entry[K, V], seq uint64, q queueID, ok bool) {
	if !ix.contains(hash, key) {
		return r, nil, 0, 0, false
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	e = ix.lookup(hash, key)
	if e == nil {
		return r, nil, 0, 0, false
	}
	c.charge(value, size, e.size, math.MaxInt64)
	q = inWindow
	if from := ps.queueOf(e); from != nil {
		q = e.queue
		from.forget(e)
		if q != inWindow {
			if cv := c.cachedVictim.Load(); cv != nil && cv.e == e {
				c.cachedVictim.Store(nil)
			}
		}
	}
	r = removal[K, V]{key: e.key, value: e.value, size: e.size, seq: e.seq, reason: Replaced}
	e.value, e.size, e.seq = value, size, c.seq.Add(1)
	return r, e, e.seq, q, true
}

// Delete removes key and releases its value.
func (c *Cache[K, V]) Delete(key K) {
	hash := c.opts.Hash(key)
	if r, ok := c.remove(hash, key, nil); ok {
		c.finish(r)
	}
}

// remove takes key out of the cache, only if its entry is e when e is not nil.
func (c *Cache[K, V]) remove(hash uint64, key K, e *entry[K, V]) (removal[K, V], bool) {
	ps, ix := c.policyOf(hash), c.indexOf(hash)
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	cur := ix.lookup(hash, key)
	if cur == nil || (e != nil && cur != e) {
		return removal[K, V]{}, false
	}
	return c.removeLocked(ps, ix, cur, Deleted), true
}

// DeleteGroup removes every key of group and releases their values. It needs Group.
func (c *Cache[K, V]) DeleteGroup(group string) {
	if c.opts.Group == nil {
		panic("s3fifo: DeleteGroup needs Group")
	}
	for i := range c.index {
		ix := &c.index[i]
		for _, e := range ix.groupEntries(group) {
			if r, ok := c.remove(e.hash, e.key, e); ok {
				c.finish(r)
			}
		}
	}
}

// EvictTo evicts values until Used is at most target, and returns Used. It stops early when
// ctx is done or nothing evictable is left, and does not check Used against the capacity, so
// Used can be over target or the capacity when it returns. Values whose insertion is still
// being notified are counted in Used but not yet evictable.
func (c *Cache[K, V]) EvictTo(ctx context.Context, target int64) int64 {
	used, _ := c.evictTo(ctx, target, false)
	return used
}

func (c *Cache[K, V]) evictTo(ctx context.Context, target int64, pressure bool) (int64, bool) {
	removedAny := false
	var buf [evictBatch]removal[K, V]
	target = max(target, 0)
	for {
		// The evicted values are released outside the evictor, so that a slow release does
		// not hold up the other evictions.
		c.evictor.Lock()
		if pressure && fscache.PressureEvictionCanceled(ctx) {
			c.evictor.Unlock()
			return c.Used(), removedAny
		}
		capacity := c.capacity()
		batchTarget := target
		if pressure {
			if fscache.PressureEvictionCanceled(ctx) {
				c.evictor.Unlock()
				return c.Used(), removedAny
			}
			batchTarget = min(target, capacity)
		}
		removed, used, done := c.evictBatch(capacity, batchTarget, buf[:0])
		c.evictor.Unlock()
		c.finishAll(removed)
		removedAny = removedAny || len(removed) > 0
		clear(removed)
		if done || ctx.Err() != nil {
			return used, removedAny
		}
	}
}

// EvictAndReserve charges n bytes before releasing the evictor, then finishes
// releasing the removed values before handing the charge to the caller.
func (c *Cache[K, V]) EvictAndReserve(ctx context.Context, n int64) (reserved bool) {
	if n <= 0 {
		panic("cache eviction reservation requires positive bytes")
	}

	var buf [evictBatch]removal[K, V]
	charged := false
	defer func() {
		if charged && !reserved {
			c.Unreserve(n)
		}
	}()
	for {
		// An oversized reservation cannot benefit from waiting for eviction.
		if n > c.capacity() {
			return false
		}
		c.evictor.Lock()
		capacity := c.capacity()
		if n > capacity || fscache.PressureEvictionCanceled(ctx) {
			c.evictor.Unlock()
			return false
		}
		if c.Reserve(n, capacity) {
			charged = true
			c.evictor.Unlock()
			return !fscache.PressureEvictionCanceled(ctx)
		}

		target := capacity - n
		removed, used, done := c.evictBatch(capacity, target, buf[:0])
		charged = c.Reserve(n, c.capacity())
		c.evictor.Unlock()
		c.finishAll(removed)
		clear(removed)

		if charged {
			return !fscache.PressureEvictionCanceled(ctx)
		}
		// A batch can reach target but lose that room to a lock-free
		// reservation. Retry in that case, or when another batch is needed.
		if (done && used > target) || fscache.PressureEvictionCanceled(ctx) {
			return false
		}
	}
}

// maintain moves the window's overflow to main and evicts while Used is over the capacity, in
// small batches as a Set has few values to evict. When another goroutine holds the evictor, it
// leaves this to that one unless Used is over the ceiling, a sixteenth over the capacity, and
// then waits to evict too. It checks again each time it lets go of the evictor, so that it does
// the work of the Sets that left it to it. It stops when nothing is left to evict: the bytes of
// a Set not yet queued are evicted by that Set.
func (c *Cache[K, V]) maintain() {
	var buf [8]removal[K, V]
	for {
		capacity := c.capacity()
		used := c.used.Load()
		if used <= capacity && c.windowBytes.Load() <= c.windowLimit(capacity) {
			return
		}
		if used > capacity+capacity/16 {
			c.evictor.Lock()
		} else if !c.evictor.TryLock() {
			return
		}
		capacity = c.capacity()
		removed, moved := c.drainWindow(capacity, buf[:0])
		removed, used, done := c.evictBatch(capacity, capacity, removed)
		c.evictor.Unlock()
		c.finishAll(removed)
		evicted := len(removed) > 0
		clear(removed)
		if done && (used > capacity || !moved && !evicted) {
			return
		}
	}
}

// windowLimit is the most bytes the window holds before its oldest values move on.
func (c *Cache[K, V]) windowLimit(capacity int64) int64 {
	return capacity / windowShare
}

// protectedLimit is the most bytes protected holds before its oldest values go back to
// probation: eight tenths of main.
func (c *Cache[K, V]) protectedLimit(capacity int64) int64 {
	return (capacity - c.windowLimit(capacity)) / 10 * 8
}

// mainLimit is the most bytes main holds before the window's overflow must compete to enter it.
func (c *Cache[K, V]) mainLimit(capacity int64) int64 {
	return capacity - c.windowLimit(capacity)
}

// drainWindow brings the window within its share, whether or not the cache is full: its oldest
// value moves to probation while main has room for it, and otherwise competes with main's
// victim. Evicted values are appended to removed, up to its capacity. moved reports whether any
// value moved or left. The caller holds the evictor.
func (c *Cache[K, V]) drainWindow(capacity int64, removed []removal[K, V]) (_ []removal[K, V], moved bool) {
	for len(removed) < cap(removed) && c.windowBytes.Load() > c.windowLimit(capacity) {
		ps, head := c.oldest(inWindow)
		if ps == nil {
			break
		}
		if ok, room := c.moveFront(ps, head, c.mainLimit(capacity)); ok {
			moved = true
			continue
		} else if !room {
			v, found := c.mainVictim(capacity, false)
			if r, ok := c.compete(ps, head, v, found); ok {
				removed = append(removed, r)
				moved = true
			}
		}
	}
	return removed, moved
}

// moveFront moves the window's oldest value of ps, when it is still at head and main stays
// within mainLimit with it, to probation, unread: a read in the window does not count as a read
// in main. room is false when main has no room for the value.
func (c *Cache[K, V]) moveFront(ps *policyShard[K, V], head uint64, mainLimit int64) (moved, room bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.window.head.Load() != head {
		return false, true
	}
	e := ps.window.front()
	if c.probationBytes.Load()+c.protectedBytes.Load()+e.size > mainLimit {
		return false, false
	}
	ps.window.pop()
	e.freq.Store(0)
	ps.probation.push(e, c.order.Add(1))
	return true, true
}

// evictBatch evicts values into removed, up to its capacity, while Used is over target. done
// reports that Used is within target or that nothing is left to evict. The caller holds the
// evictor.
func (c *Cache[K, V]) evictBatch(capacity, target int64, removed []removal[K, V]) (_ []removal[K, V], used int64, done bool) {
	for len(removed) < cap(removed) {
		if used = c.used.Load(); used <= target {
			return removed, used, true
		}
		r, ok := c.evictOne(capacity, used-target)
		if !ok {
			return removed, c.used.Load(), true
		}
		removed = append(removed, r)
	}
	return removed, c.used.Load(), false
}

// victim is main's next victim as mainVictim found it: e, at order in queue of ps.
type victim[K comparable, V Value] struct {
	ps    *policyShard[K, V]
	e     *entry[K, V]
	queue queueID
	stale bool
	order uint64
	epoch uint64
}

// evictOne evicts one value to free need bytes. When need more bytes in the window would take it
// over its share, or main is empty, the window's oldest value competes with main's victim: the
// one the sketch has seen more often stays, the window's value moving to probation, and the
// other is evicted. Ties use the same rule as Admits. Otherwise main's victim is evicted.
// A value that moved meanwhile is looked for again.
func (c *Cache[K, V]) evictOne(capacity, need int64) (removal[K, V], bool) {
	for {
		wps, whead := c.oldest(inWindow)
		mainEmpty := c.isEmpty(inProbation) && c.isEmpty(inProtected)
		if wps == nil && mainEmpty {
			return removal[K, V]{}, false
		}
		if wps != nil && (mainEmpty || c.windowBytes.Load()+need > c.windowLimit(capacity)) {
			v, found := c.mainVictim(capacity, false)
			if r, ok := c.compete(wps, whead, v, found); ok {
				return r, true
			}
			continue
		}
		if v, found := c.mainVictim(capacity, false); found {
			if r, ok := c.evictVictim(v); ok {
				return r, true
			}
		}
	}
}

// compete makes the window's oldest value of wps, when it is still at whead, compete with main's
// victim v, if found: see evictOne. It reports false when nothing was evicted.
func (c *Cache[K, V]) compete(wps *policyShard[K, V], whead uint64, v victim[K, V], found bool) (removal[K, V], bool) {
	wps.mu.Lock()
	if wps.window.head.Load() != whead {
		wps.mu.Unlock()
		return removal[K, V]{}, false
	}
	cand := wps.window.front()
	if !found || c.sketch.admits(cand.hash, v.e.hash, v.stale) {
		wps.window.pop()
		cand.freq.Store(0)
		wps.probation.push(cand, c.order.Add(1))
		wps.mu.Unlock()
		if !found {
			return removal[K, V]{}, false
		}
		return c.evictVictim(v)
	}
	r := c.evictLocked(wps, cand)
	wps.mu.Unlock()
	return r, true
}

// evictVictim evicts v unless it has moved since mainVictim found it.
func (c *Cache[K, V]) evictVictim(v victim[K, V]) (removal[K, V], bool) {
	v.ps.mu.Lock()
	defer v.ps.mu.Unlock()
	if v.e.removed || v.e.queue != v.queue || v.e.order != v.order {
		return removal[K, V]{}, false
	}
	return c.evictLocked(v.ps, v.e), true
}

// nextAdmitsEpoch advances mainEpoch to a fresh odd version so Admits can
// detect any concurrent main-queue mutation during mainVictim. The caller holds
// evictor, so only one Admits slow path produces odd versions at a time.
func (c *Cache[K, V]) nextAdmitsEpoch() uint64 {
	for {
		e := c.mainEpoch.Load()
		next := e + 1
		if next&1 == 0 {
			next = e + 2
		}
		if c.mainEpoch.CompareAndSwap(e, next) {
			return next
		}
	}
}

// mainVictim finds main's next victim, in place: probation's oldest value not read since it
// entered, moving read ones to protected; with probation empty, protected's oldest value not
// read since it was last passed over, sending read ones around again with one read fewer. On
// the way it keeps protected within its share, sending its oldest unread values back to
// probation. found is false when main is empty. The caller holds the evictor.
func (c *Cache[K, V]) mainVictim(capacity int64, trackEpoch bool) (v victim[K, V], found bool) {
	for {
		// Capture a fresh odd version before inspecting any queue when Admits
		// wants to cache the victim. Replace can requeue a probation entry
		// while we are examining a protected entry.
		var epoch uint64
		if trackEpoch {
			epoch = c.nextAdmitsEpoch()
		}
		if c.protectedBytes.Load() > c.protectedLimit(capacity) {
			if ps, head := c.oldest(inProtected); ps != nil {
				c.examine(ps, inProtected, head, true)
				continue
			}
		}
		if ps, head := c.oldest(inProbation); ps != nil {
			if v, found = c.examine(ps, inProbation, head, false); found {
				v.epoch = epoch
				return v, true
			}
			continue
		}
		if ps, head := c.oldest(inProtected); ps != nil {
			if v, found = c.examine(ps, inProtected, head, false); found {
				v.epoch = epoch
				return v, true
			}
			continue
		}
		return v, false
	}
}

// examine looks at the oldest value of queue q of ps, when it is still at head. A read
// probation value moves to protected, and a read protected value goes around with one read
// fewer; an unread protected value goes back to probation when demote is set. Any other value
// is the victim, left in place.
func (c *Cache[K, V]) examine(ps *policyShard[K, V], q queueID, head uint64, demote bool) (v victim[K, V], found bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	queue := ps.queueByID(q)
	if queue.head.Load() != head {
		return v, false
	}
	e := queue.front()
	switch {
	case q == inProbation && e.freq.Load() > 0:
		queue.pop()
		e.freq.Store(0)
		ps.protected.push(e, c.order.Add(1))
	case q == inProtected && e.freq.Load() > 0:
		queue.pop()
		e.freq.Add(-1)
		ps.protected.push(e, c.order.Add(1))
	case demote:
		queue.pop()
		ps.probation.push(e, c.order.Add(1))
	default:
		if e.victimChecks < staleVictimChecks {
			e.victimChecks++
		}
		return victim[K, V]{
			ps: ps, e: e, queue: q, order: e.order,
			stale: e.victimChecks == staleVictimChecks,
		}, true
	}
	return v, false
}

// oldest returns the policy shard holding the oldest member of queue q, and that member's order.
func (c *Cache[K, V]) oldest(q queueID) (*policyShard[K, V], uint64) {
	var found *policyShard[K, V]
	min := uint64(noOrder)
	for i := range c.policy {
		if h := c.policy[i].queueByID(q).head.Load(); h < min {
			min, found = h, &c.policy[i]
		}
	}
	return found, min
}

// isEmpty reports whether queue q has no member in any shard.
func (c *Cache[K, V]) isEmpty(q queueID) bool {
	ps, _ := c.oldest(q)
	return ps == nil
}

func (c *Cache[K, V]) evictLocked(ps *policyShard[K, V], e *entry[K, V]) removal[K, V] {
	ix := c.indexOf(e.hash)
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return c.removeLocked(ps, ix, e, Evicted)
}

// removeLocked takes e out of the index, its group, its queue and Used.
func (c *Cache[K, V]) removeLocked(ps *policyShard[K, V], ix *indexShard[K, V], e *entry[K, V], reason Reason) removal[K, V] {
	ix.erase(e)
	ix.removeFromGroup(c.opts.Group, e)
	if q := ps.queueOf(e); q != nil {
		fromQ := e.queue
		q.forget(e)
		if fromQ != inWindow {
			if cv := c.cachedVictim.Load(); cv != nil && cv.e == e {
				c.cachedVictim.Store(nil)
			}
		}
	}
	e.removed = true
	c.used.Add(-e.size)
	c.entries.Add(-1)
	r := removal[K, V]{key: e.key, value: e.value, size: e.size, seq: e.seq, reason: reason}
	var zero V
	e.value = zero
	return r
}

// finishAll finishes rs; when a notification panics, the values not yet finished are still
// released before the panic goes on.
func (c *Cache[K, V]) finishAll(rs []removal[K, V]) {
	next := 0
	defer func() {
		for ; next < len(rs); next++ {
			rs[next].value.Release()
		}
	}()
	for next < len(rs) {
		r := rs[next]
		next++
		c.finish(r)
	}
}

// finish notifies a removal and releases its value, outside the locks.
func (c *Cache[K, V]) finish(r removal[K, V]) {
	defer r.value.Release()
	if c.opts.OnRemove != nil {
		c.opts.OnRemove(r.key, r.value, r.size, r.seq, r.reason)
	}
}

// queueByID returns the queue q of ps.
func (ps *policyShard[K, V]) queueByID(q queueID) *fifo[K, V] {
	switch q {
	case inWindow:
		return &ps.window
	case inProbation:
		return &ps.probation
	case inProtected:
		return &ps.protected
	}
	panic("s3fifo: unknown queue")
}

// queueOf returns the queue holding e, nil while it moves between queues or after it left.
func (ps *policyShard[K, V]) queueOf(e *entry[K, V]) *fifo[K, V] {
	if e.queue == 0 {
		return nil
	}
	return ps.queueByID(e.queue)
}

func (ix *indexShard[K, V]) contains(hash uint64, key K) bool {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.lookup(hash, key) != nil
}

// The low bits have already selected the shard. The caller holds ix.mu
// throughout lookup, insertion (including growth), or removal.
func (ix *indexShard[K, V]) bucket(hash uint64) *indexBucket[K, V] {
	return &ix.buckets[(hash/IndexShards)&uint64(len(ix.buckets)-1)]
}

func (ix *indexShard[K, V]) lookup(hash uint64, key K) *entry[K, V] {
	b := ix.bucket(hash)
	for i := range b {
		if b[i].hash == hash && b[i].e != nil && b[i].e.key == key {
			return b[i].e
		}
	}
	return ix.overflow[key]
}

func (ix *indexShard[K, V]) insert(e *entry[K, V]) {
	if len(ix.buckets) == 1 {
		ix.buckets = make([]indexBucket[K, V], 2)
	}
	if ix.insertSlot(e) {
		return
	}
	// Split only when the target bucket is full and the shard is at least
	// half full. Bound the work under the shard lock to splitting 128 KiB.
	if ix.inBuckets >= 2*len(ix.buckets) && len(ix.buckets) < 4096 {
		old := ix.buckets
		ix.buckets = make([]indexBucket[K, V], 2*len(old))
		for i := range old {
			for j, slot := range old[i] {
				if slot.e != nil {
					// Doubling only splits buckets, so each slot keeps
					// its position. Overflow entries stay in the map.
					ix.bucket(slot.hash)[j] = slot
				}
			}
		}
		if ix.insertSlot(e) {
			return
		}
	}
	if ix.overflow == nil {
		ix.overflow = make(map[K]*entry[K, V])
	}
	ix.overflow[e.key] = e
}

func (ix *indexShard[K, V]) insertSlot(e *entry[K, V]) bool {
	b := ix.bucket(e.hash)
	for i := range b {
		if b[i].e == nil {
			b[i].hash, b[i].e = e.hash, e
			ix.inBuckets++
			return true
		}
	}
	return false
}

func (ix *indexShard[K, V]) erase(e *entry[K, V]) {
	b := ix.bucket(e.hash)
	for i := range b {
		if b[i].e == e {
			b[i].e = nil
			ix.inBuckets--
			return
		}
	}
	delete(ix.overflow, e.key)
}

func (ix *indexShard[K, V]) groupEntries(group string) []*entry[K, V] {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	var entries []*entry[K, V]
	for e := ix.groups[group]; e != nil; e = e.nextInGroup {
		entries = append(entries, e)
	}
	return entries
}

func (ix *indexShard[K, V]) addToGroup(group func(K) string, e *entry[K, V]) {
	if group == nil {
		return
	}
	g := group(e.key)
	if first := ix.groups[g]; first != nil {
		first.prevInGroup = e
		e.nextInGroup = first
	}
	ix.groups[g] = e
}

func (ix *indexShard[K, V]) removeFromGroup(group func(K) string, e *entry[K, V]) {
	if group == nil {
		return
	}
	if e.prevInGroup != nil {
		e.prevInGroup.nextInGroup = e.nextInGroup
	} else if e.nextInGroup != nil {
		ix.groups[group(e.key)] = e.nextInGroup
	} else {
		delete(ix.groups, group(e.key))
	}
	if e.nextInGroup != nil {
		e.nextInGroup.prevInGroup = e.prevInGroup
	}
	e.prevInGroup, e.nextInGroup = nil, nil
}
