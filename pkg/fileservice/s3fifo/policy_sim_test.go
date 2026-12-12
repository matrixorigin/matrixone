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

// This file replays access traces against the cache and against the policies it is judged by,
// and checks the cache on workloads built after the problems that shaped MemCache's admission:
//
//   - #12876, #13062, #19309, #19507 (2023-24): a long scan flushed the cache, so readers
//     stopped caching after a fixed number of blocks (SkipMemoryCacheWrites, "skip").
//   - #31767 removed that cutoff for the warm-cache gain on scans that fit; under S3-FIFO TPC-H
//     1T, whose data is many times the cache, then took 25.7% longer (#31868), and #31943
//     restored the cutoff.
//   - #32093 let late reads fill free space only (MemoryCacheNoEvict, "fill"): the cache keeps
//     whatever filled it first.
//   - #18901: a cache that admitted more than it evicted ran a CN out of memory.
//
// The reference policies are plain, sequential versions: LRU; S3-FIFO as this package was
// before W-TinyLFU, with no cutoff (#31767), with the cutoff skipping late reads (#19309) and
// with late reads filling free space (#32093); and Belady's optimal policy with bypass, an
// upper bound no online policy reaches. The cache itself is driven as MemCache drives it: on a
// miss, room is made for the value (EvictTo, as a decode reservation does) and then it is set.

import (
	"bufio"
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// simAccess is one read of a trace. late marks a read past the reader cutoff: the cutoff
// policies treat it as #19309 or #32093 did.
type simAccess struct {
	key  uint64
	size int64
	late bool
}

type simPolicy interface {
	// access reads a, the i-th access of the trace, and reports a hit; on a miss it admits a as
	// the policy does.
	access(a simAccess, i int) bool
	// inserted is the bytes the policy has put into cache memory: each one is an allocation
	// in the cache and, once the cache is full, an eviction.
	inserted() int64
}

type simResult struct {
	reqBytes, hitBytes, insertedBytes int64
}

func (r simResult) byteHit() float64 { return float64(r.hitBytes) / float64(r.reqBytes) }

func (r simResult) String() string {
	return fmt.Sprintf("byteHit=%5.1f%% inserted=%5.1f%%", 100*r.byteHit(),
		100*float64(r.insertedBytes)/float64(r.reqBytes))
}

// simulate replays trace on p, counting from the access at index from.
func simulate(p simPolicy, trace []simAccess, from int) simResult {
	var r simResult
	var before int64
	for i, a := range trace {
		if i == from {
			before = p.inserted()
		}
		hit := p.access(a, i)
		if i >= from {
			r.reqBytes += a.size
			if hit {
				r.hitBytes += a.size
			}
		}
	}
	r.insertedBytes = p.inserted() - before
	return r
}

// ---- the cache, driven as MemCache drives it ----

type simCache struct {
	t        testing.TB
	door     bool // ask Admits before putting a missed value into cache memory, as MemCache does
	c        *Cache[int, *value]
	capacity int64
	misuse   atomic.Int32
	ins      int64
}

func newSimCache(t testing.TB, capacity int64, door bool) *simCache {
	return &simCache{t: t, c: newCache(capacity), capacity: capacity, door: door}
}

func (s *simCache) access(a simAccess, _ int) bool {
	k := int(a.key)
	if v, _, ok, _ := s.c.Get(k, nil); ok {
		v.Release()
		return true
	}
	if a.size > s.capacity || s.door && !s.c.Admits(k, a.size) {
		return false
	}
	// A decode reserves its bytes before the value exists: room is made first.
	s.c.EvictTo(context.Background(), s.capacity-a.size)
	v := newValue(k, &s.misuse)
	if inserted, _ := s.c.Set(k, v, a.size); inserted {
		s.ins += a.size
	}
	v.Release()
	if used := s.c.Used(); used > s.capacity {
		s.t.Fatalf("used %d over capacity %d", used, s.capacity)
	}
	return false
}

func (s *simCache) inserted() int64 { return s.ins }

func (s *simCache) close() {
	s.c.EvictTo(context.Background(), 0)
	require.Zero(s.t, s.misuse.Load())
}

// ---- reference policies ----

type simNode struct {
	key        uint64
	size       int64
	freq       int
	prev, next *simNode
}

type simFIFO struct {
	head, tail *simNode
	bytes      int64
}

func (q *simFIFO) push(n *simNode) {
	n.prev, n.next = q.tail, nil
	if q.tail != nil {
		q.tail.next = n
	} else {
		q.head = n
	}
	q.tail = n
	q.bytes += n.size
}

func (q *simFIFO) remove(n *simNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		q.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		q.tail = n.prev
	}
	n.prev, n.next = nil, nil
	q.bytes -= n.size
}

func (q *simFIFO) pop() *simNode {
	n := q.head
	if n != nil {
		q.remove(n)
	}
	return n
}

type simLRU struct {
	capacity, ins int64
	q             simFIFO
	index         map[uint64]*simNode
}

func newSimLRU(capacity int64) *simLRU {
	return &simLRU{capacity: capacity, index: map[uint64]*simNode{}}
}

func (c *simLRU) inserted() int64 { return c.ins }

func (c *simLRU) access(a simAccess, _ int) bool {
	if n, ok := c.index[a.key]; ok {
		c.q.remove(n)
		c.q.push(n)
		return true
	}
	if a.size > c.capacity {
		return false
	}
	for c.q.bytes+a.size > c.capacity {
		delete(c.index, c.q.pop().key)
	}
	n := &simNode{key: a.key, size: a.size}
	c.index[a.key] = n
	c.q.push(n)
	c.ins += a.size
	return false
}

type cutoffMode int

const (
	noCutoff   cutoffMode = iota // #31767: every read is admitted
	cutoffSkip                   // #19309: late reads are not cached
	cutoffFill                   // #32093: late reads only fill free space
)

// simS3FIFO is S3-FIFO as this package implemented it: a small queue of a tenth of the
// capacity, main, and a ghost queue of evicted keys whose return goes to main.
type simS3FIFO struct {
	capacity, ins int64
	mode          cutoffMode
	small, main   simFIFO
	index         map[uint64]*simNode
	ghost         map[uint64]int64
	ghostQ        []uint64
	ghostBytes    int64
}

func newSimS3FIFO(capacity int64, mode cutoffMode) *simS3FIFO {
	return &simS3FIFO{capacity: capacity, mode: mode, index: map[uint64]*simNode{}, ghost: map[uint64]int64{}}
}

func (c *simS3FIFO) inserted() int64 { return c.ins }

func (c *simS3FIFO) used() int64 { return c.small.bytes + c.main.bytes }

func (c *simS3FIFO) remember(n *simNode) {
	c.ghost[n.key] = n.size
	c.ghostQ = append(c.ghostQ, n.key)
	c.ghostBytes += n.size
	for c.ghostBytes > c.capacity*9/10 && len(c.ghostQ) > 0 {
		old := c.ghostQ[0]
		c.ghostQ = c.ghostQ[1:]
		if size, ok := c.ghost[old]; ok {
			c.ghostBytes -= size
			delete(c.ghost, old)
		}
	}
}

func (c *simS3FIFO) evictOne() bool {
	for {
		if c.small.bytes > c.capacity/10 || c.main.head == nil {
			n := c.small.pop()
			if n == nil {
				return false
			}
			if n.freq > 1 {
				n.freq = 0
				c.main.push(n)
				continue
			}
			delete(c.index, n.key)
			c.remember(n)
			return true
		}
		n := c.main.pop()
		if n.freq > 0 {
			n.freq--
			c.main.push(n)
			continue
		}
		delete(c.index, n.key)
		c.remember(n)
		return true
	}
}

func (c *simS3FIFO) access(a simAccess, _ int) bool {
	if n, ok := c.index[a.key]; ok {
		n.freq = min(n.freq+1, 3)
		return true
	}
	if a.size > c.capacity/10 {
		return false
	}
	if a.late && (c.mode == cutoffSkip || c.mode == cutoffFill && c.used()+a.size > c.capacity) {
		return false
	}
	size, ghostHit := c.ghost[a.key]
	if ghostHit {
		c.ghostBytes -= size
		delete(c.ghost, a.key)
	}
	for c.used()+a.size > c.capacity && c.evictOne() {
	}
	n := &simNode{key: a.key, size: a.size}
	c.index[a.key] = n
	if ghostHit {
		c.main.push(n)
	} else {
		c.small.push(n)
	}
	c.ins += a.size
	return false
}

type simItem struct {
	key  uint64
	next int
}

type simHeap []simItem

func (h simHeap) Len() int           { return len(h) }
func (h simHeap) Less(i, j int) bool { return h[i].next > h[j].next }
func (h simHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *simHeap) Push(x any)        { *h = append(*h, x.(simItem)) }
func (h *simHeap) Pop() any {
	o := *h
	x := o[len(o)-1]
	*h = o[:len(o)-1]
	return x
}

// simOPT is Belady's policy with bypass: it evicts the value needed furthest in the future,
// and does not admit a value needed later than everything cached.
type simOPT struct {
	capacity, used, ins int64
	nextUse             []int
	cur                 map[uint64]int
	sizes               map[uint64]int64
	h                   simHeap
}

func newSimOPT(capacity int64, trace []simAccess) *simOPT {
	next := make([]int, len(trace))
	last := map[uint64]int{}
	for i := len(trace) - 1; i >= 0; i-- {
		next[i] = math.MaxInt
		if j, ok := last[trace[i].key]; ok {
			next[i] = j
		}
		last[trace[i].key] = i
	}
	return &simOPT{capacity: capacity, nextUse: next, cur: map[uint64]int{}, sizes: map[uint64]int64{}}
}

func (c *simOPT) inserted() int64 { return c.ins }

func (c *simOPT) access(a simAccess, i int) bool {
	next := c.nextUse[i]
	if _, ok := c.cur[a.key]; ok {
		c.cur[a.key] = next
		heap.Push(&c.h, simItem{a.key, next})
		return true
	}
	if next == math.MaxInt || a.size > c.capacity {
		return false
	}
	for c.used+a.size > c.capacity {
		top := c.h[0]
		if n, ok := c.cur[top.key]; !ok || n != top.next {
			heap.Pop(&c.h)
			continue
		}
		if top.next < next {
			return false
		}
		heap.Pop(&c.h)
		delete(c.cur, top.key)
		c.used -= c.sizes[top.key]
		delete(c.sizes, top.key)
	}
	c.cur[a.key] = next
	c.sizes[a.key] = a.size
	c.used += a.size
	c.ins += a.size
	heap.Push(&c.h, simItem{a.key, next})
	return false
}

// ---- workloads ----

// tpchTable is a TPC-H table: blocks at scale factor 1 and its columns' bytes per row.
type tpchTable struct {
	blocks  int
	columns map[string]int
}

var tpchTables = map[string]tpchTable{
	"lineitem": {600, map[string]int{"orderkey": 8, "partkey": 8, "suppkey": 8, "quantity": 8,
		"extendedprice": 8, "discount": 8, "tax": 8, "returnflag": 1, "linestatus": 1, "shipdate": 4,
		"commitdate": 4, "receiptdate": 4, "shipinstruct": 12, "shipmode": 6}},
	"orders": {150, map[string]int{"orderkey": 8, "custkey": 8, "orderstatus": 1, "totalprice": 8,
		"orderdate": 4, "orderpriority": 9, "shippriority": 4, "comment": 48}},
	"partsupp": {80, map[string]int{"partkey": 8, "suppkey": 8, "availqty": 4, "supplycost": 8}},
	"part": {20, map[string]int{"partkey": 8, "name": 32, "mfgr": 14, "brand": 8, "type": 20,
		"size": 4, "container": 8}},
	"customer": {15, map[string]int{"custkey": 8, "name": 18, "nationkey": 4, "phone": 15,
		"acctbal": 8, "mktsegment": 9}},
	"supplier": {1, map[string]int{"suppkey": 8, "name": 18, "nationkey": 4, "comment": 60}},
	"nation":   {1, map[string]int{"nationkey": 4, "name": 12, "regionkey": 4}},
	"region":   {1, map[string]int{"regionkey": 4, "name": 12}},
}

// tpchQueries lists, for each of Q1 to Q22, the columns each scan reads.
var tpchQueries = [][]string{
	{"lineitem:quantity,extendedprice,discount,tax,returnflag,linestatus,shipdate"},
	{"part:partkey,mfgr,size,type", "supplier:suppkey,name,nationkey,comment", "partsupp:partkey,suppkey,supplycost", "nation:nationkey,name,regionkey", "region:regionkey,name"},
	{"customer:custkey,mktsegment", "orders:orderkey,custkey,orderdate,shippriority", "lineitem:orderkey,extendedprice,discount,shipdate"},
	{"orders:orderkey,orderdate,orderpriority", "lineitem:orderkey,commitdate,receiptdate"},
	{"customer:custkey,nationkey", "orders:orderkey,custkey,orderdate", "lineitem:orderkey,suppkey,extendedprice,discount", "supplier:suppkey,nationkey", "nation:nationkey,name,regionkey", "region:regionkey,name"},
	{"lineitem:shipdate,discount,quantity,extendedprice"},
	{"supplier:suppkey,nationkey", "lineitem:suppkey,orderkey,shipdate,extendedprice,discount", "orders:orderkey,custkey", "customer:custkey,nationkey", "nation:nationkey,name"},
	{"part:partkey,type", "supplier:suppkey,nationkey", "lineitem:partkey,suppkey,orderkey,extendedprice,discount", "orders:orderkey,custkey,orderdate", "customer:custkey,nationkey", "nation:nationkey,regionkey,name", "region:regionkey,name"},
	{"part:partkey,name", "supplier:suppkey,nationkey", "lineitem:partkey,suppkey,orderkey,quantity,extendedprice,discount", "partsupp:partkey,suppkey,supplycost", "orders:orderkey,orderdate", "nation:nationkey,name"},
	{"customer:custkey,name,nationkey,phone,acctbal", "orders:orderkey,custkey,orderdate", "lineitem:orderkey,returnflag,extendedprice,discount", "nation:nationkey,name"},
	{"partsupp:partkey,suppkey,availqty,supplycost", "supplier:suppkey,nationkey", "nation:nationkey,name"},
	{"orders:orderkey,orderpriority", "lineitem:orderkey,shipmode,commitdate,receiptdate,shipdate"},
	{"customer:custkey", "orders:orderkey,custkey,comment"},
	{"lineitem:partkey,extendedprice,discount,shipdate", "part:partkey,type"},
	{"lineitem:suppkey,extendedprice,discount,shipdate", "supplier:suppkey,name"},
	{"partsupp:partkey,suppkey", "part:partkey,brand,type,size", "supplier:suppkey,comment"},
	{"lineitem:partkey,quantity,extendedprice", "part:partkey,brand,container"},
	{"customer:custkey,name", "orders:orderkey,custkey,orderdate,totalprice", "lineitem:orderkey,quantity"},
	{"lineitem:partkey,quantity,extendedprice,discount,shipinstruct,shipmode", "part:partkey,brand,size,container"},
	{"supplier:suppkey,name,nationkey", "nation:nationkey,name", "partsupp:partkey,suppkey,availqty", "part:partkey,name", "lineitem:partkey,suppkey,quantity,shipdate"},
	{"supplier:suppkey,name,nationkey", "lineitem:orderkey,suppkey,commitdate,receiptdate", "orders:orderkey,orderstatus", "nation:nationkey,name"},
	{"customer:custkey,phone,acctbal", "orders:custkey"},
}

// simKeys gives each (table, column, block) a key.
type simKeys map[string]uint64

func (k simKeys) of(name string) uint64 {
	if id, ok := k[name]; ok {
		return id
	}
	id := uint64(len(k) + 1)
	k[name] = id
	return id
}

// tpchTrace runs Q1 to Q22 turns times at scale factor scale, each scan reading its columns
// block by block. A column block holds rowsPerBlock rows. A scan's reads past its first
// cutoffShare of a table's blocks are late, as past the reader cutoff.
func tpchTrace(scale, turns int, cutoffShare float64) (trace []simAccess, workingSet int64) {
	const rowsPerBlock = 1024
	keys := simKeys{}
	seen := map[uint64]bool{}
	for turn := 0; turn < turns; turn++ {
		for _, query := range tpchQueries {
			for _, scan := range query {
				table, columns, _ := strings.Cut(scan, ":")
				def := tpchTables[table]
				blocks := def.blocks * scale
				if table == "nation" || table == "region" {
					blocks = def.blocks
				}
				cutoff := max(1, int(float64(blocks)*cutoffShare))
				for b := 0; b < blocks; b++ {
					for _, column := range strings.Split(columns, ",") {
						key := keys.of(table + "." + column + "." + strconv.Itoa(b))
						size := int64(def.columns[column] * rowsPerBlock)
						if !seen[key] {
							seen[key] = true
							workingSet += size
						}
						trace = append(trace, simAccess{key: key, size: size, late: b >= cutoff})
					}
				}
			}
		}
	}
	return trace, workingSet
}

// simPolicies are the policies compared on a trace.
func simPolicies(t testing.TB, capacity int64, trace []simAccess, includeOPT ...bool) ([]string, []simPolicy, func()) {
	cache := newSimCache(t, capacity, true)
	nodoor := newSimCache(t, capacity, false)
	names := []string{"wtinylfu", "wtinylfu-nodoor", "s3fifo", "s3fifo+skip", "s3fifo+fill", "lru"}
	policies := []simPolicy{cache, nodoor, newSimS3FIFO(capacity, noCutoff), newSimS3FIFO(capacity, cutoffSkip),
		newSimS3FIFO(capacity, cutoffFill), newSimLRU(capacity)}
	if len(includeOPT) == 0 || includeOPT[0] {
		names = append(names, "opt")
		policies = append(policies, newSimOPT(capacity, trace))
	}
	return names, policies, func() { cache.close(); nodoor.close() }
}

func compare(t testing.TB, label string, capacity int64, trace []simAccess, from int, includeOPT ...bool) map[string]simResult {
	names, policies, done := simPolicies(t, capacity, trace, includeOPT...)
	defer done()
	results := map[string]simResult{}
	for i, p := range policies {
		results[names[i]] = simulate(p, trace, from)
		t.Logf("%s %-12s %v", label, names[i], results[names[i]])
	}
	return results
}

// TPC-H run three times over, as the regression runs at 1T did (#31868), with the cache from a
// twentieth of the data to more than all of it. Where the data is many times the cache, the
// cache keeps a stable part of it, more than the cutoffs did and far more than S3-FIFO without
// them, and puts few of the values it misses into cache memory; where the data fits, every read
// after the first turn hits, which skipping late reads prevented. Without the admission check
// ("nodoor") nearly every missed byte is allocated in the cache and evicted again.
func TestPolicyTPCH(t *testing.T) {
	trace, workingSet := tpchTrace(1, 3, 0.03)
	from := len(trace) / 3
	for _, share := range []float64{0.05, 0.15, 0.3, 0.6, 1.1} {
		t.Run(fmt.Sprintf("cache=%3.0f%%", 100*share), func(t *testing.T) {
			t.Parallel()
			capacity := int64(float64(workingSet) * share)
			// These assertions do not consume OPT; skip its construction and full-trace simulation.
			r := compare(t, fmt.Sprintf("cache=%3.0f%%", 100*share), capacity, trace, from, false)
			ours := r["wtinylfu"]
			for _, other := range []string{"s3fifo", "s3fifo+skip", "s3fifo+fill", "lru"} {
				assert.GreaterOrEqual(t, ours.byteHit(), r[other].byteHit(), "share %v, %s", share, other)
			}
			if share < 1 {
				assert.Less(t, ours.insertedBytes, r["s3fifo"].insertedBytes/3, "share %v: churn", share)
			} else {
				assert.Greater(t, ours.byteHit(), 0.99, "share %v: the data fits", share)
			}
		})
	}
}

// Point lookups on a small index, read throughout, while scans of ten times the cache run
// (MO-Cloud #2575, #19507): the index stays cached.
func TestPolicyPointLookupsSurviveScans(t *testing.T) {
	const capacity, block = 1 << 20, 4 << 10
	var trace []simAccess
	var indexReads []int
	for i := 0; i < 20*capacity/block; i++ {
		trace = append(trace, simAccess{key: uint64(1_000_000 + i%(10*capacity/block)), size: block, late: i%(capacity/block) > 16})
		if i%4 == 0 {
			indexReads = append(indexReads, len(trace))
			trace = append(trace, simAccess{key: uint64(1 + (i/4*7919)%64), size: block / 4})
		}
	}
	for _, name := range []string{"wtinylfu", "s3fifo"} {
		var p simPolicy = newSimS3FIFO(capacity, noCutoff)
		if name == "wtinylfu" {
			cache := newSimCache(t, capacity, true)
			defer cache.close()
			p = cache
		}
		hits := 0
		next := 0
		for i, a := range trace {
			hit := p.access(a, i)
			if next < len(indexReads) && indexReads[next] == i {
				next++
				if hit && i > len(trace)/10 {
					hits++
				}
			}
		}
		share := float64(hits) / float64(len(indexReads)*9/10)
		t.Logf("%-8s index hit ratio %.3f", name, share)
		if name == "wtinylfu" {
			require.Greater(t, share, 0.97)
		}
	}
}

// A loop of twice the cache, then a new working set of half of it: the cache moves to the new
// one, while a cache that only fills free space keeps the old loop (the frozen cache).
func TestPolicyMovesToNewWorkingSet(t *testing.T) {
	const capacity, block = 1 << 20, 4 << 10
	var trace []simAccess
	for pass := 0; pass < 4; pass++ {
		for k := 0; k < 2*capacity/block; k++ {
			trace = append(trace, simAccess{key: uint64(k), size: block, late: k > 16})
		}
	}
	for pass := 0; pass < 12; pass++ {
		for k := 0; k < capacity/2/block; k++ {
			trace = append(trace, simAccess{key: uint64(1_000_000 + k), size: block, late: k > 16})
		}
	}
	from := len(trace) - 3*(capacity/2/block)
	r := compare(t, "shift", capacity, trace, from)
	require.Greater(t, r["wtinylfu"].byteHit(), 0.99)
}

// Once the old hot set stops being read, a fitting new set must be able to
// displace it even if both sets have saturated their frequency counters.
func TestPolicyMovesPastSaturatedVictim(t *testing.T) {
	cache := newSimCache(t, 4<<10, true)
	t.Cleanup(cache.close)
	old := simAccess{key: 1, size: 3 << 10}
	fresh := simAccess{key: 2, size: 3 << 10}
	require.False(t, cache.access(old, 0))
	for range sketchMaxFrequency {
		require.True(t, cache.access(old, 0))
	}
	challenge := func() {
		t.Helper()
		for range staleVictimChecks - 1 {
			require.False(t, cache.access(fresh, 0))
		}
	}
	challenge()
	// Reading the incumbent gives it another CLOCK chance.
	require.True(t, cache.access(old, 0))
	challenge()
	// Replacing it starts at a fresh queue position, too.
	replacement := newValue(int(old.key), &cache.misuse)
	replaced := cache.c.Replace(int(old.key), replacement, old.size)
	replacement.Release()
	require.True(t, replaced)
	challenge()
	require.False(t, cache.access(simAccess{key: 3, size: old.size}, 0))
	require.True(t, cache.c.Contains(int(old.key)), "a cold key cannot displace even a stale resident")
	require.False(t, cache.access(fresh, 0))
	require.True(t, cache.access(fresh, 0), "the equally hot key can now displace the stale resident")
}

// A repeated scan can saturate every counter before the regular aging sample.
// Its equally hot blocks should keep close to half of the reads cached, with few replacements.
func TestPolicySaturatedScanChurn(t *testing.T) {
	const slots, size = 120, 4096
	const keys = 2 * slots
	cache := newSimCache(t, slots*size, true)
	t.Cleanup(cache.close)
	trace := make([]simAccess, (32+24)*keys)
	for i := range trace {
		trace[i] = simAccess{key: uint64(i % keys), size: size}
	}
	result := simulate(cache, trace, 32*keys)
	require.Greater(t, result.byteHit(), 0.45)
	require.Less(t, result.insertedBytes, result.reqBytes/50, "fewer than 2% of scanned bytes reinserted")
}

// A loop over four times the cache of values of varied sizes, as column chunks are: the cache
// keeps a quarter of the bytes. Evicting a value larger than the one coming in leaves the cache
// below its capacity; a newcomer let into that gap without being judged would take a
// resident's place, and the loop's hits would fall away (19.8% instead of 25% when Admits
// counted the window's share as room).
func TestPolicyLoopOfVariedSizes(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	const keys = 20000
	sizes := make([]int64, keys)
	var total int64
	for i := range sizes {
		sizes[i] = int64(16<<10 + r.Intn(1<<20))
		total += sizes[i]
	}
	var trace []simAccess
	for pass := 0; pass < 6; pass++ {
		for k := 0; k < keys; k++ {
			trace = append(trace, simAccess{key: uint64(k), size: sizes[k]})
		}
	}
	// Only the W-TinyLFU result is asserted; do not replay the trace through
	// reference policies whose results are not consumed.
	cache := newSimCache(t, total/4, true)
	defer cache.close()
	r2 := simulate(cache, trace, 5*keys)
	t.Logf("varied wtinylfu %v", r2)
	require.Greater(t, r2.byteHit(), 0.24)
	require.Less(t, r2.insertedBytes, total/20, "few misses enter cache memory")
}

// replayTraceEnv names a MemCache trace to replay in TestReplayMemCacheTrace, and
// replayCapsEnv the capacities in GiB, comma separated. A trace is a sequence of 16-byte
// little-endian records: key uint64, size uint32, kind uint8 (1 hit, 2 miss, 3 fill), late
// uint8 (1 past the reader cutoff), two bytes of padding. Hits and misses are accesses; a
// fill gives the size of a key whose miss recorded none.
const (
	replayTraceEnv = "MO_MEMCACHE_TRACE"
	replayCapsEnv  = "MO_MEMCACHE_TRACE_CAPS"
)

func loadMemCacheTrace(t testing.TB, path string) []simAccess {
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<22)
	sizes := map[uint64]int64{}
	var trace []simAccess
	var rec [16]byte
	for {
		if _, err := io.ReadFull(r, rec[:]); err != nil {
			break
		}
		key := binary.LittleEndian.Uint64(rec[0:])
		size := int64(binary.LittleEndian.Uint32(rec[8:]))
		switch rec[12] {
		case 1, 2:
			if size > 0 {
				sizes[key] = size
			}
			trace = append(trace, simAccess{key: key, size: size, late: rec[13] == 1})
		case 3:
			sizes[key] = size
		}
	}
	out := trace[:0]
	for _, a := range trace {
		if s := sizes[a.key]; s > 0 {
			a.size = s
			out = append(out, a)
		}
	}
	return out
}

// TestReplayMemCacheTrace replays a recorded trace, which takes minutes for a TPC-H SF100 run:
// it is skipped unless MO_MEMCACHE_TRACE names one. The first quarter warms the caches.
func TestReplayMemCacheTrace(t *testing.T) {
	path := os.Getenv(replayTraceEnv)
	if path == "" {
		t.Skipf("set %s to a MemCache trace to replay", replayTraceEnv)
	}
	trace := loadMemCacheTrace(t, path)
	sizes := map[uint64]int64{}
	for _, a := range trace {
		sizes[a.key] = a.size
	}
	var workingSet int64
	for _, s := range sizes {
		workingSet += s
	}
	t.Logf("accesses %d, distinct %d, working set %.1f GiB", len(trace), len(sizes), float64(workingSet)/(1<<30))
	caps := os.Getenv(replayCapsEnv)
	if caps == "" {
		caps = "4,8,16,32,64"
	}
	for _, field := range strings.Split(caps, ",") {
		gib, err := strconv.ParseFloat(field, 64)
		require.NoError(t, err)
		compare(t, fmt.Sprintf("cache=%gGiB", gib), int64(gib*(1<<30)), trace, len(trace)/4)
	}
}

// BenchmarkPolicyTPCH reports byte hit ratios on TPC-H at scale factor 10 for the cache and the
// reference policies, with the cache from a fiftieth of the data to all of it.
func BenchmarkPolicyTPCH(b *testing.B) {
	trace, workingSet := tpchTrace(10, 3, 0.003)
	from := len(trace) / 3
	for _, share := range []float64{0.02, 0.1, 0.3, 0.6, 1.1} {
		capacity := int64(float64(workingSet) * share)
		b.Run(fmt.Sprintf("cache=%g", share), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				names, policies, done := simPolicies(b, capacity, trace)
				for j, p := range policies {
					r := simulate(p, trace, from)
					b.ReportMetric(100*r.byteHit(), names[j]+"-hit%")
				}
				done()
			}
		})
	}
}
