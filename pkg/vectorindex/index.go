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

package vectorindex

import (
	"container/heap"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"io"
	"os"
	"sync"
)

// get the checksum of the file
func CheckSum(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := md5.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	chksum := hex.EncodeToString(h.Sum(nil))

	return chksum, nil
}

func CheckSumFromBuffer(b []byte) string {
	chksum := fmt.Sprintf("%x", md5.Sum(b))
	return chksum
}

// Priority Queue/Heap structure for getting N-Best results from multiple mini-indexes
type SearchResultIf interface {
	GetDistance() float64
}
type SearchResult struct {
	Id       int64
	Distance float64
}

func (s *SearchResult) GetDistance() float64 {
	return s.Distance
}

type SearchResultAnyKey struct {
	Id       any
	Distance float64
}

func (s *SearchResultAnyKey) GetDistance() float64 {
	return s.Distance
}

// Non thread-safe heap struct
type SearchResultHeap []SearchResultIf

func (h SearchResultHeap) Len() int { return len(h) }

func (h SearchResultHeap) Less(i, j int) bool {
	return h[i].GetDistance() < h[j].GetDistance()
}

func (h SearchResultHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *SearchResultHeap) Push(x any) {
	item := x.(SearchResultIf)
	*h = append(*h, item)
}

func (h *SearchResultHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[0 : n-1]
	return item
}

type SearchResultMaxHeap []SearchResultIf

func (h SearchResultMaxHeap) Len() int { return len(h) }

func (h SearchResultMaxHeap) Less(i, j int) bool {
	return h[i].GetDistance() > h[j].GetDistance()
}

func (h SearchResultMaxHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *SearchResultMaxHeap) Push(x any) {
	item := x.(SearchResultIf)
	*h = append(*h, item)
}

func (h *SearchResultMaxHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[0 : n-1]
	return item
}

// Thread-safe Heap struct
// maxHeapPrealloc caps the heap's INITIAL allocation so a very large limit does not
// preallocate a huge slice up front; the heap still grows on demand up to its limit.
const maxHeapPrealloc = 1 << 20

// SearchResultSafeHeap is a concurrency-safe BOUNDED top-K heap: it retains only the
// `limit` smallest-distance results, evicting the current worst once full. This bounds
// peak merge memory to O(limit) even when many index shards each contribute up to `limit`
// candidates, instead of O(shard_count * limit) (#25637). It is a max-heap internally, so
// the root is the worst (largest distance) of the retained set and is evicted in O(log k).
type SearchResultSafeHeap struct {
	mutex   sync.Mutex
	limit   int
	resheap SearchResultMaxHeap
}

func NewSearchResultSafeHeap(limit int) *SearchResultSafeHeap {
	prealloc := limit
	if prealloc > maxHeapPrealloc {
		prealloc = maxHeapPrealloc
	}
	if prealloc < 0 {
		prealloc = 0
	}
	h := &SearchResultSafeHeap{limit: limit}
	h.resheap = make(SearchResultMaxHeap, 0, prealloc)
	heap.Init(&h.resheap)
	return h
}

func (h *SearchResultSafeHeap) Len() int {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.resheap.Len()
}

// Push retains srif only if the heap is not yet full, or srif is closer (smaller distance)
// than the current worst retained result — in which case it evicts that worst. Otherwise
// srif is discarded. Safe for concurrent callers.
func (h *SearchResultSafeHeap) Push(srif SearchResultIf) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if h.limit <= 0 {
		return
	}
	if h.resheap.Len() < h.limit {
		heap.Push(&h.resheap, srif)
		return
	}
	// Full: replace the worst (root of the max-heap) iff srif is strictly better.
	if srif.GetDistance() < h.resheap[0].GetDistance() {
		h.resheap[0] = srif
		heap.Fix(&h.resheap, 0)
	}
}

// Pop removes and returns the current WORST (largest distance) retained result. Callers
// draining for ascending (nearest-first) output should fill their result buffer back-to-front.
func (h *SearchResultSafeHeap) Pop() SearchResultIf {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	x := heap.Pop(&h.resheap).(SearchResultIf)
	return x
}

// HeapKeyType is the constraint for keys stored in FastMaxHeap.
type HeapKeyType interface {
	int64 | uint32 | int32
}

// FastMaxHeap is a highly optimized, generic bounded max-heap designed specifically for
// vector search Top-K operations.
//
// Benefits over standard container/heap:
//  1. Zero Interface Boxing: By using generics and specific array layouts, it completely avoids
//     the heap-escape "boxing" allocations caused by passing interface{} around.
//  2. Struct of Arrays (SoA): Uses independent slices for keys and distances rather than an
//     Array of Structs (AoS). This dramatically improves CPU cache locality during distance
//     comparisons.
//  3. Inline Array Reuse: Requires passing pre-allocated backing buffers to ensure zero
//     allocations inside tight loops.
//  4. Bounded Logic: Natively handles "Limit/K" bounded sizing directly during the push step,
//     reducing structural overhead.
type FastMaxHeap[T types.RealNumbers, K HeapKeyType] struct {
	keys      []K
	distances []T
	size      int
	limit     int
	tieByKey  bool
}

// NewFastMaxHeap initializes the FastMaxHeap using caller-provided buffer slices
// to guarantee zero-allocation operations during tight query loops.
func NewFastMaxHeap[T types.RealNumbers, K HeapKeyType](limit int, keysBuf []K, distsBuf []T) *FastMaxHeap[T, K] {
	return &FastMaxHeap[T, K]{
		keys:      keysBuf,
		distances: distsBuf,
		size:      0,
		limit:     limit,
	}
}

// BreakTiesByKey selects the smallest keys among equal distances.
func (h *FastMaxHeap[T, K]) BreakTiesByKey() {
	h.tieByKey = true
}

func (h *FastMaxHeap[T, K]) noWorse(i, j int) bool {
	if h.tieByKey && h.distances[i] == h.distances[j] {
		return h.keys[i] <= h.keys[j]
	}
	return h.distances[i] <= h.distances[j]
}

func (h *FastMaxHeap[T, K]) worse(i, j int) bool {
	if h.tieByKey && h.distances[i] == h.distances[j] {
		return h.keys[i] > h.keys[j]
	}
	return h.distances[i] > h.distances[j]
}

func (h *FastMaxHeap[T, K]) siftUp(j int) {
	for {
		i := (j - 1) / 2 // parent
		if i == j || h.noWorse(j, i) {
			break
		}
		h.distances[i], h.distances[j] = h.distances[j], h.distances[i]
		h.keys[i], h.keys[j] = h.keys[j], h.keys[i]
		j = i
	}
}

func (h *FastMaxHeap[T, K]) siftDown(i0, n int) {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 { // j1 < 0 after int overflow
			break
		}
		j := j1 // left child
		if j2 := j1 + 1; j2 < n && h.worse(j2, j1) {
			j = j2 // right child
		}
		if h.noWorse(j, i) {
			break
		}
		h.distances[i], h.distances[j] = h.distances[j], h.distances[i]
		h.keys[i], h.keys[j] = h.keys[j], h.keys[i]
		i = j
	}
}

// Push inserts a new element into the max-heap. If the heap is at its limit,
// it replaces the maximum (root) element if the new distance is smaller.
func (h *FastMaxHeap[T, K]) Push(key K, dist T) {
	if h.size < h.limit {
		h.distances[h.size] = dist
		h.keys[h.size] = key
		h.siftUp(h.size)
		h.size++
	} else if dist < h.distances[0] || h.tieByKey && dist == h.distances[0] && key < h.keys[0] {
		h.distances[0] = dist
		h.keys[0] = key
		h.siftDown(0, h.limit)
	}
}

// Len reports how many elements the heap currently holds (0..limit).
func (h *FastMaxHeap[T, K]) Len() int { return h.size }

// Full reports whether the heap has reached its bounded capacity (limit). Once full,
// Push only admits an element whose distance is smaller than the current root.
func (h *FastMaxHeap[T, K]) Full() bool { return h.size >= h.limit }

// Peek returns the root — the element with the LARGEST distance, i.e. the eviction
// candidate and the bounded-top-k threshold — without removing it. ok is false when the
// heap is empty. Callers use this for early-termination / pruning against the current
// worst-kept distance.
func (h *FastMaxHeap[T, K]) Peek() (K, T, bool) {
	if h.size == 0 {
		var zeroK K
		var zeroT T
		return zeroK, zeroT, false
	}
	return h.keys[0], h.distances[0], true
}

// Pop extracts the element with the largest distance from the max-heap.
func (h *FastMaxHeap[T, K]) Pop() (K, T, bool) {
	if h.size == 0 {
		var zero K
		return zero, 0, false
	}
	h.size--
	key := h.keys[0]
	dist := h.distances[0]

	h.keys[0] = h.keys[h.size]
	h.distances[0] = h.distances[h.size]
	h.siftDown(0, h.size)

	return key, dist, true
}

// Thread-safe wrapper for FastMaxHeap
type FastMaxHeapSafe[T types.RealNumbers, K HeapKeyType] struct {
	mutex sync.Mutex
	heap  *FastMaxHeap[T, K]
}

// NewFastMaxHeapSafe creates a thread-safe FastMaxHeap
func NewFastMaxHeapSafe[T types.RealNumbers, K HeapKeyType](limit int, keysBuf []K, distsBuf []T) *FastMaxHeapSafe[T, K] {
	return &FastMaxHeapSafe[T, K]{
		heap: NewFastMaxHeap[T, K](limit, keysBuf, distsBuf),
	}
}

func (s *FastMaxHeapSafe[T, K]) Push(key K, dist T) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.heap.Push(key, dist)
}

func (s *FastMaxHeapSafe[T, K]) Pop() (K, T, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.heap.Pop()
}
