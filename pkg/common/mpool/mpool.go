// Copyright 2021 - 2022 Matrix Origin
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

package mpool

import (
	"fmt"
	"math"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/stack"
	"go.uber.org/zap"
)

// debugPoisonOnFree, when enabled, fills freed memory with 0xDD bytes before
// releasing it to the C allocator. This makes use-after-free bugs deterministically
// visible in tests instead of silently reading stale-but-valid data.
var debugPoisonOnFree atomic.Bool

func EnableDebugPoisonOnFree()  { debugPoisonOnFree.Store(true) }
func DisableDebugPoisonOnFree() { debugPoisonOnFree.Store(false) }

// Mo's extremely simple memory pool.
// Stats
type MPoolStats struct {
	NumAlloc         atomic.Int64 // number of allocations
	NumFree          atomic.Int64 // number of frees
	NumAllocBytes    atomic.Int64 // number of bytes allocated
	NumFreeBytes     atomic.Int64 // number of bytes freed
	NumCurrBytes     atomic.Int64 // current number of bytes
	NumCrossPoolFree atomic.Int64 // number of cross pool free
	HighWaterMark    atomic.Int64 // high water mark

	// xpool frees are really bugs.  we always record them for debugging.
	mu        sync.Mutex
	xpoolFree map[string]detailInfo
}

type onHeapOwnershipShard struct {
	// value packs objects in the high 32 bits and the low 32 bits of the byte
	// count. byteOverflow holds complete 2^32-byte carry units, keeping the
	// combined byte count exact within the int64 diagnostic range.
	value        atomic.Uint64
	byteOverflow atomic.Int64
}

// onHeapOwnership survives pool deletion through live pointer metadata. Keep
// it separate from MPool so late frees do not retain the pool's diagnostic maps.
// Counter updates follow the pointer's registry shard, avoiding one shared
// cache line on every allocation and free. Diagnostics read only these fixed
// slots and never scan pointer metadata.
type onHeapOwnership struct {
	id     int64 // Immutable identity; never retains the MPool.
	shards [numPtrShards]onHeapOwnershipShard
}

func (s *onHeapOwnership) recordAlloc(shardIndex int, sz int64) {
	shard := &s.shards[shardIndex]
	shard.add(sz, 1)
}

func (s *onHeapOwnership) recordFree(shardIndex int, sz, objects int64) {
	if sz < 0 || objects < 0 {
		panic(moerr.NewInternalErrorNoCtx("mpool on-heap ownership freed a negative value"))
	}
	shard := &s.shards[shardIndex]
	shard.add(-sz, -objects)
}

func (c *onHeapOwnershipShard) add(bytesDelta, objectsDelta int64) {
	if bytesDelta > math.MaxInt32 || bytesDelta < math.MinInt32 {
		panic(moerr.NewInternalErrorNoCtx("mpool on-heap ownership delta is too large"))
	}
	if objectsDelta > math.MaxUint32 || objectsDelta < -math.MaxUint32 {
		panic(moerr.NewInternalErrorNoCtx("mpool on-heap ownership object delta is too large"))
	}
	current := c.value.Load()
	currentObjects := int64(current >> 32)
	if objectsDelta > 0 && currentObjects > math.MaxUint32-objectsDelta {
		panic(moerr.NewInternalErrorNoCtx("mpool on-heap ownership object count overflow"))
	}
	if objectsDelta < 0 && currentObjects < -objectsDelta {
		panic(moerr.NewInternalErrorNoCtx("mpool freed more on-heap ownership than allocated"))
	}

	delta := uint64(uint32(bytesDelta)) | uint64(uint32(objectsDelta))<<32
	next := c.value.Add(delta)
	currentBytes, nextBytes := uint32(current), uint32(next)
	if nextBytes < currentBytes {
		if bytesDelta > 0 {
			c.byteOverflow.Add(1)
			c.value.Add(uint64(math.MaxUint32) << 32)
		} else if bytesDelta < 0 {
			c.value.Add(uint64(math.MaxUint32) << 32)
		}
	} else if nextBytes > currentBytes && bytesDelta < 0 {
		c.byteOverflow.Add(-1)
	}
	if bytesDelta < 0 || objectsDelta < 0 {
		bytes, objects := c.outstanding()
		if bytes < 0 || objects < 0 {
			panic(moerr.NewInternalErrorNoCtx("mpool freed more on-heap ownership than allocated"))
		}
	}
}

func (c *onHeapOwnershipShard) outstanding() (bytes, objects int64) {
	value := c.value.Load()
	bytes = int64(uint32(value)) + c.byteOverflow.Load()<<32
	objects = int64(value >> 32)
	return bytes, objects
}

func (s *onHeapOwnership) outstanding() (bytes, objects int64) {
	for shardIndex := range s.shards {
		shardBytes, shardObjects := s.shards[shardIndex].outstanding()
		bytes += shardBytes
		objects += shardObjects
	}
	return bytes, objects
}

func (s *onHeapOwnership) reset() {
	for shardIndex := range s.shards {
		s.shards[shardIndex].value.Store(0)
		s.shards[shardIndex].byteOverflow.Store(0)
	}
}

// OnHeapOwnershipStats tracks the minimum logical-ownership facts needed to
// detect an on-heap allocation whose owner has not called Free. It is smaller
// than MPoolStats because on-heap ownership does not participate in admission
// and does not need cumulative allocation traffic counters.
type OnHeapOwnershipStats struct {
	NumCurrBytes   atomic.Int64
	NumCurrObjects atomic.Int64
	HighWaterMark  atomic.Int64
}

func (s *OnHeapOwnershipStats) recordAlloc(sz int64) {
	curr := s.NumCurrBytes.Add(sz)
	s.NumCurrObjects.Add(1)
	for {
		peak := s.HighWaterMark.Load()
		if curr <= peak || s.HighWaterMark.CompareAndSwap(peak, curr) {
			return
		}
	}
}

func (s *OnHeapOwnershipStats) recordFree(sz, objects int64) {
	if sz < 0 || objects < 0 {
		panic(moerr.NewInternalErrorNoCtx("mpool on-heap ownership freed a negative value"))
	}
	bytes := s.NumCurrBytes.Add(-sz)
	count := s.NumCurrObjects.Add(-objects)
	if bytes < 0 || count < 0 {
		panic(moerr.NewInternalErrorNoCtx("mpool freed more on-heap ownership than allocated"))
	}
}

func (s *OnHeapOwnershipStats) ReportJson() string {
	if s.HighWaterMark.Load() == 0 {
		return ""
	}
	return fmt.Sprintf(
		`{"currBytes": %d,"currObjects": %d,"highWaterMark": %d}`,
		s.NumCurrBytes.Load(),
		s.NumCurrObjects.Load(),
		s.HighWaterMark.Load(),
	)
}

// ResourcePeakEpoch is an opaque, statement-scoped observation token.  Its
// peak remains readable after the epoch is ended, but allocations are only
// published while the token is the pool's current epoch.
type ResourcePeakEpoch struct {
	owner *MPool
	peak  atomic.Int64
	ended atomic.Bool
}

// resourceMemoryStats observes successful off-heap allocation ownership only.
// It is deliberately separate from MPoolStats: the latter preserves legacy
// admission behavior and may temporarily record a reservation that is later
// compensated when an allocation exceeds a cap.
type resourceMemoryStats struct {
	allocated     atomic.Int64
	freed         atomic.Int64
	live          atomic.Int64
	peak          atomic.Int64
	crossPoolFree atomic.Int64
}

func (s *resourceMemoryStats) recordAlloc(sz int64) int64 {
	s.allocated.Add(sz)
	curr := s.live.Add(sz)
	for {
		peak := s.peak.Load()
		if curr <= peak || s.peak.CompareAndSwap(peak, curr) {
			return curr
		}
	}
}

func (s *resourceMemoryStats) recordFree(sz int64) {
	s.freed.Add(sz)
	s.live.Add(-sz)
}

func (e *ResourcePeakEpoch) recordPeak(curr int64) {
	if e == nil || curr < 0 || e.ended.Load() {
		return
	}
	for {
		peak := e.peak.Load()
		if curr <= peak {
			return
		}
		if e.ended.Load() {
			return
		}
		if e.peak.CompareAndSwap(peak, curr) {
			return
		}
	}
}

func (s *MPoolStats) Init() {
	s.xpoolFree = make(map[string]detailInfo)
}

func (s *MPoolStats) Report(tab string) string {
	if s.HighWaterMark.Load() == 0 {
		// empty, reduce noise.
		return ""
	}

	ret := ""
	ret += fmt.Sprintf("%s allocations : %d\n", tab, s.NumAlloc.Load())
	ret += fmt.Sprintf("%s frees : %d\n", tab, s.NumFree.Load())
	ret += fmt.Sprintf("%s alloc bytes : %d\n", tab, s.NumAllocBytes.Load())
	ret += fmt.Sprintf("%s free bytes : %d\n", tab, s.NumFreeBytes.Load())
	ret += fmt.Sprintf("%s current bytes : %d\n", tab, s.NumCurrBytes.Load())
	ret += fmt.Sprintf("%s cross pool frees : %d\n", tab, s.NumCrossPoolFree.Load())
	ret += fmt.Sprintf("%s high water mark : %d\n", tab, s.HighWaterMark.Load())
	return ret
}

func (s *MPoolStats) ReportJson() string {
	if s.HighWaterMark.Load() == 0 {
		return ""
	}

	ret := "{"
	ret += fmt.Sprintf("\"alloc\": %d,", s.NumAlloc.Load())
	ret += fmt.Sprintf("\"free\": %d,", s.NumFree.Load())
	ret += fmt.Sprintf("\"allocBytes\": %d,", s.NumAllocBytes.Load())
	ret += fmt.Sprintf("\"freeBytes\": %d,", s.NumFreeBytes.Load())
	ret += fmt.Sprintf("\"currBytes\": %d,", s.NumCurrBytes.Load())
	ret += fmt.Sprintf("\"crossPoolFrees\": %d,", s.NumCrossPoolFree.Load())
	ret += fmt.Sprintf("\"highWaterMark\": %d", s.HighWaterMark.Load())
	ret += "}"
	return ret
}

// Update alloc stats, return curr bytes
func (s *MPoolStats) RecordAlloc(tag string, sz int64) int64 {
	s.NumAlloc.Add(1)
	s.NumAllocBytes.Add(sz)
	curr := s.NumCurrBytes.Add(sz)
	hwm := s.HighWaterMark.Load()
	for curr > hwm {
		if s.HighWaterMark.CompareAndSwap(hwm, curr) {
			if curr/GB != hwm/GB {
				logutil.Infof("MPool %s new high watermark\n%s", tag, s.Report("    "))
			}
			break
		}
		hwm = s.HighWaterMark.Load()
	}
	return curr
}

// Update free stats, return curr bytes.
func (s *MPoolStats) RecordFree(tag string, sz int64) int64 {
	if sz < 0 {
		logutil.Errorf("Mpool %s free bug, stats: %s", tag, s.Report("    "))
		panic(moerr.NewInternalErrorNoCtx("mpool freed -1"))
	}
	s.NumFree.Add(1)
	s.NumFreeBytes.Add(sz)
	curr := s.NumCurrBytes.Add(-sz)
	if curr < 0 {
		logutil.Errorf("Mpool %s free bug, stats: %s", tag, s.Report("    "))
		panic(moerr.NewInternalErrorNoCtx("mpool freed more bytes than alloc"))
	}
	return curr
}

func (s *MPoolStats) RecordXPoolFree(detail string, nb int64) {
	s.NumCrossPoolFree.Add(1)

	s.mu.Lock()
	defer s.mu.Unlock()
	info := s.xpoolFree[detail]
	info.cnt += 1
	info.bytes += nb
	s.xpoolFree[detail] = info
}

func (s *MPoolStats) RecordManyFrees(tag string, nfree, sz int64) int64 {
	if sz < 0 {
		logutil.Errorf("Mpool %s free bug, stats: %s", tag, s.Report("    "))
		panic(moerr.NewInternalErrorNoCtx("mpool freed -1"))
	}
	s.NumFree.Add(nfree)
	s.NumFreeBytes.Add(sz)
	curr := s.NumCurrBytes.Add(-sz)
	if curr < 0 {
		logutil.Errorf("Mpool %s free many bug, stats: %s", tag, s.Report("    "))
		panic(moerr.NewInternalErrorNoCtx("mpool freemany freed more bytes than alloc"))
	}
	return curr
}

const (
	kMemHdrSz = 16
)

const (
	B  = 1
	KB = 1024
	MB = 1024 * KB
	GB = 1024 * MB
	TB = 1024 * GB
	PB = 1024 * TB
)

// Memory header, kMemHdrSz bytes.
type memHdr struct {
	poolId  int64
	allocSz int32
	guard   [3]uint8
	kind    uint8
}

const (
	memKindOnHeap uint8 = iota
	memKindOffHeap
	memKindAccountedOffHeap
	memKindAdmittedOffHeap
)

func init() {
	if unsafe.Sizeof(memHdr{}) != kMemHdrSz {
		panic("memory header size assertion failed")
	}
}

func (pHdr memHdr) isOffHeap() bool {
	return pHdr.kind != memKindOnHeap
}

func (pHdr memHdr) isAccounted() bool {
	return pHdr.kind == memKindAccountedOffHeap
}

func (pHdr memHdr) isAdmitted() bool {
	return pHdr.kind == memKindAdmittedOffHeap
}

func (pHdr *memHdr) SetGuard() {
	pHdr.guard[0] = 0xDE
	pHdr.guard[1] = 0xAD
	pHdr.guard[2] = 0xBF
}

func (pHdr *memHdr) CheckGuard() bool {
	return pHdr.guard[0] == 0xDE && pHdr.guard[1] == 0xAD && pHdr.guard[2] == 0xBF
}

type detailInfo struct {
	cnt, bytes int64
}

type mpoolDetails struct {
	mu          sync.Mutex
	alloc       map[string]detailInfo
	free        map[string]detailInfo
	onHeapAlloc map[string]detailInfo
	onHeapFree  map[string]detailInfo
}

func newMpoolDetails() *mpoolDetails {
	mpd := mpoolDetails{}
	mpd.alloc = make(map[string]detailInfo)
	mpd.free = make(map[string]detailInfo)
	mpd.onHeapAlloc = make(map[string]detailInfo)
	mpd.onHeapFree = make(map[string]detailInfo)
	return &mpd
}

func (d *mpoolDetails) recordAlloc(k string, nb int64) {
	if d == nil {
		return
	}
	d.mu.Lock()

	defer d.mu.Unlock()

	info := d.alloc[k]
	info.cnt += 1
	info.bytes += nb
	d.alloc[k] = info
}

func (d *mpoolDetails) recordFree(k string, nb int64) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	info := d.free[k]
	info.cnt += 1
	info.bytes += nb
	d.free[k] = info
}

func (d *mpoolDetails) recordOnHeapAlloc(k string, nb int64) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	info := d.onHeapAlloc[k]
	info.cnt++
	info.bytes += nb
	d.onHeapAlloc[k] = info
}

func (d *mpoolDetails) recordOnHeapFree(k string, nb int64) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	info := d.onHeapFree[k]
	info.cnt++
	info.bytes += nb
	d.onHeapFree[k] = info
}

func (d *mpoolDetails) reportJson() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	ret := `{"alloc": {`
	allocs := make([]string, 0, len(d.alloc))
	for k, v := range d.alloc {
		kvs := fmt.Sprintf("\"%s\": [%d, %d]", k, v.cnt, v.bytes)
		allocs = append(allocs, kvs)
	}
	ret += strings.Join(allocs, ",")
	ret += `}, "free": {`
	frees := make([]string, 0, len(d.free))
	for k, v := range d.free {
		kvs := fmt.Sprintf("\"%s\": [%d, %d]", k, v.cnt, v.bytes)
		frees = append(frees, kvs)
	}
	ret += strings.Join(frees, ",")
	ret += `}, "on_heap_alloc": {`
	onHeapAllocs := make([]string, 0, len(d.onHeapAlloc))
	for k, v := range d.onHeapAlloc {
		kvs := fmt.Sprintf("\"%s\": [%d, %d]", k, v.cnt, v.bytes)
		onHeapAllocs = append(onHeapAllocs, kvs)
	}
	ret += strings.Join(onHeapAllocs, ",")
	ret += `}, "on_heap_free": {`
	onHeapFrees := make([]string, 0, len(d.onHeapFree))
	for k, v := range d.onHeapFree {
		kvs := fmt.Sprintf("\"%s\": [%d, %d]", k, v.cnt, v.bytes)
		onHeapFrees = append(onHeapFrees, kvs)
	}
	ret += strings.Join(onHeapFrees, ",")
	ret += "}}"
	return ret
}

// The memory pool. Its state lives in poolCore; an MPool value is either the
// pool itself or an accounted view of it (see WithAccount), which shares the
// core and differs only in how fresh off-heap allocations are charged.
type MPool struct {
	*poolCore
	view *allocationView
}

type poolCore struct {
	id    int64      // mpool generated, used to look up the MPool
	tag   string     // user supplied, for debug/inspect
	cap   int64      // pool capacity
	stats MPoolStats // stats
	// offHeapUsed includes both in-flight reservations and live allocations.
	offHeapUsed atomic.Int64
	resource    resourceMemoryStats
	epoch       atomic.Pointer[ResourcePeakEpoch]
	details     atomic.Pointer[mpoolDetails]
	onHeap      *onHeapOwnership

	noLock bool
	ptrs   map[unsafe.Pointer]memHdr
	// noLockAllocationAccount identifies the single account whose allocations
	// may live in this noLock pool.  It is set once, before the pool starts
	// allocating, so terminal diagnostics can reject unrelated active pools
	// without touching their owner-only pointer maps.
	noLockAllocationAccount atomic.Pointer[AllocationAccount]
	// accountedPtrs keeps the physical header and its capacity lease in one
	// entry.  Accounted allocations are not duplicated in ptrs: a dedicated
	// map preserves the compact memHdr value for the much more common
	// unaccounted pool while avoiding two map insertions/lookups per accounted
	// allocation.
	accountedPtrs map[unsafe.Pointer]accountedPtrMetadata
}

type accountedPtrMetadata struct {
	hdr   memHdr
	lease allocationLease
}

type allocationLease struct {
	// source points to AllocationAccount or physicalAdmissionLease, as tagged
	// by the associated memHdr. The unsafe pointer is GC-tracked; callers must
	// select the matching accessor before dereferencing it.
	source        unsafe.Pointer
	owner         AllocationOwner
	site          AllocationSite
	profiled      bool
	capacityClass AllocationCapacityClass
}

func newAccountAllocationLease(account *AllocationAccount, owner AllocationOwner, site AllocationSite, profiled bool, class AllocationCapacityClass) allocationLease {
	return allocationLease{source: unsafe.Pointer(account), owner: owner, site: site, profiled: profiled, capacityClass: class}
}

func (l allocationLease) account() *AllocationAccount { return (*AllocationAccount)(l.source) }
func (l allocationLease) admitted() *physicalAdmissionLease {
	return (*physicalAdmissionLease)(l.source)
}

// BindAllocationAccount binds a noLock pool to one allocation account for its
// lifetime.  The caller must establish the binding before the first physical
// allocation and retain the noLock pool's single-owner contract.  Normal pools
// keep their metadata in the synchronized global shards and need no binding.
func (mp *MPool) BindAllocationAccount(account *AllocationAccount) error {
	if mp == nil || account == nil || account.registry == nil || account.handle == 0 {
		return ErrAllocationAccountInvalid
	}
	if !mp.noLock || len(mp.ptrs) != 0 || len(mp.accountedPtrs) != 0 ||
		mp.stats.NumCurrBytes.Load() != 0 {
		return ErrAllocationAccountInvariant
	}
	if mp.noLockAllocationAccount.CompareAndSwap(nil, account) {
		return nil
	}
	if mp.noLockAllocationAccount.Load() == account {
		return nil
	}
	return ErrAllocationAccountMismatch
}

const (
	NoFixed = 1 << iota
	NoLock
)

func (mp *MPool) recordPtrHdr(ptr unsafe.Pointer, pHdr memHdr) error {
	if !mp.noLock {
		return gRecordPtr(ptr, pHdr, mp.onHeap)
	}
	if _, ok := mp.ptrs[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	if _, ok := mp.accountedPtrs[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	mp.ptrs[ptr] = pHdr
	if !pHdr.isOffHeap() {
		mp.onHeap.recordAlloc(getPtrShardIndex(ptr), int64(pHdr.allocSz))
	}
	return nil
}

func (mp *MPool) recordAccountedPtrMetadata(
	ptr unsafe.Pointer,
	pHdr memHdr,
	lease allocationLease,
) error {
	if !mp.noLock {
		return gRecordAccountedPtrMetadata(
			ptr,
			pHdr,
			lease,
		)
	}
	if _, ok := mp.ptrs[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	if _, ok := mp.accountedPtrs[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	if mp.accountedPtrs == nil {
		mp.accountedPtrs = make(map[unsafe.Pointer]accountedPtrMetadata)
	}
	mp.accountedPtrs[ptr] = accountedPtrMetadata{hdr: pHdr, lease: lease}
	return nil
}

func (mp *MPool) getPtrHdr(ptr unsafe.Pointer) (memHdr, bool) {
	if !mp.noLock {
		return gGetPtr(ptr)
	}
	hdr, ok := mp.ptrs[ptr]
	if ok {
		return hdr, true
	}
	metadata, ok := mp.accountedPtrs[ptr]
	return metadata.hdr, ok
}

func (mp *MPool) getPtrMetadata(
	ptr unsafe.Pointer,
	lease *allocationLease,
) (memHdr, bool) {
	if !mp.noLock {
		return gGetPtrMetadata(ptr, lease)
	}
	if hdr, ok := mp.ptrs[ptr]; ok {
		return hdr, true
	}
	metadata, ok := mp.accountedPtrs[ptr]
	if !ok {
		return memHdr{}, false
	}
	*lease = metadata.lease
	return metadata.hdr, true
}

func (mp *MPool) removePtrMetadata(
	ptr unsafe.Pointer,
	lease *allocationLease,
) (memHdr, bool) {
	if !mp.noLock {
		return gRemovePtrMetadata(ptr, lease)
	}
	if hdr, ok := mp.ptrs[ptr]; ok {
		delete(mp.ptrs, ptr)
		if !hdr.isOffHeap() {
			mp.onHeap.recordFree(getPtrShardIndex(ptr), int64(hdr.allocSz), 1)
		}
		return hdr, true
	}
	metadata, ok := mp.accountedPtrs[ptr]
	if !ok {
		return memHdr{}, false
	}
	delete(mp.accountedPtrs, ptr)
	*lease = metadata.lease
	return metadata.hdr, true
}

func (mp *MPool) deallocateAllPtrs() {
	for ptr, hdr := range mp.ptrs {
		if hdr.isOffHeap() {
			sz := int(hdr.allocSz)
			profileRecordFree(uintptr(ptr), int64(sz))
			simpleCAllocator().Deallocate(unsafe.Slice((*byte)(ptr), sz), uint64(sz))
		}
	}
	for ptr, metadata := range mp.accountedPtrs {
		sz := int(metadata.hdr.allocSz)
		if metadata.hdr.isAdmitted() {
			profileRecordFree(uintptr(ptr), int64(sz))
		} else {
			profileRecordAccountedFree(metadata.lease, int64(sz))
		}
		simpleCAllocator().Deallocate(unsafe.Slice((*byte)(ptr), sz), uint64(sz))
		if metadata.hdr.isAdmitted() {
			metadata.lease.admitted().release()
		} else {
			metadata.lease.release(uint64(sz))
		}
	}
	mp.ptrs = nil
	mp.accountedPtrs = nil
	mp.unmapAll()
}

func (mp *MPool) EnableDetailRecording() {
	if mp.details.Load() != nil {
		return
	}
	// Keep existing history if another enabler publishes first.
	mp.details.CompareAndSwap(nil, newMpoolDetails())
}

func (mp *MPool) DisableDetailRecording() {
	// Readers may finish recording or reporting through their own snapshot.
	mp.details.Store(nil)
}

func (mp *MPool) getDetailK() string {
	if mp == nil || mp.details.Load() == nil {
		return ""
	}
	f := stack.Caller(2)
	k := fmt.Sprintf("%v:%n", f, f)
	return k
}

func (mp *MPool) Stats() *MPoolStats {
	return &mp.stats
}

func (mp *MPool) Cap() int64 {
	if mp.cap == 0 {
		return common.PiB
	}
	return mp.cap
}

func (mp *MPool) destroy() {
	onHeapBytes, onHeapObjects := mp.OnHeapOutstanding()
	if onHeapBytes != 0 {
		logutil.Warn(
			"mpool closed with outstanding on-heap ownership",
			zap.Int64("pool-id", mp.id),
			zap.String("pool-tag", mp.tag),
			zap.Int64("bytes", onHeapBytes),
			zap.Int64("objects", onHeapObjects),
		)
	}
	liveBytes := mp.stats.NumCurrBytes.Load()
	if liveBytes != 0 {
		logutil.Errorf("mp error: %s", mp.stats.Report(""))
	}
	if mp.noLock && (liveBytes != 0 || onHeapBytes != 0) {
		// A noLock pool exclusively owns its local pointer metadata, so its
		// teardown is the terminal release event for every remaining block.
		mp.deallocateAllPtrs()
		if liveBytes != 0 {
			nfree := mp.stats.NumAlloc.Load() - mp.stats.NumFree.Load()
			mp.stats.RecordManyFrees(mp.tag, nfree, liveBytes)
			globalStats.RecordManyFrees(mp.tag, nfree, liveBytes)
			mp.releaseOffHeapCapacity(liveBytes)
			mp.resource.recordFree(liveBytes)
		}
		if onHeapBytes != 0 {
			globalOnHeapStats.recordFree(onHeapBytes, onHeapObjects)
		}
		mp.onHeap.reset()
	}
}

// New a MPool.   Tag is user supplied, used for debugging/diagnostics.
func NewMPool(tag string, cap int64, flag int) (*MPool, error) {
	start := time.Now()
	defer func() {
		v2.TxnMpoolNewDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	if cap > 0 {
		// simple sanity check
		if cap < 1024*1024 {
			return nil, moerr.NewInternalErrorNoCtxf("mpool cap %d too small", cap)
		}
		if cap > GlobalCap() {
			return nil, moerr.NewInternalErrorNoCtxf("mpool cap %d too big, global cap %d", cap, globalCap.Load())
		}
	}

	noLock := flag&NoLock != 0

	id := atomic.AddInt64(&nextPool, 1)
	mp := &MPool{poolCore: &poolCore{}}
	mp.id = id
	mp.tag = tag
	mp.cap = cap
	mp.noLock = noLock
	mp.onHeap = &onHeapOwnership{id: id}

	mp.stats.Init()
	mp.ptrs = make(map[unsafe.Pointer]memHdr)
	globalPools.Store(id, mp)
	return mp, nil
}

func MustNew(tag string) *MPool {
	mp, err := NewMPool(tag, 0, NoFixed)
	if err != nil {
		panic(err)
	}
	return mp
}

func MustNewNoLock(tag string) *MPool {
	mp, err := NewMPool(tag, 0, NoLock)
	if err != nil {
		panic(err)
	}
	return mp
}

func MustNewZero() *MPool {
	return MustNew("must_new_zero")
}

func MustNewNoFixed() *MPool {
	return MustNew("must_new_no_fixed")
}

func MustNewZeroNoFixed() *MPool {
	return MustNew("must_new_zero_no_fixed")
}

func (mp *MPool) ReportJson() string {
	ss := mp.stats.ReportJson()
	if ss == "" {
		ss = `""`
	}
	ret := fmt.Sprintf("{\"%s\": %s", mp.tag, ss)
	if bytes, objects := mp.OnHeapOutstanding(); objects != 0 {
		ret += fmt.Sprintf(",\n \"on_heap\": {\"currBytes\": %d,\"currObjects\": %d}", bytes, objects)
	}
	if details := mp.details.Load(); details != nil {
		ret += ",\n \"detailed_alloc\": "
		ret += details.reportJson()
	}

	return ret + "}"
}

func (mp *MPool) CurrNB() int64 {
	return mp.stats.NumCurrBytes.Load()
}

// OnHeapCurrNB returns the bytes whose Go-heap backing remains logically owned
// by this MPool and has not yet passed through Free.
func (mp *MPool) OnHeapCurrNB() int64 {
	bytes, _ := mp.OnHeapOutstanding()
	return bytes
}

// OnHeapOutstanding returns the live Go-heap-backed allocations whose metadata
// still names this pool as owner. Successful publication and free ownership
// transitions maintain the counters, so diagnostics do not scan the global
// pointer registry.
func (mp *MPool) OnHeapOutstanding() (bytes, objects int64) {
	if mp == nil || mp.onHeap == nil {
		return 0, 0
	}
	return mp.onHeap.outstanding()
}

// ResourcePeakLiveBytes returns the peak observed by token.  Ended tokens
// remain readable so the owner can seal the statement after workers quiesce;
// a token belonging to another open epoch is rejected.
func (mp *MPool) ResourcePeakLiveBytes(token *ResourcePeakEpoch) (uint64, bool) {
	if mp == nil || token == nil || token.owner != mp {
		return 0, false
	}
	if !token.ended.Load() && mp.epoch.Load() != token {
		return 0, false
	}
	peak := token.peak.Load()
	if peak < 0 {
		return 0, false
	}
	return uint64(peak), true
}

// ResourceSnapshot returns exact allocator-domain facts for a quiescent MPool
// epoch. Negative counters are flagged instead of being converted to uint64.
func (mp *MPool) ResourceSnapshot() (resource.MemoryDomainSummary, resource.QualityFlags) {
	allocated := mp.resource.allocated.Load()
	freed := mp.resource.freed.Load()
	peak := mp.resource.peak.Load()
	live := mp.resource.live.Load()
	cross := mp.resource.crossPoolFree.Load()
	if allocated < 0 || freed < 0 || peak < 0 || live < 0 || cross < 0 {
		return resource.MemoryDomainSummary{}, resource.QualityInvariantFailure
	}
	summary := resource.MemoryDomainSummary{
		AllocatedBytes:     uint64(allocated),
		FreedBytes:         uint64(freed),
		PeakLiveBytes:      uint64(peak),
		LiveBytesAtSeal:    uint64(live),
		CrossPoolFreeCount: uint64(cross),
	}
	return summary, summary.Validate()
}

// StartResourcePeakEpoch starts a peak-occupancy observation at the current
// live-byte baseline. Only one observation may be open on a pool at a time.
// The lifetime high-water mark is deliberately left untouched.
func (mp *MPool) StartResourcePeakEpoch() *ResourcePeakEpoch {
	if mp == nil {
		return nil
	}
	if mp.resource.live.Load() < 0 {
		return nil
	}
	token := &ResourcePeakEpoch{owner: mp}
	if !mp.epoch.CompareAndSwap(nil, token) {
		return nil
	}
	// Publish the baseline after claiming ownership. Allocations racing the
	// claim update the token and recordPeak keeps the larger value.
	token.recordPeak(mp.resource.live.Load())
	return token
}

// EndResourcePeakEpoch closes exactly token and returns its final peak.  A
// wrong, stale, or already-ended token cannot clear a newer epoch.
func (mp *MPool) EndResourcePeakEpoch(token *ResourcePeakEpoch) (uint64, bool) {
	if mp == nil || token == nil || token.owner != mp {
		return 0, false
	}
	// Validate ownership before changing the token so passing a token to the
	// wrong pool does not poison the epoch owned by its original pool.
	if mp.epoch.Load() != token {
		return 0, false
	}
	if !token.ended.CompareAndSwap(false, true) {
		return 0, false
	}
	if !mp.epoch.CompareAndSwap(token, nil) {
		// This should only be reachable for a malformed caller racing pool
		// teardown. Preserve the token's ended state and report failure.
		return 0, false
	}
	peak := token.peak.Load()
	if peak < 0 {
		return 0, false
	}
	return uint64(peak), true
}

func (mp *MPool) recordResourcePeak(curr int64) {
	if mp == nil || curr < 0 {
		return
	}
	token := mp.epoch.Load()
	if token != nil {
		token.recordPeak(curr)
	}
}

func DeleteMPool(mp *MPool) {
	start := time.Now()
	defer func() {
		v2.TxnMpoolDeleteDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	if mp == nil {
		return
	}
	if mp.view != nil {
		// A view shares its pool's state; only the pool itself is deleted.
		return
	}

	// logutil.Infof("destroy mpool %s, cap %d, stats\n%s", mp.tag, mp.cap, mp.Report())
	mp.destroy()
	globalPools.Delete(mp.id)
}

var nextPool int64
var globalCap atomic.Int64
var globalOffHeapUsed atomic.Int64
var globalStats MPoolStats
var globalOnHeapStats OnHeapOwnershipStats
var globalPools sync.Map

// Sharded pointer map to reduce lock contention
const numPtrShards = 128

// registeredPtr is Go-only registry metadata; memHdr's physical layout stays
// unchanged. The compact owner identity replaces memHdr's poolId slot, so
// ordinary registry values stay 16 bytes without retaining the whole MPool.
type registeredPtr struct {
	owner   *onHeapOwnership
	allocSz int32
	guard   [3]uint8
	kind    uint8
}

func (p registeredPtr) header() memHdr {
	return memHdr{poolId: p.owner.id, allocSz: p.allocSz, guard: p.guard, kind: p.kind}
}

type ptrShard struct {
	mu        sync.Mutex
	m         map[unsafe.Pointer]registeredPtr
	accounted map[unsafe.Pointer]accountedPtrMetadata
}

var globalPtrShards [numPtrShards]ptrShard

func getPtrShardIndex(ptr unsafe.Pointer) int {
	hash := uintptr(ptr) >> 4
	// Better hash mixing to distribute load evenly
	hash ^= hash >> 17
	hash *= 0x85ebca6b
	hash ^= hash >> 13
	hash *= 0xc2b2ae35
	hash ^= hash >> 16
	return int(hash % numPtrShards)
}

func getPtrShard(ptr unsafe.Pointer) *ptrShard {
	return &globalPtrShards[getPtrShardIndex(ptr)]
}

func InitCap(cap int64) {
	if cap < GB {
		globalCap.Store(GB)
	} else {
		globalCap.Store(cap)
	}
}

func GlobalStats() *MPoolStats {
	return &globalStats
}

// GlobalOnHeapStats reports logical ownership of all Go-heap-backed MPool
// allocations. It is independent from the off-heap capacity controller.
func GlobalOnHeapStats() *OnHeapOwnershipStats {
	return &globalOnHeapStats
}

func GlobalCap() int64 {
	n := globalCap.Load()
	if n == 0 {
		return PB
	}
	return n
}

// ClampToGlobalCap returns cap, or the global cap if cap is larger.
// NewMPool rejects a cap above the global cap, so callers that use a large
// default (for example 1 TB) clamp it first to keep a smaller [limit] memory
// from making them fail.
func ClampToGlobalCap(cap int64) int64 {
	if g := GlobalCap(); cap > g {
		return g
	}
	return cap
}

// tryReserveOffHeap admits a validated, positive size without overflowing the
// counter. A limit below the current usage rejects further reservations.
func tryReserveOffHeap(used *atomic.Int64, limit, size int64) bool {
	for {
		current := used.Load()
		if current > limit || size > limit-current {
			return false
		}
		if used.CompareAndSwap(current, current+size) {
			return true
		}
	}
}

func (mp *MPool) reserveOffHeapCapacity(size int64, reallocating bool) error {
	if !tryReserveOffHeap(&globalOffHeapUsed, GlobalCap(), size) {
		if reallocating {
			return moerr.NewMPoolCapacityNoCtxf("global cap exceeded while reallocating %d bytes", size)
		}
		return moerr.NewMPoolCapacityNoCtxf("global cap exceeded while allocating %d bytes", size)
	}
	if !tryReserveOffHeap(&mp.offHeapUsed, mp.Cap(), size) {
		globalOffHeapUsed.Add(-size)
		if reallocating {
			return moerr.NewMPoolCapacityNoCtxf("mpool out of space, realloc %d bytes, cap %d", size, mp.cap)
		}
		return moerr.NewMPoolCapacityNoCtxf("mpool out of space, alloc %d bytes, cap %d", size, mp.cap)
	}
	return nil
}

// Release after freeing the backing and removing any published live bytes,
// so newly admitted allocations cannot push the public counters over capacity.
func (mp *MPool) releaseOffHeapCapacity(size int64) {
	mp.offHeapUsed.Add(-size)
	globalOffHeapUsed.Add(-size)
}

// Publish a successful allocation while its capacity is still reserved.
func (mp *MPool) recordOffHeapAlloc(size int64) {
	globalStats.RecordAlloc("global", size)
	mp.stats.RecordAlloc(mp.tag, size)
}

var CapLimit = math.MaxInt32 // 2GB - 1

func maxAllocationSize() int64 {
	return int64(CapLimit) - kMemHdrSz
}

// MaxAllocationSize returns the largest payload accepted by one MPool
// allocation. Callers may use it to cap speculative growth before asking the
// allocator; it is not a reservation and does not bypass account or pool
// capacity admission.
func MaxAllocationSize() int64 {
	return maxAllocationSize()
}

// Alloc returns an MPool-owned block. The caller must eventually pass every
// successful non-empty allocation to Free; DeleteMPool provides the terminal
// release only for NoLock pools, whose allocations cannot outlive the pool.
func (mp *MPool) Alloc(sz int, offHeap bool) ([]byte, error) {
	detailk := mp.getDetailK()
	return mp.allocWithDetailK(detailk, int64(sz), offHeap)
}

// AllocAccounted allocates off-heap memory owned by account. Owner and site
// are bounded diagnostics; zero is invalid. Existing unaccounted callers keep
// using Alloc.
func (mp *MPool) AllocAccounted(
	sz int,
	account *AllocationAccount,
	owner AllocationOwner,
	site AllocationSite,
) ([]byte, error) {
	return mp.AllocAccountedWithCapacityClass(
		sz,
		account,
		owner,
		site,
		AllocationCapacityClassDefault,
	)
}

// AllocAccountedWithCapacityClass allocates with an execution-local capacity
// controller while preserving the same physical allocation provenance.
func (mp *MPool) AllocAccountedWithCapacityClass(
	sz int,
	account *AllocationAccount,
	owner AllocationOwner,
	site AllocationSite,
	capacityClass AllocationCapacityClass,
) ([]byte, error) {
	detailk := mp.getDetailK()
	request := allocationAccountRequest{
		account:       account,
		owner:         owner,
		site:          site,
		capacityClass: capacityClass,
	}
	return mp.allocAccountedWithDetailK(detailk, int64(sz), request)
}

func (mp *MPool) allocWithDetailK(detailk string, sz int64, offHeap bool) ([]byte, error) {
	if mp == nil {
		return nil, moerr.NewInternalErrorNoCtx("allocation does not have a mpool")
	}
	// reject unexpected alloc size.
	if sz < 0 || sz > maxAllocationSize() {
		logutil.Errorf("mpool memory allocation exceed limit with requested size %d: %s", sz, string(debug.Stack()))
		return nil, moerr.NewInternalErrorNoCtxf("mpool memory allocation exceed limit with requested size %d", sz)
	}
	if sz == 0 {
		return nil, nil
	}
	if mp.view != nil {
		// A view charges every allocation it makes, so it always allocates
		// off-heap whatever the caller asked for.
		return mp.view.alloc(mp, detailk, sz)
	}
	return mp.alloc(detailk, sz, offHeap)
}

func (mp *MPool) allocAccountedWithDetailK(
	detailk string,
	sz int64,
	request allocationAccountRequest,
) ([]byte, error) {
	if err := request.validate(); err != nil {
		return nil, allocationAccountSiteError(request, err)
	}
	// reject unexpected alloc size.
	if sz < 0 || sz > maxAllocationSize() {
		logutil.Errorf("mpool memory allocation exceed limit with requested size %d: %s", sz, string(debug.Stack()))
		return nil, allocationAccountSiteError(request, wrapAllocationAccountError(
			ErrAllocationAllocatorLimit,
			"requested=%d maximum=%d",
			sz,
			maxAllocationSize(),
		))
	}
	if sz == 0 {
		return nil, nil
	}
	result, err := mp.allocAccounted(detailk, sz, request)
	if err != nil {
		return nil, allocationAccountSiteError(request, err)
	}
	return result, nil
}

func allocationAccountSiteError(
	request allocationAccountRequest,
	err error,
) error {
	if IsMPoolCapacityFailure(err) {
		// Keep a direct MO error at the operator boundary: remote pipeline
		// encoding preserves only direct *moerr.Error values. The ownership
		// dimensions are folded into the serialized message instead.
		return moerr.NewMPoolCapacityNoCtxf(
			"allocation owner=%d site=%d owner-name=%s: %s",
			request.owner,
			request.site,
			request.owner,
			err.Error(),
		)
	}
	return prefixAllocationAccountError(
		err,
		"allocation owner=%d site=%d owner-name=%s",
		request.owner,
		request.site,
		request.owner,
	)
}

func (mp *MPool) alloc(
	detailk string,
	sz int64,
	offHeap bool,
) ([]byte, error) {
	var bs []byte
	var err error

	hdr := memHdr{
		poolId:  mp.id,
		allocSz: int32(sz),
	}
	if offHeap {
		hdr.kind = memKindOffHeap
	}
	hdr.SetGuard()

	if offHeap {
		if err = mp.reserveOffHeapCapacity(sz, false); err != nil {
			return nil, err
		}
		bs, err = simpleCAllocator().Allocate(uint64(sz))
		if err != nil {
			mp.releaseOffHeapCapacity(sz)
			return nil, moerr.NewMPoolCapacityNoCtxf(
				"physical allocator rejected %d bytes: %v", sz, err)
		}
	} else {
		bs = make([]byte, sz)
	}

	ptr := unsafe.Pointer(&bs[0])
	if err = mp.recordPtrHdr(ptr, hdr); err != nil {
		if offHeap {
			simpleCAllocator().Deallocate(bs, uint64(sz))
			mp.releaseOffHeapCapacity(sz)
		}
		return nil, err
	}
	if !offHeap {
		globalOnHeapStats.recordAlloc(sz)
		if details := mp.details.Load(); details != nil {
			details.recordOnHeapAlloc(detailk, sz)
		}
	} else {
		mp.recordOffHeapAlloc(sz)
		mp.recordResourcePeak(mp.resource.recordAlloc(sz))
		if details := mp.details.Load(); details != nil {
			details.recordAlloc(detailk, sz)
		}
		profileRecordAlloc(3, uintptr(ptr), sz)
	}
	return bs, nil
}

func (mp *MPool) allocAccounted(
	detailk string,
	sz int64,
	request allocationAccountRequest,
) ([]byte, error) {
	if mp.noLock {
		bound := mp.noLockAllocationAccount.Load()
		if bound == nil {
			return nil, ErrAllocationAccountInvariant
		}
		if bound != request.account {
			return nil, ErrAllocationAccountMismatch
		}
	}
	var bs []byte
	var err error
	accountHeld := false
	metadataHeld := false
	capacityHeld := false
	physicalHeld := false
	backingCommitted := false
	published := false
	defer func() {
		if published {
			return
		}
		if physicalHeld {
			simpleCAllocator().Deallocate(bs, uint64(sz))
		}
		if backingCommitted {
			request.account.registry.releaseCommittedCapacity(uint64(sz))
		}
		if capacityHeld {
			mp.releaseOffHeapCapacity(sz)
		}
		if metadataHeld {
			request.account.registry.releaseMetadata()
		}
		if accountHeld {
			request.account.releaseWithCapacityClass(
				uint64(sz),
				request.capacityClass,
				request.owner,
			)
		}
	}()

	if err = request.account.acquireWithCapacityClass(
		uint64(sz),
		request.capacityClass,
		request.owner,
	); err != nil {
		return nil, err
	}
	accountHeld = true
	if err = request.account.registry.reserveMetadata(); err != nil {
		return nil, err
	}
	metadataHeld = true

	hdr := memHdr{
		poolId:  mp.id,
		allocSz: int32(sz),
		kind:    memKindAccountedOffHeap,
	}
	hdr.SetGuard()
	lease := newAccountAllocationLease(request.account, request.owner, request.site, ProfilingEnabled(), request.capacityClass)

	if err = mp.reserveOffHeapCapacity(sz, false); err != nil {
		return nil, err
	}
	capacityHeld = true
	bs, err = simpleCAllocator().Allocate(uint64(sz))
	if err != nil {
		return nil, moerr.NewMPoolCapacityNoCtxf(
			"physical allocator rejected %d bytes: %v", sz, err)
	}
	physicalHeld = true
	request.account.registry.addCommittedCapacity(uint64(sz))
	backingCommitted = true

	ptr := unsafe.Pointer(&bs[0])
	if err = mp.recordAccountedPtrMetadata(
		ptr,
		hdr,
		lease,
	); err != nil {
		return nil, err
	}
	published = true
	mp.recordOffHeapAlloc(sz)
	mp.recordResourcePeak(mp.resource.recordAlloc(sz))
	if details := mp.details.Load(); details != nil {
		details.recordAlloc(detailk, sz)
	}
	profileRecordAccountedAlloc(lease, sz)
	return bs, nil
}

// CanRetainAllocations reports whether mp can release the supplied owned
// buffers from a retained callback. NoLock allocations are scoped to their
// pool's lifetime; foreign NoLock buffers are absent from the global ledger.
// Already leased buffers should be omitted because their lease owns release.
func (mp *MPool) CanRetainAllocations(buffers ...[]byte) bool {
	if mp == nil || mp.noLock {
		return false
	}
	for _, data := range buffers {
		if cap(data) == 0 {
			continue
		}
		if _, ok := mp.getPtrHdr(unsafe.Pointer(unsafe.SliceData(data))); !ok {
			return false
		}
	}
	return true
}

func (mp *MPool) Free(bs []byte) {
	detailk := mp.getDetailK()
	mp.freeWithDetailK(detailk, bs)
}

func (mp *MPool) freeWithDetailK(detailk string, bs []byte) {
	if bs == nil || cap(bs) == 0 {
		return
	}
	bs = bs[:1]
	ptr := unsafe.Pointer(&bs[0])
	mp.freePtr(detailk, ptr)
}

func (mp *MPool) freePtr(detailk string, ptr unsafe.Pointer) {
	var lease allocationLease
	hdr, ok := mp.removePtrMetadata(ptr, &lease)
	if !ok {
		// this is a double free.
		panic(moerr.NewInternalErrorNoCtx("invalid ptr, double free"))
	}

	if hdr.poolId != mp.id {
		// Cross-pool free: delegate to the original pool
		mp.stats.RecordXPoolFree(detailk, int64(hdr.allocSz))
		globalStats.RecordXPoolFree(detailk, int64(hdr.allocSz))
		otherPool, ok := globalPools.Load(hdr.poolId)
		if !ok {
			logutil.Errorf("invalid mpool id %d", hdr.poolId)
			// Pool already deleted, we still need to free the memory.
			// Call profileRecordFree and the full globalStats.RecordFree
			// (not just NumCurrBytes.Add) so NumFree/NumFreeBytes stay
			// consistent with freePtrInternal.
			if hdr.isOffHeap() {
				sz := int64(hdr.allocSz)
				if hdr.isAccounted() {
					profileRecordAccountedFree(lease, sz)
				} else {
					profileRecordFree(uintptr(ptr), sz)
				}
				globalStats.RecordFree("global", sz)
				simpleCAllocator().Deallocate(unsafe.Slice((*byte)(ptr), sz), uint64(sz))
				globalOffHeapUsed.Add(-sz)
				if hdr.isAdmitted() {
					lease.admitted().release()
				} else if hdr.isAccounted() {
					lease.release(uint64(sz))
				}
			} else {
				globalOnHeapStats.recordFree(int64(hdr.allocSz), 1)
			}
		} else {
			owner := otherPool.(*MPool)
			owner.resource.crossPoolFree.Add(1)
			owner.freePtrInternal(detailk, ptr, hdr, lease)
		}
		return
	}

	mp.freePtrInternal(detailk, ptr, hdr, lease)
}

func (mp *MPool) freePtrInternal(
	detailk string,
	ptr unsafe.Pointer,
	hdr memHdr,
	lease allocationLease,
) {
	if !hdr.isOffHeap() {
		if hdr.isAccounted() {
			panic(moerr.NewInternalErrorNoCtx(
				"accounted allocation is not off-heap",
			))
		}
		sz := int64(hdr.allocSz)
		globalOnHeapStats.recordFree(sz, 1)
		if details := mp.details.Load(); details != nil {
			details.recordOnHeapFree(detailk, sz)
		}
		return
	}
	sz := int64(hdr.allocSz)
	if debugPoisonOnFree.Load() {
		bs := unsafe.Slice((*byte)(ptr), sz)
		for i := range bs {
			bs[i] = 0xDD
		}
	}
	if hdr.isAccounted() {
		profileRecordAccountedFree(lease, sz)
	} else {
		profileRecordFree(uintptr(ptr), sz)
	}
	mp.stats.RecordFree(mp.tag, sz)
	globalStats.RecordFree("global", sz)
	mp.resource.recordFree(sz)
	if details := mp.details.Load(); details != nil {
		details.recordFree(detailk, sz)
	}

	simpleCAllocator().Deallocate(unsafe.Slice((*byte)(ptr), sz), uint64(sz))
	mp.releaseOffHeapCapacity(sz)
	if hdr.isAdmitted() {
		lease.admitted().release()
	} else if hdr.isAccounted() {
		lease.release(uint64(sz))
	}
}

func (mp *MPool) reAllocWithDetailK(detailk string, old []byte, sz int64, offHeap bool, bufferMore bool) ([]byte, error) {
	if sz <= int64(cap(old)) {
		return old[:sz], nil
	}
	if mp == nil {
		return nil, moerr.NewInternalErrorNoCtx("growth does not have a mpool")
	}
	// A view allocates off-heap, as in allocWithDetailK.
	offHeap = offHeap || mp.view != nil

	newSz := sz
	if bufferMore {
		var ok bool
		newSz, ok = GrowCapacity(int64(cap(old)), sz)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtxf("invalid mpool grow capacity, old %d, required %d", cap(old), sz)
		}
	}

	var request *allocationAccountRequest
	var admission PhysicalMemoryAdmission
	if ptr := unsafe.Pointer(unsafe.SliceData(old)); ptr != nil {
		var lease allocationLease
		hdr, ok := mp.getPtrMetadata(ptr, &lease)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx(
				"invalid grow pointer: allocation metadata not found",
			)
		}
		if hdr.isAdmitted() {
			if !offHeap || lease.source == nil {
				return nil, ErrAllocationAccountMismatch
			}
			admission = lease.admitted().admit
		} else if hdr.isAccounted() {
			if !offHeap {
				return nil, ErrAllocationAccountMismatch
			}
			accounted := allocationAccountRequest{
				account:       lease.account(),
				owner:         lease.owner,
				site:          lease.site,
				capacityClass: lease.capacityClass,
			}
			request = &accounted
		}
	}

	var ret []byte
	var err error
	if admission != nil {
		ret, err = mp.allocAdmittedWithDetailK(detailk, newSz, admission)
	} else if request != nil {
		ret, err = mp.allocAccountedWithDetailK(detailk, newSz, *request)
	} else {
		ret, err = mp.allocWithDetailK(detailk, newSz, offHeap)
	}
	if err != nil {
		return nil, err
	}
	copy(ret, old)
	mp.freeWithDetailK(detailk, old)
	return ret[:sz], nil
}

func (mp *MPool) Grow(old []byte, sz int, offHeap bool) ([]byte, error) {
	detailk := mp.getDetailK()
	return mp.reAllocWithDetailK(detailk, old, int64(sz), offHeap, true)
}

// Headroom is capacity charged to a pool, and to the account of a view, with no
// memory behind it. It admits ahead of time the second copy that Shrink may
// need, so that a shrink works later, when the pool or the account is full.
// The zero value holds nothing. It is not safe for concurrent use.
type Headroom struct {
	mp          *MPool
	size        int64
	reservation *CapacityReservation
}

// ReserveHeadroom charges size bytes, as an allocation of that size through mp
// would be charged. The caller must Release the result. An admission view has
// no charge that Shrink could split, so it has no headroom either.
func (mp *MPool) ReserveHeadroom(size int) (Headroom, error) {
	if mp == nil || size <= 0 || mp.IsAdmissionView() {
		return Headroom{}, ErrAllocationAccountInvalid
	}
	h := Headroom{mp: mp, size: int64(size)}
	if mp.view != nil {
		r := mp.view.request
		var err error
		h.reservation, err = r.account.ReserveCapacityWithClass(uint64(size), r.capacityClass, r.owner, r.site)
		if err != nil {
			return Headroom{}, allocationAccountSiteError(r, err)
		}
	}
	if err := mp.reserveOffHeapCapacity(h.size, false); err != nil {
		h.reservation.Abort()
		return Headroom{}, err
	}
	return h, nil
}

// Release returns the capacity. It may be called again.
func (h *Headroom) Release() {
	if h.mp != nil {
		h.mp.releaseOffHeapCapacity(h.size)
		h.reservation.Abort()
	}
	*h = Headroom{}
}

// admits reports whether h covers a second copy of size bytes of an allocation
// of mp with this lease.
func (h *Headroom) admits(mp *MPool, size int64, hdr memHdr, lease *allocationLease) bool {
	if h == nil || h.mp == nil || h.mp.poolCore != mp.poolCore || size > h.size {
		return false
	}
	return !hdr.isAccounted() || h.reservation != nil && h.reservation.account == lease.account()
}

// Shrink cuts an off-heap allocation of mp down to its first size bytes and
// returns the rest to mp and to the account it was charged to. C realloc may
// move the block and then holds both copies for a while. headroom must cover
// the second one, so the live memory never exceeds what is charged. Shrink
// asks for nothing more, and headroom stays charged, for the next Shrink.
//
// bs must be the whole allocation. On error it is unchanged. An allocation
// whose charge cannot be split (admitted), or that is not off-heap, is
// returned as it is.
func (mp *MPool) Shrink(bs []byte, size int, headroom *Headroom) ([]byte, error) {
	if size < 0 {
		return nil, moerr.NewInternalErrorNoCtxf("mpool shrink to negative size %d", size)
	}
	if size >= cap(bs) {
		return bs, nil
	}
	detailk := mp.getDetailK()
	if size == 0 {
		mp.freeWithDetailK(detailk, bs)
		return nil, nil
	}
	ptr := unsafe.Pointer(unsafe.SliceData(bs))
	var lease allocationLease
	hdr, ok := mp.getPtrMetadata(ptr, &lease)
	if !ok || hdr.poolId != mp.id || int(hdr.allocSz) != cap(bs) {
		return nil, moerr.NewInternalErrorNoCtx("invalid shrink pointer: not a whole allocation of this pool")
	}
	if !hdr.isOffHeap() || hdr.isAdmitted() {
		return bs, nil
	}
	oldSize, newSize := int64(hdr.allocSz), int64(size)
	if !headroom.admits(mp, newSize, hdr, &lease) {
		return nil, moerr.NewInternalErrorNoCtxf("mpool shrink to %d bytes without headroom", size)
	}

	// Retire address-keyed state before realloc can release the address to
	// another allocator thread. Failure leaves old live and restores its state.
	mp.removePtrMetadata(ptr, &lease)
	var profile *malloc.HeapSampleValues
	if !hdr.isAccounted() {
		profile = profileDetach(uintptr(ptr))
	}
	record := func(ptr unsafe.Pointer, size int64) {
		hdr.allocSz = int32(size)
		var err error
		if hdr.isAccounted() {
			err = mp.recordAccountedPtrMetadata(ptr, hdr, lease)
		} else {
			err = mp.recordPtrHdr(ptr, hdr)
		}
		if err != nil {
			panic(err)
		}
	}
	// Retire the whole old block before realloc may release it, and commit the
	// new one after it exists. A backing snapshot taken at any point then
	// credits neither a block that is gone nor both blocks at once; in between
	// it credits none of them, which is conservative.
	account := lease.account()
	if hdr.isAccounted() {
		account.registry.releaseCommittedCapacity(uint64(oldSize))
	}
	shrunk, err := simpleCAllocator().ReallocZero(bs[:size], uint64(oldSize), uint64(newSize))
	if err != nil {
		if hdr.isAccounted() {
			account.registry.addCommittedCapacity(uint64(oldSize))
		}
		profileRestore(uintptr(ptr), profile)
		record(ptr, oldSize)
		return nil, moerr.NewMPoolCapacityNoCtxf(
			"physical allocator rejected shrink to %d bytes: %v", size, err)
	}
	newPtr := unsafe.Pointer(&shrunk[0])
	record(newPtr, newSize)

	// Alloc before free: both copies may have been live, and headroom admits
	// the peak that this records.
	mp.recordOffHeapAlloc(newSize)
	mp.recordResourcePeak(mp.resource.recordAlloc(newSize))
	mp.stats.RecordFree(mp.tag, oldSize)
	globalStats.RecordFree("global", oldSize)
	mp.resource.recordFree(oldSize)
	if details := mp.details.Load(); details != nil {
		details.recordAlloc(detailk, newSize)
		details.recordFree(detailk, oldSize)
	}
	freed := oldSize - newSize
	mp.releaseOffHeapCapacity(freed)
	if hdr.isAccounted() {
		profileRecordAccountedFree(lease, oldSize)
		profileRecordAccountedAlloc(lease, newSize)
		account.registry.addCommittedCapacity(uint64(newSize))
		account.releaseWithCapacityClass(uint64(freed), lease.capacityClass, lease.owner)
	} else {
		profileRecordRealloc(3, profile, uintptr(newPtr), oldSize, newSize)
	}
	return shrunk, nil
}

func (mp *MPool) Grow2(old []byte, old2 []byte, sz int, offHeap bool) ([]byte, error) {
	len1 := len(old)
	len2 := len(old2)
	if sz < len1+len2 {
		return nil, moerr.NewInternalErrorNoCtxf("mpool grow2 actually shrinks, %d+%d, %d", len1, len2, sz)
	}
	detailk := mp.getDetailK()
	ret, err := mp.reAllocWithDetailK(detailk, old, int64(sz), offHeap, true)
	if err != nil {
		return nil, err
	}

	copy(ret[len1:len1+len2], old2)
	return ret, nil
}

// ReallocZero is like Realloc, but it clears the memory.
func (mp *MPool) ReallocZero(old []byte, sz int, offHeap bool) ([]byte, error) {
	detailk := mp.getDetailK()
	// A view allocates off-heap, as in allocWithDetailK.
	offHeap = offHeap || mp.view != nil
	if int64(sz) < 0 || int64(sz) > maxAllocationSize() {
		return nil, moerr.NewInternalErrorNoCtxf(
			"mpool memory allocation exceed limit with requested size %d",
			sz,
		)
	}

	// Resizing within the caller-visible capacity cannot change allocator
	// provenance or ownership, so keep this common path lock-free.
	if cap(old) > 0 {
		oldLength := len(old)
		if sz <= oldLength {
			return old[:sz], nil
		}
		if sz <= cap(old) {
			resized := old[:sz]
			clear(resized[oldLength:])
			return resized, nil
		}
	}

	oldptr := unsafe.Pointer(unsafe.SliceData(old))
	var hdr memHdr
	var lease allocationLease
	var ok bool
	if oldptr != nil {
		hdr, ok = mp.getPtrMetadata(oldptr, &lease)
	}
	if !ok {
		if len(old) != 0 || cap(old) != 0 {
			return nil, moerr.NewInternalErrorNoCtx(
				"invalid realloc pointer: allocation metadata not found",
			)
		}
		return mp.allocWithDetailK(detailk, int64(sz), offHeap)
	}

	if !hdr.CheckGuard() || hdr.allocSz <= 0 {
		return nil, moerr.NewInternalErrorNoCtx(
			"invalid realloc pointer: corrupt allocation metadata",
		)
	}

	oldSize := int(hdr.allocSz)
	if len(old) > oldSize || cap(old) > oldSize {
		return nil, moerr.NewInternalErrorNoCtxf(
			"realloc view exceeds recorded allocation size, len %d, cap %d, recorded %d",
			len(old),
			cap(old),
			oldSize,
		)
	}

	// Reconstruct the full allocation from stable mpool metadata. Callers such
	// as PtrLen intentionally retain only a pointer and logical length, so their
	// slice capacity is not allocator provenance and may be smaller than the
	// backing allocation.
	fullAllocation := unsafe.Slice((*byte)(oldptr), oldSize)
	oldLength := len(old)
	if sz <= oldSize {
		resized := fullAllocation[:sz]
		if sz > oldLength {
			clear(resized[oldLength:])
		}
		return resized, nil
	}

	if hdr.isAdmitted() {
		if !offHeap || lease.source == nil {
			return nil, ErrAllocationAccountMismatch
		}
		replacement, err := mp.allocAdmittedWithDetailK(detailk, int64(sz), lease.admitted().admit)
		if err != nil {
			return nil, err
		}
		copy(replacement, fullAllocation[:oldLength])
		clear(replacement[oldLength:])
		mp.freeWithDetailK(detailk, fullAllocation)
		return replacement, nil
	}
	if hdr.isAccounted() {
		if !offHeap {
			return nil, ErrAllocationAccountMismatch
		}
		request := allocationAccountRequest{
			account:       lease.account(),
			owner:         lease.owner,
			site:          lease.site,
			capacityClass: lease.capacityClass,
		}
		replacement, err := mp.allocAccountedWithDetailK(
			detailk,
			int64(sz),
			request,
		)
		if err != nil {
			return nil, err
		}
		copy(replacement, fullAllocation[:oldLength])
		clear(replacement[oldLength:])
		mp.freeWithDetailK(detailk, fullAllocation)
		return replacement, nil
	}

	// Only resize in place when the source and destination are off-heap and
	// owned by this pool. Other provenance/ownership transitions use the normal
	// allocate-copy-free path so accounting and cross-pool cleanup stay correct.
	if !hdr.isOffHeap() || !offHeap || hdr.poolId != mp.id {
		return mp.reAllocWithDetailK(
			detailk,
			fullAllocation[:oldLength],
			int64(sz),
			offHeap,
			false,
		)
	}

	// C realloc may allocate the replacement before releasing the old block.
	// Admit the complete temporary peak before entering the allocator, then
	// retain the new-size charge and release only the old-size charge on success.
	if err := mp.reserveOffHeapCapacity(int64(sz), true); err != nil {
		return nil, err
	}

	// Retire address-keyed state before realloc can release the address to
	// another allocator thread. Failure leaves old live and restores its state.
	var removedLease allocationLease
	removedHdr, removed := mp.removePtrMetadata(oldptr, &removedLease)
	if !removed || removedHdr != hdr || removedHdr.isAccounted() || removedLease.source != nil {
		panic(moerr.NewInternalErrorNoCtx("allocation metadata changed during realloc"))
	}
	oldProfile := profileDetach(uintptr(oldptr))
	newbs, err := simpleCAllocator().ReallocZero(
		fullAllocation[:oldLength],
		uint64(oldSize),
		uint64(sz),
	)
	if err != nil {
		profileRestore(uintptr(oldptr), oldProfile)
		if restoreErr := mp.recordPtrHdr(oldptr, hdr); restoreErr != nil {
			panic(restoreErr)
		}
		mp.releaseOffHeapCapacity(int64(sz))
		return nil, moerr.NewMPoolCapacityNoCtxf(
			"physical allocator rejected realloc to %d bytes: %v", sz, err)
	}
	newptr := unsafe.Pointer(&newbs[0])
	newHdr := memHdr{
		poolId:  hdr.poolId,
		allocSz: int32(sz),
		kind:    memKindOffHeap,
	}
	newHdr.SetGuard()
	if err := mp.recordPtrHdr(newptr, newHdr); err != nil {
		panic(err)
	}
	profileRecordRealloc(3, oldProfile, uintptr(newptr), int64(oldSize), int64(sz))
	mp.recordOffHeapAlloc(int64(sz))
	globalStats.RecordFree("global", int64(oldSize))
	mp.stats.RecordFree(mp.tag, int64(oldSize))
	mp.releaseOffHeapCapacity(int64(oldSize))
	mp.resource.recordFree(int64(oldSize))
	mp.recordResourcePeak(mp.resource.recordAlloc(int64(sz)))
	return newbs, nil
}

func makeSliceWithCapWithDetailK[T any](detailk string, n, cap int, mp *MPool, offHeap bool) ([]T, error) {
	var t T
	tsz := unsafe.Sizeof(t)
	if n < 0 || cap < n {
		return nil, moerr.NewInternalErrorNoCtxf("mpool make slice with invalid length %d and capacity %d", n, cap)
	}
	if cap == 0 {
		return nil, nil
	}
	// Validate the element count before multiplying so the byte size cannot
	// wrap around to a small or zero allocation.
	maxSize := maxAllocationSize()
	if tsz == 0 || maxSize <= 0 || uint64(cap) > uint64(maxSize)/uint64(tsz) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"mpool memory allocation exceed limit with %d elements of size %d", cap, tsz,
		)
	}
	bs, err := mp.allocWithDetailK(detailk, int64(uint64(tsz)*uint64(cap)), offHeap)
	if err != nil {
		return nil, err
	}
	ptr := unsafe.Pointer(&bs[0])
	tptr := (*T)(ptr)
	ret := unsafe.Slice(tptr, cap)
	return ret[:n:cap], nil
}

func MakeSlice[T any](n int, mp *MPool, offHeap bool) ([]T, error) {
	detailk := mp.getDetailK()
	return makeSliceWithCapWithDetailK[T](detailk, n, n, mp, offHeap)
}

// MakeSliceAccounted allocates an off-heap typed slice whose physical
// allocation is owned by account. FreeSlice releases the resulting charge.
func MakeSliceAccounted[T any](
	n int,
	mp *MPool,
	account *AllocationAccount,
	owner AllocationOwner,
	site AllocationSite,
) ([]T, error) {
	return MakeSliceAccountedWithCapacityClass[T](
		n,
		mp,
		account,
		owner,
		site,
		AllocationCapacityClassDefault,
	)
}

// MakeSliceAccountedWithCapacityClass is the typed-slice form of
// AllocAccountedWithCapacityClass.
func MakeSliceAccountedWithCapacityClass[T any](
	n int,
	mp *MPool,
	account *AllocationAccount,
	owner AllocationOwner,
	site AllocationSite,
	capacityClass AllocationCapacityClass,
) ([]T, error) {
	if n < 0 {
		return nil, ErrAllocationAccountInvalid
	}
	if n == 0 {
		return nil, nil
	}
	var value T
	elementSize := unsafe.Sizeof(value)
	maxSize := maxAllocationSize()
	if elementSize == 0 ||
		maxSize <= 0 ||
		uint64(n) > uint64(maxSize)/uint64(elementSize) {
		return nil, wrapAllocationAccountError(
			ErrAllocationAllocatorLimit,
			"elements=%d element-size=%d maximum=%d",
			n,
			elementSize,
			maxSize,
		)
	}
	size := int(uint64(n) * uint64(elementSize))
	bs, err := mp.AllocAccountedWithCapacityClass(
		size,
		account,
		owner,
		site,
		capacityClass,
	)
	if err != nil {
		return nil, err
	}
	values := unsafe.Slice((*T)(unsafe.Pointer(&bs[0])), n)
	return values[:n:n], nil
}

func FreeSlice[T any](mp *MPool, bs []T) {
	if cap(bs) == 0 {
		return
	}
	bs = bs[:1]
	detailk := mp.getDetailK()
	mp.freePtr(detailk, unsafe.Pointer(&bs[0]))
}

// Report memory usage in json.
func ReportMemUsage(tag string) string {
	gstat := fmt.Sprintf("{\"global\":%s}", globalStats.ReportJson())
	if tag == "global" {
		return "[" + gstat + "]"
	}

	var poolStats []string
	if tag == "" {
		poolStats = append(poolStats, gstat)
	}

	gather := func(key, value any) bool {
		mp := value.(*MPool)
		if tag == "" || tag == mp.tag {
			poolStats = append(poolStats, mp.ReportJson())
		}
		return true
	}
	globalPools.Range(gather)

	return "[" + strings.Join(poolStats, ",") + "]"
}

func MPoolControl(tag string, cmd string) string {
	if tag == "" || tag == "global" {
		return "Cannot enable detail on mpool global stats"
	}

	cmdFunc := func(key, value any) bool {
		mp := value.(*MPool)
		if tag == mp.tag {
			switch cmd {
			case "enable_detail":
				mp.EnableDetailRecording()
			case "disable_detail":
				mp.DisableDetailRecording()
			}
		}
		return true
	}

	globalPools.Range(cmdFunc)
	return "ok"
}

var simpleCAllocator = sync.OnceValue(func() *malloc.SimpleCAllocator {
	return malloc.NewSimpleCAllocator(
		v2.MallocCounter.WithLabelValues("mpool-allocate"),
		v2.MallocGauge.WithLabelValues("mpool-inuse"),
		v2.MallocCounter.WithLabelValues("mpool-allocate-objects"),
		v2.MallocGauge.WithLabelValues("mpool-inuse-objects"),
		v2.OffHeapInuseGauge.WithLabelValues("mpool"),
	)
})

func init() {
	globalStats.Init()
	for i := 0; i < numPtrShards; i++ {
		globalPtrShards[i].m = make(map[unsafe.Pointer]registeredPtr)
	}
}

func gRecordPtr(ptr unsafe.Pointer, hdr memHdr, owner *onHeapOwnership) error {
	shardIndex := getPtrShardIndex(ptr)
	shard := &globalPtrShards[shardIndex]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if _, ok := shard.m[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	if _, ok := shard.accounted[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	shard.m[ptr] = registeredPtr{owner: owner, allocSz: hdr.allocSz, guard: hdr.guard, kind: hdr.kind}
	if !hdr.isOffHeap() {
		owner.recordAlloc(shardIndex, int64(hdr.allocSz))
	}
	return nil
}

func gRecordAccountedPtrMetadata(
	ptr unsafe.Pointer,
	hdr memHdr,
	lease allocationLease,
) error {
	shard := getPtrShard(ptr)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if _, ok := shard.m[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	if _, ok := shard.accounted[ptr]; ok {
		return moerr.NewInternalErrorNoCtx("ptr already recorded")
	}
	if shard.accounted == nil {
		shard.accounted = make(map[unsafe.Pointer]accountedPtrMetadata)
	}
	shard.accounted[ptr] = accountedPtrMetadata{hdr: hdr, lease: lease}
	return nil
}

func gGetPtr(ptr unsafe.Pointer) (memHdr, bool) {
	shard := getPtrShard(ptr)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if metadata, ok := shard.m[ptr]; ok {
		return metadata.header(), true
	}
	metadata, ok := shard.accounted[ptr]
	return metadata.hdr, ok
}

func gGetPtrMetadata(
	ptr unsafe.Pointer,
	lease *allocationLease,
) (memHdr, bool) {
	shard := getPtrShard(ptr)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if metadata, ok := shard.m[ptr]; ok {
		return metadata.header(), true
	}
	metadata, ok := shard.accounted[ptr]
	if !ok {
		return memHdr{}, false
	}
	*lease = metadata.lease
	return metadata.hdr, true
}

func gRemovePtrMetadata(
	ptr unsafe.Pointer,
	lease *allocationLease,
) (memHdr, bool) {
	shardIndex := getPtrShardIndex(ptr)
	shard := &globalPtrShards[shardIndex]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if metadata, ok := shard.m[ptr]; ok {
		delete(shard.m, ptr)
		if metadata.kind == memKindOnHeap {
			metadata.owner.recordFree(shardIndex, int64(metadata.allocSz), 1)
		}
		return metadata.header(), true
	}
	metadata, ok := shard.accounted[ptr]
	if !ok {
		return memHdr{}, false
	}
	delete(shard.accounted, ptr)
	*lease = metadata.lease
	return metadata.hdr, true
}

// alignUp rounds n up to a multiple of a. a must be a power of 2.
func alignUp(n, a int64) int64 {
	return (n + a - 1) &^ (a - 1)
}

// divRoundUp returns ceil(n / a).
func divRoundUp(n, a int64) int64 {
	// a is generally a power of two. This will get inlined and
	// the compiler will optimize the division.
	return (n + a - 1) / a
}

// Returns size of the memory block that mallocgc will allocate if you ask for the size.
func roundupsize(size int64) int64 {
	if size < _MaxSmallSize {
		if size <= smallSizeMax-8 {
			return int64(class_to_size[size_to_class8[divRoundUp(size, smallSizeDiv)]])
		} else {
			return int64(class_to_size[size_to_class128[divRoundUp(size-smallSizeMax, largeSizeDiv)]])
		}
	}
	if size+_PageSize < size {
		return size
	}
	return alignUp(size, _PageSize)
}

// copy-paste from go slice grow strategy.
// GrowCapacity returns the capacity that Grow and Grow2 will allocate for a
// request. Callers which must reserve memory before growing a slice use this
// helper so admission and allocation share the same growth calculation.
func GrowCapacity(oldCap int64, requiredSize int64) (int64, bool) {
	maxCapacity := maxAllocationSize()
	if oldCap < 0 || requiredSize < 0 ||
		oldCap > maxCapacity || requiredSize > maxCapacity {
		return 0, false
	}
	if requiredSize <= oldCap {
		return oldCap, true
	}
	newcap := oldCap
	doublecap := newcap + newcap
	if doublecap < newcap {
		doublecap = requiredSize
	}
	if requiredSize > doublecap {
		newcap = requiredSize
	} else {
		// performance: use a larger threshold (256 -> 4096)
		const threshold = 4096
		if newcap < threshold {
			newcap = doublecap
		} else {
			for 0 < newcap && newcap < requiredSize {
				newcap += (newcap + 3*threshold) / 4
			}
			if newcap <= 0 {
				newcap = requiredSize
			}
		}
	}
	newcap = roundupsize(newcap)
	if newcap < requiredSize {
		return 0, false
	}
	if newcap > maxCapacity {
		newcap = maxCapacity
	}
	return newcap, true
}

// PhysicalMemoryAdmission reserves a physical allocation before it is made.
// The release must remain valid until the allocation is freed, including if
// the allocation outlives its original owner. Concurrent callers require a
// concurrency-safe admission implementation.
type PhysicalMemoryAdmission func(uint64) (func(), error)

type physicalAdmissionLease struct {
	admit   PhysicalMemoryAdmission
	release func()
}

// AllocAdmitted creates off-heap backing with a release owned by its physical
// allocation. Grow and ReallocZero admit replacements before releasing old
// storage, so the caller's budget also covers the temporary peak.
func (mp *MPool) AllocAdmitted(size int, admit PhysicalMemoryAdmission) ([]byte, error) {
	if mp == nil {
		return nil, ErrAllocationAccountInvalid
	}
	return mp.allocAdmittedWithDetailK(mp.getDetailK(), int64(size), admit)
}

func (mp *MPool) allocAdmittedWithDetailK(detailk string, size int64, admit PhysicalMemoryAdmission) ([]byte, error) {
	if admit == nil || size < 0 {
		return nil, ErrAllocationAccountInvalid
	}
	if size > maxAllocationSize() {
		return nil, ErrAllocationAllocatorLimit
	}
	if size == 0 {
		return nil, nil
	}
	release, err := admit(uint64(size))
	if err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	if release == nil {
		return nil, moerr.NewInternalErrorNoCtx("physical allocation admission returned no release")
	}
	published := false
	defer func() {
		if !published {
			release()
		}
	}()
	if err = mp.reserveOffHeapCapacity(size, false); err != nil {
		return nil, err
	}
	backing, err := simpleCAllocator().Allocate(uint64(size))
	if err != nil {
		mp.releaseOffHeapCapacity(size)
		return nil, moerr.NewMPoolCapacityNoCtxf("physical allocator rejected %d bytes: %v", size, err)
	}
	hdr := memHdr{poolId: mp.id, allocSz: int32(size), kind: memKindAdmittedOffHeap}
	hdr.SetGuard()
	ptr := unsafe.Pointer(&backing[0])
	lease := &physicalAdmissionLease{admit: admit, release: release}
	if err = mp.recordAccountedPtrMetadata(ptr, hdr, allocationLease{source: unsafe.Pointer(lease)}); err != nil {
		simpleCAllocator().Deallocate(backing, uint64(size))
		mp.releaseOffHeapCapacity(size)
		return nil, err
	}
	published = true
	mp.recordOffHeapAlloc(size)
	mp.recordResourcePeak(mp.resource.recordAlloc(size))
	if details := mp.details.Load(); details != nil {
		details.recordAlloc(detailk, size)
	}
	profileRecordAlloc(3, uintptr(ptr), size)
	return backing, nil
}

// MakeSliceAdmitted is the typed form of AllocAdmitted.
func MakeSliceAdmitted[T any](n int, mp *MPool, admit PhysicalMemoryAdmission) ([]T, error) {
	if n < 0 {
		return nil, ErrAllocationAccountInvalid
	}
	if n == 0 {
		return nil, nil
	}
	var value T
	size := unsafe.Sizeof(value)
	if size == 0 || uint64(n) > uint64(maxAllocationSize())/uint64(size) {
		return nil, ErrAllocationAllocatorLimit
	}
	backing, err := mp.AllocAdmitted(int(uint64(n)*uint64(size)), admit)
	if err != nil {
		return nil, err
	}
	return unsafe.Slice((*T)(unsafe.Pointer(&backing[0])), n), nil
}
