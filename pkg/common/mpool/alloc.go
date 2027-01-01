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

package mpool

import (
	"os"
	"sync"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"golang.org/x/sys/unix"
)

// Mapped memory.
//
// General memory allocation must always go through malloc: Alloc,
// MakeSlice and the rest, released with Free or FreeSlice.
//
// Mmap maps memory directly from the OS. It is only for the few allocations
// that need properties malloc cannot give: today huge pages, for large
// structures that are accessed at random (hash table cells and the blocks of
// join key filters), where TLB misses and page faults are a real cost, and
// only where the statement asked for them (the enable_huge_pages session
// variable); later perhaps memory registered for RDMA and the like. Never use it as a general allocator. A mapped region is charged, accounted and profiled like an
// allocation, but it is not one: it must be released with Munmap, never with
// Free, and an allocation must never be released with Munmap. Each side
// keeps its own registry, so a mismatched release panics instead of handing
// one allocator's memory to the other. Munmap returns the pages to the OS at
// once.

// mappedRegion is the registry entry of one live mapping.
type mappedRegion struct {
	pool  *MPool // nil for MmapReserved
	size  int64
	kind  uint8 // memKindOffHeap, memKindAccountedOffHeap or memKindAdmittedOffHeap
	lease allocationLease
}

// ownedBy reports whether r is mp's: a reserved mapping is no pool's.
func (r mappedRegion) ownedBy(mp *MPool) bool { return r.pool != nil && r.pool.id == mp.id }

var mappedRegions = struct {
	sync.Mutex
	m map[unsafe.Pointer]mappedRegion
}{m: make(map[unsafe.Pointer]mappedRegion)}

// MappedRegions returns the number of live mappings, from every pool, and
// their bytes.
func MappedRegions() (count int, bytes int64) {
	mappedRegions.Lock()
	defer mappedRegions.Unlock()
	for _, r := range mappedRegions.m {
		bytes += r.size
	}
	return len(mappedRegions.m), bytes
}

// HugePageSize returns the transparent huge page size, or 0 when this host
// has none. A mapping of at least this size starts on a huge page boundary
// and is advised to use huge pages; a multiple of it can be backed by huge
// pages entirely.
func HugePageSize() int64 { return hugePageSize }

// FillsHugePages reports whether a slice of n T values fills whole huge pages,
// so that mapping it (MmapSlice) backs all of it with huge pages and wastes
// nothing.
func FillsHugePages[T any](n int) bool {
	var t T
	bytes := int64(n) * int64(unsafe.Sizeof(t))
	return hugePageSize > 0 && bytes >= hugePageSize && bytes%hugePageSize == 0
}

// Mmap maps size bytes of zeroed memory, charged to mp as Alloc's off-heap
// memory would be (through mp's view if it is one). Release it with Munmap.
func (mp *MPool) Mmap(size int) ([]byte, error) {
	if mp == nil {
		return nil, moerr.NewInternalErrorNoCtx("mmap does not have a mpool")
	}
	if err := checkMapSize(int64(size)); err != nil {
		return nil, err
	}
	if v := mp.view; v != nil {
		if v.admit != nil {
			return mp.mmapAdmitted(int64(size), v.admit)
		}
		return mp.mmapAccounted(int64(size), v.request)
	}
	return mp.mmapCharged(int64(size), memKindOffHeap, allocationLease{})
}

// MmapAccounted is Mmap charged to account, as AllocAccounted charges.
func (mp *MPool) MmapAccounted(
	size int,
	account *AllocationAccount,
	owner AllocationOwner,
	site AllocationSite,
) ([]byte, error) {
	if mp == nil {
		return nil, moerr.NewInternalErrorNoCtx("mmap does not have a mpool")
	}
	if err := checkMapSize(int64(size)); err != nil {
		return nil, err
	}
	return mp.mmapAccounted(int64(size), allocationAccountRequest{
		account:       account,
		owner:         owner,
		site:          site,
		capacityClass: AllocationCapacityClassDefault,
	})
}

// Munmap releases a region from Mmap or MmapAccounted, and its charge. bs
// must start where the region starts; its length is not used. Releasing
// anything else panics.
func (mp *MPool) Munmap(bs []byte) {
	ptr := unsafe.Pointer(unsafe.SliceData(bs))
	region := takeMappedRegion(ptr, false)
	owner := region.pool
	owner.stats.RecordFree(owner.tag, region.size)
	globalStats.RecordFree("global", region.size)
	owner.resource.recordFree(region.size)
	owner.releaseOffHeapCapacity(region.size)
	region.release(ptr)
}

// takeMappedRegion removes the region at ptr from the registry. It panics,
// changing nothing, unless a live region starts there that was mapped the way
// it is released: by MmapReserved or for a pool.
func takeMappedRegion(ptr unsafe.Pointer, reserved bool) mappedRegion {
	mappedRegions.Lock()
	region, ok := mappedRegions.m[ptr]
	ok = ok && (region.pool == nil) == reserved
	if ok {
		delete(mappedRegions.m, ptr)
	}
	mappedRegions.Unlock()
	// Creating the error reports it, and a reporter may read the registry.
	if !ok {
		panic(moerr.NewInternalErrorNoCtx("munmap of memory that is not a live mapping"))
	}
	return region
}

// MmapReserved maps n zeroed T values, as MmapSlice does, for a caller that
// already holds a reservation for them outside any pool, such as an
// execution's transient memory reservation. The mapping takes no capacity
// from a pool or the global cap, which would count the memory twice and
// could fail an unrelated allocation. Release it with MunmapReserved, and the
// reservation after that. When the OS refuses the mapping, the error is the
// OS's own and is not reported: the caller can go on without huge pages.
func MmapReserved[T any](n int) ([]T, error) {
	size, err := sliceBytes[T](n)
	if err != nil || size == 0 {
		return nil, err
	}
	bs, err := mapRegion(int64(size))
	if err != nil {
		return nil, err
	}
	ptr := unsafe.Pointer(&bs[0])
	mappedRegions.Lock()
	mappedRegions.m[ptr] = mappedRegion{size: int64(size), kind: memKindOffHeap}
	mappedRegions.Unlock()
	reservedMappingsGauge.Add(float64(size))
	profileRecordAlloc(2, uintptr(ptr), int64(size))
	return unsafe.Slice((*T)(ptr), n), nil
}

// MunmapReserved releases a slice from MmapReserved. Like Munmap it needs only
// the start of the slice, and panics on anything else.
func MunmapReserved[T any](s []T) {
	if cap(s) == 0 {
		return
	}
	ptr := unsafe.Pointer(unsafe.SliceData(s))
	region := takeMappedRegion(ptr, true)
	region.release(ptr)
	reservedMappingsGauge.Sub(float64(region.size))
}

// reservedMappingsGauge reports the bytes of MmapReserved, which no pool's
// statistics hold.
var reservedMappingsGauge = v2.OffHeapInuseGauge.WithLabelValues("mapped-reserved")

// MmapSlice is the typed form of Mmap.
func MmapSlice[T any](n int, mp *MPool) ([]T, error) {
	size, err := sliceBytes[T](n)
	if err != nil || size == 0 {
		return nil, err
	}
	bs, err := mp.Mmap(size)
	if err != nil {
		return nil, err
	}
	return unsafe.Slice((*T)(unsafe.Pointer(&bs[0])), n), nil
}

// MmapSliceAccounted is the typed form of MmapAccounted.
func MmapSliceAccounted[T any](
	n int,
	mp *MPool,
	account *AllocationAccount,
	owner AllocationOwner,
	site AllocationSite,
) ([]T, error) {
	size, err := sliceBytes[T](n)
	if err != nil || size == 0 {
		return nil, err
	}
	bs, err := mp.MmapAccounted(size, account, owner, site)
	if err != nil {
		return nil, err
	}
	return unsafe.Slice((*T)(unsafe.Pointer(&bs[0])), n), nil
}

// MunmapSlice releases a slice from MmapSlice or MmapSliceAccounted.
func MunmapSlice[T any](mp *MPool, s []T) {
	if cap(s) == 0 {
		return
	}
	mp.Munmap(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(s))), 1))
}

func sliceBytes[T any](n int) (int, error) {
	var t T
	sz := unsafe.Sizeof(t)
	if n < 0 || sz == 0 || uint64(n) > uint64(maxAllocationSize())/uint64(sz) {
		return 0, moerr.NewInternalErrorNoCtxf("mmap of %d elements of size %d exceeds the limit", n, sz)
	}
	return n * int(sz), nil
}

func checkMapSize(size int64) error {
	if size <= 0 || size > maxAllocationSize() {
		return moerr.NewInternalErrorNoCtxf("mmap of %d bytes is out of range", size)
	}
	return nil
}

func (mp *MPool) mmapAccounted(size int64, request allocationAccountRequest) (bs []byte, err error) {
	if err = request.validate(); err != nil {
		return nil, allocationAccountSiteError(request, err)
	}
	if mp.noLock {
		if bound := mp.noLockAllocationAccount.Load(); bound == nil {
			return nil, ErrAllocationAccountInvariant
		} else if bound != request.account {
			return nil, ErrAllocationAccountMismatch
		}
	}
	if err = request.account.acquireWithCapacityClass(uint64(size), request.capacityClass, request.owner); err != nil {
		return nil, allocationAccountSiteError(request, err)
	}
	if err = request.account.registry.reserveMetadata(); err != nil {
		request.account.releaseWithCapacityClass(uint64(size), request.capacityClass, request.owner)
		return nil, allocationAccountSiteError(request, err)
	}
	// The lease releases committed capacity, the metadata slot and the
	// charge together, so commit before handing it over.
	request.account.registry.addCommittedCapacity(uint64(size))
	lease := newAccountAllocationLease(request.account, request.owner, request.site, ProfilingEnabled(), request.capacityClass)
	if bs, err = mp.mmapCharged(size, memKindAccountedOffHeap, lease); err != nil {
		lease.release(uint64(size))
		return nil, allocationAccountSiteError(request, err)
	}
	return bs, nil
}

func (mp *MPool) mmapAdmitted(size int64, admit PhysicalMemoryAdmission) ([]byte, error) {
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
	lease := &physicalAdmissionLease{admit: admit, release: release}
	bs, err := mp.mmapCharged(size, memKindAdmittedOffHeap, allocationLease{source: unsafe.Pointer(lease)})
	if err != nil {
		release()
		return nil, err
	}
	return bs, nil
}

// mmapCharged reserves mp's capacity, maps the region and registers it. On
// error it has released what it took, but not lease, which stays the
// caller's.
func (mp *MPool) mmapCharged(size int64, kind uint8, lease allocationLease) ([]byte, error) {
	if err := mp.reserveOffHeapCapacity(size, false); err != nil {
		return nil, err
	}
	bs, err := mapRegion(size)
	if err != nil {
		mp.releaseOffHeapCapacity(size)
		return nil, moerr.NewMPoolCapacityNoCtxf("mmap of %d bytes failed: %v", size, err)
	}
	ptr := unsafe.Pointer(&bs[0])
	mappedRegions.Lock()
	mappedRegions.m[ptr] = mappedRegion{pool: mp, size: size, kind: kind, lease: lease}
	mappedRegions.Unlock()
	mp.recordOffHeapAlloc(size)
	mp.recordResourcePeak(mp.resource.recordAlloc(size))
	if kind == memKindAccountedOffHeap {
		profileRecordAccountedAlloc(lease, size)
	} else {
		profileRecordAlloc(3, uintptr(ptr), size)
	}
	return bs, nil
}

// release unmaps the region and ends its profile record and lease; the
// pool's own charge is the caller's.
func (r mappedRegion) release(ptr unsafe.Pointer) {
	if r.kind == memKindAccountedOffHeap {
		profileRecordAccountedFree(r.lease, r.size)
	} else {
		profileRecordFree(uintptr(ptr), r.size)
	}
	if err := unix.MunmapPtr(ptr, uintptr(r.size)); err != nil {
		panic(err)
	}
	switch r.kind {
	case memKindAccountedOffHeap:
		r.lease.release(uint64(r.size))
	case memKindAdmittedOffHeap:
		r.lease.admitted().release()
	}
}

// unmapAll releases every region of mp still mapped, for the teardown of a
// noLock pool, which, like deallocateAllPtrs, is the terminal release of its
// memory; the pool charge is released there as a whole.
func (mp *MPool) unmapAll() {
	mappedRegions.Lock()
	var mine []unsafe.Pointer
	var regions []mappedRegion
	for ptr, r := range mappedRegions.m {
		if r.ownedBy(mp) {
			mine = append(mine, ptr)
			regions = append(regions, r)
			delete(mappedRegions.m, ptr)
		}
	}
	mappedRegions.Unlock()
	for i, ptr := range mine {
		regions[i].release(ptr)
	}
}

// mapRegion maps size bytes of zeroed, private, anonymous memory. A region of
// at least a huge page starts on a huge page boundary and is advised to use
// huge pages.
func mapRegion(size int64) ([]byte, error) {
	align := uintptr(os.Getpagesize())
	if hugePageSize > 0 && size >= hugePageSize {
		align = uintptr(hugePageSize)
	}
	bs, err := mapAligned(uintptr(size), align)
	if err == nil && align > uintptr(os.Getpagesize()) {
		adviseHugePages(bs)
	}
	return bs, err
}

// mapAligned maps size bytes starting at a multiple of align, a power of two.
// For an alignment above the page size it maps size+align bytes and unmaps
// the unaligned head and tail, so the mapping holds exactly size bytes.
func mapAligned(size, align uintptr) ([]byte, error) {
	const prot, flags = unix.PROT_READ | unix.PROT_WRITE, unix.MAP_PRIVATE | unix.MAP_ANON
	if align <= uintptr(os.Getpagesize()) {
		p, err := unix.MmapPtr(-1, 0, nil, size, prot, flags)
		if err != nil {
			return nil, err
		}
		return unsafe.Slice((*byte)(p), size), nil
	}
	p, err := unix.MmapPtr(-1, 0, nil, size+align, prot, flags)
	if err != nil {
		return nil, err
	}
	head := (align - uintptr(p)&(align-1)) & (align - 1)
	start := unsafe.Add(p, head)
	if head > 0 {
		if err = unix.MunmapPtr(p, head); err != nil {
			_ = unix.MunmapPtr(p, size+align)
			return nil, err
		}
	}
	if err = unix.MunmapPtr(unsafe.Add(start, size), align-head); err != nil {
		_ = unix.MunmapPtr(start, size+align-head)
		return nil, err
	}
	return unsafe.Slice((*byte)(start), size), nil
}
