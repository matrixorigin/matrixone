// Copyright 2024 Matrix Origin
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

package malloc

import (
	"os"
	"sync"
	"unsafe"

	"golang.org/x/sys/cpu"
	"golang.org/x/sys/unix"
)

// MmapPtr and MunmapPtr use x/sys's architecture-specific syscalls without
// its global mapping lock. Track full mappings in shards that only lock
// during registry updates.
var mmapMappings [256]mmapMappingShard

type mmapMappingShard struct {
	sync.Mutex
	sizes map[unsafe.Pointer]int
	_     cpu.CacheLinePad
}

func (s *mmapMappingShard) register(addr unsafe.Pointer, size int) {
	s.Lock()
	if s.sizes == nil {
		s.sizes = make(map[unsafe.Pointer]int)
	}
	s.sizes[addr] = size
	s.Unlock()
}

func mapAnonymous(size int) (unsafe.Pointer, error) {
	if size <= 0 {
		return nil, unix.EINVAL
	}
	return unix.MmapPtr(
		-1, 0, nil, uintptr(size),
		unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_PRIVATE|unix.MAP_ANONYMOUS,
	)
}

func rawAnonMmap(size int) ([]byte, error) {
	addr, err := mapAnonymous(size)
	if err != nil {
		return nil, err
	}
	mmapMappings[hashPointer(uintptr(addr))].register(addr, size)
	return unsafe.Slice((*byte)(addr), size), nil
}

// newMapping amortizes cold cache fills over a bounded run of untouched
// pages. Linux can unmap page-aligned subranges independently. Register
// each block, never the parent range, before exposing it to another caller.
func (f *fixedSizeMmapAllocator) newMapping(hints Hints) ([]byte, error) {
	const maxBatch = 64 << 10
	size := int(f.size)
	if hints&(compactCacheBacking|DoNotReuse) != compactCacheBacking ||
		f.size > maxBatch/2 || size%os.Getpagesize() != 0 {
		return mmapMemory(size)
	}
	if mmapReclaimer.blocked.Load() {
		return nil, unix.ENOMEM
	}
	n := min(16, maxBatch/size)
	base, err := mapAnonymous(n * size)
	if err != nil {
		return mmapMemory(size)
	}
	for i := 0; i < n; i++ {
		addr := unsafe.Add(base, i*size)
		mmapMappings[hashPointer(uintptr(addr))].register(addr, size)
		if i == 0 {
			continue
		}
		select {
		case f.buffer2 <- addr:
		default:
			// A concurrent release may have filled the cold pool.
			unmapMemory(unsafe.Slice((*byte)(addr), size))
		}
	}
	return unsafe.Slice((*byte)(base), size), nil
}

func rawMunmap(data []byte) error {
	size := len(data)
	if size == 0 || size != cap(data) {
		return unix.EINVAL
	}
	addr := unsafe.Pointer(unsafe.SliceData(data))
	shard := &mmapMappings[hashPointer(uintptr(addr))]
	shard.Lock()
	if shard.sizes[addr] != size {
		shard.Unlock()
		return unix.EINVAL
	}
	delete(shard.sizes, addr)
	shard.Unlock()

	// Claim the mapping before the syscall to reject concurrent frees.
	// After success the kernel may immediately reuse the address. On
	// failure the mapping is still live, so restore it before any retry.
	if err := unix.MunmapPtr(addr, uintptr(size)); err != nil {
		shard.register(addr, size)
		return err
	}
	return nil
}

func (f *fixedSizeMmapAllocator) reuseMem(ptr unsafe.Pointer, hints Hints, clearSize uint64) {
	// no need to clear, since re-visiting a MADV_DONTNEED-advised page will zero it
}

func (f *fixedSizeMmapAllocator) freeMem(ptr unsafe.Pointer) {
	if err := unix.Madvise(
		unsafe.Slice((*byte)(ptr), f.size),
		unix.MADV_DONTNEED,
	); err != nil {
		panic(err)
	}
}
