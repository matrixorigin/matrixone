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
	"unsafe"

	"golang.org/x/sys/unix"
)

// rawAnonMmap invokes SYS_MMAP directly on Linux so anonymous allocations do not
// serialize behind golang.org/x/sys/unix's process-global mmapper.Mutex.
func rawAnonMmap(size int) ([]byte, error) {
	if size <= 0 {
		return nil, unix.EINVAL
	}
	addr, _, errno := unix.Syscall6(
		unix.SYS_MMAP,
		0,
		uintptr(size),
		unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_PRIVATE|unix.MAP_ANONYMOUS,
		^uintptr(0),
		0,
	)
	if errno != 0 {
		return nil, errno
	}
	return unsafe.Slice((*byte)(*(*unsafe.Pointer)(unsafe.Pointer(&addr))), size), nil
}

// rawMunmap invokes SYS_MUNMAP directly on Linux, matching rawAnonMmap and
// avoiding unix.Munmap's global mmapper lock held across the kernel syscall.
func rawMunmap(data []byte) error {
	if len(data) == 0 || len(data) != cap(data) {
		return unix.EINVAL
	}
	_, _, errno := unix.Syscall(
		unix.SYS_MUNMAP,
		uintptr(unsafe.Pointer(unsafe.SliceData(data))),
		uintptr(len(data)),
		0,
	)
	if errno != 0 {
		return errno
	}
	return nil
}

func adviseLargeMpoolMapping(data []byte) {
	if len(data) >= 2<<20 {
		// Under defer+madvise, this lets large MPool buffers obtain huge pages
		// through compaction instead of depending only on immediately free
		// contiguous blocks. Advice is optional; allocation remains valid if
		// the kernel does not support or accept it.
		_ = unix.Madvise(data, unix.MADV_HUGEPAGE)
	}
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
