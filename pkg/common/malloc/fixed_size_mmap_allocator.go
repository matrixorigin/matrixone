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
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	// Classes with smaller size than smallClassCap will buffer min((smallClassCap/size), maxBuffer1Cap) objects in buffer1
	smallClassCap = 1 * MB
	maxBuffer1Cap = 256

	// objects in buffer2 will be MADV_DONTNEED-advised and will not occupy RSS, so it's safe to use a large number
	buffer2Cap = 1024
)

type fixedSizeMmapAllocator struct {
	size uint64
	// buffer1 buffers objects
	buffer1 chan unsafe.Pointer
	// buffer2 buffers MADV_DONTNEED objects
	buffer2 chan unsafe.Pointer

	deallocatorPool *ClosureDeallocatorPool[fixedSizeMmapDeallocatorArgs, *fixedSizeMmapDeallocatorArgs]
}

type fixedSizeMmapDeallocatorArgs struct {
	length uint64
	ptr    unsafe.Pointer
}

func (f fixedSizeMmapDeallocatorArgs) As(trait Trait) bool {
	if info, ok := trait.(*MmapInfo); ok {
		info.Addr = f.ptr
		info.Length = f.length
		return true
	}
	return false
}

type MmapInfo struct {
	Addr   unsafe.Pointer
	Length uint64
}

func (*MmapInfo) IsTrait() {}

var unmapChan = make(chan []byte, 4096) // buffered chan for slice to unmap

func init() {
	go func() {
		for {
			slice := <-unmapChan
			unmapMemory(slice)
		}
	}()
}

func NewFixedSizeMmapAllocator(
	size uint64,
) (ret *fixedSizeMmapAllocator) {

	// if size is larger than smallClassCap, num1 will be zero, buffer1 will be empty
	num1 := min(smallClassCap/size, maxBuffer1Cap)

	ret = &fixedSizeMmapAllocator{
		size:    size,
		buffer1: make(chan unsafe.Pointer, num1),
		buffer2: make(chan unsafe.Pointer, buffer2Cap),

		deallocatorPool: NewClosureDeallocatorPool(
			func(hints Hints, args *fixedSizeMmapDeallocatorArgs) {

				if hints&DoNotReuse > 0 {
					slice := unsafe.Slice((*byte)(args.ptr), args.length)
					unmapChan <- slice
					return
				}

				select {

				case ret.buffer1 <- args.ptr:
					// buffer in buffer1

				default:

					ret.freeMem(args.ptr)

					select {

					case ret.buffer2 <- args.ptr:
						// buffer in buffer2

					default:
						// Both buffers full, free immediately
						slice := unsafe.Slice((*byte)(args.ptr), args.length)
						unmapChan <- slice

					}

				}

			},
		),
	}

	return ret
}

var _ FixedSizeAllocator = new(fixedSizeMmapAllocator)

func cacheMmapBackingSize(size, class uint64) uint64 {
	page := uint64(os.Getpagesize())
	return min(class, (size+page-1)&^(page-1))
}

func (f *fixedSizeMmapAllocator) Allocate(hints Hints, clearSize uint64) (slice []byte, dec Deallocator, err error) {
	backing := f.size
	if hints&compactCacheBacking != 0 {
		backing = cacheMmapBackingSize(clearSize, f.size)
	}

	select {

	case ptr := <-f.buffer1:
		// from buffer1
		slice = unsafe.Slice((*byte)(ptr), f.size)
		if backing < f.size {
			// A previous use of this mapping may have touched its tail. Discard
			// those pages before handing out a buffer with a smaller charge.
			if err := unix.Madvise(slice[backing:], unix.MADV_DONTNEED); err != nil {
				unmapMemory(slice)
				slice, err = mmapMemory(int(f.size))
				if err != nil {
					return nil, nil, err
				}
			}
		}
		if hints&NoClear == 0 {
			clear(slice[:clearSize])
		}

	default:

		select {

		case ptr := <-f.buffer2:
			// from buffer2
			f.reuseMem(ptr, hints, clearSize)
			slice = unsafe.Slice((*byte)(ptr), f.size)

		default:
			// allocate new
			slice, err = mmapMemory(int(f.size))
			if err != nil {
				return nil, nil, err
			}

		}

	}

	return slice[:backing:backing], f.deallocatorPool.Get(fixedSizeMmapDeallocatorArgs{
		ptr:    unsafe.Pointer(unsafe.SliceData(slice)),
		length: f.size,
	}), nil
}
