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

//go:build cgo

package malloc

/*
#cgo CFLAGS: -I${SRCDIR}/../../../thirdparties/install/include
#cgo LDFLAGS: -L${SRCDIR}/../../../thirdparties/install/lib -ljemalloc
#cgo linux LDFLAGS: -lpthread -ldl

#include <stdlib.h>

#ifdef MO_NATIVE_JEMALLOC
#define JEMALLOC_NO_DEMANGLE
#include <jemalloc.h>
static void *mo_native_malloc(size_t n) { return je_malloc(n); }
static void *mo_native_calloc(size_t n) { return je_calloc(n, 1); }
static void *mo_native_realloc(void *p, size_t n) { return je_realloc(p, n); }
static void mo_native_free(void *p) { je_free(p); }
// jemalloc returns dirty pages itself, by decay.
static int mo_native_trim(void) { return 0; }
#else
static void *mo_native_malloc(size_t n) { return malloc(n); }
static void *mo_native_calloc(size_t n) { return calloc(n, 1); }
static void *mo_native_realloc(void *p, size_t n) { return realloc(p, n); }
static void mo_native_free(void *p) { free(p); }
#if defined(__GLIBC__)
#include <malloc.h>
static int mo_native_trim(void) { return malloc_trim(0); }
#else
static int mo_native_trim(void) { return 0; }
#endif
#endif
*/
import "C"

import (
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// Native memory comes from NativeBackend, fixed at build time: memory must be
// freed by the allocator that returned it, and package initializers allocate
// before any configuration is read.
func nativeMalloc(size uint64) unsafe.Pointer { return C.mo_native_malloc(C.size_t(size)) }

func nativeCalloc(size uint64) unsafe.Pointer { return C.mo_native_calloc(C.size_t(size)) }

func nativeRealloc(ptr unsafe.Pointer, size uint64) unsafe.Pointer {
	return C.mo_native_realloc(ptr, C.size_t(size))
}

func nativeFree(ptr unsafe.Pointer) { C.mo_native_free(ptr) }

// nativeTrim returns free pages the native allocator keeps to the OS. Only
// glibc keeps them indefinitely; elsewhere it does nothing.
func nativeTrim() { C.mo_native_trim() }

type CAllocator struct {
	deallocatorPool *ClosureDeallocatorPool[cDeallocatorArgs]
}

type cDeallocatorArgs struct {
	ptr unsafe.Pointer
}

func NewCAllocator() *CAllocator {
	return &CAllocator{
		deallocatorPool: NewClosureDeallocatorPool(
			func(args *cDeallocatorArgs) {
				nativeFree(args.ptr)
			},
		),
	}
}

var _ Allocator = new(CAllocator)

func (c *CAllocator) Allocate(size uint64, hints Hints) ([]byte, Deallocator, error) {
	var ptr unsafe.Pointer
	if hints&NoClear == 0 {
		ptr = nativeCalloc(size)
	} else {
		ptr = nativeMalloc(size)
	}
	if ptr == nil {
		return nil, nil, moerr.NewOOMNoCtx()
	}
	slice := unsafe.Slice((*byte)(ptr), size)
	return slice, c.deallocatorPool.Get(cDeallocatorArgs{
		ptr: ptr,
	}), nil
}

func (c *CAllocator) Deallocate(slice []byte) {
	nativeFree(unsafe.Pointer(unsafe.SliceData(slice)))
}
