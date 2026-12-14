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

package cgo

/*
#cgo CFLAGS: -O3 -std=c11
#cgo LDFLAGS: -lm
#cgo LDFLAGS: -L${SRCDIR}/../thirdparties/install/lib -Wl,-rpath,${SRCDIR}/../thirdparties/install/lib -lusearch_c -lroaring -lmo_lz4
#cgo noescape mo_lz4_decompress_safe
#cgo nocallback mo_lz4_decompress_safe
int mo_lz4_decompress_safe(const char *src, char *dst, int srcSize, int dstCapacity);
*/
import "C"

import (
	"math"
	"unsafe"
)

// TryDecompressLZ4 returns true only if one block fills dst exactly. The
// buffers must not overlap. On failure the contents of dst are unspecified.
func TryDecompressLZ4(src, dst []byte) bool {
	if len(src) == 0 || len(dst) == 0 || len(src) > math.MaxInt32 || len(dst) > math.MaxInt32 {
		return false
	}
	n := C.mo_lz4_decompress_safe(
		(*C.char)(unsafe.Pointer(unsafe.SliceData(src))),
		(*C.char)(unsafe.Pointer(unsafe.SliceData(dst))),
		C.int(len(src)), C.int(len(dst)),
	)
	return int(n) == len(dst)
}
