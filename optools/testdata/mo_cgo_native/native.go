// Copyright 2021 - 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mo_cgo_native

/*
#include <stdlib.h>
#include "sorted64.h"
*/
import "C"

import "unsafe"

// BitmapCount references libmo without declaring its native link dependencies.
// The external test wrapper owns that link closure for its transitive caller.
// It counts value's set bits by building libmo's sorted64 filter of their
// positions and probing it.
func BitmapCount(value uint64) uint64 {
	positions := make([]uint64, 0, 64)
	for pos := uint64(0); pos < 64; pos++ {
		if value&(1<<pos) != 0 {
			positions = append(positions, pos)
		}
	}
	payload := C.mo_sorted64_create(C.size_t(len(positions)))
	if payload == nil {
		return 0
	}
	defer C.mo_sorted64_free(payload)
	if len(positions) > 0 {
		keys := C.malloc(C.size_t(len(positions) * 8))
		defer C.free(keys)
		copy(unsafe.Slice((*uint64)(keys), len(positions)), positions)
		if !C.mo_sorted64_add_fixed(payload, C.size_t(len(positions)), keys,
			C.size_t(len(positions)*8), 8, C.size_t(len(positions)), nil, 0) {
			return 0
		}
	}
	C.mo_sorted64_finalize(payload)
	count := uint64(0)
	for pos := uint64(0); pos < 64; pos++ {
		if C.mo_sorted64_contains(unsafe.Pointer(payload), C.uint64_t(pos)) {
			count++
		}
	}
	return count
}
