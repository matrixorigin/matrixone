//go:build amd64 && go1.27 && goexperiment.simd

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

package bloomfilter

import "simd/archsimd"

// blockSIMD selects the AVX2 kernels, which test a whole block in one vector.
var blockSIMD = archsimd.X86.AVX2()

// The kernels keep their loops in VEX and general-purpose instructions: a
// legacy-SSE instruction between 256-bit ones costs a state switch.

func addKeysSIMD[T blockKey](words []uint32, mask uint64, keys []T, nulls []uint64) {
	salt := archsimd.LoadUint32x8Array(&blockSalt)
	one := archsimd.BroadcastUint32x8(1)
	for i, k := range keys {
		if nulls != nil && isNullRow(nulls, i) {
			continue
		}
		h := blockHash(uint64(int64(k)))
		b := blockOf(words, mask, h)
		bits := one.ShiftLeft(archsimd.BroadcastUint32x8(uint32(h)).Mul(salt).ShiftAllRight(27))
		archsimd.LoadUint32x8Array(b).Or(bits).StoreArray(b)
	}
	archsimd.ClearAVXUpperBits()
}

func testKeysSIMD[T blockKey](words []uint32, mask uint64, keys []T, result []uint8, reuse bool) {
	result = result[:len(keys)]
	salt := archsimd.LoadUint32x8Array(&blockSalt)
	one := archsimd.BroadcastUint32x8(1)
	contains := func(key uint64) uint8 {
		h := blockHash(key)
		bits := one.ShiftLeft(archsimd.BroadcastUint32x8(uint32(h)).Mul(salt).ShiftAllRight(27))
		// bits &^ block is zero when every bit of the key is set.
		if bits.AndNot(archsimd.LoadUint32x8Array(blockOf(words, mask, h))).IsZero() {
			return 1
		}
		return 0
	}
	if !reuse {
		for i, k := range keys {
			result[i] = contains(uint64(int64(k)))
		}
	} else {
		prev := keys[0]
		found := contains(uint64(int64(prev)))
		result[0] = found
		for i := 1; i < len(keys); i++ {
			if k := keys[i]; k != prev {
				prev = k
				found = contains(uint64(int64(k)))
			}
			result[i] = found
		}
	}
	archsimd.ClearAVXUpperBits()
}
