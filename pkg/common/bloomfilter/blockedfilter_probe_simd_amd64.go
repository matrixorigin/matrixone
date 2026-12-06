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

//go:build amd64 && go1.27 && goexperiment.simd

package bloomfilter

import "simd/archsimd"

var blockedFilterAVX2 = archsimd.X86.AVX2()

// blockedFilterAdd sets a key's eight bits as one AVX2 vector, when the CPU
// has AVX2, and falls back to the scalar loop otherwise.
func blockedFilterAdd[T blockedFilterInt](blocks [][8]uint32, keys []T, nulls []uint64) {
	if !blockedFilterAVX2 {
		blockedFilterAddScalar(blocks, keys, nulls)
		return
	}
	blockedFilterAddAVX2(blocks, keys, nulls)
}

func blockedFilterAddAVX2[T blockedFilterInt](blocks [][8]uint32, keys []T, nulls []uint64) {
	mask := uint64(len(blocks) - 1)
	salt := archsimd.LoadUint32x8Array(&blockedFilterSalt)
	one := archsimd.BroadcastUint32x8(1)
	for i, k := range keys {
		if blockedFilterNull(nulls, i) {
			continue
		}
		h := blockedFilterHash(uint64(int64(k)))
		b := &blocks[(h>>32)&mask]
		bit := one.ShiftLeft(archsimd.BroadcastUint32x8(uint32(h)).Mul(salt).ShiftAllRight(27))
		archsimd.LoadUint32x8Array(b).Or(bit).StoreArray(b)
	}
}

// blockedFilterTest checks a key's eight words as one AVX2 vector, when the
// CPU has AVX2, and falls back to the scalar loop otherwise.
func blockedFilterTest[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	if !blockedFilterAVX2 {
		blockedFilterTestScalar(blocks, keys, result)
		return
	}
	blockedFilterTestAVX2(blocks, keys, result)
}

func blockedFilterTestAVX2[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	if len(keys) == 0 {
		return
	}
	result = result[:len(keys)]
	mask := uint64(len(blocks) - 1)
	salt := archsimd.LoadUint32x8Array(&blockedFilterSalt)
	one := archsimd.BroadcastUint32x8(1)
	prev, r := ^keys[0], uint8(0)
	for i, k := range keys {
		if k != prev {
			h := blockedFilterHash(uint64(int64(k)))
			b := &blocks[(h>>32)&mask]
			bit := one.ShiftLeft(archsimd.BroadcastUint32x8(uint32(h)).Mul(salt).ShiftAllRight(27))
			r = 0
			if bit.AndNot(archsimd.LoadUint32x8Array(b)).IsZero() {
				r = 1
			}
			prev = k
		}
		result[i] = r
	}
}
