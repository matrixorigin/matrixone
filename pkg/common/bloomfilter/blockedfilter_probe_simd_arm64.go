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

//go:build arm64 && go1.27 && goexperiment.simd

package bloomfilter

import "simd/archsimd"

// blockedFilterAdd sets a key's eight bits as two NEON vectors. Besides the
// fewer instructions, two vector read-modify-writes per block let the core
// overlap the cache misses of successive keys, which eight scalar ones do not
// (measured 8 vs 24 ns per key into a 16 MiB filter).
func blockedFilterAdd[T blockedFilterInt](blocks [][8]uint32, keys []T, nulls []uint64) {
	mask := uint64(len(blocks) - 1)
	saltLo := archsimd.LoadUint32x4(blockedFilterSalt[0:4])
	saltHi := archsimd.LoadUint32x4(blockedFilterSalt[4:8])
	one := archsimd.BroadcastUint32x4(1)
	for i, k := range keys {
		if blockedFilterNull(nulls, i) {
			continue
		}
		h := blockedFilterHash(uint64(int64(k)))
		b := &blocks[(h>>32)&mask]
		hv := archsimd.BroadcastUint32x4(uint32(h))
		bitLo := one.Shift(hv.Mul(saltLo).ShiftAllRight(27).BitsToInt32())
		bitHi := one.Shift(hv.Mul(saltHi).ShiftAllRight(27).BitsToInt32())
		archsimd.LoadUint32x4(b[0:4]).Or(bitLo).Store(b[0:4])
		archsimd.LoadUint32x4(b[4:8]).Or(bitHi).Store(b[4:8])
	}
}

// blockedFilterTest checks a key's eight words as two NEON vectors: one
// multiply and one per-lane shift make four bit masks at once.
func blockedFilterTest[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	if len(keys) == 0 {
		return
	}
	result = result[:len(keys)]
	mask := uint64(len(blocks) - 1)
	saltLo := archsimd.LoadUint32x4(blockedFilterSalt[0:4])
	saltHi := archsimd.LoadUint32x4(blockedFilterSalt[4:8])
	one := archsimd.BroadcastUint32x4(1)
	prev, r := ^keys[0], uint8(0)
	for i, k := range keys {
		if k != prev {
			h := blockedFilterHash(uint64(int64(k)))
			b := &blocks[(h>>32)&mask]
			hv := archsimd.BroadcastUint32x4(uint32(h))
			bitLo := one.Shift(hv.Mul(saltLo).ShiftAllRight(27).BitsToInt32())
			bitHi := one.Shift(hv.Mul(saltHi).ShiftAllRight(27).BitsToInt32())
			missing := bitLo.AndNot(archsimd.LoadUint32x4(b[0:4])).Or(bitHi.AndNot(archsimd.LoadUint32x4(b[4:8])))
			r = 0
			if missing.ReduceMax() == 0 {
				r = 1
			}
			prev = k
		}
		result[i] = r
	}
}
