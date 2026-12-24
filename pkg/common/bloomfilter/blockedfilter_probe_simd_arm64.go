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
	down := blockedFilterDown()
	for i, k := range keys {
		if blockedFilterNull(nulls, i) {
			continue
		}
		h := blockedFilterHash(uint64(int64(k)))
		b := &blocks[(h>>32)&mask]
		hv := archsimd.BroadcastUint32x4(uint32(h))
		bitLo := one.Shift(hv.Mul(saltLo).Shift(down).BitsToInt32())
		bitHi := one.Shift(hv.Mul(saltHi).Shift(down).BitsToInt32())
		archsimd.LoadUint32x4(b[0:4]).Or(bitLo).Store(b[0:4])
		archsimd.LoadUint32x4(b[4:8]).Or(bitHi).Store(b[4:8])
	}
}

// blockedFilterAddHashes is blockedFilterAdd for keys already hashed.
func blockedFilterAddHashes(blocks [][8]uint32, hashes []uint64) {
	mask := uint64(len(blocks) - 1)
	saltLo := archsimd.LoadUint32x4(blockedFilterSalt[0:4])
	saltHi := archsimd.LoadUint32x4(blockedFilterSalt[4:8])
	one := archsimd.BroadcastUint32x4(1)
	down := blockedFilterDown()
	for _, h := range hashes {
		b := &blocks[(h>>32)&mask]
		hv := archsimd.BroadcastUint32x4(uint32(h))
		bitLo := one.Shift(hv.Mul(saltLo).Shift(down).BitsToInt32())
		bitHi := one.Shift(hv.Mul(saltHi).Shift(down).BitsToInt32())
		archsimd.LoadUint32x4(b[0:4]).Or(bitLo).Store(b[0:4])
		archsimd.LoadUint32x4(b[4:8]).Or(bitHi).Store(b[4:8])
	}
}

// blockedFilterTestHashes checks a key's eight words as two NEON vectors: one
// multiply and one per-lane shift make four bit masks at once.
func blockedFilterTestHashes(blocks [][8]uint32, hashes []uint64, found []uint8) {
	mask := uint64(len(blocks) - 1)
	found = found[:len(hashes)]
	saltLo := archsimd.LoadUint32x4(blockedFilterSalt[0:4])
	saltHi := archsimd.LoadUint32x4(blockedFilterSalt[4:8])
	one := archsimd.BroadcastUint32x4(1)
	down := blockedFilterDown()
	for i, h := range hashes {
		found[i] = blockedFilterTestBlock(&blocks[(h>>32)&mask], uint32(h), saltLo, saltHi, one, down)
	}
}

// blockedFilterHashMul holds the multipliers of blockedFilterHash. As constants
// the compiler rebuilds them for every key, four instructions each. A loop that
// first copies them from here into locals keeps them in registers.
var blockedFilterHashMul = [2]uint64{0xff51afd7ed558ccd, 0xc4ceb9fe1a85ec53}

// blockedFilterTestKeys hashes and checks each key in one pass. A filter always
// has a block; the check for none spares the loop a bounds check per key.
func blockedFilterTestKeys[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	result = result[:len(keys)]
	if len(blocks) == 0 {
		clear(result)
		return
	}
	mask := uint64(len(blocks) - 1)
	saltLo := archsimd.LoadUint32x4(blockedFilterSalt[0:4])
	saltHi := archsimd.LoadUint32x4(blockedFilterSalt[4:8])
	one := archsimd.BroadcastUint32x4(1)
	down := blockedFilterDown()
	m1, m2 := blockedFilterHashMul[0], blockedFilterHashMul[1]
	for i, k := range keys {
		// blockedFilterHash, with its multipliers from registers.
		h := uint64(int64(k))
		h ^= h >> 33
		h *= m1
		h ^= h >> 33
		h *= m2
		h ^= h >> 33
		result[i] = blockedFilterTestBlock(&blocks[(h>>32)&mask], uint32(h), saltLo, saltHi, one, down)
	}
}

func blockedFilterTestBlock(b *[8]uint32, h32 uint32, saltLo, saltHi, one archsimd.Uint32x4, down archsimd.Int32x4) uint8 {
	hv := archsimd.BroadcastUint32x4(h32)
	bitLo := one.Shift(hv.Mul(saltLo).Shift(down).BitsToInt32())
	bitHi := one.Shift(hv.Mul(saltHi).Shift(down).BitsToInt32())
	missing := bitLo.AndNot(archsimd.LoadUint32x4(b[0:4])).Or(bitHi.AndNot(archsimd.LoadUint32x4(b[4:8])))
	if missing.ReduceMax() == 0 {
		return 1
	}
	return 0
}

// blockedFilterDown is the shift count that takes the top five bits of each
// lane: USHL shifts right by a negative count. Kept in a register by the
// caller; ShiftAllRight(27) rebuilds its count vector for every key.
func blockedFilterDown() archsimd.Int32x4 {
	return archsimd.BroadcastInt32x4(-27)
}
