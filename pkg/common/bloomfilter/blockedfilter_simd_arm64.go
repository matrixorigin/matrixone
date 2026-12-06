//go:build arm64 && go1.27 && goexperiment.simd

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

// blockSIMD selects the NEON kernels, which handle a block as two 128-bit
// halves. NEON is part of the ARMv8 baseline.
const blockSIMD = true

// blockConsts are the vectors every key uses, loaded once per call.
type blockConsts struct {
	saltLo, saltHi archsimd.Uint32x4
	one            archsimd.Uint32x4
	// down shifts right by 27: USHL shifts left by a positive count and
	// right by a negative one. A vector count stays in a register, where
	// ShiftAllRight rebuilds its count for every key.
	down archsimd.Int32x4
}

func loadBlockConsts() blockConsts {
	return blockConsts{
		saltLo: archsimd.LoadUint32x4Array((*[4]uint32)(blockSalt[0:4])),
		saltHi: archsimd.LoadUint32x4Array((*[4]uint32)(blockSalt[4:8])),
		one:    archsimd.BroadcastUint32x4(1),
		down:   archsimd.BroadcastInt32x4(-27),
	}
}

// bits returns the bit a key sets in each word of a block, as two halves:
// 1 << ((h * salt[j]) >> 27).
func (c *blockConsts) bits(h uint32) (lo, hi archsimd.Uint32x4) {
	hv := archsimd.BroadcastUint32x4(h)
	lo = c.one.Shift(hv.Mul(c.saltLo).Shift(c.down).BitsToInt32())
	hi = c.one.Shift(hv.Mul(c.saltHi).Shift(c.down).BitsToInt32())
	return lo, hi
}

func blockHalves(b *[8]uint32) (lo, hi *[4]uint32) {
	return (*[4]uint32)(b[0:4]), (*[4]uint32)(b[4:8])
}

func addKeysSIMD[T blockKey](words []uint32, mask uint64, keys []T, nulls []uint64) {
	c := loadBlockConsts()
	for i, k := range keys {
		if nulls != nil && isNullRow(nulls, i) {
			continue
		}
		h := blockHash(uint64(int64(k)))
		lo, hi := blockHalves(blockOf(words, mask, h))
		bitsLo, bitsHi := c.bits(uint32(h))
		archsimd.LoadUint32x4Array(lo).Or(bitsLo).StoreArray(lo)
		archsimd.LoadUint32x4Array(hi).Or(bitsHi).StoreArray(hi)
	}
}

func testKeysSIMD[T blockKey](words []uint32, mask uint64, keys []T, result []uint8, reuse bool) {
	result = result[:len(keys)]
	c := loadBlockConsts()
	contains := func(key uint64) uint8 {
		h := blockHash(key)
		lo, hi := blockHalves(blockOf(words, mask, h))
		bitsLo, bitsHi := c.bits(uint32(h))
		// A bit of the key that is clear in the block survives bits &^ block.
		missing := bitsLo.AndNot(archsimd.LoadUint32x4Array(lo)).Or(bitsHi.AndNot(archsimd.LoadUint32x4Array(hi)))
		if missing.ReduceMax() == 0 {
			return 1
		}
		return 0
	}
	if !reuse {
		for i, k := range keys {
			result[i] = contains(uint64(int64(k)))
		}
		return
	}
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
