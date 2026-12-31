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

import (
	"simd/archsimd"

	"github.com/matrixorigin/matrixone/pkg/common/util"
)

const blockedFilterMinRunBatch = 16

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

// Sixteen consecutive rows cover at most sixteen consecutive runs. The
// first run number is at most its row index, so a full table fits in the
// chunk's found array, even at the end. Subtracting the low bytes modulo
// 256 gives the exact offsets 0..15 even across a byte rollover.
func blockedFilterExpandRuns(run []uint16, found, out []uint8) {
	for len(run) >= 16 {
		base := int(run[0])
		lo := archsimd.LoadUint16x8(run[:8]).ReshapeToUint8s()
		hi := archsimd.LoadUint16x8(run[8:16]).ReshapeToUint8s()
		indices := lo.ConcatEven(hi).Sub(archsimd.BroadcastUint8x16(uint8(base)))
		table := archsimd.LoadUint8x16(found[base : base+16])
		table.LookupOrZero(indices).Store(out[:16])
		run, out = run[16:], out[16:]
	}
	blockedFilterExpandRunsScalar(run, found, out)
}

// Test short inputs and tails with the original one-key loop. A compacted
// batch can have far fewer keys than input rows. In tests with a 32 MiB filter,
// grouping four probes could still cost more at 32 keys with run expansion.
// Allow two more groups before switching.
const blockedFilterMinFourKeys = 40

func blockedFilterTestKeys[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	if len(keys) >= blockedFilterMinFourKeys && len(blocks) != 0 {
		result = result[:len(keys)]
		n := len(keys) &^ 3
		data := (*byte)(util.UnsafePointer(&keys[0]))
		blockedFilterTestFour(&blocks[0], uint64(len(blocks)-1), data, util.UnsafeSizeOf[T](), &result[0], n)
		if n == len(keys) {
			return
		}
		keys, result = keys[n:], result[n:]
	}
	blockedFilterTestSingles(blocks, keys, result)
}

// blockedFilterTestSingles hashes and checks each key in one pass. A filter
// always has a block; the check for none spares the loop a bounds check per key.
func blockedFilterTestSingles[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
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
		h := blockedFilterHashWith(uint64(int64(k)), m1, m2)
		result[i] = blockedFilterTestBlock(&blocks[(h>>32)&mask], uint32(h), saltLo, saltHi, one, down)
	}
}

// blockedFilterTestFour reads n signed keys and writes n membership bytes.
// n is a positive multiple of four. The mask is the block count minus one.
//
//go:noescape
func blockedFilterTestFour(blocks *[8]uint32, mask uint64, keys *byte, width uintptr, result *uint8, n int)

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
