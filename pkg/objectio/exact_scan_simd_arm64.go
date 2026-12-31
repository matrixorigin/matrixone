// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build arm64 && go1.27 && goexperiment.simd

package objectio

import (
	"math/bits"
	"simd/archsimd"

	"github.com/matrixorigin/matrixone/pkg/common/util"
)

// The callers check the element width before reinterpreting groups
// of integer values as lanes of the same size and alignment.
func exactSIMD32[T exactOrdered]() bool { return util.UnsafeSizeOf[T]() == 4 }

var exactBits = [16]uint32{
	1, 2, 4, 8, 16, 32, 64, 128,
	256, 512, 1024, 2048, 4096, 8192, 16384, 32768,
}

type exactWeights struct {
	a, b, c, d archsimd.Uint32x4
}

func exactWeights16() exactWeights {
	return exactWeights{
		archsimd.LoadUint32x4(exactBits[:4]),
		archsimd.LoadUint32x4(exactBits[4:8]),
		archsimd.LoadUint32x4(exactBits[8:12]),
		archsimd.LoadUint32x4(exactBits[12:]),
	}
}

// Each true lane contributes one distinct bit. The lanes have no bits in
// common, so their sum is the selection for 16 consecutive rows.
func (w exactWeights) mask(a, b, c, d archsimd.Mask32x4) uint64 {
	ab := w.a.Masked(a).Or(w.b.Masked(b))
	cd := w.c.Masked(c).Or(w.d.Masked(d))
	return uint64(ab.Or(cd).ReduceSum())
}

// x and y contain the same number of rows, in groups of 16 up to 64.
func exactColumnsLT32[T exactOrdered](x, y []T) uint64 {
	weights := exactWeights16()
	var word uint64
	for i := 0; i < len(x); i += 16 {
		l := (*[16]int32)(util.UnsafePointer((*[16]T)(x[i:])))
		r := (*[16]int32)(util.UnsafePointer((*[16]T)(y[i:])))
		mask := weights.mask(
			archsimd.LoadInt32x4(l[:4]).Less(archsimd.LoadInt32x4(r[:4])),
			archsimd.LoadInt32x4(l[4:8]).Less(archsimd.LoadInt32x4(r[4:8])),
			archsimd.LoadInt32x4(l[8:12]).Less(archsimd.LoadInt32x4(r[8:12])),
			archsimd.LoadInt32x4(l[12:]).Less(archsimd.LoadInt32x4(r[12:])),
		)
		word |= mask << (uint(i) & 63)
	}
	return word
}

func exactRange32[T exactOrdered](rows *[64]T, lo, span uint32) uint64 {
	x := (*[64]uint32)(util.UnsafePointer(rows))
	start, width := archsimd.BroadcastUint32x4(lo), archsimd.BroadcastUint32x4(span)
	weights := exactWeights16()
	var word uint64
	for i := 0; i < 64; i += 16 {
		r := (*[16]uint32)(x[i : i+16])
		mask := weights.mask(
			archsimd.LoadUint32x4(r[:4]).Sub(start).LessEqual(width),
			archsimd.LoadUint32x4(r[4:8]).Sub(start).LessEqual(width),
			archsimd.LoadUint32x4(r[8:12]).Sub(start).LessEqual(width),
			archsimd.LoadUint32x4(r[12:]).Sub(start).LessEqual(width),
		)
		word |= mask << (uint(i) & 63)
	}
	return word
}

// Process complete small-dictionary words and return the aligned suffix.
func andExactDictPrefix(words []uint64, codes []uint8, pass *[256]uint8, entries int) ([]uint64, []uint8) {
	if entries > 16 || len(codes) < 64 {
		return words, codes
	}
	full := len(codes) / 64
	andExactDict16(words[:full], codes[:full*64], pass)
	return words[full:], codes[full*64:]
}

// andExactDict16 filters full words of a small dictionary. Out-of-range
// codes (including NULL) select zero. Shift each 0/1 answer into its bit
// position in a byte, then zip the two halves into the low and high bytes
// of eight uint16 lanes. Summing them collects 16 bits without carries.
func andExactDict16(words []uint64, codes []uint8, pass *[256]uint8) {
	table := archsimd.LoadUint8x16(pass[:16])
	shifts := archsimd.LoadInt8x16([]int8{0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6, 7})
	for w, word := range words {
		if word == 0 {
			continue
		}
		chunk := (*[64]uint8)(codes[w*64 : w*64+64])
		var keep uint64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				keep |= uint64(pass[chunk[i]]) << (uint(i) & 63)
			}
		} else {
			for i := 0; i < 64; i += 16 {
				hits := table.LookupOrZero(archsimd.LoadUint8x16(chunk[i : i+16])).Shift(shifts)
				pairs := hits.InterleaveLo(hits.ConcatShiftBytesRight(hits, 8))
				keep |= uint64(pairs.ReshapeToUint16s().ReduceSum()) << (uint(i) & 63)
			}
		}
		words[w] = word & keep
	}
}
