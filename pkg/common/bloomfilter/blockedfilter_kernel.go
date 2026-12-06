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

// The split-block filter kernels. This file and the blockedfilter_simd_* and
// blockedfilter_nosimd files use only the standard library.
//
// The bitmap is an array of 256-bit blocks of eight 32-bit words. A key's
// hash selects one block and sets one bit in each of its words, so a test
// reads a single 32-byte block, in one cache line.
//
// Keys are hashed by value after widening to 64 bits, sign-extending 1, 2 and
// 4 byte keys, so build and probe must use the same key type.
//
// The block count is a power of two and a key's block is the low bits of the
// high half of its hash, so OR-ing blocks i + j*n into block i gives exactly
// the filter that would have been built with n blocks (foldBlocks).

// The salts are odd multipliers that pick a bit in each word, as in
// Parquet's split-block filter. Word j of a key's block gets bit
// (uint32(hash) * salt j) >> 27.
const (
	salt0 = 0x47b6137b
	salt1 = 0x44974d91
	salt2 = 0x8824ad5b
	salt3 = 0xa2b7289d
	salt4 = 0x705495c7
	salt5 = 0x2df1424b
	salt6 = 0x9efc4947
	salt7 = 0x5c6bfb31
)

// blockSalt is the salts as the SIMD kernels load them.
var blockSalt = [8]uint32{salt0, salt1, salt2, salt3, salt4, salt5, salt6, salt7}

// blockKey is a key as the filter reads it: unsigned keys are read as the
// signed type of their width.
type blockKey interface {
	~int8 | ~int16 | ~int32 | ~int64
}

// blockHash is murmur3's 64-bit finalizer: a bijection that spreads dense
// integer keys.
func blockHash(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

// blockOf returns the block a hash selects among mask+1 blocks.
func blockOf(words []uint32, mask, h uint64) *[8]uint32 {
	return (*[8]uint32)(words[((h>>32)&mask)*8:])
}

func isNullRow(nulls []uint64, i int) bool {
	w := i >> 6
	return w < len(nulls) && nulls[w]>>(i&63)&1 != 0
}

func addKeysScalar[T blockKey](words []uint32, mask uint64, keys []T, nulls []uint64) {
	for i, k := range keys {
		if nulls != nil && isNullRow(nulls, i) {
			continue
		}
		h := blockHash(uint64(int64(k)))
		b, hl := blockOf(words, mask, h), uint32(h)
		b[0] |= 1 << ((hl * salt0) >> 27)
		b[1] |= 1 << ((hl * salt1) >> 27)
		b[2] |= 1 << ((hl * salt2) >> 27)
		b[3] |= 1 << ((hl * salt3) >> 27)
		b[4] |= 1 << ((hl * salt4) >> 27)
		b[5] |= 1 << ((hl * salt5) >> 27)
		b[6] |= 1 << ((hl * salt6) >> 27)
		b[7] |= 1 << ((hl * salt7) >> 27)
	}
}

func containsScalar(words []uint32, mask, key uint64) uint8 {
	h := blockHash(key)
	b, hl := blockOf(words, mask, h), uint32(h)
	missing := ^b[0]&(1<<((hl*salt0)>>27)) |
		^b[1]&(1<<((hl*salt1)>>27)) |
		^b[2]&(1<<((hl*salt2)>>27)) |
		^b[3]&(1<<((hl*salt3)>>27)) |
		^b[4]&(1<<((hl*salt4)>>27)) |
		^b[5]&(1<<((hl*salt5)>>27)) |
		^b[6]&(1<<((hl*salt6)>>27)) |
		^b[7]&(1<<((hl*salt7)>>27))
	if missing == 0 {
		return 1
	}
	return 0
}

// testKeysScalar writes 1 to result[i] if keys[i] may have been added and 0
// if it was not. With reuse, a key equal to the previous one takes its
// answer instead of reading the filter again (see blockReuseBytes).
func testKeysScalar[T blockKey](words []uint32, mask uint64, keys []T, result []uint8, reuse bool) {
	result = result[:len(keys)]
	if !reuse {
		for i, k := range keys {
			result[i] = containsScalar(words, mask, uint64(int64(k)))
		}
		return
	}
	prev := keys[0]
	found := containsScalar(words, mask, uint64(int64(prev)))
	result[0] = found
	for i := 1; i < len(keys); i++ {
		if k := keys[i]; k != prev {
			prev = k
			found = containsScalar(words, mask, uint64(int64(k)))
		}
		result[i] = found
	}
}

// foldBlocks ORs every group of n blocks onto the first n, n a power of two
// no larger than the block count of words.
func foldBlocks(words []uint32, n uint64) {
	first := words[:n*8]
	for from := n * 8; from < uint64(len(words)); from += n * 8 {
		for i, w := range words[from : from+n*8] {
			first[i] |= w
		}
	}
}
