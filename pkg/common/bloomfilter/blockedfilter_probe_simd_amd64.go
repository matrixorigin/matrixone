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

// blockedFilterAddHashes is blockedFilterAdd for keys already hashed.
func blockedFilterAddHashes(blocks [][8]uint32, hashes []uint64) {
	if !blockedFilterAVX2 {
		blockedFilterAddHashesScalar(blocks, hashes)
		return
	}
	mask := uint64(len(blocks) - 1)
	salt := archsimd.LoadUint32x8Array(&blockedFilterSalt)
	one := archsimd.BroadcastUint32x8(1)
	for _, h := range hashes {
		b := &blocks[(h>>32)&mask]
		bit := one.ShiftLeft(archsimd.BroadcastUint32x8(uint32(h)).Mul(salt).ShiftAllRight(27))
		archsimd.LoadUint32x8Array(b).Or(bit).StoreArray(b)
	}
}

// blockedFilterTestHashes checks a key's eight words as one AVX2 vector,
// when the CPU has AVX2, and falls back to the scalar loop otherwise.
func blockedFilterTestHashes(blocks [][8]uint32, hashes []uint64, found []uint8) {
	if !blockedFilterAVX2 {
		blockedFilterTestHashesScalar(blocks, hashes, found)
		return
	}
	mask := uint64(len(blocks) - 1)
	found = found[:len(hashes)]
	salt := archsimd.LoadUint32x8Array(&blockedFilterSalt)
	one := archsimd.BroadcastUint32x8(1)
	for i, h := range hashes {
		found[i] = blockedFilterTestBlockAVX2(&blocks[(h>>32)&mask], uint32(h), salt, one)
	}
}

// blockedFilterTestKeys hashes and checks each key in one pass.
func blockedFilterTestKeys[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	if !blockedFilterAVX2 {
		blockedFilterTestKeysScalar(blocks, keys, result)
		return
	}
	mask := uint64(len(blocks) - 1)
	result = result[:len(keys)]
	salt := archsimd.LoadUint32x8Array(&blockedFilterSalt)
	one := archsimd.BroadcastUint32x8(1)
	for i, k := range keys {
		h := blockedFilterHash(uint64(int64(k)))
		result[i] = blockedFilterTestBlockAVX2(&blocks[(h>>32)&mask], uint32(h), salt, one)
	}
}

func blockedFilterTestBlockAVX2(b *[8]uint32, h32 uint32, salt, one archsimd.Uint32x8) uint8 {
	bit := one.ShiftLeft(archsimd.BroadcastUint32x8(h32).Mul(salt).ShiftAllRight(27))
	if bit.AndNot(archsimd.LoadUint32x8Array(b)).IsZero() {
		return 1
	}
	return 0
}
