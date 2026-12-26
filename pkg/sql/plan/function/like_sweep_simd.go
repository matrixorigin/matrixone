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

//go:build (amd64 || arm64) && go1.27 && goexperiment.simd

package function

import "simd/archsimd"

// skipClean returns the first 16 starts from i on, in steps of 16, that hold a
// candidate of the segment or a non-ASCII byte, or the start from which area
// has no 16 starts left.
func skipClean(area []byte, i int, s *asciiSegment) int {
	if !likeSweepSIMD {
		return i
	}
	last := len(s.needle) - 1
	mid := len(s.needle) / 2
	firstMask, first := archsimd.BroadcastUint8x16(s.mask[0]), archsimd.BroadcastUint8x16(s.needle[0])
	midMask, middle := archsimd.BroadcastUint8x16(s.mask[mid]), archsimd.BroadcastUint8x16(s.needle[mid])
	lastMask, end := archsimd.BroadcastUint8x16(s.mask[last]), archsimd.BroadcastUint8x16(s.needle[last])
	for ; i+last+16 <= len(area); i += 16 {
		x := archsimd.LoadUint8x16(area[i:]).Or(firstMask).Xor(first)
		x = x.Or(archsimd.LoadUint8x16(area[i+last:]).Or(lastMask).Xor(end))
		x = x.Or(archsimd.LoadUint8x16(area[i+mid:]).Or(midMask).Xor(middle))
		// The segment is ASCII, so a byte of x is 0 for a candidate and negative
		// for a non-ASCII byte.
		if !allPositive(x.BitsToInt8()) {
			break
		}
	}
	return i
}
