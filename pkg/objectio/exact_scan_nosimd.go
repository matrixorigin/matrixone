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

//go:build !(arm64 && go1.27 && goexperiment.simd)

package objectio

// The scalar loops in the callers handle all words in this build.
func exactSIMD32[T exactOrdered]() bool                { return false }
func exactColumnsLT32[T exactOrdered](x, y []T) uint64 { panic("exact scan SIMD disabled") }
func exactRange32[T exactOrdered](rows *[64]T, lo, span uint32) uint64 {
	panic("exact scan SIMD disabled")
}

// Leave all words for the scalar loop.
func andExactDictPrefix(words []uint64, codes []uint8, _ *[256]uint8, _ int) ([]uint64, []uint8) {
	return words, codes
}
