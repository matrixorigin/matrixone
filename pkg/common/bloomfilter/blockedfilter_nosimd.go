//go:build !((amd64 || arm64) && go1.27 && goexperiment.simd)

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

// Without the simd experiment the scalar kernels serve every call.
const blockSIMD = false

func addKeysSIMD[T blockKey](words []uint32, mask uint64, keys []T, nulls []uint64) {
	addKeysScalar(words, mask, keys, nulls)
}

func testKeysSIMD[T blockKey](words []uint32, mask uint64, keys []T, result []uint8, reuse bool) {
	testKeysScalar(words, mask, keys, result, reuse)
}
