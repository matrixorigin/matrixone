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

//go:build !((arm64 || amd64) && go1.27 && goexperiment.simd)

package bloomfilter

const blockedFilterMinRunBatch = 8

func blockedFilterAdd[T blockedFilterInt](blocks [][8]uint32, keys []T, nulls []uint64) {
	blockedFilterAddScalar(blocks, keys, nulls)
}

func blockedFilterAddHashes(blocks [][8]uint32, hashes []uint64) {
	blockedFilterAddHashesScalar(blocks, hashes)
}

func blockedFilterExpandRuns(run []uint16, found, out []uint8) {
	blockedFilterExpandRunsScalar(run, found, out)
}

func blockedFilterTestKeys[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	blockedFilterTestKeysScalar(blocks, keys, result)
}
