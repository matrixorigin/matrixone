// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package graphbench

import "hash/fnv"

// Digest summarizes a bag of rows independently of their order, so that a
// graph result and its baseline compare without holding either in memory.
// Equal bags have equal digests; the multiset sum keeps duplicates apart.
type Digest struct {
	Rows uint64
	Sum  uint64 // sum of row hashes modulo 2^64
	Xor  uint64 // xor of row hashes, a second independent check
}

func (d *Digest) Add(row string) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(row))
	v := h.Sum64()
	d.Rows++
	d.Sum += v
	d.Xor ^= v
}
