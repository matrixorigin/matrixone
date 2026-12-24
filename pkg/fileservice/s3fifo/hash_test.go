// Copyright 2022 Matrix Origin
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

package s3fifo

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// The columns of one file differ only in their numbers. They must still spread
// over the shards, whether the numbers are round or not.
func TestHashKeySpreadsKeysOfOneFile(t *testing.T) {
	const n = 1 << 16
	for name, key := range map[string]func(i int64) fscache.CacheKey{
		"round": func(i int64) fscache.CacheKey {
			return fscache.CacheKey{Path: "f", Offset: i << 16, Sz: 1 << 16, Representation: "r"}
		},
		"odd": func(i int64) fscache.CacheKey {
			return fscache.CacheKey{Path: "f", Offset: i * 21013, Sz: 20000 + i*37%3000, Representation: "r"}
		},
		"one size": func(i int64) fscache.CacheKey {
			return fscache.CacheKey{Path: "f", Offset: i * 4096, Sz: 4096}
		},
	} {
		t.Run(name, func(t *testing.T) {
			var index [IndexShards]int
			var policy [PolicyShards]int
			seen := make(map[uint64]struct{}, n)
			for i := range int64(n) {
				h := hashKey(key(i))
				seen[h] = struct{}{}
				index[h%IndexShards]++
				policy[(h/IndexShards)%PolicyShards]++
			}
			require.Len(t, seen, n)
			for _, got := range index {
				require.InDelta(t, n/IndexShards, got, n/IndexShards/2)
			}
			for _, got := range policy {
				require.InDelta(t, n/PolicyShards, got, n/PolicyShards/10)
			}
		})
	}
}

// Every field of the key counts.
func TestHashKeyUsesEveryField(t *testing.T) {
	base := fscache.CacheKey{Path: "f", Offset: 1, Sz: 2, Representation: "r"}
	for _, change := range []func(*fscache.CacheKey){
		func(k *fscache.CacheKey) { k.Path = "g" },
		func(k *fscache.CacheKey) { k.Offset = 2 },
		func(k *fscache.CacheKey) { k.Sz = 1 },
		func(k *fscache.CacheKey) { k.Representation = "" },
		func(k *fscache.CacheKey) { k.Path, k.Representation = "r", "f" },
		func(k *fscache.CacheKey) { k.Offset, k.Sz = 2, 1 },
	} {
		key := base
		change(&key)
		require.NotEqual(t, hashKey(base), hashKey(key), "%v", key)
	}
}
