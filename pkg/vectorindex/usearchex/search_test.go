// Copyright 2021 Matrix Origin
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

package usearchex

import (
	"context"
	"encoding/binary"
	"math"
	"math/rand"
	"sort"
	"testing"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/require"
	usearch "github.com/unum-cloud/usearch/golang"
)

// Test constants
const (
	defaultTestDimensions = 128
	distanceTolerance     = 1e-2
	bufferSize            = 1024 * 1024
)

// Helper functions to reduce code duplication

func createTestIndex(t *testing.T, dimensions uint, quantization usearch.Quantization) *usearch.Index {
	conf := usearch.DefaultConfig(dimensions)
	conf.Quantization = quantization
	index, err := usearch.NewIndex(conf)
	if err != nil {
		t.Fatalf("Failed to create test index: %v", err)
	}
	return index
}

func generateTestVector(dimensions uint) []float32 {
	vector := make([]float32, dimensions)
	for i := uint(0); i < dimensions; i++ {
		vector[i] = float32(i) + 0.1
	}
	return vector
}

// buildMembership builds the C membership of a set of int64 keys (the doc_id PK type
// usearch keys map to), as hnsw does: a dense cbitmap, else a sorted64.
func buildMembership(t *testing.T, mp *mpool.MPool, keys []int64) docfilter.MembershipFilter {
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	for _, k := range keys {
		require.NoError(t, vector.AppendFixed(v, k, false, mp))
	}
	f, err := docfilter.NewForC(v, nil)
	require.NoError(t, err)
	return f
}

// buildPagedMembership builds the paged bitmap membership of keys, as the hash build
// does for a key span too wide for a cbitmap.
func buildPagedMembership(t *testing.T, mp *mpool.MPool, keys []int64) docfilter.MembershipFilter {
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
	p, err := docfilter.NewPagedBitmap(nil)
	require.NoError(t, err)
	defer p.Free()
	require.NoError(t, p.Add(v))
	f, _, err := p.Build(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, docfilter.TagPagedBitmap, f.(docfilter.CFilter).CKind())
	return f
}

// buildBloomMembership builds a CBloomFilter-backed MembershipFilter (the
// approximate, non-integer-PK path).
func buildBloomMembership(t *testing.T, mp *mpool.MPool, keys []uint64) docfilter.MembershipFilter {
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	for _, k := range keys {
		b := make([]byte, 8)
		binary.LittleEndian.PutUint64(b, k)
		require.NoError(t, vector.AppendBytes(v, b, false, mp))
	}
	// A fixed seed and a wide filter keep a key that was not added from testing present.
	bf := bloomfilter.NewCBloomFilterWithSeed(1<<16, 3, 0x9e3779b97f4a7c15)
	defer bf.Free()
	bf.AddVector(v)
	payload, err := bf.MarshalWithPrefix(docfilter.TagBloom)
	require.NoError(t, err)
	f, err := docfilter.New(payload)
	require.NoError(t, err)
	return f
}

func TestFilteredSearchMembership(t *testing.T) {
	mp := mpool.MustNewZero()
	index := createTestIndex(t, defaultTestDimensions, usearch.F32)
	defer func() {
		if err := index.Destroy(); err != nil {
			t.Errorf("Failed to destroy index: %v", err)
		}
	}()

	if err := index.Reserve(1); err != nil {
		t.Fatalf("Failed to reserve capacity: %v", err)
	}

	vec := generateTestVector(defaultTestDimensions)
	vec[0] = 42.0
	vec[1] = 24.0
	foundkey := uint64(100)
	require.NoError(t, index.Add(foundkey, vec))

	limit := uint(10)

	// cbitmap (dense, bounded id range): filter includes the key.
	f := buildMembership(t, mp, []int64{100, 101, 102})
	require.True(t, f.Exact())
	keys, distances, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), limit, f, false)
	require.NoError(t, err)
	_ = distances
	require.Equal(t, 1, len(keys))
	require.Equal(t, foundkey, keys[0])
	f.Free()

	// cbitmap: filter excludes the key.
	f2 := buildMembership(t, mp, []int64{997, 998, 999})
	keys2, _, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), limit, f2, false)
	require.NoError(t, err)
	require.NotContains(t, keys2, foundkey)
	f2.Free()

	// sorted64 (keys far apart): includes the key.
	f3 := buildMembership(t, mp, []int64{100, 100 + 1<<32, 100 + 2<<32})
	require.Equal(t, docfilter.TagSorted64, f3.(docfilter.CFilter).CKind())
	keys3, _, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), limit, f3, false)
	require.NoError(t, err)
	require.Contains(t, keys3, foundkey)
	f3.Free()

	// moderately sparse keys, too wide for a cbitmap: a sorted64 that includes the key.
	sparse := []int64{100}
	for i := int64(1); i < 2000; i++ {
		sparse = append(sparse, 100+i*100)
	}
	f4 := buildMembership(t, mp, sparse)
	require.Equal(t, docfilter.TagSorted64, f4.(docfilter.CFilter).CKind())
	keys4, _, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), limit, f4, false)
	require.NoError(t, err)
	require.Contains(t, keys4, foundkey)
	f4.Free()
}

// A C bloom filter (approximate, for non-integer keys) is a C membership: the search
// keeps the keys it admits.
func TestFilteredSearchMembershipBloom(t *testing.T) {
	mp := mpool.MustNewZero()
	index := createTestIndex(t, defaultTestDimensions, usearch.F32)
	defer func() {
		if err := index.Destroy(); err != nil {
			t.Errorf("Failed to destroy index: %v", err)
		}
	}()
	require.NoError(t, index.Reserve(1))
	vec := generateTestVector(defaultTestDimensions)
	vec[0] = 42.0
	vec[1] = 24.0
	foundkey := uint64(100)
	require.NoError(t, index.Add(foundkey, vec))

	f := buildBloomMembership(t, mp, []uint64{foundkey})
	require.False(t, f.Exact())
	keys, _, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), 10, f, false)
	require.NoError(t, err)
	require.Contains(t, keys, foundkey)
	f.Free()

	f2 := buildBloomMembership(t, mp, []uint64{999})
	keys2, _, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), 10, f2, false)
	require.NoError(t, err)
	require.NotContains(t, keys2, foundkey)
	f2.Free()
}

// A Go-owned sorted64 is not a C membership: an error, never searched without it.
func TestFilteredSearchMembershipRejectsGoSorted64(t *testing.T) {
	mp := mpool.MustNewZero()
	index := createTestIndex(t, defaultTestDimensions, usearch.F32)
	defer func() {
		if err := index.Destroy(); err != nil {
			t.Errorf("Failed to destroy index: %v", err)
		}
	}()
	require.NoError(t, index.Reserve(1))
	vec := generateTestVector(defaultTestDimensions)
	require.NoError(t, index.Add(uint64(100), vec))

	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendFixed(v, int64(100), false, mp))
	require.NoError(t, vector.AppendFixed(v, int64(1)<<40, false, mp))
	payload, err := docfilter.BuildSorted64Bytes(v)
	require.NoError(t, err)
	goSorted64, err := docfilter.NewSorted64Filter(payload)
	require.NoError(t, err)
	_, _, err = FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), 10, goSorted64, false)
	require.ErrorContains(t, err, "is not built in native memory")
	goSorted64.Free()
}

func TestFilteredSearchMembershipEdges(t *testing.T) {
	mp := mpool.MustNewZero()
	index := createTestIndex(t, defaultTestDimensions, usearch.F32)
	defer func() {
		if err := index.Destroy(); err != nil {
			t.Errorf("Failed to destroy index: %v", err)
		}
	}()

	if err := index.Reserve(1); err != nil {
		t.Fatalf("Failed to reserve capacity: %v", err)
	}

	vec := generateTestVector(defaultTestDimensions)
	foundkey := uint64(100)
	require.NoError(t, index.Add(foundkey, vec))

	// Case 1: nil query pointer.
	_, _, err := FilteredSearchUnsafeWithMembership(index, nil, 10, nil, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "query pointer cannot be nil")

	// Case 2: zero limit.
	keys, distances, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), 0, nil, false)
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, distances)

	// Case 3: nil filter acts as a normal (unfiltered) search.
	keys, _, err = FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), 10, nil, false)
	require.NoError(t, err)
	require.Contains(t, keys, foundkey)

	// Case 4: empty filter matches nothing.
	fe := buildMembership(t, mp, []int64{})
	keys, _, err = FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&vec[0]), 10, fe, false)
	require.NoError(t, err)
	require.Empty(t, keys)
	fe.Free()
}

// An exact membership search returns the nearest members by brute force, even on a
// graph too sparse for the approximate search to find them.
func TestFilteredSearchMembershipExact(t *testing.T) {
	const dimensions = 32
	const count = 2000
	const limit = 10
	mp := mpool.MustNewZero()

	conf := usearch.DefaultConfig(dimensions)
	conf.Metric = usearch.L2sq
	conf.Connectivity = 2
	conf.ExpansionAdd = 4
	index, err := usearch.NewIndex(conf)
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Destroy()) }()
	require.NoError(t, index.Reserve(count))

	vectors := make([][]float32, count)
	state := uint32(1)
	for i := range vectors {
		vectors[i] = make([]float32, dimensions)
		for d := range vectors[i] {
			state = state*1664525 + 1013904223
			vectors[i][d] = float32(state>>8) / float32(1<<24)
		}
		require.NoError(t, index.Add(usearch.Key(i), vectors[i]))
	}

	for _, members := range [][]int64{
		stride(0, count, 7),           // cbitmap
		{3, 3 + 1<<32, 1500, 2 << 32}, // sorted64
		sparseKeys(count),             // sorted64, many keys
	} {
		f := buildMembership(t, mp, members)
		for q := 0; q < count; q += 199 {
			query := vectors[q]
			keys, distances, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&query[0]), limit, f, true)
			require.NoError(t, err)

			var truth []float32
			for _, m := range members {
				if m >= 0 && m < count {
					d, err := usearch.Distance(query, vectors[m], dimensions, usearch.L2sq)
					require.NoError(t, err)
					truth = append(truth, d)
				}
			}
			sort.Slice(truth, func(a, b int) bool { return truth[a] < truth[b] })
			require.Equal(t, min(limit, len(truth)), len(keys))
			for j, key := range keys {
				require.Contains(t, members, int64(key))
				require.InDelta(t, truth[j], distances[j], distanceTolerance)
			}
		}
		f.Free()
	}
}

func stride(from, to, step int64) []int64 {
	var keys []int64
	for k := from; k < to; k += step {
		keys = append(keys, k)
	}
	return keys
}

// sparseKeys returns keys spread too thinly over [0, count*100) for a cbitmap.
func sparseKeys(count int64) []int64 {
	var keys []int64
	for k := int64(0); k < count*100; k += 100 {
		keys = append(keys, k)
	}
	return keys
}

// storageVector returns a random vector of dims scalars in the storage kind q, with
// finite non-zero values.
func storageVector(rnd *rand.Rand, q usearch.Quantization, dims int) []byte {
	var out []byte
	for i := 0; i < dims; i++ {
		switch q {
		case usearch.F64:
			out = binary.LittleEndian.AppendUint64(out, math.Float64bits(rnd.Float64()*2-1))
		case usearch.F32:
			out = binary.LittleEndian.AppendUint32(out, math.Float32bits(rnd.Float32()*2-1))
		case usearch.F16:
			h := uint16(rnd.Intn(2))<<15 | uint16(10+rnd.Intn(6))<<10 | uint16(rnd.Intn(1<<10))
			out = binary.LittleEndian.AppendUint16(out, h)
		case usearch.BF16:
			h := uint16(rnd.Intn(2))<<15 | uint16(120+rnd.Intn(8))<<7 | uint16(rnd.Intn(1<<7))
			out = binary.LittleEndian.AppendUint16(out, h)
		case usearch.I8:
			out = append(out, byte(int8(rnd.Intn(255)-127)))
		case usearch.U8:
			out = append(out, byte(1+rnd.Intn(255)))
		}
	}
	return out
}

// requireSameExact checks that an exact search over the membership keys returns what
// the exact scan of every indexed key returns: the same count and bit-identical
// distances, each key at its own distance, the same keys below the last distance, and
// equal distances ordered by ascending key.
func requireSameExact(t *testing.T, keys, scanKeys []usearch.Key, dists, scanDists []float32, all map[usearch.Key]float32) {
	require.Equal(t, len(scanKeys), len(keys))
	seen := map[usearch.Key]bool{}
	for i, k := range keys {
		require.Equal(t, math.Float32bits(scanDists[i]), math.Float32bits(dists[i]), "position %d", i)
		d, ok := all[k]
		require.True(t, ok, "key %d is not a live member", k)
		require.Equal(t, math.Float32bits(d), math.Float32bits(dists[i]), "key %d", k)
		require.False(t, seen[k], "key %d repeated", k)
		seen[k] = true
		if i > 0 && dists[i] == dists[i-1] {
			require.Less(t, keys[i-1], k)
		}
	}
	if len(keys) == 0 {
		return
	}
	last := dists[len(dists)-1]
	for i, k := range scanKeys {
		if scanDists[i] < last {
			require.True(t, seen[k], "key %d below the last distance is missing", k)
		}
	}
}

// An exact search with a cbitmap or sorted64 membership measures the members
// the index holds and equals the exact scan of every indexed key, for every scalar kind
// and metric, with absent, removed, re-added and free-slot keys in the membership.
func TestExactSearchByKeysMatchesScan(t *testing.T) {
	const dims = 24
	const count = 600
	mp := mpool.MustNewZero()
	rnd := rand.New(rand.NewSource(7))

	var sparseKeys []int64
	for i := int64(0); i < count; i += 7 {
		sparseKeys = append(sparseKeys, i*3)
	}
	for j := int64(0); j < 2000; j++ {
		sparseKeys = append(sparseKeys, 1<<20+j*100)
	}
	paged := stride(0, count*3+100, 2)
	for j := int64(0); j < 10000; j++ {
		paged = append(paged, 1<<40+j)
	}
	memberships := []struct {
		name string
		keys []int64
		kind byte
	}{
		{"paged bitmap", paged, docfilter.TagPagedBitmap},
		{"cbitmap", stride(0, count*3+100, 2), docfilter.TagCbitmap},
		{"sparse", sparseKeys, docfilter.TagSorted64},
		{"sorted64", []int64{-1, 0, 3, 30, 33, 597 * 3, 1 << 40, 2 << 40}, docfilter.TagSorted64},
		{"absent only", []int64{1, 2, 4, 5}, docfilter.TagCbitmap},
		{"empty", nil, 0},
	}

	for _, q := range []usearch.Quantization{usearch.F64, usearch.F32, usearch.F16, usearch.BF16, usearch.I8, usearch.U8} {
		for _, m := range []usearch.Metric{usearch.L2sq, usearch.Cosine, usearch.InnerProduct} {
			t.Run(q.String()+"/"+m.String(), func(t *testing.T) {
				conf := usearch.DefaultConfig(dims)
				conf.Quantization = q
				conf.Metric = m
				index, err := usearch.NewIndex(conf)
				require.NoError(t, err)
				defer func() { require.NoError(t, index.Destroy()) }()
				require.NoError(t, index.Reserve(count))
				for i := 0; i < count; i++ {
					v := storageVector(rnd, q, dims)
					require.NoError(t, index.AddUnsafe(usearch.Key(i*3), unsafe.Pointer(&v[0])))
				}
				for i := 0; i < count; i += 10 {
					require.NoError(t, index.Remove(usearch.Key(i*3)))
				}
				readded := storageVector(rnd, q, dims)
				require.NoError(t, index.AddUnsafe(usearch.Key(30), unsafe.Pointer(&readded[0])))

				for _, ms := range memberships {
					var f docfilter.MembershipFilter
					if ms.kind == docfilter.TagPagedBitmap {
						f = buildPagedMembership(t, mp, ms.keys)
					} else {
						f = buildMembership(t, mp, ms.keys)
					}
					cm, err := docfilter.CExactMembershipOf(f)
					require.NoError(t, err)
					if ms.kind != 0 {
						require.Equal(t, ms.kind, cm.Kind, ms.name)
					}
					require.True(t, byKeys(cm, conf))
					for _, limit := range []uint{1, 7, 64, 5000} {
						query := storageVector(rnd, q, dims)
						qp := unsafe.Pointer(&query[0])
						keys, dists, err := FilteredSearchUnsafeWithMembership(index, qp, limit, f, true)
						require.NoError(t, err)
						scanKeys, scanDists, err := filteredSearch(index, qp, limit, f, true, false)
						require.NoError(t, err)
						allKeys, allDists, err := filteredSearch(index, qp, count, f, true, false)
						require.NoError(t, err)
						all := make(map[usearch.Key]float32, len(allKeys))
						for i, k := range allKeys {
							all[k] = allDists[i]
						}
						requireSameExact(t, keys, scanKeys, dists, scanDists, all)
						if ms.name == "absent only" || ms.name == "empty" {
							require.Empty(t, keys)
						}
						if ms.name == "sorted64" {
							require.NotContains(t, keys, usearch.Key(0), "removed key")
							require.NotContains(t, keys, usearch.Key(math.MaxUint64), "free-slot key")
						}
					}
					f.Free()
				}
			})
		}
	}
}

// A bloom membership, a multi-vector index and a scalar kind usearch_get does not read
// keep the exact scan of every indexed key.
func TestExactSearchByKeysFallsBack(t *testing.T) {
	mp := mpool.MustNewZero()
	exactMembership := buildMembership(t, mp, []int64{1, 2, 3})
	defer exactMembership.Free()
	cm, err := docfilter.CExactMembershipOf(exactMembership)
	require.NoError(t, err)

	conf := usearch.DefaultConfig(8)
	require.True(t, byKeys(cm, conf))
	require.False(t, byKeys(docfilter.CMembership{}, conf))
	multi := conf
	multi.Multi = true
	require.False(t, byKeys(cm, multi))
	b1 := conf
	b1.Quantization = usearch.B1
	require.False(t, byKeys(cm, b1))

	bloom := buildBloomMembership(t, mp, []uint64{1, 2, 3})
	defer bloom.Free()
	bm, err := docfilter.CMembershipOf(bloom)
	require.NoError(t, err)
	require.False(t, byKeys(bm, conf))

	const dims = 8
	index := createTestIndex(t, dims, usearch.F32)
	defer func() { require.NoError(t, index.Destroy()) }()
	require.NoError(t, index.Reserve(100))
	rnd := rand.New(rand.NewSource(3))
	for i := 0; i < 100; i++ {
		v := storageVector(rnd, usearch.F32, dims)
		require.NoError(t, index.AddUnsafe(usearch.Key(i), unsafe.Pointer(&v[0])))
	}
	query := storageVector(rnd, usearch.F32, dims)
	keys, dists, err := FilteredSearchUnsafeWithMembership(index, unsafe.Pointer(&query[0]), 10, bloom, true)
	require.NoError(t, err)
	scanKeys, scanDists, err := filteredSearch(index, unsafe.Pointer(&query[0]), 10, bloom, true, false)
	require.NoError(t, err)
	require.Equal(t, scanKeys, keys)
	require.Equal(t, scanDists, dists)
}

func TestGetVector(t *testing.T) {
	idx := createTestIndex(t, 2, usearch.F64)
	defer func() { require.NoError(t, idx.Destroy()) }()
	require.NoError(t, idx.Reserve(1))
	require.NoError(t, idx.Add(7, []float32{1, -2}))
	out := make([]float64, 2)
	require.NoError(t, GetVector(idx, 7, out))
	require.Equal(t, []float64{1, -2}, out)
	require.ErrorContains(t, GetVector(idx, 7, make([]float32, 2)), "dimension")
	require.ErrorContains(t, GetVector(idx, 7, out[:1]), "dimension")
	require.ErrorContains(t, GetVector(idx, 8, out), "not found")
	require.Error(t, GetVector(nil, 7, out))
}

func TestFilteredSearch64L2Scan(t *testing.T) {
	cfg := usearch.DefaultConfig(2)
	cfg.Quantization, cfg.Metric = usearch.F64, usearch.L2sq
	idx, err := usearch.NewIndex(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, idx.Destroy()) }()
	require.NoError(t, idx.Reserve(4))
	for i, x := range []float64{1, math.Nextafter(1, 2), 3, 1e200} {
		v := []float64{x, 0}
		require.NoError(t, idx.AddUnsafe(usearch.Key(i+1), unsafe.Pointer(&v[0])))
	}

	// A nil membership with exact=true forces a scan instead of by-keys.
	q := []float64{0, 0}
	ptr := unsafe.Pointer(&q[0])
	keys, _, err := FilteredSearch64(idx, ptr, 1, nil, true)
	require.NoError(t, err)
	require.Equal(t, []usearch.Key{1}, keys)
	// A non-finite score is an error only if the row survives the cutoff.
	keys, _, err = FilteredSearch64(idx, ptr, 3, nil, true)
	require.NoError(t, err)
	require.Equal(t, []usearch.Key{1, 2, 3}, keys)
	_, _, err = FilteredSearch64(idx, ptr, 4, nil, true)
	require.Error(t, err)
}

func TestFilteredSearch64L2Budget(t *testing.T) {
	cfg := usearch.DefaultConfig(2)
	cfg.Quantization, cfg.Metric, cfg.ExpansionSearch = usearch.F64, usearch.L2sq, 8
	idx, err := usearch.NewIndex(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, idx.Destroy()) }()
	const n = 64
	require.NoError(t, idx.Reserve(n))
	members := make([]int64, n)
	for i := range members {
		members[i] = int64(i + 1)
		v := []float64{1, 0}
		require.NoError(t, idx.AddUnsafe(usearch.Key(i+1), unsafe.Pointer(&v[0])))
	}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	f := buildMembership(t, mp, members)
	defer f.Free()
	q := []float64{0, 0}
	for _, filter := range []docfilter.MembershipFilter{nil, f} {
		for _, exact := range []bool{false, true} {
			keys, scores, err := FilteredSearch64(idx, unsafe.Pointer(&q[0]), 1, filter, exact)
			require.NoError(t, err)
			require.Len(t, keys, 1)
			require.Equal(t, []float64{1}, scores)
		}
	}
}

// Check the native score before Go readback can mask a different reduction.
// Exercise block boundaries, multiple accumulations and scalar tails.
func TestFilteredSearch64L2MatchesSQL(t *testing.T) {
	rng := rand.New(rand.NewSource(17))
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	f := buildMembership(t, mp, []int64{1})
	defer f.Free()
	for _, n := range []int{1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 79, 768, 769} {
		checkL2MatchesSQL(t, rng, f, n)
	}
}

func checkL2MatchesSQL(t *testing.T, rng *rand.Rand, f docfilter.MembershipFilter, n int) {
	t.Helper()
	cfg := usearch.DefaultConfig(uint(n))
	cfg.Quantization, cfg.Metric = usearch.F64, usearch.L2sq
	idx, err := usearch.NewIndex(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, idx.Destroy()) }()
	require.NoError(t, idx.Reserve(1))
	v, q := make([]float64, n), make([]float64, n)
	for i := range v {
		v[i] = rng.NormFloat64()
	}
	require.NoError(t, idx.AddUnsafe(1, unsafe.Pointer(&v[0])))
	for range 16 {
		for i := range q {
			q[i] = rng.NormFloat64()
		}
		want, err := metric.L2DistanceSq(q, v)
		require.NoError(t, err)
		for _, filter := range []docfilter.MembershipFilter{nil, f} {
			_, got, err := FilteredSearch64(idx, unsafe.Pointer(&q[0]), 1, filter, true)
			require.NoError(t, err)
			require.Equal(t, []float64{want}, got, "dimension %d", n)
		}
	}
}

// The two squared distances reverse order when amd64 fuses the second
// square of each pair. A Go rescore cannot recover a discarded winner.
func TestFilteredSearch64L2FusedCutoff(t *testing.T) {
	for _, vectors := range [][][]float64{{
		{0.08544456782884936, 0.27752924203497065, 0.5342467865054034, 0.7938873451269304, 0, 0, 0, 0},
		{0.5463350835092154, 0.21154159597669278, 0.444688030085919, 0.6775106534932991, 0, 0, 0, 0},
	}, {
		// Debug builds can fuse the tail but leave the first pair unfused.
		{0.3035983769307029, 0.9528001286364773, 0, 0, 0, 0, 0, 0},
		{0.12264681628418012, 0.992450410882075, 0, 0, 0, 0, 0, 0},
	}} {
		checkL2Cutoff(t, vectors)
	}
}

func checkL2Cutoff(t *testing.T, vectors [][]float64) {
	t.Helper()
	cfg := usearch.DefaultConfig(8)
	cfg.Quantization, cfg.Metric = usearch.F64, usearch.L2sq
	idx, err := usearch.NewIndex(cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, idx.Destroy()) }()
	require.NoError(t, idx.Reserve(2))
	q := make([]float64, 8)
	var scores [2]float64
	for i, v := range vectors {
		require.NoError(t, idx.AddUnsafe(usearch.Key(i+1), unsafe.Pointer(&v[0])))
		scores[i], err = metric.L2DistanceSq(q, v)
		require.NoError(t, err)
	}
	best := 0
	if scores[1] < scores[0] {
		best = 1
	}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	f := buildMembership(t, mp, []int64{1, 2})
	defer f.Free()
	for _, filter := range []docfilter.MembershipFilter{f, nil} {
		for _, exact := range []bool{true, false} {
			keys, got, err := FilteredSearch64(idx, unsafe.Pointer(&q[0]), 1, filter, exact)
			require.NoError(t, err)
			// Only exact membership promises key order for ties.
			if scores[0] != scores[1] || (filter != nil && exact) {
				require.Equal(t, []usearch.Key{usearch.Key(best + 1)}, keys)
			}
			require.Equal(t, []float64{scores[best]}, got)
		}
	}
}
