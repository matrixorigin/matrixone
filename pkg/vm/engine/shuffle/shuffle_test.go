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

package shuffle

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	index2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func TestRangeShuffle(t *testing.T) {
	require.Equal(t, GetRangeShuffleIndexUnsignedMinMax(0, 1000000, 299999, 10), uint64(2))
	require.Equal(t, GetRangeShuffleIndexUnsignedMinMax(0, 1000000, 888, 10), uint64(0))
	require.Equal(t, GetRangeShuffleIndexUnsignedMinMax(0, 1000000, 100000000, 10), uint64(9))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 299999, 10), uint64(2))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 888, 10), uint64(0))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 100000000, 10), uint64(9))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, -2, 10), uint64(0))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 999000, 10), uint64(9))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 99999, 10), uint64(0))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 100000, 10), uint64(1))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 100001, 10), uint64(1))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 199999, 10), uint64(1))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 200000, 10), uint64(2))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 999999, 10), uint64(9))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 899999, 10), uint64(8))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 900000, 10), uint64(9))
	require.Equal(t, GetRangeShuffleIndexSignedMinMax(0, 1000000, 1000000, 10), uint64(9))
}

func TestStringToUint64(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer func() {
		v.Free(mp)
		mpool.DeleteMPool(mp)
	}()

	values := [][]byte{
		[]byte("abc"),
		[]byte("abcde"),
		[]byte("abcdeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"),
		[]byte("a"),
		{},
		[]byte("A"),
		[]byte("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
	}
	for _, value := range values {
		require.NoError(t, vector.AppendBytes(v, value, false, mp))
	}
	column := vector.MustFixedColNoTypeCheck[types.Varlena](v)
	prefixes := make([]uint64, len(values))
	for i := range column {
		prefixes[i] = column[i].PrefixUint64(v.GetArea())
		require.Equal(t, byteSliceToUint64(values[i]), prefixes[i], "value %q", values[i])
		if len(values[i]) <= types.VarlenaInlineSize {
			require.Equal(t, prefixes[i], column[i].InlinePrefixUint64())
		}
	}
	for i, value := range values {
		for j := i + 1; j < len(values); j++ {
			require.Equal(t, bytes.Compare(value, values[j]), cmp.Compare(prefixes[i], prefixes[j]),
				"comparing %q and %q", value, values[j])
		}
	}
}

func TestStableCharHashToRangeUsesCompleteKey(t *testing.T) {
	first := []byte("https://example.invalid/events/00000000.json")
	second := append([]byte(nil), first...)
	second[31] = '1'

	const bucketCount = uint64(1 << 32)
	require.Equal(t, hashtable.StableBytesHash(first)%bucketCount, StableCharHashToRange(first, bucketCount))
	require.Equal(t, StableCharHashToRange(first, bucketCount), StableCharHashToRange(first, bucketCount))
	require.NotEqual(t, StableCharHashToRange(first, bucketCount), StableCharHashToRange(second, bucketCount))
	require.Equal(t, uint64(0), StableCharHashToRange(nil, 16))
	require.Equal(t, hashtable.StableBytesHash([]byte{'x'})%16, StableCharHashToRange([]byte{'x'}, 16))
	require.Equal(t, StableCharHashToRange([]byte("duplicate"), 16),
		StableCharHashToRange([]byte("duplicate"), 16))
}

func TestSimpleCharHashToRangePreservesLegacyContract(t *testing.T) {
	first := []byte("https://example.invalid/events/00000000.json")
	second := append([]byte(nil), first...)
	second[31] = '1'

	require.Equal(t, SimpleCharHashToRange(first, 16), SimpleCharHashToRange(second, 16),
		"the rollout fallback must remain byte-for-byte compatible with old CNs")
	require.Equal(t, uint64(0), SimpleCharHashToRange(nil, 16))
	require.Equal(t, uint64('x')%16, SimpleCharHashToRange([]byte{'x'}, 16))
}

func TestStableCharHashToRangeDistribution(t *testing.T) {
	const keyCount = 16_384
	keySets := map[string]func(int) []byte{
		"pseudo-random": func(i int) []byte {
			key := make([]byte, 32)
			x := uint64(i) + 0x9e3779b97f4a7c15
			for offset := 0; offset < len(key); offset += 8 {
				x ^= x >> 12
				x ^= x << 25
				x ^= x >> 27
				binary.LittleEndian.PutUint64(key[offset:], x*0x2545f4914f6cdd1d)
			}
			return key
		},
		"common-prefix-sequential-suffix": func(i int) []byte {
			return []byte(fmt.Sprintf("https://example.invalid/events/partition/static/%08d.json", i))
		},
		"common-suffix": func(i int) []byte {
			return []byte(fmt.Sprintf("%08d/static/common/suffix.json", i))
		},
		"utf8": func(i int) []byte {
			return []byte(fmt.Sprintf("租户/事件/固定前缀/%08d/完成", i))
		},
		"binary": func(i int) []byte {
			key := make([]byte, 32)
			binary.BigEndian.PutUint64(key[20:28], uint64(i))
			key[31] = 0xff
			return key
		},
		"short": func(i int) []byte {
			key := make([]byte, 4)
			binary.LittleEndian.PutUint32(key, uint32(i))
			return key
		},
	}

	for name, makeKey := range keySets {
		t.Run(name, func(t *testing.T) {
			for _, bucketCount := range []uint64{1, 2, 8, 16} {
				counts := make([]int, bucketCount)
				for i := range keyCount {
					counts[StableCharHashToRange(makeKey(i), bucketCount)]++
				}

				expected := float64(keyCount) / float64(bucketCount)
				for bucket, count := range counts {
					require.InDeltaf(t, expected, float64(count), expected*0.15,
						"bucket %d owns %d keys; counts=%v", bucket, count, counts)
				}
			}
		})
	}
}

var simpleCharHashBenchmarkSink uint64

func BenchmarkStableCharHashToRange(b *testing.B) {
	for _, keyLength := range []int{8, 32, 64, 1024, 64 << 10, 1 << 20} {
		key := make([]byte, keyLength)
		for i := range key {
			key[i] = byte(i*131 + 17)
		}
		b.Run(fmt.Sprintf("%dB", keyLength), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(keyLength))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				simpleCharHashBenchmarkSink = StableCharHashToRange(key, 16)
			}
		})
	}
}

func TestRangeShuffleSlice(t *testing.T) {
	require.Equal(t, BucketForBoundaries([]int64{1, 3, 5, 7, 9}, 5), uint64(2))
	require.Equal(t, BucketForBoundaries([]int64{1, 2, 3, 100}, 101), uint64(4))
	require.Equal(t, BucketForBoundaries([]int64{-20, -1, 0, 1, 5}, -99), uint64(0))
	require.Equal(t, BucketForBoundaries([]uint64{100, 200, 300}, 150), uint64(1))
	require.Equal(t, BucketForBoundaries([]uint64{10001, 10002, 10003, 10004, 10005, 10006}, 10006), uint64(5))
	require.Equal(t, BucketForBoundaries([]uint64{30, 50, 60, 90, 120}, 61), uint64(3))
}

func TestRangeShuffleSliceBoundaries(t *testing.T) {
	signed := []int64{math.MinInt64, -1, -1, 0, math.MaxInt64}
	for _, tc := range []struct {
		value int64
		want  uint64
	}{
		{math.MinInt64, 0}, {-1, 1}, {0, 3}, {math.MaxInt64, 4},
	} {
		require.Equal(t, tc.want, BucketForBoundaries(signed, tc.value))
	}
	unsigned := []uint64{0, 2, 2, math.MaxUint64 - 1}
	for _, tc := range []struct{ value, want uint64 }{
		{0, 0}, {1, 1}, {2, 1}, {3, 3}, {math.MaxUint64, 4},
	} {
		require.Equal(t, tc.want, BucketForBoundaries(unsigned, tc.value))
	}
	require.Panics(t, func() { BucketForBoundaries[int64](nil, 0) })
	require.Panics(t, func() { BucketForBoundaries[uint64](nil, 0) })
}

func shuffleTestStats() *plan.Stats {
	return &plan.Stats{TableCnt: 1000, HashmapStats: &plan.HashMapStats{}}
}

func TestRangeBoundaries(t *testing.T) {
	stats := &plan.Stats{TableCnt: 30, HashmapStats: &plan.HashMapStats{
		Ranges: []float64{-9, -6, -3, 0, 3, 6}, Nullcnt: 9,
	}}
	signed, unsigned := RangeBoundaries(types.T_int64, stats, 3)
	require.Equal(t, []int64{-6, 0}, signed)
	require.Nil(t, unsigned)

	stats.HashmapStats.Nullcnt = 10
	signed, _ = RangeBoundaries(types.T_int64, stats, 3)
	require.Equal(t, []int64{-9, -3}, signed)

	stats.HashmapStats.Ranges = []float64{1, 2, 3, 4, 5, 6}
	signed, unsigned = RangeBoundaries(types.T_varchar, stats, 3)
	require.Nil(t, signed)
	require.Equal(t, []uint64{1, 3}, unsigned)
	for _, tc := range []struct {
		typ     types.T
		buckets int
	}{{types.T_uint64, 1}, {types.T_uint64, 4}, {types.T_float64, 3}} {
		signed, unsigned = RangeBoundaries(tc.typ, stats, tc.buckets)
		require.Nil(t, signed)
		require.Nil(t, unsigned)
	}
	signed, unsigned = RangeBoundaries(types.T_int64, nil, 3)
	require.Nil(t, signed)
	require.Nil(t, unsigned)

}

func TestInitObjectStringBoundaries(t *testing.T) {
	const base uint64 = 1 << 63
	stats := &plan.Stats{TableCnt: 30, HashmapStats: &plan.HashMapStats{
		Ranges:       []float64{10, 20, 30, 40, 50, 60},
		StringRanges: []uint64{base + 1, base + 2, base + 3, base + 4, base + 5, base + 6},
		Nullcnt:      10,
	}}
	_, rowBoundaries := RangeBoundaries(types.T_varchar, stats, 3)
	require.Equal(t, []uint64{10, 30}, rowBoundaries)

	rsp := engine.RangesShuffleParam{Node: &plan.Node{Stats: stats}}
	initObjectBoundaries(&rsp, types.T_varchar, 3)
	require.Equal(t, []uint64{base + 1, base + 3}, rsp.ShuffleRangeUint64)
	stats.HashmapStats.Nullcnt = 9
	initObjectBoundaries(&rsp, types.T_varchar, 3)
	require.Equal(t, []uint64{base + 2, base + 4}, rsp.ShuffleRangeUint64)
	initObjectBoundaries(&rsp, types.T_varchar, 1)
	require.Nil(t, rsp.ShuffleRangeUint64)
	initObjectBoundaries(&rsp, types.T_varchar, 4)
	require.Nil(t, rsp.ShuffleRangeUint64)
}

func TestShouldSkipObject(t *testing.T) {
	row := types.RandomRowid()
	stats := objectio.NewObjectStatsWithObjectID(row.BorrowObjectID(), false, false, true)
	objectio.SetObjectStatsRowCnt(stats, 100)
	tableDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "a",
			Names:       []string{"a"},
		},
	}
	node := &plan.Node{
		TableDef: tableDef,
		Stats:    shuffleTestStats(),
	}
	node.Stats.HashmapStats.Shuffle = true
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash
	rsp := &engine.RangesShuffleParam{
		Node:  node,
		CNCNT: 2,
		CNIDX: 0,
		Init:  false,
	}
	ShouldSkipObject(rsp, stats)
	rsp.CNIDX = 1
	ShouldSkipObject(rsp, stats)
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
	node.Stats.HashmapStats.ShuffleColMin = 0
	node.Stats.HashmapStats.ShuffleColMax = 10000
	ShouldSkipObject(rsp, stats)
	zm := index2.NewZM(types.T_int32, 0)
	bs := make([]byte, 4)
	binary.LittleEndian.PutUint32(bs, 0)
	index2.UpdateZM(zm, bs)
	binary.LittleEndian.PutUint32(bs, 10)
	index2.UpdateZM(zm, bs)
	objectio.SetObjectStatsSortKeyZoneMap(stats, zm)
	ShouldSkipObject(rsp, stats)
}

func TestShouldSkipAppendableObjByShuffleUsesReplayMemoryOwner(t *testing.T) {
	row := types.RandomRowid()
	stats := objectio.NewObjectStatsWithObjectID(row.BorrowObjectID(), true, false, true)
	node := &plan.Node{TableDef: &plan.TableDef{}, Stats: shuffleTestStats()}

	for _, byObjectID := range []bool{false, true} {
		for cnidx := int32(0); cnidx < 3; cnidx++ {
			rsp := &engine.RangesShuffleParam{Node: node, CNCNT: 3, CNIDX: cnidx, ShuffleByObjectID: byObjectID}
			require.True(t, ShouldSkipObject(rsp, stats))
			rsp.IsLocalCN = true
			require.False(t, ShouldSkipObject(rsp, stats))
		}
	}
}

func productionShapedObjectID(rng *rand.Rand, sequence uint64) types.Objectid {
	var objectID types.Objectid

	// Object IDs use a UUIDv7 segment ID followed by a uint16 object number.
	// Model slowly changing UUIDv7 timestamps plus an object-number suffix;
	// the UUIDv7 random bits still vary for every generated ObjectID.
	timestamp := uint64(1_752_422_400_000) + sequence/4
	var encodedTimestamp [8]byte
	binary.BigEndian.PutUint64(encodedTimestamp[:], timestamp)
	copy(objectID[:6], encodedTimestamp[2:])
	_, _ = rng.Read(objectID[6:types.UuidSize])
	objectID[6] = objectID[6]&0x0f | 0x70 // UUID version 7
	objectID[8] = objectID[8]&0x3f | 0x80 // RFC 4122 variant
	binary.LittleEndian.PutUint16(objectID[types.UuidSize:], uint16(sequence%4))
	return objectID
}

func TestIVFObjectIDHashUsesCompleteObjectIDAndIsDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	first := productionShapedObjectID(rng, 17)
	second := first
	second[2]++ // SimpleCharHashToRange does not sample this byte.

	const cnCount = uint64(1 << 32)
	require.Equal(t, xxhash.Sum64(first[:])%cnCount, IVFObjectIDHashToRange(first, cnCount))
	require.Equal(t, IVFObjectIDHashToRange(first, cnCount), IVFObjectIDHashToRange(first, cnCount))
	require.NotEqual(t, IVFObjectIDHashToRange(first, cnCount), IVFObjectIDHashToRange(second, cnCount))
}

func TestIVFObjectIDShuffleAssignsExactlyOneOwner(t *testing.T) {
	rng := rand.New(rand.NewSource(43))
	objectID := productionShapedObjectID(rng, 23)
	node := &plan.Node{TableDef: &plan.TableDef{}, Stats: shuffleTestStats()}

	owners := 0
	for cnidx := int32(0); cnidx < 8; cnidx++ {
		rsp := &engine.RangesShuffleParam{
			Node:              node,
			CNCNT:             8,
			CNIDX:             cnidx,
			ShuffleByObjectID: true,
		}
		stats := objectio.NewObjectStatsWithObjectID(&objectID, false, false, true)
		if !ShouldSkipObject(rsp, stats) {
			owners++
		}
	}
	require.Equal(t, 1, owners)
}

func TestIVFObjectIDShuffleKeepsImmutableHashWhenReplayOwnerDiffers(t *testing.T) {
	rng := rand.New(rand.NewSource(44))
	objectID := productionShapedObjectID(rng, 29)
	persisted := objectio.NewObjectStatsWithObjectID(&objectID, false, false, true)
	appendable := objectio.NewObjectStatsWithObjectID(&objectID, true, false, true)
	node := &plan.Node{TableDef: &plan.TableDef{}, Stats: shuffleTestStats()}
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range

	const count = 4
	hashOwner := int32(IVFObjectIDHashToRange(objectID, count))
	memoryOwner := (hashOwner + 1) % count
	for cnidx := int32(0); cnidx < count; cnidx++ {
		rsp := &engine.RangesShuffleParam{
			Node:              node,
			CNCNT:             count,
			CNIDX:             cnidx,
			IsLocalCN:         cnidx == memoryOwner,
			ShuffleByObjectID: true,
		}
		require.Equal(t, cnidx != hashOwner, ShouldSkipObject(rsp, persisted))
		require.Equal(t, cnidx != memoryOwner, ShouldSkipObject(rsp, appendable))
	}
}

func TestIVFObjectIDShuffleDoesNotChangeOrdinaryOwnership(t *testing.T) {
	objectID := types.Objectid{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17}
	stats := objectio.NewObjectStatsWithObjectID(&objectID, false, false, true)
	node := &plan.Node{TableDef: &plan.TableDef{}, Stats: shuffleTestStats()}
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash

	const cnCount = int32(4)
	wantOwner := int32(SimpleCharHashToRange(objectID[:], uint64(cnCount)))
	for cnidx := int32(0); cnidx < cnCount; cnidx++ {
		rsp := &engine.RangesShuffleParam{Node: node, CNCNT: cnCount, CNIDX: cnidx}
		require.Equal(t, cnidx != wantOwner, ShouldSkipObject(rsp, stats))
	}
}

func TestIVFObjectIDHashUUIDv7Distribution(t *testing.T) {
	const objectCount = 16_384
	rng := rand.New(rand.NewSource(45))
	objectIDs := make([]types.Objectid, objectCount)
	for i := range objectIDs {
		objectIDs[i] = productionShapedObjectID(rng, uint64(i))
	}

	for _, cnCount := range []uint64{2, 3, 4, 8} {
		t.Run(fmt.Sprintf("%d-cns", cnCount), func(t *testing.T) {
			counts := make([]int, cnCount)
			for _, objectID := range objectIDs {
				counts[IVFObjectIDHashToRange(objectID, cnCount)]++
			}

			expected := float64(objectCount) / float64(cnCount)
			for cnidx, count := range counts {
				deviation := float64(count)/expected - 1
				require.InDeltaf(t, 0, deviation, 0.0625,
					"CN %d owns %d objects; counts=%v", cnidx, count, counts)
			}
		})
	}
}

func TestGetRangeShuffleIndexForZM(t *testing.T) {
	zm := index2.NewZM(types.T_datetime, 0)
	require.PanicsWithValue(t, "unsupported shuffle type!", func() {
		getRangeShuffleIndexForZM(0, 1000, zm, 4)
	})
}

func TestShuffleByZonemap(t *testing.T) {
	node := &plan.Node{
		Stats: shuffleTestStats(),
	}
	node.Stats.HashmapStats.Shuffle = true
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
	node.Stats.HashmapStats.ShuffleColMin = 0
	node.Stats.HashmapStats.ShuffleColMax = 10000
	node.Stats.HashmapStats.Ranges = []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

	zm := index2.NewZM(types.T_uint32, 0)
	bs := make([]byte, 4)
	binary.LittleEndian.PutUint32(bs, 0)
	index2.UpdateZM(zm, bs)
	binary.LittleEndian.PutUint32(bs, 10)
	index2.UpdateZM(zm, bs)

	rsp := &engine.RangesShuffleParam{
		Node:  node,
		CNCNT: 2,
		CNIDX: 0,
		Init:  false,
	}
	require.Equal(t, uint64(0), shuffleByZonemap(rsp, zm, 2))
	// A later object uses this scan's initialized boundaries. A fresh scan
	// sees the new histogram and assigns the same zone map to the next bucket.
	node.Stats.HashmapStats.Nullcnt = 500
	require.Equal(t, uint64(0), shuffleByZonemap(rsp, zm, 2))
	require.Equal(t, uint64(1), shuffleByZonemap(&engine.RangesShuffleParam{Node: node}, zm, 2))
}

func TestShuffleByValueExtractedFromZonemap(t *testing.T) {
	node := &plan.Node{
		Stats: shuffleTestStats(),
	}
	node.Stats.HashmapStats.Shuffle = true
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
	node.Stats.HashmapStats.ShuffleColMin = 0
	node.Stats.HashmapStats.ShuffleColMax = 4000000000
	node.Stats.HashmapStats.ShuffleColIdx = int32(types.T_int64)

	zm := index2.NewZM(types.T_varchar, 0)
	bs := []byte{59, 24, 223, 254, 115, 192, 58, 21, 1}
	index2.UpdateZM(zm, bs)
	bs = []byte{59, 24, 224, 7, 119, 160, 58, 21, 5}
	index2.UpdateZM(zm, bs)

	rsp := &engine.RangesShuffleParam{
		Node:  node,
		CNCNT: 3,
		CNIDX: 0,
		Init:  false,
	}
	idx, ok := shuffleByValueExtractedFromZonemap(rsp, zm, 3)
	require.True(t, ok)
	require.Equal(t, idx, uint64(2))

	node = &plan.Node{
		Stats: shuffleTestStats(),
	}
	node.Stats.HashmapStats.Shuffle = true
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
	node.Stats.HashmapStats.ShuffleColMin = 0
	node.Stats.HashmapStats.ShuffleColMax = 4000000000
	node.Stats.HashmapStats.ShuffleColIdx = int32(types.T_uint64)

	zm = index2.NewZM(types.T_varchar, 0)
	packer := types.NewPacker()
	packer.EncodeUint64(1500000000)
	packer.EncodeUint64(1)
	index2.UpdateZM(zm, packer.Bytes())
	packer = types.NewPacker()
	packer.EncodeUint64(1600000000)
	packer.EncodeUint64(1)
	index2.UpdateZM(zm, packer.Bytes())

	rsp = &engine.RangesShuffleParam{
		Node:  node,
		CNCNT: 4,
		CNIDX: 0,
		Init:  false,
	}
	idx, ok = shuffleByValueExtractedFromZonemap(rsp, zm, 4)
	require.True(t, ok)
	require.Equal(t, idx, uint64(1))
}

func TestCompositeKeyZonemapExtractsFirstElementFromTruncatedTuple(t *testing.T) {
	const traceID = "trace_000001_f1dff375"
	packer := types.NewPacker()
	packer.EncodeStringType([]byte(traceID))
	packer.EncodeInt32(65536)
	packer.EncodeStringType([]byte("obs_trace_000001_f1dff375_065536_deadbeef"))

	zm := index2.NewZM(types.T_varchar, 0)
	index2.UpdateZM(zm, packer.Bytes())
	require.Len(t, zm.GetMinBuf(), 30)
	_, err := types.Unpack(zm.GetMinBuf())
	require.ErrorContains(t, err, "position 29")

	want := byteSliceToUint64([]byte(traceID))
	for _, typ := range []types.T{types.T_varchar, types.T_char, types.T_text} {
		center, ok := getCenterValueExtractFromZMUnsigned(zm, typ)
		require.True(t, ok)
		require.Equal(t, want/2+want/2, center)

		idx, ok := getRangeShuffleIndexForValuesExtractedFromZMUnsignedSlice(
			[]uint64{want - 1, want, want + 1},
			zm,
			typ,
		)
		require.True(t, ok)
		require.Less(t, idx, uint64(4))
	}
}

func TestCompositeKeyZonemapExtractsSignedFirstElement(t *testing.T) {
	minPacker := types.NewPacker()
	minPacker.EncodeInt64(-100)
	minPacker.EncodeStringType(bytes.Repeat([]byte{'a'}, 64))
	maxPacker := types.NewPacker()
	maxPacker.EncodeInt64(100)
	maxPacker.EncodeStringType(bytes.Repeat([]byte{'z'}, 64))

	zm := index2.NewZM(types.T_varchar, 0)
	index2.UpdateZM(zm, minPacker.Bytes())
	index2.UpdateZM(zm, maxPacker.Bytes())

	center, ok := getCenterValueExtractFromZMSigned(zm, types.T_int64)
	require.True(t, ok)
	require.Equal(t, int64(0), center)

	idx, ok := getRangeShuffleIndexForValuesExtractedFromZMSignedSlice(
		[]int64{-200, 0, 200},
		zm,
		types.T_int64,
	)
	require.True(t, ok)
	require.Equal(t, uint64(1), idx)
}

func TestCompositeKeyZonemapExtractsOtherNumericTypes(t *testing.T) {
	newZonemap := func(encodeMin, encodeMax func(*types.Packer)) objectio.ZoneMap {
		minPacker := types.NewPacker()
		encodeMin(minPacker)
		minPacker.EncodeStringType(bytes.Repeat([]byte{'a'}, 64))
		maxPacker := types.NewPacker()
		encodeMax(maxPacker)
		maxPacker.EncodeStringType(bytes.Repeat([]byte{'z'}, 64))

		zm := index2.NewZM(types.T_varchar, 0)
		index2.UpdateZM(zm, minPacker.Bytes())
		index2.UpdateZM(zm, maxPacker.Bytes())
		return zm
	}

	for _, test := range []struct {
		name      string
		typ       types.T
		encodeMin func(*types.Packer)
		encodeMax func(*types.Packer)
	}{
		{
			name:      "int16",
			typ:       types.T_int16,
			encodeMin: func(p *types.Packer) { p.EncodeInt16(-20) },
			encodeMax: func(p *types.Packer) { p.EncodeInt16(40) },
		},
		{
			name:      "int32",
			typ:       types.T_int32,
			encodeMin: func(p *types.Packer) { p.EncodeInt32(-20) },
			encodeMax: func(p *types.Packer) { p.EncodeInt32(40) },
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			zm := newZonemap(test.encodeMin, test.encodeMax)
			center, ok := getCenterValueExtractFromZMSigned(zm, test.typ)
			require.True(t, ok)
			require.Equal(t, int64(10), center)
		})
	}

	for _, test := range []struct {
		name      string
		typ       types.T
		encodeMin func(*types.Packer)
		encodeMax func(*types.Packer)
	}{
		{
			name:      "uint16",
			typ:       types.T_uint16,
			encodeMin: func(p *types.Packer) { p.EncodeUint16(20) },
			encodeMax: func(p *types.Packer) { p.EncodeUint16(40) },
		},
		{
			name:      "uint32",
			typ:       types.T_uint32,
			encodeMin: func(p *types.Packer) { p.EncodeUint32(20) },
			encodeMax: func(p *types.Packer) { p.EncodeUint32(40) },
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			zm := newZonemap(test.encodeMin, test.encodeMax)
			center, ok := getCenterValueExtractFromZMUnsigned(zm, test.typ)
			require.True(t, ok)
			require.Equal(t, uint64(30), center)
		})
	}
}

func TestShuffleByValueExtractedFromZonemapUsesPresetRanges(t *testing.T) {
	makeNode := func(typ types.T) *plan.Node {
		node := &plan.Node{Stats: shuffleTestStats()}
		node.Stats.HashmapStats.ShuffleColIdx = int32(typ)
		return node
	}

	signedPacker := types.NewPacker()
	signedPacker.EncodeInt64(10)
	signedZM := index2.NewZM(types.T_varchar, 0)
	index2.UpdateZM(signedZM, signedPacker.Bytes())
	signedRsp := &engine.RangesShuffleParam{
		Node:              makeNode(types.T_int64),
		Init:              true,
		ShuffleRangeInt64: []int64{0, 20},
	}
	idx, ok := shuffleByValueExtractedFromZonemap(signedRsp, signedZM, 3)
	require.True(t, ok)
	require.Equal(t, uint64(1), idx)

	unsignedPacker := types.NewPacker()
	unsignedPacker.EncodeUint64(10)
	unsignedZM := index2.NewZM(types.T_varchar, 0)
	index2.UpdateZM(unsignedZM, unsignedPacker.Bytes())
	unsignedRsp := &engine.RangesShuffleParam{
		Node:               makeNode(types.T_uint64),
		Init:               true,
		ShuffleRangeUint64: []uint64{0, 20},
	}
	idx, ok = shuffleByValueExtractedFromZonemap(unsignedRsp, unsignedZM, 3)
	require.True(t, ok)
	require.Equal(t, uint64(1), idx)
}

func TestCompositeKeyZonemapDecodeFailureFallsBackToObjectHash(t *testing.T) {
	zm := index2.NewZM(types.T_varchar, 0)
	index2.UpdateZM(zm, []byte{0xff})

	row := types.RandomRowid()
	stats := objectio.NewObjectStatsWithObjectID(row.BorrowObjectID(), false, false, true)
	objectio.SetObjectStatsSortKeyZoneMap(stats, zm)
	node := &plan.Node{
		TableDef: &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{Names: []string{"a", "b"}},
		},
		Stats: shuffleTestStats(),
	}
	node.Stats.HashmapStats.Shuffle = true
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Range
	node.Stats.HashmapStats.ShuffleColIdx = int32(types.T_varchar)
	node.Stats.HashmapStats.ShuffleColMax = math.MaxInt64

	const bucketCount = int32(4)
	owners := 0
	for cnidx := int32(0); cnidx < bucketCount; cnidx++ {
		rsp := &engine.RangesShuffleParam{
			Node:  node,
			CNCNT: bucketCount,
			CNIDX: cnidx,
		}
		if !ShouldSkipObject(rsp, stats) {
			owners++
		}
	}
	require.Equal(t, 1, owners)

	rsp := &engine.RangesShuffleParam{Node: node, CNCNT: bucketCount}
	idx := ObjectRangeBucket(rsp, stats, int(bucketCount))
	objID := stats.ObjectLocation().ObjectId()
	require.Equal(t, SimpleCharHashToRange(objID[:], uint64(bucketCount)), idx)

	_, ok := getRangeShuffleIndexForExtractedZM(0, math.MaxInt64, zm, uint64(bucketCount), types.T_varchar)
	require.False(t, ok)
	_, ok = getRangeShuffleIndexForValuesExtractedFromZMUnsignedSlice([]uint64{1, 2, 3}, zm, types.T_varchar)
	require.False(t, ok)
	_, ok = getRangeShuffleIndexForValuesExtractedFromZMSignedSlice([]int64{1, 2, 3}, zm, types.T_int64)
	require.False(t, ok)

	unsupportedSigned := types.NewPacker()
	unsupportedSigned.EncodeInt8(1)
	unsupportedSignedZM := index2.NewZM(types.T_varchar, 0)
	index2.UpdateZM(unsupportedSignedZM, unsupportedSigned.Bytes())
	_, ok = getCenterValueExtractFromZMSigned(unsupportedSignedZM, types.T_int8)
	require.False(t, ok)

	unsupportedUnsigned := types.NewPacker()
	unsupportedUnsigned.EncodeBit(1)
	unsupportedUnsignedZM := index2.NewZM(types.T_varchar, 0)
	index2.UpdateZM(unsupportedUnsignedZM, unsupportedUnsigned.Bytes())
	_, ok = getCenterValueExtractFromZMUnsigned(unsupportedUnsignedZM, types.T_bit)
	require.False(t, ok)

	_, ok = getRangeShuffleIndexForExtractedZM(0, 1, zm, uint64(bucketCount), types.T_float64)
	require.False(t, ok)
	_, ok = getRangeShuffleIndexForValuesExtractedFromZMUnsignedSlice([]uint64{1}, zm, types.T_float64)
	require.False(t, ok)
	_, ok = getRangeShuffleIndexForValuesExtractedFromZMSignedSlice([]int64{1}, zm, types.T_float64)
	require.False(t, ok)
}
