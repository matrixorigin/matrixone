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

package engine

import (
	"math"

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// convert first 8 bytes to uint64, slice might be less than 8 bytes
func byteSliceToUint64(bytes []byte) uint64 {
	var result uint64 = 0
	i := 0
	length := len(bytes)
	for ; i < 8; i++ {
		result = result * 256
		if i < length {
			result += uint64(bytes[i])
		}
	}
	return result
}

func SimpleCharHashToRange(bytes []byte, upperLimit uint64) uint64 {
	lenBytes := len(bytes)
	if lenBytes == 0 {
		// always hash empty string to first bucket
		return 0
	}
	if lenBytes == 1 {
		return uint64(bytes[0]) % upperLimit
	}
	// Keep the legacy sampled hash for mixed-version shuffle compatibility.
	h := ((uint64(bytes[0])+1)*(uint64(bytes[lenBytes/4])+uint64(bytes[lenBytes/2])+uint64(bytes[lenBytes*3/4])+1) +
		(uint64(bytes[lenBytes-1])+1)*(uint64(bytes[1])+uint64(bytes[lenBytes-2])+1))
	return hashtable.Int64HashWithFixedSeed(h) % upperLimit
}

// StableCharHashToRange maps a complete logical key identically across
// processes and CPU feature sets. MORPCVersion33 freezes this mapping for one
// execution, and its remote Shuffle wire marker makes older CNs fail before
// execution instead of silently choosing a different owner.
func StableCharHashToRange(bytes []byte, upperLimit uint64) uint64 {
	if len(bytes) == 0 {
		return 0
	}
	return hashtable.StableBytesHash(bytes) % upperLimit
}

// IVFObjectIDHashToRange maps the complete physical ObjectID to an IVF owner.
// xxHash64 is deterministic across processes and provides uniform mixing for
// production UUIDv7 ObjectIDs, whose timestamp prefix changes slowly.
func IVFObjectIDHashToRange(objectID types.Objectid, upperLimit uint64) uint64 {
	return xxhash.Sum64(objectID[:]) % upperLimit
}

func SimpleInt64HashToRange(i uint64, upperLimit uint64) uint64 {
	return hashtable.Int64HashWithFixedSeed(i) % upperLimit
}

func shuffleByZonemap(rsp *RangesShuffleParam, zm objectio.ZoneMap, bucketNum int) uint64 {
	if !rsp.Init {
		rsp.Init = true
		switch zm.GetType() {
		case types.T_int64, types.T_int32, types.T_int16:
			rsp.ShuffleRangeInt64 = ShuffleRangeReEvalSigned(rsp.Node.Stats.HashmapStats.Ranges, bucketNum, rsp.Node.Stats.HashmapStats.Nullcnt, EstimatedRowsInt64(rsp.Node.Stats.TableCnt))
		case types.T_uint64, types.T_uint32, types.T_uint16, types.T_varchar, types.T_char, types.T_text, types.T_bit, types.T_datalink:
			rsp.ShuffleRangeUint64 = ShuffleRangeReEvalUnsigned(rsp.Node.Stats.HashmapStats.Ranges, bucketNum, rsp.Node.Stats.HashmapStats.Nullcnt, EstimatedRowsInt64(rsp.Node.Stats.TableCnt))
		}
	}

	var shuffleIDX uint64
	if len(rsp.ShuffleRangeUint64) > 0 {
		shuffleIDX = getRangeShuffleIndexForZMUnsignedSlice(rsp.ShuffleRangeUint64, zm)
	} else if len(rsp.ShuffleRangeInt64) > 0 {
		shuffleIDX = getRangeShuffleIndexForZMSignedSlice(rsp.ShuffleRangeInt64, zm)
	} else {
		shuffleIDX = getRangeShuffleIndexForZM(rsp.Node.Stats.HashmapStats.ShuffleColMin, rsp.Node.Stats.HashmapStats.ShuffleColMax, zm, uint64(bucketNum))
	}
	return shuffleIDX
}

func shuffleByValueExtractedFromZonemap(rsp *RangesShuffleParam, zm objectio.ZoneMap, bucketNum int) (uint64, bool) {
	t := types.T(rsp.Node.Stats.HashmapStats.ShuffleColIdx) // actually this is specially used for sort key column type
	if !rsp.Init {
		rsp.Init = true
		switch t {
		case types.T_int64, types.T_int32, types.T_int16:
			rsp.ShuffleRangeInt64 = ShuffleRangeReEvalSigned(rsp.Node.Stats.HashmapStats.Ranges, bucketNum, rsp.Node.Stats.HashmapStats.Nullcnt, EstimatedRowsInt64(rsp.Node.Stats.TableCnt))
		case types.T_uint64, types.T_uint32, types.T_uint16, types.T_varchar, types.T_char, types.T_text, types.T_bit, types.T_datalink:
			rsp.ShuffleRangeUint64 = ShuffleRangeReEvalUnsigned(rsp.Node.Stats.HashmapStats.Ranges, bucketNum, rsp.Node.Stats.HashmapStats.Nullcnt, EstimatedRowsInt64(rsp.Node.Stats.TableCnt))
		}
	}

	if len(rsp.ShuffleRangeUint64) > 0 {
		return getRangeShuffleIndexForValuesExtractedFromZMUnsignedSlice(rsp.ShuffleRangeUint64, zm, t)
	} else if len(rsp.ShuffleRangeInt64) > 0 {
		return getRangeShuffleIndexForValuesExtractedFromZMSignedSlice(rsp.ShuffleRangeInt64, zm, t)
	}
	return getRangeShuffleIndexForExtractedZM(
		rsp.Node.Stats.HashmapStats.ShuffleColMin,
		rsp.Node.Stats.HashmapStats.ShuffleColMax,
		zm,
		uint64(bucketNum),
		t,
	)
}

func CalcRangeShuffleIDXForObj(rsp *RangesShuffleParam, objstats *objectio.ObjectStats, bucketNum int) uint64 {
	zm := objstats.SortKeyZoneMap()
	if !zm.IsInited() {
		// an object with all null will send to shuffleIDX 0
		return 0
	}
	if len(rsp.Node.TableDef.Pkey.Names) == 1 {
		return shuffleByZonemap(rsp, zm, bucketNum)
	}
	if shuffleIDX, ok := shuffleByValueExtractedFromZonemap(rsp, zm, bucketNum); ok {
		return shuffleIDX
	}
	// A varlen zonemap stores at most a 30-byte prefix. If the first
	// component cannot be decoded from that prefix, keep exactly-one-owner
	// semantics by falling back to the same object hash used by hash shuffle.
	objID := objstats.ObjectLocation().ObjectId()
	return SimpleCharHashToRange(objID[:], uint64(bucketNum))
}

func ShouldSkipObjByShuffle(rsp *RangesShuffleParam, objstats *objectio.ObjectStats) bool {
	if rsp == nil || rsp.CNCNT <= 1 || rsp.Node == nil {
		return false
	}
	if objstats.GetAppendable() {
		// A flush may be applied on only some readers of the same snapshot.
		// Its appendable file must follow the reader that owns replay rows.
		return !rsp.IsLocalCN
	}
	if rsp.ShuffleByObjectID {
		objID := objstats.ObjectLocation().ObjectId()
		return IVFObjectIDHashToRange(objID, uint64(rsp.CNCNT)) != uint64(rsp.CNIDX)
	}
	if rsp.Node.Stats.HashmapStats.ShuffleType == plan.ShuffleType_Range {
		//shuffle by range
		return CalcRangeShuffleIDXForObj(rsp, objstats, int(rsp.CNCNT)) != uint64(rsp.CNIDX)
	}
	//shuffle by hash
	objID := objstats.ObjectLocation().ObjectId()
	return SimpleCharHashToRange(objID[:], uint64(rsp.CNCNT)) != uint64(rsp.CNIDX)
}

func getCenterValueForZMSigned(zm objectio.ZoneMap) int64 {
	switch zm.GetType() {
	case types.T_int64:
		return types.DecodeInt64(zm.GetMinBuf())/2 + types.DecodeInt64(zm.GetMaxBuf())/2
	case types.T_int32:
		return int64(types.DecodeInt32(zm.GetMinBuf()))/2 + int64(types.DecodeInt32(zm.GetMaxBuf()))/2
	case types.T_int16:
		return int64(types.DecodeInt16(zm.GetMinBuf()))/2 + int64(types.DecodeInt16(zm.GetMaxBuf()))/2
	default:
		panic("wrong type!")
	}
}

func getCenterValueExtractFromZMSigned(zm objectio.ZoneMap, t types.T) (int64, bool) {
	minval, mint, err := types.UnpackNthElement(zm.GetMinBuf(), 0)
	if err != nil || mint != t {
		return 0, false
	}
	maxval, maxt, err := types.UnpackNthElement(zm.GetMaxBuf(), 0)
	if err != nil || maxt != t {
		return 0, false
	}
	switch t {
	case types.T_int64:
		min, minOK := minval.(int64)
		max, maxOK := maxval.(int64)
		if !minOK || !maxOK {
			return 0, false
		}
		return min/2 + max/2, true
	case types.T_int32:
		min, minOK := minval.(int32)
		max, maxOK := maxval.(int32)
		if !minOK || !maxOK {
			return 0, false
		}
		return int64(min/2 + max/2), true
	case types.T_int16:
		min, minOK := minval.(int16)
		max, maxOK := maxval.(int16)
		if !minOK || !maxOK {
			return 0, false
		}
		return int64(min/2 + max/2), true
	}
	return 0, false
}

func getCenterValueForZMUnsigned(zm objectio.ZoneMap) uint64 {
	switch zm.GetType() {
	case types.T_uint64:
		return types.DecodeUint64(zm.GetMinBuf())/2 + types.DecodeUint64(zm.GetMaxBuf())/2
	case types.T_uint32:
		return uint64(types.DecodeUint32(zm.GetMinBuf()))/2 + uint64(types.DecodeUint32(zm.GetMaxBuf()))/2
	case types.T_uint16:
		return uint64(types.DecodeUint16(zm.GetMinBuf()))/2 + uint64(types.DecodeUint16(zm.GetMaxBuf()))/2
	case types.T_varchar, types.T_char, types.T_text:
		return byteSliceToUint64(zm.GetMinBuf())/2 + byteSliceToUint64(zm.GetMaxBuf())/2
	default:
		panic("wrong type!")
	}
}

func getCenterValueExtractFromZMUnsigned(zm objectio.ZoneMap, t types.T) (uint64, bool) {
	minval, mint, err := types.UnpackNthElement(zm.GetMinBuf(), 0)
	if err != nil || !sameExtractedZoneMapType(t, mint) {
		return 0, false
	}
	maxval, maxt, err := types.UnpackNthElement(zm.GetMaxBuf(), 0)
	if err != nil || !sameExtractedZoneMapType(t, maxt) {
		return 0, false
	}
	switch t {
	case types.T_uint64:
		min, minOK := minval.(uint64)
		max, maxOK := maxval.(uint64)
		if !minOK || !maxOK {
			return 0, false
		}
		return min/2 + max/2, true
	case types.T_uint32:
		min, minOK := minval.(uint32)
		max, maxOK := maxval.(uint32)
		if !minOK || !maxOK {
			return 0, false
		}
		return uint64(min/2 + max/2), true
	case types.T_uint16:
		min, minOK := minval.(uint16)
		max, maxOK := maxval.(uint16)
		if !minOK || !maxOK {
			return 0, false
		}
		return uint64(min/2 + max/2), true
	case types.T_varchar, types.T_char, types.T_text:
		min, minOK := minval.([]byte)
		max, maxOK := maxval.([]byte)
		if !minOK || !maxOK {
			return 0, false
		}
		return byteSliceToUint64(min)/2 + byteSliceToUint64(max)/2, true
	}
	return 0, false
}

func sameExtractedZoneMapType(expected, actual types.T) bool {
	if expected == actual {
		return true
	}
	// Tuple string components are encoded and decoded as varchar regardless
	// of whether the logical column is char, varchar, or text.
	return actual == types.T_varchar &&
		(expected == types.T_char || expected == types.T_text)
}

func getRangeShuffleIndexForZM(minVal, maxVal int64, zm objectio.ZoneMap, upplerLimit uint64) uint64 {
	switch zm.GetType() {
	case types.T_int64, types.T_int32, types.T_int16:
		return GetRangeShuffleIndexSignedMinMax(minVal, maxVal, getCenterValueForZMSigned(zm), upplerLimit)
	case types.T_uint64, types.T_uint32, types.T_uint16, types.T_varchar, types.T_char, types.T_text:
		return GetRangeShuffleIndexUnsignedMinMax(uint64(minVal), uint64(maxVal), getCenterValueForZMUnsigned(zm), upplerLimit)
	}
	logutil.Infof("unsupported zm type %v", zm.GetType())
	panic("unsupported shuffle type!")
}

func getRangeShuffleIndexForExtractedZM(minVal, maxVal int64, zm objectio.ZoneMap, upplerLimit uint64, t types.T) (uint64, bool) {
	switch t {
	case types.T_int64, types.T_int32, types.T_int16:
		center, ok := getCenterValueExtractFromZMSigned(zm, t)
		if !ok {
			return 0, false
		}
		return GetRangeShuffleIndexSignedMinMax(minVal, maxVal, center, upplerLimit), true
	case types.T_uint64, types.T_uint32, types.T_uint16, types.T_varchar, types.T_char, types.T_text:
		center, ok := getCenterValueExtractFromZMUnsigned(zm, t)
		if !ok {
			return 0, false
		}
		return GetRangeShuffleIndexUnsignedMinMax(uint64(minVal), uint64(maxVal), center, upplerLimit), true
	}
	return 0, false
}

func getRangeShuffleIndexForZMSignedSlice(val []int64, zm objectio.ZoneMap) uint64 {
	switch zm.GetType() {
	case types.T_int64, types.T_int32, types.T_int16:
		return GetRangeShuffleIndexSignedSlice(val, getCenterValueForZMSigned(zm))
	}
	panic("wrong type!")
}

func getRangeShuffleIndexForValuesExtractedFromZMSignedSlice(val []int64, zm objectio.ZoneMap, t types.T) (uint64, bool) {
	switch t {
	case types.T_int64, types.T_int32, types.T_int16:
		center, ok := getCenterValueExtractFromZMSigned(zm, t)
		if !ok {
			return 0, false
		}
		return GetRangeShuffleIndexSignedSlice(val, center), true
	}
	return 0, false
}

func getRangeShuffleIndexForZMUnsignedSlice(val []uint64, zm objectio.ZoneMap) uint64 {
	switch zm.GetType() {
	case types.T_uint64, types.T_uint32, types.T_uint16, types.T_varchar, types.T_char, types.T_text:
		return GetRangeShuffleIndexUnsignedSlice(val, getCenterValueForZMUnsigned(zm))
	}
	panic("wrong type!")
}

func getRangeShuffleIndexForValuesExtractedFromZMUnsignedSlice(val []uint64, zm objectio.ZoneMap, t types.T) (uint64, bool) {
	switch t {
	case types.T_uint64, types.T_uint32, types.T_uint16, types.T_varchar, types.T_char, types.T_text:
		center, ok := getCenterValueExtractFromZMUnsigned(zm, t)
		if !ok {
			return 0, false
		}
		return GetRangeShuffleIndexUnsignedSlice(val, center), true
	}
	return 0, false
}

func GetRangeShuffleIndexSignedMinMax(minVal, maxVal, currentVal int64, upplerLimit uint64) uint64 {
	if currentVal <= minVal {
		return 0
	} else if currentVal >= maxVal {
		return upplerLimit - 1
	} else {
		step := uint64(maxVal-minVal) / upplerLimit
		ret := uint64(currentVal-minVal) / step
		if ret >= upplerLimit {
			return upplerLimit - 1
		}
		return ret
	}
}

func GetRangeShuffleIndexUnsignedMinMax(minVal, maxVal, currentVal uint64, upplerLimit uint64) uint64 {
	if currentVal <= minVal {
		return 0
	} else if currentVal >= maxVal {
		return upplerLimit - 1
	} else {
		step := (maxVal - minVal) / upplerLimit
		ret := (currentVal - minVal) / step
		if ret >= upplerLimit {
			return upplerLimit - 1
		}
		return ret
	}
}

func GetRangeShuffleIndexSignedSlice(val []int64, currentVal int64) uint64 {
	return rangeShuffleIndexSlice(val, currentVal)
}

func GetRangeShuffleIndexUnsignedSlice(val []uint64, currentVal uint64) uint64 {
	return rangeShuffleIndexSlice(val, currentVal)
}

func rangeShuffleIndexSlice[T ~int64 | ~uint64](val []T, currentVal T) uint64 {
	if currentVal <= val[0] {
		return 0
	}
	left := 0
	right := len(val) - 1
	for left < right {
		mid := (left + right) >> 1
		if currentVal > val[mid] {
			left = mid + 1
		} else {
			right = mid
		}
	}
	if currentVal > val[right] {
		right += 1
	}
	return uint64(right)
}

func ShuffleRangeReEvalUnsigned(ranges []float64, k2 int, nullCnt int64, tableCnt int64) []uint64 {
	if k2 <= 1 {
		return nil
	}
	k1 := len(ranges)
	if k2 > k1/2 {
		return nil
	}
	result := make([]uint64, k2-1)
	if tableCnt/int64(k2) <= nullCnt {
		result[0] = uint64(ranges[0])
		for i := 1; i <= k2-2; i++ {
			result[i] = uint64(ranges[(i)*(k1-1)/(k2-1)])
		}
	} else {
		for i := 0; i <= k2-2; i++ {
			result[i] = uint64(ranges[(i+1)*k1/k2-1])
		}
	}
	return result
}

func ShuffleRangeReEvalSigned(ranges []float64, k2 int, nullCnt int64, tableCnt int64) []int64 {
	if k2 <= 1 {
		return nil
	}
	k1 := len(ranges)
	if k2 > k1/2 {
		return nil
	}
	result := make([]int64, k2-1)
	if tableCnt/int64(k2) <= nullCnt {
		result[0] = int64(ranges[0])
		for i := 1; i <= k2-2; i++ {
			result[i] = int64(ranges[(i)*(k1-1)/(k2-1)])
		}
	} else {
		for i := 0; i <= k2-2; i++ {
			result[i] = int64(ranges[(i+1)*k1/k2-1])
		}
	}
	return result
}

// EstimatedRowsInt64 bounds execution hints before converting a float estimate.
func EstimatedRowsInt64(rows float64) int64 {
	if math.IsNaN(rows) || rows <= 0 {
		return 0
	}
	if rows >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(rows)
}
